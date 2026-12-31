package provisioner

// Multi-backend reconcile harness.
//
// Every other reconciler test in this package drives in-process interface
// mocks, so the fred->backend transport has never been exercised at the
// reconciler tier. That transport is exactly where "a backend failed to answer
// this sweep" is produced: HMAC signing, the per-request timeout, the keyset
// pagination walk, the response-size cap, and the gobreaker circuit breaker all
// live in backend.HTTPClient and all of them can turn a healthy fleet into a
// partial one.
//
// This harness stands up N real httptest servers speaking the real backend
// contract, each behind a real backend.HTTPClient inside a real backend.Router,
// and lets a test fault any single server mid-run. It deliberately carries no
// build tag: it needs no Docker, no root and no network beyond loopback, so it
// belongs in the ordinary `go test -short ./...` job on every PR. Behind the
// `integration` tag it would instead ride the privileged root+XFS+Docker
// workflow — tens of minutes, and gated on an environment none of these tests need.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/chain/chaintest"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/mockbackend"
	"github.com/manifest-network/fred/internal/provisioner/payload"
	"github.com/manifest-network/fred/internal/provisioner/placement"
	"github.com/manifest-network/fred/internal/testsupport/placementstore"
)

// fleetSecret is the shared HMAC secret for every backend in the harness. Real
// length matters: the client signs unconditionally and the servers verify, so a
// signing regression fails these tests rather than passing silently.
const fleetSecret = "fleet-harness-secret-at-least-32-bytes-long"

// fleetLeaseUUID keeps scenario code readable while ensuring every lease that
// crosses the real HTTP client satisfies the production canonical-UUIDv4
// contract. The derivation is stable across processes and test runs; repeated
// aliases therefore identify the same simulated lease after a reconciler or
// placement-store restart. Already-canonical UUIDv4 values pass through.
func fleetLeaseUUID(alias string) string {
	if parsed, err := uuid.Parse(alias); err == nil &&
		parsed.Version() == 4 && parsed.String() == alias {
		return alias
	}
	sum := sha256.Sum256([]byte("fred/fleet-lease/v1:" + alias))
	var id uuid.UUID
	copy(id[:], sum[:len(id)])
	id[6] = id[6]&0x0f | 0x40 // UUID version 4.
	id[8] = id[8]&0x3f | 0x80 // RFC 4122 variant.
	return id.String()
}

// faultKind enumerates the ways a backend can fail to answer a sweep. These are
// the observed production failure modes, not an abstract taxonomy: each one
// reaches the reconciler through a different branch of backend.HTTPClient.
type faultKind string

const (
	// faultNone answers normally.
	faultNone faultKind = "none"
	// faultConnReset hijacks and drops the connection, i.e. the backend process
	// died mid-request. Reversible, unlike killing the listener, so a test can
	// fault and then recover the same server.
	faultConnReset faultKind = "conn_reset"
	// faultHang blocks past the client timeout: TCP is up, HTTP is dead. This is
	// the partition case, and it is the one that costs wall-clock rather than
	// failing fast.
	faultHang faultKind = "hang"
	// faultHTTP500 / faultHTTP503 are plain server errors. Neither is a mapped
	// sentinel on the list path, so both surface as untyped errors.
	faultHTTP500 faultKind = "http_500"
	faultHTTP503 faultKind = "http_503"
	// faultGarbage returns 200 with a body that is not valid JSON.
	faultGarbage faultKind = "garbage"
	// faultOversize returns a body larger than the client's response cap.
	faultOversize faultKind = "oversize"
	// faultPage2 serves the first keyset page and fails the second, exercising
	// walkKeysetPages' complete-or-error contract: a mid-walk failure must
	// discard the pages already collected rather than yield a short list.
	faultPage2 faultKind = "page2_fail"
	// faultSlowOK answers correctly but slowly, within the timeout. This is the
	// false-positive guard: a slow backend must NOT be counted as unanswered.
	faultSlowOK faultKind = "slow_ok"
	// faultRetentionsOnly answers /provisions but fails /retentions, so sweep
	// completeness and retention completeness are provably independent signals.
	faultRetentionsOnly faultKind = "retentions_only"
)

// fakeBackendServer is one backend in the harness: a real HTTP server speaking
// the backend contract, with state supplied by mockbackend.Backend so the
// lifecycle semantics (already-provisioned, not-provisioned, status) are the
// production ones rather than a second implementation that can drift.
type fakeBackendServer struct {
	name string
	mock *mockbackend.Backend
	srv  *httptest.Server

	mu                sync.Mutex
	fault             faultKind
	killed            bool
	listCalls         int
	retentionCalls    int
	provisionCalls    map[string]int
	provisionRequests map[string]backend.ProvisionRequest
	provisionHook     func(context.Context, backend.ProvisionRequest) error
	provisionStatus   int
	provisionBody     string
	lifecycleByLease  map[string]backend.LifecycleGenerationObservation
	failureByLease    map[string]fakeFailureReport
	restoreCalls      map[string]int
	restoreRequests   map[string]backend.RestoreRequest
	restoreHook       func(context.Context, backend.RestoreRequest) error
	deprovisionCalls  map[string]int
	customDomainCalls map[string]int
}

func newFakeBackendServer(t testing.TB, name string) *fakeBackendServer {
	t.Helper()

	f := &fakeBackendServer{
		name:              name,
		mock:              mockbackend.New(mockbackend.Config{Name: name}),
		fault:             faultNone,
		provisionCalls:    make(map[string]int),
		provisionRequests: make(map[string]backend.ProvisionRequest),
		lifecycleByLease:  make(map[string]backend.LifecycleGenerationObservation),
		failureByLease:    make(map[string]fakeFailureReport),
		restoreCalls:      make(map[string]int),
		restoreRequests:   make(map[string]backend.RestoreRequest),
		deprovisionCalls:  make(map[string]int),
		customDomainCalls: make(map[string]int),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /provisions", f.handleListProvisions)
	mux.HandleFunc("GET /provisions/{lease_uuid}", f.handleGetProvision)
	mux.HandleFunc("GET /retentions", f.handleListRetentions)
	mux.HandleFunc("GET /stats", f.handleStats)
	mux.HandleFunc("GET /health", f.handleHealth)
	mux.HandleFunc("POST /provision", f.handleProvision)
	mux.HandleFunc("POST /restore", f.handleRestore)
	mux.HandleFunc("POST /deprovision", f.handleDeprovision)
	mux.HandleFunc("POST /reconcile_custom_domain", f.handleReconcileCustomDomain)

	f.srv = httptest.NewServer(f.verifySignature(mux))
	t.Cleanup(f.srv.Close)
	return f
}

// verifySignature rejects any request fred did not sign correctly. Without this
// the harness would pass even if signing broke, which would defeat the point of
// running the real client.
func (f *fakeBackendServer) verifySignature(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(backendidentity.ResponseHeader, testBackendStorageID(f.name).String())
		sig := r.Header.Get(hmacauth.SignatureHeader)
		if sig == "" {
			http.Error(w, "missing signature", http.StatusUnauthorized)
			return
		}
		body := drainAndRestoreBody(r)
		if err := hmacauth.VerifyRequest(fleetSecret, r, body, sig, 5*time.Minute); err != nil {
			http.Error(w, "bad signature: "+err.Error(), http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// drainAndRestoreBody reads the request body for signature verification and
// puts it back so the downstream handler can decode it. hmacauth.VerifyRequest
// deliberately does not touch r.Body, leaving that to the caller.
func drainAndRestoreBody(r *http.Request) []byte {
	if r.Body == nil {
		return nil
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return nil
	}
	_ = r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(b))
	return b
}

// setFault changes the server's behaviour for subsequent requests.
func (f *fakeBackendServer) setFault(k faultKind) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fault = k
}

// kill closes the listener outright, producing genuine connection-refused. It
// is terminal: use setFault(faultConnReset) for a fault the test intends to
// recover from.
func (f *fakeBackendServer) kill() {
	f.mu.Lock()
	if f.killed {
		f.mu.Unlock()
		return
	}
	f.killed = true
	f.mu.Unlock()
	f.srv.Close()
}

func (f *fakeBackendServer) currentFault() faultKind {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fault
}

// applyFault runs the configured fault for a list endpoint. It reports true
// when it has already written a response (or destroyed the connection) and the
// caller must not continue. faultRetentionsOnly is scoped to /retentions; every
// other fault applies to both list endpoints, because a backend that cannot
// answer one generally cannot answer the other.
func (f *fakeBackendServer) applyFault(w http.ResponseWriter, r *http.Request, isRetentions bool) bool {
	kind := f.currentFault()

	if kind == faultRetentionsOnly {
		if !isRetentions {
			return false
		}
		http.Error(w, "retentions unavailable", http.StatusInternalServerError)
		return true
	}

	switch kind {
	case faultNone:
		return false

	case faultSlowOK:
		// Deliberately exceed the old 300 ms fault-injection budget. A
		// healthy request must retain the ordinary production request budget.
		select {
		case <-time.After(400 * time.Millisecond):
		case <-r.Context().Done():
		}
		return false

	case faultConnReset:
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "cannot hijack", http.StatusInternalServerError)
			return true
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			http.Error(w, "hijack failed", http.StatusInternalServerError)
			return true
		}
		_ = conn.Close()
		return true

	case faultHang:
		// A hung backend never answers. Only client cancellation releases it;
		// a fallback response would exercise a parse error instead of a timeout.
		<-r.Context().Done()
		return true

	case faultHTTP500:
		http.Error(w, "internal error", http.StatusInternalServerError)
		return true

	case faultHTTP503:
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return true

	case faultGarbage:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"provisions": [ this is not json`))
		return true

	case faultOversize:
		w.Header().Set("Content-Type", "application/json")
		// Valid JSON, but past the client's per-response cap.
		_, _ = fmt.Fprintf(w, `{"provisions":[],"pad":%q}`, strings.Repeat("a", 64*1024))
		return true

	case faultPage2:
		// Serve page 1 (no continue token), fail every subsequent page.
		if r.URL.Query().Get("continue") != "" {
			http.Error(w, "page fetch failed", http.StatusInternalServerError)
			return true
		}
		return false

	default:
		return false
	}
}

func (f *fakeBackendServer) handleListProvisions(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.listCalls++
	f.mu.Unlock()

	if f.applyFault(w, r, false) {
		return
	}

	limit, cont, err := backend.ParsePageParams(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	all, err := f.mock.ListProvisions(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.attachLifecycleObservations(all)
	f.attachFailureReports(all)
	page, next := backend.PaginateProvisions(all, cont, limit)
	if page == nil {
		page = []backend.ProvisionInfo{}
	}
	writeJSON(w, backend.ListProvisionsResponse{Provisions: page, Continue: next})
}

func (f *fakeBackendServer) handleListRetentions(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.retentionCalls++
	f.mu.Unlock()

	if f.applyFault(w, r, true) {
		return
	}

	limit, cont, err := backend.ParsePageParams(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	all, err := f.mock.ListRetentions(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	page, next := backend.PaginateRetentions(all, cont, limit)
	if page == nil {
		page = []backend.RetainedLease{}
	}
	writeJSON(w, backend.ListRetentionsResponse{Retentions: page, Continue: next})
}

func (f *fakeBackendServer) handleGetProvision(w http.ResponseWriter, r *http.Request) {
	info, err := f.mock.GetProvision(r.Context(), r.PathValue("lease_uuid"))
	if err != nil {
		http.Error(w, "not provisioned", http.StatusNotFound)
		return
	}
	if observed := f.lifecycleObservation(info.LeaseUUID); observed != nil {
		info.LifecycleGeneration = observed
	}
	f.mu.Lock()
	f.attachFailureReportLocked(info)
	f.mu.Unlock()
	writeJSON(w, info)
}

func (f *fakeBackendServer) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := f.mock.GetLoadStats(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if stats == nil {
		stats = &backend.LoadStats{}
	}
	writeJSON(w, stats)
}

func (f *fakeBackendServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := f.mock.Health(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, map[string]string{"status": "healthy"})
}

func (f *fakeBackendServer) handleProvision(w http.ResponseWriter, r *http.Request) {
	var req backend.ProvisionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.provisionCalls[req.LeaseUUID]++
	f.provisionRequests[req.LeaseUUID] = req
	hook := f.provisionHook
	status, body := f.provisionStatus, f.provisionBody
	f.mu.Unlock()
	if status != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
		return
	}

	var err error
	if hook != nil {
		err = hook(r.Context(), req)
	} else {
		err = f.mock.Provision(r.Context(), req)
	}
	if err != nil {
		if errors.Is(err, backend.ErrAlreadyProvisioned) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "lease already provisioned",
			})
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.recordLifecycleObservation(
		req.LeaseUUID,
		backend.ObserveLifecycleGeneration(req.CallbackURL, req.LifecycleCallbackURL),
	)
	w.WriteHeader(http.StatusAccepted)
}

func (f *fakeBackendServer) setProvisionHook(
	hook func(context.Context, backend.ProvisionRequest) error,
) {
	f.mu.Lock()
	f.provisionHook = hook
	f.mu.Unlock()
}

func (f *fakeBackendServer) setProvisionResponse(status int, body string) {
	f.mu.Lock()
	f.provisionStatus = status
	f.provisionBody = body
	f.mu.Unlock()
}

func provisionResponseBackendForTest(
	t testing.TB,
	backendName string,
	status int,
	body string,
) (*fakeBackendServer, *backend.HTTPClient) {
	t.Helper()
	server := newFakeBackendServer(t, backendName)
	server.setProvisionResponse(status, body)
	client := newBackendHTTPClientForTest(t, backendHTTPClientConfig{
		Name: backendName, BaseURL: server.srv.URL, Secret: fleetSecret,
		Timeout: time.Second,
	})
	return server, client
}

func (f *fakeBackendServer) handleRestore(w http.ResponseWriter, r *http.Request) {
	var req backend.RestoreRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.restoreCalls[req.LeaseUUID]++
	f.restoreRequests[req.LeaseUUID] = req
	hook := f.restoreHook
	f.mu.Unlock()

	var err error
	if hook != nil {
		err = hook(r.Context(), req)
	} else if _, targetErr := f.mock.GetProvision(r.Context(), req.LeaseUUID); targetErr == nil {
		// Docker checks the destination slot after it has durably accepted the
		// operation intent but before installing the requested callback pair. Keep
		// that duplicate-target ordering in the cross-layer HTTP harness: a coded
		// 409 must never imply that this request's fresh generation was installed.
		err = backend.ErrAlreadyProvisioned
	} else {
		err = f.mock.Restore(r.Context(), req)
	}
	if err != nil {
		if errors.Is(err, backend.ErrAlreadyProvisioned) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "lease already provisioned",
				"code":  backend.CodeAlreadyProvisioned,
			})
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.recordLifecycleObservation(
		req.LeaseUUID,
		backend.ObserveLifecycleGeneration(req.CallbackURL, req.LifecycleCallbackURL),
	)
	w.WriteHeader(http.StatusAccepted)
}

func (f *fakeBackendServer) handleDeprovision(w http.ResponseWriter, r *http.Request) {
	var req struct {
		LeaseUUID string `json:"lease_uuid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.deprovisionCalls[req.LeaseUUID]++
	f.mu.Unlock()

	if err := f.mock.Deprovision(r.Context(), req.LeaseUUID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	f.mu.Lock()
	delete(f.lifecycleByLease, req.LeaseUUID)
	f.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (f *fakeBackendServer) handleReconcileCustomDomain(w http.ResponseWriter, r *http.Request) {
	var req backend.ReconcileCustomDomainRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	f.customDomainCalls[req.LeaseUUID]++
	f.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}

// seedProvision puts a lease on this backend in the given status, as if it had
// been provisioned here earlier.
func (f *fakeBackendServer) seedProvision(t *testing.T, leaseUUID, providerUUID string, status backend.ProvisionStatus) {
	t.Helper()
	leaseUUID = fleetLeaseUUID(leaseUUID)
	require.NoError(t, f.mock.Provision(t.Context(), backend.ProvisionRequest{
		LeaseUUID:    leaseUUID,
		Tenant:       "tenant-1",
		ProviderUUID: providerUUID,
	}))
	f.mock.SetProvisionStatus(leaseUUID, status)

	// Seeding is not a reconciler action; do not let it pollute the call counts
	// the invariant helper asserts on.
	f.mu.Lock()
	delete(f.provisionCalls, leaseUUID)
	f.mu.Unlock()
}

// seedProvisionWithCallbacks models an already-running backend generation
// whose exact callback pair predates the Fred operation under test. The pair is
// exposed only through the non-secret lifecycle-generation inventory field,
// matching Docker's production ListProvisions contract.
func (f *fakeBackendServer) seedProvisionWithCallbacks(
	t *testing.T,
	leaseUUID, providerUUID string,
	status backend.ProvisionStatus,
	callbackURL, lifecycleCallbackURL string,
) {
	t.Helper()
	f.seedProvision(t, leaseUUID, providerUUID, status)
	f.recordLifecycleObservation(
		fleetLeaseUUID(leaseUUID),
		backend.ObserveLifecycleGeneration(callbackURL, lifecycleCallbackURL),
	)
}

func (f *fakeBackendServer) recordLifecycleObservation(
	leaseUUID string,
	observation backend.LifecycleGenerationObservation,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lifecycleByLease[leaseUUID] = observation
}

func (f *fakeBackendServer) lifecycleObservation(
	leaseUUID string,
) *backend.LifecycleGenerationObservation {
	f.mu.Lock()
	defer f.mu.Unlock()
	observation, ok := f.lifecycleByLease[leaseUUID]
	if !ok {
		return nil
	}
	return &observation
}

func (f *fakeBackendServer) attachLifecycleObservations(provisions []backend.ProvisionInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for index := range provisions {
		observation, ok := f.lifecycleByLease[provisions[index].LeaseUUID]
		if !ok {
			continue
		}
		copy := observation
		provisions[index].LifecycleGeneration = &copy
	}
}

// fakeFailureReport is what a backend reports about a lease's failures: the
// lifetime fail_count and, from an ENG-799 backend, its terminal budget. A nil
// budget models an older backend that reports none.
type fakeFailureReport struct {
	failCount int
	budget    *backend.TerminalBudgetObservation
}

// seedFailureReport makes this backend report the given failure state for a
// lease on every provision read.
func (f *fakeBackendServer) seedFailureReport(
	leaseUUID string,
	failCount int,
	budget *backend.TerminalBudgetObservation,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failureByLease[fleetLeaseUUID(leaseUUID)] = fakeFailureReport{failCount: failCount, budget: budget}
}

func (f *fakeBackendServer) attachFailureReports(provisions []backend.ProvisionInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for index := range provisions {
		f.attachFailureReportLocked(&provisions[index])
	}
}

func (f *fakeBackendServer) attachFailureReportLocked(info *backend.ProvisionInfo) {
	report, ok := f.failureByLease[info.LeaseUUID]
	if !ok {
		return
	}
	info.FailCount = report.failCount
	if report.budget != nil {
		budget := *report.budget
		info.TerminalBudget = &budget
	}
}

func (f *fakeBackendServer) seedRetention(leaseUUID string) {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	existing, _ := f.mock.ListRetentions(context.Background())
	f.mock.SetRetentions(append(existing, backend.RetainedLease{LeaseUUID: leaseUUID}))
}

func (f *fakeBackendServer) provisionCount(leaseUUID string) int {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.provisionCalls[leaseUUID]
}

func (f *fakeBackendServer) provisionRequest(leaseUUID string) (backend.ProvisionRequest, bool) {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	f.mu.Lock()
	defer f.mu.Unlock()
	req, ok := f.provisionRequests[leaseUUID]
	return req, ok
}

func (f *fakeBackendServer) setRestoreHook(
	hook func(context.Context, backend.RestoreRequest) error,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restoreHook = hook
}

func (f *fakeBackendServer) restoreCount(leaseUUID string) int {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.restoreCalls[leaseUUID]
}

func (f *fakeBackendServer) restoreRequest(leaseUUID string) (backend.RestoreRequest, bool) {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	f.mu.Lock()
	defer f.mu.Unlock()
	req, ok := f.restoreRequests[leaseUUID]
	return req, ok
}

func (f *fakeBackendServer) deprovisionCount(leaseUUID string) int {
	leaseUUID = fleetLeaseUUID(leaseUUID)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deprovisionCalls[leaseUUID]
}

func (f *fakeBackendServer) totalProvisionCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.provisionCalls {
		n += c
	}
	return n
}

// ---------------------------------------------------------------------------
// The fleet
// ---------------------------------------------------------------------------

// fleetOptions tunes the harness. Zero values give the common case: three
// backends, generous page sizes, placement tracking on.
type fleetOptions struct {
	backendCount int
	// backendSKUs assigns exact SKU matches by one-based backend index. It lets
	// routing tests make an unhealthy backend uniquely preferable without
	// changing the default-backend topology used by other scenarios.
	backendSKUs map[int][]string
	// pageLimit sets the client's requested page size for both list endpoints.
	// Set it to 1 to force multi-page walks (needed by faultPage2).
	pageLimit int
	// clientTimeout overrides the production request budget only for tests
	// that deliberately exercise client timeouts. Zero keeps the production
	// default so healthy fleet tests tolerate contention in parallel suites.
	clientTimeout time.Duration
	// maxProvisionsBytes caps the /provisions response so faultOversize is
	// cheap to trigger.
	maxProvisionsBytes int64
	// interval is the reconcile interval. Tests drive sweeps explicitly, so its
	// only live effect is the placement pruner's grace window, which is
	// 2 x interval. It defaults to an hour precisely so the pruner cannot fire
	// by accident; a pruner test must shorten it deliberately.
	interval time.Duration
	// placementAge back-dates placement records by this much via the store's
	// injectable clock. The pruner compares a record's SetAt against the
	// sweep's real wall-clock start, so back-dating is the only deterministic
	// way to age a record past the grace window without sleeping.
	placementAge time.Duration
	// shutdownSweepGrace is how long a canceled sweep may keep reading
	// backends and commit its projection (providerd: shutdown_timeout/2). It
	// defaults to 50ms, so a test that cancels a sweep while a backend hangs
	// still abandons it unprojected; a drain test sets it explicitly.
	shutdownSweepGrace time.Duration
}

type fleet struct {
	t             *testing.T
	servers       []*fakeBackendServer
	byName        map[string]*fakeBackendServer
	router        *backend.Router
	routerEntries []backend.BackendEntry
	reconciler    *Reconciler
	chain         *chaintest.MockClient
	placement     *placement.Store
	payloads      *payload.Store
	tracker       *fleetReconcilerTracker
	coordinator   *placement.OperationCoordinator
	execution     *placement.ExecutionCoordinator
	providerUUID  string
	placementPath string
	placementAge  time.Duration
	acknowledger  Acknowledger
	reconcilerCfg ReconcilerConfig
	// billingPolicy is bound with the backend runtime at the next restart; nil
	// binds the explicit empty policy.
	billingPolicy *placement.BillingPolicy

	chainMu  sync.Mutex
	acked    []string
	rejected []string
	closed   []string
	// closeReasons records the on-chain reason of every close, by lease.
	closeReasons map[string]string

	leaseMu     sync.Mutex
	leases      map[string]billingtypes.Lease
	getLeaseErr error

	// liveRouterEntries keeps the unfenced clients once restartFenced swaps
	// some out, so a later restart can lift the fence.
	liveRouterEntries []backend.BackendEntry
}

// fleetReconcilerTracker composes the production operation registry with the
// payload capabilities consumed by reconciliation. The loopback HTTP harness
// therefore exercises the same typed claim/token path as providerd instead of
// the raw-generation compatibility mock used by isolated unit tests.
type fleetReconcilerTracker struct {
	*testOperationRegistry
	payloads *payload.Store
}

func (tracker *fleetReconcilerTracker) HasPayload(leaseUUID string) (bool, error) {
	return tracker.payloads.Has(leaseUUID)
}

func (tracker *fleetReconcilerTracker) PayloadStore() *payload.Store {
	return tracker.payloads
}

func newFleet(t *testing.T, opts fleetOptions) *fleet {
	t.Helper()

	if opts.backendCount == 0 {
		opts.backendCount = 3
	}
	if opts.pageLimit == 0 {
		opts.pageLimit = 1000
	}
	if opts.maxProvisionsBytes == 0 {
		opts.maxProvisionsBytes = 32 * 1024
	}
	if opts.interval == 0 {
		opts.interval = 1 * time.Hour
	}
	if opts.shutdownSweepGrace == 0 {
		opts.shutdownSweepGrace = 50 * time.Millisecond
	}

	f := &fleet{
		t:            t,
		byName:       make(map[string]*fakeBackendServer),
		providerUUID: placementstore.ProviderUUID,
		leases:       make(map[string]billingtypes.Lease),
	}

	entries := make([]backend.BackendEntry, 0, opts.backendCount)
	for i := range opts.backendCount {
		name := fmt.Sprintf("backend-%d", i+1)
		srv := newFakeBackendServer(t, name)
		f.servers = append(f.servers, srv)
		f.byName[name] = srv

		client := newBackendHTTPClientForTest(t, backendHTTPClientConfig{
			Name:                name,
			BaseURL:             srv.srv.URL,
			Secret:              fleetSecret,
			Timeout:             opts.clientTimeout,
			ProvisionsPageLimit: opts.pageLimit,
			RetentionsPageLimit: opts.pageLimit,
			MaxProvisionsBytes:  opts.maxProvisionsBytes,
			MaxRetentionsBytes:  opts.maxProvisionsBytes,
		})

		entries = append(entries, backend.BackendEntry{
			Backend: client,
			Match: backend.MatchCriteria{
				SKUs: slices.Clone(opts.backendSKUs[i+1]),
			},
			IsDefault: i == 0,
		})
	}

	router, err := backend.NewRouter(backend.RouterConfig{Backends: entries})
	require.NoError(t, err)
	f.router = router
	f.routerEntries = entries

	payloads, err := payload.NewStore(payload.StoreConfig{
		DBPath: filepath.Join(t.TempDir(), "payloads.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = payloads.Close() })
	f.payloads = payloads
	f.tracker = &fleetReconcilerTracker{
		testOperationRegistry: newTestOperationRegistry(),
		payloads:              payloads,
	}

	age := opts.placementAge
	f.placementAge = age
	f.placementPath = filepath.Join(t.TempDir(), "placements.db")
	callbackRoutes, err := placement.NewCallbackRouteFactory("http://fred.invalid")
	require.NoError(t, err)
	ps, err := placementstore.NewStore(
		f.placementPath,
		placement.WithClock(func() time.Time { return time.Now().Add(-age) }),
		placement.WithCallbackRouteFactory(callbackRoutes),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ps.Close() })
	armTestPlacementTopology(t, ps, backendTopologyNames(router))
	f.placement = ps
	f.coordinator, err = f.tracker.bindPlacementStore(ps)
	require.NoError(t, err)
	f.execution = bindTestBackendRuntime(t, f.coordinator, router)
	f.tracker.callbackStore = ps

	f.chain = &chaintest.MockClient{
		GetPendingLeasesFunc: func(_ context.Context, _ string) ([]billingtypes.Lease, error) {
			return f.leasesInState(billingtypes.LEASE_STATE_PENDING), nil
		},
		GetActiveLeasesByProviderFunc: func(_ context.Context, _ string) ([]billingtypes.Lease, error) {
			return f.leasesInState(billingtypes.LEASE_STATE_ACTIVE), nil
		},
		// Per-lease lookups see every lease the chain holds, in whatever state —
		// including the terminal ones the two list queries filter out. That
		// difference is the whole point of the re-check (ENG-654), so the
		// harness must model it: closeLease keeps a lease here, removeLease
		// makes the chain deny all knowledge of it, and getLeaseErr models an
		// unreachable chain.
		GetLeaseFunc: func(_ context.Context, leaseUUID string) (*billingtypes.Lease, error) {
			f.leaseMu.Lock()
			defer f.leaseMu.Unlock()
			if f.getLeaseErr != nil {
				return nil, f.getLeaseErr
			}
			lease, ok := f.leases[leaseUUID]
			if !ok {
				return nil, nil
			}
			return &lease, nil
		},
		RejectLeasesFunc: func(_ context.Context, uuids []string, _ string) (uint64, []string, error) {
			f.chainMu.Lock()
			f.rejected = append(f.rejected, uuids...)
			f.chainMu.Unlock()
			return uint64(len(uuids)), nil, nil
		},
		CloseLeasesFunc: func(_ context.Context, uuids []string, reason string) (uint64, []string, error) {
			f.chainMu.Lock()
			f.closed = append(f.closed, uuids...)
			if f.closeReasons == nil {
				f.closeReasons = make(map[string]string)
			}
			for _, uuid := range uuids {
				f.closeReasons[uuid] = reason
			}
			f.chainMu.Unlock()
			return uint64(len(uuids)), nil, nil
		},
	}

	// Acks are routed through the batcher, not the chain client, so recording
	// only on chaintest.MockClient would miss every acknowledge.
	ack := &mockAcknowledger{
		acknowledgeFn: func(_ context.Context, leaseUUID string) (bool, string, error) {
			f.chainMu.Lock()
			f.acked = append(f.acked, leaseUUID)
			f.chainMu.Unlock()
			return true, "tx-hash", nil
		},
	}
	f.acknowledger = ack

	reconciliation := bindTestReconciliationCoordinator(
		t, f.placement, f.execution, f.chain, payloads, nil,
	)
	require.True(t, f.placement.CurrentAdmissionBaseline().Valid(),
		"fleet baseline must survive reconciliation coordinator construction")
	reconcilerConfig := ReconcilerConfig{
		Interval:           opts.interval,
		Coordinator:        reconciliation,
		ShutdownSweepGrace: opts.shutdownSweepGrace,
	}
	f.reconcilerCfg = reconcilerConfig
	rec, err := newTestReconciler(t, reconcilerConfig, f.chain, ack, router, f.tracker, f.placement)
	require.NoError(t, err)
	require.True(t, f.placement.CurrentAdmissionBaseline().Valid(),
		"fleet baseline must survive reconciler construction")
	f.reconciler = rec

	return f
}

// restartReconciler closes and reopens the durable placement database, then
// constructs a fresh reconciler and process-local Registry over the same
// chain, router, and payloads. It models a fred process restart without
// restarting the backend nodes.
func (f *fleet) restartReconciler() {
	f.t.Helper()
	require.NotNil(f.t, f.placement)
	require.NoError(f.t, f.placement.Close())

	callbackRoutes, err := placement.NewCallbackRouteFactory("http://fred.invalid")
	require.NoError(f.t, err)
	store, err := placementstore.NewStore(
		f.placementPath,
		placement.WithClock(func() time.Time { return time.Now().Add(-f.placementAge) }),
		placement.WithCallbackRouteFactory(callbackRoutes),
	)
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = store.Close() })
	f.placement = store
	f.tracker.testOperationRegistry = newTestOperationRegistry()
	f.coordinator, err = f.tracker.bindPlacementStore(store)
	require.NoError(f.t, err)
	policy := f.billingPolicy
	if policy == nil {
		policy = placementstore.NoBillingOnlySKUs()
	}
	f.execution = bindTestBackendRuntimeWithPolicy(f.t, f.coordinator, f.router, policy)
	f.tracker.callbackStore = store
	f.reconcilerCfg.Coordinator = bindTestReconciliationCoordinator(
		f.t, f.placement, f.execution, f.chain, f.payloads, nil,
	)

	reconciler, err := newTestReconciler(
		f.t,
		f.reconcilerCfg,
		f.chain,
		f.acknowledger,
		f.router,
		f.tracker,
		store,
	)
	require.NoError(f.t, err)
	f.reconciler = reconciler
}

// backendAt returns the i-th backend server (1-indexed to match its name).
func (f *fleet) backendAt(i int) *fakeBackendServer {
	f.t.Helper()
	require.GreaterOrEqual(f.t, i, 1)
	require.LessOrEqual(f.t, i, len(f.servers))
	return f.servers[i-1]
}

// sweep runs one reconcile pass.
func (f *fleet) sweep() error {
	return f.reconciler.ReconcileAll(f.t.Context())
}

// sweepN runs n reconcile passes, returning the last error. Reconciliation is
// level-triggered and detect->act is asynchronous, so a single pass can observe
// a condition without having acted on it yet.
func (f *fleet) sweepN(n int) error {
	var err error
	for range n {
		err = f.sweep()
	}
	return err
}

func (f *fleet) chainCalls() (acked, rejected, closed []string) {
	f.chainMu.Lock()
	defer f.chainMu.Unlock()
	return append([]string(nil), f.acked...),
		append([]string(nil), f.rejected...),
		append([]string(nil), f.closed...)
}

// closeReason returns the on-chain reason a lease was closed with, if it was.
func (f *fleet) closeReason(uuid string) (string, bool) {
	uuid = fleetLeaseUUID(uuid)
	f.chainMu.Lock()
	defer f.chainMu.Unlock()
	reason, ok := f.closeReasons[uuid]
	return reason, ok
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// ---------------------------------------------------------------------------
// Chain lease bookkeeping
// ---------------------------------------------------------------------------

// addLease puts a structurally valid lease on the chain in the given state.
// When no explicit SKU is supplied, an unmatched default SKU exercises the
// router's default-backend path without constructing an impossible empty
// backend request.
func (f *fleet) addLease(uuid string, state billingtypes.LeaseState, skuUUIDs ...string) {
	uuid = fleetLeaseUUID(uuid)
	if len(skuUUIDs) == 0 {
		skuUUIDs = []string{"sku-default"}
	}
	lease := chaintest.NewMockLeaseWithSKU(uuid, "tenant-1", f.providerUUID, state, skuUUIDs...)
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	f.leases[uuid] = *lease
}

// closeLease moves a lease to CLOSED. It drops out of the PENDING/ACTIVE list
// queries but a per-lease lookup still finds it, which is the normal end of a
// lease's life and the only thing that authorises destroying its state.
func (f *fleet) closeLease(uuid string) {
	uuid = fleetLeaseUUID(uuid)
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	lease, ok := f.leases[uuid]
	if !ok {
		f.t.Fatalf("closeLease: no lease %q on chain", uuid)
	}
	lease.State = billingtypes.LEASE_STATE_CLOSED
	f.leases[uuid] = lease
}

// rejectLease models chain inclusion of a provider rejection or tenant cancellation.
func (f *fleet) rejectLease(uuid, reason string) {
	f.t.Helper()
	uuid = fleetLeaseUUID(uuid)
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	lease, ok := f.leases[uuid]
	require.True(f.t, ok, "rejectLease: no lease %q on chain", uuid)
	require.Equal(f.t, billingtypes.LEASE_STATE_PENDING, lease.State)
	lease.State = billingtypes.LEASE_STATE_REJECTED
	lease.RejectionReason = reason
	f.leases[uuid] = lease
}

// removeLease makes the chain deny all knowledge of a lease. Note this is NOT
// how a lease ends on the real chain — x/billing never deletes one — so it
// models a phantom provision, a wrong/reset chain, or an RPC node behind the
// head. Fred must refuse to clean up after it; use closeLease for an ordinary
// terminal lease.
func (f *fleet) removeLease(uuid string) {
	uuid = fleetLeaseUUID(uuid)
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	delete(f.leases, uuid)
}

// setGetLeaseErr makes every per-lease chain lookup fail, modelling a chain fred
// cannot reach while its cached list results are still usable.
func (f *fleet) setGetLeaseErr(err error) {
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	f.getLeaseErr = err
}

func (f *fleet) leasesInState(state billingtypes.LeaseState) []billingtypes.Lease {
	f.leaseMu.Lock()
	defer f.leaseMu.Unlock()
	out := make([]billingtypes.Lease, 0, len(f.leases))
	for _, l := range f.leases {
		if l.State == state {
			out = append(out, l)
		}
	}
	// Deterministic order keeps failure output readable; the reconciler itself
	// does not depend on it.
	slices.SortFunc(out, func(a, b billingtypes.Lease) int { return strings.Compare(a.Uuid, b.Uuid) })
	return out
}

// ---------------------------------------------------------------------------
// The destructive-action invariant
// ---------------------------------------------------------------------------

// worldState captures everything a sweep could destroy, so a test can
// assert that a degraded sweep changed none of it.
type worldState struct {
	placements     map[string]string
	placementSetAt map[string]time.Time
	payloadPresent map[string]bool
	provisionCalls map[string]int // "backend/lease" -> count
	deprovCalls    map[string]int
	acked          []string
	rejected       []string
	closed         []string
}

// captureState records the current world. Take one before the sweep under test
// and pass it to assertNothingDestroyed afterwards.
func (f *fleet) captureState(leaseUUIDs []string) worldState {
	f.t.Helper()

	st := worldState{
		placements:     map[string]string{},
		placementSetAt: map[string]time.Time{},
		payloadPresent: map[string]bool{},
		provisionCalls: map[string]int{},
		deprovCalls:    map[string]int{},
	}

	for _, uuid := range leaseUUIDs {
		canonicalUUID := fleetLeaseUUID(uuid)
		if f.placement != nil {
			p := f.placement.Lookup(canonicalUUID)
			st.placements[uuid] = p.Backend
			if p.State() != placement.StateAbsent {
				st.placementSetAt[uuid] = p.SetAt
			}
		}
		has, err := f.payloads.Has(canonicalUUID)
		require.NoError(f.t, err)
		st.payloadPresent[uuid] = has

		for _, srv := range f.servers {
			st.provisionCalls[srv.name+"/"+uuid] = srv.provisionCount(uuid)
			st.deprovCalls[srv.name+"/"+uuid] = srv.deprovisionCount(uuid)
		}
	}

	st.acked, st.rejected, st.closed = f.chainCalls()
	return st
}

// assertNothingDestroyed is the invariant every degraded-sweep scenario shares:
// a sweep that could not see the whole fleet must not have provisioned,
// deprovisioned, acknowledged, rejected, closed, or forgotten anything about
// the given leases.
//
// It asserts call COUNTS rather than the absence of an error, because the
// failure this guards against — laying an empty volume over live data — reports
// success to its caller.
func (f *fleet) assertNothingDestroyed(before worldState, leaseUUIDs []string) {
	f.t.Helper()

	after := f.captureState(leaseUUIDs)

	for _, uuid := range leaseUUIDs {
		canonicalUUID := fleetLeaseUUID(uuid)
		for _, srv := range f.servers {
			key := srv.name + "/" + uuid
			require.Equalf(f.t, before.provisionCalls[key], after.provisionCalls[key],
				"lease %s was provisioned on %s during a degraded sweep", uuid, srv.name)
			require.Equalf(f.t, before.deprovCalls[key], after.deprovCalls[key],
				"lease %s was deprovisioned on %s during a degraded sweep", uuid, srv.name)
		}

		require.Equalf(f.t, before.placements[uuid], after.placements[uuid],
			"placement record for lease %s changed during a degraded sweep", uuid)
		require.Equalf(f.t, before.payloadPresent[uuid], after.payloadPresent[uuid],
			"payload presence for lease %s changed during a degraded sweep", uuid)

		require.NotContainsf(f.t, sliceDiff(after.acked, before.acked), canonicalUUID,
			"lease %s was acknowledged on chain during a degraded sweep", uuid)
		require.NotContainsf(f.t, sliceDiff(after.rejected, before.rejected), canonicalUUID,
			"lease %s was rejected on chain during a degraded sweep", uuid)
		require.NotContainsf(f.t, sliceDiff(after.closed, before.closed), canonicalUUID,
			"lease %s was closed on chain during a degraded sweep", uuid)
	}
}

// sliceDiff returns the elements appended to after relative to before.
func sliceDiff(after, before []string) []string {
	if len(after) <= len(before) {
		return nil
	}
	return after[len(before):]
}

// assertPlacementPinned asserts the placement index still points a lease at the
// backend that actually holds its data. This is the record the deferral depends
// on, so losing it converts a transient outage into a permanently unplaced
// lease.
func (f *fleet) assertPlacementPinned(leaseUUID, backendName string) {
	f.t.Helper()
	require.NotNil(f.t, f.placement, "placement store is disabled in this fleet")
	require.Equal(f.t, backendName, f.placement.Lookup(fleetLeaseUUID(leaseUUID)).Backend,
		"lease %s should still be pinned to %s", leaseUUID, backendName)
}

// assertProvisionedExactlyOnce guards the recovery path: a lease deferred
// through an outage and reconciled afterwards must not end up provisioned twice
// across the whole run.
func (f *fleet) assertProvisionedExactlyOnce(leaseUUID string) {
	f.t.Helper()
	total := 0
	var where []string
	for _, srv := range f.servers {
		if n := srv.provisionCount(leaseUUID); n > 0 {
			total += n
			where = append(where, fmt.Sprintf("%s=%d", srv.name, n))
		}
	}
	require.Equalf(f.t, 1, total,
		"lease %s should have been provisioned exactly once across the fleet, got %v", leaseUUID, where)
}
