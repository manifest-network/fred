//go:build integration

package e2e

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/provisioner/operation"
	"github.com/manifest-network/fred/internal/provisioner/placement"
)

// StandInProviderUUID is the provider of a backend started without a chain.
// A backend only echoes the value; a providerd ignores leases a backend
// reports for a provider other than its own.
const StandInProviderUUID = "11111111-1111-4111-8111-111111111111"

// ErrNotFound is what Get returns for a lease the backend does not know.
var ErrNotFound = errors.New("lease not found")

// CodeInsufficientResources is the code of the refusal a backend gives a
// lease it has no capacity for.
const CodeInsufficientResources = backend.CodeInsufficientResources

// CodeCompletionPending is the code of the refusal a backend gives a lease's
// next command while its report of the previous one is unacknowledged.
const CodeCompletionPending = backend.CodeOperationCompletionPending

// CodeLifecyclePending is the code of the answer a backend gives a close it
// has taken and not finished: the same close is expected again.
const CodeLifecyclePending = backend.CodeLifecyclePending

// CodeDemoteExceedsTier is the code of the refusal a backend gives a restore
// into a lease with less disk than the retained data takes.
const CodeDemoteExceedsTier = backend.CodeDemoteExceedsTier

// What a backend finds wrong with a lease it refuses as invalid.
const (
	CodeUnknownSKU      = string(backend.ValidationCodeUnknownSKU)
	CodeInvalidManifest = string(backend.ValidationCodeInvalidManifest)
	CodeImageNotAllowed = string(backend.ValidationCodeImageNotAllowed)
)

// Spec is what a lease should run.
type Spec struct {
	LeaseUUID string
	Tenant    string
	// SKU is one of the fixture's SKU UUIDs.
	SKU string
	// Services names the services of a stack manifest. Each gets one unit of
	// SKU. Empty for a manifest that describes a single workload.
	Services []string
	// Quantity is how many instances a service runs, for the services that
	// run more than one. The single workload of a manifest without services
	// is named by the empty string.
	Quantity map[string]int
	// Manifest is the tenant manifest (docs/manifest-guide.md). Restore
	// ignores it: on 0.14 a restore runs the source lease's manifest.
	Manifest map[string]any
}

// items is what the lease buys: one unit of the SKU, or one per service.
func (s Spec) items() []backend.LeaseItem {
	quantity := func(service string) int {
		return max(1, s.Quantity[service])
	}
	if len(s.Services) == 0 {
		return []backend.LeaseItem{{SKU: s.SKU, Quantity: quantity("")}}
	}
	items := make([]backend.LeaseItem, len(s.Services))
	for i, service := range s.Services {
		items[i] = backend.LeaseItem{SKU: s.SKU, Quantity: quantity(service), ServiceName: service}
	}
	return items
}

// VerdictRetry is the budget verdict of a lease the backend has not closed
// for failing: its provider may run it again.
const VerdictRetry = "retry"

// Lease is a lease as the backend reports it.
type Lease struct {
	UUID   string
	Status string
	// Tenant is the tenant the lease belongs to.
	Tenant string
	// Partition is the retention partition of a retained lease, as Get
	// reports it. Empty is the tenant's default partition.
	Partition string
	// FailCount is how many failures the backend has recorded for the lease.
	FailCount int
	// Reason and Message say why a failed lease failed, in the backend's
	// fixed vocabulary. Both are empty for a lease that has not failed.
	Reason  string
	Message string
	// ConsecutiveFailures is how many failures in a row count towards
	// closing the lease, and BudgetExhausted whether they have closed it.
	// BudgetVerdict is the backend's verdict as it words it: VerdictRetry
	// for a lease it tracks and has not closed, and empty when it reports
	// no budget, as for a retained lease.
	ConsecutiveFailures int
	BudgetExhausted     bool
	BudgetVerdict       string
	// RetainedUntil is when the backend will destroy a retained lease's
	// data. Zero for a lease that is not retained, and for one a backend
	// keeps without an age limit.
	RetainedUntil time.Time
}

// StatusError is a response outside 2xx.
type StatusError struct {
	Status int
	// Code is the backend's machine-readable discriminator, when it sent one:
	// what kind of refusal, or what is wrong with a request it found invalid.
	Code    string
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("backend answered %d (code %q): %s", e.Status, e.Code, e.Message)
}

// Is makes a 404 match ErrNotFound.
func (e *StatusError) Is(target error) bool {
	return target == ErrNotFound && e.Status == http.StatusNotFound
}

// Client talks to one backend the way providerd does: over mTLS, with every
// request signed, and every mutation sent on the path bound to the backend's
// storage identity. It maps onto the 0.14 endpoints.
type Client struct {
	http    *http.Client
	baseURL string
	secret  string
	// providerUUID is the provider every lease this client creates belongs
	// to. It is fixed when the backend is started.
	providerUUID string
	storageID    backendidentity.ID
	callbacks    *placement.CallbackRouteFactory

	mu sync.Mutex
	// accepted is the callback URL of the last Apply or Restore the backend
	// accepted for each lease.
	accepted map[string]string
}

// Apply asks the backend to run the lease. The work is asynchronous: poll Get.
func (c *Client) Apply(ctx context.Context, spec Spec) error {
	payload, err := json.Marshal(spec.Manifest)
	if err != nil {
		return fmt.Errorf("encode manifest: %w", err)
	}
	operationURL, lifecycleURL, err := c.callbackURLs()
	if err != nil {
		return err
	}
	err = c.do(ctx, http.MethodPost, "/provision", true, backend.ProvisionRequest{
		LeaseUUID:            spec.LeaseUUID,
		Tenant:               spec.Tenant,
		ProviderUUID:         c.providerUUID,
		Items:                spec.items(),
		CallbackURL:          operationURL,
		LifecycleCallbackURL: lifecycleURL,
		Payload:              payload,
	}, nil)
	return c.noteAccepted(spec.LeaseUUID, operationURL, err)
}

// Get reports one lease, or ErrNotFound.
func (c *Client) Get(ctx context.Context, leaseUUID string) (Lease, error) {
	var info backend.ProvisionInfo
	if err := c.do(ctx, http.MethodGet, "/provisions/"+leaseUUID, false, nil, &info); err != nil {
		return Lease{}, err
	}
	return leaseOf(info), nil
}

// List reports every lease the backend holds, following its pagination: the
// leases it runs, then the retained ones with status "retained". 0.14 lists
// retained leases on an endpoint of their own, and keeps one listed until its
// data is gone, so a lease that lost its place to a cap stays listed for the
// moment its removal takes.
func (c *Client) List(ctx context.Context) ([]Lease, error) {
	var leases []Lease
	for cursor := ""; ; {
		var page backend.ListProvisionsResponse
		if err := c.do(ctx, http.MethodGet, "/provisions?"+pageQuery(cursor), false, nil, &page); err != nil {
			return nil, err
		}
		for _, info := range page.Provisions {
			leases = append(leases, leaseOf(info))
		}
		if cursor = page.Continue; cursor == "" {
			break
		}
	}
	for cursor := ""; ; {
		var page backend.ListRetentionsResponse
		if err := c.do(ctx, http.MethodGet, "/retentions?"+pageQuery(cursor), false, nil, &page); err != nil {
			return nil, err
		}
		for _, retained := range page.Retentions {
			leases = append(leases, Lease{UUID: retained.LeaseUUID, Status: string(backend.ProvisionStatusRetained)})
		}
		if cursor = page.Continue; cursor == "" {
			return leases, nil
		}
	}
}

// pageQuery asks for the page after cursor.
func pageQuery(cursor string) string {
	query := url.Values{"limit": {"1000"}}
	if cursor != "" {
		query.Set("continue", cursor)
	}
	return query.Encode()
}

// Close asks the backend to stop the lease and release or retain its data.
func (c *Client) Close(ctx context.Context, leaseUUID string) error {
	body := struct {
		LeaseUUID string `json:"lease_uuid"`
	}{leaseUUID}
	return c.do(ctx, http.MethodPost, "/deprovision", true, body, nil)
}

// Restore asks the backend to run spec's lease on the data retained for the
// closed lease from. The work is asynchronous: poll Get.
func (c *Client) Restore(ctx context.Context, spec Spec, from string) error {
	operationURL, lifecycleURL, err := c.callbackURLs()
	if err != nil {
		return err
	}
	err = c.do(ctx, http.MethodPost, "/restore", true, backend.RestoreRequest{
		LeaseUUID:            spec.LeaseUUID,
		FromLeaseUUID:        from,
		Tenant:               spec.Tenant,
		ProviderUUID:         c.providerUUID,
		Items:                spec.items(),
		CallbackURL:          operationURL,
		LifecycleCallbackURL: lifecycleURL,
	}, nil)
	return c.noteAccepted(spec.LeaseUUID, operationURL, err)
}

// noteAccepted remembers the callback URL of a command the backend accepted,
// and returns the command's error unchanged.
func (c *Client) noteAccepted(leaseUUID, operationURL string, err error) error {
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.accepted == nil {
		c.accepted = map[string]string{}
	}
	c.accepted[leaseUUID] = operationURL
	return nil
}

// lastAccepted is the callback URL of the last Apply or Restore the backend
// accepted for the lease, or empty.
func (c *Client) lastAccepted(leaseUUID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accepted[leaseUUID]
}

func leaseOf(info backend.ProvisionInfo) Lease {
	lease := Lease{
		UUID: info.LeaseUUID, Status: string(info.Status), Partition: info.Partition,
		FailCount: info.FailCount, Reason: string(info.Reason), Message: info.Message,
		RetainedUntil: info.RetainedUntil, Tenant: info.Tenant,
	}
	if budget := info.TerminalBudget; budget != nil {
		lease.ConsecutiveFailures = budget.ConsecutiveFailures
		lease.BudgetExhausted = budget.Verdict == backend.TerminalVerdictExhausted
		lease.BudgetVerdict = string(budget.Verdict)
	}
	return lease
}

// callbackURLs mints the callback pair of one operation with providerd's own
// route factory, so the sink receives the URLs a real providerd would.
func (c *Client) callbackURLs() (operationURL, lifecycleURL string, err error) {
	id, err := operation.ParseID(uuid.NewString())
	if err != nil {
		return "", "", fmt.Errorf("mint operation ID: %w", err)
	}
	pair, err := c.callbacks.ForOperation(id)
	if err != nil {
		return "", "", fmt.Errorf("mint callback URLs: %w", err)
	}
	return pair.OperationURL(), pair.LifecycleURL(), nil
}

// do sends one signed request. A mutation goes to the path bound to the
// backend's storage identity; every request names that identity in its query.
func (c *Client) do(ctx context.Context, method, path string, mutation bool, in, out any) error {
	target, err := url.Parse(c.baseURL + path)
	if err != nil {
		return fmt.Errorf("build request URL: %w", err)
	}
	if mutation {
		if target.Path, err = backendidentity.BoundPath(c.storageID, target.Path); err != nil {
			return fmt.Errorf("bind request path: %w", err)
		}
	}
	query := target.Query()
	query.Set(backendidentity.QueryParameter, c.storageID.String())
	target.RawQuery = query.Encode()

	var body []byte
	if in != nil {
		if body, err = json.Marshal(in); err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(c.secret, req, body))

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var failure struct {
			Error      string `json:"error"`
			Code       string `json:"code"`
			Validation string `json:"validation_code"`
		}
		if json.Unmarshal(data, &failure) != nil || failure.Error == "" {
			failure.Error = string(data)
		}
		return &StatusError{Status: resp.StatusCode, Code: cmp.Or(failure.Code, failure.Validation), Message: failure.Error}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}
