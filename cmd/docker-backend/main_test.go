package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/docker"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
)

const (
	testSecret               = "test-secret-that-is-at-least-32-chars!"
	handlerTestLeaseUUID     = "550e8400-e29b-41d4-a716-446655440000"
	handlerTestMaintenanceID = "6ba7b811-9dad-41d1-80b4-00c04fd430c8"
)

func TestNewIdentityBoundServerRejectsTypedNilBackend(t *testing.T) {
	t.Parallel()

	var typedNil *docker.Backend
	storageID, err := backendidentity.Parse("a8ff9194-0f55-4a31-854e-5f63b236ef3b")
	require.NoError(t, err)

	server, err := NewIdentityBoundServer(
		typedNil, testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize, storageID,
	)
	require.EqualError(t, err, "backend is required")
	assert.Nil(t, server)
}

func TestIdentityBoundServerOmitsIdentityWhenRuntimeAttestationIsUnavailable(t *testing.T) {
	t.Parallel()

	storageID, err := backendidentity.Parse("a8ff9194-0f55-4a31-854e-5f63b236ef3b")
	require.NoError(t, err)
	backendHealthCalled := false
	candidate := &mockBackend{
		VerifyStorageIdentityFunc: func(context.Context) error {
			return context.DeadlineExceeded
		},
		HealthFunc: func(context.Context) error {
			backendHealthCalled = true
			return nil
		},
	}
	server, err := NewIdentityBoundServer(
		candidate, testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize, storageID,
	)
	require.NoError(t, err)

	request := httptest.NewRequest(http.MethodGet,
		"/health?"+backendidentity.QueryParameter+"="+storageID.String(), nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)

	assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	assert.Empty(t, response.Header().Values(backendidentity.ResponseHeader))
	assert.False(t, backendHealthCalled,
		"runtime identity verification must fail before the substrate health probe")
}

func TestShutdownExitCode(t *testing.T) {
	tests := []struct {
		name                string
		startupErr          error
		shutdownErr         error
		storageAuthorityErr error
		want                int
	}{
		{name: "clean", want: 0},
		{name: "listener failed", startupErr: errors.New("listen"), want: 1},
		{name: "backend did not drain", shutdownErr: docker.ErrShutdownDrainTimeout, want: 1},
		{name: "storage authority withdrawn", storageAuthorityErr: backendidentity.ErrMutationOutcomeAmbiguous, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shutdownExitCode(tt.startupErr, tt.shutdownErr, tt.storageAuthorityErr))
		})
	}
}

func TestWaitForShutdownTrigger(t *testing.T) {
	t.Parallel()

	t.Run("signal", func(t *testing.T) {
		signals := make(chan os.Signal, 1)
		signals <- syscall.SIGTERM
		got := waitForShutdownTrigger(signals, nil, nil)
		assert.True(t, got.signaled)
		assert.NoError(t, got.serverErr)
		assert.NoError(t, got.storageAuthorityErr)
	})

	t.Run("listener failure", func(t *testing.T) {
		want := errors.New("listen failed")
		failures := make(chan error, 1)
		failures <- want
		got := waitForShutdownTrigger(nil, failures, nil)
		require.ErrorIs(t, got.serverErr, want)
		assert.False(t, got.signaled)
		assert.NoError(t, got.storageAuthorityErr)
	})

	t.Run("storage authority failure", func(t *testing.T) {
		want := fmt.Errorf("%w: pending xfs recovery", backendidentity.ErrMutationOutcomeAmbiguous)
		failures := make(chan error, 1)
		failures <- want
		got := waitForShutdownTrigger(nil, nil, failures)
		require.ErrorIs(t, got.storageAuthorityErr, want)
		assert.False(t, got.signaled)
		assert.NoError(t, got.serverErr)
	})
}

func TestTakePendingStorageAuthorityFailure(t *testing.T) {
	t.Parallel()

	want := fmt.Errorf("%w: pending xfs recovery", backendidentity.ErrMutationOutcomeAmbiguous)
	failures := make(chan error, 1)
	failures <- want
	require.ErrorIs(t, takePendingStorageAuthorityFailure(nil, failures), want)
	assert.NoError(t, takePendingStorageAuthorityFailure(nil, nil), "a nil test channel disables the poll")

	current := errors.New("already selected")
	extra := make(chan error, 1)
	extra <- want
	require.ErrorIs(t, takePendingStorageAuthorityFailure(current, extra), current)
	assert.Len(t, extra, 1, "an already-selected first cause must not be replaced")
}

func TestVerifySignature(t *testing.T) {
	body := []byte(`{"lease_uuid":"abc-123"}`)
	const method = "POST"
	const uri = "/provision"

	t.Run("valid signature", func(t *testing.T) {
		sig := hmacauth.Sign(testSecret, method, uri, body)
		assert.NoError(t, hmacauth.Verify(testSecret, method, uri, body, sig, 5*time.Minute))
	})

	t.Run("expired timestamp", func(t *testing.T) {
		sig := hmacauth.SignWithTime(testSecret, method, uri, body, time.Now().Add(-10*time.Minute))
		assert.Error(t, hmacauth.Verify(testSecret, method, uri, body, sig, 5*time.Minute))
	})

	t.Run("wrong secret", func(t *testing.T) {
		sig := hmacauth.Sign("wrong-secret-wrong-secret-wrong!", method, uri, body)
		assert.Error(t, hmacauth.Verify(testSecret, method, uri, body, sig, 5*time.Minute))
	})

	t.Run("tampered body", func(t *testing.T) {
		sig := hmacauth.Sign(testSecret, method, uri, body)
		assert.Error(t, hmacauth.Verify(testSecret, method, uri, []byte(`{"lease_uuid":"TAMPERED"}`), sig, 5*time.Minute))
	})

	t.Run("malformed signature missing sha256", func(t *testing.T) {
		sig := "t=1234567890"
		assert.Error(t, hmacauth.Verify(testSecret, method, uri, body, sig, 5*time.Minute))
	})

	t.Run("malformed signature missing timestamp", func(t *testing.T) {
		assert.Error(t, hmacauth.Verify(testSecret, method, uri, body, "sha256=abc123", 5*time.Minute))
	})
}

// testStorageIdentity is the storage identity every test server is bound to.
var testStorageIdentity = func() backendidentity.ID {
	id, err := backendidentity.Parse("a8ff9194-0f55-4a31-854e-5f63b236ef3b")
	if err != nil {
		panic(err)
	}
	return id
}()

// testBoundPath is the path providerd sends a mutation to: under the bound
// prefix, naming the test server's storage identity.
func testBoundPath(operation string) string {
	return backendidentity.BoundPathPrefix + testStorageIdentity.String() + "/" + operation
}

// newTestHandler creates a Handler whose backend answers only the storage
// identity check.
//
// Tests for middleware (HMAC auth) and parameter validation (tail limits)
// exercise code paths that reject requests before calling backend methods. For
// tests where validation passes, use assert.Panics to verify the request
// reached the backend: every other mockBackend method panics when it is not
// configured.
func newTestHandler() http.Handler {
	return newMockHandler(&mockBackend{})
}

func TestGetLogs_TailExceedsMax(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", fmt.Sprintf("/logs/lease-1?tail=%d", maxTailLines+1), nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "must not exceed")
}

func TestGetLogs_TailAtMax(t *testing.T) {
	// Tail exactly at the limit should pass validation. The handler will then
	// call s.backend.GetLogs which panics with a nil backend, so we recover.
	handler := newTestHandler()

	req := httptest.NewRequest("GET", fmt.Sprintf("/logs/lease-1?tail=%d", maxTailLines), nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	assert.Panics(t, func() {
		handler.ServeHTTP(w, req)
	}, "expected panic from nil backend after passing validation")
}

func TestGetLogs_TailNegative(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/logs/lease-1?tail=-5", nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "positive integer")
}

func TestGetLogs_TailDefault(t *testing.T) {
	// No tail parameter should pass validation (defaults to 100) and reach the backend.
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/logs/lease-1", nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	assert.Panics(t, func() {
		handler.ServeHTTP(w, req)
	}, "expected panic from nil backend after passing validation")
}

// --- HMAC auth on GET endpoints ---

func TestGetInfo_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	t.Run("missing signature returns 401", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/info/lease-1", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Contains(t, w.Body.String(), "missing signature")
	})

	t.Run("wrong secret returns 401", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/info/lease-1", nil)
		req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign("wrong-secret-wrong-secret-wrong!", req.Method, req.URL.RequestURI(), nil))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Contains(t, w.Body.String(), "invalid signature")
	})

	t.Run("valid signature passes auth", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/info/lease-1", nil)
		req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))
		w := httptest.NewRecorder()
		// Passes auth, panics on nil backend — that's expected.
		assert.Panics(t, func() { handler.ServeHTTP(w, req) })
	})
}

func TestGetLogs_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/logs/lease-1", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestGetProvision_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/provisions/lease-1", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestGetProvision_PassesAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/provisions/lease-1", nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	// Passes auth, panics on nil backend — expected.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

func TestListProvisions_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/provisions", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestHealth_NoAuthRequired(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/health", nil)
	w := httptest.NewRecorder()
	// Passes without auth, panics on nil backend.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

func TestStats_NoAuthRequired(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/stats", nil)
	w := httptest.NewRecorder()
	// Passes without auth, panics on nil backend.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

// --- Restart handler tests ---

func TestRestart_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("POST", testBoundPath("restart"), strings.NewReader(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","callback_url":"http://localhost/callbacks/provision"}`))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestRestart_MissingLeaseUUID(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"callback_url":"http://localhost/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("restart"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "lease_uuid is required")
}

func TestRestart_MissingCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8"}`)
	req := httptest.NewRequest("POST", testBoundPath("restart"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "callback_url is required")
}

func TestRestart_MissingMaintenanceID(t *testing.T) {
	handler := newTestHandler()
	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","callback_url":"http://localhost/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("restart"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "maintenance_id")
}

func TestRestart_InvalidCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","callback_url":"ftp://invalid/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("restart"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "invalid callback_url")
}

func TestRestart_PassesValidation(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","callback_url":"http://localhost/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("restart"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	// Passes validation, panics on nil backend.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

// --- ReconcileCustomDomain handler tests ---

func TestReconcileCustomDomain_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), strings.NewReader(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000"}`))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestReconcileCustomDomain_MissingLeaseUUID(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{}`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "lease_uuid is required")
}

func TestReconcileCustomDomain_InvalidJSON(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`not json`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "invalid request body")
}

func TestReconcileCustomDomain_DispatchesToBackendAndReturns204(t *testing.T) {
	// End-to-end happy path through the handler: signed request with a valid
	// body reaches the backend and the handler returns 204 No Content. Use a
	// recording mockBackend so we can verify the dispatched arguments.
	var (
		mu              sync.Mutex
		seenLeaseUUID   string
		seenItems       []backend.LeaseItem
		invocationCount int
	)
	mb := &mockBackend{
		ReconcileCustomDomainFunc: func(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
			mu.Lock()
			defer mu.Unlock()
			invocationCount++
			seenLeaseUUID = leaseUUID
			seenItems = append([]backend.LeaseItem(nil), items...)
			return nil
		},
	}

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","items":[{"sku":"docker-small","quantity":1,"service_name":"web","custom_domain":"foo.example.com"}]}`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()

	newMockHandler(mb).ServeHTTP(w, req)

	assert.Equal(t, http.StatusNoContent, w.Code)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, invocationCount, "backend.ReconcileCustomDomain should be called exactly once")
	assert.Equal(t, handlerTestLeaseUUID, seenLeaseUUID)
	require.Len(t, seenItems, 1)
	assert.Equal(t, "web", seenItems[0].ServiceName)
	assert.Equal(t, "foo.example.com", seenItems[0].CustomDomain)
}

func TestReconcileCustomDomain_BackendErrorReturns500(t *testing.T) {
	mb := &mockBackend{
		ReconcileCustomDomainFunc: func(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
			return assert.AnError
		},
	}

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000"}`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()

	newMockHandler(mb).ServeHTTP(w, req)

	assert.Equal(t, http.StatusInternalServerError, w.Code)
}

func TestReconcileCustomDomain_NotProvisionedReturns404(t *testing.T) {
	// ErrNotProvisioned must surface as 404 so HTTPClient can map it back
	// to the typed error, which the providerd-side circuit breaker exempts
	// from the trip count via IsSuccessful. Collapsing it into 500 would
	// trip the CB on routine reconcile-tick races where the lease was
	// concurrently deprovisioned.
	mb := &mockBackend{
		ReconcileCustomDomainFunc: func(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
			return backend.ErrNotProvisioned
		},
	}

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000"}`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()

	newMockHandler(mb).ServeHTTP(w, req)

	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "not provisioned")
}

func TestReconcileCustomDomain_InvalidStateReturns409(t *testing.T) {
	// Same rationale as the 404 path: ErrInvalidState is a benign race when
	// the lease's status flipped between our pre-check and Restart's own
	// check, and providerd's circuit breaker exempts it. 409 keeps the
	// signal typed across the wire.
	mb := &mockBackend{
		ReconcileCustomDomainFunc: func(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
			return backend.ErrInvalidState
		},
	}

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000"}`)
	req := httptest.NewRequest("POST", testBoundPath("reconcile_custom_domain"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()

	newMockHandler(mb).ServeHTTP(w, req)

	assert.Equal(t, http.StatusConflict, w.Code)
	assert.Contains(t, w.Body.String(), "invalid state")
}

// --- Update handler tests ---

func TestUpdate_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("POST", testBoundPath("update"), strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestUpdate_MissingLeaseUUID(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"callback_url":"http://localhost/callbacks/provision","payload":"eyJpbWFnZSI6Im5naW54In0="}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "lease_uuid is required")
}

func TestUpdate_MissingCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","payload":"eyJpbWFnZSI6Im5naW54In0="}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "callback_url is required")
}

func TestUpdate_MissingMaintenanceID(t *testing.T) {
	handler := newTestHandler()
	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","callback_url":"http://localhost/callbacks/provision","payload":"eyJpbWFnZSI6Im5naW54In0="}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "maintenance_id")
}

func TestUpdate_MissingPayload(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","callback_url":"http://localhost/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "payload is required")
}

func TestUpdate_InvalidCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","callback_url":"ftp://invalid","payload":"eyJpbWFnZSI6Im5naW54In0="}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "invalid callback_url")
}

func TestUpdate_PassesValidation(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"550e8400-e29b-41d4-a716-446655440000","maintenance_id":"6ba7b811-9dad-41d1-80b4-00c04fd430c8","callback_url":"http://localhost/callbacks/provision","payload":"eyJpbWFnZSI6Im5naW54In0="}`)
	req := httptest.NewRequest("POST", testBoundPath("update"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	// Passes validation, panics on nil backend.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

// --- GetReleases handler tests ---

func TestGetReleases_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/releases/lease-1", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestGetReleases_PassesAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("GET", "/releases/lease-1", nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))

	w := httptest.NewRecorder()
	// Passes auth, panics on nil backend.
	assert.Panics(t, func() { handler.ServeHTTP(w, req) })
}

// --- mockBackend and helpers for handler logic tests ---

type mockBackend struct {
	ProvisionFunc             func(ctx context.Context, req backend.ProvisionRequest) error
	DeprovisionFunc           func(ctx context.Context, leaseUUID string) error
	GetInfoFunc               func(ctx context.Context, leaseUUID string) (*backend.LeaseInfo, error)
	GetLogsFunc               func(ctx context.Context, leaseUUID string, tail int) (map[string]string, error)
	GetProvisionFunc          func(ctx context.Context, leaseUUID string) (*backend.ProvisionInfo, error)
	ListProvisionsFunc        func(ctx context.Context) ([]backend.ProvisionInfo, error)
	ListProvisionsPageFunc    func(ctx context.Context, after string, limit int) ([]backend.ProvisionInfo, string, error)
	LookupProvisionsFunc      func(ctx context.Context, uuids []string) ([]backend.ProvisionInfo, error)
	RestartFunc               func(ctx context.Context, req backend.RestartRequest) error
	UpdateFunc                func(ctx context.Context, req backend.UpdateRequest) error
	RestoreFunc               func(ctx context.Context, req backend.RestoreRequest) error
	ListRetentionsFunc        func(ctx context.Context) ([]backend.RetainedLease, error)
	ListRetentionsPageFunc    func(ctx context.Context, after string, limit int) ([]backend.RetainedLease, string, error)
	ReconcileCustomDomainFunc func(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error
	StartRuntimeRefreshFunc   func(ctx context.Context) (docker.RuntimeRefreshStatus, error)
	RuntimeRefreshStatusFunc  func(ctx context.Context) (docker.RuntimeRefreshStatus, error)
	GetReleasesFunc           func(ctx context.Context, leaseUUID string) ([]backend.ReleaseInfo, error)
	VerifyStorageIdentityFunc func(context.Context) error
	HealthFunc                func(ctx context.Context) error
	StatsFunc                 func() shared.ResourceStats
}

func (m *mockBackend) Provision(ctx context.Context, req backend.ProvisionRequest) error {
	if m.ProvisionFunc == nil {
		panic("mockBackend.Provision called but not configured")
	}
	return m.ProvisionFunc(ctx, req)
}

func (m *mockBackend) Deprovision(ctx context.Context, leaseUUID string) error {
	if m.DeprovisionFunc == nil {
		panic("mockBackend.Deprovision called but not configured")
	}
	return m.DeprovisionFunc(ctx, leaseUUID)
}

func (m *mockBackend) GetInfo(ctx context.Context, leaseUUID string) (*backend.LeaseInfo, error) {
	if m.GetInfoFunc == nil {
		panic("mockBackend.GetInfo called but not configured")
	}
	return m.GetInfoFunc(ctx, leaseUUID)
}

func (m *mockBackend) GetLogs(ctx context.Context, leaseUUID string, tail int) (map[string]string, error) {
	if m.GetLogsFunc == nil {
		panic("mockBackend.GetLogs called but not configured")
	}
	return m.GetLogsFunc(ctx, leaseUUID, tail)
}

func (m *mockBackend) GetProvision(ctx context.Context, leaseUUID string) (*backend.ProvisionInfo, error) {
	if m.GetProvisionFunc == nil {
		panic("mockBackend.GetProvision called but not configured")
	}
	return m.GetProvisionFunc(ctx, leaseUUID)
}

func (m *mockBackend) ListProvisions(ctx context.Context) ([]backend.ProvisionInfo, error) {
	if m.ListProvisionsFunc == nil {
		panic("mockBackend.ListProvisions called but not configured")
	}
	return m.ListProvisionsFunc(ctx)
}

// ListProvisionsPage defaults to ListProvisions + PaginateProvisions (mirroring
// the real backend), so tests that only set ListProvisionsFunc exercise the
// paged handler path unchanged. Set ListProvisionsPageFunc to override.
func (m *mockBackend) ListProvisionsPage(ctx context.Context, after string, limit int) ([]backend.ProvisionInfo, string, error) {
	if m.ListProvisionsPageFunc != nil {
		return m.ListProvisionsPageFunc(ctx, after, limit)
	}
	all, err := m.ListProvisions(ctx)
	if err != nil {
		return nil, "", err
	}
	page, next := backend.PaginateProvisions(all, after, limit)
	return page, next, nil
}

// ListRetentionsPage defaults to ListRetentions + PaginateRetentions (mirroring
// the docker backend's fallback), so tests that only set ListRetentionsFunc
// exercise the paged handler path unchanged. Set ListRetentionsPageFunc to override.
func (m *mockBackend) ListRetentionsPage(ctx context.Context, after string, limit int) ([]backend.RetainedLease, string, error) {
	if m.ListRetentionsPageFunc != nil {
		return m.ListRetentionsPageFunc(ctx, after, limit)
	}
	all, err := m.ListRetentions(ctx)
	if err != nil {
		return nil, "", err
	}
	page, next := backend.PaginateRetentions(all, after, limit)
	return page, next, nil
}

func (m *mockBackend) LookupProvisions(ctx context.Context, uuids []string) ([]backend.ProvisionInfo, error) {
	if m.LookupProvisionsFunc == nil {
		panic("mockBackend.LookupProvisions called but not configured")
	}
	return m.LookupProvisionsFunc(ctx, uuids)
}

func (m *mockBackend) Restart(ctx context.Context, req backend.RestartRequest) error {
	if m.RestartFunc == nil {
		panic("mockBackend.Restart called but not configured")
	}
	return m.RestartFunc(ctx, req)
}

func (m *mockBackend) Update(ctx context.Context, req backend.UpdateRequest) error {
	if m.UpdateFunc == nil {
		panic("mockBackend.Update called but not configured")
	}
	return m.UpdateFunc(ctx, req)
}

func (m *mockBackend) Restore(ctx context.Context, req backend.RestoreRequest) error {
	if m.RestoreFunc == nil {
		panic("mockBackend.Restore called but not configured")
	}
	return m.RestoreFunc(ctx, req)
}

func (m *mockBackend) ListRetentions(ctx context.Context) ([]backend.RetainedLease, error) {
	if m.ListRetentionsFunc == nil {
		panic("mockBackend.ListRetentions called but not configured")
	}
	return m.ListRetentionsFunc(ctx)
}

func (m *mockBackend) StartRuntimeRefresh(ctx context.Context) (docker.RuntimeRefreshStatus, error) {
	if m.StartRuntimeRefreshFunc == nil {
		panic("mockBackend.StartRuntimeRefresh called but not configured")
	}
	return m.StartRuntimeRefreshFunc(ctx)
}

func (m *mockBackend) RuntimeRefreshStatus(ctx context.Context) (docker.RuntimeRefreshStatus, error) {
	if m.RuntimeRefreshStatusFunc == nil {
		panic("mockBackend.RuntimeRefreshStatus called but not configured")
	}
	return m.RuntimeRefreshStatusFunc(ctx)
}

func (m *mockBackend) ReconcileCustomDomain(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
	if m.ReconcileCustomDomainFunc == nil {
		// No-op default — most tests don't exercise this method, and the
		// reconciler hits the endpoint on every healthy active lease.
		return nil
	}
	return m.ReconcileCustomDomainFunc(ctx, leaseUUID, items)
}

func (m *mockBackend) GetReleases(ctx context.Context, leaseUUID string) ([]backend.ReleaseInfo, error) {
	if m.GetReleasesFunc == nil {
		panic("mockBackend.GetReleases called but not configured")
	}
	return m.GetReleasesFunc(ctx, leaseUUID)
}

func (m *mockBackend) Health(ctx context.Context) error {
	if m.HealthFunc == nil {
		panic("mockBackend.Health called but not configured")
	}
	return m.HealthFunc(ctx)
}

func (m *mockBackend) VerifyStorageIdentity(ctx context.Context) error {
	if m.VerifyStorageIdentityFunc == nil {
		panic("mockBackend.VerifyStorageIdentity called but not configured")
	}
	return m.VerifyStorageIdentityFunc(ctx)
}

func (m *mockBackend) Stats() shared.ResourceStats {
	if m.StatsFunc == nil {
		panic("mockBackend.Stats called but not configured")
	}
	return m.StatsFunc()
}

// newMockHandler creates a Handler backed by the given mockBackend, bound to
// testStorageIdentity as production binds its server. Its storage identity
// check passes unless the test configures one.
func newMockHandler(mb *mockBackend) http.Handler {
	if mb.VerifyStorageIdentityFunc == nil {
		mb.VerifyStorageIdentityFunc = func(context.Context) error { return nil }
	}
	s, err := NewIdentityBoundServer(mb, testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize, testStorageIdentity)
	if err != nil {
		panic(err)
	}
	return s.Handler()
}

// signedPostRequest creates a POST request with a valid HMAC signature.
func signedPostRequest(path, body string) *http.Request {
	b := []byte(body)
	req := httptest.NewRequest("POST", path, bytes.NewReader(b))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), b))
	return req
}

// signedGetRequest creates a GET request with a valid HMAC signature.
func signedGetRequest(path string) *http.Request {
	req := httptest.NewRequest("GET", path, nil)
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), nil))
	return req
}

func TestMutatingHandlersRejectNoncanonicalLeaseUUIDBeforeDispatch(t *testing.T) {
	const sourceUUID = "6ba7b811-9dad-41d1-80b4-00c04fd430c8"
	for _, test := range []struct {
		name string
		path string
		body string
	}{
		{"provision", testBoundPath("provision"), `{"lease_uuid":"lease-1","callback_url":"http://localhost/callbacks/provision","items":[{"sku":"docker-micro","quantity":1}]}`},
		{"deprovision", testBoundPath("deprovision"), `{"lease_uuid":"lease-1"}`},
		{"restart", testBoundPath("restart"), `{"lease_uuid":"lease-1","callback_url":"http://localhost/callbacks/provision"}`},
		{"update", testBoundPath("update"), `{"lease_uuid":"lease-1","callback_url":"http://localhost/callbacks/provision","payload":"e30="}`},
		{"reconcile custom domain", testBoundPath("reconcile_custom_domain"), `{"lease_uuid":"lease-1"}`},
		{"restore target", testBoundPath("restore"), fmt.Sprintf(`{"lease_uuid":"lease-1","from_lease_uuid":%q,"callback_url":"http://localhost/callbacks/provision"}`, sourceUUID)},
		{"restore source", testBoundPath("restore"), fmt.Sprintf(`{"lease_uuid":%q,"from_lease_uuid":"lease-1","callback_url":"http://localhost/callbacks/provision"}`, handlerTestLeaseUUID)},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			newTestHandler().ServeHTTP(response, signedPostRequest(test.path, test.body))
			assert.Equal(t, http.StatusBadRequest, response.Code)
			assert.Contains(t, response.Body.String(), "canonical non-nil UUID")
		})
	}
}

// A mutation is served only under the storage-identity-bound prefix. The bare
// paths a v0.13 provider used are not routes: a signed request to one is
// refused by the router and never reaches the backend, whose unconfigured
// methods would panic.
func TestBareMutationPathsAreNotServed(t *testing.T) {
	for _, operation := range []string{
		"provision", "deprovision", "restart", "update", "restore", "reconcile_custom_domain", "runtime_refresh",
	} {
		t.Run(operation, func(t *testing.T) {
			response := httptest.NewRecorder()
			newTestHandler().ServeHTTP(response, signedPostRequest("/"+operation, `{"lease_uuid":"`+handlerTestLeaseUUID+`"}`))
			assert.Contains(t, []int{http.StatusNotFound, http.StatusMethodNotAllowed}, response.Code, response.Body.String())
		})
	}
}

// --- Handler logic tests (using mockBackend) ---

func TestHandleProvision(t *testing.T) {
	validBody := fmt.Sprintf(`{"lease_uuid":%q,"callback_url":"http://localhost/callbacks/provision","items":[{"sku":"docker-micro","quantity":1}]}`, handlerTestLeaseUUID)

	t.Run("success returns 202", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(_ context.Context, req backend.ProvisionRequest) error {
				assert.Equal(t, handlerTestLeaseUUID, req.LeaseUUID)
				return nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusAccepted, w.Code)
		var resp backend.ProvisionResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, handlerTestLeaseUUID, resp.ProvisionID)
	})

	t.Run("ErrAlreadyProvisioned returns 409", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("wrap: %w", backend.ErrAlreadyProvisioned)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.Contains(t, w.Body.String(), "already provisioned")
	})

	t.Run("ErrUnknownSKU returns 400 with validation_code", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("bad sku: %w", backend.ErrUnknownSKU)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		var errResp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &errResp))
		assert.Equal(t, backend.ValidationCodeUnknownSKU, errResp.ValidationCode)
	})

	t.Run("ErrInvalidManifest returns 400 with validation_code", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("bad manifest: %w", backend.ErrInvalidManifest)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		var errResp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &errResp))
		assert.Equal(t, backend.ValidationCodeInvalidManifest, errResp.ValidationCode)
	})

	t.Run("ErrImageNotAllowed returns 400 with validation_code", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("blocked: %w", backend.ErrImageNotAllowed)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		var errResp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &errResp))
		assert.Equal(t, backend.ValidationCodeImageNotAllowed, errResp.ValidationCode)
	})

	t.Run("ErrInsufficientResources returns 503", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("no capacity: %w", backend.ErrInsufficientResources)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		var resp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, backend.CodeInsufficientResources, resp.Code)
	})

	t.Run("operation receipt capacity returns definitive coded 503", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return &shared.OperationReceiptCapacityError{Limit: 100_000}
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		var resp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, backend.CodeInsufficientResources, resp.Code)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			ProvisionFunc: func(context.Context, backend.ProvisionRequest) error {
				return fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("provision"), validBody))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleDeprovision(t *testing.T) {
	validBody := fmt.Sprintf(`{"lease_uuid":%q}`, handlerTestLeaseUUID)

	t.Run("success returns 200", func(t *testing.T) {
		mb := &mockBackend{
			DeprovisionFunc: func(_ context.Context, leaseUUID string) error {
				assert.Equal(t, handlerTestLeaseUUID, leaseUUID)
				return nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("deprovision"), validBody))

		assert.Equal(t, http.StatusOK, w.Code)
		var resp StatusResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "ok", resp.Status)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			DeprovisionFunc: func(context.Context, string) error {
				return fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("deprovision"), validBody))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})

	// The close runs on the backend's lifetime; the request only waits for it,
	// and must answer before providerd's request timeout.
	t.Run("waits at most the deprovision response budget", func(t *testing.T) {
		var deadline time.Time
		var bounded bool
		mb := &mockBackend{
			DeprovisionFunc: func(ctx context.Context, _ string) error {
				deadline, bounded = ctx.Deadline()
				return nil
			},
		}
		started := time.Now()
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("deprovision"), validBody))
		finished := time.Now()

		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, bounded, "the backend's wait must be bounded")
		assert.WithinRange(t, deadline,
			started.Add(backend.DeprovisionResponseBudget), finished.Add(backend.DeprovisionResponseBudget))
	})

	// The budget starts before the storage identity check, so a request queued
	// behind a slow verification still answers in time.
	t.Run("budget covers the storage identity check", func(t *testing.T) {
		identity, err := backendidentity.Parse("a8ff9194-0f55-4a31-854e-5f63b236ef3b")
		require.NoError(t, err)
		for _, path := range []string{backendidentity.BoundPathPrefix + identity.String() + "/deprovision"} {
			var deadline time.Time
			var bounded bool
			mb := &mockBackend{
				VerifyStorageIdentityFunc: func(ctx context.Context) error {
					deadline, bounded = ctx.Deadline()
					return nil
				},
				DeprovisionFunc: func(context.Context, string) error { return nil },
			}
			server, err := NewIdentityBoundServer(mb, testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize, identity)
			require.NoError(t, err)
			started := time.Now()
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, signedPostRequest(path, validBody))
			finished := time.Now()

			require.Equal(t, http.StatusOK, w.Code, path)
			require.True(t, bounded, "%s: the identity check must run under the response budget", path)
			assert.WithinRange(t, deadline,
				started.Add(backend.DeprovisionResponseBudget), finished.Add(backend.DeprovisionResponseBudget), path)
		}
	})
}

func TestHandleGetInfo(t *testing.T) {
	t.Run("success returns 200 with LeaseInfo", func(t *testing.T) {
		info := &backend.LeaseInfo{Host: "example.com"}
		mb := &mockBackend{
			GetInfoFunc: func(_ context.Context, leaseUUID string) (*backend.LeaseInfo, error) {
				assert.Equal(t, "lease-1", leaseUUID)
				return info, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/info/lease-1"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got backend.LeaseInfo
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, "example.com", got.Host)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			GetInfoFunc: func(context.Context, string) (*backend.LeaseInfo, error) {
				return nil, backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/info/lease-1"))

		assert.Equal(t, http.StatusNotFound, w.Code)
		assert.Contains(t, w.Body.String(), "not provisioned")
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			GetInfoFunc: func(context.Context, string) (*backend.LeaseInfo, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/info/lease-1"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleGetLogs(t *testing.T) {
	t.Run("success with default tail returns 200", func(t *testing.T) {
		mb := &mockBackend{
			GetLogsFunc: func(_ context.Context, leaseUUID string, tail int) (map[string]string, error) {
				assert.Equal(t, "lease-1", leaseUUID)
				assert.Equal(t, 100, tail) // default
				return map[string]string{"container-1": "log output"}, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/logs/lease-1"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got map[string]string
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, "log output", got["container-1"])
	})

	t.Run("success with custom tail", func(t *testing.T) {
		mb := &mockBackend{
			GetLogsFunc: func(_ context.Context, _ string, tail int) (map[string]string, error) {
				assert.Equal(t, 50, tail)
				return map[string]string{"c": "ok"}, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/logs/lease-1?tail=50"))

		assert.Equal(t, http.StatusOK, w.Code)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			GetLogsFunc: func(context.Context, string, int) (map[string]string, error) {
				return nil, backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/logs/lease-1"))

		assert.Equal(t, http.StatusNotFound, w.Code)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			GetLogsFunc: func(context.Context, string, int) (map[string]string, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/logs/lease-1"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleGetProvision(t *testing.T) {
	t.Run("success returns 200 with ProvisionInfo", func(t *testing.T) {
		info := &backend.ProvisionInfo{
			LeaseUUID: "lease-1",
			Status:    backend.ProvisionStatusReady,
		}
		mb := &mockBackend{
			GetProvisionFunc: func(_ context.Context, leaseUUID string) (*backend.ProvisionInfo, error) {
				assert.Equal(t, "lease-1", leaseUUID)
				return info, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions/lease-1"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got backend.ProvisionInfo
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Equal(t, backend.ProvisionStatusReady, got.Status)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			GetProvisionFunc: func(context.Context, string) (*backend.ProvisionInfo, error) {
				return nil, backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions/lease-1"))

		assert.Equal(t, http.StatusNotFound, w.Code)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			GetProvisionFunc: func(context.Context, string) (*backend.ProvisionInfo, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions/lease-1"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleListProvisions(t *testing.T) {
	t.Run("success with items returns 200", func(t *testing.T) {
		items := []backend.ProvisionInfo{
			{LeaseUUID: "lease-1", Status: backend.ProvisionStatusReady},
			{LeaseUUID: "lease-2", Status: backend.ProvisionStatusProvisioning},
		}
		mb := &mockBackend{
			ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) {
				return items, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got backend.ListProvisionsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Len(t, got.Provisions, 2)
	})

	t.Run("success empty returns 200", func(t *testing.T) {
		mb := &mockBackend{
			ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) {
				return nil, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got backend.ListProvisionsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Empty(t, got.Provisions)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleListProvisions_Filtered(t *testing.T) {
	const u1 = "01234567-89ab-cdef-0123-456789abcdef"
	const u2 = "abcdef01-2345-6789-abcd-ef0123456789"
	const u3 = "12345678-1234-1234-1234-123456789abc"

	t.Run("filter returns subset", func(t *testing.T) {
		mb := &mockBackend{
			LookupProvisionsFunc: func(_ context.Context, uuids []string) ([]backend.ProvisionInfo, error) {
				assert.Equal(t, []string{u1, u2}, uuids)
				return []backend.ProvisionInfo{
					{LeaseUUID: u1, Status: backend.ProvisionStatusReady},
				}, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?lease_uuid="+u1+"&lease_uuid="+u2))

		assert.Equal(t, http.StatusOK, w.Code)
		var got backend.ListProvisionsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Len(t, got.Provisions, 1)
		assert.Equal(t, u1, got.Provisions[0].LeaseUUID)
	})

	t.Run("unknown leases omitted (empty result)", func(t *testing.T) {
		mb := &mockBackend{
			LookupProvisionsFunc: func(context.Context, []string) ([]backend.ProvisionInfo, error) {
				return nil, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?lease_uuid="+u3))

		assert.Equal(t, http.StatusOK, w.Code)
		// Verify the wire format is `[]` not `null` for an empty slice.
		assert.Contains(t, w.Body.String(), `"provisions":[]`,
			"empty filtered result should serialize as [] not null")
	})

	t.Run("rejects empty filter value", func(t *testing.T) {
		mb := &mockBackend{}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?lease_uuid="))

		assert.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("rejects bad UUID", func(t *testing.T) {
		mb := &mockBackend{}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?lease_uuid=not-a-uuid"))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Contains(t, w.Body.String(), "invalid lease_uuid")
	})

	t.Run("rejects over cap", func(t *testing.T) {
		mb := &mockBackend{}
		// Build a query with MaxLookupUUIDs+1 valid UUIDs.
		path := "/provisions?"
		for i := 0; i <= backend.MaxLookupUUIDs; i++ {
			if i > 0 {
				path += "&"
			}
			path += "lease_uuid=" + u1
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest(path))

		assert.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("requires auth", func(t *testing.T) {
		mb := &mockBackend{}
		req := httptest.NewRequest("GET", "/provisions?lease_uuid="+u1, nil)
		// No HMAC signature header.
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
	})

	t.Run("backend error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			LookupProvisionsFunc: func(context.Context, []string) ([]backend.ProvisionInfo, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?lease_uuid="+u1))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleRestart(t *testing.T) {
	validBody := fmt.Sprintf(`{"lease_uuid":%q,"maintenance_id":%q,"callback_url":"http://localhost/callbacks/provision"}`, handlerTestLeaseUUID, handlerTestMaintenanceID)

	t.Run("success returns 202", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(_ context.Context, req backend.RestartRequest) error {
				assert.Equal(t, handlerTestLeaseUUID, req.LeaseUUID)
				assert.Equal(t, handlerTestMaintenanceID, req.MaintenanceID.String())
				return nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusAccepted, w.Code)
		var resp StatusResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "restarting", resp.Status)
	})

	t.Run("capacity refusal returns coded 503", func(t *testing.T) {
		mb := &mockBackend{RestartFunc: func(context.Context, backend.RestartRequest) error {
			return backend.ErrInsufficientResources
		}}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))
		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		var response ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		assert.Equal(t, backend.CodeInsufficientResources, response.Code)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(context.Context, backend.RestartRequest) error {
				return backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusNotFound, w.Code)
	})

	t.Run("ErrInvalidState returns 409", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(context.Context, backend.RestartRequest) error {
				return backend.ErrInvalidState
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.Contains(t, w.Body.String(), "invalid state for restart")
	})

	t.Run("an expired restart returns the coded 409", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(context.Context, backend.RestartRequest) error {
				return fmt.Errorf("probe restart maintenance replay: %w", backend.ErrMaintenanceExpired)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.JSONEq(t, `{"error":"restart is older than the lease's retained maintenance history","code":"maintenance_expired"}`, w.Body.String())
	})

	t.Run("ErrValidation returns 400", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(context.Context, backend.RestartRequest) error {
				return fmt.Errorf("%w: invalid lifecycle callback URL", backend.ErrValidation)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Contains(t, w.Body.String(), "invalid lifecycle callback URL")
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			RestartFunc: func(context.Context, backend.RestartRequest) error {
				return fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restart"), validBody))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleUpdate(t *testing.T) {
	validBody := fmt.Sprintf(`{"lease_uuid":%q,"maintenance_id":%q,"callback_url":"http://localhost/callbacks/provision","payload":"eyJpbWFnZSI6Im5naW54In0="}`, handlerTestLeaseUUID, handlerTestMaintenanceID)

	t.Run("success returns 202", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(_ context.Context, req backend.UpdateRequest) error {
				assert.Equal(t, handlerTestLeaseUUID, req.LeaseUUID)
				assert.Equal(t, handlerTestMaintenanceID, req.MaintenanceID.String())
				return nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusAccepted, w.Code)
		var resp StatusResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "updating", resp.Status)
	})

	t.Run("capacity refusal returns coded 503", func(t *testing.T) {
		mb := &mockBackend{UpdateFunc: func(context.Context, backend.UpdateRequest) error {
			return backend.ErrInsufficientResources
		}}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))
		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		var response ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		assert.Equal(t, backend.CodeInsufficientResources, response.Code)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusNotFound, w.Code)
	})

	t.Run("ErrInvalidState returns 409", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return backend.ErrInvalidState
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.Contains(t, w.Body.String(), "invalid state for update")
	})

	t.Run("an expired update returns the coded 409", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return fmt.Errorf("publish durable update maintenance intent: %w", backend.ErrMaintenanceExpired)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.JSONEq(t, `{"error":"update is older than the lease's retained maintenance history","code":"maintenance_expired"}`, w.Body.String())
	})

	t.Run("ErrUnknownSKU returns 400 with validation_code", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return fmt.Errorf("bad: %w", backend.ErrUnknownSKU)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		var errResp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &errResp))
		assert.Equal(t, backend.ValidationCodeUnknownSKU, errResp.ValidationCode)
	})

	t.Run("ErrInvalidManifest returns 400 with validation_code", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return fmt.Errorf("bad: %w", backend.ErrInvalidManifest)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
		var errResp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &errResp))
		assert.Equal(t, backend.ValidationCodeInvalidManifest, errResp.ValidationCode)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			UpdateFunc: func(context.Context, backend.UpdateRequest) error {
				return fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("update"), validBody))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleGetReleases(t *testing.T) {
	t.Run("success with releases returns 200", func(t *testing.T) {
		releases := []backend.ReleaseInfo{
			{Version: 1, Image: "nginx:1.0", Status: "ready"},
			{Version: 2, Image: "nginx:2.0", Status: "ready"},
		}
		mb := &mockBackend{
			GetReleasesFunc: func(_ context.Context, leaseUUID string) ([]backend.ReleaseInfo, error) {
				assert.Equal(t, "lease-1", leaseUUID)
				return releases, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/releases/lease-1"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got []backend.ReleaseInfo
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Len(t, got, 2)
		assert.Equal(t, "nginx:2.0", got[1].Image)
	})

	t.Run("success empty returns 200", func(t *testing.T) {
		mb := &mockBackend{
			GetReleasesFunc: func(context.Context, string) ([]backend.ReleaseInfo, error) {
				return []backend.ReleaseInfo{}, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/releases/lease-1"))

		assert.Equal(t, http.StatusOK, w.Code)
		var got []backend.ReleaseInfo
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		assert.Empty(t, got)
	})

	t.Run("ErrNotProvisioned returns 404", func(t *testing.T) {
		mb := &mockBackend{
			GetReleasesFunc: func(context.Context, string) ([]backend.ReleaseInfo, error) {
				return nil, backend.ErrNotProvisioned
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/releases/lease-1"))

		assert.Equal(t, http.StatusNotFound, w.Code)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			GetReleasesFunc: func(context.Context, string) ([]backend.ReleaseInfo, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/releases/lease-1"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleHealth(t *testing.T) {
	t.Run("healthy returns 200", func(t *testing.T) {
		mb := &mockBackend{
			HealthFunc: func(context.Context) error { return nil },
		}
		handler := newMockHandler(mb)

		// No auth required for /health
		req := httptest.NewRequest("GET", "/health", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		var resp StatusResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "healthy", resp.Status)
	})

	t.Run("unhealthy returns 503", func(t *testing.T) {
		mb := &mockBackend{
			HealthFunc: func(context.Context) error { return fmt.Errorf("docker down") },
		}
		handler := newMockHandler(mb)

		req := httptest.NewRequest("GET", "/health", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Contains(t, w.Body.String(), "docker down")
	})
}

func TestHandleStats(t *testing.T) {
	t.Run("returns computed stats", func(t *testing.T) {
		mb := &mockBackend{
			StatsFunc: func() shared.ResourceStats {
				return shared.ResourceStats{
					TotalCPU:          8.0,
					TotalMemoryMB:     16384,
					TotalDiskMB:       102400,
					AllocatedCPU:      3.0,
					AllocatedMemoryMB: 4096,
					AllocatedDiskMB:   20480,
					AllocationCount:   2,
				}
			},
		}
		handler := newMockHandler(mb)

		// No auth required for /stats
		req := httptest.NewRequest("GET", "/stats", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		var got StatsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))

		assert.InDelta(t, 8.0, got.TotalCPUCores, 0.001)
		assert.Equal(t, int64(16384), got.TotalMemoryMB)
		assert.Equal(t, int64(102400), got.TotalDiskMB)
		assert.InDelta(t, 3.0, got.AllocatedCPUCores, 0.001)
		assert.Equal(t, int64(4096), got.AllocatedMemoryMB)
		assert.Equal(t, int64(20480), got.AllocatedDiskMB)

		// Verify Available* fields are computed (Total - Allocated)
		assert.InDelta(t, 5.0, got.AvailableCPUCores, 0.001)
		assert.Equal(t, int64(12288), got.AvailableMemoryMB)
		assert.Equal(t, int64(81920), got.AvailableDiskMB)

		assert.Equal(t, 2, got.ActiveContainers)
	})
}

func TestHandleStats_AccountingHeld(t *testing.T) {
	mb := &mockBackend{
		StatsFunc: func() shared.ResourceStats {
			return shared.ResourceStats{
				TotalCPU: 8, AllocatedCPU: 1, AllocationCount: 1,
				AccountingHeld: true,
			}
		},
	}
	w := httptest.NewRecorder()
	newMockHandler(mb).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/stats", nil))

	// A partial known ledger must not advertise a lightly loaded backend to
	// routing while an unaccounted substrate footprint still holds admission.
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	var got ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, shared.ErrResourceAccountingIncomplete.Error(), got.Error)
	assert.NotContains(t, w.Body.String(), "total_cpu_cores")
}

func TestValidateCallbackURL(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		wantErr string
	}{
		// Valid URLs
		{name: "valid https", url: "https://example.com/callbacks/provision", wantErr: ""},
		{name: "valid http", url: "http://example.com/callbacks/provision", wantErr: ""},
		{name: "valid with port", url: "https://example.com:8443/callbacks/provision", wantErr: ""},
		{name: "valid public IP", url: "https://203.0.113.50/callbacks/provision", wantErr: ""},

		// Localhost is allowed (common in development, and callback URL comes from trusted Fred)
		{name: "localhost", url: "http://localhost/callbacks/provision", wantErr: ""},
		{name: "localhost https", url: "https://localhost:8080/callbacks/provision", wantErr: ""},
		{name: "127.0.0.1", url: "http://127.0.0.1/callbacks/provision", wantErr: ""},
		{name: "::1", url: "http://[::1]/callbacks/provision", wantErr: ""},

		// Private networks are allowed (backends often run on private networks)
		{name: "private 10.x", url: "http://10.0.0.1/callbacks/provision", wantErr: ""},
		{name: "private 172.16.x", url: "http://172.16.0.1/callbacks/provision", wantErr: ""},
		{name: "private 192.168.x", url: "http://192.168.1.1/callbacks/provision", wantErr: ""},

		// Invalid schemes
		{name: "file scheme", url: "file:///etc/passwd", wantErr: "scheme must be http or https"},
		{name: "ftp scheme", url: "ftp://example.com/file", wantErr: "scheme must be http or https"},
		{name: "no scheme", url: "example.com/callbacks/provision", wantErr: "scheme must be http or https"},

		// Cloud metadata endpoints are blocked (SSRF risk)
		{name: "AWS metadata", url: "http://169.254.169.254/latest/meta-data/callbacks/provision", wantErr: "link-local addresses are not allowed"},
		{name: "link-local", url: "http://169.254.1.1/callbacks/provision", wantErr: "link-local addresses are not allowed"},
		{name: "trailing-dot metadata", url: "http://169.254.169.254./callbacks/provision", wantErr: "link-local addresses are not allowed"},
		{name: "IPv6 zone link-local", url: "http://[fe80::1%25eth0]/callbacks/provision", wantErr: "link-local addresses are not allowed"},
		{name: "unspecified IPv4", url: "http://0.0.0.0/callbacks/provision", wantErr: "unspecified addresses are not allowed"},
		{name: "unspecified IPv6", url: "http://[::]/callbacks/provision", wantErr: "unspecified addresses are not allowed"},

		// Malformed
		{name: "empty host", url: "http:///callbacks/provision", wantErr: "must have a host"},
		{name: "port-only host", url: "https://:443/callbacks/provision", wantErr: "non-empty, non-dot hostname"},
		{name: "dot-only host", url: "https://./callbacks/provision", wantErr: "non-empty, non-dot hostname"},
		{name: "empty explicit port", url: "https://example.com:/callbacks/provision", wantErr: "port must be between 1 and 65535"},
		{name: "zero port", url: "https://example.com:0/callbacks/provision", wantErr: "port must be between 1 and 65535"},
		{name: "oversized port", url: "https://example.com:65536/callbacks/provision", wantErr: "port must be between 1 and 65535"},
		{name: "userinfo", url: "https://user@example.com/callbacks/provision", wantErr: "user info"},
		{name: "empty fragment marker", url: "https://example.com/callbacks/provision#", wantErr: "fragment"},
		{name: "empty query marker", url: "https://example.com/callbacks/provision?", wantErr: "empty query marker"},
		{name: "dot path segment", url: "https://example.com/api/../callbacks/provision", wantErr: "dot, parent"},
		{name: "encoded path separator", url: "https://example.com/api%2Fcallback", wantErr: "canonical percent-encoding"},
		{name: "raw query space", url: "https://example.com/callbacks/provision?trace=a b", wantErr: "unescaped byte"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCallbackURL(tt.url)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

// --- ENG-191: cross-endpoint replay rejection -----------------------------
//
// Tests 10–12 from the design's headline assertion plan: a captured
// X-Fred-Signature must not verify when replayed against a different
// (method, URI) pair, even if the request body is identical. These
// exercise the docker-backend HMAC middleware end-to-end.

// TestHMACMiddleware_RejectsCrossEndpointReplay: a signed POST /provision
// signature replayed on POST /deprovision (same body) must be rejected.
func TestHMACMiddleware_RejectsCrossEndpointReplay(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"lease_uuid":"lease-replay-1","callback_url":"http://localhost/callbacks/provision","items":[{"sku":"docker-micro","quantity":1}]}`)

	// Sign for the source endpoint.
	srcReq := httptest.NewRequest("POST", testBoundPath("provision"), bytes.NewReader(body))
	srcSig := hmacauth.Sign(testSecret, srcReq.Method, srcReq.URL.RequestURI(), body)

	// Replay the same signature against a different endpoint with the same body.
	replayReq := httptest.NewRequest("POST", testBoundPath("deprovision"), bytes.NewReader(body))
	replayReq.Header.Set(hmacauth.SignatureHeader, srcSig)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, replayReq)

	assert.Equal(t, http.StatusUnauthorized, w.Code,
		"signature for /provision must not verify when replayed against /deprovision; body=%q", w.Body.String())
	assert.Contains(t, w.Body.String(), "invalid signature")
}

// TestHMACMiddleware_RejectsCrossPathReplay: a signed GET /info/abc signature
// replayed on GET /logs/abc must be rejected.
func TestHMACMiddleware_RejectsCrossPathReplay(t *testing.T) {
	handler := newTestHandler()

	// Sign for the source endpoint (empty body).
	srcReq := httptest.NewRequest("GET", "/info/abc", nil)
	srcSig := hmacauth.Sign(testSecret, srcReq.Method, srcReq.URL.RequestURI(), nil)

	// Replay against a different path with the same (empty) body.
	replayReq := httptest.NewRequest("GET", "/logs/abc", nil)
	replayReq.Header.Set(hmacauth.SignatureHeader, srcSig)

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, replayReq)

	assert.Equal(t, http.StatusUnauthorized, w.Code,
		"signature for /info/abc must not verify when replayed against /logs/abc; body=%q", w.Body.String())
	assert.Contains(t, w.Body.String(), "invalid signature")
}

// TestHMACMiddleware_RejectsCrossMethodReplay: a signed POST /provision
// signature replayed with a different method on the same path must be
// rejected by the HMAC middleware itself. Defense-in-depth: even if a
// new method handler is added on /provision later, the method-binding
// property must hold.
//
// We exercise the middleware in isolation (not via the full handler
// stack) because chi's router returns 405 for unknown methods *before*
// the middleware runs — the routing short-circuit would mask the auth
// check. Wrapping the middleware around a permissive next-handler
// proves the property the test cares about.
func TestHMACMiddleware_RejectsCrossMethodReplay(t *testing.T) {
	mw := newHMACAuthMiddleware(testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize)
	authed := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	body := []byte(`{"lease_uuid":"lease-replay-2","callback_url":"http://localhost/callbacks/provision","items":[{"sku":"docker-micro","quantity":1}]}`)

	srcReq := httptest.NewRequest("POST", testBoundPath("provision"), bytes.NewReader(body))
	srcSig := hmacauth.Sign(testSecret, srcReq.Method, srcReq.URL.RequestURI(), body)

	// Replay with a different method on the same path/body.
	replayReq := httptest.NewRequest("PUT", testBoundPath("provision"), bytes.NewReader(body))
	replayReq.Header.Set(hmacauth.SignatureHeader, srcSig)

	w := httptest.NewRecorder()
	authed.ServeHTTP(w, replayReq)

	assert.Equal(t, http.StatusUnauthorized, w.Code,
		"middleware must reject method-swapped signature; body=%q", w.Body.String())
	assert.Contains(t, w.Body.String(), "invalid signature")
}

// --- Restore handler tests ---

func TestRestore_RequiresAuth(t *testing.T) {
	handler := newTestHandler()

	req := httptest.NewRequest("POST", testBoundPath("restore"),
		strings.NewReader(`{"lease_uuid":"new-1","from_lease_uuid":"old-1","callback_url":"http://localhost/callbacks/provision"}`))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Contains(t, w.Body.String(), "missing signature")
}

func TestRestore_MissingLeaseUUID(t *testing.T) {
	handler := newTestHandler()

	body := []byte(`{"from_lease_uuid":"old-1","callback_url":"http://localhost/callbacks/provision"}`)
	req := httptest.NewRequest("POST", testBoundPath("restore"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "lease_uuid is required")
}

func TestRestore_MissingFromLeaseUUID(t *testing.T) {
	handler := newTestHandler()

	body := []byte(fmt.Sprintf(`{"lease_uuid":%q,"callback_url":"http://localhost/callbacks/provision"}`, handlerTestLeaseUUID))
	req := httptest.NewRequest("POST", testBoundPath("restore"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "from_lease_uuid is required")
}

func TestRestore_MissingCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(fmt.Sprintf(`{"lease_uuid":%q,"from_lease_uuid":%q}`, handlerTestLeaseUUID, "6ba7b811-9dad-41d1-80b4-00c04fd430c8"))
	req := httptest.NewRequest("POST", testBoundPath("restore"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "callback_url is required")
}

func TestRestore_InvalidCallbackURL(t *testing.T) {
	handler := newTestHandler()

	body := []byte(fmt.Sprintf(`{"lease_uuid":%q,"from_lease_uuid":%q,"callback_url":"ftp://invalid/callbacks/provision"}`,
		handlerTestLeaseUUID, "6ba7b811-9dad-41d1-80b4-00c04fd430c8"))
	req := httptest.NewRequest("POST", testBoundPath("restore"), bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.Sign(testSecret, req.Method, req.URL.RequestURI(), body))

	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "invalid callback_url")
}

func TestHandleListRetentions(t *testing.T) {
	t.Run("success returns 200 with retentions", func(t *testing.T) {
		mb := &mockBackend{
			ListRetentionsFunc: func(context.Context) ([]backend.RetainedLease, error) {
				return []backend.RetainedLease{{LeaseUUID: "ret-1"}}, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/retentions"))

		require.Equal(t, http.StatusOK, w.Code)
		var resp backend.ListRetentionsResponse
		require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
		require.Len(t, resp.Retentions, 1)
		assert.Equal(t, "ret-1", resp.Retentions[0].LeaseUUID)
	})

	t.Run("nil slice serializes as []", func(t *testing.T) {
		mb := &mockBackend{
			ListRetentionsFunc: func(context.Context) ([]backend.RetainedLease, error) {
				return nil, nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/retentions"))

		assert.Equal(t, http.StatusOK, w.Code)
		assert.Contains(t, w.Body.String(), `"retentions":[]`)
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			ListRetentionsFunc: func(context.Context) ([]backend.RetainedLease, error) {
				return nil, fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedGetRequest("/retentions"))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})

	t.Run("requires auth", func(t *testing.T) {
		handler := newTestHandler()
		req := httptest.NewRequest("GET", "/retentions", nil)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Contains(t, w.Body.String(), "missing signature")
	})
}

func TestHandleRestore(t *testing.T) {
	validBody := fmt.Sprintf(`{"lease_uuid":%q,"from_lease_uuid":%q,"callback_url":"http://localhost/callbacks/provision"}`,
		handlerTestLeaseUUID, "6ba7b811-9dad-41d1-80b4-00c04fd430c8")

	t.Run("success returns 202", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(_ context.Context, req backend.RestoreRequest) error {
				assert.Equal(t, handlerTestLeaseUUID, req.LeaseUUID)
				assert.Equal(t, "6ba7b811-9dad-41d1-80b4-00c04fd430c8", req.FromLeaseUUID)
				return nil
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusAccepted, w.Code)
		var resp StatusResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "restoring", resp.Status)
	})

	t.Run("ErrNotRetained returns 422", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return backend.ErrNotRetained
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
		assert.Contains(t, w.Body.String(), "no retained data")
	})

	t.Run("ErrInvalidState returns 409", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return backend.ErrInvalidState
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.Contains(t, w.Body.String(), "invalid state for restore")
	})

	t.Run("ErrAlreadyProvisioned returns 409 with already_provisioned code", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return fmt.Errorf("dup: %w", backend.ErrAlreadyProvisioned)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusConflict, w.Code)
		assert.Contains(t, w.Body.String(), "already provisioned")

		// FIX B: the body must carry the code discriminator so the client can
		// reconstruct ErrAlreadyProvisioned (not the bare-409 ErrInvalidState).
		var resp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "already_provisioned", resp.Code,
			"already-provisioned 409 must set code=already_provisioned")
	})

	t.Run("ErrValidation returns 400", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return fmt.Errorf("bad items: %w", backend.ErrValidation)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusBadRequest, w.Code)
	})

	t.Run("ErrInsufficientResources returns 503", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return fmt.Errorf("no cap: %w", backend.ErrInsufficientResources)
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Contains(t, w.Body.String(), "insufficient resources")
		var resp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, backend.CodeInsufficientResources, resp.Code)
	})

	t.Run("ErrDemoteDataExceedsTier returns 422 with demote_exceeds_tier code", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return fmt.Errorf("%w: service %q: 3000 bytes used exceeds disk_mb=2 cap",
					backend.ErrDemoteDataExceedsTier, "app")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusUnprocessableEntity, w.Code)
		var resp ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		assert.Equal(t, "demote_exceeds_tier", resp.Code,
			"demote-exceeds-tier 422 must set code=demote_exceeds_tier")
	})

	t.Run("generic error returns 500", func(t *testing.T) {
		mb := &mockBackend{
			RestoreFunc: func(context.Context, backend.RestoreRequest) error {
				return fmt.Errorf("boom")
			},
		}
		w := httptest.NewRecorder()
		newMockHandler(mb).ServeHTTP(w, signedPostRequest(testBoundPath("restore"), validBody))

		assert.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleListProvisions_Paginates(t *testing.T) {
	all := []backend.ProvisionInfo{
		{LeaseUUID: "11111111-1111-1111-1111-111111111111"},
		{LeaseUUID: "22222222-2222-2222-2222-222222222222"},
		{LeaseUUID: "33333333-3333-3333-3333-333333333333"},
	}
	mb := &mockBackend{
		ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) { return all, nil },
	}

	// First page (limit=2): two items + continue = last UUID.
	w := httptest.NewRecorder()
	newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?limit=2"))
	require.Equal(t, http.StatusOK, w.Code)
	var p1 backend.ListProvisionsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &p1))
	assert.Len(t, p1.Provisions, 2)
	assert.Equal(t, "22222222-2222-2222-2222-222222222222", p1.Continue)

	// Second page resumes from continue: one item, no continue.
	w2 := httptest.NewRecorder()
	newMockHandler(mb).ServeHTTP(w2, signedGetRequest("/provisions?limit=2&continue="+p1.Continue))
	require.Equal(t, http.StatusOK, w2.Code)
	var p2 backend.ListProvisionsResponse
	require.NoError(t, json.Unmarshal(w2.Body.Bytes(), &p2))
	assert.Len(t, p2.Provisions, 1)
	assert.Empty(t, p2.Continue)
}

func TestHandleListProvisions_MalformedContinueIs400(t *testing.T) {
	called := false
	mb := &mockBackend{
		ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) { called = true; return nil, nil },
	}
	w := httptest.NewRecorder()
	newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions?limit=2&continue=not-a-uuid"))
	assert.Equal(t, http.StatusBadRequest, w.Code) // mirrors the lease_uuid bad-UUID 400 test
	assert.False(t, called, "invalid pagination params must fail fast before the O(LEASES) ListProvisions fetch")
}

func TestHandleListProvisions_NoLimitReturnsFull(t *testing.T) {
	all := []backend.ProvisionInfo{
		{LeaseUUID: "11111111-1111-1111-1111-111111111111"},
		{LeaseUUID: "22222222-2222-2222-2222-222222222222"},
	}
	mb := &mockBackend{
		ListProvisionsFunc: func(context.Context) ([]backend.ProvisionInfo, error) { return all, nil },
	}
	w := httptest.NewRecorder()
	newMockHandler(mb).ServeHTTP(w, signedGetRequest("/provisions"))
	require.Equal(t, http.StatusOK, w.Code)
	var p backend.ListProvisionsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &p))
	assert.Len(t, p.Provisions, 2)
	assert.Empty(t, p.Continue, "unpaginated path sets no continue")
}
