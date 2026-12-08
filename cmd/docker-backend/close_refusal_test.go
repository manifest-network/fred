package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/docker"
	"github.com/manifest-network/fred/internal/backendidentity"
)

// closeRefusals are closes the backend refuses without having a wait to
// report. Only the docker package can mint the observation that a close waits
// for a restore, so none of these is one, whatever it says.
func closeRefusals() map[string]error {
	return map[string]error{
		"unreadable commit proof": fmt.Errorf("%w: restore destination %q has not durably committed ownership: %w",
			backend.ErrInvalidState, handlerTestLeaseUUID, errors.New("database not open")),
		"contradictory outcomes": fmt.Errorf("%w: restore destination %q has contradictory committed and failed outcomes",
			backend.ErrInvalidState, handlerTestLeaseUUID),
		"bare state refusal": backend.ErrInvalidState,
	}
}

// A close the lease's state refuses is answered 409 invalid_state. The server
// never answers close_deferred for it: Fred would wait on a refusal that
// nothing ends.
func TestHandleDeprovisionAnswersAStateRefusalAsFailed(t *testing.T) {
	for name, refusal := range closeRefusals() {
		t.Run(name, func(t *testing.T) {
			require.False(t, docker.IsCloseDeferred(refusal))
			mock := &mockBackend{DeprovisionFunc: func(context.Context, string) error { return refusal }}
			response := httptest.NewRecorder()
			newMockHandler(mock).ServeHTTP(response, signedPostRequest(testBoundPath("deprovision"),
				fmt.Sprintf(`{"lease_uuid":%q}`, handlerTestLeaseUUID)))
			require.Equal(t, http.StatusConflict, response.Code)
			require.Contains(t, response.Body.String(), `"code":"`+backend.CodeInvalidState+`"`)
			require.NotContains(t, response.Body.String(), backend.CodeCloseDeferred)
		})
	}
	// An error that only reads like the wait is no state refusal either.
	lookalike := errors.New(`restore destination "lease" has not durably committed ownership; its close waits for the restore`)
	mock := &mockBackend{DeprovisionFunc: func(context.Context, string) error { return lookalike }}
	response := httptest.NewRecorder()
	newMockHandler(mock).ServeHTTP(response, signedPostRequest(testBoundPath("deprovision"),
		fmt.Sprintf(`{"lease_uuid":%q}`, handlerTestLeaseUUID)))
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.NotContains(t, response.Body.String(), `"code"`)
}

// Through the real server and client, a close the lease's state refuses is a
// failed request: counted as an error, never as pending, and never scheduled
// as a deferred close. It says nothing against the backend's health, so it
// does not open the breaker.
func TestCloseStateRefusalStaysAnErrorAcrossTheHTTPBoundary(t *testing.T) {
	for name, refusal := range closeRefusals() {
		t.Run(name, func(t *testing.T) {
			mock := &mockBackend{
				DeprovisionFunc:           func(context.Context, string) error { return refusal },
				VerifyStorageIdentityFunc: func(context.Context) error { return nil },
			}
			identity, err := backendidentity.Parse("a8ff9194-0f55-4a31-854e-5f63b236ef3b")
			require.NoError(t, err)
			server, err := NewIdentityBoundServer(mock, testRequestKeys, slog.Default(), docker.DefaultMaxRequestBodySize, identity)
			require.NoError(t, err)
			httpServer := httptest.NewServer(server.Handler())
			defer httpServer.Close()
			requests := prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "test_close_refusal_requests_total", Help: "test",
			}, []string{"operation", "status"})
			discard := prometheus.NewCounter(prometheus.CounterOpts{Name: "discarded", Help: "test"})
			counters := func(_, operation string) backend.RequestCounters {
				return backend.RequestCounters{
					Success: requests.WithLabelValues(operation, "success"), Fenced: requests.WithLabelValues(operation, "fenced"),
					Pending: requests.WithLabelValues(operation, "pending"), Error: requests.WithLabelValues(operation, "error"),
					MalformedErrorBody: discard,
				}
			}
			policy, err := backend.NewConnectionPolicy(backend.ConnectionConfig{Name: "refusing", BaseURL: httpServer.URL, Secret: testSecret})
			require.NoError(t, err)
			client, err := backend.NewIdentityBoundHTTPClient(policy,
				backend.HTTPClientOptions{RequestCounters: counters, CBFailureThresh: 1, CBTimeout: time.Hour}, lifecycleTestIdentity{identity})
			require.NoError(t, err)
			for range 3 {
				callErr := client.Deprovision(t.Context(), handlerTestLeaseUUID)
				require.ErrorIs(t, callErr, backend.ErrInvalidState)
				require.False(t, backend.DeprovisionLifecyclePending(client, handlerTestLeaseUUID, callErr))
				require.Equal(t, backend.DeprovisionRefusalUnproven, backend.DeprovisionRefusalOf(client, handlerTestLeaseUUID, callErr),
					"the request was sent: an open breaker would refuse it locally")
			}
			require.InDelta(t, 3.0, promtestutil.ToFloat64(requests.WithLabelValues("deprovision", "error")), 0)
			require.InDelta(t, 0.0, promtestutil.ToFloat64(requests.WithLabelValues("deprovision", "pending")), 0)
		})
	}
}
