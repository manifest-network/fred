package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/maintenanceid"
)

func testMaintenanceRequestID(t testing.TB) maintenanceid.ID {
	t.Helper()
	id, err := maintenanceid.New()
	require.NoError(t, err)
	return id
}

func TestHTTPClient_Provision(t *testing.T) {
	// Create test server
	var receivedReq ProvisionRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/provision" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			t.Errorf("failed to decode request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}

		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(ProvisionResponse{ProvisionID: "test-123"})
	}))
	defer server.Close()

	// Create client
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	// Test provision
	err := client.Provision(context.Background(), ProvisionRequest{
		LeaseUUID:            "lease-uuid-1",
		Tenant:               "tenant-1",
		ProviderUUID:         "provider-1",
		Items:                []LeaseItem{{SKU: "gpu-a100", Quantity: 1}},
		CallbackURL:          "http://fred/callbacks/provision?operation_id=550e8400-e29b-41d4-a716-446655440000",
		LifecycleCallbackURL: "http://fred/callbacks/provision",
	})

	require.NoError(t, err)

	assert.Equal(t, "lease-uuid-1", receivedReq.LeaseUUID)
	assert.Equal(t, "gpu-a100", receivedReq.RoutingSKU())
	assert.Equal(t, "http://fred/callbacks/provision?operation_id=550e8400-e29b-41d4-a716-446655440000", receivedReq.CallbackURL)
	assert.Equal(t, "http://fred/callbacks/provision", receivedReq.LifecycleCallbackURL)
}

func TestResolveLifecycleCallbackURL(t *testing.T) {
	const operationID = "550e8400-e29b-41d4-a716-446655440000"
	completion := "https://fred.example/callbacks/provision?z=last&operation_id=" + operationID +
		"&tenant=a%2Fb&&a=first"
	want := "https://fred.example/callbacks/provision?z=last&lifecycle_id=" + operationID +
		"&tenant=a%2Fb&&a=first"

	derived, err := ResolveLifecycleCallbackURL(completion, "")
	require.NoError(t, err)
	assert.Equal(t, want, derived,
		"derivation must replace only operation authority and preserve unrelated raw query fields")

	explicit, err := ResolveLifecycleCallbackURL(completion, want)
	require.NoError(t, err)
	assert.Equal(t, want, explicit)
}

func TestResolveLifecycleCallbackURLKeepsLegacyOperationlessURLTokenless(t *testing.T) {
	legacy := "https://fred.example/callbacks/provision?tenant=a%2Fb&&trace=keep"

	derived, err := ResolveLifecycleCallbackURL(legacy, "")
	require.NoError(t, err)
	assert.Equal(t, legacy, derived)

	explicit, err := ResolveLifecycleCallbackURL(legacy, legacy)
	require.NoError(t, err)
	assert.Equal(t, legacy, explicit)
}

func TestResolveLifecycleCallbackURLRejectsAmbiguousOrInvalidAuthority(t *testing.T) {
	const (
		canonical = "550e8400-e29b-41d4-a716-446655440000"
		other     = "123e4567-e89b-42d3-a456-426614174000"
	)
	tests := []struct {
		name       string
		completion string
	}{
		{name: "duplicate operation IDs", completion: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&operation_id=" + other},
		{name: "encoded duplicate operation key", completion: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&operation%5Fid=" + other},
		{name: "both authority kinds", completion: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&lifecycle_id=" + canonical},
		{name: "preexisting lifecycle ID", completion: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical},
		{name: "duplicate lifecycle IDs", completion: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical + "&lifecycle%5Fid=" + other},
		{name: "empty operation ID", completion: "https://fred.example/callbacks/provision?operation_id="},
		{name: "missing operation value", completion: "https://fred.example/callbacks/provision?operation_id"},
		{name: "malformed operation ID", completion: "https://fred.example/callbacks/provision?operation_id=not-a-uuid"},
		{name: "uppercase operation ID", completion: "https://fred.example/callbacks/provision?operation_id=" + strings.ToUpper(canonical)},
		{name: "non-v4 operation ID", completion: "https://fred.example/callbacks/provision?operation_id=6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{name: "malformed encoded query key", completion: "https://fred.example/callbacks/provision?operation%ZZid=" + canonical},
		{name: "malformed unrelated query value", completion: "https://fred.example/callbacks/provision?trace=%ZZ&operation_id=" + canonical},
		{name: "semicolon in unrelated query value", completion: "https://fred.example/callbacks/provision?trace=x;y&operation_id=" + canonical},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := ResolveLifecycleCallbackURL(test.completion, "")
			require.ErrorIs(t, err, ErrInvalidLifecycleCallbackURL)
		})
	}
}

func TestResolveLifecycleCallbackURLRejectsMismatchedExplicitURL(t *testing.T) {
	const (
		canonical = "550e8400-e29b-41d4-a716-446655440000"
		other     = "123e4567-e89b-42d3-a456-426614174000"
	)
	completion := "https://fred.example/callbacks/provision?trace=keep&operation_id=" + canonical
	derived := "https://fred.example/callbacks/provision?trace=keep&lifecycle_id=" + canonical

	for _, lifecycleURL := range []string{
		completion,
		"https://fred.example/callbacks/provision?trace=keep",
		"https://fred.example/callbacks/provision?trace=keep&lifecycle_id=" + other,
		derived + "&lifecycle_id=" + canonical,
		derived + "&operation_id=" + canonical,
		"https://other.example/callbacks/provision",
		"https://fred.example/other",
	} {
		_, err := ResolveLifecycleCallbackURL(completion, lifecycleURL)
		require.ErrorIs(t, err, ErrInvalidLifecycleCallbackURL)
	}
}

func TestObserveLifecycleGeneration(t *testing.T) {
	const (
		firstID  = "550e8400-e29b-41d4-a716-446655440000"
		secondID = "6ba7b810-9dad-41d1-80b4-00c04fd430c8"
		baseURL  = "https://fred.example/callbacks/provision?trace=keep"
	)
	tests := []struct {
		name      string
		operation string
		lifecycle string
		want      LifecycleGenerationObservation
	}{
		{
			name: "missing pair is unknown",
			want: LifecycleGenerationObservation{Kind: LifecycleGenerationUnknown},
		},
		{
			name:      "old record missing lifecycle half is unknown",
			operation: baseURL + "&operation_id=" + firstID,
			want:      LifecycleGenerationObservation{Kind: LifecycleGenerationUnknown},
		},
		{
			name:      "tokenless exact pair is legacy",
			operation: baseURL,
			lifecycle: baseURL,
			want:      LifecycleGenerationObservation{Kind: LifecycleGenerationLegacy},
		},
		{
			name:      "canonical exact pair reports only typed ID",
			operation: baseURL + "&operation_id=" + firstID,
			lifecycle: baseURL + "&lifecycle_id=" + firstID,
			want: LifecycleGenerationObservation{
				Kind: LifecycleGenerationTyped,
				ID:   firstID,
			},
		},
		{
			name:      "different typed IDs are unusable",
			operation: baseURL + "&operation_id=" + firstID,
			lifecycle: baseURL + "&lifecycle_id=" + secondID,
			want:      LifecycleGenerationObservation{Kind: LifecycleGenerationUnusable},
		},
		{
			name:      "typed operation paired with legacy lifecycle is unusable",
			operation: baseURL + "&operation_id=" + firstID,
			lifecycle: baseURL,
			want:      LifecycleGenerationObservation{Kind: LifecycleGenerationUnusable},
		},
		{
			name:      "malformed canonical identity is unusable",
			operation: baseURL + "&operation_id=not-a-uuid",
			lifecycle: baseURL + "&lifecycle_id=not-a-uuid",
			want:      LifecycleGenerationObservation{Kind: LifecycleGenerationUnusable},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want,
				ObserveLifecycleGeneration(test.operation, test.lifecycle))
		})
	}
}

func TestProvisionInfoLifecycleGenerationBackwardWireCompatibility(t *testing.T) {
	legacyWire := []byte(`{"lease_uuid":"lease-1","status":"ready"}`)
	var old ProvisionInfo
	require.NoError(t, json.Unmarshal(legacyWire, &old))
	assert.Nil(t, old.LifecycleGeneration,
		"a response from an old backend must decode as an absent/unknown observation")

	encodedOld, err := json.Marshal(old)
	require.NoError(t, err)
	assert.NotContains(t, string(encodedOld), "lifecycle_generation")

	want := &LifecycleGenerationObservation{
		Kind: LifecycleGenerationTyped,
		ID:   "550e8400-e29b-41d4-a716-446655440000",
	}
	encodedNew, err := json.Marshal(ProvisionInfo{
		LeaseUUID: "lease-1", LifecycleGeneration: want,
	})
	require.NoError(t, err)
	assert.NotContains(t, string(encodedNew), "callback_url")
	var roundTrip ProvisionInfo
	require.NoError(t, json.Unmarshal(encodedNew, &roundTrip))
	assert.Equal(t, want, roundTrip.LifecycleGeneration)
}

func TestProvisionInfoRetentionDeadlineWireCompatibility(t *testing.T) {
	deadline := time.Date(2026, time.September, 18, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		status   ProvisionStatus
		deadline time.Time
	}{
		{name: "live lease", status: ProvisionStatusReady},
		{name: "retained without age expiry", status: ProvisionStatusRetained},
		{name: "retained with age expiry", status: ProvisionStatusRetained, deadline: deadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := json.Marshal(ProvisionInfo{
				LeaseUUID: "lease-1", Status: tc.status, RetainedUntil: tc.deadline,
			})
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &fields))
			if tc.deadline.IsZero() {
				assert.NotContains(t, fields, "retained_until", "no deadline must not advertise a year-1 expiry")
			} else {
				assert.JSONEq(t, `"2026-09-18T12:00:00Z"`, string(fields["retained_until"]))
			}
			var decoded ProvisionInfo
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			assert.Equal(t, tc.status, decoded.Status)
			assert.Equal(t, tc.deadline, decoded.RetainedUntil)
		})
	}
	// The provider must still accept the zero timestamp emitted by older
	// backends when decoding historical or older backend responses.
	var legacy ProvisionInfo
	require.NoError(t, json.Unmarshal([]byte(`{"status":"retained","retained_until":"0001-01-01T00:00:00Z"}`), &legacy))
	assert.True(t, legacy.RetainedUntil.IsZero())
}

// TestProvisionInfoTerminalBudgetWireCompatibility pins the ENG-799 wire shape
// in both directions. An older backend's response carries no terminal_budget
// and must decode as an absent observation (which never closes a lease), a
// backend with nothing to report must omit the field rather than send null, and
// a verdict this providerd does not recognize must survive decoding verbatim
// so that terminalverdict, not the decoder, refuses it.
func TestProvisionInfoTerminalBudgetWireCompatibility(t *testing.T) {
	var legacy ProvisionInfo
	require.NoError(t, json.Unmarshal(
		[]byte(`{"lease_uuid":"lease-1","status":"failed","fail_count":7}`), &legacy))
	assert.Nil(t, legacy.TerminalBudget,
		"a response from an older backend must decode as an absent budget")
	assert.Equal(t, 7, legacy.FailCount, "fail_count keeps its meaning")

	encodedLegacy, err := json.Marshal(legacy)
	require.NoError(t, err)
	assert.NotContains(t, string(encodedLegacy), "terminal_budget",
		"an absent budget is omitted, never sent as null")

	for _, tc := range []struct {
		name        string
		observation TerminalBudgetObservation
		wire        string
	}{
		{
			name:        "retry",
			observation: TerminalBudgetObservation{Verdict: TerminalVerdictRetry, ConsecutiveFailures: 1},
			wire:        `{"verdict":"retry","consecutive_failures":1}`,
		},
		{
			name:        "exhausted",
			observation: TerminalBudgetObservation{Verdict: TerminalVerdictExhausted, ConsecutiveFailures: 3},
			wire:        `{"verdict":"exhausted","consecutive_failures":3}`,
		},
		{
			// A zero count is a real observation (a fresh budget), so it must
			// be sent rather than dropped by omitempty.
			name:        "fresh budget",
			observation: TerminalBudgetObservation{Verdict: TerminalVerdictRetry},
			wire:        `{"verdict":"retry","consecutive_failures":0}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := tc.observation
			encoded, err := json.Marshal(ProvisionInfo{
				LeaseUUID: "lease-1", Status: ProvisionStatusFailed, TerminalBudget: &observation,
			})
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &fields))
			assert.JSONEq(t, tc.wire, string(fields["terminal_budget"]))

			var decoded ProvisionInfo
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			require.NotNil(t, decoded.TerminalBudget)
			assert.Equal(t, tc.observation, *decoded.TerminalBudget)
		})
	}

	var future ProvisionInfo
	require.NoError(t, json.Unmarshal([]byte(
		`{"lease_uuid":"lease-1","status":"failed","terminal_budget":{"verdict":"close-now","consecutive_failures":9,"threshold":3}}`,
	), &future))
	require.NotNil(t, future.TerminalBudget)
	assert.Equal(t, TerminalVerdict("close-now"), future.TerminalBudget.Verdict,
		"an unrecognized verdict decodes verbatim; terminalverdict refuses it")
	assert.Equal(t, 9, future.TerminalBudget.ConsecutiveFailures)
}

func TestResolveMaintenanceCallbackURLs(t *testing.T) {
	const (
		currentID = "550e8400-e29b-41d4-a716-446655440000"
		otherID   = "123e4567-e89b-42d3-a456-426614174000"
	)
	oldOperation := "https://old.example/callbacks/provision?trace=keep&operation_id=" + currentID
	oldLifecycle := "https://old.example/callbacks/provision?trace=keep&lifecycle_id=" + currentID
	newOperation := "https://new.example/v2/callbacks/provision?tenant=a%2Fb&operation_id=" + currentID
	newLifecycle := "https://new.example/v2/callbacks/provision?tenant=a%2Fb&lifecycle_id=" + currentID

	tests := []struct {
		name             string
		callbackURL      string
		lifecycleURL     string
		requestedURL     string
		wantOperationURL string
		wantLifecycleURL string
		wantErr          bool
	}{
		{
			name:             "typed pair moves base without rotating authority",
			callbackURL:      oldOperation,
			lifecycleURL:     oldLifecycle,
			requestedURL:     newLifecycle,
			wantOperationURL: newOperation,
			wantLifecycleURL: newLifecycle,
		},
		{
			name:             "typed lifecycle-only record moves base",
			lifecycleURL:     oldLifecycle,
			requestedURL:     newLifecycle,
			wantOperationURL: newOperation,
			wantLifecycleURL: newLifecycle,
		},
		{
			name:             "empty autonomous request preserves typed pair",
			callbackURL:      oldOperation,
			lifecycleURL:     oldLifecycle,
			wantOperationURL: oldOperation,
			wantLifecycleURL: oldLifecycle,
		},
		{
			name:             "legacy pair moves base tokenlessly",
			callbackURL:      "https://old.example/callbacks/provision?trace=keep",
			lifecycleURL:     "https://old.example/callbacks/provision?trace=keep",
			requestedURL:     "https://new.example/callbacks/provision?trace=new",
			wantOperationURL: "https://new.example/callbacks/provision?trace=new",
			wantLifecycleURL: "https://new.example/callbacks/provision?trace=new",
		},
		{
			name:             "trusted typed request initializes oldest record",
			requestedURL:     newLifecycle,
			wantOperationURL: newOperation,
			wantLifecycleURL: newLifecycle,
		},
		{
			name:             "no callback remains empty for oldest autonomous record",
			wantOperationURL: "",
			wantLifecycleURL: "",
		},
		{
			name:         "mismatched persisted pair fails closed",
			callbackURL:  oldOperation,
			lifecycleURL: "https://other.example/callbacks/provision?trace=keep&lifecycle_id=" + currentID,
			requestedURL: newLifecycle,
			wantErr:      true,
		},
		{
			name:         "typed request cannot rotate identity",
			callbackURL:  oldOperation,
			lifecycleURL: oldLifecycle,
			requestedURL: "https://new.example/callbacks/provision?lifecycle_id=" + otherID,
			wantErr:      true,
		},
		{
			name:         "typed route cannot downgrade",
			callbackURL:  oldOperation,
			lifecycleURL: oldLifecycle,
			requestedURL: "https://new.example/callbacks/provision",
			wantErr:      true,
		},
		{
			name:         "legacy route cannot acquire unrelated typed authority",
			callbackURL:  "https://old.example/callbacks/provision",
			lifecycleURL: "https://old.example/callbacks/provision",
			requestedURL: newLifecycle,
			wantErr:      true,
		},
		{
			name:         "operation request is not a lifecycle route",
			callbackURL:  oldOperation,
			lifecycleURL: oldLifecycle,
			requestedURL: newOperation,
			wantErr:      true,
		},
		{
			name:         "malformed requested unrelated query fails closed",
			callbackURL:  oldOperation,
			lifecycleURL: oldLifecycle,
			requestedURL: "https://new.example/callbacks/provision?trace=%ZZ&lifecycle_id=" + currentID,
			wantErr:      true,
		},
		{
			name:         "malformed persisted unrelated query fails closed",
			callbackURL:  "https://old.example/callbacks/provision?trace=x;y&operation_id=" + currentID,
			lifecycleURL: oldLifecycle,
			requestedURL: newLifecycle,
			wantErr:      true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			operationURL, lifecycleURL, err := ResolveMaintenanceCallbackURLs(
				test.callbackURL, test.lifecycleURL, test.requestedURL,
			)
			if test.wantErr {
				require.ErrorIs(t, err, ErrInvalidLifecycleCallbackURL)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.wantOperationURL, operationURL)
			assert.Equal(t, test.wantLifecycleURL, lifecycleURL)
		})
	}
}

func TestValidateLifecycleCallbackURL(t *testing.T) {
	const canonical = "550e8400-e29b-41d4-a716-446655440000"

	for _, callbackURL := range []string{
		"https://fred.example/callbacks/provision",
		"https://fred.example/callbacks/provision?trace=keep&tenant=a%2Fb",
		"https://fred.example/callbacks/provision?trace=%ff",
		"https://fred.example/callbacks/provision?trace=keep&lifecycle_id=" + canonical,
		"https://fred.example/callbacks/provision?lifecycle%5Fid=" + canonical + "&trace=keep",
	} {
		t.Run("accept "+callbackURL, func(t *testing.T) {
			require.NoError(t, ValidateLifecycleCallbackURL(callbackURL))
		})
	}

	invalid := []struct {
		name        string
		callbackURL string
	}{
		{name: "operation authority", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical},
		{name: "both authority kinds", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&lifecycle_id=" + canonical},
		{name: "duplicate lifecycle ID", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical + "&lifecycle_id=" + canonical},
		{name: "encoded duplicate lifecycle key", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical + "&lifecycle%5Fid=" + canonical},
		{name: "empty lifecycle ID", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id="},
		{name: "missing lifecycle value", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id"},
		{name: "malformed lifecycle ID", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=not-a-uuid"},
		{name: "uppercase lifecycle ID", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=" + strings.ToUpper(canonical)},
		{name: "non-v4 lifecycle ID", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{name: "malformed encoded query key", callbackURL: "https://fred.example/callbacks/provision?lifecycle%ZZid=" + canonical},
		{name: "malformed unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=%ZZ&lifecycle_id=" + canonical},
		{name: "semicolon in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=x;y&lifecycle_id=" + canonical},
		{name: "raw space in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=a b&lifecycle_id=" + canonical},
		{name: "raw backslash in unrelated query value", callbackURL: `https://fred.example/callbacks/provision?trace=a\b&lifecycle_id=` + canonical},
		{name: "raw non-UTF-8 in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=" + string([]byte{0xff}) + "&lifecycle_id=" + canonical},
		{name: "relative destination", callbackURL: "/callbacks/provision?lifecycle_id=" + canonical},
		{name: "userinfo", callbackURL: "https://user@fred.example/callbacks/provision?lifecycle_id=" + canonical},
		{name: "port-only authority", callbackURL: "https://:443/callbacks/provision?lifecycle_id=" + canonical},
		{name: "invalid port", callbackURL: "https://fred.example:65536/callbacks/provision?lifecycle_id=" + canonical},
		{name: "empty fragment marker", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical + "#"},
		{name: "empty query marker", callbackURL: "https://fred.example/callbacks/provision?"},
		{name: "dot path segment", callbackURL: "https://fred.example/api/../callbacks/provision?lifecycle_id=" + canonical},
		{name: "encoded path separator", callbackURL: "https://fred.example/api%2Fcallback?lifecycle_id=" + canonical},
		{name: "noncanonical path escape", callbackURL: "https://fred.example/%63allback?lifecycle_id=" + canonical},
	}
	for _, test := range invalid {
		t.Run("reject "+test.name, func(t *testing.T) {
			err := ValidateLifecycleCallbackURL(test.callbackURL)
			require.ErrorIs(t, err, ErrInvalidLifecycleCallbackURL)
		})
	}
}

func TestValidateOperationCallbackURL(t *testing.T) {
	const canonical = "550e8400-e29b-41d4-a716-446655440000"

	for _, callbackURL := range []string{
		"https://fred.example/callbacks/provision",
		"https://fred.example/callbacks/provision?trace=keep&tenant=a%2Fb",
		"https://fred.example/callbacks/provision?trace=%ff",
		"https://fred.example/callbacks/provision?trace=keep&operation_id=" + canonical,
		"https://fred.example/callbacks/provision?operation%5Fid=" + canonical + "&trace=keep",
	} {
		t.Run("accept "+callbackURL, func(t *testing.T) {
			require.NoError(t, ValidateOperationCallbackURL(callbackURL))
		})
	}

	invalid := []struct {
		name        string
		callbackURL string
	}{
		{name: "lifecycle authority", callbackURL: "https://fred.example/callbacks/provision?lifecycle_id=" + canonical},
		{name: "both authority kinds", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&lifecycle_id=" + canonical},
		{name: "duplicate operation ID", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&operation_id=" + canonical},
		{name: "encoded duplicate operation key", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical + "&operation%5Fid=" + canonical},
		{name: "empty operation ID", callbackURL: "https://fred.example/callbacks/provision?operation_id="},
		{name: "missing operation value", callbackURL: "https://fred.example/callbacks/provision?operation_id"},
		{name: "malformed operation ID", callbackURL: "https://fred.example/callbacks/provision?operation_id=not-a-uuid"},
		{name: "uppercase operation ID", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + strings.ToUpper(canonical)},
		{name: "non-v4 operation ID", callbackURL: "https://fred.example/callbacks/provision?operation_id=6ba7b810-9dad-11d1-80b4-00c04fd430c8"},
		{name: "malformed encoded query key", callbackURL: "https://fred.example/callbacks/provision?operation%ZZid=" + canonical},
		{name: "malformed unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=%ZZ&operation_id=" + canonical},
		{name: "semicolon in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=x;y&operation_id=" + canonical},
		{name: "raw space in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=a b&operation_id=" + canonical},
		{name: "raw backslash in unrelated query value", callbackURL: `https://fred.example/callbacks/provision?trace=a\b&operation_id=` + canonical},
		{name: "raw non-UTF-8 in unrelated query value", callbackURL: "https://fred.example/callbacks/provision?trace=" + string([]byte{0xff}) + "&operation_id=" + canonical},
		{name: "relative destination", callbackURL: "/callbacks/provision?operation_id=" + canonical},
		{name: "userinfo", callbackURL: "https://user@fred.example/callbacks/provision?operation_id=" + canonical},
		{name: "port-only authority", callbackURL: "https://:443/callbacks/provision?operation_id=" + canonical},
		{name: "invalid port", callbackURL: "https://fred.example:65536/callbacks/provision?operation_id=" + canonical},
		{name: "empty fragment marker", callbackURL: "https://fred.example/callbacks/provision?operation_id=" + canonical + "#"},
		{name: "empty query marker", callbackURL: "https://fred.example/callbacks/provision?"},
		{name: "dot path segment", callbackURL: "https://fred.example/api/../callbacks/provision?operation_id=" + canonical},
		{name: "encoded path separator", callbackURL: "https://fred.example/api%2Fcallback?operation_id=" + canonical},
		{name: "noncanonical path escape", callbackURL: "https://fred.example/%63allback?operation_id=" + canonical},
	}
	for _, test := range invalid {
		t.Run("reject "+test.name, func(t *testing.T) {
			err := ValidateOperationCallbackURL(test.callbackURL)
			require.ErrorIs(t, err, ErrInvalidOperationCallbackURL)
		})
	}
}

// TestHTTPClient_Provision_ValidationError verifies that 400 Bad Request responses
// with a validation_code return the correct sub-category sentinel.
func TestHTTPClient_Provision_ValidationError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{
			"error":           "validation error: unknown SKU: invalid-sku",
			"validation_code": "unknown_sku",
		})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-validation",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Provision(context.Background(), ProvisionRequest{
		LeaseUUID:    "lease-1",
		Tenant:       "tenant-1",
		ProviderUUID: "provider-1",
		Items:        []LeaseItem{{SKU: "invalid-sku", Quantity: 1}},
		CallbackURL:  "http://fred/callbacks/provision",
	})

	assert.ErrorIs(t, err, ErrValidation)
	assert.ErrorIs(t, err, ErrUnknownSKU)
	assert.Contains(t, err.Error(), "unknown SKU")
}

// TestHTTPClient_Provision_ValidationErrorCodes verifies that validation_code
// in 400 responses maps to the correct sentinel error, with backwards-compatible
// fallback for missing or unknown codes.
func TestHTTPClient_Provision_ValidationErrorCodes(t *testing.T) {
	tests := []struct {
		name         string
		responseBody string
		wantSentinel error
		wantMessage  string
	}{
		{
			"unknown SKU code",
			`{"error":"validation error: unknown SKU: bad-sku","validation_code":"unknown_sku"}`,
			ErrUnknownSKU,
			"unknown SKU: bad-sku",
		},
		{
			"invalid manifest code",
			`{"error":"validation error: invalid manifest: bad json","validation_code":"invalid_manifest"}`,
			ErrInvalidManifest,
			"invalid manifest: bad json",
		},
		{
			"image not allowed code",
			`{"error":"validation error: image not allowed: evil.io","validation_code":"image_not_allowed"}`,
			ErrImageNotAllowed,
			"image not allowed: evil.io",
		},
		{
			"missing code (backwards compat)",
			`{"error":"some validation error"}`,
			ErrValidation,
			"some validation error",
		},
		{
			"unknown code",
			`{"error":"something new","validation_code":"future_code"}`,
			ErrValidation,
			"something new",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(tt.responseBody))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name:    "test-codes",
				BaseURL: server.URL,
				Timeout: 5 * time.Second,
			})

			err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
			assert.ErrorIs(t, err, tt.wantSentinel)
			assert.ErrorIs(t, err, ErrValidation, "all validation errors should match ErrValidation")
			assert.Contains(t, err.Error(), tt.wantMessage)
		})
	}
}

func TestHTTPClient_CapacityResponseRequiresCodedEnvelopeForRefusalProof(t *testing.T) {
	tests := []struct {
		name          string
		body          string
		want          error
		capacityProof bool
	}{
		{
			name:          "coded backend refusal",
			body:          `{"error":"backend is at capacity","code":"insufficient_resources"}`,
			want:          ErrInsufficientResources,
			capacityProof: true,
		},
		{
			name: "legacy envelope without code",
			body: `{"error":"backend is at capacity"}`,
			want: ErrInsufficientResources,
		},
		{name: "empty intermediary response", want: ErrInsufficientResources},
		{
			name: "unknown code remains ambiguous",
			body: `{"error":"backend is draining","code":"draining"}`,
			want: ErrInsufficientResources,
		},
		{name: "malformed proxy response", body: `<html>unavailable</html>`, want: ErrMalformedErrorBody},
	}
	for _, operationName := range []string{"provision", "restore"} {
		for _, test := range tests {
			t.Run(operationName+"/"+test.name, func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					assert.Equal(t, "/"+operationName, r.URL.Path)
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(test.body))
				}))
				defer server.Close()

				client := newUnboundHTTPClientForTest(HTTPClientConfig{
					Name: operationName + "-capacity-proof", BaseURL: server.URL, Timeout: time.Second,
				})
				var err error
				if operationName == "provision" {
					err = client.Provision(t.Context(), ProvisionRequest{
						LeaseUUID: "lease-1", Items: []LeaseItem{{SKU: "sku-1", Quantity: 1}},
					})
				} else {
					err = client.Restore(t.Context(), RestoreRequest{
						LeaseUUID: "lease-1", FromLeaseUUID: "source-1",
					})
				}

				assert.ErrorIs(t, err, test.want)
				assert.Equal(t, test.capacityProof, errors.Is(err, ErrCapacityRefused))
				if test.capacityProof {
					assert.ErrorIs(t, err, ErrInsufficientResources,
						"the definitive subtype must preserve capacity-result compatibility")
				}
			})
		}
	}
}

// TestHTTPClient_MalformedErrorBody_IsNeverForwarded is the ENG-620 regression:
// a client-error body that is not the declared JSON error envelope must never
// reach the caller as text, and must not be filed as a permanent validation
// failure.
//
// Both properties matter and they are separate. The first is the information
// disclosure the ticket is about. The second is the ENG-498 failure class: the
// old code wrapped ANY 400 in ErrValidation, which the reconciler treats as
// permanent — it rejects a PENDING lease and closes an ACTIVE one on-chain. A
// body fred could not parse may not even have come from the backend.
func TestHTTPClient_MalformedErrorBody_IsNeverForwarded(t *testing.T) {
	// A host path plus raw command output, the exact shape ENG-508 removed from
	// the async path. If any substring of this reaches the caller, the tenant
	// sees it too — internal/api writes err.Error() into the 4xx body.
	const hostPathSentinel = `xfs_quota report /var/lib/fred/volumes/fred-abc-app-0: exit status 1`

	bodies := map[string]string{
		"text/plain body":    hostPathSentinel,
		"html error page":    "<html><body>400 " + hostPathSentinel + "</body></html>",
		"truncated json":     `{"error":"` + hostPathSentinel,
		"json array not obj": `["` + hostPathSentinel + `"]`,
	}

	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name:    "test-malformed-400",
				BaseURL: server.URL,
				Timeout: 5 * time.Second,
			})

			err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
			require.Error(t, err)

			assert.NotContains(t, err.Error(), hostPathSentinel,
				"the raw backend body must never survive into the error a tenant can read")
			assert.NotContains(t, err.Error(), "xfs_quota",
				"no fragment of the raw body may survive either")
			assert.ErrorIs(t, err, ErrMalformedErrorBody)
			assert.NotErrorIs(t, err, ErrValidation,
				"an unparseable body must NOT be classified permanent: ErrValidation makes the "+
					"reconciler reject a PENDING lease and close an ACTIVE one on-chain (ENG-498)")
		})
	}
}

// TestHTTPClient_ForeignJSONErrorBodyIsMalformed pins the hole Copilot found on
// PR #236: a body can parse cleanly as JSON and still not be the envelope.
//
// `null`, `{}` and a proxy's own shape like {"message":"..."} all unmarshal
// into the anonymous struct without error and leave Error empty. Accepting
// that as "a terse backend" put them back on ErrValidation — permanent, which
// rejects a PENDING lease and closes an ACTIVE one on-chain. Parsing is not
// the test; carrying the required "error" field is.
func TestHTTPClient_ForeignJSONErrorBodyIsMalformed(t *testing.T) {
	for name, body := range map[string]string{
		"json null":            `null`,
		"empty object":         `{}`,
		"foreign key":          `{"message":"proxy error: /var/lib/fred/volumes"}`,
		"explicitly empty":     `{"error":""}`,
		"error wrong type":     `{"error":{"nested":"x"}}`,
		"validation code only": `{"validation_code":"invalid_manifest"}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name: "foreign-json", BaseURL: server.URL, Timeout: 5 * time.Second,
			})
			err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrMalformedErrorBody)
			assert.NotErrorIs(t, err, ErrValidation,
				"a body without the required \"error\" field must not be filed as a permanent "+
					"tenant-side failure — that is what closes an ACTIVE lease on-chain")
			assert.NotContains(t, err.Error(), "/var/lib/fred", "raw body must not survive")
		})
	}
}

// TestHTTPClientRestore_UnreadableBodyIsNotBareStatus pins the second hole from
// PR #236. parseErrorCode swallowed every unmarshal failure into "no code",
// which is indistinguishable from the documented BARE 422 — so an
// intermediary's HTML error page became ErrNotRetained, and the tenant was told
// "no retained data found for that lease": a confident, wrong answer, with no
// metric, no breaker signal and no 502.
//
// "Bare" means no body. An unreadable body is a different thing.
func TestHTTPClientRestore_UnreadableBodyIsNotBareStatus(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		body     string
		wantErr  error
		wantSame bool // true = the documented bare-status mapping must be preserved
	}{
		{"empty 422 stays ErrNotRetained", http.StatusUnprocessableEntity, "", ErrNotRetained, true},
		{"whitespace 422 is malformed", http.StatusUnprocessableEntity, "  \n", ErrMalformedErrorBody, false},
		{"valid envelope, no code, stays ErrNotRetained", http.StatusUnprocessableEntity, `{"error":"nope"}`, ErrNotRetained, true},
		{"valid coded envelope still classifies", http.StatusUnprocessableEntity, `{"error":"too big","code":"demote_exceeds_tier"}`, ErrDemoteDataExceedsTier, true},
		{"valid coded 409 still classifies", http.StatusConflict, `{"error":"dup","code":"already_provisioned"}`, ErrAlreadyProvisioned, true},
		{"html 422 is malformed", http.StatusUnprocessableEntity, "<html>422 /var/lib/fred/x</html>", ErrMalformedErrorBody, false},
		{"truncated json 422 is malformed", http.StatusUnprocessableEntity, `{"error":"/var/lib/fred/x`, ErrMalformedErrorBody, false},
		// The shape half. A proxy emitting a JSON error page is at least as
		// common as one emitting HTML, and these parse cleanly — so checking
		// syntax alone left the larger half of the hole open.
		{"json null 422 is malformed", http.StatusUnprocessableEntity, `null`, ErrMalformedErrorBody, false},
		{"empty object 422 is malformed", http.StatusUnprocessableEntity, `{}`, ErrMalformedErrorBody, false},
		{"foreign json 422 is malformed", http.StatusUnprocessableEntity, `{"message":"proxy error: /var/lib/fred/x"}`, ErrMalformedErrorBody, false},
		// Deliberate: a good discriminator does not rescue a body that omits the
		// required "error". One rule for the whole envelope.
		{"code without error 422 is malformed", http.StatusUnprocessableEntity, `{"code":"demote_exceeds_tier"}`, ErrMalformedErrorBody, false},
		{"empty 409 stays ErrInvalidState", http.StatusConflict, "", ErrInvalidState, true},
		{"html 409 is malformed", http.StatusConflict, "<html>409 /var/lib/fred/x</html>", ErrMalformedErrorBody, false},
		{"foreign json 409 is malformed", http.StatusConflict, `{"message":"proxy error: /var/lib/fred/x"}`, ErrMalformedErrorBody, false},
		{"code without error 409 is malformed", http.StatusConflict, `{"code":"already_provisioned"}`, ErrMalformedErrorBody, false},
		// An unrecognized code is evidence AGAINST "no retained data". On 422
		// the old fallthrough also REMAPPED the status to 404, so fred both
		// changed the status class and asserted a fact the body contradicted.
		{"unknown code 422 is refused, not not-retained", http.StatusUnprocessableEntity, `{"error":"retention subsystem is draining","code":"draining"}`, ErrRestoreRefused, false},
		{"cross-status code on 422 is refused", http.StatusUnprocessableEntity, `{"error":"lease already provisioned","code":"already_provisioned"}`, ErrRestoreRefused, false},
		// 409 keeps its sentinel deliberately: fred returns the status the
		// backend chose, and RFC 9110's 409 already means "conflict with the
		// current state", so there is no invented fact to remove.
		{"unknown code 409 keeps 409 semantics", http.StatusConflict, `{"error":"lease is migrating","code":"draining"}`, ErrInvalidState, true},
		{"cross-status code on 409 keeps 409 semantics", http.StatusConflict, `{"error":"too big","code":"demote_exceeds_tier"}`, ErrInvalidState, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				if tt.body != "" {
					_, _ = w.Write([]byte(tt.body))
				}
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name: "unreadable-body", BaseURL: server.URL, Timeout: 5 * time.Second,
			})
			err := client.Restore(context.Background(), RestoreRequest{
				LeaseUUID: "new-1", FromLeaseUUID: "old-1", Tenant: "t", CallbackURL: "http://fred/cb",
			})
			assert.ErrorIs(t, err, tt.wantErr)
			if !tt.wantSame {
				assert.NotErrorIs(t, err, ErrNotRetained,
					"an unreadable body must not masquerade as the documented bare status")
				assert.NotContains(t, err.Error(), "/var/lib/fred", "raw body must not survive")
			}
		})
	}
}

// TestHTTPClient_MalformedErrorBody_CountedAndLogged verifies the operator half
// of the CWE-209 split: the detail withheld from the tenant is relocated to a
// metric and the log, not deleted.
func TestHTTPClient_MalformedErrorBody_CountedAndLogged(t *testing.T) {
	counter := prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "test_malformed_error_body_total"},
		[]string{"backend", "operation"},
	)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("not json"))
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:                    "be-1",
		BaseURL:                 server.URL,
		Timeout:                 5 * time.Second,
		MalformedErrorBodyTotal: counter,
	})

	// Seed the OPPOSITE expectation first: WithLabelValues auto-creates a series
	// at 0, so asserting ==0 on a never-written counter passes vacuously.
	counter.WithLabelValues("be-1", "provision").Add(7)
	require.InDelta(t, 7.0, promtestutil.ToFloat64(counter.WithLabelValues("be-1", "provision")), 0.001)

	// Capture the log too. OPERATIONS.md tells the operator to find the raw body
	// in this exact line, so the log is part of the contract, not incidental —
	// asserting only the counter would let the slog.Warn be deleted silently.
	var rec logRecorder
	prev := slog.Default()
	slog.SetDefault(slog.New(&rec))
	t.Cleanup(func() { slog.SetDefault(prev) })

	err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	require.ErrorIs(t, err, ErrMalformedErrorBody)

	assert.InDelta(t, 8.0, promtestutil.ToFloat64(counter.WithLabelValues("be-1", "provision")), 0.001,
		"a malformed error body must be counted for the backend that sent it")

	entry, found := rec.find("backend returned a malformed error body")
	require.True(t, found, "the malformed body must be logged for operators (OPERATIONS.md runbook)")
	assert.Equal(t, slog.LevelWarn, entry.Level)
	assert.Equal(t, "be-1", entry.attr("backend"), "log must name the offending backend")
	assert.Equal(t, "provision", entry.attr("operation"), "log must name the operation")
	assert.Equal(t, "not json", entry.attr("body"),
		"the raw body must survive INTO THE LOG — it is withheld from the tenant, not discarded")
}

// logRecorder is a minimal slog.Handler that keeps records for assertion.
type logRecorder struct {
	mu      sync.Mutex
	records []loggedRecord
}

type loggedRecord struct {
	Level slog.Level
	Msg   string
	Attrs map[string]string
}

func (r *loggedRecord) attr(k string) string { return r.Attrs[k] }

func (r *logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *logRecorder) Handle(_ context.Context, rec slog.Record) error {
	entry := loggedRecord{Level: rec.Level, Msg: rec.Message, Attrs: map[string]string{}}
	rec.Attrs(func(a slog.Attr) bool {
		entry.Attrs[a.Key] = a.Value.String()
		return true
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, entry)
	return nil
}

func (r *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *logRecorder) WithGroup(string) slog.Handler      { return r }

// find returns the first record whose message contains sub.
func (r *logRecorder) find(sub string) (loggedRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.records {
		if strings.Contains(rec.Msg, sub) {
			return rec, true
		}
	}
	return loggedRecord{}, false
}

// TestHTTPClient_Provision_ValidationError_DoesNotTripCircuitBreaker verifies that
// 400 errors don't trip the circuit breaker (they're permanent client errors, not transient backend failures).
func TestHTTPClient_Provision_ValidationError_DoesNotTripCircuitBreaker(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		http.Error(w, `{"error":"validation error"}`, http.StatusBadRequest)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-validation-cb",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
	})

	// Make 10 requests that all return 400 (ErrValidation)
	for i := range 10 {
		err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
		assert.ErrorIs(t, err, ErrValidation, "Request %d should return ErrValidation", i+1)
		assert.NotErrorIs(t, err, ErrCircuitOpen, "Circuit should not have opened at request %d", i+1)
	}

	// All 10 requests should have reached the server
	assert.Equal(t, 10, requestCount)
}

func TestHTTPClient_GetInfo(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if r.URL.Path == "/info/found-uuid" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(LeaseInfo{
				Host:     "test.example.com",
				Protocol: "https",
			})
			return
		}

		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test",
		BaseURL: server.URL,
	})

	// Test found
	info, err := client.GetInfo(context.Background(), "found-uuid")
	require.NoError(t, err)
	assert.Equal(t, "test.example.com", info.Host)

	// Test not found
	_, err = client.GetInfo(context.Background(), "not-found-uuid")
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

func TestHTTPClient_Deprovision(t *testing.T) {
	var receivedUUID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/deprovision" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		var req map[string]string
		json.NewDecoder(r.Body).Decode(&req)
		receivedUUID = req["lease_uuid"]

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test",
		BaseURL: server.URL,
	})

	err := client.Deprovision(context.Background(), "lease-to-delete")
	require.NoError(t, err)
	assert.Equal(t, "lease-to-delete", receivedUUID)
}

func TestHTTPClient_ListProvisions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/provisions" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"provisions": []ProvisionInfo{
				{LeaseUUID: "018f47a2-8b1c-7def-8123-456789abcdef", Status: ProvisionStatusReady},
				{LeaseUUID: "018f47a2-8b1c-7def-8123-456789abcdee", Status: ProvisionStatusProvisioning},
			},
		})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test",
		BaseURL: server.URL,
	})

	provisions, err := client.ListProvisions(context.Background())
	require.NoError(t, err)
	assert.Len(t, provisions, 2)
}

func TestHTTPClient_Name(t *testing.T) {
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "my-backend",
		BaseURL: "http://example.com",
	})

	assert.Equal(t, "my-backend", client.Name())
}

func TestHTTPClient_CircuitBreaker(t *testing.T) {
	failCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failCount++
		http.Error(w, "server error", http.StatusInternalServerError)
	}))
	defer server.Close()

	// Configure circuit breaker to trip after 3 failures with a short timeout
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-cb",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
		CBTimeout:       100 * time.Millisecond, // Short timeout for testing
	})

	// First 3 calls should go through to server (and fail)
	for range 3 {
		err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrCircuitOpen)
	}

	// Verify server received all 3 requests
	assert.Equal(t, 3, failCount)

	// 4th call should fail immediately with circuit open error
	err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	assert.ErrorIs(t, err, ErrCircuitOpen)

	// Server should not receive the 4th request (circuit is open)
	assert.Equal(t, 3, failCount)

	// Wait for circuit breaker timeout to transition to half-open
	time.Sleep(150 * time.Millisecond)

	// Next call should go through (half-open state) but still fail
	err = client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	assert.NotErrorIs(t, err, ErrCircuitOpen)
	assert.Equal(t, 4, failCount)
}

func TestHTTPClient_CircuitBreaker_Recovery(t *testing.T) {
	callCount := 0
	shouldFail := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if shouldFail {
			http.Error(w, "server error", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	// Configure circuit breaker to trip after 2 failures
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-cb-recovery",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 2,
		CBTimeout:       100 * time.Millisecond,
	})

	// Fail twice to trip the breaker
	for range 2 {
		_ = client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	}

	// Verify circuit is open
	err := client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	assert.ErrorIs(t, err, ErrCircuitOpen)

	// Wait for half-open
	time.Sleep(150 * time.Millisecond)

	// Now make the server healthy
	shouldFail = false

	// This call should succeed and close the circuit
	err = client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
	assert.NoError(t, err)

	// Verify circuit is closed by making more calls
	for range 3 {
		err = client.Provision(context.Background(), ProvisionRequest{LeaseUUID: "test"})
		assert.NoError(t, err)
	}
}

func TestHTTPClient_Health_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			t.Errorf("Expected /health path, got %s", r.URL.Path)
		}
		if r.Method != http.MethodGet {
			t.Errorf("Expected GET method, got %s", r.Method)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-health",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Health(context.Background())
	assert.NoError(t, err)
}

func TestHTTPClient_Health_Unhealthy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-health-unhealthy",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Health(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "503")
}

func TestHTTPClient_Health_ConnectionError(t *testing.T) {
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-health-conn-err",
		BaseURL: "http://localhost:59999", // Unlikely to be in use
		Timeout: 100 * time.Millisecond,
	})

	err := client.Health(context.Background())
	assert.Error(t, err)
}

func TestHTTPClient_Health_ContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-health-ctx",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := client.Health(ctx)
	assert.Error(t, err)
}

// TestHTTPClient_CircuitBreaker_NotProvisioned_DoesNotTrip verifies that 404 responses
// from GetInfo (ErrNotProvisioned) do not count toward the circuit breaker failure threshold.
// This is important because "lease not provisioned" is a valid response, not a backend failure.
func TestHTTPClient_CircuitBreaker_NotProvisioned_DoesNotTrip(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		// Always return 404 - lease not provisioned
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	// Configure circuit breaker to trip after 3 failures
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-cb-404",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
		CBTimeout:       100 * time.Millisecond,
	})

	// Make 10 requests that all return 404 (ErrNotProvisioned)
	for i := range 10 {
		_, err := client.GetInfo(context.Background(), "nonexistent-lease")
		assert.ErrorIs(t, err, ErrNotProvisioned, "GetInfo() call %d", i+1)
	}

	// All 10 requests should have reached the server (circuit never opened)
	assert.Equal(t, 10, requestCount, "Server should have received 10 requests (circuit should not have opened)")

	// Verify circuit is still closed by making another request
	_, err := client.GetInfo(context.Background(), "another-lease")
	assert.NotErrorIs(t, err, ErrCircuitOpen)
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

// TestHTTPClient_CircuitBreaker_404sResetFailureCount verifies that 404 responses
// reset the consecutive failure count (since they're valid responses).
// This means intermixed 404s and 500s won't trip the breaker unless there are
// enough consecutive 500s.
func TestHTTPClient_CircuitBreaker_404sResetFailureCount(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		// Alternate: 404, 500, 404, 500... - never 3 consecutive 500s
		if requestCount%2 == 0 {
			http.Error(w, "server error", http.StatusInternalServerError)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-cb-mixed",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
		CBTimeout:       100 * time.Millisecond,
	})

	// Make 10 requests - circuit should NOT open because 404s reset consecutive failure count
	for i := range 10 {
		_, err := client.GetInfo(context.Background(), "test-lease")
		assert.NotErrorIs(t, err, ErrCircuitOpen, "Circuit should not have opened at request %d - 404s should reset failure count", i+1)
	}

	// All 10 requests should have gone through
	assert.Equal(t, 10, requestCount)
}

// TestHTTPClient_CircuitBreaker_ConsecutiveFailuresTrip verifies that consecutive
// real errors (500s) still trip the circuit breaker.
func TestHTTPClient_CircuitBreaker_ConsecutiveFailuresTrip(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		// Always return 500
		http.Error(w, "server error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-cb-consecutive",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
		CBTimeout:       100 * time.Millisecond,
	})

	// First 3 calls should go through and fail
	for i := range 3 {
		_, err := client.GetInfo(context.Background(), "test-lease")
		assert.NotErrorIs(t, err, ErrCircuitOpen, "Circuit should not be open yet at call %d", i+1)
	}

	// 4th call should fail with circuit open
	_, err := client.GetInfo(context.Background(), "test-lease")
	assert.ErrorIs(t, err, ErrCircuitOpen)

	// Server should have received exactly 3 requests
	assert.Equal(t, 3, requestCount)
}

func TestHTTPClient_Provision_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-signing-provision"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	err := client.Provision(context.Background(), ProvisionRequest{
		LeaseUUID:    "lease-hmac-1",
		Tenant:       "tenant-1",
		ProviderUUID: "provider-1",
		Items:        []LeaseItem{{SKU: "gpu-a100", Quantity: 1}},
		CallbackURL:  "http://fred/callbacks/provision",
	})
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature should verify successfully")
}

func TestHTTPClient_Deprovision_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-signing-deprovision"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-deprov",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	err := client.Deprovision(context.Background(), "lease-to-delete")
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature should verify successfully")
}

func TestHTTPClient_Provision_NoHMAC_NoHeader(t *testing.T) {
	var capturedSig string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	// No Secret configured
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-no-hmac",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Provision(context.Background(), ProvisionRequest{
		LeaseUUID:    "lease-no-hmac",
		Tenant:       "tenant-1",
		ProviderUUID: "provider-1",
		Items:        []LeaseItem{{SKU: "gpu-a100", Quantity: 1}},
		CallbackURL:  "http://fred/callbacks/provision",
	})
	require.NoError(t, err)

	assert.Empty(t, capturedSig, "X-Fred-Signature header should be absent when no secret configured")
}

func TestHTTPClient_GetInfo_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-signing-getinfo!"

	var capturedSig, capturedMethod, capturedURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(LeaseInfo{Host: "example.com"})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-getinfo",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	info, err := client.GetInfo(context.Background(), "lease-1")
	require.NoError(t, err)
	require.NotNil(t, info)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present on GET /info")
	// GET requests sign an empty body.
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, nil, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature for GET request (nil body) should verify")
}

func TestHTTPClient_ListProvisions_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-signing-listprov"

	var capturedSig, capturedMethod, capturedURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"provisions": []ProvisionInfo{},
		})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-listprov",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	_, err := client.ListProvisions(context.Background())
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present on GET /provisions")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, nil, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature for GET request (nil body) should verify")
}

func TestHTTPClient_LookupProvisions(t *testing.T) {
	t.Run("OK with subset", func(t *testing.T) {
		var capturedQuery []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedQuery = r.URL.Query()["lease_uuid"]
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ListProvisionsResponse{
				Provisions: []ProvisionInfo{
					{LeaseUUID: "uuid-1", Status: ProvisionStatusReady},
				},
			})
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
		got, err := client.LookupProvisions(context.Background(), []string{"uuid-1", "uuid-2"})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "uuid-1", got[0].LeaseUUID)
		assert.Equal(t, []string{"uuid-1", "uuid-2"}, capturedQuery)
	})

	t.Run("rejects empty input", func(t *testing.T) {
		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: "http://example.com"})
		_, err := client.LookupProvisions(context.Background(), nil)
		assert.Error(t, err)
		_, err = client.LookupProvisions(context.Background(), []string{})
		assert.Error(t, err)
	})

	t.Run("rejects over cap", func(t *testing.T) {
		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: "http://example.com"})
		tooMany := make([]string, MaxLookupUUIDs+1)
		for i := range tooMany {
			tooMany[i] = "uuid"
		}
		_, err := client.LookupProvisions(context.Background(), tooMany)
		assert.Error(t, err)
	})

	t.Run("404 returns nil result with no error (defensive)", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
		got, err := client.LookupProvisions(context.Background(), []string{"uuid-1"})
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("backend error propagates", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
		_, err := client.LookupProvisions(context.Background(), []string{"uuid-1"})
		assert.Error(t, err)
	})

	t.Run("HMAC signing on GET (nil body)", func(t *testing.T) {
		const secret = "test-secret-for-lookup-provisions"

		var capturedSig, capturedMethod, capturedURI string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedSig = r.Header.Get(hmacauth.SignatureHeader)
			capturedMethod = r.Method
			capturedURI = r.URL.RequestURI()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: []ProvisionInfo{}})
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name: "test-hmac-lookup", BaseURL: server.URL, Timeout: 5 * time.Second, Secret: secret,
		})

		_, err := client.LookupProvisions(context.Background(), []string{"uuid-1"})
		require.NoError(t, err)
		assert.NotEmpty(t, capturedSig)
		assert.NoError(t, hmacauth.Verify(secret, capturedMethod, capturedURI, nil, capturedSig, 5*time.Minute))
	})

	t.Run("stable URL ordering across permutations", func(t *testing.T) {
		// Verify the in-place sort produces identical URLs regardless of caller order.
		var capturedURLs []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedURLs = append(capturedURLs, r.URL.RawQuery)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: []ProvisionInfo{}})
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
		_, err := client.LookupProvisions(context.Background(), []string{"uuid-3", "uuid-1", "uuid-2"})
		require.NoError(t, err)
		_, err = client.LookupProvisions(context.Background(), []string{"uuid-1", "uuid-3", "uuid-2"})
		require.NoError(t, err)

		require.Len(t, capturedURLs, 2)
		assert.Equal(t, capturedURLs[0], capturedURLs[1],
			"identical UUID sets should produce identical URLs regardless of caller order")
	})

	t.Run("does not mutate caller slice", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: []ProvisionInfo{}})
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
		input := []string{"uuid-3", "uuid-1", "uuid-2"}
		original := append([]string(nil), input...)
		_, err := client.LookupProvisions(context.Background(), input)
		require.NoError(t, err)
		assert.Equal(t, original, input, "LookupProvisions must not sort the caller's slice")
	})
}

func TestHTTPClient_GetInfo_NoHMAC_NoHeader(t *testing.T) {
	var capturedSig string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(LeaseInfo{Host: "example.com"})
	}))
	defer server.Close()

	// No Secret configured
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-no-hmac-getinfo",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	_, err := client.GetInfo(context.Background(), "lease-1")
	require.NoError(t, err)

	assert.Empty(t, capturedSig, "X-Fred-Signature header should be absent when no secret configured")
}

func TestHTTPClient_Restart(t *testing.T) {
	var receivedReq RestartRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/restart" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-restart",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	requestID := testMaintenanceRequestID(t)
	err := client.Restart(context.Background(), RestartRequest{MaintenanceID: requestID,
		LeaseUUID:   "lease-restart-1",
		CallbackURL: "http://fred/callbacks/provision",
	})
	require.NoError(t, err)
	assert.Equal(t, requestID, receivedReq.MaintenanceID)
	assert.Equal(t, "lease-restart-1", receivedReq.LeaseUUID)
	assert.Equal(t, "http://fred/callbacks/provision", receivedReq.CallbackURL)
}

func TestHTTPClient_Restart_NotProvisioned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-restart-404",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Restart(context.Background(), RestartRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "nonexistent"})
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

func TestHTTPClient_Restart_InvalidState(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-restart-409",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Restart(context.Background(), RestartRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "busy-lease"})
	assert.ErrorIs(t, err, ErrInvalidState)
}

func TestHTTPClient_Restart_ServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-restart-500",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Restart(context.Background(), RestartRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "test"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPClient_Restart_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-restart"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-restart",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	err := client.Restart(context.Background(), RestartRequest{MaintenanceID: testMaintenanceRequestID(t),
		LeaseUUID:   "lease-hmac-restart",
		CallbackURL: "http://fred/callbacks/provision",
	})
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature should verify successfully")
}

func TestHTTPClient_ReconcileCustomDomain(t *testing.T) {
	var receivedReq ReconcileCustomDomainRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/reconcile_custom_domain" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-reconcile",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	items := []LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "web", CustomDomain: "foo.example.com"},
		{SKU: "docker-small", Quantity: 1, ServiceName: "db"},
	}
	err := client.ReconcileCustomDomain(context.Background(), "lease-1", items)
	require.NoError(t, err)
	assert.Equal(t, "lease-1", receivedReq.LeaseUUID)
	require.Len(t, receivedReq.Items, 2)
	assert.Equal(t, "web", receivedReq.Items[0].ServiceName)
	assert.Equal(t, "foo.example.com", receivedReq.Items[0].CustomDomain)
	assert.Equal(t, "db", receivedReq.Items[1].ServiceName)
	assert.Equal(t, "", receivedReq.Items[1].CustomDomain)
}

func TestHTTPClient_ReconcileCustomDomain_AcceptsAccepted(t *testing.T) {
	// Server may return 202 Accepted as well as 204 No Content; client
	// must accept both.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-reconcile-202",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	require.NoError(t, client.ReconcileCustomDomain(context.Background(), "lease-1", nil))
}

func TestHTTPClient_ReconcileCustomDomain_NotProvisioned(t *testing.T) {
	// 404 from /reconcile_custom_domain must map back to ErrNotProvisioned
	// so the circuit breaker's IsSuccessful exemption applies; otherwise
	// routine reconcile-tick races on a deprovisioned lease would count
	// toward the CB trip threshold.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-reconcile-404",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.ReconcileCustomDomain(context.Background(), "lease-1", nil)
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

func TestHTTPClient_ReconcileCustomDomain_InvalidState(t *testing.T) {
	// Same rationale as the 404 mapping: 409 must surface as ErrInvalidState
	// so it stays exempt from the circuit breaker.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-reconcile-409",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.ReconcileCustomDomain(context.Background(), "lease-1", nil)
	assert.ErrorIs(t, err, ErrInvalidState)
}

func TestHTTPClient_ReconcileCustomDomain_ServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-reconcile-500",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.ReconcileCustomDomain(context.Background(), "lease-1", nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPClient_ReconcileCustomDomain_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-reconcile"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-reconcile",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	require.NoError(t, client.ReconcileCustomDomain(context.Background(), "lease-1", []LeaseItem{
		{SKU: "docker-small", Quantity: 1, ServiceName: "web", CustomDomain: "foo.example.com"},
	}))

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	require.NoError(t, hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute))
}

func TestHTTPClient_Update(t *testing.T) {
	var receivedReq UpdateRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/update" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&receivedReq); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-update",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	requestID := testMaintenanceRequestID(t)
	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: requestID,
		LeaseUUID:   "lease-update-1",
		CallbackURL: "http://fred/callbacks/provision",
		Payload:     []byte("base64-manifest"),
	})
	require.NoError(t, err)
	assert.Equal(t, requestID, receivedReq.MaintenanceID)
	assert.Equal(t, "lease-update-1", receivedReq.LeaseUUID)
	assert.Equal(t, []byte("base64-manifest"), receivedReq.Payload)
}

func TestHTTPClient_Update_NotProvisioned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-update-404",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "nonexistent"})
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

func TestHTTPClient_Update_InvalidState(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-update-409",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "busy-lease"})
	assert.ErrorIs(t, err, ErrInvalidState)
}

func TestHTTPClient_Update_ValidationError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{
			"error":           "validation error: invalid manifest: bad json",
			"validation_code": "invalid_manifest",
		})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-update-400",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "test"})
	assert.ErrorIs(t, err, ErrValidation)
	assert.ErrorIs(t, err, ErrInvalidManifest)
}

func TestHTTPClient_Update_ServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-update-500",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: testMaintenanceRequestID(t), LeaseUUID: "test"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPClient_MaintenanceCapacityRefusalIsDefinitive(t *testing.T) {
	for name, invoke := range map[string]func(*HTTPClient) error{
		"restart": func(client *HTTPClient) error {
			return client.Restart(t.Context(), RestartRequest{
				MaintenanceID: testMaintenanceRequestID(t),
				LeaseUUID:     "lease-restart-capacity", CallbackURL: "https://fred.test/callback",
			})
		},
		"update": func(client *HTTPClient) error {
			return client.Update(t.Context(), UpdateRequest{
				MaintenanceID: testMaintenanceRequestID(t),
				LeaseUUID:     "lease-update-capacity", CallbackURL: "https://fred.test/callback",
				Payload: []byte("manifest"),
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
					"error": "maintenance receipt capacity exhausted",
					"code":  CodeInsufficientResources,
				}))
			}))
			defer server.Close()
			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name: name + "-capacity", BaseURL: server.URL, Timeout: time.Second,
			})

			err := invoke(client)
			assert.ErrorIs(t, err, ErrCapacityRefused)
		})
	}
}

func TestHTTPClient_Update_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-update"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-update",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	err := client.Update(context.Background(), UpdateRequest{MaintenanceID: testMaintenanceRequestID(t),
		LeaseUUID:   "lease-hmac-update",
		CallbackURL: "http://fred/callbacks/provision",
		Payload:     []byte("manifest-data"),
	})
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature should verify successfully")
}

func TestHTTPClient_GetReleases(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/releases/lease-rel-1" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode([]ReleaseInfo{
			{Version: 1, Image: "nginx:1.0", Status: "superseded"},
			{Version: 2, Image: "nginx:2.0", Status: "active"},
		})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-releases",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	releases, err := client.GetReleases(context.Background(), "lease-rel-1")
	require.NoError(t, err)
	require.Len(t, releases, 2)
	assert.Equal(t, 1, releases[0].Version)
	assert.Equal(t, "nginx:1.0", releases[0].Image)
	assert.Equal(t, "superseded", releases[0].Status)
	assert.Equal(t, 2, releases[1].Version)
	assert.Equal(t, "nginx:2.0", releases[1].Image)
	assert.Equal(t, "active", releases[1].Status)
}

func TestHTTPClient_GetReleases_DefaultLimitExceedsLegacyEightMiBCliff(t *testing.T) {
	manifest := bytes.Repeat([]byte{'x'}, 900_000)
	want := make([]ReleaseInfo, 7)
	for i := range want {
		want[i] = ReleaseInfo{
			Version:   i + 1,
			Image:     "example.invalid/workload:latest",
			Status:    "superseded",
			CreatedAt: time.Unix(int64(i+1), 0).UTC(),
			Manifest:  manifest,
		}
	}
	body, err := json.Marshal(want)
	require.NoError(t, err)
	// Backend handlers use json.Encoder, whose trailing newline is part of the
	// response-body ceiling even though it is not part of the stored history.
	body = append(body, '\n')
	require.Greater(t, int64(len(body)), int64(8<<20))
	require.LessOrEqual(t, int64(len(body)), DefaultMaxReleasesBytes)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-default-release-history-limit",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	got, err := client.GetReleases(context.Background(), "lease-large-history")
	require.NoError(t, err)
	require.Len(t, got, len(want))
	require.Equal(t, manifest, got[len(got)-1].Manifest)
}

func TestHTTPClient_GetReleases_NotProvisioned(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-releases-404",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	_, err := client.GetReleases(context.Background(), "nonexistent")
	assert.ErrorIs(t, err, ErrNotProvisioned)
}

func TestHTTPClient_GetReleases_ServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-releases-500",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	_, err := client.GetReleases(context.Background(), "test")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPClient_GetReleases_EmptyList(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode([]ReleaseInfo{})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-releases-empty",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
	})

	releases, err := client.GetReleases(context.Background(), "lease-no-releases")
	require.NoError(t, err)
	assert.Empty(t, releases)
}

func TestHTTPClient_GetReleases_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-releases"

	var capturedSig, capturedMethod, capturedURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode([]ReleaseInfo{})
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-releases",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	_, err := client.GetReleases(context.Background(), "lease-1")
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present on GET /releases")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, nil, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature for GET request (nil body) should verify")
}

func TestDecodeJSONLimited(t *testing.T) {
	t.Run("within limit", func(t *testing.T) {
		body := io.NopCloser(bytes.NewReader([]byte(`{"host":"example.com"}`)))
		var info LeaseInfo
		err := decodeJSONLimited(body, 1024, &info)
		require.NoError(t, err)
		assert.Equal(t, "example.com", info.Host)
	})

	t.Run("exactly at limit", func(t *testing.T) {
		payload := `{"k":"` + strings.Repeat("x", 90) + `"}`
		body := io.NopCloser(bytes.NewReader([]byte(payload)))
		var info LeaseInfo
		err := decodeJSONLimited(body, int64(len(payload)), &info)
		require.NoError(t, err)
	})

	t.Run("exceeds limit by one byte", func(t *testing.T) {
		payload := `{"k":"` + strings.Repeat("x", 90) + `"}`
		body := io.NopCloser(bytes.NewReader([]byte(payload)))
		var info LeaseInfo
		err := decodeJSONLimited(body, int64(len(payload))-1, &info)
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("invalid JSON within limit", func(t *testing.T) {
		body := io.NopCloser(bytes.NewReader([]byte(`not json`)))
		var info LeaseInfo
		err := decodeJSONLimited(body, 1024, &info)
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrResponseTooLarge)
	})
}

type endlessCountingBody struct {
	read   int64
	closed bool
}

func (body *endlessCountingBody) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	body.read += int64(len(p))
	return len(p), nil
}

func (body *endlessCountingBody) Close() error {
	body.closed = true
	return nil
}

func TestBackendResponseDrainsAreBounded(t *testing.T) {
	t.Run("discard and close", func(t *testing.T) {
		body := &endlessCountingBody{}
		discardAndCloseResponse(&http.Response{Body: body})
		assert.Equal(t, maxResponseDrainBytes, body.read)
		assert.True(t, body.closed)
	})

	t.Run("error envelope", func(t *testing.T) {
		body := &endlessCountingBody{}
		got := readErrorBodyBytes(&http.Response{Body: body})
		assert.Len(t, got, maxBackendErrorBytes+1)
		assert.Equal(t, int64(maxBackendErrorBytes+1)+maxResponseDrainBytes, body.read)
	})

	t.Run("oversized JSON", func(t *testing.T) {
		const limit int64 = 32
		body := &endlessCountingBody{}
		var decoded map[string]any
		err := decodeJSONLimited(body, limit, &decoded)
		assert.ErrorIs(t, err, ErrResponseTooLarge)
		assert.Equal(t, limit+1+maxResponseDrainBytes, body.read)
	})
}

func TestHTTPClient_ResponseSizeLimits(t *testing.T) {
	// oversizedHandler returns an HTTP handler that writes exactly size bytes
	// of valid JSON for the given endpoint type.
	oversizedJSON := func(size int) []byte {
		// Build a JSON object with a padding field large enough to exceed the limit.
		// {"pad":"xxxx..."} — overhead is ~10 bytes for framing.
		padLen := size - 10
		if padLen < 0 {
			padLen = 0
		}
		return []byte(`{"pad":"` + strings.Repeat("x", padLen) + `"}`)
	}

	t.Run("GetInfo rejects oversized response", func(t *testing.T) {
		const limit int64 = 512
		body := oversizedJSON(int(limit) + 100)

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(body)
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:         "test-size-info",
			BaseURL:      server.URL,
			Timeout:      5 * time.Second,
			MaxInfoBytes: limit,
		})

		_, err := client.GetInfo(context.Background(), "lease-1")
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("GetProvision rejects oversized response", func(t *testing.T) {
		const limit int64 = 512
		body, _ := json.Marshal(ProvisionInfo{LeaseUUID: strings.Repeat("x", int(limit))})

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(body)
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:              "test-size-provision",
			BaseURL:           server.URL,
			Timeout:           5 * time.Second,
			MaxProvisionBytes: limit,
		})

		_, err := client.GetProvision(context.Background(), "lease-1")
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("ListProvisions rejects oversized response", func(t *testing.T) {
		const limit int64 = 256

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(oversizedJSON(int(limit) + 100))
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:               "test-size-provisions",
			BaseURL:            server.URL,
			Timeout:            5 * time.Second,
			MaxProvisionsBytes: limit,
		})

		_, err := client.ListProvisions(context.Background())
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("LookupProvisions rejects oversized response", func(t *testing.T) {
		const limit int64 = 256

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(oversizedJSON(int(limit) + 100))
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:                     "test-size-lookup",
			BaseURL:                  server.URL,
			Timeout:                  5 * time.Second,
			MaxLookupProvisionsBytes: limit,
		})

		_, err := client.LookupProvisions(context.Background(), []string{"uuid-1"})
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("GetLogs rejects oversized response", func(t *testing.T) {
		const limit int64 = 256

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(oversizedJSON(int(limit) + 100))
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:         "test-size-logs",
			BaseURL:      server.URL,
			Timeout:      5 * time.Second,
			MaxLogsBytes: limit,
		})

		_, err := client.GetLogs(context.Background(), "lease-1", 100)
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("GetReleases rejects oversized response", func(t *testing.T) {
		const limit int64 = 256

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write(oversizedJSON(int(limit) + 100))
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:             "test-size-releases",
			BaseURL:          server.URL,
			Timeout:          5 * time.Second,
			MaxReleasesBytes: limit,
		})

		_, err := client.GetReleases(context.Background(), "lease-1")
		assert.ErrorIs(t, err, ErrResponseTooLarge)
	})

	t.Run("within-limit responses still succeed", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(LeaseInfo{Host: "ok.example.com"})
		}))
		defer server.Close()

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:         "test-size-ok",
			BaseURL:      server.URL,
			Timeout:      5 * time.Second,
			MaxInfoBytes: 4096,
		})

		info, err := client.GetInfo(context.Background(), "lease-1")
		require.NoError(t, err)
		assert.Equal(t, "ok.example.com", info.Host)
	})
}

func TestPositiveOr(t *testing.T) {
	assert.Equal(t, int64(100), positiveOr(100, 999), "positive value should be used")
	assert.Equal(t, int64(999), positiveOr(0, 999), "zero should fall back to default")
	assert.Equal(t, int64(999), positiveOr(-1, 999), "negative should fall back to default")
	assert.Equal(t, int64(999), positiveOr(-999, 999), "large negative should fall back to default")
	assert.Equal(t, int64(1), positiveOr(1, 999), "boundary: 1 is positive")
}

func TestNewHTTPClient_NegativeLimitsNormalized(t *testing.T) {
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:               "test-negative-limits",
		BaseURL:            "http://example.com",
		MaxInfoBytes:       -1,
		MaxProvisionBytes:  -100,
		MaxProvisionsBytes: 0,
		MaxLogsBytes:       -999,
		MaxReleasesBytes:   -1,
	})

	assert.Equal(t, DefaultMaxInfoBytes, client.maxInfoBytes)
	assert.Equal(t, DefaultMaxProvisionBytes, client.maxProvisionBytes)
	assert.Equal(t, DefaultMaxProvisionsBytes, client.maxProvisionsBytes)
	assert.Equal(t, DefaultMaxLogsBytes, client.maxLogsBytes)
	assert.Equal(t, DefaultMaxReleasesBytes, client.maxReleasesBytes)
}

func TestRecordMetrics_NilCollectors(t *testing.T) {
	t.Run("both nil — no panic", func(t *testing.T) {
		client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: "http://localhost"})
		assert.NotPanics(t, func() {
			client.recordMetrics(requestProvision, time.Now(), nil)
			client.recordMetrics(requestDeprovision, time.Now(), assert.AnError)
		})
	})

	t.Run("only RequestDuration set — no panic", func(t *testing.T) {
		hist := prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "test_duration_partial",
			Help: "test",
		}, []string{"backend", "operation", "status"})

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:            "test",
			BaseURL:         "http://localhost",
			RequestDuration: hist,
		})
		assert.NotPanics(t, func() {
			client.recordMetrics(requestProvision, time.Now(), nil)
		})
		// Histogram was observed (1 sample); use testutil.CollectAndCount to verify.
		assert.Equal(t, 1, promtestutil.CollectAndCount(hist))
	})

	t.Run("only RequestsTotal set", func(t *testing.T) {
		counter := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "test_requests_partial",
			Help: "test",
		}, []string{"backend", "operation", "status"})

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:          "test",
			BaseURL:       "http://localhost",
			RequestsTotal: counter,
		})
		assert.NotPanics(t, func() {
			client.recordMetrics(requestProvision, time.Now(), nil)
		})
		assert.Equal(t, 1.0, promtestutil.ToFloat64(counter.WithLabelValues("test", "provision", "success")))
	})

	t.Run("both set — records to both", func(t *testing.T) {
		hist := prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "test_duration_both",
			Help: "test",
		}, []string{"backend", "operation", "status"})
		counter := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "test_requests_both",
			Help: "test",
		}, []string{"backend", "operation", "status"})

		client := newUnboundHTTPClientForTest(HTTPClientConfig{
			Name:            "test",
			BaseURL:         "http://localhost",
			RequestDuration: hist,
			RequestsTotal:   counter,
		})
		client.recordMetrics(requestGetInfo, time.Now(), nil)
		client.recordMetrics(requestGetInfo, time.Now(), assert.AnError)

		assert.Equal(t, 1.0, promtestutil.ToFloat64(counter.WithLabelValues("test", "get_info", "success")))
		assert.Equal(t, 1.0, promtestutil.ToFloat64(counter.WithLabelValues("test", "get_info", "error")))
	})
}

func TestNormalizeServiceNames(t *testing.T) {
	legacy := LeaseItem{SKU: "small", Quantity: 2, CustomDomain: "app.example"}
	want := legacy
	want.ServiceName = "app"
	items := []LeaseItem{legacy}
	require.NoError(t, NormalizeServiceNames(items))
	require.Equal(t, []LeaseItem{want}, items)
	require.NoError(t, NormalizeServiceNames(items))
	require.Equal(t, []LeaseItem{want}, items)
	for _, invalid := range [][]LeaseItem{{legacy, legacy}, {legacy, want}, {want, legacy}} {
		before := slices.Clone(invalid)
		require.ErrorIs(t, NormalizeServiceNames(invalid), ErrInvalidManifest)
		require.Equal(t, before, invalid)
	}
	named := []LeaseItem{want, {ServiceName: "db", SKU: "disk", Quantity: 1}}
	before := slices.Clone(named)
	require.NoError(t, NormalizeServiceNames(named))
	require.Equal(t, before, named)
	require.ErrorIs(t, NormalizeServiceNames([]LeaseItem{}), ErrValidation)
	require.ErrorIs(t, NormalizeServiceNames(nil), ErrValidation)
	require.ErrorIs(t, NormalizeProvisionRequest(nil), ErrValidation)
}

func TestNormalizeProvisionRequest_AutoTagsSingleUnnamedItem(t *testing.T) {
	req := ProvisionRequest{
		LeaseUUID: "u", Tenant: "t",
		Items: []LeaseItem{{SKU: "docker-micro", Quantity: 1}},
	}
	if err := NormalizeProvisionRequest(&req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := req.Items[0].ServiceName; got != "app" {
		t.Fatalf("expected service_name=app, got %q", got)
	}
}

func TestNormalizeProvisionRequest_PreservesNamedItems(t *testing.T) {
	req := ProvisionRequest{
		Items: []LeaseItem{
			{SKU: "docker-micro", Quantity: 1, ServiceName: "web"},
			{SKU: "docker-small", Quantity: 1, ServiceName: "db"},
		},
	}
	if err := NormalizeProvisionRequest(&req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Items[0].ServiceName != "web" || req.Items[1].ServiceName != "db" {
		t.Fatalf("service_name modified unexpectedly: %+v", req.Items)
	}
}

func TestNormalizeProvisionRequest_RejectsMixed(t *testing.T) {
	req := ProvisionRequest{
		Items: []LeaseItem{
			{SKU: "docker-micro", Quantity: 1, ServiceName: "web"},
			{SKU: "docker-small", Quantity: 1}, // missing
		},
	}
	err := NormalizeProvisionRequest(&req)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrInvalidManifest,
		"mixed service_name presence must surface as ErrInvalidManifest (caller filtering depends on it)")
}

// TestNormalizeProvisionRequest_RejectsEmptyItems covers the
// zero-items edge case: every provision must carry at least one
// LeaseItem after normalization, so an empty Items slice must be
// rejected at the boundary rather than allowed to silently produce
// a no-op provision downstream.
func TestNormalizeProvisionRequest_RejectsEmptyItems(t *testing.T) {
	req := ProvisionRequest{
		LeaseUUID: "u", Tenant: "t",
		Items: nil,
	}
	err := NormalizeProvisionRequest(&req)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation,
		"empty items must surface as ErrValidation (a structural request error, not a manifest shape error)")
}

// TestNormalizeProvisionRequest_RejectsNilRequest covers the
// programmer-error case where a nil *ProvisionRequest is passed in.
// Should return ErrValidation rather than panicking with nil deref.
func TestNormalizeProvisionRequest_RejectsNilRequest(t *testing.T) {
	err := NormalizeProvisionRequest(nil)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrValidation,
		"nil request must surface as ErrValidation rather than panicking")
}

// TestNormalizeProvisionRequest_RejectsMultipleUnnamed covers the
// case where the request claims to be "legacy form" (no service
// names) but carries multiple items. The legacy single-service
// contract structurally allows only ONE item per lease; multiple
// unnamed items have no defined semantics — reject rather than
// auto-tag them all with the same service name (which would create
// a name collision).
func TestNormalizeProvisionRequest_RejectsMultipleUnnamed(t *testing.T) {
	req := ProvisionRequest{
		LeaseUUID: "u", Tenant: "t",
		Items: []LeaseItem{
			{SKU: "docker-micro", Quantity: 1},
			{SKU: "docker-micro", Quantity: 1},
		},
	}
	err := NormalizeProvisionRequest(&req)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrInvalidManifest,
		"multiple unnamed items must surface as ErrInvalidManifest (structurally ambiguous wire shape)")
}

// TestNormalizeProvisionRequest_AcceptsSingleNamedItem locks in the
// boundary case adjacent to AutoTags: a single explicitly-named item
// passes through unchanged (no auto-tagging, no rejection).
func TestNormalizeProvisionRequest_AcceptsSingleNamedItem(t *testing.T) {
	req := ProvisionRequest{
		LeaseUUID: "u", Tenant: "t",
		Items: []LeaseItem{{SKU: "docker-micro", Quantity: 1, ServiceName: "custom"}},
	}
	require.NoError(t, NormalizeProvisionRequest(&req))
	require.Equal(t, "custom", req.Items[0].ServiceName,
		"single explicitly-named item must pass through unchanged")
}

func TestHTTPClient_GetLoadStats(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/stats", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"total_cpu_cores":8,"allocated_cpu_cores":2,"active_containers":3,"total_memory_mb":1024}`))
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})

	stats, err := client.GetLoadStats(context.Background())
	require.NoError(t, err)
	require.NotNil(t, stats)
	assert.Equal(t, 8.0, stats.TotalCPUCores)
	assert.Equal(t, 2.0, stats.AllocatedCPUCores)
	assert.Equal(t, 3, stats.ActiveContainers)

	ratio, ok := stats.CPUAllocatedRatio()
	assert.True(t, ok)
	assert.InDelta(t, 0.25, ratio, 1e-9)
}

func TestLoadStats_CPUAllocatedRatio(t *testing.T) {
	var nilStats *LoadStats
	_, ok := nilStats.CPUAllocatedRatio()
	assert.False(t, ok, "nil stats has no usable ratio")

	_, ok = (&LoadStats{TotalCPUCores: 0, AllocatedCPUCores: 5}).CPUAllocatedRatio()
	assert.False(t, ok, "zero total capacity has no usable ratio")

	ratio, ok := (&LoadStats{TotalCPUCores: 4, AllocatedCPUCores: 1}).CPUAllocatedRatio()
	assert.True(t, ok)
	assert.InDelta(t, 0.25, ratio, 1e-9)
}

// --- HTTPClient.Restore tests ---

func TestHTTPClientRestore_StatusMapping(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string // optional response body (for code-discriminated cases)
		wantErr    error
		wantNil    bool
	}{
		{
			name:       "202 Accepted returns nil",
			statusCode: http.StatusAccepted,
			wantNil:    true,
		},
		{
			name:       "422 Unprocessable Entity (no code) returns ErrNotRetained",
			statusCode: http.StatusUnprocessableEntity,
			wantErr:    ErrNotRetained,
		},
		{
			name:       "422 Unprocessable Entity with demote_exceeds_tier code returns ErrDemoteDataExceedsTier",
			statusCode: http.StatusUnprocessableEntity,
			body:       `{"error":"retained data exceeds the requested smaller tier: service \"app\": 3000 bytes used exceeds disk_mb=2 cap","code":"demote_exceeds_tier"}`,
			wantErr:    ErrDemoteDataExceedsTier,
		},
		{
			name:       "409 Conflict (no code) returns ErrInvalidState",
			statusCode: http.StatusConflict,
			wantErr:    ErrInvalidState,
		},
		{
			name:       "409 Conflict with already_provisioned code returns ErrAlreadyProvisioned",
			statusCode: http.StatusConflict,
			body:       `{"error":"lease already provisioned","code":"already_provisioned"}`,
			wantErr:    ErrAlreadyProvisioned,
		},
		{
			name:       "503 Service Unavailable returns ErrInsufficientResources",
			statusCode: http.StatusServiceUnavailable,
			wantErr:    ErrInsufficientResources,
		},
		{
			// On-contract 400: the envelope is present, so the verdict stands
			// and stays PERMANENT (reject/close on-chain).
			name:       "400 Bad Request with the error envelope returns ErrValidation",
			statusCode: http.StatusBadRequest,
			body:       `{"error":"validation error: invalid manifest: bad shape"}`,
			wantErr:    ErrValidation,
		},
		{
			// ENG-620: a bodiless 400 is off-contract and indistinguishable
			// from one an intermediary produced, so it must NOT be filed as a
			// permanent tenant-side failure. Previously this row asserted
			// ErrValidation, which is the classification that lets a stray 400
			// close an ACTIVE lease on-chain (ENG-498 class).
			name:       "400 Bad Request with no body returns ErrMalformedErrorBody",
			statusCode: http.StatusBadRequest,
			wantErr:    ErrMalformedErrorBody,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/restore" {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				w.WriteHeader(tt.statusCode)
				if tt.body != "" {
					_, _ = w.Write([]byte(tt.body))
				}
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name:    "test-restore-status",
				BaseURL: server.URL,
				Timeout: 5 * time.Second,
			})

			err := client.Restore(context.Background(), RestoreRequest{
				LeaseUUID:     "new-lease-1",
				FromLeaseUUID: "old-lease-1",
				Tenant:        "tenant-1",
				CallbackURL:   "http://fred/callbacks/provision",
			})

			if tt.wantNil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

// TestHTTPClientRestore_ValidationCodeRoundTrips verifies that a 400 response
// carrying a validation_code reconstructs the SPECIFIC sub-category sentinel
// (not just the generic ErrValidation), matching Provision/Update. Restore's
// prelude returns ErrUnknownSKU/ErrInvalidManifest/ErrImageNotAllowed and the
// docker-backend handler encodes validation_code, so dropping it client-side
// would lose the sub-category across the wire.
func TestHTTPClientRestore_ValidationCodeRoundTrips(t *testing.T) {
	tests := []struct {
		name         string
		responseBody string
		wantSentinel error
		wantMessage  string
	}{
		{
			"unknown SKU code",
			`{"error":"validation error: unknown SKU: bad-sku","validation_code":"unknown_sku"}`,
			ErrUnknownSKU,
			"unknown SKU: bad-sku",
		},
		{
			"invalid manifest code",
			`{"error":"validation error: invalid manifest: bad shape","validation_code":"invalid_manifest"}`,
			ErrInvalidManifest,
			"invalid manifest: bad shape",
		},
		{
			"image not allowed code",
			`{"error":"validation error: image not allowed: evil.io","validation_code":"image_not_allowed"}`,
			ErrImageNotAllowed,
			"image not allowed: evil.io",
		},
		{
			"missing code falls back to generic ErrValidation",
			`{"error":"some validation error"}`,
			ErrValidation,
			"some validation error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/restore" {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(tt.responseBody))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name:    "test-restore-validation-code",
				BaseURL: server.URL,
				Timeout: 5 * time.Second,
			})

			err := client.Restore(context.Background(), RestoreRequest{
				LeaseUUID:     "new-lease-1",
				FromLeaseUUID: "old-lease-1",
				Tenant:        "tenant-1",
				CallbackURL:   "http://fred/callbacks/provision",
			})

			assert.ErrorIs(t, err, tt.wantSentinel)
			assert.ErrorIs(t, err, ErrValidation, "all validation errors should match ErrValidation")
			assert.Contains(t, err.Error(), tt.wantMessage)
		})
	}
}

func TestHTTPClientRestore_500TripsBreaker(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-restore-500-cb",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: 3,
		CBTimeout:       100 * time.Millisecond,
	})

	req := RestoreRequest{
		LeaseUUID:     "new-lease-1",
		FromLeaseUUID: "old-lease-1",
		Tenant:        "t",
		CallbackURL:   "http://fred/callbacks/provision",
	}

	// First 3 calls should reach the server
	for i := range 3 {
		err := client.Restore(context.Background(), req)
		assert.Error(t, err)
		assert.NotErrorIs(t, err, ErrCircuitOpen, "circuit should not be open at call %d", i+1)
	}

	// 4th call should get ErrCircuitOpen (breaker tripped)
	err := client.Restore(context.Background(), req)
	assert.ErrorIs(t, err, ErrCircuitOpen)
}

// TestHTTPClientRestore_422DoesNotTripBreaker is the primary circuit-breaker
// allowlist test: 422 (ErrNotRetained) is a benign client condition and must
// NOT count toward the failure threshold, no matter how many times it occurs.
func TestHTTPClientRestore_422DoesNotTripBreaker(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.WriteHeader(http.StatusUnprocessableEntity)
	}))
	defer server.Close()

	// Set a low threshold to make any tripping obvious.
	const threshold = 3
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-restore-422-cb",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: threshold,
	})

	req := RestoreRequest{
		LeaseUUID:     "new-lease-1",
		FromLeaseUUID: "old-lease-1",
		Tenant:        "t",
		CallbackURL:   "http://fred/callbacks/provision",
	}

	// Make more requests than the threshold — circuit must stay closed.
	const n = threshold * 4
	for i := range n {
		err := client.Restore(context.Background(), req)
		assert.ErrorIs(t, err, ErrNotRetained, "call %d should return ErrNotRetained", i+1)
		assert.NotErrorIs(t, err, ErrCircuitOpen, "circuit must not open on ErrNotRetained (call %d)", i+1)
	}

	// All requests should have reached the server (none short-circuited).
	assert.Equal(t, n, requestCount, "all %d requests should have reached the server", n)
}

// TestHTTPClientRestore_DemoteExceedsTier_DoesNotTripBreaker verifies that a
// 422 with code="demote_exceeds_tier" (ErrDemoteDataExceedsTier) is treated as
// a permanent client error and does NOT trip the circuit breaker. This test
// fails before the ErrDemoteDataExceedsTier allowlist entry is added.
func TestHTTPClientRestore_DemoteExceedsTier_DoesNotTripBreaker(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"retained data exceeds the requested smaller tier","code":"demote_exceeds_tier"}`))
	}))
	defer server.Close()

	// Set a low threshold to make any tripping obvious.
	const threshold = 3
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:            "test-restore-demote-cb",
		BaseURL:         server.URL,
		Timeout:         5 * time.Second,
		CBFailureThresh: threshold,
	})

	req := RestoreRequest{
		LeaseUUID:     "new-lease-1",
		FromLeaseUUID: "old-lease-1",
		Tenant:        "t",
		CallbackURL:   "http://fred/callbacks/provision",
	}

	// Make more requests than the threshold — circuit must stay closed.
	const n = threshold * 4
	for i := range n {
		err := client.Restore(context.Background(), req)
		assert.ErrorIs(t, err, ErrDemoteDataExceedsTier, "call %d should return ErrDemoteDataExceedsTier", i+1)
		assert.NotErrorIs(t, err, ErrCircuitOpen, "circuit must not open on ErrDemoteDataExceedsTier (call %d)", i+1)
	}

	// All requests should have reached the server (none short-circuited).
	assert.Equal(t, n, requestCount, "all %d requests should have reached the server", n)
}

func TestHTTPClientRestore_WithHMAC(t *testing.T) {
	const secret = "test-secret-for-hmac-restore-abcde"

	var capturedSig, capturedMethod, capturedURI string
	var capturedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedSig = r.Header.Get(hmacauth.SignatureHeader)
		capturedMethod = r.Method
		capturedURI = r.URL.RequestURI()
		var err error
		capturedBody, err = io.ReadAll(r.Body)
		require.NoError(t, err)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name:    "test-hmac-restore",
		BaseURL: server.URL,
		Timeout: 5 * time.Second,
		Secret:  secret,
	})

	err := client.Restore(context.Background(), RestoreRequest{
		LeaseUUID:            "new-lease-hmac",
		FromLeaseUUID:        "old-lease-hmac",
		Tenant:               "tenant-1",
		CallbackURL:          "http://fred/callbacks/provision?operation_id=550e8400-e29b-41d4-a716-446655440000",
		LifecycleCallbackURL: "http://fred/callbacks/provision",
	})
	require.NoError(t, err)

	assert.NotEmpty(t, capturedSig, "X-Fred-Signature header should be present")
	err = hmacauth.Verify(secret, capturedMethod, capturedURI, capturedBody, capturedSig, 5*time.Minute)
	assert.NoError(t, err, "HMAC signature should verify successfully")
	var receivedReq RestoreRequest
	require.NoError(t, json.Unmarshal(capturedBody, &receivedReq))
	assert.Equal(t, "http://fred/callbacks/provision?operation_id=550e8400-e29b-41d4-a716-446655440000", receivedReq.CallbackURL)
	assert.Equal(t, "http://fred/callbacks/provision", receivedReq.LifecycleCallbackURL)
}

func TestHTTPClient_ListRetentions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/retentions", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"retentions":[{"lease_uuid":"018f47a2-8b1c-7def-8123-456789abcdef"},{"lease_uuid":"018f47a2-8b1c-7def-8123-456789abcdee"}]}`))
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})

	got, err := client.ListRetentions(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "018f47a2-8b1c-7def-8123-456789abcdef", got[0].LeaseUUID)
	assert.Equal(t, "018f47a2-8b1c-7def-8123-456789abcdee", got[1].LeaseUUID)
}

func TestHTTPClient_ListRetentions_Empty(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"retentions":[]}`))
	}))
	defer server.Close()
	client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "test", BaseURL: server.URL})
	got, err := client.ListRetentions(context.Background())
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestNewHTTPClient_ProvisionsPageLimitDefault(t *testing.T) {
	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: "http://example.com"})
	assert.Equal(t, DefaultProvisionsPageLimit, c.provisionsPageLimit, "zero config falls back to default")

	c2 := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: "http://example.com", ProvisionsPageLimit: 250})
	assert.Equal(t, 250, c2.provisionsPageLimit, "explicit config is honored")

	c3 := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: "http://example.com", ProvisionsPageLimit: -5})
	assert.Equal(t, DefaultProvisionsPageLimit, c3.provisionsPageLimit, "negative config falls back to default (never sent as limit=-5)")
}

func TestHTTPClient_ListProvisions_EmptyIsNonNil(t *testing.T) {
	server := pagingProvisionServer(t, nil) // empty backend
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)
	assert.NotNil(t, got, "empty backend must yield a non-nil [] (preserves the pre-pagination contract)")
	assert.Empty(t, got)
}

func TestHTTPClient_ListProvisions_RejectsMissingOrNullArray(t *testing.T) {
	for name, body := range map[string]string{
		"missing": `{}`,
		"null":    `{"provisions":null}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
			_, err := client.ListProvisions(context.Background())
			require.ErrorContains(t, err, "non-null provisions array")
		})
	}
}

// pagingProvisionServer serves /provisions using the real PaginateProvisions
// helper so the client loop is exercised against production paging semantics.
func pagingProvisionServer(t *testing.T, all []ProvisionInfo) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/provisions" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		limit, cont, err := ParsePageParams(r.URL.Query())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		page, next := PaginateProvisions(all, cont, limit)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: page, Continue: next})
	}))
}

// provUUID renders i as a lexically-sortable valid UUID. The client loop sends
// the last LeaseUUID back as the `continue` query param, which the producer's
// ParsePageParams validates as a UUID — so the IDs in these
// end-to-end tests must be real UUIDs (zero-padded so lexical == numeric order).
func provUUID(i int) string {
	return fmt.Sprintf("%08d-0000-0000-0000-000000000000", i+1)
}

func manyProvisions(n int) []ProvisionInfo {
	out := make([]ProvisionInfo, n)
	for i := range out {
		out[i] = ProvisionInfo{LeaseUUID: provUUID(i), Status: ProvisionStatusReady}
	}
	return out
}

func TestHTTPClient_ListProvisions_ReassemblesAllPages(t *testing.T) {
	all := manyProvisions(2500) // > default page size of 1000 -> 3 pages
	server := pagingProvisionServer(t, all)
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 2500)

	seen := make(map[string]int)
	for _, p := range got {
		seen[p.LeaseUUID]++
	}
	assert.Len(t, seen, 2500, "no duplicates across pages")
	assert.Equal(t, provUUID(0), got[0].LeaseUUID, "sorted order preserved")
}

func TestHTTPClient_ListProvisions_SmallPageLimit(t *testing.T) {
	all := manyProvisions(25)
	server := pagingProvisionServer(t, all)
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL, ProvisionsPageLimit: 10})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)
	assert.Len(t, got, 25)
}

func TestHTTPClient_ListProvisions_NonAdvancingContinueErrors(t *testing.T) {
	// Malicious/buggy server: always returns the same continue token.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{
			Provisions: []ProvisionInfo{{LeaseUUID: "stuck"}},
			Continue:   "stuck", // never advances
		})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
	_, err := c.ListProvisions(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "non-advancing")
}

func TestHTTPClient_ListProvisions_PerPageTooLargeErrors(t *testing.T) {
	big := strings.Repeat("x", 1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ps := make([]ProvisionInfo, 0, 2000)
		for i := 0; i < 2000; i++ {
			ps = append(ps, ProvisionInfo{LeaseUUID: padID(i), ServiceImages: map[string]string{"svc": big}})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: ps, Continue: padID(1999)})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL, MaxProvisionsBytes: 64 << 10}) // 64 KiB per page
	_, err := c.ListProvisions(context.Background())
	require.Error(t, err, "an oversized page errors (fail-closed), not silent truncation")
}

func TestHTTPClient_ListProvisions_BackCompatSinglePageNoContinue(t *testing.T) {
	// Old server: ignores limit/continue, returns full list, no continue field.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"provisions": []ProvisionInfo{{LeaseUUID: provUUID(0)}, {LeaseUUID: provUUID(1)}},
		})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)
	assert.Len(t, got, 2, "no continue field => stop after one page")
}

func TestHTTPClient_ListProvisions_ContinuesOnShortNonFinalPage(t *testing.T) {
	// A server may return fewer than `limit` items but still set continue; the
	// client must NOT stop on a short page — only an empty continue ends the walk.
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: []ProvisionInfo{{LeaseUUID: provUUID(0)}}, Continue: provUUID(0)})
			return
		}
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: []ProvisionInfo{{LeaseUUID: provUUID(1)}}, Continue: ""})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, []string{provUUID(0), provUUID(1)}, []string{got[0].LeaseUUID, got[1].LeaseUUID})
}

func TestHTTPClient_ListProvisionsRejectsMalformedOrDuplicateLeaseIdentity(t *testing.T) {
	tests := []struct {
		name       string
		provisions []ProvisionInfo
		want       string
	}{
		{
			name:       "non-canonical",
			provisions: []ProvisionInfo{{LeaseUUID: "not-a-canonical-uuid"}},
			want:       "non-canonical lease UUID",
		},
		{
			name: "duplicate",
			provisions: []ProvisionInfo{
				{LeaseUUID: provUUID(1)},
				{LeaseUUID: provUUID(1)},
			},
			want: "duplicate lease UUID",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: test.provisions})
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL})
			got, err := client.ListProvisions(t.Context())
			require.ErrorContains(t, err, test.want)
			assert.Nil(t, got, "malformed inventory must never return a partial projection input")
		})
	}
}

// Producer that errors on the 2nd page exercises complete-or-error end to end.
func TestHTTPClient_ListProvisions_PageErrorAborts(t *testing.T) {
	all := manyProvisions(25)
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls >= 2 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		limit, cont, _ := ParsePageParams(r.URL.Query())
		page, next := PaginateProvisions(all, cont, limit)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: page, Continue: next})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL, ProvisionsPageLimit: 10})
	_, err := c.ListProvisions(context.Background())
	require.Error(t, err, "a failed page aborts the whole fetch (complete-or-error)")
}

// Directional safety: a provision deleted between pages is simply absent from the
// assembled set — never duplicated, never an error. (Orphan detection is
// orphans = backend - chain, so an omitted entry can only SHRINK the
// deprovision-candidate set; it is re-checked next tick.)
func TestHTTPClient_ListProvisions_ToleratesMidFetchDeletion(t *testing.T) {
	live := manyProvisions(25) // provUUID(0)..provUUID(24)
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		set := live
		if calls >= 2 {
			// After page 1 (provUUID(0)..provUUID(9)), delete a not-yet-returned item.
			set = make([]ProvisionInfo, 0, len(live))
			for _, p := range live {
				if p.LeaseUUID == provUUID(20) {
					continue
				}
				set = append(set, p)
			}
		}
		limit, cont, _ := ParsePageParams(r.URL.Query())
		page, next := PaginateProvisions(set, cont, limit)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListProvisionsResponse{Provisions: page, Continue: next})
	}))
	defer server.Close()

	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "t", BaseURL: server.URL, ProvisionsPageLimit: 10})
	got, err := c.ListProvisions(context.Background())
	require.NoError(t, err)

	seen := map[string]int{}
	for _, p := range got {
		seen[p.LeaseUUID]++
		assert.Equal(t, 1, seen[p.LeaseUUID], "no duplicates across pages")
	}
	assert.NotContains(t, seen, provUUID(20), "deleted-mid-fetch item is simply absent")
	assert.Len(t, got, 24)
}

// TestHTTPClientRestore_UnrecognizedCodeRelaysBackendMessage covers the half the
// status table does not: the table pins WHICH sentinel comes back, this pins
// that the backend's authored message survives instead of being discarded.
//
// That message is the thing BACKEND_GUIDE obliges the backend to curate for the
// tenant. Dropping it and substituting fred's own "no retained data found for
// that lease" was the actual harm — the sentinel was just how it happened.
func TestHTTPClientRestore_UnrecognizedCodeRelaysBackendMessage(t *testing.T) {
	const authored = "retention subsystem is draining; retry in a few minutes"

	for name, tc := range map[string]struct {
		status     int
		substitute string
	}{
		"422": {http.StatusUnprocessableEntity, "no retained data"},
		"409": {http.StatusConflict, "invalid state"},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"` + authored + `","code":"draining"}`))
			}))
			defer server.Close()

			client := newUnboundHTTPClientForTest(HTTPClientConfig{
				Name: "relay", BaseURL: server.URL, Timeout: 5 * time.Second,
			})
			err := client.Restore(context.Background(), RestoreRequest{
				LeaseUUID: "n", FromLeaseUUID: "o", Tenant: "t", CallbackURL: "http://f/cb",
			})
			require.Error(t, err)

			detail, ok := Detail(err)
			require.True(t, ok, "the backend's authored message must be carried, not discarded")
			assert.Equal(t, authored, detail)
			assert.NotContains(t, err.Error(), tc.substitute,
				"fred must not substitute its own verdict for the backend's message")
		})
	}
}

// TestHTTPClientRestore_UnrecognizedCodeIsNotAMalformedBody pins the reason this
// path does NOT reuse the malformed machinery. The envelope was well-formed, so
// counting it in fred_backend_malformed_error_body_total would corrupt that
// metric's stated meaning and send the operator to the wrong remedy ("fix the
// envelope, suspect an intermediary" — neither applies to a version skew).
func TestHTTPClientRestore_UnrecognizedCodeIsNotAMalformedBody(t *testing.T) {
	counter := prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "test_unrecognized_code_not_malformed_total"},
		[]string{"backend", "operation"},
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"x","code":"draining"}`))
	}))
	defer server.Close()

	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name: "be-1", BaseURL: server.URL, Timeout: 5 * time.Second,
		MalformedErrorBodyTotal: counter,
	})

	// Seed a non-zero value first: WithLabelValues auto-creates at 0, so an
	// == assertion on a never-written counter would pass vacuously.
	counter.WithLabelValues("be-1", "restore").Add(7)

	var rec logRecorder
	prev := slog.Default()
	slog.SetDefault(slog.New(&rec))
	t.Cleanup(func() { slog.SetDefault(prev) })

	err := client.Restore(context.Background(), RestoreRequest{
		LeaseUUID: "n", FromLeaseUUID: "o", Tenant: "t", CallbackURL: "http://f/cb",
	})
	require.ErrorIs(t, err, ErrRestoreRefused)

	assert.InDelta(t, 7.0, promtestutil.ToFloat64(counter.WithLabelValues("be-1", "restore")), 0.001,
		"a well-formed envelope with an unknown code is NOT a malformed body")

	entry, found := rec.find("unrecognized code for this status")
	require.True(t, found, "the unknown code must still reach operators")
	assert.Equal(t, slog.LevelWarn, entry.Level)
	assert.Equal(t, "draining", entry.attr("code"))
	assert.Equal(t, "422", entry.attr("status"))
}

// TestHTTPClientRestore_UnrecognizedCodeDoesNotTripBreaker is the guard on the
// forward-compatibility premise. `code` is an open, add-only set, so a backend
// that ships a new discriminator before providerd learns it must degrade to a
// plain refusal — not open the breaker for every other tenant on that backend.
func TestHTTPClientRestore_UnrecognizedCodeDoesNotTripBreaker(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requestCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"draining","code":"draining"}`))
	}))
	defer server.Close()

	const threshold = 3
	client := newUnboundHTTPClientForTest(HTTPClientConfig{
		Name: "skew", BaseURL: server.URL, Timeout: 5 * time.Second, CBFailureThresh: threshold,
	})

	const n = threshold * 4
	for i := range n {
		err := client.Restore(context.Background(), RestoreRequest{
			LeaseUUID: "n", FromLeaseUUID: "o", Tenant: "t", CallbackURL: "http://f/cb",
		})
		require.ErrorIs(t, err, ErrRestoreRefused, "call %d", i+1)
		require.NotErrorIs(t, err, ErrCircuitOpen,
			"a version skew must not open the breaker (call %d)", i+1)
	}
	assert.Equal(t, n, requestCount, "every request must have reached the backend")
}
