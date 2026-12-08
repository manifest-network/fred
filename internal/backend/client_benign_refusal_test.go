package backend

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/sony/gobreaker/v2"
	"github.com/stretchr/testify/require"
)

func TestBenignBackendRefusalsDoNotTripBreaker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		invoke func(*HTTPClient, context.Context) error
		check  func(*testing.T, *HTTPClient, error)
	}{
		{"close deferred", http.StatusConflict, `{"error":"waiting for lifecycle work","code":"close_deferred"}`,
			func(c *HTTPClient, ctx context.Context) error { return c.Deprovision(ctx, "lease") },
			func(t *testing.T, c *HTTPClient, err error) {
				require.True(t, DeprovisionLifecyclePending(c, "lease", err))
				require.NotErrorIs(t, err, ErrInvalidState, "a deferred close is no state refusal")
			}},
		{"close refused by state", http.StatusConflict, `{"error":"contradictory restore outcomes","code":"invalid_state"}`,
			func(c *HTTPClient, ctx context.Context) error { return c.Deprovision(ctx, "lease") },
			func(t *testing.T, c *HTTPClient, err error) {
				require.ErrorIs(t, err, ErrInvalidState)
				require.ErrorContains(t, err, "contradictory restore outcomes")
				require.False(t, DeprovisionLifecyclePending(c, "lease", err), "a refused close is a failed close, not a wait")
				require.False(t, isLifecyclePendingResponse(err))
			}},
		{"provision state", http.StatusConflict, `{"error":"invalid state","code":"invalid_state"}`,
			func(c *HTTPClient, ctx context.Context) error { return c.Provision(ctx, ProvisionRequest{}) },
			func(t *testing.T, _ *HTTPClient, err error) { require.ErrorIs(t, err, ErrInvalidState) }},
		{"accounting hold", http.StatusServiceUnavailable, `{"error":"accounting incomplete","code":"insufficient_resources"}`,
			func(c *HTTPClient, ctx context.Context) error { _, err := c.GetLoadStats(ctx); return err },
			func(t *testing.T, _ *HTTPClient, err error) { require.True(t, IsReadCapacity(err)) }},
		{"domain capacity", http.StatusServiceUnavailable, `{"error":"no capacity","code":"insufficient_resources"}`,
			func(c *HTTPClient, ctx context.Context) error { return c.ReconcileCustomDomain(ctx, "lease", nil) },
			func(t *testing.T, _ *HTTPClient, err error) { require.ErrorIs(t, err, ErrInsufficientResources) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "refusal", BaseURL: "http://backend.invalid", CBFailureThresh: 1})
			c.wire.httpClient.Transport = causalOutcomeRoundTripper(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})
			for range 6 {
				err := tc.invoke(c, t.Context())
				tc.check(t, c, err)
				require.Equal(t, DeprovisionRefusalUnproven, DeprovisionRefusalOf(c, "lease", err))
			}
			require.Equal(t, gobreaker.StateClosed, c.cb.State())
		})
	}
}

func TestUnknownDeprovisionConflictCannotBecomeCloseDeferral(t *testing.T) {
	c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "unknown", BaseURL: "http://backend.invalid", CBFailureThresh: 1})
	c.wire.httpClient.Transport = causalOutcomeRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusConflict, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":"conflict","code":"foreign"}`))}, nil
	})
	err := c.Deprovision(t.Context(), "lease")
	require.Error(t, err)
	require.False(t, DeprovisionLifecyclePending(c, "lease", err))
	require.Equal(t, DeprovisionRefusalUnproven, DeprovisionRefusalOf(c, "lease", err))
	require.Equal(t, gobreaker.StateOpen, c.cb.State())
}

// Each deferral code counts only with its own status. The other pairing is an
// answer Fred does not know, so it is a failed close and counts against the
// breaker.
func TestDeprovisionDeferralCodeIsBoundToItsStatus(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		code   string
	}{
		"lifecycle_pending as a conflict": {http.StatusConflict, CodeLifecyclePending},
		"close_deferred as unavailable":   {http.StatusServiceUnavailable, CodeCloseDeferred},
	} {
		t.Run(name, func(t *testing.T) {
			c := newUnboundHTTPClientForTest(HTTPClientConfig{Name: "crossed", BaseURL: "http://backend.invalid", CBFailureThresh: 1})
			c.wire.httpClient.Transport = causalOutcomeRoundTripper(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Header: make(http.Header),
					Body: io.NopCloser(strings.NewReader(`{"error":"waiting","code":"` + tc.code + `"}`))}, nil
			})
			err := c.Deprovision(t.Context(), "lease")
			require.Error(t, err)
			require.False(t, DeprovisionLifecyclePending(c, "lease", err))
			require.False(t, isLifecyclePendingResponse(err))
			require.Equal(t, gobreaker.StateOpen, c.cb.State())
		})
	}
}
