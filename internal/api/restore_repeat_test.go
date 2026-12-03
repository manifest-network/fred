package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	restoreapp "github.com/manifest-network/fred/internal/provisioner/restore"
	"github.com/manifest-network/fred/internal/testutil"
)

// repeatAwareRestoreService records what the handler asks the restore service.
// It knows one restore a backend accepted, and one still being settled.
type repeatAwareRestoreService struct {
	target                           string
	acceptedSource, unresolvedSource string
	executed                         []restoreapp.Command
	asked                            []restoreapp.Command
}

func (service *repeatAwareRestoreService) Execute(_ context.Context, command restoreapp.Command) restoreapp.Result {
	service.executed = append(service.executed, command)
	return restoreapp.Result{Outcome: restoreapp.OutcomeAccepted, BackendName: "test-backend"}
}

func (service *repeatAwareRestoreService) RepeatedRestore(command restoreapp.Command) (restoreapp.Result, bool) {
	service.asked = append(service.asked, command)
	if command.TargetLeaseUUID != service.target {
		return restoreapp.Result{}, false
	}
	switch command.SourceLeaseUUID {
	case service.acceptedSource:
		return restoreapp.Result{Outcome: restoreapp.OutcomeAccepted, BackendName: "test-backend"}, true
	case service.unresolvedSource:
		return restoreapp.Result{Outcome: restoreapp.OutcomeTargetBusy, BackendName: "test-backend"}, true
	default:
		return restoreapp.Result{}, false
	}
}

// A restore makes its target ACTIVE. A tenant that got no answer, or an error,
// for a restore that went through sends it again with a fresh token, and must
// get the answer the first request earned: 202. While the restore's own
// callback is still being applied it gets the retryable target_busy.
// Everything else sent to a target that is not pending keeps the refusal it
// always had, and never starts a restore.
func TestRestoreLease_RepeatOfAnAcceptedRestore(t *testing.T) {
	const (
		accepted   = `{"status":"provisioning"}`
		notPending = `{"error":"lease is not pending; only a fresh lease can be restored into","code":409,"reason":"target_not_pending"}`
	)
	const busy = `{"error":"lease is already being provisioned or restored","code":409,"reason":"target_busy"}`
	const unresolvedSource = "0fedcba9-8765-4321-0fed-cba987654321"
	leaseUUID := testutil.ValidUUID1
	providerUUID := testutil.ValidUUID2
	otherSource := testutil.ValidUUID3

	for _, tc := range []struct {
		name      string
		state     billingtypes.LeaseState
		body      string
		wantCode  int
		wantBody  string
		wantAsked bool
	}{
		{
			name: "the accepted restore, repeated", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{"from_lease_uuid":"` + fromLeaseUUID + `"}`,
			wantCode: http.StatusAccepted, wantBody: accepted, wantAsked: true,
		},
		{
			// The callback has made the lease ACTIVE and has not confirmed
			// the placement yet.
			name: "the same restore, still being settled", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{"from_lease_uuid":"` + unresolvedSource + `"}`,
			wantCode: http.StatusConflict, wantBody: busy, wantAsked: true,
		},
		{
			name: "a restore from another source", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{"from_lease_uuid":"` + otherSource + `"}`,
			wantCode: http.StatusConflict, wantBody: notPending, wantAsked: true,
		},
		{
			name: "no usable source", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{"from_lease_uuid":"not-a-uuid"}`,
			wantCode: http.StatusConflict, wantBody: notPending,
		},
		{
			name: "a body that is not JSON", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{`,
			wantCode: http.StatusConflict, wantBody: notPending,
		},
		{
			name: "the target itself as source", state: billingtypes.LEASE_STATE_ACTIVE,
			body:     `{"from_lease_uuid":"` + leaseUUID + `"}`,
			wantCode: http.StatusConflict, wantBody: notPending,
		},
		{
			// Only an ACTIVE target can be the product of a restore.
			name: "a closed target", state: billingtypes.LEASE_STATE_CLOSED,
			body:     `{"from_lease_uuid":"` + fromLeaseUUID + `"}`,
			wantCode: http.StatusConflict, wantBody: notPending,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kp := testutil.NewTestKeyPair("test-tenant")
			chainClient := &mockChainClient{
				getLeaseFunc: func(_ context.Context, uuid string) (*billingtypes.Lease, error) {
					if uuid != leaseUUID {
						return nil, nil
					}
					return &billingtypes.Lease{
						Uuid: leaseUUID, Tenant: kp.Address, ProviderUuid: providerUUID, State: tc.state,
					}, nil
				},
			}
			service := &repeatAwareRestoreService{
				target: leaseUUID, acceptedSource: fromLeaseUUID, unresolvedSource: unresolvedSource,
			}
			handlers := NewHandlers(HandlersConfig{
				Client:         chainClient,
				RestoreService: service,
				ProviderUUID:   providerUUID,
				Bech32Prefix:   "manifest",
			})

			request := httptest.NewRequest(http.MethodPost, "/v1/leases/"+leaseUUID+"/restore", strings.NewReader(tc.body))
			request.Header.Set("Authorization", "Bearer "+testutil.CreateTestToken(kp, leaseUUID, time.Now()))
			request.SetPathValue("lease_uuid", leaseUUID)
			response := httptest.NewRecorder()

			handlers.RestoreLease(response, request)

			require.Equal(t, tc.wantCode, response.Code, "body: %s", response.Body.String())
			assert.JSONEq(t, tc.wantBody, response.Body.String())
			assert.Empty(t, service.executed, "a target that is not pending must never start a restore")
			if !tc.wantAsked {
				assert.Empty(t, service.asked)
				return
			}
			require.Len(t, service.asked, 1)
			assert.Equal(t, leaseUUID, service.asked[0].TargetLeaseUUID)
			assert.Equal(t, kp.Address, service.asked[0].Tenant)
		})
	}
}
