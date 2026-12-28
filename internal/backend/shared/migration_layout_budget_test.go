package shared

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

// Verify the byte limit before a running customer can be asked to close.
// The same reservation must survive the stop binding and a cold reopen.
func TestDestinationLayoutReservation(t *testing.T) {
	b := newDestinationFixture(t, testDestinationConfig())
	req := b.liveRequest(t)
	before, err := json.Marshal(req.Target)
	require.NoError(t, err)
	require.NotContains(t, string(before), "layout_bytes")
	require.Equal(t, req.Origin.Source.Intent.IntentSHA256, sourceDigest(before))
	require.Equal(t, backend.MaxStoredReleaseHistoryBytes, maxAuthoritativeRecordBytes)
	maximum := req.Target
	maximum.LayoutBytes = backend.MaxStoredReleaseHistoryBytes
	_, err = maximum.Digest()
	require.NoError(t, err)
	for _, invalid := range []int{-1, maxAuthoritativeRecordBytes + 1} {
		bad := req.Target
		bad.LayoutBytes = invalid
		_, err := bad.Digest()
		require.Error(t, err)
	}
	const limit = 32768
	req.Target.LayoutBytes = limit
	require.Error(t, req.Validate())
	req.Origin.Source.Intent.IntentSHA256, err = req.Target.Digest()
	require.NoError(t, err)
	hold, _ := b.liveCommands(t, req)
	ticket, err := b.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	key := req.Origin.Source.Intent.Key()
	data := b.snapshot(t)[key].([]byte)
	const extension = limit + len(`,"snapshot":`)
	total := int64(len(key) + len(data) + fixtureWaitingAllowance + extension)
	require.Equal(t, total, b.pool.destinations.budget.bytes)
	budget := &b.pool.destinations.budget
	budget.limits.maxTotalBytes = total
	budget.limits.maxRecordBytes = len(data) + fixtureWaitingAllowance + extension
	stop := destinationStopForTest(req, ticket.Fence())
	_, err = b.store.BindRunningDestination(ticket, b.bind(t, stop))
	require.NoError(t, err)
	bound := b.snapshot(t)[key].([]byte)
	expected := int64(len(key) + len(bound) + fixtureImportAllowance + extension)
	require.Equal(t, expected, b.pool.destinations.budget.bytes)
	b.reopen(t, testDestinationConfig())
	require.Equal(t, expected, b.pool.destinations.budget.bytes)
	_, abort := b.liveCommands(t, req)
	require.NoError(t, b.store.AbortRunningDestination(abort))
	require.Equal(t, int64(len(key)+len(b.snapshot(t)[key].([]byte))), b.pool.destinations.budget.bytes)
	for _, field := range []string{"total", "row"} {
		t.Run(field, func(t *testing.T) {
			other := newDestinationFixture(t, testDestinationConfig())
			request := other.liveRequest(t)
			request.Target.LayoutBytes = limit
			digest, err := request.Target.Digest()
			require.NoError(t, err)
			request.Origin.Source.Intent.IntentSHA256 = digest
			newHold, _ := other.liveCommands(t, request)
			if field == "total" {
				other.pool.destinations.budget.limits.maxTotalBytes = total - 1
			} else {
				other.pool.destinations.budget.limits.maxRecordBytes = len(data) + fixtureWaitingAllowance + extension - 1
			}
			start := other.snapshot(t)
			none, err := other.store.ReserveRunningDestination(newHold)
			require.ErrorContains(t, err, "insufficient destination journal space")
			require.Zero(t, none)
			require.Equal(t, start, other.snapshot(t))
			require.Zero(t, other.pool.destinations.budget.rows)
		})
	}
}

func TestDestinationRetainedLayoutReservation(t *testing.T) {
	const limit = 32768
	const room = fixtureImportAllowance + limit + len(`,"snapshot":`)
	b := newDestinationFixture(t, testDestinationConfig())
	req := b.request(t)
	req.Target.LayoutBytes = limit
	var err error
	req.Source.Intent.IntentSHA256, err = req.Target.Digest()
	require.NoError(t, err)
	hold, _ := b.commands(t, req)
	before := b.pool.Stats()
	_, err = b.store.ReserveDestination(hold)
	require.NoError(t, err)
	key := req.Source.Intent.Key()
	row := len(b.snapshot(t)[key].([]byte)) + room
	total := int64(len(key) + row)
	require.Equal(t, total, b.pool.destinations.budget.bytes)
	b.reopen(t, testDestinationConfig())
	require.Equal(t, total, b.pool.destinations.budget.bytes)
	_, abort := b.commands(t, req)
	require.NoError(t, b.store.AbortDestination(abort))
	require.Equal(t, before, b.pool.Stats())
	require.Equal(t, int64(len(key)+len(b.snapshot(t)[key].([]byte))), b.pool.destinations.budget.bytes)
	for _, field := range []string{"row", "total", "exact"} {
		t.Run(field, func(t *testing.T) {
			other := newDestinationFixture(t, testDestinationConfig())
			r := other.request(t)
			r.Target.LayoutBytes = limit
			digest, err := r.Target.Digest()
			require.NoError(t, err)
			r.Source.Intent.IntentSHA256 = digest
			newHold, _ := other.commands(t, r)
			budget := &other.pool.destinations.budget
			budget.limits.maxTotalBytes = total
			budget.limits.maxRecordBytes = row
			if field == "row" {
				budget.limits.maxRecordBytes--
			}
			if field == "total" {
				budget.limits.maxTotalBytes--
			}
			start := other.snapshot(t)
			got, err := other.store.ReserveDestination(newHold)
			if field == "exact" {
				require.NoError(t, err)
				require.NotZero(t, got)
				require.Equal(t, total, budget.bytes)
				return
			}
			require.ErrorContains(t, err, "insufficient destination journal space")
			require.Zero(t, got)
			require.Equal(t, start, other.snapshot(t))
			require.Zero(t, budget.rows)
		})
	}
}
