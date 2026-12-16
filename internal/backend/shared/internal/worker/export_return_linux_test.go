package worker

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
)

func TestExportReturnRefusesIncompleteAuthority(t *testing.T) {
	for _, other := range []any{LaunchAttempt{}, LaunchClaim{}, Exclusive{}, stream.Publication{}, Comparison{}} {
		require.False(t, reflect.TypeOf(other).ConvertibleTo(reflect.TypeOf(ExportReturn{})))
	}
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	other := pairWorkers(t, scope)
	a, marker := stoppedPins(t)
	source, err := CaptureSource(scope, a.root.Dev, a.volume, marker, a.bindings)
	require.NoError(t, err)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	var c LaunchClaim
	var x Exclusive
	for _, tc := range []struct {
		ctx   context.Context
		link  stream.SenderLink
		owner exportCustody
	}{
		{nil, p.sender, noCustody{}},
		{canceled, p.sender, noCustody{}},
		{t.Context(), other.sender, noCustody{}},
		{t.Context(), p.sender, nil},
		{t.Context(), p.sender, noCustody{}},
	} {
		got, err := c.sendExport(tc.ctx, x, Device{}, tc.link, p.source, p.a, tc.owner, loaderInstall{}, source)
		require.Error(t, err)
		require.Zero(t, got)
	}
	for _, r := range []ExportReturn{{}, {returnedExport: &publishedExport{}}, {returnedExport: &publishedExport{exportCommand: &loaderCommand{}}}} {
		checked, err := c.CheckExportReturn(x, r, source, p.sender, scope, Device{})
		require.ErrorIs(t, err, ErrDomain)
		require.Zero(t, checked)
		stamp, err := checked.CheckReturnedDomain()
		require.ErrorIs(t, err, ErrDomain)
		require.Empty(t, stamp)
	}
}
