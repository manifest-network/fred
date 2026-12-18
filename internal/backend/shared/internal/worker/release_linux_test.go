package worker

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func sampleRelease() ReleasePins {
	return ReleasePins{
		LoaderSHA256: [32]byte{1}, SenderSHA256: [32]byte{2}, ReceiverSHA256: [32]byte{3},
		ServiceUID: 60001, ServiceGID: 60002,
	}
}

func TestReleaseRequiresCompleteInputs(t *testing.T) {
	bare := Domain{assigned: &assignment{stamp: "original"}}
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	for name, edit := range map[string]func(*ReleasePins){
		"no loader":          func(p *ReleasePins) { p.LoaderSHA256 = [32]byte{} },
		"no sender":          func(p *ReleasePins) { p.SenderSHA256 = [32]byte{} },
		"no receiver":        func(p *ReleasePins) { p.ReceiverSHA256 = [32]byte{} },
		"same runtime":       func(p *ReleasePins) { p.SenderSHA256 = p.ReceiverSHA256 },
		"sender as loader":   func(p *ReleasePins) { p.LoaderSHA256 = p.SenderSHA256 },
		"receiver as loader": func(p *ReleasePins) { p.LoaderSHA256 = p.ReceiverSHA256 },
		"root user":          func(p *ReleasePins) { p.ServiceUID = 0 },
		"root group":         func(p *ReleasePins) { p.ServiceGID = 0 },
		"invalid uid":        func(p *ReleasePins) { p.ServiceUID = math.MaxUint32 },
		"invalid gid":        func(p *ReleasePins) { p.ServiceGID = math.MaxUint32 },
	} {
		t.Run(name, func(t *testing.T) {
			pins := sampleRelease()
			edit(&pins)
			got, err := bare.BindRelease(dir, pins)
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, got)
		})
	}
	invalid, err := os.CreateTemp(t.TempDir(), "regular")
	require.NoError(t, err)
	defer invalid.Close()
	writable, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer writable.Close()
	require.NoError(t, writable.Chmod(0770))
	closed, err := os.Open(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	for _, f := range []*os.File{nil, invalid, writable, closed} {
		got, err := bare.BindRelease(f, sampleRelease())
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
	}
	got, err := (Domain{}).BindRelease(dir, sampleRelease())
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, got)
}

func TestClaimWithoutRelease(t *testing.T) {
	file, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer file.Close()
	bare := &lease{ctx: t.Context(), owner: &assignment{}, directory: file}
	for _, empty := range []LaunchClaim{
		{}, {claimBinding: &launchBinding{}}, {claimBinding: &launchBinding{claimLease: &lease{}}},
		{claimBinding: &launchBinding{claimLease: bare}},
	} {
		got, err := empty.releaseFor(stoppedTree)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
	}
}

// A delayed cancellation timer must not extend the caller's window.
type elapsedReleaseContext struct{ context.Context }

func (elapsedReleaseContext) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestReleaseSelectionRequiresLiveClaimLease(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	release := &domainRelease{releaseRoot: dir, releasePins: sampleRelease()}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, edit := range map[string]func(*lease){
		"elapsed":        func(l *lease) { l.ctx = elapsedReleaseContext{t.Context()} },
		"closing":        func(l *lease) { l.closing = true },
		"lost directory": func(l *lease) { l.directory = nil },
		"no context":     func(l *lease) { l.ctx = nil },
		"canceled":       func(l *lease) { l.ctx = canceled },
		"lost owner":     func(l *lease) { l.owner = nil },
		"no assignment":  func(l *lease) { l.owner.boundRelease = nil },
	} {
		t.Run(name, func(t *testing.T) {
			l := &lease{ctx: t.Context(), directory: dir, owner: &assignment{boundRelease: release}}
			claim := LaunchClaim{claimBinding: &launchBinding{claimLease: l}}
			installed, err := claim.releaseFor(stagedTree)
			require.NoError(t, err)
			require.Same(t, dir, installed.releaseDir)
			edit(l)
			got, err := claim.releaseFor(stagedTree)
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, got)
		})
	}
}
