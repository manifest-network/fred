package shared

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

type neverReadSource struct{ calls int }

func (f *neverReadSource) CheckRetainedExport(context.Context, SourcePin) error {
	f.calls++
	return nil
}

func TestIncompleteExportCannotReachStorage(t *testing.T) {
	f := new(neverReadSource)
	for _, permit := range []ExportPermit{{}, {claimedExport: &exportLaunch{}}} {
		for _, pin := range []SourcePin{{}, {pinnedRead: &sourceBinding{}}, {pinnedRead: &sourceBinding{readOrigin: &sourceOpening{launch: &exportLaunch{}}}}} {
			got, err := permit.attachSource(pin, f)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			unbound := attachedExport{boundRead: pin, retainedStorage: f}
			checked, err := unbound.checkExportReturn(worker.ExportReturn{})
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, checked)
			require.ErrorIs(t, unbound.CheckExportClaim(t.Context(), stream.SenderLink{}, migration.Transfer{}, worker.LaunchAttempt{}), ErrTransferConflict)
		}
	}
	var missing *neverReadSource
	checked, err := (attachedExport{retainedStorage: missing}).checkExportReturn(worker.ExportReturn{})
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, checked)
	require.Zero(t, f.calls)
}

// Cancel after Err has been checked while reading the original deadline.
// The next failing worker observation must preserve the cancellation.
type stopAfterSourceCheck struct {
	context.Context
	stop context.CancelFunc
}

func (s stopAfterSourceCheck) Deadline() (time.Time, bool) {
	by, ok := s.Context.Deadline()
	s.stop()
	return by, ok
}

func TestExportPartiallyAttachedSource(t *testing.T) {
	p := newAdmissionPair(t)
	pair, _ := p.paired(t)
	unchanged := p.unchanged(t)
	type nilParent struct{ context.Context }
	setup := func() *sourceBinding {
		l := &exportLaunch{
			sendingPair: pair, transfer: p.scope, sourceOpenSpent: new(atomic.Bool),
			launchGuard: workerGuard{volumeDevice: worker.Device{Major: 8, Minor: 1}, domainContext: &workerLifetime{ctx: t.Context()}},
		}
		l.sourceOpenSpent.Store(true)
		a := &sourceOpening{launch: l, ctx: t.Context(), sourceWork: t.Context()}
		a.sourcePinSpent.Store(true)
		b := &sourceBinding{readOrigin: a, readDevice: unix.Mkdev(8, 1), readStore: p.a.stores.retentions}
		b.readAttached.Store(true)
		return b
	}
	for name, breakPin := range map[string]func(*sourceBinding){
		"no origin":       func(b *sourceBinding) { b.readOrigin = nil },
		"no launch":       func(b *sourceBinding) { b.readOrigin.launch = nil },
		"unspent pin":     func(b *sourceBinding) { b.readOrigin.sourcePinSpent.Store(false) },
		"unspent opening": func(b *sourceBinding) { b.readOrigin.launch.sourceOpenSpent.Store(false) },
		"no opening":      func(b *sourceBinding) { b.readOrigin.launch.sourceOpenSpent = nil },
		"missing work":    func(b *sourceBinding) { b.readOrigin.sourceWork = nil },
		"typed nil work":  func(b *sourceBinding) { b.readOrigin.sourceWork = (*nilParent)(nil) },
		"no caller":       func(b *sourceBinding) { b.readOrigin.ctx = nil },
		"typed nil":       func(b *sourceBinding) { b.readOrigin.ctx = (*nilParent)(nil) },
		"other device":    func(b *sourceBinding) { b.readDevice++ },
		"other store":     func(b *sourceBinding) { b.readStore = p.b.store },
	} {
		t.Run(name, func(t *testing.T) {
			f := new(neverReadSource)
			b := setup()
			_, err := b.attachedOpening()
			require.NoError(t, err)
			breakPin(b)
			e := attachedExport{boundRead: SourcePin{pinnedRead: b}, retainedStorage: f}
			got, err := e.checkExportReturn(worker.ExportReturn{})
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			require.ErrorIs(t, e.CheckExportClaim(t.Context(), pair.senderLink, p.scope, worker.LaunchAttempt{}), ErrTransferConflict)
			require.Zero(t, f.calls)
		})
	}
	b := setup()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	b.readOrigin.ctx = stopAfterSourceCheck{Context: ctx, stop: stop}
	got, err := b.checkReturnedOwner(worker.ExportReturn{})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, got)
	unchanged()
}
