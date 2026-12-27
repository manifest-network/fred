package shared

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// ExportPermit borrows the claimed worker for one inspection of the
// stopped source. All copies share a single entry. Neither the permit
// nor a successful inspection authorizes a transfer or starts a child.
type ExportPermit struct{ claimedExport *exportLaunch }

// ExportGuard is live only inside the source callback. Its owner checks
// it before taking reservations and again after any wait. No source
// journal lock is carried into the storage callback.
type ExportGuard struct{ activeSource *sourceOpening }

type sourceOpening struct {
	ctx            context.Context
	sourceWork     context.Context
	stopSend       context.CancelFunc
	launch         *exportLaunch
	borrow         worker.Exclusive
	sourcePinSpent atomic.Bool
	sendState      sync.Mutex
	sendStarted    bool
	sendRetiring   bool
	sendDone       chan struct{}
}

func (l exportLaunch) exportPermit() ExportPermit {
	if l.sourceOpenSpent == nil {
		return ExportPermit{}
	}
	return ExportPermit{claimedExport: &l}
}

func (l *exportLaunch) matchesSource(s *RetentionStore, t migration.Transfer, device uint64) bool {
	if l == nil || l.sourceOpenSpent == nil || s == nil || t != l.transfer || device == 0 || t.Validate() != nil {
		return false
	}
	p := l.sendingPair
	v := p.exportAttemptReceipt.sending
	dev := l.launchGuard.volumeDevice
	return v != nil && v.settlement.valid() && s == v.settlement.retentions && p.senderLink.Matches(v.channel) &&
		device == unix.Mkdev(dev.Major, dev.Minor)
}

// WithSource takes the worker before the lease namespace and physical
// directory reservations. Worker or journal lock contention before the
// first custody check leaves the permit available. A failed custody check
// or any entry into the callback spends the opening for every copy.
func (p ExportPermit) WithSource(ctx context.Context, s *RetentionStore, t migration.Transfer, device uint64, action func(ExportGuard) error) error {
	if action == nil {
		return ErrTransferConflict
	}
	return p.borrowSource(ctx, s, t, device, func(guard ExportGuard) error {
		if err := action(guard); err != nil {
			return err
		}
		return guard.Check(s, t, device)
	})
}

// Inspection and sending spend the same opening. Only inspection can
// succeed on an unused command slot after returning from storage.
func (p ExportPermit) borrowSource(ctx context.Context, s *RetentionStore, t migration.Transfer, device uint64, action func(ExportGuard) error) error {
	l := p.claimedExport
	if util.IsNilInterface(ctx) || action == nil || !l.matchesSource(s, t, device) {
		return ErrTransferConflict
	}
	if err := l.launchGuard.checkStorageContext(ctx); err != nil {
		return err
	}
	if l.sourceOpenSpent.Load() {
		return ErrTransferBusy
	}
	g := l.launchGuard
	entered := false
	err := g.idleGroup.WithExclusive(t.Source.Intent.Source, g.volumeDevice, func(x worker.Exclusive) error {
		entered = true
		if l.sourceOpenSpent.Load() {
			return ErrTransferBusy
		}
		guard := ExportGuard{activeSource: &sourceOpening{ctx: ctx, sourceWork: ctx, launch: l, borrow: x}}
		err := guard.Check(s, t, device)
		if errors.Is(err, errExportLockBusy) {
			return err
		}
		if !l.sourceOpenSpent.CompareAndSwap(false, true) {
			return ErrTransferBusy
		}
		if err != nil {
			return err
		}
		return action(guard)
	})
	if !entered {
		return ErrTransferBusy
	}
	if err != nil {
		return err
	}
	// Retiring the opening cancels its own work. Only the original
	// storage caller and domain must remain live across that wait.
	return g.checkStorageContext(ctx)
}

// Sending adds a cancelable lifetime for early callback return. Its
// cancellation can lag behind the caller, so neither replaces the other.
func (a *sourceOpening) checkSourceContext() error {
	if a == nil || a.launch == nil {
		return ErrTransferConflict
	}
	return a.launch.launchGuard.checkStorageWork(a.ctx, a.sourceWork)
}

// Check revalidates the settled close, exact pin, launch checkpoint,
// original worker lease and grant for this connection. A reconnect
// with the same transfer cannot extend this borrow.
func (g ExportGuard) Check(s *RetentionStore, t migration.Transfer, device uint64) error {
	a := g.activeSource
	if a == nil || !a.launch.matchesSource(s, t, device) {
		return ErrTransferConflict
	}
	if err := a.checkSourceContext(); err != nil {
		return err
	}
	l := a.launch
	return l.withExportOwner(l.sendingPair.senderLink, t, func(domain claimedWorkerDomain) error {
		if err := domain.requireDomain(l.executionClaim.CheckBorrow(a.borrow, t.Source.Intent.Source, l.launchGuard.volumeDevice)); err != nil {
			return err
		}
		v := l.sendingPair.exportAttemptReceipt.sending
		grant, err := stream.ConfirmExport(v.channel, s.migrationAuthority)
		if err != nil || grant != t {
			return ErrTransferConflict
		}
		return a.checkSourceContext()
	})
}
