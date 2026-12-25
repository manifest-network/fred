package shared

import (
	"context"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// SendPermit spends the same opening as inspection. Only a claimed
// export can issue this permission. ExportPermit has no sending method.
type SendPermit struct{ sourcePermit ExportPermit }

// SourceSender can use one pin from the current storage callback.
type SourceSender struct{ sendingOpening *sourceOpening }

// SentSource is private evidence for the outer storage callback. It
// cannot publish a stage, start another sender or release a claim.
type SentSource struct {
	sentOpening *sourceOpening
	sentDomain  worker.CheckedExport
}

// PublishedSource identifies a publication that survived the source
// storage postcheck. Only the dispatch that supplied its permit can
// accept it. It says nothing about the destination.
type PublishedSource struct {
	publishedFor   *exportLaunch
	publishedUntil time.Time
}

func (l exportLaunch) sendPermit() SendPermit {
	return SendPermit{sourcePermit: l.exportPermit()}
}

func (a *sourceOpening) beginSend() (func(), bool) {
	a.sendState.Lock()
	defer a.sendState.Unlock()
	if a.sendStarted || a.sendRetiring {
		return nil, false
	}
	done := make(chan struct{})
	a.sendStarted = true
	a.sendDone = done
	return func() { close(done) }, true
}

func (a *sourceOpening) retireSend() {
	a.sendState.Lock()
	a.sendRetiring = true
	done := a.sendDone
	a.sendState.Unlock()
	if a.stopSend != nil {
		a.stopSend()
	}
	if done != nil {
		<-done
	}
}

// WithSender keeps the borrow through storage cleanup. The callback
// must finish its storage postcheck before returning the receipt. The
// original file handles can already be closed by the final check.
func (p SendPermit) WithSender(ctx context.Context, s *RetentionStore, t migration.Transfer, device uint64,
	action func(ExportGuard, SourceSender) (SentSource, error)) (PublishedSource, error) {
	var none PublishedSource
	if action == nil || util.IsNilInterface(ctx) {
		return none, ErrTransferConflict
	}
	var by time.Time
	err := p.sourcePermit.borrowSource(ctx, s, t, device, func(g ExportGuard) error {
		a := g.activeSource
		work, stop, err := a.launch.launchGuard.storageWork(ctx)
		if err != nil {
			return err
		}
		a.sourceWork, a.stopSend = work, stop
		// A callback can return without starting, return while a send
		// is still active, or unwind in a panic. Retire every copy and
		// join any active send before releasing the worker borrow.
		defer a.retireSend()
		if err := a.checkSourceContext(); err != nil {
			return err
		}
		sent, err := action(g, SourceSender{sendingOpening: a})
		if err != nil {
			return err
		}
		// Carry the deadline that bounded the send through the adapter
		// postcheck, even if the storage context had no deadline of its own.
		by, _ = a.sourceWork.Deadline()
		return g.CheckSentSource(sent)
	})
	if err != nil {
		return none, err
	}
	return PublishedSource{publishedFor: p.sourcePermit.claimedExport, publishedUntil: by}, nil
}

// CheckSentSource revalidates the completed command for this exact opening.
// Unlike Check it requires a spent borrow and the original publication.
// It grants no new command and does not require the start grant to be live.
func (g ExportGuard) CheckSentSource(sent SentSource) error {
	a := g.activeSource
	if a == nil || sent.sentOpening != a {
		return ErrTransferConflict
	}
	return a.confirmSender(sent.sentDomain)
}

// SendSource derives the command, session and issuer from the original
// claim. Neither a peer request nor a storage owner can substitute them.
func (v SourceSender) SendSource(pin SourcePin, owner sourceStorage) (SentSource, error) {
	var none SentSource
	a, b := v.sendingOpening, pin.pinnedRead
	if a == nil || b == nil || a != b.readOrigin || util.IsNilInterface(owner) {
		return none, ErrTransferConflict
	}
	finish, ok := a.beginSend()
	if !ok {
		return none, ErrTransferBusy
	}
	defer finish()
	l := a.launch
	p := ExportPermit{claimedExport: l}
	e, err := p.attachSource(pin, owner)
	if err != nil {
		return none, err
	}
	pair := l.sendingPair
	session := pair.exportAttemptReceipt.sending.channel
	proof, err := l.executionClaim.SendExport(a.sourceWork, a.borrow, l.launchGuard.volumeDevice,
		pair.senderLink, session, b.readStore.migrationAuthority, e, b.readTree)
	if err != nil {
		return none, err
	}
	checked, err := e.checkExportReturn(proof)
	if err != nil {
		return none, err
	}
	return SentSource{sentOpening: a, sentDomain: checked}, nil
}
