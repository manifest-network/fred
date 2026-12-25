package shared

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

type blockingDeadlineContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
	release <-chan struct{}
	boom    any
}

func (c *blockingDeadlineContext) Deadline() (time.Time, bool) {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
		if c.boom != nil {
			panic(c.boom)
		}
	})
	return c.Context.Deadline()
}

type blockingErrContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
	release <-chan struct{}
	boom    any
}

func (c *blockingErrContext) Err() error {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
		if c.boom != nil {
			panic(c.boom)
		}
	})
	return c.Context.Err()
}

func TestSentSourceRequiresOriginalOpening(t *testing.T) {
	first, other := &sourceOpening{}, &sourceOpening{}
	guard := ExportGuard{activeSource: first}
	require.ErrorIs(t, (ExportGuard{}).CheckSentSource(SentSource{}), ErrTransferConflict)
	require.ErrorIs(t, guard.CheckSentSource(SentSource{}), ErrTransferConflict)
	require.ErrorIs(t, guard.CheckSentSource(SentSource{sentOpening: other}), ErrTransferConflict)
}

func TestWorkerTransferZeroPermissions(t *testing.T) {
	ctx := t.Context()
	var out SendPermit
	var in ReceivePermit
	var scope migration.Transfer
	var issuer exportLaunch
	var target importLaunch
	require.Zero(t, issuer.sendPermit())
	require.Zero(t, target.receivePermit())
	require.Zero(t, in.Preparation())
	sender := func(ExportGuard, SourceSender) (SentSource, error) {
		t.Fatal("invalid export reached storage")
		return SentSource{}, nil
	}
	receiver := func(StageReceiver) (ReceivedStage, error) {
		t.Fatal("invalid import reached storage")
		return ReceivedStage{}, nil
	}
	for _, call := range []context.Context{nil, ctx} {
		writes := new(checkedStageFixture)
		reads := new(neverReadSource)
		pub, err := out.WithSender(call, nil, scope, 0, sender)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, pub)
		got, err := in.WithReceiver(call, StageReceipt{}, StagePin{}, writes, receiver)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
		sent, err := (SourceSender{}).SendSource(SourcePin{}, reads)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, sent)
		received, err := (StageReceiver{}).ReceiveStage(call)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, received)
		require.Zero(t, reads.calls)
		require.Zero(t, writes.emptyChecks)
		require.Zero(t, writes.deliveredChecks)
	}
}

func TestReceiveOpeningRetireJoinsActiveReceive(t *testing.T) {
	t.Run("retire before start rejects escaped receiver", func(t *testing.T) {
		work, stop := context.WithCancel(t.Context())
		a := &receiveOpening{receiveContext: work, stopReceive: stop}
		a.retireReceive()
		require.ErrorIs(t, work.Err(), context.Canceled)
		got, err := (StageReceiver{receivingOpening: a}).ReceiveStage(t.Context())
		require.ErrorIs(t, err, ErrTransferBusy)
		require.Zero(t, got)
	})

	for _, panicking := range []bool{false, true} {
		name := "active receive blocks retire until exit"
		if panicking {
			name = "panicking receive still unblocks retire"
		}
		t.Run(name, func(t *testing.T) {
			p := newAdmissionPair(t)
			_, pair := p.paired(t)
			work, stop := context.WithCancel(t.Context())
			defer stop()
			a := &receiveOpening{
				receiveContext: work, stopReceive: stop,
				receiverOwner: attachedImport{
					journalOwner: preparedImport{
						preparedLaunch: importLaunch{pullingPair: pair, transfer: p.scope},
					},
				},
			}
			entered, release := make(chan struct{}), make(chan struct{})
			bound := &blockingDeadlineContext{Context: t.Context(), entered: entered, release: release}
			if panicking {
				bound.boom = "receive panic"
			}
			recvDone := make(chan error, 1)
			var panicVal any
			go func() {
				defer func() {
					if r := recover(); r != nil {
						panicVal = r
						recvDone <- nil
					}
				}()
				_, err := (StageReceiver{receivingOpening: a}).ReceiveStage(bound)
				recvDone <- err
			}()
			<-entered

			retireDone := make(chan struct{})
			go func() {
				defer close(retireDone)
				a.retireReceive()
			}()

			select {
			case <-work.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("retireReceive did not cancel active receive context")
			}

			// A concurrent second attempt must be rejected immediately.
			dup, err := (StageReceiver{receivingOpening: a}).ReceiveStage(t.Context())
			require.ErrorIs(t, err, ErrTransferBusy)
			require.Zero(t, dup)

			// Storage must not return while ReceiveStage is still active.
			select {
			case <-retireDone:
				t.Fatal("retireReceive returned while ReceiveStage was still active")
			case <-time.After(25 * time.Millisecond):
			}

			close(release)
			err = <-recvDone
			<-retireDone
			if panicking {
				require.Equal(t, "receive panic", panicVal)
			} else {
				require.Nil(t, panicVal)
				require.Error(t, err)
			}
		})
	}
}

func TestSourceOpeningRetireJoinsActiveSend(t *testing.T) {
	t.Run("retire before start rejects escaped sender", func(t *testing.T) {
		work, stop := context.WithCancel(t.Context())
		l := &exportLaunch{}
		a := &sourceOpening{ctx: work, sourceWork: work, stopSend: stop, launch: l}
		pin := SourcePin{pinnedRead: &sourceBinding{readOrigin: a}}
		a.retireSend()
		require.ErrorIs(t, work.Err(), context.Canceled)
		got, err := (SourceSender{sendingOpening: a}).SendSource(pin, new(neverReadSource))
		require.ErrorIs(t, err, ErrTransferBusy)
		require.Zero(t, got)
	})

	t.Run("nil owner does not spend send opening", func(t *testing.T) {
		work, stop := context.WithCancel(t.Context())
		defer stop()
		a := &sourceOpening{ctx: work, sourceWork: work, stopSend: stop, launch: &exportLaunch{}}
		pin := SourcePin{pinnedRead: &sourceBinding{readOrigin: a}}
		var missing *neverReadSource
		got, err := (SourceSender{sendingOpening: a}).SendSource(pin, missing)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
		require.False(t, a.sendStarted)
	})

	for _, panicking := range []bool{false, true} {
		name := "active send blocks retire until exit"
		if panicking {
			name = "panicking send still unblocks retire"
		}
		t.Run(name, func(t *testing.T) {
			p := newAdmissionPair(t)
			pair, _ := p.paired(t)
			work, stop := context.WithCancel(t.Context())
			defer stop()
			entered, release := make(chan struct{}), make(chan struct{})
			blockedCtx := &blockingErrContext{Context: work, entered: entered, release: release}
			if panicking {
				blockedCtx.boom = "send panic"
			}
			l := &exportLaunch{
				sendingPair: pair, transfer: p.scope, sourceOpenSpent: new(atomic.Bool),
				launchGuard: workerGuard{volumeDevice: worker.Device{Major: 8, Minor: 1}, domainContext: &workerLifetime{ctx: t.Context()}},
			}
			a := &sourceOpening{ctx: blockedCtx, sourceWork: work, stopSend: stop, launch: l}
			pin := SourcePin{pinnedRead: &sourceBinding{readOrigin: a, readStore: p.a.stores.retentions, readDevice: unix.Mkdev(8, 1)}}
			sendDone := make(chan error, 1)
			var panicVal any
			go func() {
				defer func() {
					if r := recover(); r != nil {
						panicVal = r
						sendDone <- nil
					}
				}()
				_, err := (SourceSender{sendingOpening: a}).SendSource(pin, new(neverReadSource))
				sendDone <- err
			}()
			<-entered

			retireDone := make(chan struct{})
			go func() {
				defer close(retireDone)
				a.retireSend()
			}()

			select {
			case <-work.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("retireSend did not cancel active send context")
			}

			dup, err := (SourceSender{sendingOpening: a}).SendSource(pin, new(neverReadSource))
			require.ErrorIs(t, err, ErrTransferBusy)
			require.Zero(t, dup)

			select {
			case <-retireDone:
				t.Fatal("retireSend returned while SendSource was still active")
			case <-time.After(25 * time.Millisecond):
			}

			close(release)
			err = <-sendDone
			<-retireDone
			if panicking {
				require.Equal(t, "send panic", panicVal)
			} else {
				require.Nil(t, panicVal)
				require.Error(t, err)
			}
		})
	}
}
