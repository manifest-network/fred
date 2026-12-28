//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Real dispatch and signed drain. Only the owner that inspected the
// stage during dispatch may lend its pins across the transaction.
func TestIntegration_WorkerReceiptJournal(t *testing.T) {
	p, b, _, evidence, stage := completedPrivateImport(t)
	s := p.b.store
	charge := p.b.pool.destinations.total
	source := p.signer().stoppedBytes(t)
	src := epochRows(t, p.a.stores.retentions, exportEpochs)
	d, err := s.DrainPrivateImport(t.Context(), evidence, b.group, p.b.drain(t, p.scope))
	require.NoError(t, err)
	before := p.unchanged(t)
	var held, released int
	original := stage.holdReceipt
	stage.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := original(ctx)
		if err != nil {
			return nil, err
		}
		held++
		return func() {
			released++
			release()
		}, nil
	}
	other, _, _, _, foreign := completedPrivateImport(t)
	foreign.holdReceipt = func(context.Context) (func(), error) {
		t.Fatal("foreign comparison reached storage")
		return nil, nil
	}
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, foreign), ErrTransferConflict)
	require.ErrorIs(t, other.b.store.CommitPrivateImport(t.Context(), d, stage), ErrTransferConflict)
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), DrainedImport{}, stage), ErrTransferConflict)
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, ComparedStage{}), ErrTransferConflict)
	require.ErrorIs(t, s.CommitPrivateImport(pastClaimDeadline{t.Context()}, d, stage), context.DeadlineExceeded)
	mismatch := stage
	mismatch.comparedLayout.ProjectID++
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, mismatch), ErrTransferConflict)
	mismatch = stage
	mismatch.comparedLayout.Durable++
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, mismatch), ErrTransferConflict)
	require.Zero(t, held)

	// Cancellation after inspection must release the hold and leave
	// the predecessor intact for another caller.
	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := stage
	interrupted.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := stage.holdReceipt(ctx)
		cancel()
		return release, err
	}
	require.ErrorIs(t, s.CommitPrivateImport(canceled, d, interrupted), context.Canceled)
	require.Equal(t, 1, held)
	require.Equal(t, held, released)
	before()
	bad := stage
	bad.holdReceipt = func(context.Context) (func(), error) { return nil, nil }
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, bad), ErrTransferConflict)
	lost := errors.New("inspection lost")
	bad.holdReceipt = func(context.Context) (func(), error) { return nil, lost }
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, bad), lost)
	before()
	hold := p.b.pool.HoldUnaccountedFootprint()
	err = s.CommitPrivateImport(t.Context(), d, stage)
	hold.Release()
	require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
	require.Equal(t, 2, held)
	require.Equal(t, held, released)
	before()
	first := stage
	first.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := stage.holdReceipt(ctx)
		if err != nil {
			return nil, err
		}
		return func() {
			defer release()
			// The pin must survive the actual bbolt commit.
			row, err := s.heldDestination(s, p.scope.Source.Intent.Key(), p.scope.DestinationFence)
			require.NoError(t, err)
			require.Equal(t, workerReceived, row.importCheckpoint.Phase)
		}, nil
	}
	require.NoError(t, s.CommitPrivateImport(t.Context(), d, first))
	require.Equal(t, 3, held)
	require.Equal(t, held, released)
	unchanged := p.unchanged(t)
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, bad), lost)
	require.NoError(t, s.CommitPrivateImport(t.Context(), d, stage))
	require.Equal(t, 4, held)
	require.Equal(t, held, released)
	got, err := s.DrainPrivateImport(t.Context(), evidence, b.group, p.b.drain(t, p.scope))
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	_, abort := p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
	unchanged()
	require.Equal(t, source, p.signer().stoppedBytes(t))
	require.Equal(t, src, epochRows(t, p.a.stores.retentions, exportEpochs))

	prior, err := s.RecordedRetainedImport(t.Context(), p.reservation, p.scope.Volume)
	require.NoError(t, err)
	p = p.reopen(t)
	s = p.b.store
	observed, err := s.CheckRecordedImport(t.Context(), prior)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, observed)
	after := p.unchanged(t)
	recovered, err := s.RecordedRetainedImport(t.Context(), p.reservation, p.scope.Volume)
	require.NoError(t, err)
	require.Equal(t, evidence.receiptMember, recovered.recordedMember)
	require.Equal(t, evidence.receiptDurable, recovered.recordedDurable)
	observed, err = s.CheckRecordedImport(t.Context(), recovered)
	require.NoError(t, err)
	require.Equal(t, p.scope, observed)
	after()
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, stage), ErrTransferConflict)
	require.Equal(t, 4, held)
	r, err := s.heldDestination(s, p.scope.Source.Intent.Key(), p.scope.DestinationFence)
	require.NoError(t, err)
	require.Equal(t, workerReceived, r.importCheckpoint.Phase)
	require.Equal(t, evidence.receiptDomain.expectedDomain, r.importCheckpoint.DomainSHA256)
	require.Equal(t, &receivedPrefix{Durable: evidence.receiptDurable, Members: []receivedMember{evidence.receiptMember}}, r.Received)
	require.Equal(t, charge, p.b.pool.destinations.total)
	_, abort = p.b.commands(t, p.booking)
	require.ErrorIs(t, s.AbortDestination(abort), ErrTransferBusy)
}

// Trigger a panic on the first context check after the hold is acquired.
type heldJournalContext struct {
	context.Context
	inJournal bool
}

func (c *heldJournalContext) Err() error {
	if c.inJournal {
		panic("journal inspection interrupted")
	}
	return c.Context.Err()
}

type journalReleaseDeadline struct {
	context.Context
	expired bool
}

func (c *journalReleaseDeadline) Deadline() (time.Time, bool) {
	if c.expired {
		return time.Unix(1, 0), true
	}
	return c.Context.Deadline()
}

func TestIntegration_WorkerJournalRelease(t *testing.T) {
	p, b, _, receipt, stage := completedPrivateImport(t)
	s := p.b.store
	d, err := s.DrainPrivateImport(t.Context(), receipt, b.group, p.b.drain(t, p.scope))
	require.NoError(t, err)
	before := p.unchanged(t)
	original := stage.holdReceipt
	lost := errors.New("inspection failed after acquisition")
	released := 0
	stage.holdReceipt = func(context.Context) (func(), error) {
		return func() { released++ }, lost
	}
	require.ErrorIs(t, s.CommitPrivateImport(t.Context(), d, stage), lost)
	require.Equal(t, 1, released)
	before()
	interrupted := &heldJournalContext{Context: t.Context()}
	stage.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := original(ctx)
		if err != nil {
			return nil, err
		}
		interrupted.inJournal = true
		return func() { interrupted.inJournal = false; released++; release() }, nil
	}
	require.PanicsWithValue(t, "journal inspection interrupted", func() {
		_ = s.CommitPrivateImport(interrupted, d, stage)
	})
	require.Equal(t, 2, released)
	before()

	// Cancellation during pin release hides the reply but cannot undo
	// the successful append. A fresh inspection can acknowledge it.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stage.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := original(ctx)
		if err != nil {
			return nil, err
		}
		return func() { release(); released++; cancel() }, nil
	}
	require.ErrorIs(t, s.CommitPrivateImport(ctx, d, stage), context.Canceled)
	require.Equal(t, 3, released)
	row, err := s.heldDestination(s, p.scope.Source.Intent.Key(), p.scope.DestinationFence)
	require.NoError(t, err)
	require.Equal(t, workerReceived, row.importCheckpoint.Phase)
	require.Equal(t, []receivedMember{receipt.receiptMember}, row.Received.Members)
	unchanged := p.unchanged(t)
	by := &journalReleaseDeadline{Context: t.Context()}
	stage.holdReceipt = func(ctx context.Context) (func(), error) {
		release, err := original(ctx)
		if err != nil {
			return nil, err
		}
		return func() { release(); released++; by.expired = true }, nil
	}
	require.ErrorIs(t, s.CommitPrivateImport(by, d, stage), context.DeadlineExceeded)
	require.NoError(t, by.Err())
	require.Equal(t, 4, released)
	unchanged()
	require.NoError(t, s.CommitPrivateImport(t.Context(), d, stage))
	require.Equal(t, 5, released)
	unchanged()
}
