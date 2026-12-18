package stream

import (
	"bytes"
	"context"
	"os/exec"
	"sync/atomic"
	"time"

	"github.com/manifest-network/fred/internal/migration"
)

// The worker adapter supplies the command. The stream never starts
// one or returns a command pointer. The launcher defers cleanup before
// attempting Start. Start must finish before either binding or disposal.
type SenderPipes struct {
	wiredExport    *processPipes
	exportLink     SenderLink
	exportChannel  ExportSession
	exportVerifier migration.Authority
}

type ReceiverPipes struct {
	wiredImport    *processPipes
	importLink     ReceiverLink
	importChannel  ImportSession
	importVerifier migration.Authority
}

func (p SenderLink) PrepareSender(c ExportSession, a migration.Authority, cmd *exec.Cmd) (SenderPipes, error) {
	pipes, err := p.senderPipes(c, a, cmd)
	if err != nil {
		return SenderPipes{}, err
	}
	return SenderPipes{wiredExport: pipes, exportLink: p, exportChannel: c, exportVerifier: a}, nil
}

func (p ReceiverLink) PrepareReceiver(c ImportSession, a migration.Authority, cmd *exec.Cmd) (ReceiverPipes, error) {
	pipes, err := p.receiverPipes(c, a, cmd)
	if err != nil {
		return ReceiverPipes{}, err
	}
	return ReceiverPipes{wiredImport: pipes, importLink: p, importChannel: c, importVerifier: a}, nil
}

func (p SenderPipes) DiscardSender()     { p.wiredExport.discardPipes() }
func (p ReceiverPipes) DiscardReceiver() { p.wiredImport.discardPipes() }

// Binding rechecks the original grant and spends this session’s only
// binding for the prepared command. No later phase can select a different
// role, session or verifier.
type BoundSender struct {
	sendingRun   senderRun
	sendingPipes SenderPipes
}
type BoundReceiver struct {
	pullingRun   receiverRun
	pullingPipes ReceiverPipes
}

func (p SenderPipes) BindSender() (BoundSender, error) {
	if p.wiredExport == nil {
		return BoundSender{}, errRelay
	}
	run, err := p.exportLink.bindSender(p.exportChannel, p.exportVerifier, p.wiredExport.pipeCommand)
	if err != nil {
		return BoundSender{}, err
	}
	return BoundSender{sendingRun: run, sendingPipes: p}, nil
}

func (p ReceiverPipes) BindReceiver() (BoundReceiver, error) {
	if p.wiredImport == nil {
		return BoundReceiver{}, errRelay
	}
	run, err := p.importLink.bindReceiver(p.importChannel, p.importVerifier, p.wiredImport.pipeCommand)
	if err != nil {
		return BoundReceiver{}, err
	}
	return BoundReceiver{pullingRun: run, pullingPipes: p}, nil
}

// SenderExit joins both pumps and a successful Wait. Only now can the
// worker collect its inspection report for this command. A lost report
// or terminal notice leaves the receiver without any result.
type SenderExit struct{ pendingNotice *senderCompletion }
type senderCompletion struct {
	joinedSender     senderRun
	joinedExit       relayExit
	publicationSpent atomic.Bool
}

func (r BoundSender) JoinSender(ctx context.Context) (SenderExit, error) {
	run := r.sendingRun
	exit, err := r.sendingPipes.wiredExport.supervise(ctx, run.senderSession, run.senderCommand, senderData)
	if err != nil {
		return SenderExit{}, errRelay
	}
	if !exit.completed(run.senderSession, run.senderCommand, senderData, receiverData) {
		_ = run.senderSession.close()
		return SenderExit{}, errRelay
	}
	return SenderExit{pendingNotice: &senderCompletion{joinedSender: run, joinedExit: exit}}, nil
}

// Publication is evidence of a completed local terminal write for one
// joined sender. It grants no new work and says nothing about acceptance
// at the destination. Only a successful write yields this value.
type Publication struct{ sentNotice *senderCompletion }

// CheckSenderWindow checks the original command and session after a
// blocking cleanup or storage check. The grant used to start this child
// may since have expired. A fresh grant cannot extend the session.
func (pub Publication) CheckSenderWindow(p SenderLink, cmd *exec.Cmd, t migration.Transfer) error {
	n := pub.sentNotice
	if n == nil {
		return errRelay
	}
	run := n.joinedSender
	s := run.senderSession
	if s == nil || s != p.readySender || cmd != run.senderCommand || s.scope != t ||
		!n.joinedExit.completed(s, cmd, senderData, receiverData) {
		return errRelay
	}
	return nil
}

// SenderDeadline returns the original authenticated deadline only while
// this publication is still valid. The caller may shorten that window.
func (pub Publication) SenderDeadline(p SenderLink, cmd *exec.Cmd, t migration.Transfer) (time.Time, error) {
	if err := pub.CheckSenderWindow(p, cmd, t); err != nil {
		return time.Time{}, err
	}
	end, ok := p.readySender.lease.ctx.Deadline()
	if !ok || !time.Now().Before(end) {
		return time.Time{}, errRelay
	}
	return end, nil
}

// PublishDescription is restricted to the worker's sealed report reader.
// Recheck command and scope before touching the original connection.
func (e SenderExit) PublishDescription(ctx context.Context, cmd *exec.Cmd, t migration.Transfer, body []byte) (Publication, error) {
	var none Publication
	n := e.pendingNotice
	if n == nil {
		return none, errRelay
	}
	run := n.joinedSender
	if cmd == nil || cmd != run.senderCommand || run.senderSession == nil || run.senderSession.scope != t || !n.publicationSpent.CompareAndSwap(false, true) {
		return none, errRelay
	}
	if err := run.sendNotice(ctx, n.joinedExit, body); err != nil {
		_ = run.senderSession.close()
		return none, errRelay
	}
	return Publication{sentNotice: n}, nil
}

// AbandonPublication closes the transfer when the joined command has no valid
// local report. A losing copy cannot interrupt a publication in flight.
func (e SenderExit) AbandonPublication() {
	n := e.pendingNotice
	if n != nil && n.publicationSpent.CompareAndSwap(false, true) {
		_ = n.joinedSender.senderSession.close()
	}
}

// Delivery binds authenticated comparison input to this exact receiver.
// It has no constructor from bytes and proves neither contents nor drain.
type Delivery struct {
	receivedNotice   terminalNotice
	receivingCommand *exec.Cmd
}

func (r BoundReceiver) JoinReceiver(ctx context.Context) (Delivery, error) {
	got, err := r.pullingRun.finishReceiver(ctx, r.pullingPipes.wiredImport)
	if err != nil {
		return Delivery{}, errRelay
	}
	return Delivery{receivedNotice: got, receivingCommand: r.pullingRun.receiverCommand}, nil
}

// ReadDelivery returns detached data for a completed transfer. The
// session may already be closed. A new link for the same identity
// cannot substitute for this one.
func (d Delivery) ReadDelivery(p ReceiverLink, cmd *exec.Cmd, t migration.Transfer) ([]byte, error) {
	if !d.deliveryFor(p, cmd, t) {
		return nil, errRelay
	}
	return bytes.Clone(d.receivedNotice.noticeBody), nil
}

// CheckReaderWindow observes the original local session synchronously.
// A completed delivery can outlive that deadline, or its cancellation
// callback may still be queued. No new stream or grant is involved.
func (d Delivery) CheckReaderWindow(p ReceiverLink, cmd *exec.Cmd, t migration.Transfer) error {
	if !d.deliveryFor(p, cmd, t) || !d.receivedNotice.noticeChannel.runLive() {
		return errRelay
	}
	return nil
}

func (d Delivery) deliveryFor(p ReceiverLink, cmd *exec.Cmd, t migration.Transfer) bool {
	n := d.receivedNotice
	return n.noticeChannel != nil && n.noticeChannel == p.readyReceiver && cmd != nil && d.receivingCommand == cmd &&
		n.noticeChannel.scope == t && len(n.noticeBody) != 0 && len(n.noticeBody) <= maxNoticeBody
}
