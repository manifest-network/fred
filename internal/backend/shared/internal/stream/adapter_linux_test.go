package stream

import (
	"bytes"
	"context"
	"os/exec"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestRelayAdapterZeroAndForeignInputs(t *testing.T) {
	require.False(t, reflect.TypeOf(SenderPipes{}).ConvertibleTo(reflect.TypeOf(ReceiverPipes{})))
	require.False(t, reflect.TypeOf(BoundSender{}).ConvertibleTo(reflect.TypeOf(BoundReceiver{})))
	require.False(t, reflect.TypeOf(SenderExit{}).ConvertibleTo(reflect.TypeOf(Delivery{})))
	SenderPipes{}.DiscardSender()
	ReceiverPipes{}.DiscardReceiver()
	SenderExit{}.AbandonPublication()
	_, err := (SenderPipes{}).BindSender()
	require.ErrorIs(t, err, errRelay)
	_, err = (ReceiverPipes{}).BindReceiver()
	require.ErrorIs(t, err, errRelay)
	_, err = (BoundSender{}).JoinSender(t.Context())
	require.ErrorIs(t, err, errRelay)
	_, err = (BoundReceiver{}).JoinReceiver(t.Context())
	require.ErrorIs(t, err, errRelay)
	require.False(t, reflect.TypeOf(SenderExit{}).ConvertibleTo(reflect.TypeOf(Publication{})))
	pub, err := (SenderExit{}).PublishDescription(t.Context(), nil, migration.Transfer{}, nil)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, pub)
	require.ErrorIs(t, pub.CheckSenderWindow(SenderLink{}, nil, migration.Transfer{}), errRelay)
	_, err = (Delivery{}).ReadDelivery(ReceiverLink{}, nil, migration.Transfer{})
	require.ErrorIs(t, err, errRelay)

	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	otherA, otherB := newPair(t).connect(t, t.Context())
	left, right := pipeHelper(t, "sender"), pipeHelper(t, "receiver")
	_, err = p.PrepareSender(otherA, f.a, left)
	require.ErrorIs(t, err, errRelay)
	_, err = q.PrepareReceiver(otherB, f.b, right)
	require.ErrorIs(t, err, errRelay)
	_, err = p.PrepareSender(a, f.b, left)
	require.ErrorIs(t, err, errRelay)
	_, err = q.PrepareReceiver(b, f.a, right)
	require.ErrorIs(t, err, errRelay)
	for _, cmd := range []*exec.Cmd{left, right} {
		require.Nil(t, cmd.Process)
		require.Nil(t, cmd.Stdin)
		require.Nil(t, cmd.Stdout)
	}
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.DiscardSender()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.DiscardReceiver()
	_, err = send.BindSender()
	require.ErrorIs(t, err, errRelay)
	_, err = recv.BindReceiver()
	require.ErrorIs(t, err, errRelay)
	send.DiscardSender()
	recv.DiscardReceiver()
	scope, err := send.CheckSenderStart(left)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, scope)
	scope, err = recv.CheckReceiverStart(right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, scope)
	checkClosedPipes(t, send.wiredExport)
	checkClosedPipes(t, recv.wiredImport)
	require.Nil(t, left.Process)
	require.Nil(t, right.Process)
}

func TestRelayAdapterAfterProcessExit(t *testing.T) {
	for _, scenario := range []string{"joined", "missing", "invalid", "oversize", "canceled", "failed"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPair(t)
			a, b := f.connect(t, t.Context())
			p, q := readyLinks(t, f, a, b)
			mode := "sender"
			if scenario == "failed" {
				mode = "fail-sender"
			}
			left, right := pipeHelper(t, mode), pipeHelper(t, "receiver")
			send, err := p.PrepareSender(a, f.a, left)
			require.NoError(t, err)
			defer send.DiscardSender()
			recv, err := q.PrepareReceiver(b, f.b, right)
			require.NoError(t, err)
			defer recv.DiscardReceiver()
			require.NoError(t, left.Start())
			sender, err := send.BindSender()
			require.NoError(t, err)
			_, err = send.BindSender()
			require.ErrorIs(t, err, errRelay)
			require.NoError(t, right.Start())
			receiver, err := recv.BindReceiver()
			require.NoError(t, err)
			_, err = recv.BindReceiver()
			require.ErrorIs(t, err, errRelay)
			scope, err := sender.CheckSenderLoan(left)
			require.NoError(t, err)
			require.Equal(t, f.transfer, scope)
			scope, err = receiver.CheckReceiverLoan(right)
			require.NoError(t, err)
			require.Equal(t, f.transfer, scope)
			type result struct {
				receipt Delivery
				err     error
			}
			got := make(chan result, 1)
			ctx := t.Context()
			go func() {
				receipt, err := receiver.JoinReceiver(ctx)
				got <- result{receipt, err}
			}()
			exit, err := sender.JoinSender(ctx)
			defer exit.AbandonPublication()
			checkReaped(t, send.wiredExport)
			if scenario == "failed" {
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, exit)
			} else {
				require.NoError(t, err)
				_, err = sender.JoinSender(ctx)
				require.ErrorIs(t, err, errRelay)
			}
			desc := bytes.Repeat([]byte("observation"), 10000)
			refuse := func(cmd *exec.Cmd, scope migration.Transfer, body []byte) {
				t.Helper()
				result, err := exit.PublishDescription(ctx, cmd, scope, body)
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, result)
			}
			var published Publication
			switch scenario {
			case "missing":
				exit.AbandonPublication()
			case "invalid":
				refuse(left, f.transfer, nil)
			case "oversize":
				refuse(left, f.transfer, make([]byte, maxNoticeBody+1))
			case "canceled":
				stopped, stop := context.WithCancel(ctx)
				stop()
				got, err := exit.PublishDescription(stopped, left, f.transfer, desc)
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, got)
			case "joined":
				refuse(right, f.transfer, desc)
				refuse(left, migration.Transfer{}, desc)
				require.False(t, exit.pendingNotice.publicationSpent.Load())
				require.False(t, a.outbound.terminalSpent.Load())
				type attempt struct {
					proof Publication
					err   error
				}
				attempts := make(chan attempt, 2)
				for range cap(attempts) {
					go func(copyExit SenderExit) {
						proof, err := copyExit.PublishDescription(ctx, left, f.transfer, desc)
						attempts <- attempt{proof, err}
					}(exit)
				}
				first, second := <-attempts, <-attempts
				if second.err == nil {
					first, second = second, first
				}
				require.NoError(t, first.err)
				require.ErrorIs(t, second.err, errRelay)
				require.Zero(t, second.proof)
				published = first.proof
				exit.AbandonPublication()
			}
			if scenario == "invalid" || scenario == "oversize" || scenario == "canceled" {
				require.True(t, exit.pendingNotice.publicationSpent.Load())
				require.False(t, a.outbound.terminalSpent.Load())
			}
			resultB := <-got
			checkReaped(t, recv.wiredImport)
			if scenario != "joined" {
				require.ErrorIs(t, resultB.err, errRelay)
				require.Zero(t, resultB.receipt)
				refuse(left, f.transfer, desc)
				return
			}
			require.NoError(t, resultB.err)
			require.True(t, a.outbound.runLive())
			require.True(t, b.inbound.runLive())
			scope, err = sender.CheckSenderLoan(left)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, scope)
			scope, err = receiver.CheckReceiverLoan(right)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, scope)
			refuse(left, f.transfer, desc)
			require.ErrorIs(t, published.CheckSenderWindow(SenderLink{}, left, f.transfer), errRelay)
			require.ErrorIs(t, published.CheckSenderWindow(SenderLink{readySender: &session{scope: f.transfer}}, left, f.transfer), errRelay)
			require.ErrorIs(t, published.CheckSenderWindow(p, right, f.transfer), errRelay)
			require.ErrorIs(t, published.CheckSenderWindow(p, left, migration.Transfer{}), errRelay)
			require.NoError(t, published.CheckSenderWindow(p, left, f.transfer))
			delivered := resultB.receipt
			require.ErrorIs(t, (Delivery{}).CheckReaderWindow(q, right, f.transfer), errRelay)
			require.ErrorIs(t, delivered.CheckReaderWindow(q, left, f.transfer), errRelay)
			require.ErrorIs(t, delivered.CheckReaderWindow(q, right, migration.Transfer{}), errRelay)
			require.ErrorIs(t, delivered.CheckReaderWindow(ReceiverLink{}, right, f.transfer), errRelay)
			require.NoError(t, delivered.CheckReaderWindow(q, right, f.transfer))
			_, err = delivered.ReadDelivery(q, left, f.transfer)
			require.ErrorIs(t, err, errRelay)
			_, err = delivered.ReadDelivery(q, right, migration.Transfer{})
			require.ErrorIs(t, err, errRelay)
			_, err = delivered.ReadDelivery(ReceiverLink{}, right, f.transfer)
			require.ErrorIs(t, err, errRelay)
			_ = a.Close()
			require.ErrorIs(t, published.CheckSenderWindow(p, left, f.transfer), errRelay)
			_ = b.Close()
			require.ErrorIs(t, delivered.CheckReaderWindow(q, right, f.transfer), errRelay)
			otherA, otherB := f.connect(t, t.Context())
			_, otherQ := readyLinks(t, f, otherA, otherB)
			_, err = delivered.ReadDelivery(otherQ, right, f.transfer)
			require.ErrorIs(t, err, errRelay)
			data, err := delivered.ReadDelivery(q, right, f.transfer)
			require.NoError(t, err)
			require.Equal(t, desc, data)
			clear(data)
			again, err := delivered.ReadDelivery(q, right, f.transfer)
			require.NoError(t, err)
			require.Equal(t, desc, again)
			_, err = receiver.JoinReceiver(ctx)
			require.ErrorIs(t, err, errRelay)
		})
	}
}

func TestRelayAdapterChecksBeforeStartAndLoan(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, "stuck"), pipeHelper(t, "stuck")
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.DiscardSender()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.DiscardReceiver()
	refuse := func(scope migration.Transfer, err error) {
		t.Helper()
		require.Error(t, err)
		require.Zero(t, scope)
	}
	accept := func(scope migration.Transfer, err error) {
		t.Helper()
		require.NoError(t, err)
		require.Equal(t, f.transfer, scope)
	}
	refuse(SenderPipes{}.CheckSenderStart(left))
	refuse(ReceiverPipes{}.CheckReceiverStart(right))
	refuse(BoundSender{}.CheckSenderLoan(left))
	refuse(BoundReceiver{}.CheckReceiverLoan(right))
	type gate func(*exec.Cmd) (migration.Transfer, error)
	rejectChanges := func(sendGate, recvGate gate) {
		t.Helper()
		refuse(sendGate(nil))
		refuse(recvGate(nil))
		refuse(sendGate(right))
		refuse(recvGate(left))
		left.Stdin, right.Stdin = right.Stdin, left.Stdin
		refuse(sendGate(left))
		refuse(recvGate(right))
		left.Stdin, right.Stdin = right.Stdin, left.Stdin
		left.Stdout, right.Stdout = right.Stdout, left.Stdout
		refuse(sendGate(left))
		refuse(recvGate(right))
		left.Stdout, right.Stdout = right.Stdout, left.Stdout
		left.Stderr, right.Stderr = left.Stdout, right.Stdout
		refuse(sendGate(left))
		refuse(recvGate(right))
		left.Stderr, right.Stderr = nil, nil
	}
	rejectChanges(send.CheckSenderStart, recv.CheckReceiverStart)
	accept(send.CheckSenderStart(left))
	accept(recv.CheckReceiverStart(right))
	require.Nil(t, left.Process)
	require.Nil(t, right.Process)
	require.NoError(t, left.Start())
	require.NoError(t, right.Start())
	refuse(send.CheckSenderStart(left))
	refuse(recv.CheckReceiverStart(right))
	sender, err := send.BindSender()
	require.NoError(t, err)
	receiver, err := recv.BindReceiver()
	require.NoError(t, err)
	refuse(send.CheckSenderStart(left))
	refuse(recv.CheckReceiverStart(right))
	rejectChanges(sender.CheckSenderLoan, receiver.CheckReceiverLoan)
	accept(sender.CheckSenderLoan(left))
	accept(receiver.CheckReceiverLoan(right))
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	refuse(sender.CheckSenderLoan(left))
	refuse(receiver.CheckReceiverLoan(right))
	send.DiscardSender()
	recv.DiscardReceiver()
	checkReaped(t, send.wiredExport)
	checkReaped(t, recv.wiredImport)
}

func TestRelayAdapterGrantExpiresBeforeStartOrLoan(t *testing.T) {
	for _, role := range []string{"export", "import"} {
		for _, phase := range []string{"start", "loan"} {
			t.Run(role+"/"+phase, func(t *testing.T) {
				left, right := testChild(t, true), testChild(t, true)
				synctest.Test(t, func(t *testing.T) {
					f := newPair(t)
					a, b := f.pairPipe(t, role)
					p, q := readyLinks(t, f, a, b)
					send, err := p.PrepareSender(a, f.a, left)
					require.NoError(t, err)
					defer send.DiscardSender()
					recv, err := q.PrepareReceiver(b, f.b, right)
					require.NoError(t, err)
					defer recv.DiscardReceiver()
					checkSend, checkRecv := send.CheckSenderStart, recv.CheckReceiverStart
					if phase == "loan" {
						require.NoError(t, left.Start())
						require.NoError(t, right.Start())
						sender, err := send.BindSender()
						require.NoError(t, err)
						receiver, err := recv.BindReceiver()
						require.NoError(t, err)
						checkSend, checkRecv = sender.CheckSenderLoan, receiver.CheckReceiverLoan
					}
					check, cmd := checkSend, left
					if role == "import" {
						check, cmd = checkRecv, right
					}
					scope, err := check(cmd)
					require.NoError(t, err)
					require.Equal(t, f.transfer, scope)
					time.Sleep(2 * time.Second)
					require.NoError(t, a.outbound.lease.ctx.Err())
					require.NoError(t, b.inbound.lease.ctx.Err())
					scope, err = check(cmd)
					require.ErrorIs(t, err, ErrPeer)
					require.Zero(t, scope)
				})
			})
		}
	}
}

func stuckAdapter(t *testing.T) (BoundSender, BoundReceiver) {
	t.Helper()
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, "stuck"), pipeHelper(t, "stuck")
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	t.Cleanup(send.DiscardSender)
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	t.Cleanup(recv.DiscardReceiver)
	require.NoError(t, left.Start())
	require.NoError(t, right.Start())
	sender, err := send.BindSender()
	require.NoError(t, err)
	receiver, err := recv.BindReceiver()
	require.NoError(t, err)
	return sender, receiver
}

func TestRelayAdapterLoanDuringJoin(t *testing.T) {
	sender, receiver := stuckAdapter(t)
	left, right := sender.sendingRun.senderCommand, receiver.pullingRun.receiverCommand
	_, err := sender.CheckSenderLoan(left)
	require.NoError(t, err)
	_, err = receiver.CheckReceiverLoan(right)
	require.NoError(t, err)

	// Keep both children blocked so neither Wait nor session closure can
	// explain a refusal while the pumps own the pipes.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 2)
	go func() { _, err := sender.JoinSender(ctx); done <- err }()
	go func() { _, err := receiver.JoinReceiver(ctx); done <- err }()
	require.Eventually(t, func() bool {
		_, sendErr := sender.CheckSenderLoan(left)
		_, recvErr := receiver.CheckReceiverLoan(right)
		return sendErr != nil && recvErr != nil
	}, 5*time.Second, time.Millisecond)
	require.True(t, sender.sendingRun.senderSession.runLive())
	require.True(t, receiver.pullingRun.receiverSession.runLive())
	scope, err := sender.CheckSenderLoan(left)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, scope)
	scope, err = receiver.CheckReceiverLoan(right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, scope)
	cancel()
	require.ErrorIs(t, <-done, errRelay)
	require.ErrorIs(t, <-done, errRelay)
	checkReaped(t, sender.sendingPipes.wiredExport)
	checkReaped(t, receiver.pullingPipes.wiredImport)
}

func TestRelayAdapterChecksRaceWithDiscard(t *testing.T) {
	sender, receiver := stuckAdapter(t)
	left, right := sender.sendingRun.senderCommand, receiver.pullingRun.receiverCommand
	send, recv := sender.sendingPipes, receiver.pullingPipes
	done := make(chan struct{})
	go func() {
		defer close(done)
		send.DiscardSender()
		recv.DiscardReceiver()
	}()
	for range 10 {
		_, _ = sender.CheckSenderLoan(left)
		_, _ = receiver.CheckReceiverLoan(right)
	}
	<-done
	_, err := sender.CheckSenderLoan(left)
	require.ErrorIs(t, err, errRelay)
	_, err = receiver.CheckReceiverLoan(right)
	require.ErrorIs(t, err, errRelay)
	checkReaped(t, send.wiredExport)
	checkReaped(t, recv.wiredImport)
}

func TestRelayAdapterCloseBeforeStart(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, "stuck"), pipeHelper(t, "stuck")
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.DiscardSender()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.DiscardReceiver()
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	scope, err := send.CheckSenderStart(left)
	require.ErrorIs(t, err, ErrPeer)
	require.Zero(t, scope)
	scope, err = recv.CheckReceiverStart(right)
	require.ErrorIs(t, err, ErrPeer)
	require.Zero(t, scope)
	require.Nil(t, left.Process)
	require.Nil(t, right.Process)
	require.False(t, a.outbound.runBound.Load())
	require.False(t, b.inbound.runBound.Load())
}

func TestRelayAdapterDiscardBeforeBinding(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, "stuck"), pipeHelper(t, "stuck")
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.DiscardSender()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.DiscardReceiver()
	require.NoError(t, left.Start())
	require.NoError(t, right.Start())
	send.DiscardSender()
	recv.DiscardReceiver()
	checkReaped(t, send.wiredExport)
	checkReaped(t, recv.wiredImport)
	sender, err := send.BindSender()
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, sender)
	receiver, err := recv.BindReceiver()
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, receiver)
	require.False(t, a.outbound.runBound.Load())
	require.False(t, b.inbound.runBound.Load())
}

// Pause discard immediately after it acquired the pipes. The child is
// still running and the session is live, so only pipesTaken can reject.
func TestRelayAdapterBindAfterTakingPipes(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, "stuck"), pipeHelper(t, "stuck")
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.DiscardSender()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.DiscardReceiver()
	for _, pipes := range []*processPipes{send.wiredExport, recv.wiredImport} {
		cmd, session := pipes.pipeCommand, pipes.pipeSession
		require.NoError(t, cmd.Start())
		require.True(t, pipes.takePipes())
		func() {
			defer pipes.abortLaunch()
			defer pipes.dropChildEnds()
			require.True(t, startedProcess(cmd))
			require.NoError(t, session.lease.ctx.Err())
			require.False(t, session.bindProcess(cmd))
			require.False(t, session.runBound.Load())
		}()
		checkReaped(t, pipes)
	}
}

// Hold the terminal write on an empty traffic budget. A losing copy
// must leave the session open until the winning publication completes.
func TestRelayAdapterAbandonDuringPublication(t *testing.T) {
	for _, mode := range []string{"complete", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			left, right := testChild(t, true), testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				budget, err := NewTrafficBudget(1024)
				require.NoError(t, err)
				require.True(t, budget.relayMeter.AllowN(time.Now(), relayBurst))
				f.offer.exporter.limits.Traffic = budget
				a, b := f.pairPipe(t, "")
				pair := noticePair(t, f, a, b, left, right)
				exit := SenderExit{pendingNotice: &senderCompletion{joinedSender: pair.send, joinedExit: pair.left}}
				copyExit := exit
				body := []byte("verified description")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				sent, received := make(chan error, 1), make(chan error, 1)
				var publication Publication
				var notice terminalNotice
				go func() {
					var err error
					publication, err = exit.PublishDescription(ctx, left, f.transfer, body)
					sent <- err
				}()
				go func() {
					var err error
					notice, err = pair.recv.receiveNotice(t.Context(), pair.right)
					received <- err
				}()
				synctest.Wait()
				require.True(t, exit.pendingNotice.publicationSpent.Load())
				require.True(t, a.outbound.terminalSpent.Load())
				select {
				case err := <-sent:
					t.Fatalf("publication finished before the budget refilled: %v", err)
				default:
				}
				loser, err := copyExit.PublishDescription(t.Context(), left, f.transfer, body)
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, loser)
				copyExit.AbandonPublication()
				require.True(t, a.outbound.runLive())
				if mode == "cancel" {
					now := time.Now()
					cancel()
					require.ErrorIs(t, <-sent, errRelay)
					require.ErrorIs(t, <-received, errRelay)
					require.Zero(t, publication)
					require.Zero(t, notice)
					require.False(t, a.outbound.runLive())
					require.Equal(t, now, time.Now())
					return
				}
				require.NoError(t, <-sent)
				require.NoError(t, <-received)
				require.Equal(t, body, notice.noticeBody)
				require.NoError(t, publication.CheckSenderWindow(SenderLink{readySender: a.outbound}, left, f.transfer))
			})
		})
	}
}
