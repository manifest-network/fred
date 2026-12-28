package stream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"os/exec"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// The terminal exchange is deliberately independent of the process
// launcher. Use real ProcessStates and synthetic completed pipe counts.
type noticeFixture struct {
	a           ExportSession
	b           ImportSession
	send        senderRun
	recv        receiverRun
	left, right relayExit
}

func testChild(t *testing.T, success bool) *exec.Cmd {
	t.Helper()
	cmd := exec.Command("/bin/true")
	if !success {
		cmd = exec.Command("/bin/false")
	}
	t.Cleanup(func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	return cmd
}

func readyLinks(t *testing.T, f *fixture, a ExportSession, b ImportSession) (SenderLink, ReceiverLink) {
	t.Helper()
	var sender SenderLink
	done := make(chan error, 1)
	go func() {
		var err error
		sender, err = PairExport(t.Context(), a, f.a)
		done <- err
	}()
	receiver, err := PairImport(t.Context(), b, f.b)
	require.NoError(t, err)
	require.NoError(t, <-done)
	return sender, receiver
}

func noticePair(t *testing.T, f *fixture, a ExportSession, b ImportSession, left, right *exec.Cmd) noticeFixture {
	t.Helper()
	p, q := readyLinks(t, f, a, b)
	sp, err := p.senderPipes(a, f.a, left)
	require.NoError(t, err)
	t.Cleanup(sp.discardPipes)
	rp, err := q.receiverPipes(b, f.b, right)
	require.NoError(t, err)
	t.Cleanup(rp.discardPipes)
	require.NoError(t, left.Start())
	require.NoError(t, right.Start())
	from, err := p.bindSender(a, f.a, left)
	require.NoError(t, err)
	to, err := q.bindReceiver(b, f.b, right)
	require.NoError(t, err)
	_, err = p.bindSender(a, f.a, left)
	require.ErrorIs(t, err, errRelay)
	_, err = q.bindReceiver(b, f.b, right)
	require.ErrorIs(t, err, errRelay)
	_ = left.Wait()
	_ = right.Wait()
	require.NotNil(t, left.ProcessState)
	require.NotNil(t, right.ProcessState)
	return noticeFixture{
		a: a, b: b, send: from, recv: to,
		left:  relayExit{exitChannel: a.outbound, exitSent: sentEnd{senderData, 19}, exitDelivered: deliveredEnd{receiverData, 7}, exitStatus: left.ProcessState},
		right: relayExit{exitChannel: b.inbound, exitSent: sentEnd{receiverData, 7}, exitDelivered: deliveredEnd{senderData, 19}, exitStatus: right.ProcessState},
	}
}

func realNotices(t *testing.T) noticeFixture {
	t.Helper()
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	return noticePair(t, f, a, b, testChild(t, true), testChild(t, true))
}

func (pair noticeFixture) exchange(t *testing.T, raw []byte) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- pair.send.sendNotice(t.Context(), pair.left, raw) }()
	got, err := pair.recv.receiveNotice(t.Context(), pair.right)
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.Same(t, pair.b.inbound, got.noticeChannel)
	require.Equal(t, raw, got.noticeBody)
	raw[0] ^= 1
	require.NotEqual(t, raw[0], got.noticeBody[0])
	require.ErrorIs(t, pair.send.sendNotice(t.Context(), pair.left, raw), errRelay)
	again, err := pair.recv.receiveNotice(t.Context(), pair.right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, again)
}

func TestNoticeRealSessionAndExactBounds(t *testing.T) {
	for _, size := range []int{1, relayChunk + 1, maxNoticeBody} {
		pair := realNotices(t)
		for _, body := range [][]byte{nil, {}, make([]byte, maxNoticeBody+1)} {
			require.ErrorIs(t, pair.send.sendNotice(t.Context(), pair.left, body), errRelay)
			require.False(t, pair.a.outbound.terminalSpent.Load())
		}
		pair.exchange(t, bytes.Repeat([]byte{0xff}, size))
	}
}

func TestNoticeWrongAuthorityStartsNoExchange(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	child := testChild(t, true)
	require.NoError(t, child.Start())
	for _, cmd := range []*exec.Cmd{nil, {}, {Process: &os.Process{}}} {
		x, err := p.bindSender(a, f.a, cmd)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, x)
		y, err := q.bindReceiver(b, f.b, cmd)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, y)
	}
	_, err := p.bindSender(a, f.b, child)
	require.ErrorIs(t, err, errRelay)
	_, err = q.bindReceiver(b, f.a, child)
	require.ErrorIs(t, err, errRelay)
	_, err = SenderLink{}.bindSender(a, f.a, child)
	require.ErrorIs(t, err, errRelay)
	_, err = ReceiverLink{}.bindReceiver(b, f.b, child)
	require.ErrorIs(t, err, errRelay)
	require.NoError(t, child.Wait())
	_, err = p.bindSender(a, f.a, child)
	require.ErrorIs(t, err, errRelay)
	_, err = q.bindReceiver(b, f.b, child)
	require.ErrorIs(t, err, errRelay)
	require.False(t, a.outbound.runBound.Load())
	require.False(t, b.inbound.runBound.Load())
	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	a, b = f.connect(t, t.Context())
	replacement := testChild(t, true)
	require.NoError(t, replacement.Start())
	_, err = p.bindSender(a, f.a, replacement)
	require.ErrorIs(t, err, errRelay)
	_, err = q.bindReceiver(b, f.b, replacement)
	require.ErrorIs(t, err, errRelay)
	require.False(t, a.outbound.runBound.Load())
	require.False(t, b.inbound.runBound.Load())
}

func TestNoticeRequiresBothEndsAndExactChild(t *testing.T) {
	pair := realNotices(t)
	other := realNotices(t)
	for _, change := range []func(*relayExit){
		func(e *relayExit) { e.exitStatus = nil },
		func(e *relayExit) { e.exitStatus = other.left.exitStatus },
		func(e *relayExit) { e.exitStatus = new(os.ProcessState) },
		func(e *relayExit) { e.exitChannel = other.a.outbound },
		func(e *relayExit) { e.exitSent.sentDirection = e.exitDelivered.deliveredDirection },
		func(e *relayExit) { e.exitDelivered.deliveredDirection = e.exitSent.sentDirection },
		func(e *relayExit) { e.exitSent.sentPayload = 0 },
		func(e *relayExit) { e.exitSent.sentPayload = 4 },
		func(e *relayExit) { e.exitDelivered.deliveredPayload = 4 },
		func(e *relayExit) { e.exitDelivered.deliveredPayload = 0 },
		func(e *relayExit) { e.exitSent.sentPayload = 1<<20 + 1 },
		func(e *relayExit) { e.exitDelivered.deliveredPayload = 1<<20 + 1 },
	} {
		left, right := pair.left, pair.right
		change(&left)
		change(&right)
		require.ErrorIs(t, pair.send.sendNotice(t.Context(), left, []byte{1}), errRelay)
		got, err := pair.recv.receiveNotice(t.Context(), right)
		require.ErrorIs(t, err, errRelay)
		require.Zero(t, got)
	}
	require.ErrorIs(t, senderRun{}.sendNotice(t.Context(), pair.left, []byte{1}), errRelay)
	got, err := receiverRun{}.receiveNotice(t.Context(), pair.right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, got)
	require.False(t, pair.a.outbound.terminalSpent.Load())
	require.False(t, pair.b.inbound.terminalSpent.Load())
	pair.exchange(t, []byte("ok"))
}

func TestNoticeRefusesUnsuccessfulExit(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	pair := noticePair(t, f, a, b, testChild(t, false), testChild(t, false))
	require.ErrorIs(t, pair.send.sendNotice(t.Context(), pair.left, []byte("private")), errRelay)
	got, err := pair.recv.receiveNotice(t.Context(), pair.right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, got)
	require.False(t, a.outbound.terminalSpent.Load())
	require.False(t, b.inbound.terminalSpent.Load())
}

func TestNoticeRejectsTruncationReplayAndSuffix(t *testing.T) {
	for _, kind := range []string{"bare", "tag", "forward", "reverse", "empty", "excess", "header", "payload", "tagcut", "changed", "foreign", "suffix"} {
		t.Run(kind, func(t *testing.T) {
			f := newPair(t)
			var previous *session
			if kind == "foreign" {
				oldA, oldB := f.connect(t, t.Context())
				previous = oldA.outbound
				require.NoError(t, oldA.Close())
				require.NoError(t, oldB.Close())
			}
			a, b := f.connect(t, t.Context())
			pair := noticePair(t, f, a, b, testChild(t, true), testChild(t, true))
			body := []byte("tenant-private")
			var header [noticeHeader]byte
			header[0] = noticeTag
			binary.BigEndian.PutUint64(header[1:9], 19)
			binary.BigEndian.PutUint64(header[9:17], 7)
			binary.BigEndian.PutUint32(header[17:], uint32(len(body)))
			signer := pair.a.outbound
			switch kind {
			case "tag":
				header[0] = senderData.endTag()
			case "forward":
				binary.BigEndian.PutUint64(header[1:9], 20)
			case "reverse":
				binary.BigEndian.PutUint64(header[9:17], 8)
			case "empty":
				binary.BigEndian.PutUint32(header[17:], 0)
			case "excess":
				binary.BigEndian.PutUint32(header[17:], maxNoticeBody+1)
			case "foreign":
				// Same scope on another authenticated TLS connection.
				signer = previous
			}
			code, err := signer.noticeMAC(header, body)
			require.NoError(t, err)
			wire := append(append(header[:], body...), code...)
			switch kind {
			case "bare":
				wire = nil
			case "header":
				wire = wire[:noticeHeader-1]
			case "payload":
				wire = wire[:noticeHeader+len(body)-1]
			case "tagcut":
				wire = wire[:len(wire)-1]
			case "changed":
				wire[len(wire)-sha256.Size-1] ^= 1
			case "suffix":
				wire = append(wire, byte(0))
			}
			sent := make(chan error, 1)
			go func() {
				if !pair.a.outbound.noSuffix() {
					sent <- errRelay
					return
				}
				if len(wire) > 0 {
					if _, err := pair.a.outbound.link.Write(wire); err != nil {
						sent <- err
						return
					}
				}
				sent <- pair.a.outbound.link.CloseWrite()
			}()
			got, err := pair.recv.receiveNotice(t.Context(), pair.right)
			require.ErrorIs(t, err, errRelay)
			require.NotContains(t, err.Error(), string(body))
			require.Zero(t, got)
			require.True(t, pair.b.inbound.terminalSpent.Load())
			require.Error(t, pair.b.inbound.lease.ctx.Err())
			// A refusal may race the peer's final close.
			<-sent
		})
	}
}

func TestNoticeRejectsReverseSuffix(t *testing.T) {
	pair := realNotices(t)
	_, err := pair.b.inbound.link.Write([]byte("trailing"))
	require.NoError(t, err)
	require.ErrorIs(t, pair.send.sendNotice(t.Context(), pair.left, []byte("tree")), errRelay)
	require.Error(t, pair.a.outbound.lease.ctx.Err())
}

func TestPublicationUsesOriginalSessionDeadline(t *testing.T) {
	for _, loss := range []string{"close", "expiry"} {
		t.Run(loss, func(t *testing.T) {
			left, right := testChild(t, true), testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				a, b := f.pairPipe(t, "export")
				pair := noticePair(t, f, a, b, left, right)
				link := SenderLink{readySender: a.outbound}
				receiver := ReceiverLink{readyReceiver: b.inbound}
				exit := SenderExit{pendingNotice: &senderCompletion{joinedSender: pair.send, joinedExit: pair.left}}
				work, done, err := link.ExportContext(t.Context(), a, f.a)
				require.NoError(t, err)
				defer done()
				by, ok := work.Deadline()
				require.True(t, ok)

				// The grant expires after admission, while the original session
				// still has time left to report the result of this command.
				time.Sleep(2 * time.Second)
				_, err = ConfirmExport(a, f.a)
				require.ErrorIs(t, err, ErrPeer)
				received := make(chan error, 1)
				var notice terminalNotice
				go func() {
					var err error
					notice, err = pair.recv.receiveNotice(t.Context(), pair.right)
					received <- err
				}()
				pub, err := exit.PublishDescription(t.Context(), left, f.transfer, []byte("active"))
				require.NoError(t, err)
				require.NoError(t, <-received)
				require.NoError(t, pub.CheckSenderWindow(link, left, f.transfer))

				delivery := Delivery{receivedNotice: notice, receivingCommand: right}
				require.NoError(t, delivery.CheckReaderWindow(receiver, right, f.transfer))
				fresh := *f
				fresh.offer, err = NewSource(f.a, f.route, f.server, f.limits)
				require.NoError(t, err)
				fresh.pull, err = NewDestination(f.b, f.route, f.client, f.limits)
				require.NoError(t, err)
				freshA, freshB := fresh.pairPipe(t, "")
				foreignSender, replacement := readyLinks(t, &fresh, freshA, freshB)
				require.ErrorIs(t, delivery.CheckReaderWindow(replacement, right, f.transfer), errRelay)
				readerEnd, ok := b.inbound.lease.ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, by, readerEnd)

				end, err := pub.SenderDeadline(link, left, f.transfer)
				require.NoError(t, err)
				require.Equal(t, by, end)
				refused := func(deadline time.Time, err error) {
					t.Helper()
					require.ErrorIs(t, err, errRelay)
					require.Zero(t, deadline)
				}
				other := f.transfer
				other.Epoch++
				refused(Publication{}.SenderDeadline(link, left, f.transfer))
				refused(pub.SenderDeadline(SenderLink{}, left, f.transfer))
				refused(pub.SenderDeadline(foreignSender, left, f.transfer))
				require.ErrorIs(t, pub.CheckSenderWindow(foreignSender, left, f.transfer), errRelay)
				refused(pub.SenderDeadline(link, right, f.transfer))
				refused(pub.SenderDeadline(link, left, other))
				require.NoError(t, pub.CheckSenderWindow(link, left, f.transfer))
				if loss == "close" {
					require.NoError(t, a.Close())
					require.NoError(t, b.Close())
					require.True(t, time.Now().Before(by))
				} else {
					time.Sleep(time.Until(by))
				}
				refused(pub.SenderDeadline(link, left, f.transfer))
				require.ErrorIs(t, pub.CheckSenderWindow(link, left, f.transfer), errRelay)
				require.ErrorIs(t, delivery.CheckReaderWindow(receiver, right, f.transfer), errRelay)
				body, err := delivery.ReadDelivery(receiver, right, f.transfer)
				require.NoError(t, err)
				require.Equal(t, "active", string(body))
			})
		})
	}
}

func TestPublicationRejectsLostWindow(t *testing.T) {
	for _, loss := range []string{"canceled", "expired"} {
		t.Run(loss, func(t *testing.T) {
			left, right := testChild(t, true), testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				a, b := f.pairPipe(t, "export")
				pair := noticePair(t, f, a, b, left, right)
				exit := SenderExit{pendingNotice: &senderCompletion{joinedSender: pair.send, joinedExit: pair.left}}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var peer chan error
				if loss == "canceled" {
					// A live peer would accept a report. Without it even a
					// sender that overlooked cancellation can time out.
					peer = make(chan error, 1)
					go func() {
						_, err := pair.recv.receiveNotice(t.Context(), pair.right)
						peer <- err
					}()
					cancel()
					require.NoError(t, a.outbound.lease.ctx.Err())
				} else {
					by, ok := a.outbound.lease.ctx.Deadline()
					require.True(t, ok)
					time.Sleep(time.Until(by))
					synctest.Wait()
					require.Error(t, a.outbound.lease.ctx.Err())
					require.NoError(t, ctx.Err())
				}
				// A real joined sender and a non-empty body isolate window
				// loss from failed process exit and malformed input.
				before := time.Now()
				pub, err := exit.PublishDescription(ctx, left, f.transfer, []byte("active"))
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, pub)
				require.False(t, a.outbound.terminalSpent.Load())
				if peer != nil {
					require.Error(t, a.outbound.lease.ctx.Err())
					require.ErrorIs(t, <-peer, errRelay)
					require.Equal(t, before, time.Now())
				}
				pub, err = exit.PublishDescription(t.Context(), left, f.transfer, []byte("active"))
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, pub)
			})
		})
	}
}

func TestNoticeSignedWindowAndSessionDeadline(t *testing.T) {
	for _, role := range []string{"export", "import"} {
		t.Run(role, func(t *testing.T) {
			left, right := testChild(t, true), testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				a, b := f.pairPipe(t, role)
				pair := noticePair(t, f, a, b, left, right)
				time.Sleep(2 * time.Second)
				if role == "export" {
					_, err := ConfirmExport(a, f.a)
					require.ErrorIs(t, err, ErrPeer)
				} else {
					_, err := ConfirmImport(b, f.b)
					require.ErrorIs(t, err, ErrPeer)
				}
				pair.exchange(t, []byte("active"))
			})
			child := testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				a, b := f.pairPipe(t, role)
				p, q := readyLinks(t, f, a, b)
				var pipes *processPipes
				var err error
				if role == "export" {
					pipes, err = p.senderPipes(a, f.a, child)
				} else {
					pipes, err = q.receiverPipes(b, f.b, child)
				}
				require.NoError(t, err)
				defer pipes.discardPipes()
				require.NoError(t, child.Start())
				time.Sleep(2 * time.Second)
				if role == "export" {
					_, err := p.bindSender(a, f.a, child)
					require.ErrorIs(t, err, errRelay)
					require.False(t, a.outbound.runBound.Load())
				} else {
					_, err := q.bindReceiver(b, f.b, child)
					require.ErrorIs(t, err, errRelay)
					require.False(t, b.inbound.runBound.Load())
				}
			})
		})
	}
}

func TestNoticeInterruptionDestroysSession(t *testing.T) {
	for _, side := range []string{"send", "receive"} {
		for _, reason := range []string{"cancel", "expiry", "close"} {
			t.Run(side+"/"+reason, func(t *testing.T) {
				left, right := testChild(t, true), testChild(t, true)
				synctest.Test(t, func(t *testing.T) {
					f := newPair(t)
					a, b := f.pairPipe(t, "")
					// Consume some of the original lifetime before binding.
					time.Sleep(2 * time.Second)
					pair := noticePair(t, f, a, b, left, right)
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					s := a.outbound
					if side == "receive" {
						s = b.inbound
					}
					result := make(chan error, 1)
					var got terminalNotice
					go func() {
						if side == "send" {
							result <- pair.send.sendNotice(ctx, pair.left, []byte("tree"))
							return
						}
						var err error
						got, err = pair.recv.receiveNotice(ctx, pair.right)
						result <- err
					}()
					if side == "receive" {
						require.True(t, a.outbound.noSuffix())
					}
					synctest.Wait()
					require.True(t, s.terminalSpent.Load())
					select {
					case <-result:
						t.Fatal("terminal exchange returned before interruption")
					default:
					}
					switch reason {
					case "cancel":
						cancel()
					case "close":
						require.NoError(t, s.close())
					case "expiry":
						time.Sleep(f.limits.Lifetime - 2*time.Second)
					}
					synctest.Wait()
					select {
					case err := <-result:
						require.ErrorIs(t, err, errRelay)
					default:
						t.Fatal("terminal I/O survived the original deadline or cancellation")
					}
					require.Zero(t, got)
					require.False(t, s.runLive())
				})
			})
		}
	}
}

func TestNoticeTrafficWaitIsInterruptible(t *testing.T) {
	for _, side := range []string{"sender", "receiver"} {
		t.Run(side, func(t *testing.T) {
			left, right := testChild(t, true), testChild(t, true)
			synctest.Test(t, func(t *testing.T) {
				f := newPair(t)
				budget, err := NewTrafficBudget(1)
				require.NoError(t, err)
				require.True(t, budget.relayMeter.AllowN(time.Now(), relayBurst))
				if side == "sender" {
					f.offer.exporter.limits.Traffic = budget
				} else {
					f.pull.importer.limits.Traffic = budget
				}
				a, b := f.pairPipe(t, "")
				pair := noticePair(t, f, a, b, left, right)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- pair.send.sendNotice(ctx, pair.left, []byte("tree")) }()
				received := make(chan error, 1)
				var report terminalNotice
				go func() {
					var err error
					report, err = pair.recv.receiveNotice(ctx, pair.right)
					received <- err
				}()
				synctest.Wait()
				require.True(t, a.outbound.terminalSpent.Load())
				require.True(t, b.inbound.terminalSpent.Load())
				// Both operations must still be live while the budget is empty.
				require.True(t, a.outbound.runLive())
				require.True(t, b.inbound.runLive())
				cancel()
				synctest.Wait()
				select {
				case err := <-done:
					require.ErrorIs(t, err, errRelay)
				default:
					t.Fatal("sender stuck")
				}
				select {
				case err := <-received:
					require.ErrorIs(t, err, errRelay)
				default:
					t.Fatal("receiver stuck")
				}
				require.Zero(t, report)
				require.Empty(t, f.offer.exporter.slots)
				require.Empty(t, f.pull.importer.slots)
			})
		})
	}
}

func TestNoticeSessionSharedByConcurrentCopies(t *testing.T) {
	pair := realNotices(t)
	ctx := t.Context()
	send := make(chan error, 2)
	receive := make(chan error, 2)
	for range 2 {
		go func() { send <- pair.send.sendNotice(ctx, pair.left, []byte("one")) }()
		go func() { _, err := pair.recv.receiveNotice(ctx, pair.right); receive <- err }()
	}
	for _, result := range []chan error{send, receive} {
		first, second := <-result, <-result
		if second == nil {
			first, second = second, first
		}
		require.NoError(t, first)
		require.ErrorIs(t, second, errRelay)
	}
}

// Hold back cancellation propagation through context.WithCancel.
// The original caller is authoritative both at entry and on return.
func TestNoticeRechecksCaller(t *testing.T) {
	for _, when := range []string{"during-registration", "during-exchange"} {
		t.Run(when, func(t *testing.T) {
			pair := realNotices(t)
			s := pair.a.outbound
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			resume := make(chan struct{})
			defer close(resume)
			caller := &stopDuringRegistration{Context: ctx, stop: func() {}, resume: resume}
			if when == "during-registration" {
				caller.stop = cancel
			}
			exchanged := false
			err := s.withNotice(caller, func(work context.Context) error {
				exchanged = true
				cancel()
				require.NoError(t, work.Err(), "cancellation should not have propagated yet")
				return nil
			})
			require.ErrorIs(t, err, errRelay)
			require.Equal(t, when == "during-exchange", exchanged)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			require.Error(t, s.lease.ctx.Err())
			require.True(t, s.terminalSpent.Load())
		})
	}
}

// The timer can lag behind the deadline even when cancellation
// registration and the entire exchange complete successfully.
type noticeClock struct {
	context.Context
	expired bool
}

func (c *noticeClock) Deadline() (time.Time, bool) {
	if c.expired {
		return time.Unix(1, 0), true
	}
	return c.Context.Deadline()
}

func TestNoticeRechecksElapsedDeadline(t *testing.T) {
	for _, when := range []string{"before", "exchange"} {
		t.Run(when, func(t *testing.T) {
			s := realNotices(t).a.outbound
			ctx := &noticeClock{Context: t.Context(), expired: when == "before"}
			called := false
			err := s.withNotice(ctx, func(context.Context) error {
				called = true
				ctx.expired = true
				return nil
			})
			require.NoError(t, ctx.Err())
			require.ErrorIs(t, err, errRelay)
			require.Equal(t, when == "exchange", called)
			require.Equal(t, called, s.terminalSpent.Load())
			if called {
				require.Error(t, s.lease.ctx.Err())
			}
		})
	}
}
