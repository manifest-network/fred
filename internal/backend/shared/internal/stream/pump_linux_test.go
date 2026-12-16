package stream

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// These pump tests use a synthetic, precomputed report. Production
// collects the real report only after JoinSender.
func (r senderRun) finishSender(ctx context.Context, pipes *processPipes, description []byte) error {
	bound := BoundSender{sendingRun: r, sendingPipes: SenderPipes{wiredExport: pipes}}
	exit, err := bound.JoinSender(ctx)
	if err != nil {
		return err
	}
	defer exit.Abandon()
	_, err = exit.PublishDescription(ctx, r.senderCommand, r.senderSession.scope, description)
	return err
}

// Run this test binary as a synthetic duplex protocol peer. There's no
// shell, no external service and no access to deployment data. Each
// direction exceeds a Linux pipe. Close stdout before process exit.
func TestRelayPipeHelper(t *testing.T) {
	mode := os.Getenv("FRED_RELAY_TEST_CHILD")
	if mode == "" {
		return
	}
	switch mode {
	case "empty":
		os.Exit(0)
	case "stuck":
		time.Sleep(time.Minute)
		os.Exit(91)
	case "unqualified":
		_, _ = os.Stdout.Write([]byte{30, 0, 0, 0, 42})
		time.Sleep(time.Minute)
		os.Exit(96)
	case "flood":
		_, _ = os.Stdout.WriteString(rsyncVersion)
		_, _ = os.Stdout.Write(bytes.Repeat([]byte{1}, (1<<20)+1))
		time.Sleep(time.Minute)
		os.Exit(92)
	case "sender", "receiver", "fail-sender", "fail-receiver":
	default:
		os.Exit(93)
	}
	out, in := relayPayloads()
	if mode == "receiver" || mode == "fail-receiver" {
		out, in = in, out
	}
	wrote := make(chan bool, 1)
	go func() {
		n, err := os.Stdout.Write(out)
		wrote <- err == nil && n == len(out) && os.Stdout.Close() == nil
	}()
	data, err := io.ReadAll(io.LimitReader(os.Stdin, int64(len(in)+1)))
	if err != nil || !bytes.Equal(data, in) || !<-wrote {
		os.Exit(94)
	}
	if mode == "fail-sender" || mode == "fail-receiver" {
		os.Exit(95)
	}
	os.Exit(0)
}

func relayPayloads() ([]byte, []byte) {
	return append([]byte(rsyncVersion), bytes.Repeat([]byte{0, 0xfe, 0x12}, 71001)...),
		append([]byte(rsyncVersion), bytes.Repeat([]byte{0xff, 0, 0x21, 0x22}, 36871)...)
}

func pipeHelper(t *testing.T, mode string) *exec.Cmd {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestRelayPipeHelper$")
	cmd.Env = []string{"FRED_RELAY_TEST_CHILD=" + mode, "GORACE=atexit_sleep_ms=0"}
	return cmd
}

type pumpPair struct {
	f           *fixture
	a           ExportSession
	b           ImportSession
	p           SenderLink
	q           ReceiverLink
	from        senderRun
	to          receiverRun
	left, right *processPipes
}

func startPumps(t *testing.T, send, recv string) pumpPair {
	t.Helper()
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	left, right := pipeHelper(t, send), pipeHelper(t, recv)
	sp, err := p.senderPipes(a, f.a, left)
	require.NoError(t, err)
	t.Cleanup(sp.discardPipes)
	rp, err := q.receiverPipes(b, f.b, right)
	require.NoError(t, err)
	t.Cleanup(rp.discardPipes)
	require.NoError(t, left.Start())
	from, err := p.bindSender(a, f.a, left)
	require.NoError(t, err)
	require.NoError(t, right.Start())
	to, err := q.bindReceiver(b, f.b, right)
	require.NoError(t, err)
	return pumpPair{f, a, b, p, q, from, to, sp, rp}
}

func checkReaped(t *testing.T, pipes *processPipes) {
	t.Helper()
	require.NotNil(t, pipes.pipeCommand.ProcessState)
	checkClosedPipes(t, pipes)
}

func checkClosedPipes(t *testing.T, pipes *processPipes) {
	t.Helper()
	for _, fd := range []*os.File{pipes.childInput, pipes.childOutput, pipes.feedChild, pipes.drainChild} {
		_, err := fd.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
}

func (pair pumpPair) complete(t *testing.T) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- pair.from.finishSender(t.Context(), pair.left, []byte("source description")) }()
	got, err := pair.to.finishReceiver(t.Context(), pair.right)
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.Equal(t, []byte("source description"), got.noticeBody)
	require.Same(t, pair.b.inbound, got.noticeChannel)
	for _, p := range []*processPipes{pair.left, pair.right} {
		checkReaped(t, p)
		require.True(t, p.pipeCommand.ProcessState.Success())
		p.discardPipes()
		require.True(t, p.pipeSession.runLive())
	}
}

func TestPumpsRealDuplexAndConcurrentWait(t *testing.T) {
	pair := startPumps(t, "sender", "receiver")
	pair.complete(t)
	require.ErrorIs(t, pair.from.finishSender(t.Context(), pair.left, []byte("again")), errRelay)
	again, err := pair.to.finishReceiver(t.Context(), pair.right)
	require.ErrorIs(t, err, errRelay)
	require.Zero(t, again)
}

func TestPumpsRejectUnrelatedAndCopiedOwners(t *testing.T) {
	pair := startPumps(t, "sender", "receiver")
	other := startPumps(t, "sender", "receiver")
	duplicate := *pair.left
	duplicate.discardPipes()
	for _, p := range []*processPipes{nil, {}, pair.right, other.left, &duplicate} {
		require.ErrorIs(t, pair.from.finishSender(t.Context(), p, []byte("foreign")), errRelay)
	}
	_, err := pair.to.finishReceiver(t.Context(), pair.left)
	require.ErrorIs(t, err, errRelay)
	_, err = pair.to.finishReceiver(t.Context(), other.right)
	require.ErrorIs(t, err, errRelay)
	require.False(t, pair.a.outbound.pipesTaken)
	require.False(t, pair.b.inbound.pipesTaken)
	pair.complete(t)
	other.complete(t)
}

func TestPumpsSingleOwnerUnderContention(t *testing.T) {
	pair := startPumps(t, "sender", "receiver")
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- pair.from.finishSender(t.Context(), pair.left, []byte("one")) }()
	}
	report, err := pair.to.finishReceiver(t.Context(), pair.right)
	require.NoError(t, err)
	require.Equal(t, "one", string(report.noticeBody))
	first, second := <-done, <-done
	if second == nil {
		first, second = second, first
	}
	require.NoError(t, first)
	require.ErrorIs(t, second, errRelay)
	checkReaped(t, pair.left)
}

func TestPumpsFailClosedAndReapBothLeaders(t *testing.T) {
	for _, tc := range []struct{ left, right string }{
		{"empty", "stuck"}, {"stuck", "empty"},
		{"unqualified", "stuck"}, {"stuck", "unqualified"},
		{"flood", "stuck"}, {"stuck", "flood"},
		{"fail-sender", "receiver"}, {"sender", "fail-receiver"},
	} {
		t.Run(tc.left+"-"+tc.right, func(t *testing.T) {
			pair := startPumps(t, tc.left, tc.right)
			ctx, cancel := context.WithTimeout(t.Context(), pair.f.limits.Lifetime/2)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- pair.from.finishSender(ctx, pair.left, []byte("source")) }()
			notice, err := pair.to.finishReceiver(ctx, pair.right)
			require.ErrorIs(t, err, errRelay)
			require.Zero(t, notice)
			sendErr := <-done
			require.NoError(t, ctx.Err(), "pumps relied on timeout for disconnect")
			require.ErrorIs(t, sendErr, errRelay)
			checkReaped(t, pair.left)
			checkReaped(t, pair.right)
			if tc.left == "fail-sender" {
				require.Equal(t, 95, pair.left.pipeCommand.ProcessState.ExitCode())
			}
			if tc.right == "fail-receiver" {
				require.Equal(t, 95, pair.right.pipeCommand.ProcessState.ExitCode())
			}
			require.Empty(t, pair.f.pull.importer.slots)
		})
	}
}

func TestPumpsInterruptBlockedPipesAndNetwork(t *testing.T) {
	for _, cause := range []string{"canceled", "cancel during transfer", "sender", "receiver", "session", "nil context"} {
		t.Run(cause, func(t *testing.T) {
			pair := startPumps(t, "sender", "stuck")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if cause == "canceled" {
				cancel()
			}
			sendCtx := ctx
			if cause == "nil context" {
				sendCtx = nil
			}
			sent := make(chan error, 1)
			received := make(chan error, 1)
			go func() { sent <- pair.from.finishSender(sendCtx, pair.left, []byte("source")) }()
			go func() {
				_, err := pair.to.finishReceiver(ctx, pair.right)
				received <- err
			}()
			if cause == "sender" || cause == "receiver" || cause == "session" || cause == "cancel during transfer" {
				require.Eventually(t, func() bool {
					for _, s := range []*session{pair.a.outbound, pair.b.inbound} {
						s.processMu.Lock()
						taken := s.pipesTaken
						s.processMu.Unlock()
						if !taken {
							return false
						}
					}
					return true
				}, 3*time.Second, time.Millisecond)
				switch cause {
				case "cancel during transfer":
					cancel()
				case "session":
					require.NoError(t, pair.a.Close())
				case "sender":
					require.NoError(t, pair.a.outbound.link.NetConn().Close())
				case "receiver":
					require.NoError(t, pair.b.Close())
				}
			}
			for _, ch := range []chan error{sent, received} {
				select {
				case err := <-ch:
					require.ErrorIs(t, err, errRelay)
				case <-time.After(5 * time.Second):
					t.Fatal("blocked relay did not stop")
				}
			}
			checkReaped(t, pair.left)
			checkReaped(t, pair.right)
		})
	}
}

func TestPumpsPrepareOnlyForExactUnstartedChild(t *testing.T) {
	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	child := pipeHelper(t, "stuck")
	for _, cmd := range []*exec.Cmd{
		nil, {Stdin: os.Stdin}, {Stdout: os.Stdout}, {Stderr: os.Stderr},
		{Process: &os.Process{}}, {ProcessState: &os.ProcessState{}},
	} {
		l, err := p.senderPipes(a, f.a, cmd)
		require.ErrorIs(t, err, errRelay)
		require.Nil(t, l)
		r, err := q.receiverPipes(b, f.b, cmd)
		require.ErrorIs(t, err, errRelay)
		require.Nil(t, r)
	}
	_, err := p.senderPipes(a, f.b, child)
	require.ErrorIs(t, err, errRelay)
	_, err = q.receiverPipes(b, f.a, child)
	require.ErrorIs(t, err, errRelay)
	_, err = SenderLink{}.senderPipes(a, f.a, child)
	require.ErrorIs(t, err, errRelay)
	_, err = ReceiverLink{}.receiverPipes(b, f.b, child)
	require.ErrorIs(t, err, errRelay)
	require.Nil(t, a.outbound.pipesPrepared)
	require.Nil(t, b.inbound.pipesPrepared)
	require.Nil(t, child.Stdin)
	require.Nil(t, child.Stdout)
	left, err := p.senderPipes(a, f.a, child)
	require.NoError(t, err)
	t.Cleanup(left.discardPipes)
	other := pipeHelper(t, "empty")
	_, err = p.senderPipes(a, f.a, other)
	require.ErrorIs(t, err, errRelay)
	require.Nil(t, other.Stdin)
	require.Nil(t, other.Stdout)
	_, err = p.bindSender(a, f.a, child)
	require.ErrorIs(t, err, errRelay)
	require.NoError(t, other.Start())
	_, err = p.bindSender(a, f.a, other)
	require.ErrorIs(t, err, errRelay)
	require.False(t, a.outbound.runBound.Load())
	require.NoError(t, other.Wait())
	require.NoError(t, child.Start())
	_, err = p.bindSender(a, f.b, child)
	require.ErrorIs(t, err, errRelay)
	left.discardPipes()
	checkReaped(t, left)
	require.False(t, child.ProcessState.Success())
	require.Empty(t, f.offer.exporter.slots)
}

func TestPumpsDiscardAfterStartFailureOrAbandonment(t *testing.T) {
	for _, phase := range []string{"prepared", "failed start", "revoked after start"} {
		t.Run(phase, func(t *testing.T) {
			f := newPair(t)
			a, b := f.connect(t, t.Context())
			_, q := readyLinks(t, f, a, b)
			cmd := pipeHelper(t, "stuck")
			if phase == "failed start" {
				cmd.Path = t.TempDir() + "/missing"
			}
			pipes, err := q.receiverPipes(b, f.b, cmd)
			require.NoError(t, err)
			t.Cleanup(pipes.discardPipes)
			switch phase {
			case "failed start":
				require.ErrorIs(t, cmd.Start(), os.ErrNotExist)
			case "revoked after start":
				require.NoError(t, cmd.Start())
				require.NoError(t, b.Close())
				_, err = q.bindReceiver(b, f.b, cmd)
				require.ErrorIs(t, err, errRelay)
			}
			pipes.discardPipes()
			pipes.discardPipes()
			checkClosedPipes(t, pipes)
			if phase == "revoked after start" {
				require.NotNil(t, cmd.ProcessState)
				require.False(t, cmd.ProcessState.Success())
			} else {
				require.Nil(t, cmd.Process)
			}
			require.False(t, b.inbound.runBound.Load())
			require.Empty(t, f.pull.importer.slots)
		})
	}
}

// A failure after the watcher stops must still wake a blocked peer.
// Only the successful transition to the terminal exchange restores FIN.
func TestPumpsJoinPreservesAbortiveClose(t *testing.T) {
	for _, success := range []bool{false, true} {
		f := newPair(t)
		ctx, cancel := context.WithCancel(t.Context())
		a, b := f.connect(t, ctx)
		join, restore, err := b.inbound.monitorPipes(ctx, cancel)
		require.NoError(t, err)
		join()
		require.NoError(t, ctx.Err())
		if success {
			require.NoError(t, restore())
		}
		require.NoError(t, b.Close())
		require.NoError(t, a.outbound.link.SetReadDeadline(time.Now().Add(2*time.Second)))
		var buf [1]byte
		_, err = a.outbound.link.Read(buf[:])
		if success {
			require.ErrorIs(t, err, io.EOF)
		} else {
			require.ErrorIs(t, err, syscall.ECONNRESET)
		}
		cancel()
	}
}
