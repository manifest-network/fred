package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

// This child exercises the handoff using the real loan and sealed
// report channels. Stand in for rsync on stdin and stdout only.
func TestReportRelayChild(t *testing.T) {
	encoded := os.Getenv("FRED_TEST_REPORT_LOAN")
	if encoded == "" {
		return
	}
	digest, err := hex.DecodeString(encoded)
	require.NoError(t, err)
	require.Len(t, digest, sha256.Size)
	role := stoppedTree
	send, recv := []byte("\x1f\x00\x00\x00data"), []byte("\x1f\x00\x00\x00request")
	if os.Getenv("FRED_TEST_REPORT_SIDE") == "import" {
		role = stagedTree
		send, recv = recv, send
	}
	want := rootExpectation{loanRole: role, loanDigest: [sha256.Size]byte(digest)}
	a, scope, err := receiveLoan(os.NewFile(3, "loader"), want, time.Now().Add(10*time.Second))
	require.NoError(t, err)
	mode := os.Getenv("FRED_TEST_REPORT_MODE")
	if role == stoppedTree {
		port := os.NewFile(6, "source inspection")
		if mode == "missing" {
			require.NoError(t, port.Close())
		} else {
			observation, err := a.observeStopped(t.Context(), scope)
			require.NoError(t, err)
			require.NoError(t, observation.sendReport(port, scope, want))
		}
	}
	require.NoError(t, a.volume.Close())
	_, err = os.Stdout.Write(send)
	require.NoError(t, err)
	require.NoError(t, os.Stdout.Close())
	got, err := io.ReadAll(io.LimitReader(os.Stdin, 64))
	require.NoError(t, err)
	require.Equal(t, recv, got)
	if mode == "failed" && role == stoppedTree {
		os.Exit(2)
	}
	os.Exit(0)
}

type relayChild struct {
	cmd   *exec.Cmd
	root  rootDelivery
	inbox reportInbox
}

func prepareRelayChild(t *testing.T, scope migration.Transfer, role treeSide, mode string) relayChild {
	t.Helper()
	root, endpoint, err := observeAnchor(t, treeFixture(t)).prepareLoan(scope, role)
	require.NoError(t, err)
	t.Cleanup(root.abandonLoan)
	t.Cleanup(func() { _ = endpoint.Close() })
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestReportRelayChild$")
	cmd.Env = []string{"FRED_TEST_REPORT_LOAN=" + hex.EncodeToString(root.pendingLoan.loanExpected.loanDigest[:]), "FRED_TEST_REPORT_MODE=" + mode, "GORACE=atexit_sleep_ms=0"}
	// Reserve distinct slots without supplying an actual runtime or
	// executable to this test process.
	placeholder := func() *os.File {
		file, err := os.Open(os.DevNull)
		require.NoError(t, err)
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	cmd.ExtraFiles = []*os.File{endpoint, placeholder(), placeholder()}
	var inbox reportInbox
	if role == stoppedTree {
		var port *os.File
		inbox, port, err = root.prepareReport(cmd)
		require.NoError(t, err)
		t.Cleanup(func() { _ = port.Close() })
		cmd.ExtraFiles = append(cmd.ExtraFiles, port)
	} else {
		cmd.Env = append(cmd.Env, "FRED_TEST_REPORT_SIDE=import")
	}
	t.Cleanup(inbox.abandonReport)
	return relayChild{cmd, root, inbox}
}

func closeRelayEnds(cmd *exec.Cmd) {
	for _, f := range cmd.ExtraFiles {
		if f != nil {
			_ = f.Close()
		}
	}
}

func TestRelayWiringRequiresLocalLoan(t *testing.T) {
	require.False(t, reflect.TypeOf(senderWiring{}).ConvertibleTo(reflect.TypeOf(receiverWiring{})))
	require.False(t, reflect.TypeOf(sendingWorker{}).ConvertibleTo(reflect.TypeOf(receivingWorker{})))
	require.False(t, reflect.TypeOf(deliveredStage{}).ConvertibleTo(reflect.TypeOf(Comparison{})))
	senderWiring{}.discardSender()
	receiverWiring{}.discardReceiver()
	_, err := (senderWiring{}).bindOutput()
	require.ErrorIs(t, err, errRootLoan)
	_, err = (receiverWiring{}).bindInput()
	require.ErrorIs(t, err, errRootLoan)
	pub, err := (sendingWorker{}).publishReport(t.Context(), submittedRoot{})
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, pub)
	got, err := (receivingWorker{}).acceptReport(t.Context(), submittedRoot{})
	require.ErrorIs(t, err, errRootLoan)
	require.Zero(t, got)
	scope := sampleTransfer(t)
	foreign := scope
	foreign.Epoch++
	a, b := prepareRelayChild(t, scope, stoppedTree, ""), prepareRelayChild(t, scope, stagedTree, "")
	exact, other := pairWorkers(t, scope), pairWorkers(t, foreign)
	reject := func(pair relayPair) {
		t.Helper()
		x, err := a.inbox.attachSender(pair.sender, pair.source, pair.a, noCustody{})
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, x)
		y, err := b.root.attachReceiver(pair.receiver, pair.target, pair.b, b.cmd, noCustody{})
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, y)
	}
	reject(relayPair{})
	reject(other)
	swapped := exact
	swapped.a, swapped.b = exact.b, exact.a
	reject(swapped)
	swapped = exact
	swapped.sender, swapped.receiver = other.sender, other.receiver
	reject(swapped)
	a.cmd.ExtraFiles[0], b.cmd.ExtraFiles[0] = b.cmd.ExtraFiles[0], a.cmd.ExtraFiles[0]
	reject(exact)
	a.cmd.ExtraFiles[0], b.cmd.ExtraFiles[0] = b.cmd.ExtraFiles[0], a.cmd.ExtraFiles[0]
	a.cmd.ExtraFiles[3], b.cmd.ExtraFiles[0] = b.cmd.ExtraFiles[0], a.cmd.ExtraFiles[3]
	reject(exact)
	a.cmd.ExtraFiles[3], b.cmd.ExtraFiles[0] = b.cmd.ExtraFiles[0], a.cmd.ExtraFiles[3]
	_, err = a.root.attachReceiver(exact.receiver, exact.target, exact.b, a.cmd, noCustody{})
	require.ErrorIs(t, err, errRootLoan)
	for _, c := range []relayChild{a, b} {
		require.False(t, c.root.pendingLoan.loanSpent.Load())
		require.False(t, c.root.pendingLoan.hasRelay())
		require.Nil(t, c.cmd.Process)
		require.Nil(t, c.cmd.Stdin)
		require.Nil(t, c.cmd.Stdout)
	}
	p, err := a.inbox.attachSender(exact.sender, exact.source, exact.a, noCustody{})
	require.NoError(t, err)
	defer p.discardSender()
	q, err := b.root.attachReceiver(exact.receiver, exact.target, exact.b, b.cmd, noCustody{})
	require.NoError(t, err)
	defer q.discardReceiver()
	reject(exact)
	_, err = p.bindOutput()
	require.ErrorIs(t, err, errRootLoan)
	_, err = q.bindInput()
	require.ErrorIs(t, err, errRootLoan)
	require.Nil(t, a.cmd.Process)
	require.Nil(t, b.cmd.Process)
}

func TestCompleteWorkerRelay(t *testing.T) {
	scope := sampleTransfer(t)
	run := func(t *testing.T, mode string, check func(*testing.T, deliveredStage, relayChild, relayChild, []byte)) {
		t.Helper()
		t.Run(mode, func(t *testing.T) {
			pair := pairWorkers(t, scope)
			a, b := prepareRelayChild(t, scope, stoppedTree, mode), prepareRelayChild(t, scope, stagedTree, mode)
			observation, err := a.root.pendingLoan.loanAnchor.observeStopped(t.Context(), scope)
			require.NoError(t, err)
			expected, err := observation.encodeDescription(scope)
			require.NoError(t, err)
			p, err := a.inbox.attachSender(pair.sender, pair.source, pair.a, noCustody{})
			require.NoError(t, err)
			defer p.discardSender()
			q, err := b.root.attachReceiver(pair.receiver, pair.target, pair.b, b.cmd, noCustody{})
			require.NoError(t, err)
			defer q.discardReceiver()
			// Contend for the same commands during Start and inheritance
			// cleanup. Use fresh links so a spent session cannot hide a
			// read of a command already owned by the winning relay.
			competing := pairWorkers(t, scope)
			var contenders sync.WaitGroup
			defer contenders.Wait()
			contenders.Go(func() {
				out, err := a.inbox.attachSender(competing.sender, competing.source, competing.a, noCustody{})
				defer out.discardSender()
				if err != errRootLoan || !reflect.ValueOf(out).IsZero() {
					t.Error("second sender attached to running command")
				}
			})
			contenders.Go(func() {
				in, err := b.root.attachReceiver(competing.receiver, competing.target, competing.b, b.cmd, noCustody{})
				defer in.discardReceiver()
				if err != errRootLoan || !reflect.ValueOf(in).IsZero() {
					t.Error("second receiver attached to running command")
				}
			})
			require.NoError(t, a.cmd.Start())
			closeRelayEnds(a.cmd)
			sender, err := p.bindOutput()
			require.NoError(t, err)
			require.NoError(t, b.cmd.Start())
			closeRelayEnds(b.cmd)
			contenders.Wait()
			receiver, err := q.bindInput()
			require.NoError(t, err)
			export, err := a.root.submitLoan(a.root.pendingLoan.loanExpected)
			require.NoError(t, err)
			stage, err := b.root.submitLoan(b.root.pendingLoan.loanExpected)
			require.NoError(t, err)
			ctx := t.Context()
			rejectedPublication, err := sender.publishReport(ctx, stage)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, rejectedPublication)
			none, err := receiver.acceptReport(ctx, export)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, none)
			// A second, genuinely submitted loan of the same tree and role
			// must not join either command or spend the original inbox.
			sibling := func(c relayChild) submittedRoot {
				t.Helper()
				l := c.root.pendingLoan
				other, peer, err := l.loanAnchor.prepareLoan(scope, l.loanPacket.Role)
				require.NoError(t, err)
				defer peer.Close()
				defer other.abandonLoan()
				sent, err := other.submitLoan(other.pendingLoan.loanExpected)
				require.NoError(t, err)
				return sent
			}
			probe, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			rejectedPublication, err = sender.publishReport(probe, sibling(a))
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, rejectedPublication)
			none, err = receiver.acceptReport(probe, sibling(b))
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, none)
			require.NoError(t, probe.Err())
			require.Nil(t, a.cmd.ProcessState)
			require.Nil(t, b.cmd.ProcessState)
			require.False(t, a.inbox.pendingReport.reportSpent.Load())
			if mode == "foreign" || mode == "malformed" {
				// An authenticated peer can still send invalid comparison
				// input. Bypass our sealed report reader on that peer.
				if mode == "foreign" {
					expected[len(descriptionVersion)] ^= 1
				} else {
					expected = expected[:len(expected)-1]
				}
				rejected := make(chan error, 1)
				go func() {
					result, err := receiver.acceptReport(ctx, stage)
					if !reflect.ValueOf(result).IsZero() {
						t.Error("invalid report produced a delivery")
					}
					rejected <- err
				}()
				joined, err := sender.boundOutput.JoinSender(ctx)
				require.NoError(t, err)
				defer joined.AbandonPublication()
				published, err := joined.PublishDescription(ctx, a.cmd, scope, expected)
				require.NoError(t, err)
				require.NoError(t, published.CheckSenderWindow(pair.sender, a.cmd, scope))
				require.ErrorIs(t, <-rejected, errRootLoan)
				require.True(t, b.cmd.ProcessState.Success())
				return
			}
			var workers sync.WaitGroup
			sends := make(chan error, 4)
			publications := make(chan stream.Publication, cap(sends))
			deliveries := make(chan deliveredStage, 4)
			for range cap(sends) {
				workers.Go(func() {
					published, err := sender.publishReport(ctx, export)
					if err == nil {
						publications <- published
						if published.CheckSenderWindow(pair.sender, a.cmd, scope) != nil {
							t.Error("missing sender publication")
						}
					} else if !reflect.ValueOf(published).IsZero() {
						t.Error("failed sender produced a publication")
					}
					sends <- err
				})
				workers.Go(func() {
					result, err := receiver.acceptReport(ctx, stage)
					if err == nil {
						deliveries <- result
					} else if err != errRootLoan || !reflect.ValueOf(result).IsZero() {
						t.Error("invalid failed delivery")
					}
				})
			}
			workers.Wait()
			close(sends)
			close(publications)
			close(deliveries)
			success := 0
			for err := range sends {
				if err == nil {
					success++
				} else {
					require.ErrorIs(t, err, errRootLoan)
				}
			}
			require.NotNil(t, a.cmd.ProcessState)
			require.NotNil(t, b.cmd.ProcessState)
			if mode != "joined" && mode != "unavailable" {
				require.Zero(t, success)
				require.Empty(t, deliveries)
				require.Equal(t, mode == "missing", a.inbox.pendingReport.reportSpent.Load())
				return
			}
			require.Equal(t, 1, success)
			require.Len(t, deliveries, 1)
			delivered := <-deliveries
			require.Same(t, stage.submittedLoan, delivered.destinationRun.receivingLoan)
			body, err := delivered.authenticatedReport.ReadDelivery(pair.receiver, b.cmd, scope)
			require.NoError(t, err)
			require.True(t, bytes.Equal(expected, body))
			if mode == "unavailable" {
				l := b.root.pendingLoan
				path := l.loanAnchor.volume.Name()
				require.NoError(t, l.loanAnchor.volume.Close())
				c := &loaderCommand{commandLoan: b.root, privateCommand: b.cmd}
				for attempt := range 2 {
					if attempt == 1 {
						// Restore every file precondition. The spent reservation
						// must still prevent a retry after the first failure.
						open, err := os.Open(path)
						require.NoError(t, err)
						defer open.Close()
						l.loanAnchor.volume = open
						_, err = l.populatedAnchor()
						require.NoError(t, err)
					}
					none, err := delivered.sealVerification(c)
					require.ErrorIs(t, err, errRootLoan)
					require.Zero(t, none)
					require.True(t, l.verificationReserved.Load())
				}
			} else {
				check(t, delivered, a, b, expected)
			}
			_, err = delivered.authenticatedReport.ReadDelivery(stream.ReceiverLink{}, b.cmd, scope)
			require.Error(t, err)

			// Keep the successfully published session live while the caller
			// expires, then close the session with a different, live caller.
			published := <-publications
			cmd := &loaderCommand{privateCommand: a.cmd}
			sessionEnd, err := published.SenderDeadline(pair.sender, a.cmd, scope)
			require.NoError(t, err)
			alive, stop := context.WithDeadline(ctx, sessionEnd.Add(time.Minute))
			defer stop()
			later, ok := alive.Deadline()
			require.True(t, ok)
			require.True(t, later.After(sessionEnd))
			by, err := cmd.publicationDeadline(alive, pair.sender, scope, published)
			require.NoError(t, err)
			require.Equal(t, sessionEnd, by)
			earlier := sessionEnd.Add(-time.Until(sessionEnd) / 2)
			require.True(t, earlier.Before(sessionEnd))
			short, cancelShort := context.WithDeadline(alive, earlier)
			defer cancelShort()
			by, err = cmd.publicationDeadline(short, pair.sender, scope, published)
			require.NoError(t, err)
			require.Equal(t, earlier, by)
			canceled, cancel := context.WithCancel(alive)
			cancel()
			expired, finish := context.WithDeadline(alive, time.Now().Add(-time.Second))
			defer finish()
			type nilContext struct{ context.Context }
			reject := func(command *loaderCommand, work context.Context, link stream.SenderLink, claim migration.Transfer, receipt stream.Publication) {
				t.Helper()
				by, err := command.publicationDeadline(work, link, claim, receipt)
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, by)
			}
			for _, lost := range []context.Context{nil, (*nilContext)(nil), canceled, expired, context.Background()} {
				reject(cmd, lost, pair.sender, scope, published)
			}
			other := scope
			other.Epoch++
			reject(nil, alive, pair.sender, scope, published)
			reject(&loaderCommand{privateCommand: b.cmd}, alive, pair.sender, scope, published)
			reject(cmd, alive, stream.SenderLink{}, scope, published)
			reject(cmd, alive, pair.sender, other, published)
			reject(cmd, alive, pair.sender, scope, stream.Publication{})
			require.NoError(t, published.CheckSenderWindow(pair.sender, a.cmd, scope))
			_ = pair.source.Close()
			require.NoError(t, alive.Err())
			by, err = cmd.publicationDeadline(alive, pair.sender, scope, published)
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, by)
		})
	}
	for _, mode := range []string{"joined", "unavailable", "missing", "failed", "foreign", "malformed"} {
		run(t, mode, func(t *testing.T, d deliveredStage, a, b relayChild, expected []byte) {
			// A second real delivery has the same scope but a different
			// session, command and loan. Keep both sessions open.
			run(t, "joined", func(t *testing.T, other deliveredStage, _, _ relayChild, _ []byte) {
				checkVerificationInput(t, d, other, a, b, expected)
				require.False(t, other.destinationRun.receivingLoan.verificationReserved.Load())
			})
		})
	}
}

func TestRelayReservationRejectsDirtyCommands(t *testing.T) {
	scope := sampleTransfer(t)
	p := pairWorkers(t, scope)
	left := prepareRelayChild(t, scope, stoppedTree, "")
	right := prepareRelayChild(t, scope, stagedTree, "")
	_, err := right.root.attachReceiver(p.receiver, p.target, p.b, nil, noCustody{})
	require.ErrorIs(t, err, errRootLoan)
	reject := func(c relayChild) {
		t.Helper()
		l := c.root.pendingLoan
		spent := l.loanSpent.Load()
		if l.loanPacket.Role == stoppedTree {
			got, err := c.inbox.attachSender(p.sender, p.source, p.a, noCustody{})
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
		} else {
			got, err := c.root.attachReceiver(p.receiver, p.target, p.b, c.cmd, noCustody{})
			require.ErrorIs(t, err, errRootLoan)
			require.Zero(t, got)
		}
		require.False(t, l.hasRelay())
		require.Equal(t, spent, l.loanSpent.Load())
	}
	for _, c := range []relayChild{left, right} {
		cmd := c.cmd
		original := cmd.ExtraFiles
		cmd.ExtraFiles = original[:len(original)-1]
		reject(c)
		cmd.ExtraFiles = append(slices.Clone(original), nil)
		reject(c)
		for _, index := range []int{1, 2} {
			for _, other := range append(slices.Clone(original), nil) {
				if other == original[index] {
					continue
				}
				cmd.ExtraFiles = slices.Clone(original)
				cmd.ExtraFiles[index] = other
				reject(c)
			}
		}
		cmd.ExtraFiles = original
		cmd.Stdin = bytes.NewReader(nil)
		reject(c)
		cmd.Stdin = nil
		cmd.Stdout = io.Discard
		reject(c)
		cmd.Stdout = nil
		cmd.Stderr = io.Discard
		reject(c)
		cmd.Stderr = nil
		cmd.Process = &os.Process{}
		reject(c)
		cmd.Process = nil
		cmd.ProcessState = &os.ProcessState{}
		reject(c)
		cmd.ProcessState = nil
	}
	// Both originals can still attach to the original session.
	out, err := left.inbox.attachSender(p.sender, p.source, p.a, noCustody{})
	require.NoError(t, err)
	defer out.discardSender()
	in, err := right.root.attachReceiver(p.receiver, p.target, p.b, right.cmd, noCustody{})
	require.NoError(t, err)
	defer in.discardReceiver()

	// Keep both sessions and commands fresh. Each refusal must be
	// attributable to the specific abandoned resource.
	p = pairWorkers(t, scope)
	abandoned := prepareRelayChild(t, scope, stoppedTree, "")
	abandoned.inbox.abandonReport()
	reject(abandoned)
	require.Nil(t, abandoned.cmd.Stdin)
	require.Nil(t, abandoned.cmd.Stdout)
	require.False(t, abandoned.root.pendingLoan.loanSpent.Load())
	require.True(t, abandoned.inbox.pendingReport.reportSpent.Load())
	// The report refusal left this session unused.
	replacement := prepareRelayChild(t, scope, stoppedTree, "")
	reused, err := replacement.inbox.attachSender(p.sender, p.source, p.a, noCustody{})
	require.NoError(t, err)
	defer reused.discardSender()
	p = pairWorkers(t, scope)
	for _, c := range []relayChild{prepareRelayChild(t, scope, stoppedTree, ""), prepareRelayChild(t, scope, stagedTree, "")} {
		require.False(t, c.root.pendingLoan.loanSpent.Load())
		c.root.abandonLoan()
		require.True(t, c.root.pendingLoan.loanSpent.Load())
		if c.root.pendingLoan.loanPacket.Role == stoppedTree {
			require.False(t, c.inbox.pendingReport.reportSpent.Load())
		}
		reject(c)
		require.Nil(t, c.cmd.Stdin)
		require.Nil(t, c.cmd.Stdout)
	}
	sender := prepareRelayChild(t, scope, stoppedTree, "")
	receiver := prepareRelayChild(t, scope, stagedTree, "")
	cleanOut, err := sender.inbox.attachSender(p.sender, p.source, p.a, noCustody{})
	require.NoError(t, err)
	defer cleanOut.discardSender()
	cleanIn, err := receiver.root.attachReceiver(p.receiver, p.target, p.b, receiver.cmd, noCustody{})
	require.NoError(t, err)
	defer cleanIn.discardReceiver()
}

func TestRelayPreparationFailureSpendsReservation(t *testing.T) {
	scope := sampleTransfer(t)
	used, fresh := pairWorkers(t, scope), pairWorkers(t, scope)
	first := prepareRelayChild(t, scope, stoppedTree, "")
	second := prepareRelayChild(t, scope, stagedTree, "")
	out, err := first.inbox.attachSender(used.sender, used.source, used.a, noCustody{})
	require.NoError(t, err)
	defer out.discardSender()
	in, err := second.root.attachReceiver(used.receiver, used.target, used.b, second.cmd, noCustody{})
	require.NoError(t, err)
	defer in.discardReceiver()

	// Both new commands are clean. Failing to prepare pipes on the
	// occupied session spends their slots, even for a fresh retry.
	left := prepareRelayChild(t, scope, stoppedTree, "")
	right := prepareRelayChild(t, scope, stagedTree, "")
	for _, pair := range []relayPair{used, fresh} {
		sender, err := left.inbox.attachSender(pair.sender, pair.source, pair.a, noCustody{})
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, sender)
		receiver, err := right.root.attachReceiver(pair.receiver, pair.target, pair.b, right.cmd, noCustody{})
		require.ErrorIs(t, err, errRootLoan)
		require.Zero(t, receiver)
		for _, child := range []relayChild{left, right} {
			require.True(t, child.root.pendingLoan.hasRelay())
			require.Nil(t, child.cmd.Stdin)
			require.Nil(t, child.cmd.Stdout)
		}
	}
}

func TestRelayConcurrentReservation(t *testing.T) {
	t.Run("distinct", func(t *testing.T) { checkRelayContenders(t, false) })
	t.Run("shared", func(t *testing.T) { checkRelayContenders(t, true) })
}

// Each contender owns a fresh session. Distinct receiver commands with
// the same endpoint expose duplicate reservations. A shared receiver
// command exposes inspection of pipe fields while they are being set.
func checkRelayContenders(t *testing.T, shared bool) {
	t.Helper()
	scope := sampleTransfer(t)
	left := prepareRelayChild(t, scope, stoppedTree, "")
	right := prepareRelayChild(t, scope, stagedTree, "")
	type attempt struct {
		pair          relayPair
		cmd           *exec.Cmd
		out           senderWiring
		in            receiverWiring
		outErr, inErr error
	}
	var attempts [4]attempt
	var workers sync.WaitGroup
	start := make(chan struct{})
	for i := range attempts {
		a := &attempts[i]
		a.pair = pairWorkers(t, scope)
		a.cmd = right.cmd
		if !shared {
			a.cmd = &exec.Cmd{ExtraFiles: slices.Clone(right.cmd.ExtraFiles)}
		}
		t.Cleanup(func() {
			a.out.discardSender()
			a.in.discardReceiver()
		})
	}
	// Build every fixture before starting waiters. Give each foreign
	// loan the real command's immutable slots except for its endpoint.
	unrelated := prepareRelayChild(t, scope, stagedTree, "")
	foreign := prepareRelayChild(t, scope, stoppedTree, "")
	report := &reportState{reportLoan: foreign.root.pendingLoan, reportCommand: left.cmd, reportOutlet: left.cmd.ExtraFiles[3]}
	probe := pairWorkers(t, scope)
	for i := range attempts {
		a := &attempts[i]
		workers.Go(func() {
			<-start
			p := a.pair
			a.out, a.outErr = left.inbox.attachSender(p.sender, p.source, p.a, noCustody{})
		})
		workers.Go(func() {
			<-start
			p := a.pair
			a.in, a.inErr = right.root.attachReceiver(p.receiver, p.target, p.b, a.cmd, noCustody{})
		})
	}
	workers.Go(func() {
		<-start
		if foreign.root.pendingLoan.reserveRelay(left.cmd, report) {
			t.Error("foreign loan reserved the sender command")
		}
	})
	for i := range attempts {
		workers.Go(func() {
			<-start
			wiring, err := unrelated.root.attachReceiver(probe.receiver, probe.target, probe.b, attempts[i].cmd, noCustody{})
			defer wiring.discardReceiver()
			if err != errRootLoan || !reflect.ValueOf(wiring).IsZero() {
				t.Error("foreign loan attached to a relay")
			}
		})
	}
	close(start)
	workers.Wait()
	require.False(t, unrelated.root.pendingLoan.hasRelay())
	require.False(t, foreign.root.pendingLoan.hasRelay())
	senders, receivers := 0, 0
	for i := range attempts {
		a := &attempts[i]
		if a.outErr == nil {
			senders++
			require.NotZero(t, a.out)
		} else {
			require.ErrorIs(t, a.outErr, errRootLoan)
			require.Zero(t, a.out)
		}
		if a.inErr == nil {
			receivers++
			require.NotNil(t, a.cmd.Stdin)
			require.NotNil(t, a.cmd.Stdout)
		} else {
			require.ErrorIs(t, a.inErr, errRootLoan)
			require.Zero(t, a.in)
			if !shared {
				require.Nil(t, a.cmd.Stdin)
				require.Nil(t, a.cmd.Stdout)
			}
		}
		require.Nil(t, a.cmd.Process)
	}
	require.Equal(t, 1, senders)
	require.Equal(t, 1, receivers)
	require.NotNil(t, left.cmd.Stdin)
	require.NotNil(t, left.cmd.Stdout)
	other := pairWorkers(t, scope)
	_, err := right.root.attachReceiver(other.receiver, other.target, other.b, right.cmd, noCustody{})
	require.ErrorIs(t, err, errRootLoan)
	require.Equal(t, shared, right.cmd.Stdin != nil)
	require.Equal(t, shared, right.cmd.Stdout != nil)
}

func TestRelayReservationRequiresEndpoint(t *testing.T) {
	scope := sampleTransfer(t)
	child := prepareRelayChild(t, scope, stagedTree, "")
	cmd := child.cmd
	loan := child.root.pendingLoan
	// A malformed loan and a missing first inheritance slot cannot
	// authenticate one another. Refusal must not spend the live loan.
	endpoint := cmd.ExtraFiles[0]
	cmd.ExtraFiles[0] = nil
	other := &loanState{loanPacket: loan.loanPacket}
	require.False(t, other.reserveRelay(cmd, nil))
	require.False(t, loan.reserveRelay(cmd, nil))
	cmd.ExtraFiles[0] = endpoint
	require.True(t, loan.reserveRelay(cmd, nil))
	require.False(t, loan.reserveRelay(cmd, nil))
}
