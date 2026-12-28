//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Observe the original owner's answer before the launcher translates
// all custody refusals to a generic error. A missing receiver alone
// cannot satisfy these assertions.
type observedSourceClaim struct {
	owner   attachedExport
	answers []error
}

func (s *observedSourceClaim) CheckExportClaim(ctx context.Context, link stream.SenderLink, scope migration.Transfer, attempt worker.LaunchAttempt) error {
	err := s.owner.CheckExportClaim(ctx, link, scope, attempt)
	s.answers = append(s.answers, err)
	return err
}

// An attempted loan is checked inside the worker package before its
// fallback cleanup can mark the loan spent. Here also observe actual
// opens of the data directory or its children, independent of the report.
func watchSourceData(t *testing.T, data string) func() {
	t.Helper()
	sentinel := filepath.Join(data, "sentinel")
	require.NoError(t, os.WriteFile(sentinel, []byte("retained"), 0600))
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Close(fd) })
	_, err = unix.InotifyAddWatch(fd, data, unix.IN_OPEN)
	require.NoError(t, err)
	return func() {
		t.Helper()
		var buf [4096]byte
		_, err := unix.Read(fd, buf[:])
		require.ErrorIs(t, err, unix.EAGAIN, "worker opened retained data")
		// Prove the same watch sees a real open.
		_, err = os.ReadFile(sentinel)
		require.NoError(t, err)
		n, err := unix.Read(fd, buf[:])
		require.NoError(t, err)
		require.GreaterOrEqual(t, n, unix.SizeofInotifyEvent)
	}
}

func TestIntegration_WorkerSourceSubmission(t *testing.T) {
	from := testutil.SetupXFSLoopback(t)
	release := transfertest.Release(t)
	refused := errors.New("retained storage was revoked")
	for _, at := range []string{"creation", "submission"} {
		for _, loss := range []struct {
			name string
			want error
		}{
			{"storage", refused}, {"caller", context.Canceled}, {"journal", ErrTransferBusy},
		} {
			t.Run(at+"-"+loss.name, func(t *testing.T) {
				p := newAdmissionPair(t)
				x, _ := p.paired(t)
				s := p.a.stores.retentions
				a := newJournalWorker(t, p.scope.Source.Intent.Source, filepath.Join(from, at+"-"+loss.name), "931", release)
				data := filepath.Join(a.root.Name(), "data")
				require.NoError(t, os.Mkdir(data, 0750))
				unopened := watchSourceData(t, data)
				base, stop := context.WithTimeout(t.Context(), 15*time.Second)
				defer stop()
				require.NoError(t, a.borrow(base, func(g workerGuard) error {
					l, err := g.claimExport(x)
					require.NoError(t, err)
					check := p.unchanged(t)
					defer check()
					permit := l.sendPermit()
					ctx, cancel := context.WithCancel(base)
					defer cancel()
					// Attachment performs the first storage check, followed
					// by creation and then the one directory submission.
					visit := 2
					if at == "submission" {
						visit = 3
					}
					source := new(checkedSourceFixture)
					var unlock func()
					defer func() {
						if unlock != nil {
							unlock()
						}
					}()
					source.during = func() error {
						if source.calls == 1 {
							return nil
						}
						// Inspect the actual cgroup while the custody gate is
						// held. The loader exists only for directory submission.
						started, err := a.probe.Populated()
						require.NoError(t, err)
						require.Equal(t, source.calls == 3, started)
						if source.calls != visit {
							return nil
						}
						switch loss.name {
						case "storage":
							return refused
						case "caller":
							cancel()
						case "journal":
							// Acquire inside the storage callback. It must run
							// unlocked, then recheck both locks before returning.
							if !s.sourceCommands.TryLock() {
								return errors.New("source journal lock crossed the storage wait")
							}
							// Bound a regression to a blocking lock. A timeout
							// releases the lock and fails the base.Err assertion.
							unlock = sync.OnceFunc(s.sourceCommands.Unlock)
							context.AfterFunc(base, unlock)
						}
						return nil
					}
					watch := new(observedSourceClaim)
					var proof worker.ExportReturn
					pub, err := permit.WithSender(ctx, s, p.scope, a.dev, func(guard ExportGuard, v SourceSender) (SentSource, error) {
						pin, err := guard.PinSource(s, p.scope, a.dev, a.root, a.marker, a.paths)
						if err != nil {
							return SentSource{}, err
						}
						source.want = pin
						watch.owner, err = permit.sourcePermit.attachSource(pin, source)
						if err != nil {
							return SentSource{}, err
						}
						// Keep the launch context independent. Canceling the
						// original caller must be observed by the owner itself.
						proof, err = l.executionClaim.SendExport(base, v.sendingOpening.borrow, g.volumeDevice, x.senderLink,
							x.exportAttemptReceipt.sending.channel, s.migrationAuthority, watch, pin.pinnedRead.readTree)
						return SentSource{}, err
					})
					// The worker's private errRootLoan is checked by identity
					// in TestIntegration_WorkerRefusedSourceLoan.
					require.EqualError(t, err, "migration root delivery failed")
					require.NoError(t, base.Err())
					unopened()
					require.Zero(t, proof)
					require.Zero(t, pub)
					require.Equal(t, visit, source.calls)
					require.Len(t, watch.answers, visit-1)
					if at == "submission" {
						require.NoError(t, watch.answers[0])
					}
					require.ErrorIs(t, watch.answers[visit-2], loss.want)
					require.Equal(t, loss.name == "journal", unlock != nil)
					return nil
				}))
			})
		}
	}
}
