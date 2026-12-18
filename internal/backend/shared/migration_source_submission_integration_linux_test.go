//go:build integration && amd64

package shared

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
				require.NoError(t, os.Mkdir(filepath.Join(a.root.Name(), "data"), 0750))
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
					var locked bool
					defer func() {
						if locked {
							s.sourceCommands.Unlock()
						}
					}()
					source.during = func() error {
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
							locked = s.sourceCommands.TryLock()
							if !locked {
								return errors.New("source journal lock crossed the storage wait")
							}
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
						proof, err = l.executionClaim.SendExport(ctx, v.sendingOpening.borrow, g.volumeDevice, x.senderLink,
							x.exportAttemptReceipt.sending.channel, s.migrationAuthority, watch, pin.pinnedRead.readTree)
						return SentSource{}, err
					})
					require.Error(t, err)
					require.NoError(t, base.Err())
					require.Zero(t, proof)
					require.Zero(t, pub)
					require.Equal(t, visit, source.calls)
					require.Len(t, watch.answers, visit-1)
					if at == "submission" {
						require.NoError(t, watch.answers[0])
					}
					require.ErrorIs(t, watch.answers[visit-2], loss.want)
					require.Equal(t, loss.name == "journal", locked)
					return nil
				}))
			})
		}
	}
}
