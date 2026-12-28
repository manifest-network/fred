//go:build integration && amd64

package worker

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Use the loop device that actually owns this XFS directory. Only
// change controls in the new empty cgroup created for this test.
func commandDomain(t *testing.T, local migration.Peer, a treeAnchor) (Domain, Device) {
	t.Helper()
	dev := Device{Major: unix.Major(a.root.Dev), Minor: unix.Minor(a.root.Dev)}
	p := Policy{
		Group: testutil.NewRsyncTestGroup(t, a.root.Dev), Device: dev,
		MilliCPU: testutil.RsyncTestMilliCPU, MemoryBytes: testutil.RsyncTestMemoryBytes, Tasks: testutil.RsyncTestTasks,
		ReadBytesPerSecond: testutil.RsyncTestBytesPerSecond, WriteBytesPerSecond: testutil.RsyncTestBytesPerSecond,
		ReadIOPS: testutil.RsyncTestIOPS, WriteIOPS: testutil.RsyncTestIOPS,
	}
	d, err := Open(local, p)
	require.NoError(t, err)
	return d, dev
}

func runtimeTestRole(t *testing.T, role treeSide) testutil.RsyncTestRole {
	t.Helper()
	switch role {
	case stoppedTree:
		return testutil.RsyncTestSender
	case stagedTree:
		return testutil.RsyncTestReceiver
	default:
		t.Fatalf("unexpected tree role %v", role)
		return 0
	}
}

func commandRelease(t *testing.T, role treeSide) loaderInstall {
	t.Helper()
	root, loader := testutil.NewRsyncTestRelease(t)
	image := filepath.Join(root.Name(), "runtime")
	digest := testutil.RsyncRuntimeDigest(t, image, runtimeTestRole(t, role), "")
	return loaderInstall{
		releaseDir:     root,
		staticRelease:  loaderRelease{loaderSHA256: loader},
		qualifiedImage: runtimeTarget{imageRole: role, imageDigest: digest},
		serviceUID:     64731, serviceGID: 64731,
	}
}

func requireDiscarded(t *testing.T, c *loaderCommand) {
	t.Helper()
	require.NotNil(t, c)
	cmd := c.privateCommand
	require.Nil(t, cmd.Process)
	require.Nil(t, cmd.ProcessState)
	require.Equal(t, -1, c.parentPIDFD)
	files := append([]*os.File{c.commandLoan.pendingLoan.loanSocket}, cmd.ExtraFiles...)
	if r := c.commandInbox.pendingReport; r != nil {
		files = append(files, r.reportSocket)
	}
	for _, f := range files {
		_, err := f.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	}
	require.False(t, c.commandLoan.pinnedXFS())
}

func TestIntegration_WorkerCommand(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, role := range []treeSide{stoppedTree, stagedTree} {
		local, action, slots := scope.Source.Intent.Source, "export", 4
		if role == stagedTree {
			local, action, slots = scope.Source.Intent.Destination, "import", 3
		}
		t.Run(action, func(t *testing.T) {
			a := observeAnchor(t, treeFixtureIn(t, filepath.Join(fs, action)))
			cfg := commandRelease(t, role)
			d, dev := commandDomain(t, local, a)
			var stale birthSlot
			require.NoError(t, d.WithIdle(ctx, local, dev, func(i Idle) error {
				return i.WithExclusive(local, dev, func(x Exclusive) error {
					return x.withBirth(local, dev, func(s birthSlot) error {
						stale = s
						foreign := sampleTransfer(t)
						_, err := s.prepareCommand(ctx, cfg, role, foreign, a)
						require.ErrorIs(t, err, ErrDomain)
						other := a
						other.root.Dev = unix.Mkdev(dev.Major, dev.Minor+1)
						_, err = s.prepareCommand(ctx, cfg, role, scope, other)
						require.ErrorIs(t, err, ErrDomain)
						require.Nil(t, s.retainedBirth.issuedCommand)
						type result struct {
							c   *loaderCommand
							err error
						}
						attempts := make(chan result, 2)
						for range 2 {
							go func() {
								c, err := s.prepareCommand(ctx, cfg, role, scope, a)
								attempts <- result{c, err}
							}()
						}
						win, lost := <-attempts, <-attempts
						if win.err != nil {
							win, lost = lost, win
						}
						require.NoError(t, win.err)
						c := win.c
						defer c.discardCommand()
						require.Nil(t, lost.c)
						require.ErrorIs(t, lost.err, ErrDomain)
						require.Same(t, c, s.retainedBirth.issuedCommand)
						require.Same(t, s.retainedBirth, c.commandBirth)
						cmd := c.privateCommand
						require.Nil(t, cmd.Process)
						require.True(t, c.commandLoan.pinnedXFS())
						loan := c.commandLoan.pendingLoan
						require.Equal(t, "/proc/self/fd/5", cmd.Path)
						require.Equal(t, []string{cmd.Path, action, hex.EncodeToString(loan.loanExpected.loanDigest[:]), hex.EncodeToString(cfg.qualifiedImage.imageDigest[:])}, cmd.Args)
						require.Equal(t, "/", cmd.Dir)
						require.Equal(t, []string{"GOMAXPROCS=2"}, cmd.Env)
						require.Len(t, cmd.ExtraFiles, slots)
						require.Same(t, loan.loanEndpoint, cmd.ExtraFiles[0])
						want, err := os.Stat(filepath.Join(cfg.releaseDir.Name(), "runtime"))
						require.NoError(t, err)
						got, err := cmd.ExtraFiles[1].Stat()
						require.NoError(t, err)
						require.True(t, os.SameFile(want, got))
						info, err := cmd.ExtraFiles[2].Stat()
						require.NoError(t, err)
						require.True(t, cfg.staticRelease.matchesLoader(cmd.ExtraFiles[2], info.Size()))
						if role == stoppedTree {
							r := c.commandInbox.pendingReport
							require.Same(t, r.reportOutlet, cmd.ExtraFiles[3])
							require.Same(t, loan, r.reportLoan)
							require.Same(t, cmd, r.reportCommand)
						} else {
							require.Nil(t, c.commandInbox.pendingReport)
						}
						attrs := testServiceProcess()
						attrs.Pdeathsig = unix.SIGKILL
						attrs.UseCgroupFD = true
						attrs.CgroupFD = int(s.retainedBirth.birthOwner.slot.directory.Fd())
						attrs.PidFD = &c.parentPIDFD
						require.Same(t, attrs.PidFD, cmd.SysProcAttr.PidFD)
						require.Equal(t, attrs, cmd.SysProcAttr)
						c.discardCommand()
						requireDiscarded(t, c)
						_, err = s.vacantBirth()
						return err
					})
				})
			}))
			_, err := stale.prepareCommand(ctx, cfg, role, scope, a)
			require.ErrorIs(t, err, ErrDomain)
		})
	}
}

// Arm cancellation only when the sender owns every descriptor. The
// command has no goroutines before Start, so this observation is local
// to the goroutine preparing it and independent of loader copy timing.
type cancelAfterReportSetup struct {
	context.Context
	slot birthSlot
	stop context.CancelFunc
}

func (c cancelAfterReportSetup) Err() error {
	if issued := c.slot.retainedBirth.issuedCommand; issued != nil && issued.commandInbox.pendingReport != nil {
		c.stop()
	}
	return c.Context.Err()
}

func TestIntegration_WorkerCommandRefusals(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	local := scope.Source.Intent.Source
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dir := treeFixtureIn(t, filepath.Join(fs, "source"))
	a := observeAnchor(t, dir)
	d, dev := commandDomain(t, local, a)
	cfg := commandRelease(t, stoppedTree)
	assets := filepath.Join(cfg.releaseDir.Name(), "runtime")
	var alias unix.Stat_t
	require.NoError(t, unix.Stat(assets, &alias))
	file, err := cfg.inheritBundle(alias)
	require.Nil(t, file)
	require.ErrorIs(t, err, errIsolation)
	// A matched loan alone cannot qualify an ordinary filesystem.
	other := observeAnchor(t, treeFixtureIn(t, nonXFSFixture(t)))
	loan, endpoint, err := other.prepareLoan(scope, stoppedTree)
	require.NoError(t, err)
	defer loan.abandonLoan()
	defer endpoint.Close()
	_, err = loan.pendingLoan.pinOriginal()
	require.NoError(t, err)
	require.False(t, loan.pinnedXFS())

	for _, reason := range []string{"unsafe-release", "unsafe-runtime", "mismatched-loader", "invalid-loan", "cancel-after-setup", "replaced-marker"} {
		t.Run(reason, func(t *testing.T) {
			bad, anchor := cfg, a
			want := errIsolation
			switch reason {
			case "unsafe-release":
				require.NoError(t, cfg.releaseDir.Chmod(0770))
				t.Cleanup(func() { require.NoError(t, cfg.releaseDir.Chmod(0700)) })
				// A later pinLoader check could mask a missing early check.
				file, err := cfg.inheritBundle(a.root)
				if file != nil {
					_ = file.Close()
				}
				require.Nil(t, file)
				require.ErrorIs(t, err, errIsolation)
			case "invalid-loan":
				anchor.marker.Nlink = 2
				want = errRootLoan
			case "unsafe-runtime":
				require.NoError(t, os.Chmod(assets, 0777))
				t.Cleanup(func() { require.NoError(t, os.Chmod(assets, 0700)) })
			case "mismatched-loader":
				bad.staticRelease.loaderSHA256[0] ^= 1
			case "replaced-marker":
				path := filepath.Join(dir, volumetree.ProjectMarker)
				require.NoError(t, os.Rename(path, path+".old"))
				require.NoError(t, os.WriteFile(path, []byte("382"), 0600))
				want = errRootLoan
			}
			require.NoError(t, d.WithIdle(ctx, local, dev, func(i Idle) error {
				return i.WithExclusive(local, dev, func(x Exclusive) error {
					return x.withBirth(local, dev, func(s birthSlot) error {
						work := ctx
						if reason == "cancel-after-setup" {
							child, stop := context.WithCancel(ctx)
							defer stop()
							work = cancelAfterReportSetup{Context: child, slot: s, stop: stop}
						}
						got, err := s.prepareCommand(work, bad, stoppedTree, scope, anchor)
						require.Nil(t, got)
						require.ErrorIs(t, err, want)
						issued := s.retainedBirth.issuedCommand
						require.NotNil(t, issued)
						if reason == "invalid-loan" {
							require.Nil(t, issued.privateCommand)
							require.Nil(t, issued.commandLoan.pendingLoan)
							require.Nil(t, issued.commandInbox.pendingReport)
						} else {
							requireDiscarded(t, issued)
						}
						if reason == "cancel-after-setup" {
							require.NotNil(t, issued.commandInbox.pendingReport)
							require.Len(t, issued.privateCommand.ExtraFiles, 4)
							require.Same(t, issued.commandInbox.pendingReport.reportOutlet, issued.privateCommand.ExtraFiles[3])
							select {
							case <-work.Done():
							default:
								t.Fatal("command did not observe cancellation after setup")
							}
						}
						_, err = s.prepareCommand(ctx, cfg, stoppedTree, scope, a)
						require.ErrorIs(t, err, ErrDomain)
						_, err = s.vacantBirth()
						return err
					})
				})
			}))
		})
	}
}
