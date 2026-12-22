//go:build integration && amd64

package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

func TestIntegration_WorkerReleaseBinding(t *testing.T) {
	bare, local, dev := exclusiveDomain(t)
	type nilParent struct{ context.Context }
	require.ErrorIs(t, bare.WithIdle((*nilParent)(nil), local, dev, func(Idle) error {
		t.Fatal("nil parent reached an idle worker")
		return nil
	}), ErrDomain)
	dir, err := os.Open(t.TempDir())
	require.NoError(t, err)
	defer dir.Close()
	pins := sampleRelease()
	var first, second Domain
	window, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	claim := func(d Domain, run func(LaunchClaim)) {
		t.Helper()
		require.NoError(t, d.WithIdle(window, local, dev, func(i Idle) error {
			locked, stamp, err := i.ReserveLaunch(local, dev)
			require.NoError(t, err)
			require.Equal(t, bare.assigned.stamp, stamp)
			run(locked)
			return nil
		}))
	}
	claim(bare, func(empty LaunchClaim) {
		first, err = bare.BindRelease(dir, pins)
		require.NoError(t, err)
		got, err := empty.releaseFor(stoppedTree)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
	})
	check := func(locked LaunchClaim, want ReleasePins) {
		t.Helper()
		for role, expected := range map[treeSide][32]byte{stoppedTree: want.SenderSHA256, stagedTree: want.ReceiverSHA256} {
			installed, err := locked.releaseFor(role)
			require.NoError(t, err)
			require.True(t, installed.installedFor(role))
			other := stoppedTree
			if role == stoppedTree {
				other = stagedTree
			}
			require.False(t, installed.installedFor(other))
			require.Same(t, dir, installed.releaseDir)
			require.Equal(t, want.LoaderSHA256, installed.staticRelease.loaderSHA256)
			require.Equal(t, expected, installed.qualifiedImage.imageDigest)
			require.Equal(t, want.ServiceUID, installed.serviceUID)
			require.Equal(t, want.ServiceGID, installed.serviceGID)
		}
	}
	claim(first, func(frozen LaunchClaim) {
		wrong, err := frozen.releaseFor(0)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, wrong)
		check(frozen, sampleRelease())
		pins.ServiceUID++
		pins.ServiceGID++
		pins.LoaderSHA256[1]++
		pins.SenderSHA256[1]++
		pins.ReceiverSHA256[1]++
		invalid, err := first.BindRelease(dir, pins)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, invalid)
		second, err = bare.BindRelease(dir, pins)
		require.NoError(t, err)
		require.NotSame(t, first.assigned, second.assigned)
		// Rotating a release cannot open a second lock on this group.
		err = second.WithIdle(window, local, dev, func(Idle) error {
			t.Fatal("a replacement entered the original worker group")
			return nil
		})
		require.ErrorIs(t, err, ErrOccupied)
		check(frozen, sampleRelease())
	})
	var escaped LaunchClaim
	claim(second, func(next LaunchClaim) {
		check(next, pins)
		escaped = next
	})
	got, err := escaped.releaseFor(stoppedTree)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, got)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, second.WithIdle(ctx, local, dev, func(i Idle) error {
		locked, _, err := i.ReserveLaunch(local, dev)
		require.NoError(t, err)
		cancel()
		got, err := locked.releaseFor(stagedTree)
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, got)
		return nil
	}))
}

func TestIntegration_WorkerReleaseRoots(t *testing.T) {
	bare, _, _ := exclusiveDomain(t)
	for _, mode := range []os.FileMode{0750, 0755} {
		t.Run(mode.String(), func(t *testing.T) {
			path := t.TempDir()
			require.NoError(t, os.Chmod(path, mode))
			dir, err := os.Open(path)
			require.NoError(t, err)
			defer dir.Close()
			bound, err := bare.BindRelease(dir, sampleRelease())
			require.NoError(t, err)
			require.NotZero(t, bound)
		})
	}
	for name, flags := range map[string]int{
		"path-only":   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		"inheritable": unix.O_RDONLY | unix.O_DIRECTORY,
	} {
		t.Run(name, func(t *testing.T) {
			path := t.TempDir()
			fd, err := unix.Open(path, flags, 0)
			require.NoError(t, err)
			dir := os.NewFile(uintptr(fd), path)
			defer dir.Close()
			got, err := bare.BindRelease(dir, sampleRelease())
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, got)
		})
	}
	for _, tc := range []struct {
		name string
		mode os.FileMode
		uid  int
	}{
		{"untrusted-owner", 0755, 60001},
		{"group-writable", 0720, 0},
		{"world-writable", 0702, 0},
		{"regular", 0600, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			if tc.name == "regular" {
				path = filepath.Join(path, "file")
				require.NoError(t, os.WriteFile(path, nil, 0600))
			}
			require.NoError(t, os.Chown(path, tc.uid, 0))
			require.NoError(t, os.Chmod(path, tc.mode))
			dir, err := os.Open(path)
			require.NoError(t, err)
			defer dir.Close()
			got, err := bare.BindRelease(dir, sampleRelease())
			require.ErrorIs(t, err, errIsolation)
			require.Zero(t, got)
		})
	}
}

func TestIntegration_WorkerExportRelease(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	scope := sampleTransfer(t)
	for _, name := range []string{"bare", "rotated", "closed"} {
		t.Run(name, func(t *testing.T) {
			p := pairWorkers(t, scope)
			install := commandRelease(t, stoppedTree)
			left := newLaunchFixture(t, scope, p, stoppedTree, from, install)
			bare, err := Open(left.local, left.domain.assigned.policy)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			d := left.domain
			if name == "bare" {
				d = bare
			}
			var right *launchFixture
			var done <-chan error
			if name == "rotated" {
				to := freshTestStage(t, testutil.SetupXFSLoopback(t))
				right = newLaunchFixture(t, scope, p, stagedTree, to, commandRelease(t, stagedTree))
				done = runExportPeer(t, ctx, right)
			}
			err = d.WithIdle(ctx, left.local, left.dev, func(i Idle) error {
				claim, _, err := i.ReserveLaunch(left.local, left.dev)
				require.NoError(t, err)
				left.custody.claim = claim
				switch name {
				case "rotated":
					// The replacement has an empty directory and different
					// pins. Neither can displace the active assignment.
					wrong := releaseFixturePins(t, install)
					wrong.LoaderSHA256[0] ^= 1
					path := filepath.Clean(install.releaseDir.Name())
					require.NoError(t, os.Rename(path, filepath.Join(t.TempDir(), "original")))
					require.NoError(t, os.Mkdir(path, 0700))
					replacement, err := os.Open(path)
					require.NoError(t, err)
					defer func() { require.NoError(t, replacement.Close()) }()
					next, err := bare.BindRelease(replacement, wrong)
					require.NoError(t, err)
					require.Equal(t, d.assigned.stamp, next.assigned.stamp)
				case "closed":
					require.NoError(t, install.releaseDir.Close())
				}
				return i.WithExclusive(left.local, left.dev, func(x Exclusive) error {
					got, err := claim.SendExport(ctx, x, left.dev, p.sender, p.source, p.a, left.custody, left.source)
					if name == "rotated" {
						require.NoError(t, err)
						require.NotZero(t, got)
						left.plan = got.returnedExport.exportCommand
						return nil
					}
					require.ErrorIs(t, err, errIsolation)
					require.Zero(t, got)
					require.NoError(t, ctx.Err())
					require.Nil(t, claim.claimBinding.boundCommand)
					require.Zero(t, left.custody.checks)
					if name == "bare" {
						require.Nil(t, x.activeBorrow.birth)
						_, err := claim.CheckBorrow(x, left.local, left.dev)
						require.NoError(t, err)
					} else {
						// A closed release fails during command preparation,
						// before the child can start or receive a descriptor.
						require.NotNil(t, x.activeBorrow.birth)
						cmd := x.activeBorrow.birth.issuedCommand
						require.NotNil(t, cmd)
						require.False(t, cmd.creationSpent)
						if cmd.privateCommand != nil {
							require.Nil(t, cmd.privateCommand.Process)
						}
					}
					return nil
				})
			})
			require.NoError(t, err)
			if name == "rotated" {
				require.NoError(t, <-done)
				left.checkExit(t, true)
				right.checkExit(t, true)
			}
		})
	}
}

// Reserve the replacement while the old assignment is in use. Its
// independent handle must survive retirement of the original, and its
// own digest must control the very next launch on the same group.
func TestIntegration_WorkerReplacementRelease(t *testing.T) {
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	for _, fault := range []string{"success", "wrong sender", "wrong receiver", "retired receiver"} {
		t.Run(fault, func(t *testing.T) {
			p := pairWorkers(t, scope)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			rotate := func(f *launchFixture, bad, retired bool) {
				t.Helper()
				old := f.install
				role := f.custody.role
				next := commandRelease(t, role)
				require.NotSame(t, old.releaseDir, next.releaseDir)
				if bad {
					next.staticRelease.loaderSHA256[0] ^= 1
				}
				bare, err := Open(f.local, f.domain.assigned.policy)
				require.NoError(t, err)
				var replacement Domain
				require.NoError(t, f.domain.WithIdle(ctx, f.local, f.dev, func(i Idle) error {
					claim, stamp, err := i.ReserveLaunch(f.local, f.dev)
					require.NoError(t, err)
					replacement, err = bare.BindRelease(next.releaseDir, releaseFixturePins(t, next))
					require.NoError(t, err)
					require.Equal(t, stamp, replacement.assigned.stamp)
					pinned, err := claim.releaseFor(role)
					require.NoError(t, err)
					require.Equal(t, old, pinned)
					return nil
				}))
				require.NoError(t, old.releaseDir.Close())
				if !retired {
					f.domain, f.install = replacement, next
				}
			}
			left := newLaunchFixture(t, scope, p, stoppedTree, from, commandRelease(t, stoppedTree))
			parent, err := os.MkdirTemp(to, "receiving-")
			require.NoError(t, err)
			right := newLaunchFixture(t, scope, p, stagedTree, freshTestStage(t, parent), commandRelease(t, stagedTree))
			rotate(left, fault == "wrong sender", false)
			rotate(right, fault == "wrong receiver", fault == "retired receiver")
			if fault != "success" {
				refused := right
				if fault == "wrong sender" {
					refused = left
				}
				require.ErrorIs(t, refused.run(ctx), errIsolation)
				require.NoError(t, ctx.Err())
				require.NotNil(t, refused.plan)
				require.False(t, refused.plan.creationSpent)
				require.Nil(t, refused.custody.claim.claimBinding.boundCommand)
				require.Zero(t, refused.custody.checks)
				require.Zero(t, refused.sent)
				require.Zero(t, refused.imported)
				return
			}
			done := runExportPeer(t, ctx, right)
			require.NoError(t, left.run(ctx))
			require.NoError(t, <-done)
			left.checkExit(t, true)
			right.checkExit(t, true)
			require.NotZero(t, left.sent)
			require.NotZero(t, right.imported)
			require.NotNil(t, right.reader)
		})
	}
}
