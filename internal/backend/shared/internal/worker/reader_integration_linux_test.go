//go:build integration && amd64

package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

// Characterize the standalone reader in a bounded test domain. Only
// this fixture supplies its own expected description and launch. It
// cannot issue a supervisor comparison or change durable ownership.
func TestIntegration_WorkerStageReader(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	scope := sampleTransfer(t)
	local := scope.Source.Intent.Destination
	from := comparableFixtureIn(t, filepath.Join(fs, "source"), "930")
	observation, err := observeAnchor(t, from).observeStopped(t.Context(), scope)
	require.NoError(t, err)
	body, err := observation.encodeDescription(scope)
	require.NoError(t, err)
	image := commandRelease(t, stagedTree)
	pin, err := image.staticRelease.pinLoader(t.Context(), image.releaseDir)
	require.NoError(t, err)
	defer pin.closeLoader()
	domain, dev := commandDomain(t, local, observeAnchor(t, from))
	for _, mode := range []string{"valid", "wrong-input", "wrong-stage", "corrupt-tree", "full", "unsealed", "missing-cap", "extra-cap", "wrong-pipe", "extra-fd"} {
		t.Run(mode, func(t *testing.T) {
			dir := comparableFixtureIn(t, filepath.Join(fs, mode), "127")
			if mode == "corrupt-tree" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "var/db/x"), []byte("384"), 0600))
				normalizeTimes(t, dir)
			}
			a := observeAnchor(t, dir)
			delivery, endpoint, err := a.prepareLoan(scope, stagedTree)
			require.NoError(t, err)
			defer delivery.abandonLoan()
			defer endpoint.Close()
			expected := delivery.pendingLoan.loanExpected
			desc := sha256.Sum256(body)
			var file *os.File
			if mode == "unsealed" {
				file, err = os.CreateTemp(t.TempDir(), "unsealed")
				require.NoError(t, err)
				_, err = file.Write(body)
			} else {
				file, err = freezeDescription(body)
			}
			require.NoError(t, err)
			defer file.Close()
			out, port, err := newResultPipe()
			require.NoError(t, err)
			defer out.closeResult()
			defer port.Close()
			root, source := expected.loanDigest, desc
			switch mode {
			case "wrong-stage":
				root[0] ^= 1
			case "wrong-input":
				source[0] ^= 1
			case "full":
				size, err := unix.FcntlInt(port.Fd(), unix.F_SETPIPE_SZ, os.Getpagesize())
				require.NoError(t, err)
				require.Equal(t, os.Getpagesize(), size)
				n, err := port.Write(make([]byte, size))
				require.NoError(t, err)
				require.Equal(t, size, n)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/proc/self/fd/5", "verify", hex.EncodeToString(root[:]), hex.EncodeToString(source[:]))
			cmd.Dir = "/"
			cmd.Env = []string{"GOMAXPROCS=2"}
			cmd.ExtraFiles = []*os.File{endpoint, file, pin.executableFile, port}
			err = domain.WithIdle(ctx, local, dev, func(i Idle) error {
				cmd.SysProcAttr = &syscall.SysProcAttr{
					UseCgroupFD: true, CgroupFD: int(i.idleLease.directory.Fd()),
					Cloneflags:  unix.CLONE_NEWPID | unix.CLONE_NEWNET,
					Credential:  &syscall.Credential{Uid: image.serviceUID, Gid: image.serviceGID},
					AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN, unix.CAP_DAC_OVERRIDE, unix.CAP_FOWNER},
					Pdeathsig:   unix.SIGKILL,
				}
				// A reader with the wrong launch contract can exit before the
				// parent submits the loan. Both orders must fail without a result.
				early := true
				switch mode {
				case "missing-cap":
					cmd.SysProcAttr.AmbientCaps = []uintptr{unix.CAP_SYS_ADMIN, unix.CAP_DAC_OVERRIDE}
				case "extra-cap":
					cmd.SysProcAttr.AmbientCaps = append(cmd.SysProcAttr.AmbientCaps, unix.CAP_CHOWN)
				case "wrong-pipe":
					cmd.ExtraFiles[3] = out.resultRead
				case "extra-fd":
					cmd.ExtraFiles = append(cmd.ExtraFiles, file)
				default:
					early = false
				}
				runtime.LockOSThread()
				defer runtime.UnlockOSThread()
				require.NoError(t, cmd.Start())
				defer func() {
					if cmd.ProcessState == nil {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
				}()
				require.NoError(t, endpoint.Close())
				require.NoError(t, file.Close())
				require.NoError(t, port.Close())
				_, err := delivery.submitLoan(expected)
				if early && err != nil {
					require.ErrorIs(t, err, errRootLoan)
				} else {
					require.NoError(t, err)
				}
				wait := cmd.Wait()
				require.NoError(t, ctx.Err(), "reader relied on expiry")
				if mode == "valid" {
					require.NoError(t, wait)
				} else {
					require.Error(t, wait)
					require.Equal(t, 1, cmd.ProcessState.ExitCode())
				}
				requireEmptyAfterWait(t, func() error {
					_, err := i.Check(local, dev)
					return err
				})
				return nil
			})
			require.NoError(t, err)
			got, err := out.collectResult(expected, desc)
			if mode != "valid" {
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				return
			}
			require.NoError(t, err)
			want, err := a.observeReceived(t.Context(), scope)
			require.NoError(t, err)
			require.Equal(t, want.stageSummary.stageDigest(), got.reportedDigest)
		})
	}
}
