//go:build integration && amd64

package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/testutil"
)

// Keep the exact same static binary and vary a single property of
// the descriptor passed to the reader. Close the writer before exec.
func alteredReaderImage(t *testing.T, src *os.File, mode string) *os.File {
	t.Helper()
	fd := int(src.Fd())
	flags := unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK | unix.O_NOATIME
	if mode == "image-flags" {
		flags &^= unix.O_NOATIME
	} else {
		image, seals, err := loaderMemory()
		require.NoError(t, err)
		defer image.Close()
		size := fileStat(t, src).Size
		_, err = io.CopyN(image, io.NewSectionReader(src, 0, size), size)
		require.NoError(t, err)
		permissions := os.FileMode(0555)
		if mode == "image-mode" {
			permissions = 0511
		}
		require.NoError(t, image.Chmod(permissions))
		if mode != "image-seals" {
			_, err = unix.FcntlInt(image.Fd(), unix.F_ADD_SEALS, loaderByteSeals|seals)
			require.NoError(t, err)
		}
		fd = int(image.Fd())
	}
	read, err := unix.Open("/proc/self/fd/"+strconv.Itoa(fd), flags, 0)
	require.NoError(t, err)
	f := os.NewFile(uintptr(read), "test reader image")
	t.Cleanup(func() { _ = f.Close() })
	return f
}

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
	original, err := observation.encodeDescription(scope)
	require.NoError(t, err)
	image := commandRelease(t, stagedTree)
	pin, err := image.staticRelease.pinLoader(t.Context(), image.releaseDir)
	require.NoError(t, err)
	defer pin.closeLoader()
	domain, dev := commandDomain(t, local, observeAnchor(t, from))
	for _, mode := range []string{
		"recheck-sparse", "recheck-parent-claim", "recheck-valid", "recheck-claim", "recheck-root", "recheck-marker", "recheck-digest",
		"recheck-transfer", "recheck-delivery", "recheck-in-verify", "recheck-modified", "recheck-unsealed",
		"valid", "wrong-input", "wrong-stage", "corrupt-tree", "full", "unsealed", "missing-cap", "extra-cap", "wrong-pipe", "extra-fd",
		"other-fs", "source-loan", "writable-stdin", "image-flags", "image-inode", "image-mode", "image-seals",
	} {
		t.Run(mode, func(t *testing.T) {
			body := original
			var dir string
			if mode == "other-fs" {
				// Old tmpfs kernels can lack user.* attributes. Describe a
				// matching simpler tree so the filesystem is the only mismatch.
				mount := t.TempDir()
				require.NoError(t, unix.Mount("tmpfs", mount, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "size=1m"))
				t.Cleanup(func() { require.NoError(t, unix.Unmount(mount, 0)) })
				dir = treeFixtureIn(t, filepath.Join(mount, "tree"))
				obs, err := observeAnchor(t, dir).observeStopped(t.Context(), scope)
				require.NoError(t, err)
				body, err = obs.encodeDescription(scope)
				require.NoError(t, err)
			} else {
				dir = comparableFixtureIn(t, filepath.Join(fs, mode), "127")
			}
			if mode == "corrupt-tree" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "var/db/x"), []byte("384"), 0600))
				normalizeTimes(t, dir)
			}
			a := observeAnchor(t, dir)
			readerRole := "verify"
			if strings.HasPrefix(mode, "recheck-") {
				readerRole = "recheck"
				// Make an independent observation before passing any descriptor.
				// The fresh loan in recheck-modified describes the later tree.
				obs, err := a.observeReceived(t.Context(), scope)
				require.NoError(t, err)
				v := recheckInput{recheckClaim: sha256.Sum256([]byte("claimed by this supervisor")),
					recheckRoot: a.root.Ino, recheckMarker: a.marker.Ino, recheckTree: obs.stageSummary.stageDigest()}
				transfer := scope
				switch mode {
				case "recheck-in-verify":
					readerRole = "verify"
				case "recheck-transfer":
					transfer.Epoch++
				case "recheck-digest":
					v.recheckTree[0] ^= 1
				case "recheck-root":
					v.recheckRoot += 1000000
				case "recheck-marker":
					v.recheckMarker += 1000000
				case "recheck-sparse":
					// Allocate the hole without changing logical bytes.
					require.NoError(t, os.WriteFile(filepath.Join(dir, "data/sparse"), make([]byte, 1<<20), 0600))
					normalizeTimes(t, dir)
					a = observeAnchor(t, dir)
					changed, err := a.observeReceived(t.Context(), scope)
					require.NoError(t, err)
					require.Equal(t, obs.stageSummary.digest, changed.stageSummary.digest)
					require.NotEqual(t, obs.stageSummary.stageDigest(), changed.stageSummary.stageDigest())
				case "recheck-modified":
					require.NoError(t, os.WriteFile(filepath.Join(dir, "var/db/x"), []byte("384"), 0600))
					normalizeTimes(t, dir)
					a = observeAnchor(t, dir)
				}
				if mode != "recheck-delivery" {
					body, err = v.encodeRecheck(transfer)
					require.NoError(t, err)
				}
			}
			role := stagedTree
			if mode == "source-loan" {
				role = stoppedTree
			}
			delivery, endpoint, err := a.prepareLoan(scope, role)
			require.NoError(t, err)
			defer delivery.abandonLoan()
			defer endpoint.Close()
			expected := delivery.pendingLoan.loanExpected
			desc := sha256.Sum256(body)
			var file *os.File
			if mode == "unsealed" || mode == "recheck-unsealed" {
				file, err = os.CreateTemp(t.TempDir(), "unsealed")
				require.NoError(t, err)
				_, err = file.Write(body)
				require.NoError(t, err)
				_, err = file.Seek(0, io.SeekStart)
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
			case "recheck-claim":
				// A new checkpoint for the same tree cannot substitute for
				// the exact one committed to by this command.
				other := slices.Clone(body)
				other[len(recheckVersion)+sha256.Size] ^= 1
				source = sha256.Sum256(other)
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
			cmd := exec.CommandContext(ctx, "/proc/self/fd/5", readerRole, hex.EncodeToString(root[:]), hex.EncodeToString(source[:]))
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
				case "writable-stdin":
					in, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
					require.NoError(t, err)
					defer in.Close()
					cmd.Stdin = in
				case "image-flags", "image-mode", "image-seals", "image-inode":
					cmd.ExtraFiles[2] = alteredReaderImage(t, pin.executableFile, mode)
					if mode == "image-inode" {
						// Execute the original via a close-on-exec reference.
						// Leave argv[0] unchanged and a valid second pin in slot 5.
						fd, err := unix.FcntlInt(pin.executableFile.Fd(), unix.F_DUPFD_CLOEXEC, 32)
						require.NoError(t, err)
						defer unix.Close(fd)
						cmd.Path = "/proc/self/fd/" + strconv.Itoa(fd)
					}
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
				if mode == "valid" || mode == "recheck-valid" || mode == "recheck-parent-claim" {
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
			var got [sha256.Size]byte
			if readerRole == "verify" {
				var paired readerResult
				paired, err = out.collectResult(expected, desc)
				got = paired.reportedDigest
			} else {
				if mode == "recheck-parent-claim" {
					// The child successfully checked the original row. The
					// supervisor is now expecting another valid checkpoint.
					body[len(recheckVersion)+sha256.Size] ^= 1
					desc = sha256.Sum256(body)
				}
				var localResult recheckResult
				localResult, err = out.collectRecheck(expected, desc)
				got = localResult.recordedDigest
			}
			if mode != "valid" && mode != "recheck-valid" {
				require.ErrorIs(t, err, errRootLoan)
				require.Zero(t, got)
				return
			}
			require.NoError(t, err)
			want, err := a.observeReceived(t.Context(), scope)
			require.NoError(t, err)
			require.Equal(t, want.stageSummary.stageDigest(), got)
		})
	}
}
