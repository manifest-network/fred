//go:build integration

package worker

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/testutil"
)

func testServiceProcess() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Cloneflags:  unix.CLONE_NEWPID | unix.CLONE_NEWNET,
		Credential:  &syscall.Credential{Uid: 64731, Gid: 64731},
		AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN, unix.CAP_DAC_OVERRIDE, unix.CAP_CHOWN, unix.CAP_FOWNER, unix.CAP_FSETID},
	}
}

func TestIntegration_WorkerCredentialBoundary(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	// A Go test binary may live under a root-only build directory.
	exe, err := os.Open("/proc/self/exe")
	require.NoError(t, err)
	defer exe.Close()
	for _, tc := range []struct {
		name string
		side treeSide
	}{
		{"sender", stoppedTree}, {"receiver", stagedTree}, {"root", stagedTree},
		{"extra group", stoppedTree}, {"duplicate group", stoppedTree}, {"extra capability", stoppedTree}, {"incomplete", stagedTree},
		{"lost ambient right", stoppedTree},
		{"wrong fsuid", stoppedTree}, {"wrong fsgid", stoppedTree},
		{"saved uid", stoppedTree}, {"saved gid", stoppedTree},
		{"pipes sender", stoppedTree}, {"pipes receiver", stagedTree},
		{"pipes occupied", stagedTree}, {"pipes occupied output", stagedTree},
		{"pipes same", stoppedTree}, {"pipes swapped", stagedTree},
		{"pipes fifo", stagedTree}, {"pipes readwrite", stoppedTree}, {"pipes diagnostic", stoppedTree},
		{"pipes readwrite diagnostic", stagedTree},
		{"pipes file", stoppedTree}, {"pipes nonblock", stagedTree}, {"pipes packet", stoppedTree},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(fs, tc.name)
			require.NoError(t, os.Mkdir(dir, 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, volumetree.ProjectMarker), []byte("62"), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "object"), []byte("original"), 0600))
			a := observeAnchor(t, dir)
			loan, endpoint, err := a.prepareLoan(sampleTransfer(t), tc.side)
			require.NoError(t, err)
			defer loan.abandonLoan()
			defer endpoint.Close()
			want := loan.pendingLoan.loanExpected
			image, err := os.Open(testRuntimeRoot(t))
			require.NoError(t, err)
			defer image.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "/proc/self/fd/5", "-test.run=^TestWorkerCredentialChild$", "-test.v")
			cmd.ExtraFiles = []*os.File{endpoint, image, exe}
			cmd.SysProcAttr = testServiceProcess()
			switch tc.name {
			case "root":
				cmd.SysProcAttr.Credential = nil
				cmd.SysProcAttr.AmbientCaps = nil
			case "extra group":
				cmd.SysProcAttr.Credential.Groups = []uint32{0}
			case "duplicate group":
				cmd.SysProcAttr.Credential.Groups = []uint32{cmd.SysProcAttr.Credential.Gid}
			case "wrong fsuid", "saved uid":
				cmd.SysProcAttr.AmbientCaps = append(cmd.SysProcAttr.AmbientCaps, unix.CAP_SETUID)
			case "wrong fsgid", "saved gid":
				cmd.SysProcAttr.AmbientCaps = append(cmd.SysProcAttr.AmbientCaps, unix.CAP_SETGID)
			case "extra capability":
				cmd.SysProcAttr.AmbientCaps = append(cmd.SysProcAttr.AmbientCaps, unix.CAP_KILL)
			case "incomplete":
				cmd.SysProcAttr.AmbientCaps = []uintptr{unix.CAP_DAC_OVERRIDE, unix.CAP_SYS_ADMIN}
			}
			cmd.Env = []string{"FRED_CREDENTIAL_TEST=" + tc.name,
				"FRED_CREDENTIAL_ROLE=" + strconv.Itoa(int(want.loanRole)),
				"FRED_CREDENTIAL_EXPECT=" + hex.EncodeToString(want.loanDigest[:]), "GORACE=atexit_sleep_ms=0"}
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			streams := strings.HasPrefix(tc.name, "pipes ")
			if streams {
				cmd.Args = cmd.Args[:2]
				cmd.ExtraFiles = append(cmd.ExtraFiles, exe)
				cmd.Stderr = nil
				if tc.name == "pipes readwrite diagnostic" {
					rw, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
					require.NoError(t, err)
					defer rw.Close()
					cmd.Stderr = rw
				}
				if tc.name == "pipes diagnostic" {
					// Use a distinct pipe. Instrumented test binaries may
					// also write coverage diagnostics on exit.
					cmd.Stderr = new(bytes.Buffer)
				}
				cmd.Stdin = strings.NewReader("x")
				if tc.name == "pipes fifo" || tc.name == "pipes readwrite" {
					path := filepath.Join(fs, tc.name+"-named")
					require.NoError(t, unix.Mkfifo(path, 0o600))
					mode := unix.O_RDONLY
					if tc.name == "pipes readwrite" {
						mode = unix.O_RDWR
					}
					fd, err := unix.Open(path, mode|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
					require.NoError(t, err)
					require.NoError(t, unix.SetNonblock(fd, false))
					fifo := os.NewFile(uintptr(fd), path)
					defer fifo.Close()
					cmd.Stdin = fifo
				}
				if tc.name == "pipes file" {
					cmd.Stdin = exe
				}
			}
			require.NoError(t, cmd.Start())
			require.NoError(t, endpoint.Close())
			if _, err := loan.submitLoan(want); err != nil {
				cancel()
				_ = cmd.Wait()
				t.Fatalf("failed to deliver root: %v, %s", err, output.String())
			}
			err = cmd.Wait()
			require.NoError(t, err, "%s", output.String())
			if streams {
				if tc.name == "pipes sender" || tc.name == "pipes receiver" {
					require.Equal(t, "sealed", output.String())
				} else {
					require.Equal(t, "refused", output.String())
				}
			} else {
				require.Contains(t, output.String(), "--- PASS: TestWorkerCredentialChild ")
			}
			body, err := os.ReadFile(filepath.Join(dir, "object"))
			require.NoError(t, err)
			require.Equal(t, "original", string(body))
			var st unix.Stat_t
			require.NoError(t, unix.Stat(filepath.Join(dir, "object"), &st))
			if tc.name == "receiver" {
				require.EqualValues(t, 5213, st.Uid)
				require.EqualValues(t, 5214, st.Gid)
			} else {
				require.Zero(t, st.Uid)
				require.Zero(t, st.Gid)
			}
		})
	}
}

func TestWorkerCredentialChild(t *testing.T) {
	scenario := os.Getenv("FRED_CREDENTIAL_TEST")
	if scenario == "" {
		return
	}
	space, err := enterLoaderSpace()
	require.NoError(t, err)
	require.NoError(t, unix.Close(5))
	digest, err := hex.DecodeString(os.Getenv("FRED_CREDENTIAL_EXPECT"))
	require.NoError(t, err)
	role, err := strconv.ParseUint(os.Getenv("FRED_CREDENTIAL_ROLE"), 10, 8)
	require.NoError(t, err)
	expect := rootExpectation{loanRole: treeSide(role), loanDigest: [32]byte(digest)}
	image := mockRuntime(t, space, expect.loanRole)
	v, err := space.acceptVolume(image, os.NewFile(3, "loan"), expect, time.Now().Add(10*time.Second))
	require.NoError(t, err)
	space.loaderThread.inspectionResult.Store(&inspectedVolume{forMount: v})
	view, err := space.mountVolume(image, inspectedVolume{forMount: v})
	require.NoError(t, err)
	require.NoError(t, image.imageRoot.Close())
	require.NoError(t, v.loaderAnchor.volume.Close())
	switch scenario {
	case "wrong fsuid", "wrong fsgid", "saved uid", "saved gid":
		// Alter only the proposed credential in this disposable child.
		// Remove the test-only right before evaluating the bootstrap.
		const foreign = 64111
		switch scenario {
		case "wrong fsuid":
			_, err = unix.SetfsuidRetUid(foreign)
		case "wrong fsgid":
			_, err = unix.SetfsgidRetGid(foreign)
		case "saved uid":
			err = unix.Setresuid(-1, -1, foreign)
		case "saved gid":
			err = unix.Setresgid(-1, -1, foreign)
		}
		require.NoError(t, err)
		header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		expected := capabilitySets{{Permitted: loaderRights, Effective: loaderRights, Inheritable: loaderRights}}
		require.NoError(t, unix.Capset(&header, &expected[0]))
		actual, err := callingRights()
		require.NoError(t, err)
		require.True(t, actual.bootstrapFor(stoppedTree))
		if scenario == "wrong fsuid" || scenario == "wrong fsgid" {
			require.True(t, serviceCredential())
			require.False(t, matchingFilesystemIDs())
		} else {
			require.False(t, serviceCredential())
			require.True(t, matchingFilesystemIDs())
		}
	}
	if scenario == "lost ambient right" {
		require.NoError(t, unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_LOWER, unix.CAP_DAC_OVERRIDE, 0, 0))
	}
	// The original goroutine remains pinned to the loader thread. An
	// attempt from another thread must not spend the single reduction.
	rejected := make(chan error, 1)
	go func() {
		_, refusal := view.reducePrivileges()
		rejected <- refusal
	}()
	require.ErrorIs(t, <-rejected, errIsolation)
	require.False(t, view.viewThread.reductionSpent.Load())
	lockBefore, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	require.NoError(t, err)
	before, err := callingRights()
	require.NoError(t, err)
	reduced, err := view.reducePrivileges()
	_, replay := view.reducePrivileges()
	require.ErrorIs(t, replay, errIsolation)
	require.True(t, view.viewThread.reductionSpent.Load())
	after, readErr := callingRights()
	require.NoError(t, readErr)
	if strings.HasPrefix(scenario, "pipes ") {
		require.NoError(t, err)
		checkSealedStreams(t, scenario, reduced)
		os.Exit(0)
	}
	if scenario != "sender" && scenario != "receiver" {
		require.ErrorIs(t, err, errIsolation)
		require.Zero(t, reduced)
		require.Equal(t, before, after)
		lockAfter, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
		require.NoError(t, err)
		require.Equal(t, lockBefore, lockAfter)
		require.False(t, view.viewThread.rightsReduced.Load())
		if scenario == "wrong fsuid" || scenario == "wrong fsgid" {
			// Matching syscall readback alone cannot repair failed reduction.
			header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
			lower := capabilitySets{{Permitted: exportRights, Effective: exportRights, Inheritable: exportRights}}
			require.NoError(t, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))
			require.NoError(t, unix.Capset(&header, &lower[0]))
			require.True(t, view.viewThread.readReducedRights())
			require.False(t, view.viewThread.restrictedRights())
		}
		return
	}
	require.NoError(t, err)
	require.Same(t, space.loaderThread, reduced.reducedThread)
	require.True(t, reduced.reducedThread.restrictedRights())
	body, err := os.ReadFile("/volume/object")
	require.NoError(t, err)
	require.Equal(t, "original", string(body))
	var want uint32 = 1 << unix.CAP_DAC_OVERRIDE
	if scenario == "receiver" {
		want |= 1<<unix.CAP_CHOWN | 1<<unix.CAP_FOWNER | 1<<unix.CAP_FSETID
		require.NoError(t, os.Chown("/volume/object", 5213, 5214))
		require.NoError(t, os.Chmod("/volume/object", 0640))
	} else {
		require.ErrorIs(t, os.WriteFile("/volume/object", nil, 0600), unix.EROFS)
	}
	require.Equal(t, capabilitySets{{Effective: want, Permitted: want, Inheritable: want}}, after)
	admin, err := unix.PrctlRetInt(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_IS_SET, unix.CAP_SYS_ADMIN, 0, 0)
	require.NoError(t, err)
	require.Zero(t, admin)
	require.ErrorIs(t, unix.Unshare(unix.CLONE_NEWNS), unix.EPERM)
}
