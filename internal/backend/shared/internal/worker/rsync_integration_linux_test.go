//go:build integration && amd64

package worker

import (
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Copy the trusted test runner's rsync and only its ELF dependencies.
// Resolve no executable, library or path from the volume. Production
// provisioning must independently qualify an immutable runtime.
func rsyncTestImage(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	copyFile := func(source, target string) {
		t.Helper()
		require.True(t, filepath.IsLocal(target))
		dst := filepath.Join(dir, filepath.Base(target))
		body, err := os.ReadFile(source)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(dst, body, 0555))
	}
	path, err := exec.LookPath("rsync")
	require.NoError(t, err)
	copyFile(path, "rsync")
	bridge := testutil.BuildRsyncBridge(t)
	copyFile(bridge, "bridge")
	const loader = "lib64/ld-linux-x86-64.so.2"
	copyFile("/"+loader, loader)
	pending := []string{path, bridge, "/" + loader}
	included := map[string]bool{filepath.Base(loader): true}
	for len(pending) > 0 {
		sourceFile := pending[0]
		file, err := elf.Open(sourceFile)
		require.NoError(t, err)
		pending = pending[1:]
		// Qualify only the fixture's fixed system library layout. Reject
		// custom interpreter and library search paths instead of silently
		// substituting different libraries in the confined tree.
		for _, p := range file.Progs {
			// libc can itself be executable, but we only load it as a DSO.
			if (sourceFile == path || sourceFile == bridge) && p.Type == elf.PT_INTERP {
				interp, err := io.ReadAll(io.LimitReader(p.Open(), 256))
				require.NoError(t, err)
				require.Equal(t, "/"+loader+"\x00", string(interp))
			}
		}
		for _, tag := range []elf.DynTag{elf.DT_RPATH, elf.DT_RUNPATH} {
			paths, err := file.DynString(tag)
			require.NoError(t, err)
			require.Empty(t, paths)
		}
		libs, err := file.ImportedLibraries()
		require.NoError(t, err)
		require.NoError(t, file.Close())
		for _, lib := range libs {
			if included[lib] {
				continue
			}
			require.True(t, filepath.IsLocal(lib))
			require.Equal(t, filepath.Base(lib), lib)
			for _, prefix := range []string{"usr/lib/x86_64-linux-gnu", "lib/x86_64-linux-gnu", "usr/lib", "lib", "lib64"} {
				target := filepath.Join(prefix, lib)
				source := "/" + target
				if info, err := os.Stat(source); err == nil && info.Mode().IsRegular() {
					copyFile(source, target)
					included[lib] = true
					pending = append(pending, source)
					break
				}
			}
			require.True(t, included[lib], "missing test dependency %q", lib)
		}
	}
	return dir
}

// The trusted test parent qualifies the fixture independently of the
// child's copier. This is never a production trust-on-first-use path.
func testRuntimeDigest(t *testing.T, image string, role treeSide, suffix string) string {
	t.Helper()
	var host unix.Utsname
	require.NoError(t, unix.Uname(&host))
	h := sha256.New()
	_, _ = h.Write([]byte("fred/rsync-runtime/v1\x00"))
	number := func(n int) { _, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(n))) }
	field := func(p []byte) { number(len(p)); _, _ = h.Write(p) }
	field([]byte("amd64"))
	field([]byte(unix.ByteSliceToString(host.Release[:]) + suffix))
	number(int(role))
	list, err := os.ReadDir(image)
	require.NoError(t, err)
	number(len(list))
	for _, entry := range list {
		field([]byte(entry.Name()))
		data, err := os.ReadFile(filepath.Join(image, entry.Name()))
		require.NoError(t, err)
		field(data)
	}
	return hex.EncodeToString(h.Sum(nil))
}

type testLoaderRun struct {
	*exec.Cmd
	report    reportInbox
	submitted submittedRoot
}

// The two test loaders live in separate PID, network and mount namespaces.
// Cross the two pipes directly to isolate the rsync executable boundary.
// The stream package exercises the independent TLS and accounting paths.
type loaderFixture struct {
	binary string // Empty selects the test process with extra phase assertions.
	fault  string
	spent  bool
}

// The service cannot traverse the root-only test build directory. Give
// it a separate executable path for the wrong-inode case without adding
// a seventh descriptor that would also fail the inherited-slot check.
func accessibleTestLoader(t *testing.T, exe *os.File) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fred-loader-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	path := filepath.Join(dir, "loader")
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	require.NoError(t, err)
	_, copied := io.Copy(out, exe)
	require.NoError(t, out.Close())
	require.NoError(t, copied)
	require.NoError(t, os.Chmod(path, 0555))
	require.NoError(t, os.Chmod(dir, 0711))
	return path
}

func (f loaderFixture) startRsyncTestLoader(t *testing.T, ctx context.Context, image string, anchor treeAnchor, scope migration.Transfer, role treeSide, input, output *os.File) testLoaderRun {
	t.Helper()
	loan, endpoint, err := anchor.prepareLoan(scope, role)
	require.NoError(t, err)
	defer loan.abandonLoan()
	defer endpoint.Close()
	want := loan.pendingLoan.loanExpected
	root, err := os.Open(image)
	require.NoError(t, err)
	defer root.Close()
	var exe *os.File
	if f.binary == "" {
		exe, err = os.Open("/proc/self/exe")
		require.NoError(t, err)
		defer exe.Close()
	} else {
		pinned := pinTestExecutable(t, f.binary)
		defer pinned.closeLoader()
		exe = pinned.executableFile
	}
	digest := hex.EncodeToString(want.loanDigest[:])
	target := testRuntimeDigest(t, image, role, "")
	cmd := exec.CommandContext(ctx, "/proc/self/fd/5", "-test.run=^TestRsyncLoaderChild$")
	cmd.Env = []string{"FRED_TEST_LOAN=" + digest, "FRED_TEST_SIDE=" + strconv.Itoa(int(role)), "FRED_TEST_IMAGE=" + target, "GORACE=atexit_sleep_ms=0"}
	if f.binary != "" {
		side := "export"
		if role == stagedTree {
			side = "import"
		}
		cmd.Args = []string{cmd.Path, side, digest, target}
		cmd.Env = []string{"GOMAXPROCS=2"}
	} else if f.spent {
		cmd.Env = append(cmd.Env, "FRED_TEST_SPENT=yes")
	}
	cmd.Stdin, cmd.Stdout = input, output
	cmd.ExtraFiles = []*os.File{endpoint, root, exe}
	var inbox reportInbox
	if role == stoppedTree {
		var port *os.File
		inbox, port, err = loan.prepareReport(cmd)
		require.NoError(t, err)
		defer port.Close()
		t.Cleanup(inbox.abandonReport)
		cmd.ExtraFiles = append(cmd.ExtraFiles, port)
	}
	cmd.SysProcAttr = testServiceProcess()
	switch f.fault {
	case "":
	case "bad-commitment":
		cmd.Args[2] = target
	case "bad-image":
		cmd.Args[3] = digest
	case "bad-env":
		cmd.Env = append(cmd.Env, "LC_ALL=C")
	case "missing-report":
		cmd.ExtraFiles = cmd.ExtraFiles[:3]
	case "wrong-role", "wrong-loan-role":
		cmd.Args[1] = "import"
		if f.fault == "wrong-loan-role" {
			// Admit the import runtime. Only the committed export loan is foreign.
			cmd.Args[3] = testRuntimeDigest(t, image, stagedTree, "")
		}
		cmd.ExtraFiles = cmd.ExtraFiles[:3]
	case "import-report":
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
		require.NoError(t, err)
		defer unix.Close(fds[0])
		port := os.NewFile(uintptr(fds[1]), "unexpected report")
		defer port.Close()
		cmd.ExtraFiles = append(cmd.ExtraFiles, port)
	case "extra-fd":
		cmd.ExtraFiles = append(cmd.ExtraFiles, root)
	case "wrong-executable":
		other, err := os.Open("/proc/self/exe")
		require.NoError(t, err)
		defer other.Close()
		cmd.ExtraFiles[2] = other
		cmd.Path = accessibleTestLoader(t, exe)
	case "wrong-report":
		cmd.ExtraFiles[3] = endpoint
	case "no-pid-namespace":
		cmd.SysProcAttr.Cloneflags = unix.CLONE_NEWNET
	case "root":
		cmd.SysProcAttr.Credential = nil
	default:
		t.Fatal("unknown loader fixture")
	}
	var sent submittedRoot
	if f.fault != "" {
		// Put a real loan behind even the earliest refusal. The child can
		// exit before Start returns to the fixture in these cases.
		sent, err = loan.submitLoan(want)
		require.NoError(t, err)
	}
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	require.NoError(t, input.Close())
	require.NoError(t, output.Close())
	if f.fault == "" {
		sent, err = loan.submitLoan(want)
		require.NoError(t, err)
	}
	return testLoaderRun{cmd, inbox, sent}
}

func TestIntegration_ConfinedRsync(t *testing.T) {
	t.Run("phase-checks", func(t *testing.T) { loaderFixture{}.transfer(t) })
	t.Run("command", func(t *testing.T) { loaderFixture{binary: testutil.BuildRsyncLoader(t)}.transfer(t) })
}

func (f loaderFixture) transfer(t *testing.T) {
	t.Helper()
	image := rsyncTestImage(t)
	from := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "931")
	to := filepath.Join(testutil.SetupXFSLoopback(t), "stage")
	require.NoError(t, os.Mkdir(to, 0700))
	marker := filepath.Join(to, ".fred-project-id")
	require.NoError(t, os.WriteFile(marker, []byte("127"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(from, "_wp"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(from, "_wp", "ephemeral"), []byte("private"), 0600))
	require.NoError(t, os.Chown(filepath.Join(from, "data", "alias"), 19532, 19533))
	require.NoError(t, unix.Setxattr(filepath.Join(from, "data", "alias"), "system.posix_acl_access", fixtureACL(4), 0))
	require.NoError(t, os.Chown(filepath.Join(from, "var", "db"), 19532, 19533))
	require.NoError(t, os.Chmod(filepath.Join(from, "var", "db"), os.ModeSetgid|0750))
	normalizeTimes(t, from)
	scope := sampleTransfer(t)
	source := observeAnchor(t, from)
	stopped, err := source.observeStopped(t.Context(), scope)
	require.NoError(t, err)

	clientIn, serverOut, err := os.Pipe()
	require.NoError(t, err)
	defer clientIn.Close()
	defer serverOut.Close()
	serverIn, clientOut, err := os.Pipe()
	require.NoError(t, err)
	defer serverIn.Close()
	defer clientOut.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	server := f.startRsyncTestLoader(t, ctx, image, source, scope, stoppedTree, serverIn, serverOut)
	client := f.startRsyncTestLoader(t, ctx, image, observeAnchor(t, to), scope, stagedTree, clientIn, clientOut)
	sendErr, receiveErr := server.Wait(), client.Wait()
	require.NoError(t, ctx.Err())
	require.NoError(t, sendErr, "receiver %v", receiveErr)
	require.NoError(t, receiveErr)

	received, err := server.report.collectReport(server.Cmd, server.submitted, scope)
	require.NoError(t, err)
	runDescription, err := stopped.encodeDescription(scope)
	require.NoError(t, err)
	require.Equal(t, runDescription, received)
	require.Zero(t, client.report)
	data, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "127", string(data))
	require.NoDirExists(t, filepath.Join(to, "_wp"))
	require.DirExists(t, filepath.Join(to, "data", "_wp"))
	require.FileExists(t, filepath.Join(to, "data", ".fred-project-id"))
	compared, err := observeAnchor(t, to).compareReceived(t.Context(), scope, stopped)
	require.NoError(t, err)
	_, err = compared.Facts(scope)
	require.NoError(t, err)
}

func TestIntegration_ConfinedRsyncInvalidBinary(t *testing.T) {
	// Both entries deliberately fail exec. Never fall back to the host.
	dirImage := t.TempDir()
	for _, name := range []string{"rsync", "bridge", "ld-linux-x86-64.so.2", "libc.so.6"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirImage, name), []byte("invalid"), 0600))
	}
	checkRefusedExec(t, dirImage, false)
}

func TestIntegration_ConfinedRsyncSpent(t *testing.T) {
	checkRefusedExec(t, rsyncTestImage(t), true)
}

func checkRefusedExec(t *testing.T, image string, spent bool) {
	t.Helper()
	dir := comparableFixtureIn(t, filepath.Join(testutil.SetupXFSLoopback(t), "source"), "932")
	input, write, err := os.Pipe()
	require.NoError(t, err)
	defer input.Close()
	defer write.Close()
	read, output, err := os.Pipe()
	require.NoError(t, err)
	defer read.Close()
	defer output.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := loaderFixture{spent: spent}.startRsyncTestLoader(t, ctx, image, observeAnchor(t, dir), sampleTransfer(t), stoppedTree, input, output)
	require.NoError(t, write.Close())
	var exit *exec.ExitError
	require.ErrorAs(t, cmd.Wait(), &exit)
	require.Equal(t, 98, exit.ExitCode())
	_, err = cmd.report.collectReport(cmd.Cmd, cmd.submitted, cmd.submitted.submittedLoan.loanPacket.Scope)
	require.ErrorIs(t, err, errRootLoan)
	body, err := io.ReadAll(read)
	require.NoError(t, err)
	require.Empty(t, body)
}

func reportPortClosed(port *os.File) bool {
	if port == nil {
		return true
	}
	_, err := port.Stat()
	return errors.Is(err, os.ErrClosed)
}

// No testing output may become protocol data. On a setup error or
// returned exec, terminate the disposable child immediately.
func TestRsyncLoaderChild(t *testing.T) {
	want := os.Getenv("FRED_TEST_LOAN")
	if want == "" {
		return
	}
	digest, err := hex.DecodeString(want)
	if err != nil || len(digest) != 32 {
		os.Exit(90)
	}
	role, err := strconv.ParseUint(os.Getenv("FRED_TEST_SIDE"), 10, 8)
	if err != nil {
		os.Exit(91)
	}
	space, err := enterLoaderSpace()
	if err != nil || unix.Close(5) != nil {
		os.Exit(92)
	}
	expect := rootExpectation{loanRole: treeSide(role), loanDigest: [32]byte(digest)}
	id, err := hex.DecodeString(os.Getenv("FRED_TEST_IMAGE"))
	if err != nil || len(id) != 32 {
		os.Exit(100)
	}
	bundle := os.NewFile(4, "bundle")
	target := runtimeTarget{imageRole: expect.loanRole, imageDigest: [32]byte(id)}
	image, err := space.buildRuntime(bundle, target)
	if err != nil {
		os.Exit(101)
	}
	if _, err = space.buildRuntime(bundle, target); err != errIsolation || bundle.Close() != nil {
		os.Exit(102)
	}
	v, err := space.acceptVolume(image, os.NewFile(3, "loan"), expect, time.Now().Add(15*time.Second))
	if err != nil {
		os.Exit(93)
	}
	var port, retry *os.File
	if expect.loanRole == stoppedTree {
		fd, dupErr := unix.FcntlInt(6, unix.F_DUPFD_CLOEXEC, 7)
		if dupErr != nil {
			os.Exit(107)
		}
		port = os.NewFile(6, "source report")
		retry = os.NewFile(uintptr(fd), "second report attempt")
	}
	if _, err = space.mountVolume(image, inspectedVolume{}); err != errIsolation || space.loaderThread.viewSpent.Load() {
		os.Exit(103)
	}
	checked, err := space.inspectVolume(t.Context(), image, v, port)
	proof := space.loaderThread.inspectionResult.Load()
	if proof == nil || *proof != checked || !reportPortClosed(port) {
		os.Exit(108)
	}
	if _, retryErr := space.inspectVolume(t.Context(), image, v, retry); retryErr != errIsolation ||
		!reportPortClosed(retry) || proof != space.loaderThread.inspectionResult.Load() {
		os.Exit(106)
	}
	if err != nil {
		if _, mountErr := space.mountVolume(image, inspectedVolume{forMount: v}); mountErr != errIsolation ||
			space.loaderThread.viewSpent.Load() || checked.forMount.acceptedRoot != nil {
			os.Exit(104)
		}
		os.Exit(105)
	}
	view, err := space.mountVolume(image, checked)
	if err != nil || image.imageRoot.Close() != nil || v.loaderAnchor.volume.Close() != nil {
		os.Exit(94)
	}
	reduced, err := view.reducePrivileges()
	if err != nil {
		os.Exit(95)
	}
	sealed, err := reduced.sealStreams()
	if err != nil {
		os.Exit(96)
	}
	filtered, err := sealed.restrictSyscalls()
	if err != nil {
		os.Exit(97)
	}
	if os.Getenv("FRED_TEST_SPENT") == "yes" {
		// This runtime contains rsync. Off-thread use must fail before
		// spending the view. A spent view must never reach exec.
		offThread := make(chan error, 1)
		go func() { offThread <- filtered.execRsync() }()
		if <-offThread != errIsolation || filtered.filteredStreams.sealedThread.execSpent.Load() {
			os.Exit(100)
		}
		filtered.filteredStreams.sealedThread.execSpent.Store(true)
	}
	if filtered.execRsync() == errIsolation && filtered.filteredStreams.sealedThread.execSpent.Load() &&
		filtered.execRsync() == errIsolation {
		os.Exit(98)
	}
	os.Exit(99)
}

func TestIntegration_ConfinedRsyncInspectionRefusals(t *testing.T) {
	fs := testutil.SetupXFSLoopback(t)
	image := rsyncTestImage(t)
	for _, scenario := range []string{"foreign-link", "special", "dirty-stage", "non-xfs"} {
		t.Run(scenario, func(t *testing.T) {
			role := stoppedTree
			dir := filepath.Join(fs, scenario)
			if scenario == "dirty-stage" {
				role = stagedTree
				require.NoError(t, os.Mkdir(dir, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, ".fred-project-id"), []byte("17"), 0600))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "leftover"), []byte("keep"), 0600))
			} else {
				if scenario == "non-xfs" {
					dir = nonXFSFixture(t)
				}
				treeFixtureIn(t, dir)
				switch scenario {
				case "foreign-link":
					require.NoError(t, os.Link(filepath.Join(dir, "var/db/x"), filepath.Join(fs, "foreign")))
				case "special":
					require.NoError(t, unix.Mkfifo(filepath.Join(dir, "data/fifo"), 0600))
				}
			}
			a := observeAnchor(t, dir)
			_, err := a.volume.Readdirnames(-1)
			require.NoError(t, err)
			input, write, err := os.Pipe()
			require.NoError(t, err)
			defer input.Close()
			defer write.Close()
			read, output, err := os.Pipe()
			require.NoError(t, err)
			defer read.Close()
			defer output.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := loaderFixture{}.startRsyncTestLoader(t, ctx, image, a, sampleTransfer(t), role, input, output)
			require.NoError(t, write.Close())
			var exit *exec.ExitError
			require.ErrorAs(t, cmd.Wait(), &exit)
			require.Equal(t, 105, exit.ExitCode())
			body, err := io.ReadAll(read)
			require.NoError(t, err)
			require.Empty(t, body)
			if role == stoppedTree {
				requireEmptyReport(t, cmd.report)
			} else {
				leftover, err := os.ReadFile(filepath.Join(dir, "leftover"))
				require.NoError(t, err)
				require.Equal(t, "keep", string(leftover))
			}
			after := observeAnchor(t, dir)
			require.True(t, sameObservation(a.root, after.root))
			require.True(t, sameObservation(a.marker, after.marker))
		})
	}
}

// A zero-byte read alone cannot distinguish EOF from a packet
// carrying a descriptor. Require a full hangup and no ancillary data.
func requireEmptyReport(t *testing.T, inbox reportInbox) {
	t.Helper()
	var ended bool
	withReportSocket(t, inbox.pendingReport.reportSocket, func(fd uintptr) {
		ended = reportEnded(int(fd))
	})
	require.True(t, ended)
}

func TestIntegration_ConfinedRsyncCommandRefusals(t *testing.T) {
	image := rsyncTestImage(t)
	binaryPath := testutil.BuildRsyncLoader(t)
	fs := testutil.SetupXFSLoopback(t)
	from := comparableFixtureIn(t, filepath.Join(fs, "source"), "933")
	for _, test := range []string{"bad-commitment", "bad-image", "bad-env", "missing-report", "wrong-role", "wrong-loan-role", "wrong-executable", "wrong-report", "extra-fd", "import-report", "no-pid-namespace", "root"} {
		t.Run(test, func(t *testing.T) {
			dir, role := from, stoppedTree
			if test == "import-report" || test == "wrong-loan-role" {
				dir = filepath.Join(fs, test)
				if test == "import-report" {
					role = stagedTree
				}
				require.NoError(t, os.Mkdir(dir, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, ".fred-project-id"), []byte("17"), 0600))
			}
			a := observeAnchor(t, dir)
			input, write, err := os.Pipe()
			require.NoError(t, err)
			defer input.Close()
			require.NoError(t, write.Close())
			read, output, err := os.Pipe()
			require.NoError(t, err)
			defer read.Close()
			defer output.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			f := loaderFixture{binary: binaryPath, fault: test}
			cmd := f.startRsyncTestLoader(t, ctx, image, a, sampleTransfer(t), role, input, output)
			var exit *exec.ExitError
			require.ErrorAs(t, cmd.Wait(), &exit)
			require.Equal(t, 1, exit.ExitCode())
			require.NoError(t, ctx.Err())
			body, err := io.ReadAll(read)
			require.NoError(t, err)
			require.Empty(t, body)
			if role == stoppedTree {
				requireEmptyReport(t, cmd.report)
			}
			after := observeAnchor(t, dir)
			require.True(t, sameObservation(a.root, after.root))
			require.True(t, sameObservation(a.marker, after.marker))
		})
	}
}
