//go:build integration

package worker

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

// Use only fresh private test directories and an inert child. Do not
// write to any controller, alter the runner's group, or move an existing
// process. This fixture exercises the privileged kernel boundary.
func TestIntegration_WorkerDomainSurvivingDescendant(t *testing.T) {
	parentPath := groupRoot
	if uid := os.Geteuid(); uid != 0 {
		// Non-root developer runs may use their own systemd delegation.
		delegated := fmt.Sprintf("user.slice/user-%d.slice/user@%d.service", uid, uid)
		current, err := os.ReadFile("/proc/self/cgroup")
		require.NoError(t, err)
		if !strings.HasPrefix(string(current), "0::/"+delegated+"/") {
			t.Skip("requires cgroup delegation or the root integration runner")
		}
		parentPath = filepath.Join(groupRoot, delegated)
	}
	root, err := os.MkdirTemp(parentPath, "fred-test-")
	require.NoError(t, err)
	defer func() { require.NoError(t, os.Remove(root)) }()
	child := filepath.Join(root, "child")
	require.NoError(t, os.Mkdir(child, 0755))
	defer func() { require.NoError(t, os.Remove(child)) }()
	name, err := filepath.Rel(groupRoot, root)
	require.NoError(t, err)
	parent, err := openGroup(name)
	require.NoError(t, err)
	defer parent.Close()
	leaf, err := openGroup(name + "/child")
	require.NoError(t, err)
	defer leaf.Close()
	other, err := openGroup(name)
	require.NoError(t, err)
	defer other.Close()
	local := migration.Peer{Backend: "test", StorageID: uuid.NewString()}
	first, err := identify(parent, local)
	require.NoError(t, err)
	same, err := identify(other, local)
	require.NoError(t, err)
	require.Equal(t, first, same)
	different, err := identify(leaf, local)
	require.NoError(t, err)
	require.NotEqual(t, first, different)
	require.NoError(t, lockGroup(parent))
	require.ErrorIs(t, lockGroup(other), ErrOccupied)
	require.NoError(t, emptyDomain(readControl(parent, "cgroup.events")))

	// A real empty group is still insufficient without the local limits.
	policy := testPolicy()
	policy.Group = name
	_, err = Open(local, policy)
	require.ErrorIs(t, err, ErrDomain)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/cat")
	cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(leaf.Fd())}
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = in.Close()
			_ = cmd.Wait()
		}
	}()
	// Nothing lives in the group itself. A check of only the immediate
	// cgroup.procs would incorrectly release the hold here.
	procs, err := os.ReadFile(filepath.Join(root, "cgroup.procs"))
	require.NoError(t, err)
	require.Empty(t, procs)
	require.ErrorIs(t, emptyDomain(readControl(parent, "cgroup.events")), ErrOccupied)
	require.NoError(t, parent.Close())
	require.NoError(t, lockGroup(other))
	require.ErrorIs(t, emptyDomain(readControl(other, "cgroup.events")), ErrOccupied)
	require.NoError(t, in.Close())
	require.NoError(t, cmd.Wait())
	require.Eventually(t, func() bool { return emptyDomain(readControl(other, "cgroup.events")) == nil }, time.Second, time.Millisecond)
}
