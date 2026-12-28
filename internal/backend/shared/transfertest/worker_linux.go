//go:build integration && amd64

package transfertest

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/testutil"
)

// Runtime couples the release handle to its verified digests.
type Runtime struct {
	dir  *os.File
	pins worker.ReleasePins
}

// Release pins the test machine's actual rsync image and loader.
func Release(t *testing.T) Runtime {
	t.Helper()
	release, loader := testutil.NewRsyncTestRelease(t)
	image := filepath.Join(release.Name(), "runtime")
	return Runtime{dir: release, pins: worker.ReleasePins{
		LoaderSHA256:   loader,
		SenderSHA256:   testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestSender, ""),
		ReceiverSHA256: testutil.RsyncRuntimeDigest(t, image, testutil.RsyncTestReceiver, ""),
		ServiceUID:     64731, ServiceGID: 64731,
	}}
}

// OpenWorker configures a real, separate cgroup on the volume device.
// The caller must still pair authenticated transfers and spend claims.
func (r Runtime) OpenWorker(t *testing.T, local migration.Peer, dev uint64) (worker.Domain, worker.Device) {
	t.Helper()
	d, device, _ := r.MonitoredWorker(t, local, dev)
	return d, device
}

// WorkerProbe observes one test cgroup and checks the original domain
// lock. It cannot change membership or grant launch permission.
type WorkerProbe struct {
	group  string
	domain worker.Domain
	local  migration.Peer
	device worker.Device
}

func (p WorkerProbe) Populated() (bool, error) {
	if p.group == "" {
		return false, os.ErrInvalid
	}
	const groupRoot = "/sys/fs/cgroup" // NewRsyncTestGroup returns a relative name.
	entries, err := os.ReadFile(filepath.Join(groupRoot, p.group, "cgroup.procs"))
	return len(bytes.TrimSpace(entries)) != 0, err
}

func (p WorkerProbe) RequireIdle(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, p.domain.WithIdle(ctx, p.local, p.device, func(worker.Idle) error { return nil }))
}

func (r Runtime) MonitoredWorker(t *testing.T, local migration.Peer, dev uint64) (worker.Domain, worker.Device, WorkerProbe) {
	t.Helper()
	group := testutil.NewRsyncTestGroup(t, dev)
	device := worker.Device{Major: unix.Major(dev), Minor: unix.Minor(dev)}
	d, err := worker.Open(local, worker.Policy{
		Group: group, Device: device,
		MilliCPU: testutil.RsyncTestMilliCPU, MemoryBytes: testutil.RsyncTestMemoryBytes, Tasks: testutil.RsyncTestTasks,
		ReadBytesPerSecond: testutil.RsyncTestBytesPerSecond, WriteBytesPerSecond: testutil.RsyncTestBytesPerSecond,
		ReadIOPS: testutil.RsyncTestIOPS, WriteIOPS: testutil.RsyncTestIOPS,
	})
	require.NoError(t, err)
	d, err = d.BindRelease(r.dir, r.pins)
	require.NoError(t, err)
	return d, device, WorkerProbe{group: group, domain: d, local: local, device: device}
}
