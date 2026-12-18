//go:build integration && amd64

package transfertest

import (
	"os"
	"path/filepath"
	"testing"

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
	device := worker.Device{Major: unix.Major(dev), Minor: unix.Minor(dev)}
	d, err := worker.Open(local, worker.Policy{
		Group: testutil.NewRsyncTestGroup(t, dev), Device: device,
		MilliCPU: testutil.RsyncTestMilliCPU, MemoryBytes: testutil.RsyncTestMemoryBytes, Tasks: testutil.RsyncTestTasks,
		ReadBytesPerSecond: testutil.RsyncTestBytesPerSecond, WriteBytesPerSecond: testutil.RsyncTestBytesPerSecond,
		ReadIOPS: testutil.RsyncTestIOPS, WriteIOPS: testutil.RsyncTestIOPS,
	})
	require.NoError(t, err)
	d, err = d.BindRelease(r.dir, r.pins)
	require.NoError(t, err)
	return d, device
}
