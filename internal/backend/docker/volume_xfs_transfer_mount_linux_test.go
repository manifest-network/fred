package docker

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTransferParentCleanup(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	device, err := os.Open(dir)
	require.NoError(t, err)

	var missing *transferParent
	for _, p := range []*transferParent{missing, {}, {transferRoot: root}, {transferDevice: device}} {
		require.False(t, p.currentTransferParent())
		p.closeTransferParent()
	}
	_, err = root.Stat(".")
	require.ErrorIs(t, err, os.ErrClosed)
	_, err = device.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
}
