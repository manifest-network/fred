package docker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoopVolumeManager_Usage_Unsupported(t *testing.T) {
	n := &noopVolumeManager{}
	_, err := n.Usage(context.Background(), "fred-x-app-0")
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("noop Usage error = %v; want wraps errors.ErrUnsupported", err)
	}
}

func TestNoopVolumeManager_Kind(t *testing.T) {
	if got := (&noopVolumeManager{}).Kind(); got != "noop" {
		t.Fatalf("noop Kind = %q; want %q", got, "noop")
	}
}

func TestXFSUsageRequiresMeasuredBlockRow(t *testing.T) {
	const out = "#0 0 0 0 00 [--------]\n#1048576 1024 0 2097152 00 [--------]\n"
	row, err := parseXfsReportRow(out, 1048576, xfsQuotaBlocks)
	require.NoError(t, err)
	used, err := row.usageBytes()
	require.NoError(t, err)
	require.Equal(t, int64(1024*xfsBlockBytes), used)

	missing, err := parseXfsReportRow(out, 42, xfsQuotaBlocks)
	require.NoError(t, err)
	inodes, err := parseXfsReportRow(out, 1048576, xfsQuotaInodes)
	require.NoError(t, err)
	negative := row
	negative.used = -1
	for _, tc := range []struct {
		row  xfsProjectQuotaRow
		want string
	}{
		{xfsProjectQuotaRow{}, "parsed XFS block report"},
		{inodes, "parsed XFS block report"},
		{missing, "project id 42 not found"},
		{negative, "outside the supported byte range"},
	} {
		_, err := tc.row.usageBytes()
		require.ErrorContains(t, err, tc.want)
	}
}

func TestXFSUsageCheckedConversion(t *testing.T) {
	const maxBlocks = math.MaxInt64 / xfsBlockBytes
	const volume = "fred-11111111-1111-4111-8111-111111111111-app-0"
	mgr := newXfsManagerForTest(t.TempDir())
	dir := filepath.Join(mgr.dataPath, volume)
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, writeProjectIDFile(dir, 42))
	for _, tc := range []struct {
		name     string
		blocks   int64
		want     int64
		overflow bool
	}{
		{name: "empty"},
		{name: "largest representable", blocks: maxBlocks, want: maxBlocks * xfsBlockBytes},
		{name: "would wrap negative", blocks: maxBlocks + 1, overflow: true},
		{name: "would wrap to zero", blocks: 1 << 54, overflow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installXFSQuotaFixture(t, fmt.Sprintf("echo '#42 %d 0 0 00 [--------]'", tc.blocks))
			got, err := mgr.Usage(t.Context(), volume)
			if tc.overflow {
				require.ErrorContains(t, err, "outside the supported byte range")
				require.ErrorContains(t, err, dir)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestXFSUsagePreservesDiagnosticsOnMalformedReport(t *testing.T) {
	mgr := newXfsManagerForTest(t.TempDir())
	installXFSQuotaFixture(t, "echo '#42 invalid 0 0'\necho 'quota warning' >&2")
	_, err := mgr.readProjectQuotaRow(t.Context(), 42, xfsQuotaBlocks)
	require.ErrorContains(t, err, "invalid")
	require.ErrorContains(t, err, "quota warning")
}
