package worker

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoaderInspectionRequiresAssignedVolume(t *testing.T) {
	var space loaderSpace
	require.False(t, reflect.TypeOf(loaderVolume{}).ConvertibleTo(reflect.TypeOf(inspectedVolume{})))
	a := observeAnchor(t, treeFixture(t))
	input, output, err := os.Pipe()
	require.NoError(t, err)
	defer input.Close()
	v := loaderVolume{&acceptedRoot{loaderAnchor: a, loaderTransfer: sampleTransfer(t), loaderCommitment: rootExpectation{loanRole: stoppedTree}}}
	checked, err := space.inspectVolume(t.Context(), privateRuntime{}, v, output)
	require.ErrorIs(t, err, errIsolation)
	require.Zero(t, checked)
	_, err = output.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
	_, err = a.volume.Stat()
	require.NoError(t, err)
}

func TestLoaderStageMustHaveOnlyOriginalMarker(t *testing.T) {
	for _, scenario := range []string{"empty", "extra", "workspace", "missing", "changed", "mode"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.Chmod(dir, 0700))
			marker := filepath.Join(dir, ".fred-project-id")
			require.NoError(t, os.WriteFile(marker, []byte("83"), 0600))
			if scenario == "mode" {
				require.NoError(t, os.Chmod(dir, 0750))
			}
			a := observeAnchor(t, dir)
			switch scenario {
			case "extra":
				require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte("old"), 0600))
			case "workspace":
				require.NoError(t, os.Mkdir(filepath.Join(dir, "_wp"), 0700))
			case "missing":
				require.NoError(t, os.Remove(marker))
			case "changed":
				require.NoError(t, os.WriteFile(marker, []byte("999"), 0600))
			}
			_, err := a.volume.Readdirnames(-1)
			require.NoError(t, err)
			require.Equal(t, scenario == "empty", a.onlyMarker(int(a.volume.Fd())))
		})
	}
}
