package worker

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/migration"
)

func sampleTransfer(t *testing.T) migration.Transfer {
	t.Helper()
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	return migration.Transfer{
		Source: migration.ProtectedSource{
			Intent: migration.Intent{Version: migration.Version, MigrationID: id, Tenant: "customer", ProviderUUID: uuid.NewString(),
				SourceLease: uuid.NewString(), PlacementRevision: 4,
				Source:       migration.Peer{Backend: "a", StorageID: uuid.NewString()},
				Destination:  migration.Peer{Backend: "b", StorageID: uuid.NewString()},
				IntentSHA256: strings.Repeat("1", 64)},
			OriginSHA256: strings.Repeat("2", 64), SourceFence: 7, Generation: 12, RowSHA256: strings.Repeat("3", 64),
		},
		DestinationFence: 11, LayoutSHA256: strings.Repeat("4", 64), Volume: 1, Epoch: 3,
	}
}

func normalizeTimes(t *testing.T, dir string) {
	t.Helper()
	ts := unix.Timespec{Sec: 1747474747, Nsec: 123456789}
	require.NoError(t, filepath.WalkDir(dir, func(p string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return unix.UtimesNanoAt(unix.AT_FDCWD, p, []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW)
	}))
}

func comparableFixture(t *testing.T, project string) string {
	t.Helper()
	return comparableFixtureIn(t, t.TempDir(), project)
}
func comparableFixtureIn(t *testing.T, dir, project string) string {
	t.Helper()
	treeFixtureIn(t, dir)
	p := func(name string) string { return filepath.Join(dir, name) }
	require.NoError(t, os.WriteFile(p(".fred-project-id"), []byte(project), 0600))
	require.NoError(t, os.Symlink("../../outside", p("data/link")))
	require.NoError(t, os.Symlink("/nonexistent\xff", p("data/absolute")))
	require.NoError(t, os.Link(p("var/db/x"), p("data/alias")))
	require.NoError(t, os.Link(p("var/db/\xff\n"), p("data/alias2")))
	require.NoError(t, unix.Setxattr(p("data"), "user.info", []byte("raw\xff\x00"), 0))
	require.NoError(t, unix.Setxattr(p("var/db"), "system.posix_acl_default", fixtureACL(4), 0))
	f, err := os.Create(p("data/sparse"))
	require.NoError(t, err)
	require.NoError(t, f.Truncate(1<<20))
	require.NoError(t, f.Close())
	normalizeTimes(t, dir)
	return dir
}

func TestTreeComparisonScope(t *testing.T) {
	ctx := t.Context()
	scope := sampleTransfer(t)
	a := observeAnchor(t, comparableFixture(t, "9"))
	b := observeAnchor(t, comparableFixture(t, "472"))
	source, err := a.observeStopped(ctx, scope)
	require.NoError(t, err)
	stage, err := b.observeReceived(ctx, scope)
	require.NoError(t, err)
	require.True(t, source.matches(stage, scope))
	require.False(t, reflect.TypeOf(source).ConvertibleTo(reflect.TypeOf(stage)))
	require.False(t, reflect.TypeOf(stage).ConvertibleTo(reflect.TypeOf(source)))
	require.False(t, (stoppedObservation{}).matches(stage, scope))
	require.False(t, source.matches(receivedObservation{}, scope))
	for _, change := range []func(*migration.Transfer){
		func(x *migration.Transfer) { x.Volume++ },
		func(x *migration.Transfer) { x.Epoch++ },
		func(x *migration.Transfer) { x.Source.Generation++ },
		func(x *migration.Transfer) { x.Source.SourceFence++ },
		func(x *migration.Transfer) { x.DestinationFence++ },
		func(x *migration.Transfer) { x.Source.Intent.Destination.StorageID = uuid.NewString() },
		func(x *migration.Transfer) { x.LayoutSHA256 = strings.Repeat("5", 64) },
	} {
		other := scope
		change(&other)
		require.False(t, source.matches(stage, other))
		foreign, err := b.observeReceived(ctx, other)
		require.NoError(t, err)
		require.False(t, source.matches(foreign, scope))
		require.False(t, source.matches(foreign, other))
	}
	// Equal names and data under different binding boundaries still
	// refer to a different admitted image layout.
	b.bindings, err = volumetree.Parse([]string{"/data", "/var"})
	require.NoError(t, err)
	other, err := b.observeReceived(ctx, scope)
	require.NoError(t, err)
	require.False(t, source.matches(other, scope))
}

func TestTreeComparisonRejectsChanges(t *testing.T) {
	scope := sampleTransfer(t)
	source, err := observeAnchor(t, comparableFixture(t, "9")).observeStopped(t.Context(), scope)
	require.NoError(t, err)
	for _, kind := range []string{"rewrite", "symlink", "mtime", "mode", "acl", "xattr", "missing", "extra", "rename", "sparse", "rewired", "link count", "nested marker"} {
		t.Run(kind, func(t *testing.T) {
			dir := comparableFixture(t, "8")
			p := func(name string) string { return filepath.Join(dir, name) }
			switch kind {
			case "rewrite":
				require.NoError(t, os.WriteFile(p("var/db/x"), []byte("383"), 0600))
			case "symlink":
				require.NoError(t, os.Remove(p("data/link")))
				require.NoError(t, os.Symlink("../../changed", p("data/link")))
			case "mode":
				require.NoError(t, os.Chmod(p("data/_wp"), 0755))
			case "acl":
				require.NoError(t, unix.Setxattr(p("var/db"), "system.posix_acl_default", fixtureACL(6), 0))
			case "xattr":
				require.NoError(t, unix.Setxattr(p("data"), "user.info", []byte("raw\xfe\x00"), 0))
			case "missing":
				require.NoError(t, os.Remove(p("data/_wp")))
			case "extra":
				require.NoError(t, os.Mkdir(p("data/empty"), 0700))
			case "rename":
				require.NoError(t, os.Rename(p("var/db/\xff\n"), p("var/db/\xfe\n")))
			case "sparse":
				require.NoError(t, os.WriteFile(p("data/sparse"), make([]byte, 1<<20), 0600))
			case "rewired":
				// Both pairs still have the same bytes and link count.
				require.NoError(t, os.Remove(p("data/alias")))
				require.NoError(t, os.Remove(p("data/alias2")))
				require.NoError(t, os.Link(p("var/db/x"), p("data/alias2")))
				require.NoError(t, os.Link(p("var/db/\xff\n"), p("data/alias")))
			case "link count":
				require.NoError(t, os.Remove(p("data/alias")))
				require.NoError(t, os.WriteFile(p("data/alias"), []byte("382"), 0600))
			case "nested marker":
				require.NoError(t, os.WriteFile(p("data/.fred-project-id"), []byte("383"), 0600))
			}
			normalizeTimes(t, dir)
			if kind == "mtime" {
				ts := unix.Timespec{Sec: 1747474747, Nsec: 123456790}
				require.NoError(t, unix.UtimesNanoAt(unix.AT_FDCWD, p("data/link"), []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW))
			}
			got, err := observeAnchor(t, dir).observeReceived(t.Context(), scope)
			require.NoError(t, err)
			require.False(t, source.matches(got, scope))
			if kind == "sparse" {
				require.Equal(t, source.sourceSummary.digest, got.stageSummary.digest)
				reversed, err := observeAnchor(t, dir).observeStopped(t.Context(), scope)
				require.NoError(t, err)
				sparse, err := observeAnchor(t, comparableFixture(t, "7")).observeReceived(t.Context(), scope)
				require.NoError(t, err)
				require.True(t, reversed.matches(sparse, scope))
			}
		})
	}
}

func TestTreeComparisonRefusesUnsupportedInputs(t *testing.T) {
	scope := sampleTransfer(t)
	dir := comparableFixture(t, "11")
	a := observeAnchor(t, dir)
	blank, err := a.observeStopped(t.Context(), migration.Transfer{})
	require.ErrorIs(t, err, errTree)
	require.Zero(t, blank)
	ctx, stop := context.WithCancel(t.Context())
	stop()
	none, err := a.observeReceived(ctx, scope)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, none)
	path := filepath.Join(dir, "var/db/x")
	require.NoError(t, unix.Setxattr(path, "user.rsync.%stat", []byte("metadata"), 0))
	blank, err = a.observeStopped(t.Context(), scope)
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, blank)
	require.NoError(t, unix.Removexattr(path, "user.rsync.%stat"))
	require.NoError(t, unix.Chmod(path, 04755))
	none, err = a.observeReceived(t.Context(), scope)
	require.ErrorIs(t, err, errMetadata)
	require.Zero(t, none)
}

func TestTreeComparisonMultipleSparseFiles(t *testing.T) {
	scope := sampleTransfer(t)
	source := reportFixture(t, scope, sparseFile{2, []hole{{1, 4}, {7, 9}}}, sparseFile{7, []hole{{2, 8}}})
	raw, err := source.encodeDescription(scope)
	require.NoError(t, err)
	remote, err := parseDescription(scope, raw)
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		holes []sparseFile
		fit   bool
	}{
		{"extra before and between", []sparseFile{{1, []hole{{1, 2}}}, {2, []hole{{0, 9}}}, {3, []hole{{0, 4}}}, {7, []hole{{1, 9}}}}, true},
		{"missing second", []sparseFile{{2, []hole{{0, 9}}}, {8, []hole{{1, 9}}}}, false},
		{"second shorter", []sparseFile{{2, []hole{{0, 9}}}, {7, []hole{{2, 7}}}}, false},
		{"first incomplete", []sparseFile{{2, []hole{{1, 4}}}, {7, []hole{{2, 8}}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stage := *source.sourceSummary
			stage.sparse = tc.holes
			got := receivedObservation{stageSummary: &stage}
			require.Equal(t, tc.fit, source.matches(got, scope))
			require.Equal(t, tc.fit, remote.matches(got, scope))
		})
	}
}
