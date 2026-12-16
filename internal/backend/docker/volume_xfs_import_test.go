package docker

import (
	"crypto/sha256"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestXFSImportGrammarIsDisjoint(t *testing.T) {
	sum := strings.Repeat("ab", sha256.Size)
	good := xfsImportPrefix + "4294967295-" + sum
	n, err := parseXFSImportName(good)
	require.NoError(t, err)
	require.Equal(t, good, n.value())
	require.Equal(t, ^uint32(0), n.importID)
	built, err := newXFSImportName(n.importID, n.attemptHash)
	require.NoError(t, err)
	require.Equal(t, n, built)
	bad, err := newXFSImportName(0, n.attemptHash)
	require.Error(t, err)
	require.Zero(t, bad)
	bad, err = newXFSImportName(1, [sha256.Size]byte{})
	require.Error(t, err)
	require.Zero(t, bad)
	_, err = parseManagedVolumeName(good)
	require.Error(t, err)
	_, err = parseXFSStageName(good)
	require.Error(t, err)
	_, err = parseXFSTombstoneName(good)
	require.Error(t, err)
	for _, name := range []string{xfsStageTestVolume, xfsImportPrefix, xfsImportPrefix + "0-" + sum, xfsImportPrefix + "01-" + sum,
		xfsImportPrefix + "+1-" + sum, xfsImportPrefix + "4294967296-" + sum, xfsImportPrefix + "1-" + strings.Repeat("0", 64),
		xfsImportPrefix + "1-" + strings.ToUpper(sum), good[:len(good)-1], good + "b", good + "/x", "../" + good, good + "\x00", importAllocation(n.attemptHash)} {
		zero, err := parseXFSImportName(name)
		require.Error(t, err, name)
		require.Zero(t, zero)
	}
}

func TestXFSImportScanWithholdsAllocationWithoutTouchingPayload(t *testing.T) {
	root := t.TempDir()
	id := crc32.ChecksumIEEE([]byte(xfsStageTestVolume))
	require.NotZero(t, id)
	a, b, c := sha256.Sum256([]byte("a")), sha256.Sum256([]byte("b")), sha256.Sum256([]byte("c"))
	var names []string
	for i, sum := range [][sha256.Size]byte{a, b, c} {
		name := fmt.Sprintf("%s%d-%x", xfsImportPrefix, id+uint32(i), sum)
		names = append(names, name)
		path := filepath.Join(root, name)
		require.NoError(t, os.Mkdir(path, 0700))
		switch i {
		case 1:
			require.NoError(t, os.WriteFile(filepath.Join(path, projectIDFile), []byte("1"), 0600))
		case 2:
			require.NoError(t, writeProjectIDFile(path, id+uint32(i)))
			require.NoError(t, os.WriteFile(filepath.Join(path, "unsynced"), []byte("tenant"), 0600))
			require.NoError(t, unix.Mkfifo(filepath.Join(path, "pipe"), 0600))
		}
	}
	mgr := newXfsManagerForTest(root)
	for range 2 {
		require.NoError(t, mgr.loadProjectIDs())
		require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
		require.Len(t, mgr.importNames, 3)
		require.Empty(t, mgr.recoveredStages)
		require.Empty(t, mgr.VolumeDeleteHolds().holds)
		for i, name := range names {
			require.DirExists(t, filepath.Join(root, name))
			require.ErrorContains(t, mgr.RequireNoInterruptedVolumeMutations(t.Context()), name)
			require.ErrorContains(t, mgr.RequireNoUnheldVolumeMutations(t.Context()), name)
			n, err := parseXFSImportName(name)
			require.NoError(t, err)
			require.Equal(t, n, mgr.importNames[n.attemptHash])
			key := importAllocation(n.attemptHash)
			require.Equal(t, id+uint32(i), mgr.volumeToID[key])
			require.Equal(t, key, mgr.activeIDs[n.importID])
		}
		listed, err := mgr.List()
		require.NoError(t, err)
		require.Empty(t, listed)
		listed, err = mgr.ListForProof(t.Context())
		require.NoError(t, err)
		require.Empty(t, listed)
	}
	first, err := os.ReadDir(filepath.Join(root, names[0]))
	require.NoError(t, err)
	require.Empty(t, first)
	torn, err := os.ReadFile(filepath.Join(root, names[1], projectIDFile))
	require.NoError(t, err)
	require.Equal(t, "1", string(torn))
	got, err := os.ReadFile(filepath.Join(root, names[2], "unsynced"))
	require.NoError(t, err)
	require.Equal(t, "tenant", string(got))
	next, reservation, err := mgr.reserveProjectIDCandidate(xfsStageTestVolume, nil)
	require.NoError(t, err)
	require.NotNil(t, reservation)
	require.Equal(t, id+3, next)
}

func TestXFSImportScanFailsAtomically(t *testing.T) {
	sum := strings.Repeat("ab", 32)
	name := xfsImportPrefix + "42-" + sum
	for _, test := range []string{"file", "link", "bad", "same-attempt", "same-id", "live", "create", "tombstone"} {
		t.Run(test, func(t *testing.T) {
			root := t.TempDir()
			mgr := newXfsManagerForTest(root)
			require.NoError(t, os.Mkdir(filepath.Join(root, name), 0700))
			require.NoError(t, mgr.loadProjectIDs())
			saved, err := parseXFSImportName(name)
			require.NoError(t, err)
			other := filepath.Join(root, xfsImportPrefix+"43-"+strings.Repeat("bc", 32))
			switch test {
			case "file":
				require.NoError(t, os.WriteFile(other, nil, 0600))
			case "link":
				require.NoError(t, os.Symlink(name, other))
			case "bad":
				require.NoError(t, os.Mkdir(other+"1", 0700))
			case "same-attempt":
				require.NoError(t, os.Mkdir(filepath.Join(root, xfsImportPrefix+"43-"+sum), 0700))
			case "same-id":
				require.NoError(t, os.Mkdir(filepath.Join(root, xfsImportPrefix+"42-"+strings.Repeat("ac", 32)), 0700))
			case "live":
				path := filepath.Join(root, xfsStageTestVolume)
				require.NoError(t, os.Mkdir(path, 0700))
				require.NoError(t, writeProjectIDFile(path, 42))
			case "create":
				makeXFSStage(t, root, mustXFSStage(t, 42, xfsStageTestVolume), true)
			case "tombstone":
				require.NoError(t, os.Mkdir(filepath.Join(root, xfsTombstonePrefix+"42-64m-"+xfsStageTestVolume), 0700))
			}
			require.Error(t, mgr.loadProjectIDs())
			key := importAllocation(saved.attemptHash)
			require.Equal(t, map[uint32]string{42: key}, mgr.activeIDs)
			require.Equal(t, map[string]uint32{key: 42}, mgr.volumeToID)
			require.Equal(t, map[[sha256.Size]byte]xfsImportName{saved.attemptHash: saved}, mgr.importNames)
			require.Empty(t, mgr.recoveredStages)
			require.Empty(t, mgr.VolumeDeleteHolds().holds)
		})
	}
}

func TestXFSImportRecoveryRequiresRootEvenAfterLastUnlink(t *testing.T) {
	root := filepath.Join(t.TempDir(), "volumes")
	require.NoError(t, os.Mkdir(root, 0700))
	mgr := newXfsManagerForTest(root)
	require.NoError(t, mgr.loadProjectIDs())
	require.NoError(t, os.Rename(root, root+".gone"))
	require.Error(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	require.NoError(t, os.Mkdir(root, 0700))
	require.ErrorIs(t, mgr.RecoverInterruptedVolumeMutations(t.Context()), errVolumeRootIdentityDrift)
}

func TestXFSImportRecoveryRequiresScannedPinnedRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "volumes")
	require.NoError(t, os.Mkdir(root, 0700))
	mgr := newXfsManagerForTest(root)
	require.NoError(t, mgr.PinIdentityRoot())
	require.ErrorIs(t, mgr.RecoverInterruptedVolumeMutations(t.Context()), errVolumeRootIdentityDrift)
	name := xfsImportPrefix + "51-" + strings.Repeat("ab", 32)
	require.NoError(t, os.Mkdir(filepath.Join(root, name), 0))
	require.NoError(t, mgr.loadProjectIDs())
	initial := mgr.scannedVolumeRoot
	require.True(t, initial.Valid())
	require.Len(t, mgr.importNames, 1)
	require.NotEmpty(t, mgr.activeIDs[51])
	require.NoError(t, os.Rename(root, root+".first"))
	require.NoError(t, os.Mkdir(root, 0700))
	require.ErrorIs(t, mgr.loadProjectIDs(), errVolumeRootIdentityDrift)
	require.NoError(t, os.Mkdir(filepath.Join(root, xfsStageTestVolume), 0700))
	require.ErrorIs(t, mgr.loadProjectIDs(), errVolumeRootIdentityDrift)
	require.ErrorIs(t, mgr.RecoverInterruptedVolumeMutations(t.Context()), errVolumeRootIdentityDrift)
	require.Equal(t, initial, mgr.scannedVolumeRoot)
	require.Len(t, mgr.importNames, 1)
	require.NotEmpty(t, mgr.activeIDs[51])
	require.NoError(t, os.Rename(root, root+".second"))
	require.NoError(t, os.Rename(root+".first", root))
	require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	info, err := os.Stat(filepath.Join(root, name))
	require.NoError(t, err)
	require.Zero(t, info.Mode().Perm())
	require.ErrorContains(t, mgr.RequireNoUnheldVolumeMutations(t.Context()), name)
}

func TestXFSImportSurvivesCreateStageRecovery(t *testing.T) {
	root := t.TempDir()
	stage := mustXFSStage(t, 42, xfsStageTestVolume)
	makeXFSStage(t, root, stage, true)
	name := xfsImportPrefix + "43-" + strings.Repeat("cd", 32)
	n, err := parseXFSImportName(name)
	require.NoError(t, err)
	path := filepath.Join(root, name)
	require.NoError(t, os.Mkdir(path, 0700))
	file := filepath.Join(path, "payload")
	require.NoError(t, os.WriteFile(file, []byte("keep"), 0600))
	mgr := newXfsManagerForTest(root)
	require.NoError(t, mgr.PinIdentityRoot())
	require.NoError(t, mgr.loadProjectIDs())
	require.Len(t, mgr.recoveredStages, 1)
	logPath := installLoggingXFSQuota(t)
	require.NoError(t, mgr.RecoverInterruptedVolumeMutations(t.Context()))
	require.NoDirExists(t, stage.hostPath(root))
	require.Empty(t, mgr.recoveredStages)
	require.Equal(t, map[uint32]string{43: importAllocation(n.attemptHash)}, mgr.activeIDs)
	require.Equal(t, n, mgr.importNames[n.attemptHash])
	body, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, "keep", string(body))
	commands, err := os.ReadFile(logPath)
	require.NoError(t, err)
	require.Contains(t, string(commands), xfsLimitClearCmd(stage.projID))
	require.NotContains(t, string(commands), xfsLimitClearCmd(n.importID))
	require.ErrorContains(t, mgr.RequireNoInterruptedVolumeMutations(t.Context()), name)
}
