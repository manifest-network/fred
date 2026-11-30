package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file are about which XFS project ID a new volume gets.
// XFS quota records are filesystem-wide and keyed by project ID, so a volume
// given an ID that something else is still charged to or limited by would
// start with that usage and that limit. The allocator therefore asks the
// kernel about each candidate, after it has reserved the candidate.

// populatedProjects is a kernel in which exactly the given projects have a
// quota record. It also records what it was asked about.
type populatedProjects struct {
	mu      sync.Mutex
	records map[uint32]bool
	asked   []uint32
}

func (k *populatedProjects) read(_ context.Context, projID uint32) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.asked = append(k.asked, projID)
	return k.records[projID], nil
}

// sameCandidate returns two volume names whose first candidate is the same
// project ID, as two names with one CRC32 have. Names that differ in a few
// adjacent bytes never share a CRC32, so the names are spread by a hash; the
// search is the same on every run.
func sameCandidate(t *testing.T) (first, second string, candidate uint32) {
	t.Helper()
	seen := make(map[uint32]string)
	for i := range 2_000_000 {
		digest := sha256.Sum256([]byte(strconv.Itoa(i)))
		name := "volume-" + hex.EncodeToString(digest[:8])
		sum := crc32.ChecksumIEEE([]byte(name))
		if sum == 0 || sum == ^uint32(0) {
			continue
		}
		if other, found := seen[sum]; found {
			return other, name, sum
		}
		seen[sum] = name
	}
	t.Fatal("no two names with one CRC32 found")
	return "", "", 0
}

func TestReserveProjectIDPassesOverAnIDTheKernelStillCharges(t *testing.T) {
	const volume = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	candidate := crc32.ChecksumIEEE([]byte(volume))
	mgr := newXfsManagerForTest(t.TempDir())
	kernel := &populatedProjects{records: map[uint32]bool{candidate: true}}
	skipsBefore := testutil.ToFloat64(volumeProjectIDSkipsTotal)

	projID, reservation, err := mgr.reserveProjectIDWith(t.Context(), volume, kernel.read)
	require.NoError(t, err)
	require.NotNil(t, reservation)

	assert.Equal(t, candidate+1, projID, "the volume must get the next ID")
	assert.Equal(t, []uint32{candidate, candidate + 1}, kernel.asked, "every candidate is asked about, once")
	assert.Equal(t, map[uint32]string{candidate + 1: volume}, mgr.activeIDs,
		"the ID that was passed over must not stay reserved")
	assert.Equal(t, map[string]uint32{volume: candidate + 1}, mgr.volumeToID)
	assert.InDelta(t, 1, testutil.ToFloat64(volumeProjectIDSkipsTotal)-skipsBefore, 0, "the skip is counted")
}

func TestReserveProjectIDRefusesWhenTheKernelCannotBeRead(t *testing.T) {
	const volume = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	mgr := newXfsManagerForTest(t.TempDir())
	unreadable := errors.New("quota report failed")
	skipsBefore := testutil.ToFloat64(volumeProjectIDSkipsTotal)

	projID, reservation, err := mgr.reserveProjectIDWith(t.Context(), volume,
		func(context.Context, uint32) (bool, error) { return false, unreadable })

	require.ErrorIs(t, err, unreadable, "an ID whose record cannot be read is not known to be free")
	assert.Zero(t, projID)
	assert.Nil(t, reservation)
	assert.Empty(t, mgr.activeIDs, "a refused allocation must leave no reservation")
	assert.Empty(t, mgr.volumeToID)
	assert.InDelta(t, 0, testutil.ToFloat64(volumeProjectIDSkipsTotal)-skipsBefore, 0, "a failed read is not a skip")
}

// A volume that already owns a project ID keeps it. Its quota record is its
// own usage and its own limit, so the kernel is not asked.
func TestReserveProjectIDKeepsTheIDAVolumeOwnsWithoutAskingTheKernel(t *testing.T) {
	const volume = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	mgr := newXfsManagerForTest(t.TempDir())
	owned, err := mgr.assignProjectID(volume)
	require.NoError(t, err)

	projID, reservation, err := mgr.reserveProjectIDWith(t.Context(), volume,
		func(context.Context, uint32) (bool, error) {
			t.Error("the kernel was asked about an ID its volume already owns")
			return true, nil
		})

	require.NoError(t, err)
	assert.Equal(t, owned, projID)
	assert.Nil(t, reservation, "an ID that was already owned grants no cleanup capability")
}

// Two creators start from the same candidate. The first has reserved it and
// is reading its quota record when the second allocates. The second must be
// given another ID: a candidate is reserved before the kernel is asked, not
// after.
func TestReserveProjectIDHoldsItsCandidateWhileTheKernelIsRead(t *testing.T) {
	first, second, candidate := sameCandidate(t)
	mgr := newXfsManagerForTest(t.TempDir())
	reading, release := make(chan struct{}), make(chan struct{})

	var firstID uint32
	var firstErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		firstID, _, firstErr = mgr.reserveProjectIDWith(t.Context(), first,
			func(context.Context, uint32) (bool, error) {
				close(reading)
				<-release
				return false, nil
			})
	}()
	<-reading

	kernel := &populatedProjects{}
	secondID, reservation, err := mgr.reserveProjectIDWith(t.Context(), second, kernel.read)
	require.NoError(t, err)
	require.NotNil(t, reservation)
	assert.Equal(t, candidate+1, secondID, "the second creator must not be given the first one's candidate")
	assert.Equal(t, []uint32{candidate + 1}, kernel.asked, "and must not even ask about it")

	close(release)
	<-done
	require.NoError(t, firstErr)
	assert.Equal(t, candidate, firstID)
	assert.Equal(t, map[uint32]string{candidate: first, candidate + 1: second}, mgr.activeIDs)
}

// Two creators start from the same candidate, and the kernel still has a
// record for it. Whatever the interleaving, neither may be given that ID, and
// they may not be given the same one.
func TestReserveProjectIDConcurrentCreatorsPassOverTheSamePopulatedID(t *testing.T) {
	first, second, candidate := sameCandidate(t)
	for range 200 {
		mgr := newXfsManagerForTest(t.TempDir())
		kernel := &populatedProjects{records: map[uint32]bool{candidate: true}}
		ids := make([]uint32, 2)
		errs := make([]error, 2)
		var creators sync.WaitGroup
		for i, volume := range []string{first, second} {
			creators.Go(func() {
				ids[i], _, errs[i] = mgr.reserveProjectIDWith(context.Background(), volume, kernel.read)
			})
		}
		creators.Wait()

		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		require.NotEqual(t, ids[0], ids[1], "two volumes must never share a project")
		require.NotEqual(t, candidate, ids[0], "the populated ID must not be handed out")
		require.NotEqual(t, candidate, ids[1], "the populated ID must not be handed out")
		require.Equal(t, map[uint32]string{ids[0]: first, ids[1]: second}, mgr.activeIDs)
	}
}

func TestReserveProjectIDGivesUpAfterTooManyPopulatedCandidates(t *testing.T) {
	const volume = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	mgr := newXfsManagerForTest(t.TempDir())
	asked := 0

	_, reservation, err := mgr.reserveProjectIDWith(t.Context(), volume,
		func(context.Context, uint32) (bool, error) {
			asked++
			return true, nil
		})

	require.ErrorContains(t, err, "still have a quota record")
	assert.Nil(t, reservation)
	assert.Equal(t, maxPopulatedProjectIDSkips+1, asked, "the kernel reads of one allocation are bounded")
	assert.Empty(t, mgr.activeIDs, "a refused allocation must leave no reservation")
	assert.Empty(t, mgr.volumeToID)
}

// The production read asks for the project's block row and its inode row. A
// row in either is a quota record. No row in both, with nothing on the tool's
// error stream, is none. Anything else is not an answer.
func TestProjectIDPopulatedReadsTheBlockAndTheInodeReport(t *testing.T) {
	const projID = uint32(4242)
	row := fmt.Sprintf("#%d 0 0 0 00 [--------]", projID)
	cases := map[string]struct {
		blocks, inodes string
		diagnostic     string
		exit           int
		populated      bool
		refused        bool
	}{
		"no row in either report":       {},
		"a block row":                   {blocks: row, populated: true},
		"an inode row only":             {inodes: row, populated: true},
		"the tool fails":                {exit: 3, refused: true},
		"no row and a diagnostic":       {diagnostic: "xfs_quota: cannot set up path", refused: true},
		"a row of another project":      {blocks: "#4243 8 0 0 00 [--------]"},
		"a row that is not a quota row": {blocks: "garbage", refused: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			binDir := t.TempDir()
			script := fmt.Sprintf(`#!/bin/sh
[ -n "$FRED_TEST_DIAGNOSTIC" ] && printf '%%s\n' "$FRED_TEST_DIAGNOSTIC" >&2
case "$*" in
  *"report -p -b -n -N -L %[1]d -U %[1]d"*) [ -n "$FRED_TEST_BLOCKS" ] && printf '%%s\n' "$FRED_TEST_BLOCKS" ;;
  *"report -p -i -n -N -L %[1]d -U %[1]d"*) [ -n "$FRED_TEST_INODES" ] && printf '%%s\n' "$FRED_TEST_INODES" ;;
  *) echo "unexpected xfs_quota command: $*" >&2; exit 64 ;;
esac
exit "$FRED_TEST_EXIT"
`, projID)
			require.NoError(t, os.WriteFile(filepath.Join(binDir, "xfs_quota"), []byte(script), 0o700))
			t.Setenv("PATH", binDir)
			t.Setenv("FRED_TEST_BLOCKS", tc.blocks)
			t.Setenv("FRED_TEST_INODES", tc.inodes)
			t.Setenv("FRED_TEST_DIAGNOSTIC", tc.diagnostic)
			t.Setenv("FRED_TEST_EXIT", fmt.Sprint(tc.exit))
			mgr := newXfsManagerForTest(t.TempDir())

			populated, err := mgr.projectIDPopulated(t.Context(), projID)
			if tc.refused {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.populated, populated)
		})
	}
}
