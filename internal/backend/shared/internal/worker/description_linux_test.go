package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func reportFixture(t *testing.T, scope migration.Transfer, files ...sparseFile) stoppedObservation {
	t.Helper()
	sum, err := scope.Digest()
	require.NoError(t, err)
	return stoppedObservation{sourceSummary: &treeSummary{scope: sum, digest: sha256.Sum256([]byte("tenant data")), sparse: files}}
}

func TestTreeDescriptionRealObservation(t *testing.T) {
	scope := sampleTransfer(t)
	a := observeAnchor(t, comparableFixture(t, "99001"))
	b := observeAnchor(t, comparableFixture(t, "78062"))
	source, err := a.observeStopped(t.Context(), scope)
	require.NoError(t, err)
	stage, err := b.observeReceived(t.Context(), scope)
	require.NoError(t, err)
	raw, err := source.encodeDescription(scope)
	require.NoError(t, err)
	report, err := parseDescription(scope, raw)
	require.NoError(t, err)
	require.Equal(t, source.describeTree(), report)
	require.True(t, report.matches(stage, scope))
	clear(raw)
	require.True(t, report.matches(stage, scope), "decoding retains no borrowed input")
	for _, target := range []any{source, stage, Comparison{}, treeSummary{}} {
		require.False(t, reflect.TypeOf(report).ConvertibleTo(reflect.TypeOf(target)))
	}
	other := scope
	other.Volume++
	require.False(t, report.matches(stage, other))
	require.False(t, (comparisonDescription{}).matches(stage, scope))
	require.False(t, report.matches(receivedObservation{}, scope))
	raw, err = source.encodeDescription(other)
	require.ErrorIs(t, err, errTree)
	require.Nil(t, raw)
	raw, err = (stoppedObservation{}).encodeDescription(scope)
	require.ErrorIs(t, err, errTree)
	require.Nil(t, raw)
}

func TestTreeDescriptionWireAndBounds(t *testing.T) {
	scope := sampleTransfer(t)
	a := reportFixture(t, scope)
	raw, err := a.encodeDescription(scope)
	require.NoError(t, err)
	want := append([]byte("fred/tree-description/v1\x00"), a.sourceSummary.scope[:]...)
	want = append(want, a.sourceSummary.digest[:]...)
	want = append(want, 0, 0, 0, 0)
	require.Equal(t, want, raw)
	plain, err := parseDescription(scope, raw)
	require.NoError(t, err)
	require.Equal(t, a.describeTree(), plain)
	a.sourceSummary.sparse = []sparseFile{{ordinal: 2, gaps: []hole{{start: 1, end: 3}}}}
	raw, err = a.encodeDescription(scope)
	require.NoError(t, err)
	want[len(want)-1] = 1
	want = append(want, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 3)
	require.Equal(t, want, raw)
	refuse := func(t *testing.T, scope migration.Transfer, b []byte) {
		t.Helper()
		d, err := parseDescription(scope, b)
		require.ErrorIs(t, err, errTree)
		require.Zero(t, d)
	}
	for i := 0; i < len(raw); i++ {
		refuse(t, scope, raw[:i])
	}
	refuse(t, scope, append(bytes.Clone(raw), 0))
	refuse(t, scope, append(bytes.Clone(raw), raw[descriptionHeader:]...))
	other := scope
	other.Epoch++
	refuse(t, other, raw)
	refuse(t, migration.Transfer{}, raw)
	for name, change := range map[string]func([]byte){
		"version":           func(b []byte) { b[0]++ },
		"scope":             func(b []byte) { b[len(descriptionVersion)]++ },
		"empty tree digest": func(b []byte) { clear(b[len(descriptionVersion)+sha256.Size : descriptionHeader-4]) },
		"extra range":       func(b []byte) { b[descriptionHeader-1] = 0 },
		"forged length":     func(b []byte) { binary.BigEndian.PutUint32(b[descriptionHeader-4:], math.MaxUint32) },
		"zero ordinal":      func(b []byte) { binary.BigEndian.PutUint32(b[descriptionHeader:], 0) },
		"ordinal overflow":  func(b []byte) { binary.BigEndian.PutUint32(b[descriptionHeader:], maxTreeEntries+1) },
		"zero length":       func(b []byte) { binary.BigEndian.PutUint64(b[descriptionHeader+4:], 3) },
		"reversed":          func(b []byte) { binary.BigEndian.PutUint64(b[descriptionHeader+4:], 4) },
		"logical cap":       func(b []byte) { binary.BigEndian.PutUint64(b[descriptionHeader+12:], uint64(maxLogicalBytes+1)) },
		"int overflow":      func(b []byte) { binary.BigEndian.PutUint64(b[descriptionHeader+12:], math.MaxUint64) },
	} {
		t.Run(name, func(t *testing.T) {
			malformed := bytes.Clone(raw)
			change(malformed)
			refuse(t, scope, malformed)
		})
	}
}

func TestTreeDescriptionHoleOrderAndBudgets(t *testing.T) {
	scope := sampleTransfer(t)
	data := reportFixture(t, scope, sparseFile{ordinal: 1, gaps: []hole{{0, 3}}}, sparseFile{ordinal: 2, gaps: []hole{{0, 5}}})
	raw, err := data.encodeDescription(scope)
	require.NoError(t, err)
	for name, pair := range map[string][2]sparseFile{
		"reordered":  {{2, []hole{{0, 2}}}, {1, []hole{{1, 3}}}},
		"duplicate":  {{1, []hole{{0, 2}}}, {1, []hole{{0, 2}}}},
		"adjacent":   {{1, []hole{{0, 2}}}, {1, []hole{{2, 4}}}},
		"overlap":    {{1, []hole{{0, 2}}}, {1, []hole{{1, 4}}}},
		"cumulative": {{1, []hole{{9, maxLogicalBytes}}}, {2, []hole{{0, 1}}}},
	} {
		t.Run(name, func(t *testing.T) {
			encoded, err := reportFixture(t, scope, pair[:]...).encodeDescription(scope)
			require.ErrorIs(t, err, errTree)
			require.Nil(t, encoded)
			malicious := bytes.Clone(raw)
			for i, file := range pair {
				body := malicious[descriptionHeader+i*descriptionRange:]
				binary.BigEndian.PutUint32(body, uint32(file.ordinal))
				binary.BigEndian.PutUint64(body[4:], uint64(file.gaps[0].start))
				binary.BigEndian.PutUint64(body[12:], uint64(file.gaps[0].end))
			}
			got, err := parseDescription(scope, malicious)
			require.ErrorIs(t, err, errTree)
			require.Zero(t, got)
		})
	}

	gaps := make([]hole, maxHoles+1)
	for i := range gaps {
		gaps[i] = hole{start: int64(2 * i), end: int64(2*i + 1)}
	}
	gaps[maxHoles-1].end = maxLogicalBytes
	full := reportFixture(t, scope, sparseFile{maxTreeEntries, gaps[:maxHoles]})
	encoded, err := full.encodeDescription(scope)
	require.NoError(t, err)
	require.Len(t, encoded, maxDescription)
	decoded, err := parseDescription(scope, encoded)
	require.NoError(t, err)
	require.Equal(t, full.describeTree(), decoded)
	_, err = parseDescription(scope, append(encoded, make([]byte, descriptionRange)...))
	require.ErrorIs(t, err, errTree)
	for _, files := range [][]sparseFile{
		{{1, nil}}, {{maxTreeEntries, gaps}}, {{1, gaps[:maxHoles]}, {2, gaps[:1]}}, {{1, []hole{{-1, 1}}}},
	} {
		got, err := reportFixture(t, scope, files...).encodeDescription(scope)
		require.ErrorIs(t, err, errTree)
		require.Nil(t, got)
	}
}
