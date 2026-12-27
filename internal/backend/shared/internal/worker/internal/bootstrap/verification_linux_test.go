package bootstrap

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVerificationDisjointFromTransfer(t *testing.T) {
	stage := sha256.Sum256([]byte("populated stage"))
	description := sha256.Sum256([]byte("description"))
	args := []string{"/proc/self/fd/5", "verify", hex.EncodeToString(stage[:]), hex.EncodeToString(description[:])}
	env := []string{"GOMAXPROCS=2"}
	v, ok := parseVerification(args, env)
	require.True(t, ok)
	require.Equal(t, stage, v.Loan())
	require.Equal(t, description, v.Description())
	require.Zero(t, parseInvocation(args, env))
	reject := func(cmd, vars []string) {
		t.Helper()
		got, ok := parseVerification(cmd, vars)
		require.False(t, ok)
		require.Zero(t, got)
	}
	reject(nil, env)
	reject(args[:3], env)
	reject(append(slices.Clone(args), "extra"), env)
	reject(args, nil)
	reject(args, []string{"GOMAXPROCS=4"})
	reject(args, []string{"GOMAXPROCS=2", "EXTRA=1"})
	for i, invalid := range [][]string{
		{"", "/proc/self/fd/6", "/reader"},
		{"", "export", "import", "Verify", "--verify"},
		{"", strings.Repeat("0", 64), strings.ToUpper(args[2]), args[2][1:]},
		{"", strings.Repeat("0", 64), strings.ToUpper(args[3]), args[3] + "x"},
	} {
		for _, word := range invalid {
			bad := slices.Clone(args)
			bad[i] = word
			reject(bad, env)
		}
	}
}

func TestRecheckDisjointFromVerificationAndTransfer(t *testing.T) {
	stage := sha256.Sum256([]byte("local stage"))
	record := sha256.Sum256([]byte("active hold"))
	args := []string{"/proc/self/fd/5", "recheck", hex.EncodeToString(stage[:]), hex.EncodeToString(record[:])}
	env := []string{"GOMAXPROCS=2"}
	v, ok := parseRecheck(args, env)
	require.True(t, ok)
	require.Equal(t, stage, v.Loan())
	require.Equal(t, record, v.Record())
	require.Zero(t, parseInvocation(args, env))
	_, ok = parseVerification(args, env)
	require.False(t, ok)
	reject := func(cmd, vars []string) {
		t.Helper()
		got, ok := parseRecheck(cmd, vars)
		require.False(t, ok)
		require.Zero(t, got)
	}
	reject(args[:3], env)
	reject(append(slices.Clone(args), "extra"), env)
	reject(args, nil)
	reject(args, []string{"GOMAXPROCS=2", "A=1"})
	reject(args, []string{"GOMAXPROCS=4"})
	for i, words := range [][]string{
		{"", "/proc/self/fd/6"},
		{"", "import", "export", "verify", "Recheck"},
		{strings.Repeat("0", 64), strings.ToUpper(args[2]), args[2][1:]},
		{strings.Repeat("0", 64), strings.ToUpper(args[3]), args[3] + "x"},
	} {
		for _, word := range words {
			bad := slices.Clone(args)
			bad[i] = word
			reject(bad, env)
		}
	}
}
