package bootstrap

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOnlyCanonicalLocalInvocations(t *testing.T) {
	root := sha256.Sum256([]byte("stopped lease"))
	image := sha256.Sum256([]byte("qualified runtime"))
	cmd := []string{"/proc/self/fd/5", "export", hex.EncodeToString(root[:]), hex.EncodeToString(image[:])}
	env := []string{"GOMAXPROCS=2"}
	for _, tc := range []struct {
		word string
		role Role
	}{{"export", Export}, {"import", Import}} {
		cmd[1] = tc.word
		got := parseInvocation(cmd, env)
		require.Equal(t, tc.role, got.Role())
		require.Equal(t, root, got.Loan())
		require.Equal(t, image, got.Image())
		for _, args := range [][]string{nil, cmd[:3], append(slices.Clone(cmd), "--version")} {
			require.Zero(t, parseInvocation(args, env))
		}
		for _, bad := range [][]string{nil, {"GOMAXPROCS=4"}, {"GOMAXPROCS=2", "GODEBUG=bad"}, {"GOMAXPROCS=2", "GOMAXPROCS=2"}} {
			require.Zero(t, parseInvocation(cmd, bad))
		}
		for i, alternatives := range [][]string{
			{"/rsync", "/proc/self/fd/05", "/proc/self/fd/4"},
			{"", "send", "Import", "--server"},
		} {
			for _, value := range alternatives {
				args := slices.Clone(cmd)
				args[i] = value
				require.Zero(t, parseInvocation(args, env))
			}
		}
		for _, i := range []int{2, 3} {
			for _, value := range []string{"", strings.ToUpper(cmd[i]), cmd[i][1:], cmd[i] + "0", strings.Repeat("0", 64), cmd[i][:63] + "X"} {
				args := slices.Clone(cmd)
				args[i] = value
				require.Zero(t, parseInvocation(args, env))
			}
		}
	}
}
