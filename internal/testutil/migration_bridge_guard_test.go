package testutil

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// The helper has no path, dial, shell, launch or configuration API.
// Check function values too. Allow NewFile only on the two literal
// inherited slots and fcntl only to read the current descriptor mode.
func bridgeViolations(file *ast.File) []string {
	var bad []string
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || spec.Name != nil || !slices.Contains([]string{"io", "os", "golang.org/x/sys/unix"}, path) {
			bad = append(bad, spec.Path.Value)
		}
	}
	checked := map[*ast.SelectorExpr]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			s, ok := node.Fun.(*ast.SelectorExpr)
			if !ok {
				break
			}
			switch {
			case s.Sel.Name == "NewFile" && len(node.Args) == 2:
				lit, ok := node.Args[0].(*ast.BasicLit)
				checked[s] = ok && lit.Kind == token.INT && (lit.Value == "3" || lit.Value == "4")
			case s.Sel.Name == "FcntlInt" && len(node.Args) == 3:
				op, ok := node.Args[1].(*ast.SelectorExpr)
				checked[s] = ok && op.Sel.Name == "F_GETFL"
			}
		case *ast.SelectorExpr:
			if checked[node] {
				break
			}
			switch node.Sel.Name {
			case "Args", "Exit", "Stdin", "Stdout", "Reader", "Writer", "CopyBuffer",
				"Stat_t", "Statfs_t", "F_GETFL", "Fstat", "Fstatfs", "Dev", "Ino", "Mode", "Type",
				"S_IFMT", "S_IFIFO", "S_IFSOCK", "PIPEFS_MAGIC", "O_PATH", "O_NONBLOCK",
				"O_DIRECT", "O_ASYNC", "O_ACCMODE", "O_RDONLY", "O_WRONLY", "O_RDWR":
			default:
				bad = append(bad, node.Sel.Name)
			}
		}
		return true
	})
	return bad
}

func TestMigrationBridgeHasOnlyInheritedStreams(t *testing.T) {
	root := repoRoot(t)
	count := 0
	walkGoFiles(t, filepath.Join(root, "internal/backend/shared/cmd/fred-rsync-bridge"), root,
		func(path string, file *ast.File, _ *token.FileSet) {
			count++
			require.Empty(t, bridgeViolations(file), path)
		})
	require.Positive(t, count)
	f, err := parser.ParseFile(token.NewFileSet(), "misuse.go", `package main
import (
 "os/exec"
 "net"
 . "os"
 alias "golang.org/x/sys/unix"
)
func breach() {
 _ = exec.Command
 _ = os.Open
 _ = os.Getenv
 _ = os.NewFile
 _ = os.NewFile(slot, "untrusted")
 _ = unix.FcntlInt(fd, unix.F_SETFL, 0)
 _ = unix.Socket
 _ = net.Dial
}
`, parser.SkipObjectResolution)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{`"os/exec"`, `"net"`, `"os"`, `"golang.org/x/sys/unix"`,
		"Command", "Open", "Getenv", "NewFile", "NewFile", "FcntlInt", "F_SETFL", "Socket", "Dial"}, bridgeViolations(f))
}
