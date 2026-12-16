package testutil

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The helper has no path, dial, shell, launch or configuration API.
// Check function values too. Allow NewFile only on the two literal
// inherited slots and fcntl only to read the current descriptor mode.
func bridgeViolations(file *ast.File) []string {
	var bad []string
	imports := make(map[string]bool)
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || spec.Name != nil || !slices.Contains([]string{"io", "os", "golang.org/x/sys/unix"}, path) {
			bad = append(bad, spec.Path.Value)
			continue
		}
		imports[filepath.Base(path)] = true
	}
	base := func(x ast.Expr, name string) bool {
		id, ok := x.(*ast.Ident)
		return ok && id.Name == name && imports[name]
	}
	packages := make(map[*ast.Ident]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		if s, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := s.X.(*ast.Ident); ok && imports[id.Name] {
				packages[id] = true
			}
		}
		return true
	})
	// Only the slot-four handle may be closed. Require its unique
	// top-level declaration in main, then account for every use of out
	// to reject shadowing, reassignment and indirect replacement.
	output := map[*ast.Ident]bool{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name.Name != "main" || fn.Body == nil {
			continue
		}
		for _, stmt := range fn.Body.List {
			assign, ok := stmt.(*ast.AssignStmt)
			if !ok || assign.Tok != token.DEFINE || len(assign.Lhs) != 1 || len(assign.Rhs) != 1 {
				continue
			}
			id, ok := assign.Lhs[0].(*ast.Ident)
			call, invoked := assign.Rhs[0].(*ast.CallExpr)
			if !ok || id.Name != "out" || !invoked || len(call.Args) != 2 {
				continue
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			slot, literal := call.Args[0].(*ast.BasicLit)
			if ok && base(sel.X, "os") && sel.Sel.Name == "NewFile" && literal && slot.Kind == token.INT && slot.Value == "4" && len(output) == 0 {
				output[id] = true
			}
		}
	}
	bound := len(output) == 1
	allowOutput := func(x ast.Expr) bool {
		id, ok := x.(*ast.Ident)
		if !bound || !ok || id.Name != "out" {
			return false
		}
		output[id] = true
		return true
	}
	checked := map[*ast.SelectorExpr]bool{}
	ast.Inspect(file, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if node.Body == nil {
				bad = append(bad, "external function")
			}
		case *ast.BinaryExpr:
			if node.Op == token.EQL {
				allowOutput(node.X)
			}
		case *ast.Ident:
			if node.Name == "out" && !output[node] {
				bad = append(bad, "out")
			}
			// A declared name, parameter or short assignment could
			// otherwise shadow a trusted package receiver.
			if imports[node.Name] && !packages[node] {
				bad = append(bad, node.Name)
			}
		case *ast.CallExpr:
			if id, ok := node.Fun.(*ast.Ident); ok && id.Name == "forward" && len(node.Args) == 2 {
				allowOutput(node.Args[0])
			}
			s, ok := node.Fun.(*ast.SelectorExpr)
			if !ok {
				break
			}
			switch {
			case s.Sel.Name == "NewFile" && len(node.Args) == 2:
				lit, ok := node.Args[0].(*ast.BasicLit)
				checked[s] = base(s.X, "os") && ok && lit.Kind == token.INT && (lit.Value == "3" || lit.Value == "4")
			case s.Sel.Name == "FcntlInt" && len(node.Args) == 3:
				op, ok := node.Args[1].(*ast.SelectorExpr)
				checked[s] = base(s.X, "unix") && ok && base(op.X, "unix") && op.Sel.Name == "F_GETFL"
			case s.Sel.Name == "GetsockoptInt" && len(node.Args) == 3:
				level, l := node.Args[1].(*ast.SelectorExpr)
				op, o := node.Args[2].(*ast.SelectorExpr)
				checked[s] = base(s.X, "unix") && l && base(level.X, "unix") && level.Sel.Name == "SOL_SOCKET" &&
					o && base(op.X, "unix") && slices.Contains([]string{"SO_DOMAIN", "SO_TYPE", "SO_ACCEPTCONN"}, op.Sel.Name)
			case s.Sel.Name == "Close" && len(node.Args) == 0:
				checked[s] = allowOutput(s.X)
			}
		case *ast.SelectorExpr:
			if checked[node] {
				break
			}
			switch node.Sel.Name {
			case "Args", "Exit", "Stdin", "Stdout", "Reader", "Writer", "CopyBuffer",
				"Stat_t", "Statfs_t", "F_GETFL", "Fstat", "Fstatfs", "Dev", "Ino", "Mode", "Type",
				"S_IFMT", "S_IFIFO", "S_IFSOCK", "PIPEFS_MAGIC", "O_PATH", "O_NONBLOCK",
				"SOL_SOCKET", "SO_DOMAIN", "SO_TYPE", "SO_ACCEPTCONN", "AF_UNIX", "SOCK_STREAM", "socket",
				"O_DIRECT", "O_ASYNC", "O_ACCMODE", "O_RDONLY", "O_WRONLY", "O_RDWR":
			default:
				bad = append(bad, node.Sel.Name)
			}
		}
		return true
	})
	return bad
}

func bridgeSourceOnly(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) == 0 {
		return false
	}
	for _, e := range entries {
		if !e.Type().IsRegular() || !strings.HasSuffix(e.Name(), ".go") {
			return false
		}
	}
	return true
}

func TestMigrationBridgeHasOnlyInheritedStreams(t *testing.T) {
	root := repoRoot(t)
	count := 0
	dir := filepath.Join(root, "internal/backend/shared/cmd/fred-rsync-bridge")
	require.True(t, bridgeSourceOnly(dir))
	walkGoFiles(t, dir, root,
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

func TestMigrationBridgeRejectsHiddenOperations(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bridge.go"), nil, 0o600))
	require.True(t, bridgeSourceOnly(dir))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "other.s"), nil, 0o600))
	require.False(t, bridgeSourceOnly(dir))
	f, err := parser.ParseFile(token.NewFileSet(), "other.go", `package main
import ("os"; "golang.org/x/sys/unix")
func external()
func breach() {
 _ = fake.NewFile(3, "hidden")
 _ = fake.FcntlInt(fd, unix.F_GETFL, 0)
 _ = unix.FcntlInt(fd, struct{ F_GETFL int }{4}.F_GETFL, 0)
 _ = unix.GetsockoptInt(fd, unix.SOL_SOCKET, fake.SO_TYPE)
 _ = unix.GetsockoptInt(fd, fake.SOL_SOCKET, unix.SO_TYPE)
 _ = fake.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
 os := fake
 _ = os.NewFile(3, "hidden")
 unix := fake
 _ = unix.FcntlInt(fd, unix.F_GETFL, 0)
}
`, parser.SkipObjectResolution)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"external function", "NewFile", "FcntlInt", "FcntlInt", "GetsockoptInt", "GetsockoptInt", "GetsockoptInt", "os", "unix"}, bridgeViolations(f))
}

func TestBridgeCloseOnlyOnSlotFour(t *testing.T) {
	for _, src := range []string{
		`out:=os.Stdin; out.Close()`,
		`out:=os.NewFile(3,"input"); out.Close()`,
		`out:=os.NewFile(4,"output"); out=os.Stdin; out.Close()`,
		`out:=os.NewFile(4,"output"); func(out *os.File){out.Close()}(os.Stdin)`,
		`out:=os.NewFile(4,"output"); {out:=os.Stdin; out.Close()}`,
		`out:=os.NewFile(4,"output"); p:=&out; *p=os.Stdin; out.Close()`,
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "swap.go", `package main; import "os"; func main(){`+src+`}`, parser.SkipObjectResolution)
		require.NoError(t, err)
		require.Contains(t, bridgeViolations(f), "out", src)
	}
}

func TestBridgeMethodCannotBindMainOutput(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "method.go", `package main
 import "os"
 type T struct{}
 func main(){}
 func (T) main(){out:=os.NewFile(4,"output"); out.Close()}
 `, parser.SkipObjectResolution)
	require.NoError(t, err)
	require.Contains(t, bridgeViolations(f), "out")
}
