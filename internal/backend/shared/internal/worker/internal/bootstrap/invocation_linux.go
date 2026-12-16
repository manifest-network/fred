// Package bootstrap decodes the private launch contract. Its internal
// boundary excludes the backend, the transport and the custody owner.
package bootstrap

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
)

// Role selects one of the two fixed local programs.
type Role uint8

const (
	Export Role = iota + 1
	Import
)

// Invocation comes only from this process's startup parameters. It
// supplies two local expectations. Neither one grants volume access.
type Invocation struct {
	side          Role
	root, runtime [sha256.Size]byte
}

func (i Invocation) Role() Role               { return i.side }
func (i Invocation) Loan() [sha256.Size]byte  { return i.root }
func (i Invocation) Image() [sha256.Size]byte { return i.runtime }

// Current returns an inert invocation on any mismatch. No user-supplied
// paths, options, remote command line or inherited environment.
func Current() Invocation {
	return parseInvocation(os.Args, os.Environ())
}

func parseInvocation(args, env []string) Invocation {
	if len(args) != 4 || args[0] != "/proc/self/fd/5" ||
		len(env) != 1 || env[0] != "GOMAXPROCS=2" {
		return Invocation{}
	}
	var side Role
	switch args[1] {
	case "export":
		side = Export
	case "import":
		side = Import
	default:
		return Invocation{}
	}
	root, image := commitment(args[2]), commitment(args[3])
	if root == [sha256.Size]byte{} || image == [sha256.Size]byte{} {
		return Invocation{}
	}
	return Invocation{side: side, root: root, runtime: image}
}

func commitment(s string) [sha256.Size]byte {
	var out [sha256.Size]byte
	if len(s) != 2*len(out) {
		return out
	}
	if _, err := hex.Decode(out[:], []byte(s)); err != nil || hex.EncodeToString(out[:]) != s {
		return [sha256.Size]byte{}
	}
	return out
}
