//go:build linux && !amd64

package worker

import "golang.org/x/sys/unix"

// Never apply one ABI's numbers or argument layout on another host.
func workerProgram(treeSide) []unix.SockFilter { return nil }
