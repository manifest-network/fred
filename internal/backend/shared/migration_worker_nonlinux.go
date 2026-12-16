//go:build !linux

package shared

import "github.com/manifest-network/fred/internal/migration"

// Journals can describe potentially active work. Without the original
// kernel domain we cannot prove that a claimed worker has drained.
type workerGuard struct{}

func (workerGuard) checkWorker(migration.Peer) (string, error) {
	return "", ErrTransferBusy
}
