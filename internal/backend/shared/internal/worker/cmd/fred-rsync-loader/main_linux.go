// Command fred-rsync-loader runs only in a disposable child. Exit
// immediately after local verification or a failed rsync exec.
package main

import (
	"os"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

func main() {
	if inv, ok := bootstrap.CurrentVerification(); ok {
		if worker.RunStageReader(inv) != nil {
			os.Exit(1)
		}
		return
	}
	if inv, ok := bootstrap.CurrentRecheck(); ok {
		if worker.RunRecoveryReader(inv) != nil {
			os.Exit(1)
		}
		return
	}
	worker.RunRsyncLoader(bootstrap.Current())
	os.Exit(1)
}
