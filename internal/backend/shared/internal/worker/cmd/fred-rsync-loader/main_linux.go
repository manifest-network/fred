// Command fred-rsync-loader runs only in a disposable child. Exit
// immediately on every return including a failed final exec.
package main

import (
	"os"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

func main() {
	worker.RunRsyncLoader(bootstrap.Current())
	os.Exit(1)
}
