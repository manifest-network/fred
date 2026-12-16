// Deliberately invalid. Even the custody owner cannot enter the loader.
package foreignloader

import (
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap"
)

func bypass() {
	worker.RunRsyncLoader(bootstrap.Current())
}
