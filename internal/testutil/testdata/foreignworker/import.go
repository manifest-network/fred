// Deliberately invalid. The transfer owner controls the worker domain.
package foreignworker

import "github.com/manifest-network/fred/internal/backend/shared/internal/worker"

var _ = worker.Open
