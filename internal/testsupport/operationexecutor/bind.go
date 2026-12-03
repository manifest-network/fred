// Package operationexecutor binds a test's physical workflow to an operation
// settlement. Production packages must never import this package.
package operationexecutor

import (
	"context"
	"errors"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
)

// Bind binds a workflow that reports no finding and a classifier that reads
// none, through shared.BindOperationFindingExecutor: the binding the backend
// uses. A fixture seldom has a finding to report, and this spares it the two
// adapters.
func Bind[T any](
	s *shared.OperationSettlement,
	authorize substratemutation.Authorize,
	complete substratemutation.Complete,
	build func(substratemutation.Runner, shared.OperationPhysicalSubject) T,
	run func(context.Context, T, shared.OperationPhysicalSubject) error,
	classify func(context.Context, shared.OperationPhysicalSubject) (shared.OperationPhysicalEvidence, error),
) error {
	// Check before wrapping: a wrapper closure is never nil.
	if run == nil {
		return errors.New("substrate mutation workflow is required")
	}
	if classify == nil {
		return errors.New("strict exhaustive substrate classifier is required")
	}
	return shared.BindOperationFindingExecutor(s, authorize, complete, build,
		func(ctx context.Context, capability T, subject shared.OperationPhysicalSubject) (substratemutation.Accepted[substratemutation.NoFinding], error) {
			return substratemutation.Accepted[substratemutation.NoFinding]{}, run(ctx, capability, subject)
		},
		func(ctx context.Context, subject shared.OperationPhysicalSubject, _ substratemutation.Accepted[substratemutation.NoFinding]) (shared.OperationPhysicalEvidence, error) {
			return classify(ctx, subject)
		},
	)
}
