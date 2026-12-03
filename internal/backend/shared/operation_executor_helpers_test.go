package shared

import (
	"context"
	"errors"

	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
)

// bindOperationSubstrateExecutor binds a workflow that reports no finding and
// a classifier that reads none, through BindOperationFindingExecutor: the
// binding the backend uses. Tests of other packages have the same helper in
// internal/testsupport/operationexecutor.
func bindOperationSubstrateExecutor[T any](
	s *OperationSettlement,
	authorize substratemutation.Authorize,
	complete substratemutation.Complete,
	build func(substratemutation.Runner, OperationPhysicalSubject) T,
	run func(context.Context, T, OperationPhysicalSubject) error,
	classify func(context.Context, OperationPhysicalSubject) (OperationPhysicalEvidence, error),
) error {
	// Check before wrapping: a wrapper closure is never nil.
	if run == nil {
		return errors.New("substrate mutation workflow is required")
	}
	if classify == nil {
		return errors.New("strict exhaustive substrate classifier is required")
	}
	return BindOperationFindingExecutor(s, authorize, complete, build,
		func(ctx context.Context, capability T, subject OperationPhysicalSubject) (substratemutation.Accepted[substratemutation.NoFinding], error) {
			return substratemutation.Accepted[substratemutation.NoFinding]{}, run(ctx, capability, subject)
		},
		func(ctx context.Context, subject OperationPhysicalSubject, _ substratemutation.Accepted[substratemutation.NoFinding]) (OperationPhysicalEvidence, error) {
			return classify(ctx, subject)
		},
	)
}
