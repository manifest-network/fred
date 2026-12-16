//go:build integration && amd64

package worker

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/testutil"
)

// Cancel only the test command at the final grant check. Start observes
// its own context before forking. Check mutex ownership from inside
// that call, with no timer, syscall override or production test hook.
type creationProbe struct {
	context.Context
	stop                      context.CancelFunc
	command                   *loaderCommand
	armed, observed, unlocked bool
}

func (p *creationProbe) holdsClaim(ctx context.Context, c *loaderCommand) bool {
	return liveDeadline(ctx) && p.command == c
}

func (p *creationProbe) beforeCreation(*loaderCommand) error {
	p.armed = true
	p.stop()
	return nil
}

func (p *creationProbe) Done() <-chan struct{} {
	if p.armed {
		p.observed = true
		m := &p.command.commandBirth.birthOwner.slot.mu
		if m.TryLock() {
			p.unlocked = true
			m.Unlock()
		}
	}
	return p.Context.Done()
}

func TestIntegration_WorkerCreationGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	scope := sampleTransfer(t)
	local := scope.Source.Intent.Source
	dir := filepath.Join(testutil.SetupXFSLoopback(t), "source")
	a := observeAnchor(t, treeFixtureIn(t, dir))
	cfg := commandRelease(t, stoppedTree)
	d, device := commandDomain(t, local, a)
	for _, name := range []string{"start", "foreign-number", "no-placement", "foreign-pidfd", "returned"} {
		t.Run(name, func(t *testing.T) {
			child, stop := context.WithCancel(ctx)
			defer stop()
			probe := &creationProbe{Context: child, stop: stop}
			var slot birthSlot
			var plan *loaderCommand
			defer func() { plan.discardCommand() }()
			require.NoError(t, d.WithIdle(ctx, local, device, func(i Idle) error {
				return i.WithExclusive(local, device, func(x Exclusive) error {
					return x.withBirth(local, device, func(s birthSlot) error {
						slot = s
						var err error
						plan, err = s.prepareCommand(probe, cfg, stoppedTree, scope, a)
						require.NoError(t, err)
						probe.command = plan
						attr := plan.privateCommand.SysProcAttr
						switch name {
						case "returned":
							return nil
						case "foreign-number":
							attr.CgroupFD++
						case "no-placement":
							attr.UseCgroupFD = false
						case "foreign-pidfd":
							value := -1
							attr.PidFD = &value
						}
						_, err = s.startLoader(ctx, plan, probe)
						if name == "start" {
							require.ErrorIs(t, err, errIsolation)
							require.True(t, probe.observed)
							require.False(t, probe.unlocked)
						} else {
							require.ErrorIs(t, err, ErrDomain)
							require.False(t, probe.armed)
						}
						return nil
					})
				})
			}))
			// Retain all input handles across return so that revocation
			// alone must stop a stale, previously unused command.
			_, err := slot.startLoader(ctx, plan, probe)
			require.ErrorIs(t, err, errRootLoan)
			require.Equal(t, name != "returned", plan.creationSpent)
			require.Equal(t, name == "start", probe.armed)
			require.Nil(t, plan.privateCommand.Process)
			plan.discardCommand()
			requireDiscarded(t, plan)
		})
	}
}
