//go:build integration && amd64

package shared

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

// The journal has checked Err when it asks for the caller deadline.
// Cancel at that point to force the outer receipt boundary to recheck.
type receiptReplyCaller struct {
	context.Context
	released atomic.Bool
	stop     context.CancelFunc
}

func (c *receiptReplyCaller) Deadline() (time.Time, bool) {
	if c.released.Swap(false) {
		c.stop()
	}
	return c.Context.Deadline()
}

func (p admissionPair) checkReceiptReply(t *testing.T, ctx context.Context, receiver ImportReceiver, receive ReceivePrivate, fault string) error {
	t.Helper()
	recvCtx, stopRecv := context.WithCancel(ctx)
	defer stopRecv()
	caller := &receiptReplyCaller{Context: recvCtx, stop: stopRecv}
	releases, requests := 0, 0
	wrapped := func(work context.Context, scope migration.Transfer, permit ReceivePermit) (ComparedStage, error) {
		stage, err := receive(work, scope, permit)
		if err != nil {
			return ComparedStage{}, err
		}
		hold := stage.holdReceipt
		stage.holdReceipt = func(c context.Context) (func(), error) {
			release, err := hold(c)
			if err != nil {
				return release, err
			}
			return func() {
				release()
				releases++
				if fault == "cancel-on-release" {
					stopRecv()
				} else {
					caller.released.Store(true)
				}
			}, nil
		}
		return stage, nil
	}
	request := func(c context.Context, scope migration.Transfer) (migration.DrainImport, error) {
		requests++
		require.NoError(t, c.Err())
		require.Equal(t, p.scope, scope)
		return p.b.drain(t, scope), nil
	}
	err := receiver.ReceiveAndRecord(caller, wrapped, request)
	unchanged := p.unchanged(t)
	require.Error(t, receiver.ReceiveAndRecord(ctx, wrapped, request))
	unchanged()
	require.Equal(t, 1, requests)
	require.Equal(t, 1, releases)
	return err
}
