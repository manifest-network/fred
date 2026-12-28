package chain

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// Return a seemingly valid RPC reply after the five-second read budget.
// Only an earlier caller deadline may surface as DeadlineExceeded.
func TestLeaseCreationReadDeadlines(t *testing.T) {
	for _, at := range []string{"transaction", "block"} {
		for _, owner := range []string{"reader", "caller"} {
			t.Run(at+"/"+owner, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newCreationFixture(t)
					stall := func() { time.Sleep(6 * time.Second) }
					blocks := 0
					if at == "transaction" {
						f.afterResult = stall
					} else {
						f.afterBlock = stall
						blocks = 1
					}
					limit, want := time.Minute, ErrCreationUnavailable
					if owner == "caller" {
						limit, want = time.Second, context.DeadlineExceeded
					}
					ctx, stop := context.WithTimeout(t.Context(), limit)
					defer stop()
					f.refuses(t, ctx, want, 1, blocks)
					require.Equal(t, owner == "caller", ctx.Err() != nil)
				})
			})
		}
	}
}

func TestPendingPairReadDeadlines(t *testing.T) {
	for at := 1; at <= 5; at++ {
		for _, owner := range []string{"reader", "caller"} {
			t.Run(strconv.Itoa(at)+"/"+owner, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := newPendingFixture(t)
					f.after = func(call int) {
						if call == at {
							time.Sleep(6 * time.Second)
						}
					}
					limit, want := time.Minute, ErrPendingUnavailable
					if owner == "caller" {
						limit, want = time.Second, context.DeadlineExceeded
					}
					ctx, stop := context.WithTimeout(t.Context(), limit)
					defer stop()
					f.refuse(t, ctx, want, at)
					require.Equal(t, owner == "caller", ctx.Err() != nil)
				})
			})
		}
	}
}
