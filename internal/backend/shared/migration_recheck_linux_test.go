package shared

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReaderStampRequiresLiveMatch(t *testing.T) {
	ctx := t.Context()
	g := workerGuard{domainContext: &workerLifetime{ctx: ctx}}
	hold := readerHold{Ordinal: 1, DeviceMajor: 8, GroupSHA256: strings.Repeat("a", 64)}
	failed := errors.New("failed worker observation")
	check := func(op context.Context, h readerHold, got string, err, want error) {
		t.Helper()
		require.ErrorIs(t, g.checkReaderStamp(op, h, got, err), want)
	}
	check(ctx, hold, hold.GroupSHA256, nil, nil)
	check(ctx, readerHold{}, "", nil, ErrTransferBusy)
	check(ctx, hold, "", nil, ErrTransferBusy)
	check(ctx, hold, strings.Repeat("b", 64), nil, ErrTransferBusy)
	check(ctx, hold, hold.GroupSHA256, failed, ErrTransferBusy)
	check(pastClaimDeadline{ctx}, hold, "", failed, context.DeadlineExceeded)
	g.domainContext = &workerLifetime{ctx: pastClaimDeadline{ctx}}
	check(ctx, hold, hold.GroupSHA256, failed, context.DeadlineExceeded)
	g = workerGuard{}
	check(ctx, hold, hold.GroupSHA256, nil, ErrTransferConflict)
}

func TestReaderRefusalHidesInspectionDetails(t *testing.T) {
	storage := errors.New("local storage path")
	err := readerRefusal{inspectionErr: storage}
	require.NotContains(t, err.Error(), storage.Error())
	require.NotErrorIs(t, err, storage)
}
