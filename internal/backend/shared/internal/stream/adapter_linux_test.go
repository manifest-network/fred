package stream

import (
	"bytes"
	"os/exec"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/migration"
)

func TestRelayAdapterZeroAndForeignInputs(t *testing.T) {
	require.False(t, reflect.TypeOf(SenderPipes{}).ConvertibleTo(reflect.TypeOf(ReceiverPipes{})))
	require.False(t, reflect.TypeOf(BoundSender{}).ConvertibleTo(reflect.TypeOf(BoundReceiver{})))
	require.False(t, reflect.TypeOf(SenderExit{}).ConvertibleTo(reflect.TypeOf(Delivery{})))
	SenderPipes{}.Discard()
	ReceiverPipes{}.Discard()
	SenderExit{}.Abandon()
	_, err := (SenderPipes{}).BindSender()
	require.ErrorIs(t, err, errRelay)
	_, err = (ReceiverPipes{}).BindReceiver()
	require.ErrorIs(t, err, errRelay)
	_, err = (BoundSender{}).JoinSender(t.Context())
	require.ErrorIs(t, err, errRelay)
	_, err = (BoundReceiver{}).JoinReceiver(t.Context())
	require.ErrorIs(t, err, errRelay)
	require.ErrorIs(t, (SenderExit{}).PublishDescription(t.Context(), nil, migration.Transfer{}, nil), errRelay)
	_, err = (Delivery{}).ReadDelivery(ReceiverLink{}, nil, migration.Transfer{})
	require.ErrorIs(t, err, errRelay)

	f := newPair(t)
	a, b := f.connect(t, t.Context())
	p, q := readyLinks(t, f, a, b)
	otherA, otherB := newPair(t).connect(t, t.Context())
	left, right := pipeHelper(t, "sender"), pipeHelper(t, "receiver")
	_, err = p.PrepareSender(otherA, f.a, left)
	require.ErrorIs(t, err, errRelay)
	_, err = q.PrepareReceiver(otherB, f.b, right)
	require.ErrorIs(t, err, errRelay)
	_, err = p.PrepareSender(a, f.b, left)
	require.ErrorIs(t, err, errRelay)
	_, err = q.PrepareReceiver(b, f.a, right)
	require.ErrorIs(t, err, errRelay)
	for _, cmd := range []*exec.Cmd{left, right} {
		require.Nil(t, cmd.Process)
		require.Nil(t, cmd.Stdin)
		require.Nil(t, cmd.Stdout)
	}
	send, err := p.PrepareSender(a, f.a, left)
	require.NoError(t, err)
	defer send.Discard()
	recv, err := q.PrepareReceiver(b, f.b, right)
	require.NoError(t, err)
	defer recv.Discard()
	_, err = send.BindSender()
	require.ErrorIs(t, err, errRelay)
	_, err = recv.BindReceiver()
	require.ErrorIs(t, err, errRelay)
	send.Discard()
	recv.Discard()
	checkClosedPipes(t, send.wiredExport)
	checkClosedPipes(t, recv.wiredImport)
	require.Nil(t, left.Process)
	require.Nil(t, right.Process)
}

func TestRelayAdapterAfterProcessExit(t *testing.T) {
	for _, scenario := range []string{"joined", "missing", "invalid", "failed"} {
		t.Run(scenario, func(t *testing.T) {
			f := newPair(t)
			a, b := f.connect(t, t.Context())
			p, q := readyLinks(t, f, a, b)
			mode := "sender"
			if scenario == "failed" {
				mode = "fail-sender"
			}
			left, right := pipeHelper(t, mode), pipeHelper(t, "receiver")
			send, err := p.PrepareSender(a, f.a, left)
			require.NoError(t, err)
			defer send.Discard()
			recv, err := q.PrepareReceiver(b, f.b, right)
			require.NoError(t, err)
			defer recv.Discard()
			require.NoError(t, left.Start())
			sender, err := send.BindSender()
			require.NoError(t, err)
			_, err = send.BindSender()
			require.ErrorIs(t, err, errRelay)
			require.NoError(t, right.Start())
			receiver, err := recv.BindReceiver()
			require.NoError(t, err)
			_, err = recv.BindReceiver()
			require.ErrorIs(t, err, errRelay)
			type result struct {
				receipt Delivery
				err     error
			}
			got := make(chan result, 1)
			ctx := t.Context()
			go func() {
				receipt, err := receiver.JoinReceiver(ctx)
				got <- result{receipt, err}
			}()
			exit, err := sender.JoinSender(ctx)
			defer exit.Abandon()
			checkReaped(t, send.wiredExport)
			if scenario == "failed" {
				require.ErrorIs(t, err, errRelay)
				require.Zero(t, exit)
			} else {
				require.NoError(t, err)
				_, err = sender.JoinSender(ctx)
				require.ErrorIs(t, err, errRelay)
			}
			desc := bytes.Repeat([]byte("observation"), 10000)
			switch scenario {
			case "missing":
				exit.Abandon()
			case "invalid":
				require.ErrorIs(t, exit.PublishDescription(ctx, left, f.transfer, nil), errRelay)
			case "joined":
				require.ErrorIs(t, exit.PublishDescription(ctx, right, f.transfer, desc), errRelay)
				require.ErrorIs(t, exit.PublishDescription(ctx, left, migration.Transfer{}, desc), errRelay)
				attempts := make(chan error, 2)
				for range 2 {
					go func(copyExit SenderExit) { attempts <- copyExit.PublishDescription(ctx, left, f.transfer, desc) }(exit)
				}
				first, second := <-attempts, <-attempts
				if second == nil {
					first, second = second, first
				}
				require.NoError(t, first)
				require.ErrorIs(t, second, errRelay)
				exit.Abandon()
			}
			resultB := <-got
			checkReaped(t, recv.wiredImport)
			if scenario != "joined" {
				require.ErrorIs(t, resultB.err, errRelay)
				require.Zero(t, resultB.receipt)
				require.ErrorIs(t, exit.PublishDescription(ctx, left, f.transfer, desc), errRelay)
				return
			}
			require.NoError(t, resultB.err)
			delivered := resultB.receipt
			_, err = delivered.ReadDelivery(q, left, f.transfer)
			require.ErrorIs(t, err, errRelay)
			_, err = delivered.ReadDelivery(q, right, migration.Transfer{})
			require.ErrorIs(t, err, errRelay)
			_, err = delivered.ReadDelivery(ReceiverLink{}, right, f.transfer)
			require.ErrorIs(t, err, errRelay)
			_ = a.Close()
			_ = b.Close()
			otherA, otherB := f.connect(t, t.Context())
			_, otherQ := readyLinks(t, f, otherA, otherB)
			_, err = delivered.ReadDelivery(otherQ, right, f.transfer)
			require.ErrorIs(t, err, errRelay)
			data, err := delivered.ReadDelivery(q, right, f.transfer)
			require.NoError(t, err)
			require.Equal(t, desc, data)
			clear(data)
			again, err := delivered.ReadDelivery(q, right, f.transfer)
			require.NoError(t, err)
			require.Equal(t, desc, again)
			_, err = receiver.JoinReceiver(ctx)
			require.ErrorIs(t, err, errRelay)
		})
	}
}
