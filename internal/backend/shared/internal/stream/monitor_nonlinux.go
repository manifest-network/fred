//go:build !linux

package stream

import "context"

// Never run the pumps without a supported disconnect monitor.
func (*session) monitorPipes(context.Context, context.CancelFunc) (func(), func() error, error) {
	return nil, nil, errRelay
}
