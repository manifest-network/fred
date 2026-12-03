package backend

import (
	"context"
	"sync"
)

// routedBackend is the backend this package's router tests route to: a name,
// a health answer and an optional load snapshot. The mock backend of the
// mock-backend binary lives in internal/mockbackend, which imports this
// package, so its tests cannot use it.
//
// The embedded Backend is nil: a test that needs another method overrides it,
// and a call the router is not expected to make panics.
type routedBackend struct {
	Backend
	name string

	mu    sync.Mutex
	stats *LoadStats
}

func newRoutedBackend(name string) *routedBackend {
	return &routedBackend{name: name}
}

func (b *routedBackend) Name() string { return b.name }

func (*routedBackend) Health(context.Context) error { return nil }

// SetLoadStats configures the snapshot GetLoadStats returns. Nil is a backend
// with no usable load signal.
func (b *routedBackend) SetLoadStats(stats *LoadStats) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stats = stats
}

// GetLoadStats returns a copy of the configured snapshot, or (nil, nil).
func (b *routedBackend) GetLoadStats(context.Context) (*LoadStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stats == nil {
		return nil, nil
	}
	stats := *b.stats
	return &stats, nil
}
