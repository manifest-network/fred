package worker

import "github.com/manifest-network/fred/internal/migration"

// Exclusive is a temporary borrow inside WithIdle. Even a copy of the
// original Idle cannot prove absence while this operation is in flight.
// Keep the domain lock, but no Go mutex, across the action.
type Exclusive struct{ activeBorrow *borrow }

type borrow struct {
	slot     *lease
	finished chan struct{}
	birth    *birthLease
	retiring bool
}

func (i Idle) WithExclusive(local migration.Peer, device Device, fn func(Exclusive) error) error {
	l := i.idleLease
	if l == nil || fn == nil {
		return ErrDomain
	}
	b := &borrow{slot: l, finished: make(chan struct{})}
	if err := b.begin(local, device); err != nil {
		return err
	}
	defer b.finish()
	return fn(Exclusive{activeBorrow: b})
}

func (b *borrow) begin(local migration.Peer, device Device) error {
	l := b.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(local, device, nil); err != nil {
		return err
	}
	l.latestReader = nil
	l.borrower = b
	return nil
}

func (b *borrow) finish() {
	l := b.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	b.retiring = true
	// A copy may have already entered the launch callback. Revoke
	// further decisions before waiting for its kernel work to finish.
	if t := b.birth; t != nil {
		l.mu.Unlock()
		<-t.returned
		l.mu.Lock()
	}
	l.borrower = nil
	close(b.finished)
}

// Check is for the current borrower only. An earlier borrower cannot
// recover authority when the same slot is lent out a second time.
func (x Exclusive) Check(local migration.Peer, device Device) (string, error) {
	b := x.activeBorrow
	if b == nil {
		return "", ErrDomain
	}
	l := b.slot
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(local, device, b); err != nil {
		return "", err
	}
	return l.owner.stamp, nil
}
