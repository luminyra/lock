package lock

import (
	"context"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Lease is a name held by this process. It renews itself in the background
// until [Lease.Release], which must be called, or until it is lost. A lease
// that was lost never becomes valid again. It is safe for concurrent use.
//
// A Lease does not stop work that goes on after it ended: see the package
// documentation for the use of [Lease.Token].
type Lease struct {
	client *Client
	name   string
	owner  string
	token  int64

	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer   // runs expire when the lease is no longer proven
	idle   chan struct{} // closed when the renewals have stopped
	freed  atomic.Bool

	mu    sync.Mutex
	until time.Time // proven until then, on the local monotonic clock
	last  error     // why the last renewal failed
}

// newLease starts the lease, or returns nil if it is already over.
func newLease(ctx context.Context, c *Client, name, owner string, token int64, until time.Time) *Lease {
	left := time.Until(until)
	if left <= 0 {
		return nil
	}
	l := &Lease{client: c, name: name, owner: owner, token: token, until: until, idle: make(chan struct{})}
	l.ctx, l.cancel = context.WithCancelCause(context.WithoutCancel(ctx))
	// The timer is apart from the renewals, so that a store that does not
	// return cannot keep the lease alive.
	l.mu.Lock()
	l.timer = time.AfterFunc(left, l.expire)
	l.mu.Unlock()
	go l.renew()
	return l
}

// Name returns the name the lease is on.
func (l *Lease) Name() string { return l.name }

// Token returns the fencing token: greater than that of every earlier lease
// on the name. Pass it along with each write to the resource that the lock
// protects, and have the resource refuse a token lower than the highest it
// has seen.
func (l *Lease) Token() int64 { return l.token }

// Context returns a context that ends as soon as the process can no longer
// prove that it holds the name, Config.Margin before the store may give it to
// someone else, or when the lease is released. Its cause wraps [ErrLost] or
// [ErrReleased]. It carries the values of the context the lease was acquired
// with, but not its cancellation or deadline.
func (l *Lease) Context() context.Context { return l.ctx }

// Held reports whether the lease is still proven right now. Unlike
// Context().Err(), which depends on a timer that may run late after the
// process was suspended, it reads the clock. The answer may be outdated by
// the time the caller acts on it.
func (l *Lease) Held() bool { return l.check() == nil }

// check returns why the lease ended, or nil if it is proven.
func (l *Lease) check() error {
	l.mu.Lock()
	over := !time.Now().Before(l.until)
	l.mu.Unlock()
	if over {
		l.lose(nil)
	}
	if l.ctx.Err() != nil {
		return context.Cause(l.ctx)
	}
	return nil
}

// Release stops the renewals, ends Context and gives the name back, so that
// others need not wait for the lease to expire. It never frees the name while
// another owner holds it, and returns nil if the lease had already been
// released or lost. Stop using the protected resource before calling it.
//
// Release takes no context, so that it works in a defer after the caller's
// context ended; it gives up after a few seconds. After an error the name is
// free once the TTL has passed, and Release may be called again.
func (l *Lease) Release() error {
	l.cancel(ErrReleased)
	l.mu.Lock()
	l.timer.Stop()
	l.mu.Unlock()
	if l.freed.Load() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(l.ctx), min(l.client.ttl, releaseTimeout))
	defer cancel()
	select {
	case <-l.idle:
	case <-ctx.Done():
		return fmt.Errorf("lock: release %q: a renewal does not return: %w", l.name, ctx.Err())
	}
	if err := l.client.store.Release(ctx, l.name, l.owner); err != nil {
		return fmt.Errorf("lock: release %q: %w", l.name, err)
	}
	l.freed.Store(true)
	return nil
}

// lose ends the lease as lost. It has no effect on one that already ended.
func (l *Lease) lose(cause error) {
	err := fmt.Errorf("lock: %q with token %d: %w", l.name, l.token, ErrLost)
	if cause == nil {
		l.mu.Lock()
		cause = l.last
		l.mu.Unlock()
	}
	if cause != nil && !errors.Is(cause, ErrLost) {
		err = fmt.Errorf("%w: not renewed in time: %w", err, cause)
	}
	l.cancel(err)
}

// expire runs when the timer fires. A renewal may have moved the end of the
// lease in the meantime.
func (l *Lease) expire() {
	l.mu.Lock()
	left := time.Until(l.until)
	if left > 0 && l.ctx.Err() == nil {
		l.timer.Reset(left)
	}
	l.mu.Unlock()
	if left <= 0 {
		l.lose(nil)
	}
}

// extend records that the store confirmed a renewal sent at start. It
// reports false if that came too late.
func (l *Lease) extend(start time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ctx.Err() != nil || !time.Now().Before(l.until) {
		return false // the context ends or has ended: no way back
	}
	l.until = start.Add(l.client.usable)
	l.last = nil
	l.timer.Reset(time.Until(l.until))
	return true
}

// renew renews the lease until it ends.
func (l *Lease) renew() {
	defer close(l.idle)
	// A lease is renewed a third into its proven time, counted like that time
	// from before the last confirmed request. Three tries then fit into the
	// rest even if each of them hangs: 1/3 + 3 timeouts of 1/6 + 2 pauses of
	// 1/24 is 11/12. Only an acquisition that took longer than a third
	// leaves less.
	every := l.client.usable / 3
	timeout := every / 2
	pause := max(every-time.Since(l.until.Add(-l.client.usable)), 0)
	for {
		// Leases taken together should not be renewed together.
		sleep(l.ctx, pause-mathrand.N(pause/8+1))
		if l.ctx.Err() != nil {
			return
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(l.ctx, timeout)
		err := l.client.store.Renew(ctx, l.name, l.owner, l.client.ttl)
		cancel()
		switch {
		case err == nil:
			if !l.extend(start) {
				l.lose(nil)
				return
			}
			pause = max(every-time.Since(start), 0)
		case errors.Is(err, ErrLost):
			l.lose(err)
			return
		case l.ctx.Err() != nil:
			return
		default:
			// The store may have renewed the lease or not. Only a
			// confirmed renewal counts, so the end stays where it was.
			err = fmt.Errorf("lock: renew %q: %w", l.name, err)
			l.mu.Lock()
			l.last = err
			l.mu.Unlock()
			l.client.onError(l.name, err)
			// A try that hung has used up its pause, or most of it.
			pause = max(every/4-time.Since(start), every/8)
		}
	}
}
