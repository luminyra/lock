package lock

import (
	"context"
	"errors"
	"fmt"
)

// Do takes name as [Client.Lock] does, runs fn while holding it and releases
// it when fn has returned or panicked.
//
// The context of fn ends with ctx, and as soon as the lease can no longer be
// proven; fn should then stop. Do waits for fn in any case. token is the
// fencing token of the lease, see [Lease.Token].
//
// Do returns fn's error. If the lease was lost while fn ran, the returned
// error also wraps [ErrLost], even if fn returned nil: its work may have
// overlapped with that of another holder. A failure to release the name goes
// to Config.OnError, since fn's work is done.
func (c *Client) Do(ctx context.Context, name string, fn func(ctx context.Context, token int64) error) error {
	lease, err := c.Lock(ctx, name)
	if err != nil {
		return err
	}
	return join(lease.run(ctx, fn))
}

// TryDo is [Client.Do] without waiting: it fails with [ErrHeld], and does not
// call fn, if another owner holds name.
func (c *Client) TryDo(ctx context.Context, name string, fn func(ctx context.Context, token int64) error) error {
	lease, err := c.TryLock(ctx, name)
	if err != nil {
		return err
	}
	return join(lease.run(ctx, fn))
}

// Lead elects a leader: it campaigns for name and runs fn while this process
// leads. When the leadership is lost, the context of fn ends; Lead waits for
// fn to return and then campaigns again, so that at most one fn runs in one
// Lead call. Errors of the store do not end the campaign: they go to
// Config.OnError and Lead tries again.
//
// If fn returns while it still leads, Lead gives up the leadership and
// returns fn's error. When ctx ends, Lead waits for fn, gives up the
// leadership and returns nil, or fn's error if that is not merely the end of
// ctx.
//
// As with any lease, a former leader may go on for a while before it notices:
// write with token, see [Lease.Token].
func (c *Client) Lead(ctx context.Context, name string, fn func(ctx context.Context, token int64) error) error {
	for {
		lease, err := c.wait(ctx, name, true)
		if err != nil {
			if ctx.Err() != nil && !errors.Is(err, ErrInvalid) {
				return nil
			}
			return err
		}
		err, lost := lease.run(ctx, fn)
		if ctx.Err() != nil {
			if errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx)) || errors.Is(err, ErrLost) {
				return nil
			}
			return err
		}
		if lost == nil {
			return err
		}
		c.onError(name, join(err, lost))
	}
}

// run calls fn while the lease is held, then releases it. lost is set if the
// lease was lost before fn returned.
func (l *Lease) run(ctx context.Context, fn func(ctx context.Context, token int64) error) (err, lost error) {
	defer func() {
		if err := l.Release(); err != nil {
			l.client.onError(l.name, err)
		}
	}()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(l.ctx, func() { cancel(context.Cause(l.ctx)) })
	defer stop()
	err = fn(ctx, l.token)
	return err, l.check()
}

// join adds the loss of the lease to fn's error.
func join(err, lost error) error {
	switch {
	case lost == nil:
		return err
	case err == nil || errors.Is(err, context.Canceled):
		return lost
	case errors.Is(err, ErrLost):
		return err
	}
	return fmt.Errorf("%w: %w", err, lost)
}
