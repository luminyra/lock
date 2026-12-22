package lock

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand/v2"
	"time"
	"unicode"
	"unicode/utf8"
)

// Errors reported by a [Client], a [Lease] and a [Store]. Test for them with
// errors.Is.
var (
	// ErrHeld reports that another owner holds the name.
	ErrHeld = errors.New("held by another owner")
	// ErrLost reports a lease that ended before it was released, or whose
	// ownership can no longer be proven.
	ErrLost = errors.New("lease lost")
	// ErrReleased is the cause of a [Lease.Context] that ended because the
	// lease was released.
	ErrReleased = errors.New("lease released")
	// ErrInvalid reports an unusable argument or configuration.
	ErrInvalid = errors.New("invalid argument")
)

// Defaults of a [Config].
const (
	DefaultTTL  = 30 * time.Second
	DefaultPoll = time.Second
)

// Limits checked by the [Client].
const (
	// MinTTL is the shortest Config.TTL. A shorter lease would not outlive
	// an ordinary pause of a process or a slow round trip.
	MinTTL = 100 * time.Millisecond
	// MaxName is the longest name of a lock, in bytes.
	MaxName = 255
)

// releaseTimeout bounds a release, and with cleanupTimeout the attempt to
// take back an acquisition whose outcome is unknown. A lease that cannot be
// released ends by itself.
const (
	releaseTimeout = 5 * time.Second
	cleanupTimeout = time.Second
)

// Config configures a [Client]. The zero value is valid.
type Config struct {
	// TTL is how long the store keeps a lease that is not renewed: how
	// long a name stays taken after its holder crashed. Zero means
	// DefaultTTL; at least MinTTL.
	TTL time.Duration

	// Margin is how long before the store may give the name to someone else
	// a Lease that could not be renewed ends its Context. It is the time the
	// work has to stop, and it absorbs the difference in speed between the
	// clocks of the process and the store. Zero means a fifth of TTL. It
	// must be shorter than TTL.
	Margin time.Duration

	// Poll is the longest pause between two attempts of Lock, Do and Lead to
	// take a name that is held. The pauses start at a sixteenth of it, double
	// up to it and are jittered. Zero means DefaultPoll.
	Poll time.Duration

	// OnError receives the errors that the Client handles by itself: a
	// renewal or a campaign that it tries again, a release after Do, TryDo
	// or Lead that failed, a leadership that was lost. It is called from
	// several goroutines, possibly at once, and must not block. Nil logs a
	// warning to slog.Default.
	OnError func(name string, err error)
}

// Client takes leases on names in a [Store]. Create it with [New]. It holds
// no resources of its own and is safe for concurrent use.
type Client struct {
	store   Store
	ttl     time.Duration
	usable  time.Duration // how long a lease is proven after a request for it was sent
	poll    time.Duration
	onError func(name string, err error)
}

// New returns a Client on store. It fails with [ErrInvalid] if store is nil
// or cfg is out of range, and does not contact the store.
func New(store Store, cfg Config) (*Client, error) {
	if store == nil {
		return nil, fmt.Errorf("lock: %w: nil store", ErrInvalid)
	}
	c := &Client{store: store, ttl: cfg.TTL, poll: cfg.Poll, onError: cfg.OnError}
	if c.ttl == 0 {
		c.ttl = DefaultTTL
	}
	if c.ttl < MinTTL {
		return nil, fmt.Errorf("lock: %w: TTL %s is below %s", ErrInvalid, cfg.TTL, MinTTL)
	}
	margin := cfg.Margin
	if margin == 0 {
		margin = c.ttl / 5
	}
	if margin < 0 || margin >= c.ttl {
		return nil, fmt.Errorf("lock: %w: margin %s with a TTL of %s", ErrInvalid, margin, c.ttl)
	}
	c.usable = c.ttl - margin
	if c.poll == 0 {
		c.poll = DefaultPoll
	}
	if c.poll < time.Millisecond {
		return nil, fmt.Errorf("lock: %w: poll %s is below 1ms", ErrInvalid, cfg.Poll)
	}
	if c.onError == nil {
		c.onError = func(name string, err error) {
			slog.Default().Warn("lock", slog.String("name", name), slog.Any("error", err))
		}
	}
	return c, nil
}

// TryLock takes name if it is free and fails with [ErrHeld] if it is not.
// Any other error means that the outcome is unknown or the store failed.
//
// ctx bounds the call only: the Lease lives on after ctx ends, until
// [Lease.Release]. Names are 1 to MaxName bytes of UTF-8 without control
// characters.
func (c *Client) TryLock(ctx context.Context, name string) (*Lease, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ended(ctx, name)
	}
	owner := rand.Text()
	lease, err := c.attempt(ctx, name, owner)
	if err != nil && !errors.Is(err, ErrHeld) {
		c.takeBack(ctx, name, owner)
	}
	return lease, err
}

// Lock takes name, waiting while another owner holds it, until ctx ends. It
// returns other errors of the store at once. Waiting contenders poll, so
// they are served in no particular order and a name may stay free for up to
// Config.Poll.
//
// ctx bounds the wait only, as in [Client.TryLock].
func (c *Client) Lock(ctx context.Context, name string) (*Lease, error) {
	return c.wait(ctx, name, false)
}

// wait takes name, waiting while it is held. With retry, it also tries again
// after other errors, reporting them.
func (c *Client) wait(ctx context.Context, name string, retry bool) (*Lease, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	// One owner for all attempts: if the store granted one whose reply was
	// lost, the next attempt gets that grant instead of waiting for it.
	owner := rand.Text()
	unsure := false
	for pause := c.poll / 16; ctx.Err() == nil; pause = min(2*pause, c.poll) {
		lease, err := c.attempt(ctx, name, owner)
		if err == nil {
			return lease, nil
		}
		unsure = !errors.Is(err, ErrHeld)
		if unsure && ctx.Err() == nil {
			if !retry {
				c.takeBack(ctx, name, owner)
				return nil, err
			}
			c.onError(name, err)
		}
		sleep(ctx, pause/2+mathrand.N(pause/2+1))
	}
	if unsure {
		c.takeBack(ctx, name, owner)
	}
	return nil, ended(ctx, name)
}

// attempt asks the store for name once.
func (c *Client) attempt(ctx context.Context, name, owner string) (*Lease, error) {
	// The store starts the lease after this instant, so counting from here
	// never overestimates it.
	start := time.Now()
	call, cancel := context.WithDeadline(ctx, start.Add(c.usable))
	defer cancel()
	token, err := c.store.Acquire(call, name, owner, c.ttl)
	if err != nil {
		return nil, fmt.Errorf("lock: acquire %q: %w", name, err)
	}
	lease := newLease(ctx, c, name, owner, token, start.Add(c.usable))
	if lease == nil {
		return nil, fmt.Errorf("lock: acquire %q: %w: the store took %s to answer", name, ErrLost, time.Since(start))
	}
	return lease, nil
}

// takeBack releases what an acquisition with an unknown outcome may have
// taken, so that nobody waits for it to expire. It is a courtesy: if it
// fails too, the lease expires.
func (c *Client) takeBack(ctx context.Context, name, owner string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(c.usable, cleanupTimeout))
	defer cancel()
	_ = c.store.Release(ctx, name, owner)
}

func checkName(name string) error {
	switch {
	case name == "":
		return fmt.Errorf("lock: %w: empty name", ErrInvalid)
	case len(name) > MaxName:
		return fmt.Errorf("lock: %w: name of %d bytes, longer than %d", ErrInvalid, len(name), MaxName)
	case !utf8.ValidString(name):
		return fmt.Errorf("lock: %w: name %q is not UTF-8", ErrInvalid, name)
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return fmt.Errorf("lock: %w: name %q has a control character", ErrInvalid, name)
		}
	}
	return nil
}

// ended reports that ctx ended before name was taken.
func ended(ctx context.Context, name string) error {
	err, cause := ctx.Err(), context.Cause(ctx)
	if errors.Is(cause, err) {
		return fmt.Errorf("lock: wait for %q: %w", name, cause)
	}
	return fmt.Errorf("lock: wait for %q: %w: %w", name, err, cause)
}

func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
