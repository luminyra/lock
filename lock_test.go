package lock_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/locktest"
)

var errDown = errors.New("store down")

// faulty is a Memory whose calls can be made to fail, hang or lose their
// replies.
type faulty struct {
	lock.Memory
	mu                      sync.Mutex
	acquire, renew, release func(ctx context.Context, do func() error) error
	acquires, renews, freed int
}

func (f *faulty) set(field *func(context.Context, func() error) error, fn func(context.Context, func() error) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*field = fn
}

func (f *faulty) call(ctx context.Context, field *func(context.Context, func() error) error, n *int, do func() error) error {
	f.mu.Lock()
	*n++
	fn := *field
	f.mu.Unlock()
	if fn == nil {
		return do()
	}
	return fn(ctx, do)
}

func (f *faulty) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (token int64, err error) {
	err = f.call(ctx, &f.acquire, &f.acquires, func() (err error) {
		token, err = f.Memory.Acquire(ctx, name, owner, ttl)
		return err
	})
	return token, err
}

func (f *faulty) Renew(ctx context.Context, name, owner string, ttl time.Duration) error {
	return f.call(ctx, &f.renew, &f.renews, func() error { return f.Memory.Renew(ctx, name, owner, ttl) })
}

func (f *faulty) Release(ctx context.Context, name, owner string) error {
	return f.call(ctx, &f.release, &f.freed, func() error { return f.Memory.Release(ctx, name, owner) })
}

func (f *faulty) count(n *int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *n
}

// The ways a call can go wrong.
func down(context.Context, func() error) error { return errDown }

func replyLost(_ context.Context, do func() error) error {
	_ = do()
	return errDown
}

func hang(ctx context.Context, _ func() error) error {
	<-ctx.Done()
	return ctx.Err()
}

// errorLog collects what goes to Config.OnError.
type errorLog struct {
	mu   sync.Mutex
	errs []error
}

func (l *errorLog) add(_ string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *errorLog) take() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	errs := l.errs
	l.errs = nil
	return errs
}

func newClient(t *testing.T, s lock.Store, cfg lock.Config) *lock.Client {
	t.Helper()
	c, err := lock.New(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func tryLock(t *testing.T, c *lock.Client, name string) *lock.Lease {
	t.Helper()
	l, err := c.TryLock(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func release(t *testing.T, l *lock.Lease) {
	t.Helper()
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
}

func is(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error %v, want %v", err, want)
	}
}

func TestMemory(t *testing.T) {
	locktest.Run(t, locktest.Harness{New: func(*testing.T) lock.Store { return new(lock.Memory) }})
}

func TestNew(t *testing.T) {
	if _, err := lock.New(nil, lock.Config{}); !errors.Is(err, lock.ErrInvalid) {
		t.Errorf("nil store: %v", err)
	}
	for _, tt := range []struct {
		cfg lock.Config
		ok  bool
	}{
		{lock.Config{}, true},
		{lock.Config{TTL: lock.MinTTL}, true},
		{lock.Config{TTL: lock.MinTTL - 1}, false},
		{lock.Config{TTL: -time.Second}, false},
		{lock.Config{TTL: time.Second, Margin: time.Second - 1}, true},
		{lock.Config{TTL: time.Second, Margin: time.Second}, false},
		{lock.Config{Margin: -1}, false},
		{lock.Config{Poll: time.Millisecond}, true},
		{lock.Config{Poll: time.Microsecond}, false},
		{lock.Config{Poll: -time.Second}, false},
	} {
		if _, err := lock.New(new(lock.Memory), tt.cfg); (err == nil) != tt.ok || err != nil && !errors.Is(err, lock.ErrInvalid) {
			t.Errorf("%+v: %v", tt.cfg, err)
		}
	}
}

func TestNames(t *testing.T) {
	c := newClient(t, new(lock.Memory), lock.Config{})
	for _, name := range []string{"", strings.Repeat("a", lock.MaxName+1), "a\x00b", "a\nb", "\xff", "a\u0085"} {
		_, err := c.TryLock(t.Context(), name)
		is(t, err, lock.ErrInvalid)
		_, err = c.Lock(t.Context(), name)
		is(t, err, lock.ErrInvalid)
		never := func(context.Context, int64) error { t.Error("ran"); return nil }
		is(t, c.Do(t.Context(), name, never), lock.ErrInvalid)
		is(t, c.TryDo(t.Context(), name, never), lock.ErrInvalid)
		is(t, c.Lead(t.Context(), name, never), lock.ErrInvalid)
	}
	for _, name := range []string{"a", strings.Repeat("a", lock.MaxName), "reports/2026 锁"} {
		release(t, tryLock(t, c, name))
	}
}

func TestTryLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t, new(lock.Memory), lock.Config{TTL: 10 * time.Second})
		type key struct{}
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "v"))
		a, err := c.TryLock(ctx, "a")
		if err != nil {
			t.Fatal(err)
		}
		if a.Name() != "a" || a.Token() != 1 || !a.Held() || a.Context().Err() != nil {
			t.Fatalf("lease %q, token %d, held %t, context %v", a.Name(), a.Token(), a.Held(), a.Context().Err())
		}
		_, err = c.TryLock(ctx, "a")
		is(t, err, lock.ErrHeld)

		// The lease outlives the context it was taken with, and its TTL.
		cancel()
		time.Sleep(time.Hour)
		if !a.Held() || a.Context().Value(key{}) != "v" {
			t.Fatal("the lease ended with the caller's context")
		}
		if _, ok := a.Context().Deadline(); ok {
			t.Fatal("the context has a deadline")
		}
		_, err = c.TryLock(ctx, "a")
		is(t, err, context.Canceled)
		_, err = c.TryLock(t.Context(), "a")
		is(t, err, lock.ErrHeld)

		release(t, a)
		is(t, context.Cause(a.Context()), lock.ErrReleased)
		if a.Held() {
			t.Fatal("held after release")
		}
		b := tryLock(t, c, "a")
		if b.Token() <= a.Token() {
			t.Fatalf("token %d after %d", b.Token(), a.Token())
		}
		// Releasing again does not free the lease of the next owner.
		release(t, a)
		_, err = c.TryLock(t.Context(), "a")
		is(t, err, lock.ErrHeld)
		release(t, b)
		time.Sleep(time.Hour)
		is(t, context.Cause(a.Context()), lock.ErrReleased)
		if a.Held() {
			t.Fatal("held after release")
		}
	})
}

func TestLockWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient(t, new(lock.Memory), lock.Config{Poll: time.Second})
		a := tryLock(t, c, "a")
		time.AfterFunc(time.Minute, func() { _ = a.Release() })
		start := time.Now()
		b, err := c.Lock(t.Context(), "a")
		if err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took < time.Minute || took > time.Minute+time.Second {
			t.Fatalf("waited %s", took)
		}
		defer release(t, b)

		// The wait ends with the context, whatever its cause.
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		_, err = c.Lock(ctx, "a")
		is(t, err, context.DeadlineExceeded)
		cause := errors.New("shutting down")
		causeCtx, stop := context.WithCancelCause(t.Context())
		time.AfterFunc(time.Second, func() { stop(cause) })
		_, err = c.Lock(causeCtx, "a")
		is(t, err, context.Canceled)
		is(t, err, cause)
	})
}

// Waiting contenders ask often at first and then once per Poll, not in step.
func TestLockBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var times []time.Duration
		start := time.Now()
		s := &faulty{}
		s.acquire = func(context.Context, func() error) error {
			times = append(times, time.Since(start))
			return lock.ErrHeld
		}
		c := newClient(t, s, lock.Config{Poll: 1600 * time.Millisecond})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err := c.Lock(ctx, "a")
		is(t, err, context.DeadlineExceeded)
		for i, pause := 1, 100*time.Millisecond; i < len(times); i, pause = i+1, min(2*pause, 1600*time.Millisecond) {
			if d := times[i] - times[i-1]; d < pause/2 || d > pause {
				t.Errorf("pause %d is %s, want %s to %s", i, d, pause/2, pause)
			}
		}
		if n := len(times); n < 38 || n > 80 {
			t.Errorf("%d attempts", n)
		}
		if n := s.count(&s.freed); n != 0 {
			t.Errorf("%d releases of a name never taken", n)
		}
	})
}

// A failure of the store ends Lock and TryLock, and what the failed attempt
// may have taken is given back.
func TestAcquireFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		c := newClient(t, s, lock.Config{TTL: 10 * time.Second})
		s.set(&s.acquire, replyLost)
		_, err := c.TryLock(t.Context(), "a")
		is(t, err, errDown)
		_, err = c.Lock(t.Context(), "a")
		is(t, err, errDown)
		s.set(&s.acquire, nil)
		release(t, tryLock(t, c, "a"))

		// A store that hangs holds TryLock until the lease could no longer
		// be used, and the cleanup for a second.
		s.set(&s.acquire, hang)
		s.set(&s.release, hang)
		start := time.Now()
		_, err = c.TryLock(t.Context(), "a")
		is(t, err, context.DeadlineExceeded)
		if took := time.Since(start); took != 9*time.Second {
			t.Errorf("TryLock took %s", took)
		}
		// So does a context that ends during an attempt.
		s.set(&s.release, nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err = c.Lock(ctx, "a")
		is(t, err, context.DeadlineExceeded)

		// An answer that took longer than the lease is no lease.
		s.set(&s.acquire, func(_ context.Context, do func() error) error {
			err := do()
			time.Sleep(8 * time.Second)
			return err
		})
		_, err = c.TryLock(t.Context(), "a")
		is(t, err, lock.ErrLost)
		s.set(&s.acquire, nil)
		release(t, tryLock(t, c, "a"))
	})
}

// The lease ends locally before it ends in the store, counted from the last
// renewal that was confirmed.
func TestRenewalFails(t *testing.T) {
	for _, tt := range []struct {
		name  string
		renew func(context.Context, func() error) error
		cause error
	}{
		{"down", down, errDown},
		{"reply lost", replyLost, errDown},
		{"hang", hang, context.DeadlineExceeded},
		{"deaf", func(context.Context, func() error) error { // ignores its context
			time.Sleep(time.Hour)
			return nil
		}, lock.ErrLost},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &faulty{}
				var log errorLog
				c := newClient(t, s, lock.Config{TTL: 30 * time.Second, Margin: 6 * time.Second, OnError: log.add})
				l := tryLock(t, c, "a")
				time.Sleep(time.Hour)
				if errs := log.take(); !l.Held() || len(errs) != 0 {
					t.Fatalf("held %t, errors %v", l.Held(), errs)
				}
				s.set(&s.renew, tt.renew)
				start := time.Now()
				<-l.Context().Done()
				// The last good renewal was up to 8 seconds before.
				if took := time.Since(start); took < 16*time.Second || took > 24*time.Second {
					t.Errorf("lost after %s", took)
				}
				is(t, context.Cause(l.Context()), lock.ErrLost)
				is(t, context.Cause(l.Context()), tt.cause)
				if l.Held() {
					t.Error("held after the loss")
				}
				if errs := log.take(); (len(errs) == 0) != (tt.name == "deaf") {
					t.Errorf("errors %v", errs)
				}
				// The store still has the lease, until Release.
				if tt.name != "deaf" {
					_, err := c.TryLock(t.Context(), "a")
					is(t, err, lock.ErrHeld)
					release(t, l)
					release(t, tryLock(t, c, "a"))
				} else {
					is(t, l.Release(), context.DeadlineExceeded)
					time.Sleep(time.Hour)
					release(t, l)
				}
				is(t, context.Cause(l.Context()), lock.ErrLost)
			})
		})
	}
}

// Failed renewals are tried again and do no harm if one succeeds in time.
func TestRenewalRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		var log errorLog
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: log.add})
		l := tryLock(t, c, "a")
		for i := range 100 {
			s.set(&s.renew, []func(context.Context, func() error) error{down, replyLost, hang}[i%3])
			time.Sleep(12 * time.Second)
			s.set(&s.renew, nil)
			time.Sleep(12 * time.Second)
			if !l.Held() {
				t.Fatalf("round %d: %v", i, context.Cause(l.Context()))
			}
		}
		if len(log.take()) == 0 {
			t.Error("no errors reported")
		}
		release(t, l)
	})
}

// Three renewals in a row may hang until they time out before the lease ends,
// also when the last good request was slow.
func TestRenewalHangs(t *testing.T) {
	slow := func(d time.Duration) func(context.Context, func() error) error {
		return func(ctx context.Context, do func() error) error {
			select {
			case <-time.After(d):
				return do()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	for _, tt := range []struct {
		name           string
		acquire, renew func(context.Context, func() error) error // before the store hangs
	}{
		{"after acquiring", nil, nil},
		{"after acquiring slowly", slow(7900 * time.Millisecond), nil},
		{"after renewing slowly", nil, slow(3900 * time.Millisecond)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &faulty{acquire: tt.acquire}
				c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: func(string, error) {}})
				timeouts, good := 0, tt.renew != nil
				s.set(&s.renew, func(ctx context.Context, do func() error) error {
					if good {
						good = false
						return tt.renew(ctx, do)
					}
					<-ctx.Done()
					if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
						timeouts++ // rather than cut off by the end of the lease
					}
					return ctx.Err()
				})
				l := tryLock(t, c, "a")
				<-l.Context().Done()
				synctest.Wait()
				if timeouts < 3 {
					t.Errorf("%d renewals had their full time, want 3", timeouts)
				}
				release(t, l)
			})
		})
	}
}

// A lease survives a store that is away for 14 of its 24 seconds, even if the
// outage starts at the worst moment: right before a renewal.
func TestRenewalOutage(t *testing.T) {
	for name, fault := range map[string]func(context.Context, func() error) error{
		"down": down, "reply lost": replyLost, "hang": hang,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &faulty{}
				c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: func(string, error) {}})
				var began time.Time
				s.set(&s.renew, func(ctx context.Context, do func() error) error {
					if began.IsZero() {
						began = time.Now()
					}
					if time.Since(began) < 14*time.Second {
						return fault(ctx, do)
					}
					return do()
				})
				l := tryLock(t, c, "a")
				time.Sleep(time.Minute)
				if !l.Held() {
					t.Error(context.Cause(l.Context()))
				}
				release(t, l)
			})
		})
	}
}

// A lease that took long to acquire is renewed before the little time it has
// left is over.
func TestRenewalAfterSlowAcquire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{acquire: func(_ context.Context, do func() error) error {
			time.Sleep(23 * time.Second)
			return do()
		}}
		l := tryLock(t, newClient(t, s, lock.Config{TTL: 30 * time.Second}), "a")
		time.Sleep(time.Minute)
		if !l.Held() {
			t.Error(context.Cause(l.Context()))
		}
		release(t, l)
	})
}

// A store that says the lease is gone ends it at once.
func TestRenewalRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second})
		l := tryLock(t, c, "a")
		s.set(&s.renew, func(context.Context, func() error) error { return fmt.Errorf("oops: %w", lock.ErrLost) })
		start := time.Now()
		<-l.Context().Done()
		if took := time.Since(start); took > 8*time.Second {
			t.Errorf("lost after %s", took)
		}
		is(t, context.Cause(l.Context()), lock.ErrLost)
		release(t, l)
	})
}

// A renewal whose confirmation arrives after the lease ended does not revive
// it.
func TestRenewalTooLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second})
		l := tryLock(t, c, "a")
		s.set(&s.renew, func(_ context.Context, do func() error) error {
			time.Sleep(20 * time.Second)
			return do()
		})
		<-l.Context().Done()
		time.Sleep(time.Minute)
		if l.Held() {
			t.Error("the lease came back")
		}
		if n := s.count(&s.renews); n != 1 {
			t.Errorf("%d renewals of a lost lease", n)
		}
		release(t, l)
	})
}

func TestReleaseFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second})
		l := tryLock(t, c, "a")
		s.set(&s.release, down)
		is(t, l.Release(), errDown)
		if l.Held() {
			t.Error("held after a failed release")
		}
		s.set(&s.release, hang)
		start := time.Now()
		is(t, l.Release(), context.DeadlineExceeded)
		if took := time.Since(start); took != 5*time.Second {
			t.Errorf("Release took %s", took)
		}
		_, err := c.TryLock(t.Context(), "a")
		is(t, err, lock.ErrHeld)
		s.set(&s.release, nil)
		release(t, l)
		release(t, tryLock(t, c, "a"))
	})
}

// Release interrupts a renewal under way, and calls from many goroutines are
// one release.
func TestReleaseConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second})
		s.set(&s.renew, hang)
		l := tryLock(t, c, "a")
		time.Sleep(9 * time.Second)
		start := time.Now()
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				if err := l.Release(); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if took := time.Since(start); took != 0 {
			t.Errorf("Release took %s", took)
		}
		release(t, tryLock(t, c, "a"))
	})
}

func TestDo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		var log errorLog
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: log.add})
		errWork := errors.New("work failed")
		var last int64
		for _, do := range []func(context.Context, string, func(context.Context, int64) error) error{c.Do, c.TryDo} {
			for _, want := range []error{nil, errWork} {
				err := do(t.Context(), "a", func(ctx context.Context, token int64) error {
					if token <= last || ctx.Err() != nil {
						t.Errorf("token %d after %d, context %v", token, last, ctx.Err())
					}
					last = token
					_, err := c.TryLock(ctx, "a")
					is(t, err, lock.ErrHeld)
					is(t, c.TryDo(ctx, "a", nil), lock.ErrHeld)
					return want
				})
				if err != want {
					t.Errorf("got %v, want %v", err, want)
				}
			}
		}

		// A panic passes through and frees the name.
		func() {
			defer func() {
				if recover() != "boom" {
					t.Error("no panic")
				}
			}()
			_ = c.Do(t.Context(), "a", func(context.Context, int64) error { panic("boom") })
		}()

		// The function's context ends with the caller's.
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		is(t, c.Do(ctx, "a", func(ctx context.Context, _ int64) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("the deadline is hidden")
			}
			<-ctx.Done()
			// The name is held until the function returns.
			time.Sleep(time.Hour)
			_, err := c.TryLock(context.WithoutCancel(ctx), "a")
			is(t, err, lock.ErrHeld)
			return ctx.Err()
		}), context.DeadlineExceeded)
		is(t, c.Do(ctx, "a", nil), context.DeadlineExceeded)

		// A release that fails does not fail the work.
		s.set(&s.release, down)
		if err := c.Do(t.Context(), "a", func(context.Context, int64) error { return nil }); err != nil {
			t.Error(err)
		}
		if errs := log.take(); len(errs) != 1 || !errors.Is(errs[0], errDown) {
			t.Errorf("reported %v", errs)
		}
	})
}

// A lease lost under the function ends its context and shows in the result.
func TestDoLosesLease(t *testing.T) {
	errWork := errors.New("work failed")
	for _, tt := range []struct {
		name string
		fn   func(ctx context.Context) error
		want []error
	}{
		{"unaware", func(context.Context) error { time.Sleep(time.Minute); return nil }, []error{lock.ErrLost}},
		{"obedient", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, []error{lock.ErrLost}},
		{"cause", func(ctx context.Context) error { <-ctx.Done(); return context.Cause(ctx) }, []error{lock.ErrLost}},
		{"failing", func(ctx context.Context) error { <-ctx.Done(); return errWork }, []error{lock.ErrLost, errWork}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &faulty{}
				s.renew = down
				c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: func(string, error) {}})
				err := c.Do(t.Context(), "a", func(ctx context.Context, _ int64) error { return tt.fn(ctx) })
				for _, want := range tt.want {
					is(t, err, want)
				}
				release(t, tryLock(t, c, "a"))
			})
		})
	}
}

func TestLead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := new(lock.Memory)
		var log errorLog
		ctx, cancel := context.WithCancel(t.Context())
		var leading, turns atomic.Int32
		var wg sync.WaitGroup
		errWork := errors.New("work failed")
		for i := range 5 {
			c := newClient(t, s, lock.Config{TTL: 10 * time.Second, OnError: log.add})
			wg.Go(func() {
				// The first two leaders resign, one of them with an error.
				var want error
				err := c.Lead(ctx, "leader", func(ctx context.Context, token int64) error {
					if leading.Add(1) != 1 {
						t.Error("two leaders")
					}
					defer leading.Add(-1)
					switch turns.Add(1) {
					case 1:
						time.Sleep(time.Minute)
						return nil
					case 2:
						want = errWork
						return errWork
					}
					<-ctx.Done()
					time.Sleep(time.Second)
					return ctx.Err()
				})
				if err != want {
					t.Errorf("candidate %d: %v, want %v", i, err, want)
				}
			})
		}
		time.Sleep(time.Hour)
		if turns.Load() != 3 || leading.Load() != 1 {
			t.Errorf("%d turns, %d leading", turns.Load(), leading.Load())
		}
		cancel()
		wg.Wait()
		if turns.Load() != 3 || leading.Load() != 0 {
			t.Errorf("after the end: %d turns, %d leading", turns.Load(), leading.Load())
		}
		if errs := log.take(); len(errs) != 0 {
			t.Errorf("reported %v", errs)
		}
		c := newClient(t, s, lock.Config{})
		release(t, tryLock(t, c, "leader"))
	})
}

// A leader that loses its lease stops before it campaigns again, and the
// campaign survives a store that is down.
func TestLeadStepsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &faulty{}
		var log errorLog
		c := newClient(t, s, lock.Config{TTL: 30 * time.Second, OnError: log.add})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var running atomic.Bool
		var tokens []int64
		done := make(chan error)
		errWork := errors.New("work failed")
		go func() {
			done <- c.Lead(ctx, "leader", func(ctx context.Context, token int64) error {
				if running.Swap(true) {
					t.Error("two runs at once")
				}
				defer running.Store(false)
				tokens = append(tokens, token)
				<-ctx.Done()
				time.Sleep(time.Minute) // slow to stop
				if len(tokens) == 1 {
					is(t, context.Cause(ctx), lock.ErrLost)
				}
				return errWork
			})
		}()
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(tokens) != 1 {
			t.Fatalf("tokens %v", tokens)
		}
		s.set(&s.acquire, down)
		s.set(&s.renew, down)
		s.set(&s.release, down)
		time.Sleep(time.Hour)
		synctest.Wait()
		if len(tokens) != 1 || running.Load() {
			t.Fatalf("tokens %v, running %t", tokens, running.Load())
		}
		var lost, work bool
		for _, err := range log.take() {
			lost = lost || errors.Is(err, lock.ErrLost)
			work = work || errors.Is(err, errWork)
		}
		if !lost || !work {
			t.Errorf("reported loss %t, work error %t", lost, work)
		}
		s.set(&s.acquire, nil)
		s.set(&s.renew, nil)
		s.set(&s.release, nil)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if len(tokens) != 2 || tokens[1] <= tokens[0] || !running.Load() {
			t.Fatalf("tokens %v, running %t", tokens, running.Load())
		}
		cancel()
		if err := <-done; err != errWork {
			t.Errorf("Lead returned %v", err)
		}

		// With the store down, Lead still ends with its context, and gives
		// back what it may have taken.
		s.set(&s.acquire, replyLost)
		ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if err := c.Lead(ctx, "leader", nil); err != nil {
			t.Error(err)
		}
		s.set(&s.acquire, nil)
		release(t, tryLock(t, c, "leader"))
	})
}

// Random faults, pauses and contenders: as long as each holder stops when its
// context ends, no two ever hold the name at once, and tokens increase.
func TestRandomFaults(t *testing.T) {
	for seed := range uint64(20) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				rng := rand.New(rand.NewPCG(seed, 1))
				roll := func(n int) int {
					mu.Lock()
					defer mu.Unlock()
					return rng.IntN(n)
				}
				fault := func(ctx context.Context, do func() error) error {
					pause := func() { time.Sleep(time.Duration(roll(3000)) * time.Millisecond) }
					switch roll(8) {
					case 0:
						return errDown
					case 1:
						return replyLost(ctx, do)
					case 2:
						return hang(ctx, do)
					case 3:
						pause()
						return do()
					case 4:
						err := do()
						pause()
						return err
					}
					return do()
				}
				s := &faulty{acquire: fault, renew: fault, release: fault}
				var holders atomic.Int32
				var last int64
				turns := 0
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				var wg sync.WaitGroup
				for range 5 {
					c := newClient(t, s, lock.Config{TTL: 5 * time.Second, OnError: func(string, error) {}})
					wg.Go(func() {
						for ctx.Err() == nil {
							_ = c.Do(ctx, "a", func(ctx context.Context, token int64) error {
								if holders.Add(1) != 1 {
									t.Error("two holders at once")
								}
								defer holders.Add(-1)
								if token <= last {
									t.Errorf("token %d after %d", token, last)
								}
								last = token
								turns++
								select {
								case <-ctx.Done():
								case <-time.After(time.Duration(roll(20)) * time.Second):
								}
								return nil
							})
						}
					})
				}
				wg.Wait()
				if turns < 100 {
					t.Errorf("only %d turns", turns)
				}
			})
		})
	}
}

func TestDefaultOnError(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)
	s := &faulty{release: down}
	c := newClient(t, s, lock.Config{})
	if err := c.Do(t.Context(), "a", func(context.Context, int64) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if out := buf.String(); !strings.Contains(out, "store down") || !strings.Contains(out, "name=a") {
		t.Errorf("logged %q", out)
	}
}
