// Package locktest checks that a lock.Store keeps the promises of
// github.com/luminyra/lock: a name has one owner at a time, its fencing
// tokens always increase, leases end when their time is over and not before,
// and nobody renews or releases the lease of another owner. lock runs it
// against each of its stores.
package locktest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/lock"
)

// Harness supplies the stores under test.
type Harness struct {
	// New returns a store that has no leases.
	New func(t *testing.T) lock.Store
	// TTL is the length of the leases that the suite lets expire. Zero means
	// 300 milliseconds. Use a second or more for a store that counts in
	// seconds.
	TTL time.Duration
	// Late is how long after its end the store may still keep a lease. Zero
	// means 5 seconds.
	Late time.Duration
	// Concurrency is how many contenders the concurrency tests run. Zero
	// means 16.
	Concurrency int
}

// Run runs the suite. It takes a few times Harness.TTL, in real time.
func Run(t *testing.T, h Harness) {
	if h.TTL == 0 {
		h.TTL = 300 * time.Millisecond
	}
	if h.Late == 0 {
		h.Late = 5 * time.Second
	}
	if h.Concurrency == 0 {
		h.Concurrency = 16
	}
	tests := []struct {
		name string
		fn   func(*testing.T, Harness, lock.Store)
	}{
		{"Acquire", testAcquire},
		{"Renew", testRenew},
		{"Release", testRelease},
		{"Expire", testExpire},
		{"RenewExtends", testRenewExtends},
		{"Names", testNames},
		{"Canceled", testCanceled},
		{"ConcurrentAcquire", testConcurrentAcquire},
		{"MutualExclusion", testMutualExclusion},
		{"Takeover", testTakeover},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.fn(t, h, h.New(t)) })
	}
}

func acquire(t *testing.T, s lock.Store, name, owner string, ttl time.Duration) int64 {
	t.Helper()
	token, err := s.Acquire(t.Context(), name, owner, ttl)
	if err != nil {
		t.Fatalf("%s acquires %q: %v", owner, name, err)
	}
	if token <= 0 {
		t.Fatalf("%s acquires %q: token %d is not positive", owner, name, token)
	}
	return token
}

func held(t *testing.T, s lock.Store, name, owner string) {
	t.Helper()
	if token, err := s.Acquire(t.Context(), name, owner, time.Minute); !errors.Is(err, lock.ErrHeld) {
		t.Fatalf("%s acquires held %q: token %d, error %v, want ErrHeld", owner, name, token, err)
	}
}

func renew(t *testing.T, s lock.Store, name, owner string, ttl time.Duration, want error) {
	t.Helper()
	if err := s.Renew(t.Context(), name, owner, ttl); !errors.Is(err, want) {
		t.Fatalf("%s renews %q: %v, want %v", owner, name, err, want)
	}
}

func release(t *testing.T, s lock.Store, name, owner string) {
	t.Helper()
	if err := s.Release(t.Context(), name, owner); err != nil {
		t.Fatalf("%s releases %q: %v", owner, name, err)
	}
}

// increases fails if token does not exceed the last one.
func increases(t *testing.T, last, token int64) int64 {
	t.Helper()
	if token <= last {
		t.Fatalf("token %d after %d", token, last)
	}
	return token
}

// takeOver polls until owner gets the name that expires, and returns the
// token and how long that took since start.
func (h Harness) takeOver(t *testing.T, s lock.Store, name, owner string, start time.Time) (int64, time.Duration) {
	t.Helper()
	for {
		token, err := s.Acquire(t.Context(), name, owner, time.Minute)
		took := time.Since(start)
		if err == nil {
			return token, took
		}
		if !errors.Is(err, lock.ErrHeld) {
			t.Fatalf("%s acquires expiring %q: %v", owner, name, err)
		}
		if took > h.TTL+h.Late {
			t.Fatalf("%q is held %s after a lease of %s began", name, took, h.TTL)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// early fails if a lease ended before its time, but for a slack that allows
// for the difference in speed between the store's clock and the test's.
func (h Harness) early(t *testing.T, took time.Duration) {
	t.Helper()
	if took < h.TTL-h.TTL/20 {
		t.Fatalf("a lease of %s ended after %s", h.TTL, took)
	}
}

func testAcquire(t *testing.T, _ Harness, s lock.Store) {
	token := acquire(t, s, "a", "alice", time.Minute)
	held(t, s, "a", "bob")
	// The owner may ask again and gets the lease it has.
	if again := acquire(t, s, "a", "alice", time.Minute); again != token {
		t.Fatalf("token %d on asking again, had %d", again, token)
	}
	held(t, s, "a", "bob")
	// Names do not affect each other.
	acquire(t, s, "b", "bob", time.Minute)
	held(t, s, "b", "alice")
}

func testRenew(t *testing.T, _ Harness, s lock.Store) {
	renew(t, s, "a", "alice", time.Minute, lock.ErrLost) // never held
	token := acquire(t, s, "a", "alice", time.Minute)
	for range 3 {
		renew(t, s, "a", "alice", time.Minute, nil)
	}
	renew(t, s, "a", "bob", time.Minute, lock.ErrLost)
	held(t, s, "a", "bob")
	if again := acquire(t, s, "a", "alice", time.Minute); again != token {
		t.Fatalf("token %d after renewals, had %d", again, token)
	}
	release(t, s, "a", "alice")
	renew(t, s, "a", "alice", time.Minute, lock.ErrLost)
	// A failed renewal takes nothing.
	acquire(t, s, "a", "bob", time.Minute)
	renew(t, s, "a", "alice", time.Minute, lock.ErrLost)
}

func testRelease(t *testing.T, _ Harness, s lock.Store) {
	release(t, s, "a", "alice") // never held
	var last int64
	for i := range 5 {
		owner := fmt.Sprint("owner", i)
		last = increases(t, last, acquire(t, s, "a", owner, time.Minute))
		release(t, s, "a", "stranger")
		held(t, s, "a", "stranger")
		release(t, s, "a", owner)
		release(t, s, "a", owner)
	}
	// The same owner gets a new token after a release.
	last = increases(t, last, acquire(t, s, "a", "alice", time.Minute))
	release(t, s, "a", "alice")
	increases(t, last, acquire(t, s, "a", "alice", time.Minute))
	release(t, s, "a", "owner1") // long gone
	held(t, s, "a", "bob")
}

func testExpire(t *testing.T, h Harness, s lock.Store) {
	start := time.Now()
	first := acquire(t, s, "a", "alice", h.TTL)
	second, took := h.takeOver(t, s, "a", "bob", start)
	h.early(t, took)
	increases(t, first, second)
	// The former owner has no power over the name.
	renew(t, s, "a", "alice", time.Minute, lock.ErrLost)
	release(t, s, "a", "alice")
	held(t, s, "a", "alice")

	// Nobody took this one, but an expired lease does not come back. Its
	// owner has to acquire the name again and gets a new token.
	start = time.Now()
	last := acquire(t, s, "b", "alice", h.TTL)
	for {
		err := s.Renew(t.Context(), "b", "alice", h.TTL)
		if errors.Is(err, lock.ErrLost) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		// Renewed: wait for its end from here.
		start = time.Now()
		time.Sleep(h.TTL + h.Late/10)
		if time.Since(start) > 10*(h.TTL+h.Late) {
			t.Fatal("the lease does not expire")
		}
	}
	increases(t, last, acquire(t, s, "b", "alice", time.Minute))
}

func testRenewExtends(t *testing.T, h Harness, s lock.Store) {
	acquire(t, s, "long", "alice", h.TTL)
	renew(t, s, "long", "alice", time.Hour, nil)
	acquire(t, s, "again", "alice", h.TTL)
	acquire(t, s, "again", "alice", time.Hour)
	time.Sleep(h.TTL + h.Late/2)
	held(t, s, "long", "bob")
	held(t, s, "again", "bob")
	// A renewal may also shorten a lease.
	start := time.Now()
	renew(t, s, "long", "alice", h.TTL, nil)
	_, took := h.takeOver(t, s, "long", "bob", start)
	h.early(t, took)
}

func testNames(t *testing.T, _ Harness, s lock.Store) {
	names := []string{
		"a", "A", "a.b", "a.*", "a.>", "a b", " a", "a ", "a/b", "a:b", "{a}b", "}a{", "{}a", "a'b", `a"b`, `a\b`, "a%", "a_", "$1", "=YQ",
		"é", "e\u0301", "锁", "🔒", strings.Repeat("n", lock.MaxName), strings.Repeat("锁", lock.MaxName/3),
	}
	for i, name := range names {
		acquire(t, s, name, fmt.Sprint("owner", i), time.Minute)
	}
	for i, name := range names {
		held(t, s, name, "stranger")
		renew(t, s, name, fmt.Sprint("owner", i), time.Minute, nil)
		release(t, s, name, fmt.Sprint("owner", i))
	}
	for _, name := range names {
		acquire(t, s, name, "stranger", time.Minute)
	}
}

func testCanceled(t *testing.T, _ Harness, s lock.Store) {
	acquire(t, s, "a", "alice", time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Acquire(ctx, "b", "alice", time.Minute); err == nil || errors.Is(err, lock.ErrHeld) {
		t.Fatalf("acquire with a canceled context: %v", err)
	}
	if err := s.Renew(ctx, "a", "alice", time.Minute); err == nil || errors.Is(err, lock.ErrLost) {
		t.Fatalf("renew with a canceled context: %v", err)
	}
	if err := s.Release(ctx, "a", "alice"); err == nil {
		t.Fatal("release with a canceled context succeeded")
	}
	renew(t, s, "a", "alice", time.Minute, nil)
}

// testConcurrentAcquire lets contenders race for a free name, round after
// round: each round has one winner.
func testConcurrentAcquire(t *testing.T, h Harness, s lock.Store) {
	var last int64
	for round := range 10 {
		var mu sync.Mutex
		var winners []string
		var token int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range h.Concurrency {
			wg.Go(func() {
				owner := fmt.Sprintf("round%d-%d", round, i)
				<-start
				got, err := s.Acquire(t.Context(), "a", owner, time.Minute)
				if errors.Is(err, lock.ErrHeld) {
					return
				}
				if err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				winners, token = append(winners, owner), got
			})
		}
		close(start)
		wg.Wait()
		if len(winners) != 1 {
			t.Fatalf("round %d: %d winners %v", round, len(winners), winners)
		}
		last = increases(t, last, token)
		release(t, s, "a", winners[0])
	}
}

// testMutualExclusion has contenders increment plain variables under locks
// taken with a Client: the race detector and the totals show any overlap.
func testMutualExclusion(t *testing.T, h Harness, s lock.Store) {
	client, err := lock.New(s, lock.Config{TTL: time.Minute, Poll: 20 * time.Millisecond,
		OnError: func(name string, err error) { t.Errorf("%s: %v", name, err) }})
	if err != nil {
		t.Fatal(err)
	}
	type resource struct {
		busy  bool
		count int
		last  int64
	}
	resources := map[string]*resource{"a": {}, "b": {}}
	const rounds = 4
	var wg sync.WaitGroup
	for range h.Concurrency {
		for name, r := range resources {
			wg.Go(func() {
				for range rounds {
					err := client.Do(t.Context(), name, func(_ context.Context, token int64) error {
						if r.busy {
							t.Errorf("%s: two holders at once", name)
						}
						r.busy = true
						if token <= r.last {
							t.Errorf("%s: token %d after %d", name, token, r.last)
						}
						r.last = token
						r.count++
						time.Sleep(time.Millisecond)
						r.busy = false
						return nil
					})
					if err != nil {
						t.Errorf("%s: %v", name, err)
						return
					}
				}
			})
		}
	}
	wg.Wait()
	for name, r := range resources {
		if r.count != h.Concurrency*rounds {
			t.Errorf("%s: %d turns, want %d", name, r.count, h.Concurrency*rounds)
		}
	}
}

// testTakeover has contenders that crash while they hold the name, so that
// each lease ends by expiry. No lease may begin before the previous one is
// over.
func testTakeover(t *testing.T, h Harness, s lock.Store) {
	type grant struct {
		token      int64
		asked, got time.Time
	}
	var mu sync.Mutex
	var grants []grant
	var wg sync.WaitGroup
	for i := range max(h.Concurrency/4, 3) {
		wg.Go(func() {
			owner := fmt.Sprint("owner", i)
			for t.Context().Err() == nil {
				mu.Lock()
				done := len(grants) >= 4
				mu.Unlock()
				if done {
					return
				}
				asked := time.Now()
				token, err := s.Acquire(t.Context(), "a", owner, h.TTL)
				if errors.Is(err, lock.ErrHeld) {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				if err != nil {
					t.Errorf("acquire: %v", err)
					return
				}
				mu.Lock()
				grants = append(grants, grant{token: token, asked: asked, got: time.Now()})
				mu.Unlock()
				time.Sleep(h.TTL + h.TTL/2)
			}
		})
	}
	wg.Wait()
	slices.SortFunc(grants, func(a, b grant) int {
		return cmp.Or(cmp.Compare(a.token, b.token), a.asked.Compare(b.asked))
	})
	for i := 1; i < len(grants); i++ {
		// An owner that asks again before the store dropped its lease
		// gets the same one, started again.
		if prev, next := grants[i-1], grants[i]; next.token != prev.token {
			h.early(t, next.got.Sub(prev.asked))
		}
	}
}
