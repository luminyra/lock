package lock

import (
	"context"
	"sync"
	"time"
)

// Store keeps leases. [Memory] and [SQL] are stores, and the redis and nats
// modules have others; github.com/luminyra/lock/locktest checks an
// implementation.
//
// A lease belongs to an owner, a random string that the [Client] makes up for
// each lease, and lasts for a time to live that the store measures on its own
// clock. The Client passes only names that it has checked, owners that are
// not empty, and times to live of at least [MinTTL].
//
// Implementations must be safe for concurrent use by any number of
// processes, make each call one atomic operation, and return soon after ctx
// ends. A call that returns an error other than ErrHeld or ErrLost may have
// taken effect.
type Store interface {
	// Acquire gives name to owner for ttl and returns the fencing token of
	// the lease. It returns an error that wraps ErrHeld if another owner's
	// lease on name has not ended. If owner itself holds name, Acquire starts
	// its ttl again and returns the token it already has, so that a caller
	// that lost a reply can ask again.
	//
	// Every new lease on name gets a token greater than those of all earlier
	// ones, including leases that expired or were released, for as long as
	// the store keeps its data. Tokens are positive and may skip numbers.
	Acquire(ctx context.Context, name, owner string, ttl time.Duration) (token int64, err error)

	// Renew makes owner's lease on name last for ttl from now. It returns
	// an error that wraps ErrLost if owner does not hold name, which is also
	// the case once the lease has expired and nobody else has taken it.
	Renew(ctx context.Context, name, owner string, ttl time.Duration) error

	// Release ends owner's lease on name. It does nothing, successfully, if
	// owner does not hold name.
	Release(ctx context.Context, name, owner string) error
}

// Memory is a [Store] in the memory of one process, for tests and for
// programs that run as a single process. Its zero value is ready to use. It
// must not be copied after first use.
//
// The tokens start again at 1 with the process, so do not compare them with
// tokens stored elsewhere.
type Memory struct {
	mu     sync.Mutex
	token  int64 // of the last lease on any name
	leases map[string]memoryLease
}

type memoryLease struct {
	owner   string
	token   int64
	expires time.Time
}

var _ Store = (*Memory)(nil)

// Acquire implements [Store].
func (m *Memory) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	l, ok := m.leases[name]
	if ok && now.Before(l.expires) {
		if l.owner != owner {
			return 0, ErrHeld
		}
	} else {
		// One counter for all names, so that a released name leaves nothing
		// behind.
		m.token++
		l = memoryLease{owner: owner, token: m.token}
	}
	l.expires = now.Add(ttl)
	if m.leases == nil {
		m.leases = make(map[string]memoryLease)
	}
	m.leases[name] = l
	return l.token, nil
}

// Renew implements [Store].
func (m *Memory) Renew(ctx context.Context, name, owner string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	l, ok := m.leases[name]
	if !ok || l.owner != owner || !now.Before(l.expires) {
		return ErrLost
	}
	l.expires = now.Add(ttl)
	m.leases[name] = l
	return nil
}

// Release implements [Store].
func (m *Memory) Release(ctx context.Context, name, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.leases[name].owner == owner {
		delete(m.leases, name)
	}
	return nil
}
