// Package redis keeps the leases of github.com/luminyra/lock in a Redis
// server, or one that speaks its protocol, such as Valkey.
//
// Each name is one hash, which a Lua script reads and writes atomically and
// times by the server's clock. It has no expiry of its own, because it also
// holds the last fencing token.
//
// # What Redis can lose
//
// Redis confirms a write before it is on disk or on a replica. A server
// without persistence forgets every lease when it restarts, one that appends
// to a file every second may forget the last second, and a failover may
// promote a replica that has not seen the latest leases. The name can then be
// taken while its holder still believes it holds it, until the holder's next
// renewal fails. A server with an allkeys eviction policy may drop leases at
// any time: use noeviction or a volatile policy.
//
// So that fencing still works after such a loss, a new token is the greater
// of the previous one plus one and the server's clock in microseconds. Tokens
// keep rising across lost data as long as the clock of the server that takes
// over is not behind the last token. That is likely, not guaranteed; where it
// must be, keep the leases in the database that holds the protected data.
package redis

import (
	"context"
	"errors"
	"time"

	"github.com/luminyra/lock"
	goredis "github.com/redis/go-redis/v9"
)

// DefaultPrefix starts the keys of a Store that is given none.
const DefaultPrefix = "lock:"

// Config sets up a Store.
type Config struct {
	// Client is the application's client: of a single server, a cluster or
	// sentinels. Required. The caller closes it.
	//
	// Set its ContextTimeoutEnabled option: go-redis otherwise ignores the
	// deadline of a context, and a server that stops answering holds each
	// call for the client's own timeouts and retries. A lease is given up in
	// time even then, but Lock and Release return late.
	Client goredis.UniversalClient
	// Prefix starts every key the store writes, to keep them apart from the
	// application's own. Empty selects DefaultPrefix.
	Prefix string
}

// Store is a lock.Store in Redis. It needs Redis 5 or later, and works on a
// cluster, since each name is a single key. It is safe for concurrent use.
type Store struct {
	client goredis.UniversalClient
	prefix string
}

var _ lock.Store = (*Store)(nil)

// New returns a Store on the client. It does not reach the server.
func New(cfg Config) (*Store, error) {
	if cfg.Client == nil {
		return nil, errors.New("lock/redis: Client is required")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = DefaultPrefix
	}
	return &Store{client: cfg.Client, prefix: cfg.Prefix}, nil
}

// The scripts count in microseconds since 1970, which a Lua number holds
// exactly. string.format keeps Lua from rounding them to 14 digits.
const now = `
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000000 + tonumber(time[2])
local lease = redis.call('HMGET', KEYS[1], 'owner', 'token', 'expires')
local held = lease[1] and lease[1] ~= '' and tonumber(lease[3]) > now
`

var (
	// acquire returns the token, or 0 if another owner holds the name.
	acquire = goredis.NewScript(now + `
if held and lease[1] ~= ARGV[1] then
	return 0
end
local token = tonumber(lease[2] or '0')
if not held then
	token = math.max(token + 1, now)
end
redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'token', string.format('%.0f', token),
	'expires', string.format('%.0f', now + tonumber(ARGV[2])))
return token
`)
	// renew returns 1, or 0 if the owner does not hold the name.
	renew = goredis.NewScript(now + `
if not held or lease[1] ~= ARGV[1] then
	return 0
end
redis.call('HSET', KEYS[1], 'expires', string.format('%.0f', now + tonumber(ARGV[2])))
return 1
`)
	release = goredis.NewScript(`
if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
	redis.call('HSET', KEYS[1], 'owner', '', 'expires', '0')
end
return 1
`)
)

// Acquire implements lock.Store.
func (s *Store) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (int64, error) {
	token, err := acquire.Run(ctx, s.client, []string{s.prefix + name}, owner, micros(ttl)).Int64()
	if err != nil {
		return 0, err
	}
	if token == 0 {
		return 0, lock.ErrHeld
	}
	return token, nil
}

// Renew implements lock.Store.
func (s *Store) Renew(ctx context.Context, name, owner string, ttl time.Duration) error {
	renewed, err := renew.Run(ctx, s.client, []string{s.prefix + name}, owner, micros(ttl)).Int64()
	if err != nil {
		return err
	}
	if renewed == 0 {
		return lock.ErrLost
	}
	return nil
}

// Release implements lock.Store.
func (s *Store) Release(ctx context.Context, name, owner string) error {
	return release.Run(ctx, s.client, []string{s.prefix + name}, owner).Err()
}

// micros rounds up, so that the store never keeps a lease for less than
// asked.
func micros(d time.Duration) int64 { return int64((d + time.Microsecond - 1) / time.Microsecond) }
