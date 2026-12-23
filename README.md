<img align="right" src="https://images.luminyra.dev/luminyra/github/lock/logo-v6.webp" alt="A boat waiting at a wooden canal lock." width="96" height="96">

# lock

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/lock.svg)](https://pkg.go.dev/github.com/luminyra/lock)
[![CI](https://github.com/luminyra/lock/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/lock/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/lock)](https://goreportcard.com/report/github.com/luminyra/lock)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

lock holds named locks across processes: one replica runs the nightly report, one leads, each takes a node ID of its own. Like the lock of a canal, it lets one boat through at a time, and it numbers the boats, so that whatever lies behind it can turn away one that comes late.

- **Leases that look after themselves.** A lock is a lease: it renews in the background while the work runs, and a name whose holder crashed is free again after its time to live. The lease's context ends *before* the store may give the name to someone else.
- **Fencing tokens.** Every lease on a name carries a higher number than all earlier ones. The database or service behind the lock compares it and refuses a holder that was suspended and came back late, which no lock service can prevent by itself.
- **The store you already have.** PostgreSQL or SQLite through `database/sql`, Redis, or NATS JetStream, all behind a three-method interface and one contract test suite. The root module has no dependencies.
- **Safe when things fail.** Time is counted on the local monotonic clock from the last request the store confirmed. Wall clocks of different machines are never compared, a renewal with an unknown outcome does not count, and releasing never frees another holder's lock.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/lock/cover.webp" alt="A red boat waits behind closed wooden gates in a narrow canal." width="640"></p>

## Contents

- [When to use it](#when-to-use-it) · [A lease is not mutual exclusion](#a-lease-is-not-mutual-exclusion) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [Stores](#stores) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use lock when work that spans more than one database transaction should run in one process at a time: a job that calls other services, a scheduler or a poller with several replicas, a migration, a number that each process needs for itself.

If everything the lock protects is in one database, the database does it better. These have no time to live to outlast and no token to check:

| Situation | Better answer |
| --- | --- |
| Something must happen once, such as one invoice per order | a **unique constraint**, and `INSERT ... ON CONFLICT DO NOTHING` |
| Read a row, decide, write it back | a **transaction** with a row lock: `SELECT ... FOR UPDATE` |
| Several workers take tasks from a table | `SELECT ... FOR UPDATE SKIP LOCKED` in the worker's transaction |
| A short critical section in PostgreSQL that no single row stands for | `SELECT pg_advisory_xact_lock(hashtextextended('name', 0))` at the start of the transaction |

A row lock or an advisory lock ends with its transaction, and the writes of a transaction that lost its connection never commit, so holder and effect cannot come apart. What they cost is a transaction, with its connection, that stays open for as long as the work takes. When that is minutes, or the work is outside the database, use a lease.

lock has no reader/writer locks and no semaphores, does not queue waiting contenders in order, and does not implement Redlock over several Redis servers.

### Compared with others

- **[redsync](https://github.com/go-redsync/redsync)** implements Redlock: it takes a lock on a majority of independent Redis servers, so it survives the loss of a minority of them, which lock's Redis store does not. It has no fencing token, relies on the clocks of those servers advancing at a similar rate, and leaves it to the caller to extend a lock during long work.
- **[pglock](https://github.com/cirello-io/pglock)** keeps leases in PostgreSQL with heartbeats, much as lock's SQL store does, and can store data with a lock. Its contenders watch a row for a whole lease before they take over, so not even the database's clock matters; lock uses the database's clock and can take an expired name at once. lock adds the fencing token as part of the contract, a context that ends in time, and other stores.
- **[etcd elections](https://pkg.go.dev/go.etcd.io/etcd/client/v3/concurrency)** rest on a store replicated by consensus. Waiting candidates queue in order and are notified, where lock polls, and a write to etcd itself can be made conditional on still owning the key. If you run etcd and the protected state lives there, use it. lock is for services that do not want to run a consensus cluster for this.

## A lease is not mutual exclusion

A lease says that the store will not give the name to anyone else for a while. It cannot stop its holder. A process can be suspended at any point, by a garbage collector, a virtual machine, a laptop lid or an overloaded host:

```text
A takes "report", token 7
A checks its lease: fine
A is suspended                      the lease expires
                                    B takes "report", token 8, and writes
A wakes up and writes, over B's work
```

No timeout and no check just before the write closes this gap, in lock or in any other lock service. **The protected resource has to refuse A**, by comparing the fencing token. In SQL, keep the highest token next to the data, here in a column `fence BIGINT NOT NULL DEFAULT 0`:

```sql
-- When the work begins, before reading anything it depends on:
UPDATE reports SET fence = $1 WHERE id = $2 AND fence <= $1;

-- Every write:
UPDATE reports SET body = $1, fence = $2 WHERE id = $3 AND fence <= $2;
```

If an update changes no row, a later holder has been there: stop. The first statement matters when the new holder reads before it writes. Until the fence is raised, a write by the former holder still goes through, and the new one may have read the old state already.

A service that is not a database can do the same with a number it keeps. One that can compare nothing, such as an e-mail provider, can at best be given an idempotency key. If you cannot check the token, treat the lock as an optimization: it makes two workers on one task rare, not impossible.

In the [runnable example](example_test.go), the two holders get tokens 1 and 2.

<a href="https://images.luminyra.dev/luminyra/github/lock/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/lock/demo.webp" alt="The store accepts new with token 2 and rejects old with token 1. The report still contains new." width="960"></a>

The [test suite](integration/sqlite_test.go) plays this through with a process that is really suspended (`TestSuspendedProcess`).

## Install

```sh
go get github.com/luminyra/lock@main
```

There is no tagged version yet, so this installs the main branch. The root module imports only the standard library; you bring the `database/sql` driver. The stores for Redis and NATS are modules of their own, `github.com/luminyra/lock/redis` and `github.com/luminyra/lock/nats`, so that you download their clients only if you use them. Until the first tagged version, a module that uses one of them also needs `go mod edit -replace github.com/luminyra/lock=github.com/luminyra/lock@main` before the `go get`. Requires Go 1.27 or later.

## Getting started

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/lock"
)

func main() {
	// Memory works within one process. See Stores for the others.
	locks, err := lock.New(new(lock.Memory), lock.Config{TTL: 30 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	for range 2 {
		err = locks.Do(ctx, "nightly-report", func(ctx context.Context, token int64) error {
			fmt.Println("running with token", token)

			// Meanwhile, nobody else gets the name.
			_, err := locks.TryLock(ctx, "nightly-report")
			fmt.Println(err, errors.Is(err, lock.ErrHeld))
			return nil
		})
		if err != nil {
			log.Fatal(err)
		}
	}
}
```

```text
running with token 1
lock: acquire "nightly-report": held by another owner true
running with token 2
lock: acquire "nightly-report": held by another owner true
```

Create one `Client` per store and share it: it is safe for concurrent use.

## Common tasks

### Run a function while holding a name

| Call | If the name is held |
| --- | --- |
| `locks.Do(ctx, name, fn)` | waits until ctx ends |
| `locks.TryDo(ctx, name, fn)` | returns `lock.ErrHeld` without calling fn |

The function's context ends with `ctx`, and as soon as the lease can no longer be proven; pass it to everything the function calls. Both wait for the function to return, release the name and return the function's error. If the lease was lost on the way, the error also wraps `lock.ErrLost`, even if the function returned nil.

### Elect a leader

```go
err := locks.Lead(ctx, "scheduler", func(ctx context.Context, token int64) error {
	return runScheduler(ctx, token) // until ctx ends
})
```

`Lead` campaigns until this process leads and calls the function. When the leadership is lost, the function's context ends; `Lead` waits for it to return and only then campaigns again. A store that is down does not end the campaign. `Lead` returns nil when `ctx` ends, and the function's result if it returns while it still leads.

### Hold a lease yourself

```go
lease, err := locks.TryLock(ctx, "import") // or Lock, which waits
if errors.Is(err, lock.ErrHeld) {
	return nil // someone else is at it
}
if err != nil {
	return err
}
defer lease.Release()

rows, err := db.QueryContext(lease.Context(), ...)
```

`ctx` bounds the acquisition only. The lease lives until `Release`, which must be called, and `lease.Context()` ends when it is lost; `context.Cause` tells `lock.ErrLost` from `lock.ErrReleased`. `Release` may be called more than once and needs no context, so it works in a `defer` after the request was canceled.

### Take the first free of N names

To give each process a number that no other has, such as the node ID of an ID generator, try the numbers in turn:

```go
func firstFree(ctx context.Context, locks *lock.Client, prefix string, n int) (int, *lock.Lease, error) {
	for i := range n {
		lease, err := locks.TryLock(ctx, prefix+strconv.Itoa(i))
		if errors.Is(err, lock.ErrHeld) {
			continue
		}
		return i, lease, err
	}
	return 0, nil, errAllTaken
}
```

Stop using the number when `lease.Context().Done()` is closed, and call `lease.Release` at the end. Each try is a round trip; with many processes and a large N, start at a random number. This use has nothing to compare a token with, so choose a `Margin` longer than any pause you expect.

### Choose the times

| `lock.Config` | Default | Meaning |
| --- | --- | --- |
| `TTL` | 30 s | how long a name stays taken after its holder crashed |
| `Margin` | TTL / 5 | how long before that a holder that cannot renew is told to stop: the time your work needs to stop |
| `Poll` | 1 s | the longest pause between attempts of a waiting contender |
| `OnError` | `slog.Default` | receives errors that the client handles itself, such as a renewal it will retry |

A lease is renewed every third of `TTL - Margin`, and after a failure four times as often, so with the defaults it survives a store that refuses calls or leaves them hanging for 14 seconds. Each try may take a sixth of `TTL - Margin`, 4 seconds with the defaults, so three tries fit even if all of them hang. A shorter TTL frees the names of crashed holders sooner and tolerates less. Waiting contenders poll: they are served in no particular order, and each costs the store a small query per `Poll`.

## Stores

```go
// PostgreSQL or SQLite, with any database/sql driver
store, err := lock.NewSQL(db, lock.Postgres, "") // table lock_leases
err = store.CreateTables(ctx)                    // or add store.Schema() to your migrations

// Redis
store, err := redis.New(redis.Config{Client: client})

// NATS JetStream
store, err := nats.New(ctx, nats.Config{JetStream: js, Bucket: "locks", Replicas: 3})
```

All of them time leases by the clock of the server, or for SQLite of the host, and compare owners atomically. They differ in what they can lose, and a lost lease means two holders until the first one notices:

| Store | Fencing token | What can be lost |
| --- | --- | --- |
| `lock.SQL` on PostgreSQL | counter per name | nothing in a crash with default settings; the latest writes when an asynchronous replica is promoted or a backup restored |
| `lock.SQL` on SQLite | counter per name | nothing on one host, within the durability of the file's `synchronous` setting |
| `redis` | greater of last + 1 and the server's clock in microseconds | everything on a restart without persistence; about the last second with `appendfsync everysec`; the latest writes in a failover |
| `nats` | revision of the key in its stream | the latest writes if the operating system crashes with one replica, since JetStream flushes to disk every two minutes by default |
| `lock.Memory` | counter | everything when the process ends; for tests and single processes |

Good to know:

- **Keep the leases with the data.** If the fence is in PostgreSQL, a lease table in the same database is lost or kept together with it.
- **Redis tokens** use the clock so that they keep rising after data was lost, as long as the clock of the new server is not behind. They are large numbers with gaps. Keep the eviction policy at `noeviction` or `volatile-*`, and set `ContextTimeoutEnabled` on the client.
- **NATS counts whole seconds.** A TTL is rounded up, and the server sweeps expired keys periodically, so a crashed holder's name is free up to about two seconds late, never early. NATS Server 2.11 or later is required.
- **SQL and Redis keep a row or key for each name**, about a hundred bytes, because it holds the last token. Use a limited set of names there, not one per request. NATS leaves nothing behind.
- **A clock that jumps forward** on the store's host ends leases early there. The fence covers that too.
- PostgreSQL works through PgBouncer in transaction mode, since a lease holds no session.

To write another store, implement `lock.Store` and run `locktest.Run` against it.

## How it works

The client makes up a random owner for each lease, and the store compares it in every call: `Acquire` succeeds if the name is free, expired or already this owner's; `Renew` and `Release` do nothing for anyone but the owner. Because an owner can ask again and gets the same lease back, a lost reply does not make a contender wait for its own ghost.

The time of a lease counts from the moment *before* the request was sent, on the local monotonic clock, while the store counts from when the request arrived. The local view therefore ends first, by the margin and the travel time. A timer that is independent of the renewals ends the context at that point, so a store that hangs cannot keep a lease alive. Only a confirmed renewal moves the end. One that timed out may have reached the store, which then holds the name a little longer than needed: that costs time, never safety. A request that is still under way when its caller gives up can take or extend a name in the same way, for at most one TTL. A lease that has ended never comes back, even if a confirmation arrives late.

The two clocks only need to run at about the same speed. Where the monotonic clock stands still while the machine sleeps, as on Linux and macOS, a holder that wakes up believes in its lease until the next renewal fails, which is one more reason for the fence.

The SQL store takes a name in a single statement, `INSERT ... ON CONFLICT DO UPDATE ... WHERE` expired, with `clock_timestamp()` evaluated after any wait for the row; on PostgreSQL, a contender that finds the name held only reads. The Redis store runs Lua scripts on one hash per name. The NATS store reads the key from the stream's leader and writes it with a compare-and-set on its revision and a TTL on the message.

## API at a glance

| Task | API |
| --- | --- |
| Set up | `New`, `Client`, `Config`, `DefaultTTL`, `DefaultPoll`, `MinTTL`, `MaxName` |
| Run a function | `Client.Do`, `Client.TryDo`, `Client.Lead` |
| Hold a lease | `Client.TryLock`, `Client.Lock`, `Lease.Context`, `Lease.Held`, `Lease.Token`, `Lease.Name`, `Lease.Release` |
| Tell errors apart | `ErrHeld`, `ErrLost`, `ErrReleased`, `ErrInvalid` |
| Store in SQL | `NewSQL`, `SQL.Schema`, `SQL.CreateTables`, `Postgres`, `SQLite`, `DB`, `DefaultTable` |
| Store elsewhere | `Memory`, `redis.New`, `nats.New` |
| Write a store | `Store`, `locktest.Run`, `locktest.Harness` |

## Development

`make check` checks formatting and module metadata, vets, runs shuffled race tests in every module and enforces 95% statement coverage of each package. The client is tested on a simulated clock with a store that fails, hangs and loses replies at random; the SQLite tests run on a real file, one of them with a second process that is suspended while it holds the lock. The unit tests of the Redis and NATS stores use stand-ins for the servers.

`make integration` runs the contract suite against PostgreSQL 18, Redis 8 and NATS 2.12 in disposable Docker containers. It then breaks connections, silences them, and stops and starts the servers, checking that a holder gives up before another one takes over and that tokens keep rising. `make bench` measures the client on the memory store, and `make vuln` runs govulncheck.

## Versioning

lock follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

lock is released under the [MIT License](LICENSE).
