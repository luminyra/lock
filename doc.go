// Package lock holds named locks across processes, as leases with fencing
// tokens, in a store that the processes share: PostgreSQL or SQLite with
// [SQL], Redis and NATS with the modules redis and nats, or one process with
// [Memory].
//
// # Leases
//
// A [Client] takes a name for a time to live. A [Lease] renews itself in the
// background until it is released, so work may take as long as it needs, and
// a name whose holder crashed is free again once the time to live has passed.
// [Client.Do] and [Client.TryDo] run a function while holding a name,
// [Client.Lead] elects a leader, and [Client.Lock] and [Client.TryLock]
// return the Lease itself.
//
// # What a lease does not promise
//
// A lease alone is not mutual exclusion. The holder can be suspended at any
// point, by a garbage collector, a virtual machine or the scheduler, and go on
// after its lease has ended and another process has taken the name. No check
// before a write closes that gap. The resource that the lock protects has to:
// each lease has a [Lease.Token], greater than those of all earlier leases on
// the name, and the resource refuses a write whose token is lower than the
// highest it has seen. In SQL:
//
//	UPDATE reports SET body = $1, fence = $2 WHERE id = $3 AND fence <= $2
//
// An update of no rows means that a later holder has been there. A holder
// that reads before it writes raises the fence first, so that nothing changes
// between its read and its write. Without a check like this, use a lease only
// where two processes at work at once waste effort but do no harm.
//
// # When a lease ends
//
// [Lease.Context] ends as soon as the process can no longer prove that it
// holds the name: Config.Margin before the time to live has passed, counted on
// the local monotonic clock from the moment it sent the last request that the
// store confirmed. The clocks of the process and the store are never compared;
// they only have to run at about the same speed. A renewal that failed may
// have reached the store, but does not count. Where the monotonic clock stands
// still while the machine sleeps, as on Linux and macOS, a holder that wakes up
// finds out at its next renewal; the fencing token covers that case too.
package lock
