package lock_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/lock"
)

// Run a job while holding its name.
func Example() {
	locks, err := lock.New(new(lock.Memory), lock.Config{TTL: 30 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	err = locks.Do(context.Background(), "nightly-report", func(ctx context.Context, token int64) error {
		fmt.Println("running with token", token)
		// Pass ctx on: it ends when the lease is lost.
		return ctx.Err()
	})
	fmt.Println(err)
	// Output:
	// running with token 1
	// <nil>
}

// Skip the work if another process is at it.
func ExampleClient_TryDo() {
	locks, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	_ = locks.Do(ctx, "sync", func(ctx context.Context, _ int64) error {
		err := locks.TryDo(ctx, "sync", func(context.Context, int64) error {
			fmt.Println("never runs")
			return nil
		})
		fmt.Println(errors.Is(err, lock.ErrHeld))
		return nil
	})
	// Output: true
}

// Hold a name without a function around the work.
func ExampleClient_TryLock() {
	locks, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	first, err := locks.TryLock(ctx, "import")
	if err != nil {
		log.Fatal(err)
	}
	_, err = locks.TryLock(ctx, "import")
	fmt.Println(err)

	if err := first.Release(); err != nil {
		log.Fatal(err)
	}
	fmt.Println(context.Cause(first.Context()))
	second, err := locks.TryLock(ctx, "import")
	if err != nil {
		log.Fatal(err)
	}
	defer second.Release()
	fmt.Println(first.Token(), second.Token())
	// Output:
	// lock: acquire "import": held by another owner
	// lease released
	// 1 2
}

// Run a task in one of several replicas.
func ExampleClient_Lead() {
	locks, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx, shutdown := context.WithCancel(context.Background())
	err = locks.Lead(ctx, "scheduler", func(ctx context.Context, token int64) error {
		fmt.Println("leading with token", token)
		shutdown() // elsewhere: when the service stops
		<-ctx.Done()
		return ctx.Err()
	})
	fmt.Println(err)
	// Output:
	// leading with token 1
	// <nil>
}

// The resource refuses the token of a former holder.
func ExampleLease_Token() {
	var fence int64
	write := func(token int64, text string) {
		if token < fence {
			fmt.Printf("refused %q: token %d is older than %d\n", text, token, fence)
			return
		}
		fence = token
		fmt.Printf("wrote %q\n", text)
	}

	locks, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	former, err := locks.TryLock(context.Background(), "report")
	if err != nil {
		log.Fatal(err)
	}
	_ = former.Release() // or it expired while the process was suspended
	current, err := locks.TryLock(context.Background(), "report")
	if err != nil {
		log.Fatal(err)
	}
	defer current.Release()
	write(current.Token(), "new")
	write(former.Token(), "old")
	// Output:
	// wrote "new"
	// refused "old": token 1 is older than 2
}

// Add the table to a migration.
func ExampleSQL_Schema() {
	db := new(sql.DB) // sql.Open("pgx", dsn)
	store, err := lock.NewSQL(db, lock.Postgres, "jobs.leases")
	if err != nil {
		log.Fatal(err)
	}
	for _, statement := range store.Schema() {
		fmt.Println(statement)
	}
	// Output:
	// CREATE TABLE IF NOT EXISTS jobs.leases (
	// 	name       TEXT PRIMARY KEY,
	// 	owner      TEXT NOT NULL,
	// 	token      BIGINT NOT NULL,
	// 	expires_at TIMESTAMPTZ NOT NULL
	// )
}

// errAllTaken reports that each of the numbers has a holder.
var errAllTaken = errors.New("every number is taken")

// firstFree takes the lowest free number below n, such as a node ID for an ID
// generator. The number is the caller's alone until the lease ends: stop using
// it when lease.Context() is done, and release the lease at the end.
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

// Take the first free of N names, to give each process a number of its own:
//
//	func firstFree(ctx context.Context, locks *lock.Client, prefix string, n int) (int, *lock.Lease, error) {
//		for i := range n {
//			lease, err := locks.TryLock(ctx, prefix+strconv.Itoa(i))
//			if errors.Is(err, lock.ErrHeld) {
//				continue
//			}
//			return i, lease, err
//		}
//		return 0, nil, errAllTaken
//	}
func ExampleClient_TryLock_firstFree() {
	locks, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	a, leaseA, _ := firstFree(ctx, locks, "node/", 2)
	b, leaseB, _ := firstFree(ctx, locks, "node/", 2)
	_, _, err = firstFree(ctx, locks, "node/", 2)
	fmt.Println(a, b, err)

	_ = leaseA.Release()
	c, leaseC, _ := firstFree(ctx, locks, "node/", 2)
	fmt.Println(c)
	_ = leaseB.Release()
	_ = leaseC.Release()
	// Output:
	// 0 1 every number is taken
	// 0
}

// Processes that start together get different numbers.
func TestFirstFree(t *testing.T) {
	store := new(lock.Memory)
	const numbers, processes = 20, 30
	var mu sync.Mutex
	leases := map[int]*lock.Lease{}
	refused := 0
	var wg sync.WaitGroup
	for range processes {
		locks := newClient(t, store, lock.Config{})
		wg.Go(func() {
			i, lease, err := firstFree(t.Context(), locks, "node/", numbers)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case errors.Is(err, errAllTaken):
				refused++
			case err != nil:
				t.Error(err)
			case leases[i] != nil:
				t.Errorf("number %d twice", i)
			default:
				leases[i] = lease
			}
		})
	}
	wg.Wait()
	if len(leases) != numbers || refused != processes-numbers {
		t.Fatalf("%d numbers taken, %d refused", len(leases), refused)
	}
	release(t, leases[7])
	i, lease, err := firstFree(t.Context(), newClient(t, store, lock.Config{}), "node/", numbers)
	if i != 7 || err != nil {
		t.Fatalf("number %d, %v, want 7", i, err)
	}
	leases[7] = lease
	for _, l := range leases {
		release(t, l)
	}
}
