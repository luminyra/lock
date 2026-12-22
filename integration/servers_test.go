//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/lock"
	"github.com/luminyra/lock/locktest"
	"github.com/luminyra/lock/nats"
	"github.com/luminyra/lock/redis"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	goredis "github.com/redis/go-redis/v9"
)

func space() string { return "t" + strings.ToLower(rand.Text()[:10]) }

func (s server) direct(t *testing.T) string {
	t.Helper()
	addr, err := s.container.addr()
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func openPostgres(t *testing.T, addr string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", "postgres://postgres:test@"+addr+"/lock?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func postgres(t *testing.T) server {
	return server{
		container: containerOf(t, "LOCK_POSTGRES", "5432/tcp"),
		open: func(t *testing.T, space, addr string) lock.Store {
			db := openPostgres(t, addr)
			if _, err := db.ExecContext(t.Context(), "CREATE SCHEMA IF NOT EXISTS "+space); err != nil {
				t.Fatal(err)
			}
			return sqlStore(t, db, lock.Postgres, space+".leases")
		},
	}
}

func redisServer(t *testing.T) server {
	return server{
		container: containerOf(t, "LOCK_REDIS", "6379/tcp"),
		forgets:   true,
		open: func(t *testing.T, space, addr string) lock.Store {
			client := goredis.NewClient(&goredis.Options{Addr: addr, ContextTimeoutEnabled: true, DialTimeout: time.Second})
			t.Cleanup(func() { _ = client.Close() })
			s, err := redis.New(redis.Config{Client: client, Prefix: space + ":"})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
}

func natsServer(t *testing.T) server {
	return server{
		container: containerOf(t, "LOCK_NATS", "4222/tcp"),
		open: func(t *testing.T, space, addr string) lock.Store {
			conn, err := natsgo.Connect("nats://"+addr, natsgo.MaxReconnects(-1), natsgo.ReconnectWait(100*time.Millisecond),
				natsgo.PingInterval(time.Second), natsgo.MaxPingsOutstanding(2))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(conn.Close)
			js, err := jetstream.New(conn)
			if err != nil {
				t.Fatal(err)
			}
			s, err := nats.New(t.Context(), nats.Config{JetStream: js, Bucket: space})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
}

func contract(t *testing.T, s server, h locktest.Harness) {
	h.New = func(t *testing.T) lock.Store { return s.open(t, space(), s.direct(t)) }
	locktest.Run(t, h)
}

func TestPostgresContract(t *testing.T) {
	contract(t, postgres(t), locktest.Harness{Concurrency: 32})
}

func TestPostgresFaults(t *testing.T) { testFaults(t, postgres(t)) }

func TestRedisContract(t *testing.T) {
	contract(t, redisServer(t), locktest.Harness{Concurrency: 32})
}

func TestRedisFaults(t *testing.T) { testFaults(t, redisServer(t)) }

func TestNATSContract(t *testing.T) {
	contract(t, natsServer(t), locktest.Harness{Concurrency: 16, TTL: time.Second})
}

func TestNATSFaults(t *testing.T) { testFaults(t, natsServer(t)) }

// A bucket made by the key-value API with TTLs works too, and its keys are
// ordinary ones.
func TestNATSBucket(t *testing.T) {
	s := natsServer(t)
	conn, err := natsgo.Connect("nats://" + s.direct(t))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	bucket := space()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, LimitMarkerTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.PutString(ctx, "junk", "text"); err != nil {
		t.Fatal(err)
	}
	store, err := nats.New(ctx, nats.Config{JetStream: js, Bucket: bucket})
	if err != nil {
		t.Fatal(err)
	}
	// New turned off direct gets, which the first handle still uses.
	if kv, err = js.KeyValue(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, "KV_"+bucket)
	if err != nil {
		t.Fatal(err)
	}
	if stream.CachedInfo().Config.AllowDirect {
		t.Error("the bucket allows direct gets, which may be stale")
	}
	token, err := store.Acquire(ctx, "a", "alice", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	e, err := kv.Get(ctx, "a")
	if err != nil || e.Revision() != uint64(token) || string(e.Value()) != `{"owner":"alice"}` {
		t.Fatalf("entry %v, %v", e, err)
	}
	// Deleting the key by hand frees the name.
	if err := kv.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	next, err := store.Acquire(ctx, "a", "bob", time.Minute)
	if err != nil || next <= token {
		t.Fatalf("token %d after %d, %v", next, token, err)
	}
	if err := store.Release(ctx, "a", "bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Acquire(ctx, "junk", "alice", time.Minute); err == nil {
		t.Error("overwrote a key that holds no lease")
	}
	// A released name leaves nothing in the bucket.
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.State.Msgs == 1 { // junk
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d messages are left", info.State.Msgs)
		}
	}
}

// The fence of the README, on PostgreSQL.
func TestPostgresFence(t *testing.T) {
	s := postgres(t)
	db := openPostgres(t, s.direct(t))
	ctx := t.Context()
	schema := space()
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	store := sqlStore(t, db, lock.Postgres, schema+".leases")
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS reports"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, createReports); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO reports VALUES ('daily', '', 0)`); err != nil {
		t.Fatal(err)
	}
	var tokens []int64
	for i := range 2 {
		owner := fmt.Sprint("owner", i)
		token, err := store.Acquire(ctx, "report", owner, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, token)
		if err := store.Release(ctx, "report", owner); err != nil {
			t.Fatal(err)
		}
	}
	write := func(token int64, want bool) {
		t.Helper()
		if ok, err := writeFenced(ctx, db, fmt.Sprint("by ", token), token); ok != want || err != nil {
			t.Fatalf("write with token %d: %t, %v, want %t", token, ok, err, want)
		}
	}
	write(tokens[0], true)
	if _, err := db.ExecContext(ctx, claimReport, tokens[1], "daily"); err != nil {
		t.Fatal(err)
	}
	write(tokens[0], false)
	write(tokens[1], true)
	write(tokens[1], true)
	write(tokens[0], false)
}

// Tokens rise with the clock when the data is lost, and by one when the clock
// is behind them.
func TestRedisTokens(t *testing.T) {
	s := redisServer(t)
	addr := s.direct(t)
	name := space()
	store := s.open(t, name, addr)
	client := goredis.NewClient(&goredis.Options{Addr: addr})
	defer client.Close()
	ctx := context.Background()
	first, err := store.Acquire(ctx, "a", "alice", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Del(ctx, name+":a").Err(); err != nil {
		t.Fatal(err)
	}
	second, err := store.Acquire(ctx, "a", "bob", time.Minute)
	if err != nil || second <= first {
		t.Fatalf("token %d after lost data, had %d, %v", second, first, err)
	}
	// A clock that went back does not take the tokens back.
	future := int64(8_000_000_000_000_000)
	if err := client.HSet(ctx, name+":b", "token", future).Err(); err != nil {
		t.Fatal(err)
	}
	for i := range int64(3) {
		owner := fmt.Sprint("owner", i)
		token, err := store.Acquire(ctx, "b", owner, time.Minute)
		if err != nil || token != future+1+i {
			t.Fatalf("token %d, %v, want %d", token, err, future+1+i)
		}
		if err := store.Release(ctx, "b", owner); err != nil {
			t.Fatal(err)
		}
	}
	// The data outlives the lease: the key has no expiry.
	if ttl := client.PTTL(ctx, name+":b").Val(); ttl != -1 {
		t.Errorf("the key expires in %s", ttl)
	}
	// A key of another type is an error, not a lease.
	if err := client.Set(ctx, name+":c", "text", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Acquire(ctx, "c", "alice", time.Minute); err == nil {
		t.Error("took a key that holds text")
	}
}
