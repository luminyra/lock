package redis

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/locktest"
	goredis "github.com/redis/go-redis/v9"
)

// scripts is a client hook that answers the store's scripts in place of a
// server. The scripts themselves run in the integration module.
type scripts struct {
	leases lock.Memory
	fail   error
	keys   map[string]bool
}

func (s *scripts) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (s *scripts) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func (s *scripts) ProcessHook(goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		n, err := s.answer(ctx, cmd.Args())
		if err != nil {
			cmd.SetErr(err)
			return err
		}
		cmd.(*goredis.Cmd).SetVal(n)
		return nil
	}
}

// answer takes evalsha sha 1 key owner [micros].
func (s *scripts) answer(ctx context.Context, args []any) (int64, error) {
	if s.fail != nil {
		return 0, s.fail
	}
	if args[0] != "evalsha" || args[2] != 1 {
		return 0, fmt.Errorf("unexpected command %v", args)
	}
	key, owner := args[3].(string), args[4].(string)
	if s.keys != nil {
		s.keys[key] = true
	}
	ttl := func() time.Duration { return time.Duration(args[5].(int64)) * time.Microsecond }
	switch args[1] {
	case acquire.Hash():
		token, err := s.leases.Acquire(ctx, key, owner, ttl())
		if errors.Is(err, lock.ErrHeld) {
			return 0, nil
		}
		return token, err
	case renew.Hash():
		err := s.leases.Renew(ctx, key, owner, ttl())
		if errors.Is(err, lock.ErrLost) {
			return 0, nil
		}
		return 1, err
	case release.Hash():
		return 1, s.leases.Release(ctx, key, owner)
	}
	return 0, fmt.Errorf("unknown script %v", args[1])
}

func newStore(t *testing.T, s *scripts, prefix string) *Store {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{})
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(s)
	store, err := New(Config{Client: client, Prefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestStore(t *testing.T) {
	locktest.Run(t, locktest.Harness{New: func(t *testing.T) lock.Store { return newStore(t, &scripts{}, "") }})
}

func TestNew(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("made a store of no client")
	}
	for prefix, want := range map[string]string{"": "lock:a", "app:locks:": "app:locks:a"} {
		s := &scripts{keys: map[string]bool{}}
		if _, err := newStore(t, s, prefix).Acquire(t.Context(), "a", "alice", time.Minute); err != nil {
			t.Fatal(err)
		}
		if len(s.keys) != 1 || !s.keys[want] {
			t.Errorf("prefix %q: keys %v, want %s", prefix, s.keys, want)
		}
	}
}

// An error of the server is neither a held name nor a lost lease.
func TestServerFails(t *testing.T) {
	down := errors.New("LOADING Redis is loading the dataset in memory")
	s := newStore(t, &scripts{fail: down}, "")
	if _, err := s.Acquire(t.Context(), "a", "alice", time.Minute); !errors.Is(err, down) {
		t.Errorf("acquire: %v", err)
	}
	if err := s.Renew(t.Context(), "a", "alice", time.Minute); !errors.Is(err, down) {
		t.Errorf("renew: %v", err)
	}
	if err := s.Release(t.Context(), "a", "alice"); !errors.Is(err, down) {
		t.Errorf("release: %v", err)
	}
}

func TestMicros(t *testing.T) {
	for d, want := range map[time.Duration]int64{1: 1, time.Microsecond: 1, time.Microsecond + 1: 2, time.Second: 1e6} {
		if got := micros(d); got != want {
			t.Errorf("micros(%s) = %d, want %d", d, got, want)
		}
	}
}
