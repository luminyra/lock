package nats

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/locktest"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// fakeJS applies publishes to a stream as a JetStream server does: with the
// expected sequence of the subject and TTLs, keeping the last message of each
// subject.
type fakeJS struct {
	jetstream.JetStream
	options jetstream.JetStreamOptions

	mu         sync.Mutex
	cfg        jetstream.StreamConfig
	seq        uint64
	msgs       map[string]fakeMsg
	failNew    error
	failGet    error
	failPub    error
	beforePub  func() // runs before each publish, without the mutex
	lastHeader natsgo.Header
}

type fakeStream struct {
	jetstream.Stream
	*fakeJS // its fields; its methods are not a stream's
}

type fakeMsg struct {
	jetstream.RawStreamMsg
	expires time.Time
}

func (f *fakeJS) Options() jetstream.JetStreamOptions { return f.options }

func (f *fakeJS) CreateOrUpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	f.cfg = cfg
	return fakeStream{fakeJS: f}, f.failNew
}

func (f fakeStream) GetLastMsgForSubject(ctx context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGet != nil {
		return nil, f.failGet
	}
	m, ok := f.last(subject)
	if !ok {
		return nil, jetstream.ErrMsgNotFound
	}
	return &m.RawStreamMsg, nil
}

func (f *fakeJS) last(subject string) (fakeMsg, bool) {
	m, ok := f.msgs[subject]
	if ok && !time.Now().Before(m.expires) {
		delete(f.msgs, subject)
		return fakeMsg{}, false
	}
	return m, ok
}

func (f *fakeJS) PublishMsg(ctx context.Context, m *natsgo.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if f.beforePub != nil {
		f.beforePub()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPub != nil {
		return nil, f.failPub
	}
	subject := m.Subject[strings.Index(m.Subject, "$KV."):]
	last, _ := f.last(subject)
	if m.Header.Get(jetstream.ExpectedLastSubjSeqHeader) != strconv.FormatUint(last.Sequence, 10) {
		return nil, fmt.Errorf("nats: %w", &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence})
	}
	ttl, err := time.ParseDuration(m.Header.Get(jetstream.MsgTTLHeader))
	if err != nil || ttl < time.Second || ttl%time.Second != 0 {
		return nil, fmt.Errorf("TTL %s: %w", ttl, err)
	}
	f.lastHeader = m.Header
	f.put(subject, m.Header, m.Data, ttl)
	return &jetstream.PubAck{Sequence: f.seq}, nil
}

func (f *fakeJS) put(subject string, h natsgo.Header, data []byte, ttl time.Duration) {
	f.seq++
	f.msgs[subject] = fakeMsg{jetstream.RawStreamMsg{Subject: subject, Sequence: f.seq, Header: h, Data: data}, time.Now().Add(ttl)}
}

func newStore(t *testing.T) (*Store, *fakeJS) {
	t.Helper()
	js := &fakeJS{msgs: map[string]fakeMsg{}}
	s, err := New(t.Context(), Config{JetStream: js})
	if err != nil {
		t.Fatal(err)
	}
	return s, js
}

func TestStore(t *testing.T) {
	locktest.Run(t, locktest.Harness{TTL: time.Second, Late: time.Second, New: func(t *testing.T) lock.Store {
		s, _ := newStore(t)
		return s
	}})
}

func TestNew(t *testing.T) {
	ctx := t.Context()
	if _, err := New(ctx, Config{}); err == nil {
		t.Error("made a store without JetStream")
	}
	js := &fakeJS{}
	for _, bucket := range []string{"a.b", "a b", "*", "锁"} {
		if _, err := New(ctx, Config{JetStream: js, Bucket: bucket}); err == nil {
			t.Errorf("bucket %q was accepted", bucket)
		}
	}
	if _, err := New(ctx, Config{JetStream: js, Bucket: "jobs", Replicas: 3}); err != nil {
		t.Fatal(err)
	}
	if c := js.cfg; c.Name != "KV_jobs" || c.Subjects[0] != "$KV.jobs.>" || c.Replicas != 3 || c.MaxMsgsPerSubject != 1 ||
		!c.AllowMsgTTL || !c.AllowRollup || c.AllowDirect || c.Storage != jetstream.FileStorage {
		t.Errorf("stream %+v", c)
	}
	js.failNew = errors.New("no")
	if _, err := New(ctx, Config{JetStream: js}); !errors.Is(err, js.failNew) || !strings.Contains(err.Error(), "2.11") {
		t.Errorf("got %v", err)
	}
}

func TestDomain(t *testing.T) {
	for _, tt := range []struct {
		options jetstream.JetStreamOptions
		want    string
	}{
		{jetstream.JetStreamOptions{}, ""},
		{jetstream.JetStreamOptions{APIPrefix: "$JS.API"}, ""},
		{jetstream.JetStreamOptions{APIPrefix: "$JS.API."}, ""},
		{jetstream.JetStreamOptions{Domain: "hub"}, "$JS.hub.API."},
		{jetstream.JetStreamOptions{APIPrefix: "$JS.hub.API"}, "$JS.hub.API."},
		{jetstream.JetStreamOptions{APIPrefix: "acc."}, "acc."},
	} {
		if got := domain(tt.options); got != tt.want {
			t.Errorf("%+v: %q, want %q", tt.options, got, tt.want)
		}
	}
}

func TestTTL(t *testing.T) {
	s, js := newStore(t)
	for ttl, want := range map[time.Duration]string{
		100 * time.Millisecond: "1s", time.Second: "1s", time.Second + 1: "2s", 90 * time.Second: "90s",
	} {
		if _, err := s.Acquire(t.Context(), "a", "alice", ttl); err != nil {
			t.Fatal(err)
		}
		if got := js.lastHeader.Get(jetstream.MsgTTLHeader); got != want {
			t.Errorf("%s became %s, want %s", ttl, got, want)
		}
	}
}

// Another write between the read and the write of a call makes it look
// again.
func TestConflicts(t *testing.T) {
	ctx := t.Context()
	s, js := newStore(t)
	subject := "$KV.locks.a"
	rival := func(times int, data string) {
		js.beforePub = func() {
			if times > 0 {
				times--
				js.mu.Lock()
				defer js.mu.Unlock()
				js.put(subject, nil, []byte(data), time.Minute)
			}
		}
	}
	// A rival takes the free name first.
	rival(1, `{"owner":"bob"}`)
	if _, err := s.Acquire(ctx, "a", "alice", time.Minute); !errors.Is(err, lock.ErrHeld) {
		t.Fatalf("acquire: %v", err)
	}
	if err := s.Release(ctx, "a", "bob"); err != nil {
		t.Fatal(err)
	}
	token, err := s.Acquire(ctx, "a", "alice", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// An earlier renewal of the same lease, given up as failed, arrives
	// during the next one.
	mine := fmt.Sprintf(`{"owner":"alice","token":%d}`, token)
	rival(2, mine)
	if err := s.Renew(ctx, "a", "alice", time.Minute); err != nil {
		t.Fatal(err)
	}
	if again, err := s.Acquire(ctx, "a", "alice", time.Minute); again != token || err != nil {
		t.Fatalf("token %d, had %d, %v", again, token, err)
	}
	// Calls give up at some point.
	rival(1000, mine)
	if err := s.Renew(ctx, "a", "alice", time.Minute); !errors.Is(err, errChanging) {
		t.Errorf("renew: %v", err)
	}
	if err := s.Release(ctx, "a", "alice"); !errors.Is(err, errChanging) {
		t.Errorf("release: %v", err)
	}
	if _, err := s.Acquire(ctx, "a", "alice", time.Minute); !errors.Is(err, lock.ErrHeld) {
		t.Errorf("acquire: %v", err)
	}
	// A rival takes over during a renewal.
	rival(1, `{"owner":"bob"}`)
	if err := s.Renew(ctx, "a", "alice", time.Minute); !errors.Is(err, lock.ErrLost) {
		t.Errorf("renew: %v", err)
	}
}

func TestServerFails(t *testing.T) {
	ctx := t.Context()
	down := errors.New("no responders")
	s, js := newStore(t)
	all := func(want error) {
		t.Helper()
		if _, err := s.Acquire(ctx, "a", "alice", time.Minute); !errors.Is(err, want) {
			t.Errorf("acquire: %v", err)
		}
		if err := s.Renew(ctx, "a", "alice", time.Minute); !errors.Is(err, want) {
			t.Errorf("renew: %v", err)
		}
		if err := s.Release(ctx, "a", "alice"); !errors.Is(err, want) {
			t.Errorf("release: %v", err)
		}
	}
	if _, err := s.Acquire(ctx, "a", "alice", time.Minute); err != nil {
		t.Fatal(err)
	}
	js.failPub = down
	all(down)
	js.failPub, js.failGet = nil, down
	all(down)
	js.failGet = nil

	// A value that is not a lease belongs to someone else's data.
	for _, data := range []string{"text", "{}", ""} {
		js.put("$KV.locks.junk", nil, []byte(data), time.Minute)
		if _, err := s.Acquire(ctx, "junk", "alice", time.Minute); err == nil || errors.Is(err, lock.ErrHeld) {
			t.Errorf("acquire over %q: %v", data, err)
		}
	}
	// The server's own marker of an expired key is a free name.
	js.put("$KV.locks.old", natsgo.Header{jetstream.MarkerReasonHeader: {"MaxAge"}}, nil, time.Minute)
	if _, err := s.Acquire(ctx, "old", "alice", time.Minute); err != nil {
		t.Error(err)
	}
}

func TestEncodeKey(t *testing.T) {
	seen := map[string]string{}
	for _, name := range []string{"alice", "a-b_c", "a.b", "a b", "用户", "=YQ", "a=", "*", ">", "YQ", "a/1"} {
		key := encodeKey(name)
		if strings.ContainsAny(key, ".*> /") {
			t.Errorf("%q became %q, not a subject token", name, key)
		}
		if other, ok := seen[key]; ok {
			t.Errorf("%q and %q share the key %q", name, other, key)
		}
		seen[key] = name
	}
}
