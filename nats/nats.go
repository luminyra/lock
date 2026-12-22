// Package nats keeps the leases of github.com/luminyra/lock in a NATS
// JetStream key-value bucket. It needs NATS Server 2.11 or later.
//
// Each held name is one key, written with a compare-and-set on its revision.
// The fencing token is the revision that took the name: the sequence number
// of the bucket's stream, which rises with every write to the bucket. Released
// and expired names leave nothing behind, so any number of names may be used.
//
// # Time to live
//
// The server removes a key that was not renewed by its per-message TTL, which
// counts whole seconds and is at least one. The store rounds a lease up to
// the next second, and the server sweeps expired keys periodically, so a name
// whose holder crashed is free up to about two seconds after the lease's TTL.
// It is never free before. Choose a lock.Config.TTL of several seconds; one
// of 100 milliseconds is kept for a second.
//
// # What NATS can lose
//
// JetStream confirms a write once a majority of the bucket's replicas have
// it, but by default flushes it to disk only every two minutes. With one
// replica, a crash of the operating system can lose the latest leases and
// reuse their revisions as tokens; a crash or restart of the server alone
// does not. Set Config.Replicas to 3 on a cluster, or sync_interval to always
// in the server's configuration. Deleting the bucket starts the tokens again
// at 1.
package nats

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/lock"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// DefaultBucket is the bucket of a Store that is given none.
const DefaultBucket = "locks"

// Config selects the bucket of a Store.
type Config struct {
	// JetStream is the application's JetStream context. Required.
	JetStream jetstream.JetStream

	// Bucket names the key-value bucket, which New creates or updates. Use a
	// bucket for leases only: New turns off its direct gets, which breaks
	// key-value handles that were opened before. Empty selects
	// DefaultBucket.
	Bucket string

	// Replicas is the bucket's replication factor. Zero selects one.
	Replicas int
}

// Store is a lock.Store on a JetStream key-value bucket. It is safe for
// concurrent use.
type Store struct {
	js     jetstream.JetStream
	stream jetstream.Stream
	read   string // subject of a key without the key
	write  string // the same for a publish, which may cross into a domain
}

var _ lock.Store = (*Store)(nil)

// record is the value of a key.
type record struct {
	Owner string `json:"owner"`
	// Token is the revision that took the name. The first record of a lease
	// cannot know its own and leaves it out.
	Token uint64 `json:"token,omitempty"`
}

// attempts bounds how often a call starts over because the key changed
// between its read and its write.
const attempts = 5

// New creates or updates the bucket and returns a Store on it.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.JetStream == nil {
		return nil, errors.New("lock/nats: JetStream is required")
	}
	if cfg.Bucket == "" {
		cfg.Bucket = DefaultBucket
	}
	if strings.ContainsFunc(cfg.Bucket, func(r rune) bool { return !plain(r) }) {
		return nil, fmt.Errorf("lock/nats: invalid bucket name %q", cfg.Bucket)
	}
	subject := "$KV." + cfg.Bucket + "."
	// The stream of a key-value bucket, but without direct gets: those may
	// be answered by a replica that has not seen the latest write, and a
	// holder would conclude that it lost its lease.
	stream, err := cfg.JetStream.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:              "KV_" + cfg.Bucket,
		Description:       "leases: name -> owner, fencing token",
		Subjects:          []string{subject + ">"},
		MaxMsgsPerSubject: 1,
		MaxBytes:          -1,
		MaxMsgSize:        -1,
		MaxMsgs:           -1,
		MaxConsumers:      -1,
		Discard:           jetstream.DiscardNew,
		Storage:           jetstream.FileStorage,
		Replicas:          max(cfg.Replicas, 1),
		AllowRollup:       true,
		DenyDelete:        true,
		AllowDirect:       false,
		AllowMsgTTL:       true,
	})
	if err != nil {
		return nil, fmt.Errorf("lock/nats: bucket %s (needs NATS Server 2.11 or later): %w", cfg.Bucket, err)
	}
	return &Store{js: cfg.JetStream, stream: stream, read: subject, write: domain(cfg.JetStream.Options()) + subject}, nil
}

// domain returns what a publish to a bucket in another JetStream domain or
// account puts before the subject.
func domain(o jetstream.JetStreamOptions) string {
	switch {
	case o.Domain != "":
		return "$JS." + o.Domain + ".API."
	case o.APIPrefix != "" && strings.TrimSuffix(o.APIPrefix, ".")+"." != jetstream.DefaultAPIPrefix:
		return strings.TrimSuffix(o.APIPrefix, ".") + "."
	}
	return ""
}

// Acquire implements lock.Store.
func (s *Store) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (int64, error) {
	key := encodeKey(name)
	for range attempts {
		rec, rev, err := s.load(ctx, key)
		if err != nil {
			return 0, err
		}
		if rec.Owner != "" && rec.Owner != owner {
			return 0, lock.ErrHeld
		}
		seq, err := s.store(ctx, key, record{Owner: owner, Token: rec.Token}, rev, ttl)
		if conflict(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if rec.Owner == owner {
			seq = rec.Token
		}
		return int64(seq), nil
	}
	// The name changed hands under each attempt: others are taking it.
	return 0, lock.ErrHeld
}

// Renew implements lock.Store.
func (s *Store) Renew(ctx context.Context, name, owner string, ttl time.Duration) error {
	key := encodeKey(name)
	for range attempts {
		rec, rev, err := s.load(ctx, key)
		if err != nil {
			return err
		}
		if rec.Owner != owner {
			return lock.ErrLost
		}
		if _, err := s.store(ctx, key, rec, rev, ttl); !conflict(err) {
			return err
		}
	}
	return errChanging
}

// Release implements lock.Store.
func (s *Store) Release(ctx context.Context, name, owner string) error {
	key := encodeKey(name)
	for range attempts {
		rec, rev, err := s.load(ctx, key)
		if err != nil {
			return err
		}
		if rec.Owner != owner {
			return nil
		}
		// A purge marker, as the key-value API writes it, that the server
		// removes after a second.
		msg := natsgo.NewMsg(s.write + key)
		msg.Header.Set(operationHeader, "PURGE")
		msg.Header.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)
		if _, err := s.publish(ctx, msg, rev, time.Second); !conflict(err) {
			return err
		}
	}
	return errChanging
}

const operationHeader = "KV-Operation"

var errChanging = errors.New("lock/nats: the key keeps changing")

// load returns the record of a key and its revision. The record of a free
// key is empty; its revision is that of a marker, or zero.
func (s *Store) load(ctx context.Context, key string) (record, uint64, error) {
	msg, err := s.stream.GetLastMsgForSubject(ctx, s.read+key)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return record{}, 0, nil
	}
	if err != nil {
		return record{}, 0, err
	}
	if msg.Header.Get(operationHeader) != "" || msg.Header.Get(jetstream.MarkerReasonHeader) != "" {
		return record{}, msg.Sequence, nil
	}
	var rec record
	if err := json.Unmarshal(msg.Data, &rec); err != nil || rec.Owner == "" {
		return record{}, 0, fmt.Errorf("lock/nats: key %s does not hold a lease", key)
	}
	if rec.Token == 0 {
		rec.Token = msg.Sequence
	}
	return rec, msg.Sequence, nil
}

// store writes the record of a key if its revision is still rev.
func (s *Store) store(ctx context.Context, key string, rec record, rev uint64, ttl time.Duration) (uint64, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return 0, err
	}
	msg := natsgo.NewMsg(s.write + key)
	msg.Data = data
	return s.publish(ctx, msg, rev, ttl)
}

func (s *Store) publish(ctx context.Context, msg *natsgo.Msg, rev uint64, ttl time.Duration) (uint64, error) {
	// The server drops fractions of a second, so round up.
	seconds := max((ttl+time.Second-1)/time.Second, 1)
	msg.Header.Set(jetstream.MsgTTLHeader, strconv.FormatInt(int64(seconds), 10)+"s")
	msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(rev, 10))
	ack, err := s.js.PublishMsg(ctx, msg)
	if err != nil {
		return 0, err
	}
	return ack.Sequence, nil
}

// conflict reports a compare-and-set that lost to another writer.
func conflict(err error) bool {
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && (api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}

// encodeKey maps a name to one subject token: letters, digits, '-' and '_'
// stay as they are, any other name becomes '=' and its unpadded base64url.
func encodeKey(name string) string {
	if !strings.ContainsFunc(name, func(r rune) bool { return !plain(r) }) {
		return name
	}
	return "=" + base64.RawURLEncoding.EncodeToString([]byte(name))
}

func plain(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_'
}
