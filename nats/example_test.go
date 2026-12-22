package nats_test

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Elect one of the running processes as the leader.
func Example() {
	ctx := context.Background()
	conn, err := natsgo.Connect(natsgo.DefaultURL, natsgo.MaxReconnects(-1))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}
	store, err := nats.New(ctx, nats.Config{JetStream: js, Bucket: "locks", Replicas: 3})
	if err != nil {
		log.Fatal(err)
	}
	locks, err := lock.New(store, lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	err = locks.Lead(ctx, "scheduler", func(ctx context.Context, token int64) error {
		fmt.Println("leading with token", token)
		<-ctx.Done()
		return ctx.Err()
	})
	if err != nil {
		log.Fatal(err)
	}
}
