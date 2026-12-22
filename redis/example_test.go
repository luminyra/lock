package redis_test

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/redis"
	goredis "github.com/redis/go-redis/v9"
)

// Hold a name in Redis while a job runs.
func Example() {
	client := goredis.NewClient(&goredis.Options{Addr: "localhost:6379", ContextTimeoutEnabled: true})
	defer client.Close()
	store, err := redis.New(redis.Config{Client: client})
	if err != nil {
		log.Fatal(err)
	}
	locks, err := lock.New(store, lock.Config{})
	if err != nil {
		log.Fatal(err)
	}
	err = locks.Do(context.Background(), "nightly-report", func(ctx context.Context, token int64) error {
		fmt.Println("running with token", token)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
