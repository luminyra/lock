package lock_test

import (
	"context"
	"testing"

	"github.com/luminyra/lock"
)

func BenchmarkTryLock(b *testing.B) {
	c, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		l, err := c.TryLock(b.Context(), "a")
		if err != nil {
			b.Fatal(err)
		}
		if err := l.Release(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDo(b *testing.B) {
	c, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Do(b.Context(), "a", func(context.Context, int64) error { return nil }); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHeld(b *testing.B) {
	c, err := lock.New(new(lock.Memory), lock.Config{})
	if err != nil {
		b.Fatal(err)
	}
	l, err := c.TryLock(b.Context(), "a")
	if err != nil {
		b.Fatal(err)
	}
	defer l.Release()
	b.ReportAllocs()
	for b.Loop() {
		if !l.Held() {
			b.Fatal("lost")
		}
	}
}
