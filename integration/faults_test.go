//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/lock"
)

// container is a server that scripts/integration.sh started.
type container struct {
	id   string
	port string
}

func containerOf(t *testing.T, env, port string) container {
	t.Helper()
	id := os.Getenv(env)
	if id == "" {
		t.Skip("run make integration")
	}
	return container{id: id, port: port}
}

func (c container) docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", append(args, c.id)...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// addr returns the host's address of the server, which changes when the
// container starts again.
func (c container) addr() (string, error) {
	out, err := exec.Command("docker", "port", c.id, c.port).Output()
	addr, _, _ := strings.Cut(string(out), "\n")
	if err == nil && addr == "" {
		err = errors.New("not running")
	}
	return addr, err
}

// proxy passes connections on to a server, until it is told to break them.
type proxy struct {
	addr string

	mu     sync.Mutex
	target func() (string, error)
	conns  map[net.Conn]bool
	cut    bool
	stall  chan struct{} // closed when traffic flows
}

func newProxy(t *testing.T, target func() (string, error)) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	open := make(chan struct{})
	close(open)
	p := &proxy{addr: l.Addr().String(), target: target, conns: map[net.Conn]bool{}, stall: open}
	t.Cleanup(func() { _ = l.Close(); p.restore(); p.disconnect() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(conn)
		}
	}()
	return p
}

func (p *proxy) track(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut {
		_ = conn.Close()
		return false
	}
	p.conns[conn] = true
	return true
}

func (p *proxy) serve(client net.Conn) {
	defer client.Close()
	if !p.track(client) {
		return
	}
	addr, err := p.target()
	if err != nil {
		return
	}
	server, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}
	defer server.Close()
	if !p.track(server) {
		return
	}
	go func() { p.copy(server, client); _ = server.Close() }()
	p.copy(client, server)
}

func (p *proxy) copy(dst, src net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		p.mu.Lock()
		stall := p.stall
		p.mu.Unlock()
		<-stall
		if n > 0 {
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				_ = dst.Close()
			}
			return
		}
	}
}

// disconnect closes the connections there are.
func (p *proxy) disconnect() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.conns {
		_ = conn.Close()
	}
	clear(p.conns)
}

// fail closes all connections and refuses new ones, or with silent keeps
// them open and passes nothing on, until restore.
func (p *proxy) fail(silent bool) {
	p.mu.Lock()
	if silent {
		p.stall = make(chan struct{})
	} else {
		p.cut = true
	}
	p.mu.Unlock()
	if !silent {
		p.disconnect()
	}
}

func (p *proxy) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = false
	select {
	case <-p.stall:
	default:
		close(p.stall)
	}
}

// server is a store that can be made to fail.
type server struct {
	container container
	// open returns the store under a name of the test's own, reached at an
	// address.
	open func(t *testing.T, space, addr string) lock.Store
	// forgets tells that a restart loses the leases.
	forgets bool
}

// testFaults breaks the connection to the server, then the server itself.
func testFaults(t *testing.T, s server) {
	t.Run("LostConnections", func(t *testing.T) { testLostConnections(t, s) })
	t.Run("Unreachable", func(t *testing.T) { testUnreachable(t, s, false) })
	t.Run("Silent", func(t *testing.T) { testUnreachable(t, s, true) })
	t.Run("Restart", func(t *testing.T) { testRestart(t, s) })
	t.Run("Lead", func(t *testing.T) { testLeadOutage(t, s) })
}

func through(t *testing.T, s server, space string) (*proxy, lock.Store) {
	p := newProxy(t, s.container.addr)
	return p, s.open(t, space, p.addr)
}

func testLostConnections(t *testing.T, s server) {
	p, store := through(t, s, "lost")
	c := newClient(t, store, lock.Config{TTL: 5 * time.Second, Poll: 100 * time.Millisecond})
	lease, err := c.TryLock(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	for range 25 {
		p.disconnect()
		time.Sleep(400 * time.Millisecond)
	}
	if !lease.Held() {
		t.Fatalf("lost the lease: %v", context.Cause(lease.Context()))
	}
	// The pool may still hand out one of the broken connections, which
	// Release reports; asking again is safe.
	for range 5 {
		if err = lease.Release(); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// testUnreachable cuts one holder off from the server, by closing its
// connections or by silence. It must give up before another client can take
// over.
func testUnreachable(t *testing.T, s server, silent bool) {
	space := "cut"
	if silent {
		space = "silent"
	}
	p, store := through(t, s, space)
	const ttl = 4 * time.Second
	c := newClient(t, store, lock.Config{TTL: ttl})
	addr, err := s.container.addr()
	if err != nil {
		t.Fatal(err)
	}
	other := newClient(t, s.open(t, space, addr), lock.Config{TTL: time.Minute, Poll: 20 * time.Millisecond})
	lease, err := c.TryLock(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl) // renewed at least once
	p.fail(silent)
	start := time.Now()
	ended := make(chan time.Time, 1)
	context.AfterFunc(lease.Context(), func() { ended <- time.Now() })
	next, err := other.Lock(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	taken := time.Now()
	select {
	case at := <-ended:
		t.Logf("the holder gave up after %s, the next one took over after %s", at.Sub(start), taken.Sub(start))
	default:
		t.Fatal("the name was taken while its holder believed to hold it")
	}
	if cause := context.Cause(lease.Context()); !errors.Is(cause, lock.ErrLost) || lease.Held() {
		t.Fatalf("held %t, cause %v", lease.Held(), cause)
	}
	if next.Token() <= lease.Token() {
		t.Fatalf("token %d after %d", next.Token(), lease.Token())
	}
	// Back again, the former holder cannot free the name.
	p.restore()
	for range 20 {
		if err = lease.Release(); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !next.Held() {
		t.Fatal("the new holder lost the name")
	}
	if _, err := other.TryLock(t.Context(), "a"); !errors.Is(err, lock.ErrHeld) {
		t.Fatalf("after the release of a lost lease: %v", err)
	}
	if err := next.Release(); err != nil {
		t.Fatal(err)
	}
}

// testRestart stops the server and starts it again within a lease.
func testRestart(t *testing.T, s server) {
	_, store := through(t, s, "restart")
	c := newClient(t, store, lock.Config{TTL: time.Minute, Poll: 100 * time.Millisecond})
	lease, err := c.TryLock(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	s.container.docker(t, "stop")
	s.container.docker(t, "start")
	// A server without persistence gives the name away while its holder
	// still believes to have it, until the next renewal. The rest keep it.
	var next *lock.Lease
	for deadline := time.Now().Add(30 * time.Second); ; {
		next, err = c.TryLock(t.Context(), "a")
		if err == nil || errors.Is(err, lock.ErrHeld) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if s.forgets {
		if err != nil {
			t.Fatal(err)
		}
		if next.Token() <= lease.Token() {
			t.Errorf("token %d after %d", next.Token(), lease.Token())
		}
		select {
		case <-lease.Context().Done():
		case <-time.After(time.Minute):
			t.Error("the forgotten holder did not notice")
		}
		if err := next.Release(); err != nil {
			t.Error(err)
		}
		return
	}
	if !errors.Is(err, lock.ErrHeld) {
		t.Fatalf("after a restart: %v, want ErrHeld", err)
	}
	time.Sleep(20 * time.Second) // renews
	if !lease.Held() {
		t.Fatalf("lost the lease: %v", context.Cause(lease.Context()))
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	next, err = c.TryLock(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if next.Token() <= lease.Token() {
		t.Errorf("token %d after %d", next.Token(), lease.Token())
	}
	if err := next.Release(); err != nil {
		t.Fatal(err)
	}
}

// testLeadOutage stops the server under a leader for longer than its lease.
func testLeadOutage(t *testing.T, s server) {
	_, store := through(t, s, "lead")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type event struct {
		token int64
		cause error
	}
	events := make(chan event, 16)
	var wg sync.WaitGroup
	var mu sync.Mutex // fails to lock if two lead at once
	for range 3 {
		c := newClient(t, store, lock.Config{TTL: 3 * time.Second, Poll: 200 * time.Millisecond, OnError: func(string, error) {}})
		wg.Go(func() {
			err := c.Lead(ctx, "leader", func(ctx context.Context, token int64) error {
				if !mu.TryLock() {
					t.Error("two leaders at once")
					return nil
				}
				events <- event{token: token}
				<-ctx.Done()
				events <- event{token: token, cause: context.Cause(ctx)}
				mu.Unlock()
				return ctx.Err()
			})
			if err != nil {
				t.Errorf("Lead: %v", err)
			}
		})
	}
	receive := func() event {
		t.Helper()
		select {
		case e := <-events:
			return e
		case <-time.After(time.Minute):
			t.Fatal("nothing happens")
			return event{}
		}
	}
	first := receive()
	s.container.docker(t, "stop")
	if e := receive(); e.token != first.token || !errors.Is(e.cause, lock.ErrLost) {
		t.Fatalf("event %+v after the server stopped", e)
	}
	s.container.docker(t, "start")
	second := receive()
	if second.cause != nil || second.token <= first.token {
		t.Fatalf("event %+v, first token %d", second, first.token)
	}
	cancel()
	if e := receive(); e.token != second.token || !errors.Is(e.cause, context.Canceled) {
		t.Fatalf("event %+v at the end", e)
	}
	wg.Wait()
}
