package integration

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/luminyra/lock"
	"github.com/luminyra/lock/locktest"
	_ "modernc.org/sqlite"
)

func TestMain(m *testing.M) {
	if path := os.Getenv("LOCK_TEST_CHILD"); path != "" {
		if err := child(path); err != nil {
			fmt.Println("error:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func openSQLite(path string) (*sql.DB, error) {
	return sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)")
}

func sqliteStore(t *testing.T, path string) (*lock.SQL, *sql.DB) {
	t.Helper()
	db, err := openSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return sqlStore(t, db, lock.SQLite, ""), db
}

func sqlStore(t *testing.T, db *sql.DB, dialect lock.Dialect, table string) *lock.SQL {
	t.Helper()
	s, err := lock.NewSQL(db, dialect, table)
	if err != nil {
		t.Fatal(err)
	}
	// Creating the table again changes nothing.
	for range 2 {
		if err := s.CreateTables(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func newClient(t *testing.T, s lock.Store, cfg lock.Config) *lock.Client {
	t.Helper()
	if cfg.OnError == nil {
		cfg.OnError = func(name string, err error) { t.Logf("%s: %v", name, err) }
	}
	c, err := lock.New(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSQLite(t *testing.T) {
	locktest.Run(t, locktest.Harness{Concurrency: 8, New: func(t *testing.T) lock.Store {
		s, _ := sqliteStore(t, filepath.Join(t.TempDir(), "lock.sqlite"))
		return s
	}})
}

func TestSQLSetup(t *testing.T) {
	db, err := openSQLite(filepath.Join(t.TempDir(), "lock.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := lock.NewSQL(nil, lock.SQLite, ""); !errors.Is(err, lock.ErrInvalid) {
		t.Errorf("nil database: %v", err)
	}
	for _, dialect := range []lock.Dialect{0, 3} {
		if _, err := lock.NewSQL(db, dialect, ""); !errors.Is(err, lock.ErrInvalid) {
			t.Errorf("dialect %d: %v", dialect, err)
		}
	}
	for _, table := range []string{"1a", "a.b.c", "a-b", "a;", "a b", `"a"`} {
		if _, err := lock.NewSQL(db, lock.Postgres, table); !errors.Is(err, lock.ErrInvalid) {
			t.Errorf("table %q: %v", table, err)
		}
	}
	s, err := lock.NewSQL(db, lock.SQLite, "")
	if err != nil {
		t.Fatal(err)
	}
	if ddl := s.Schema(); len(ddl) != 1 || !strings.Contains(ddl[0], lock.DefaultTable) {
		t.Errorf("schema %q", ddl)
	}

	// Without its table, every call reports the database's error.
	ctx := t.Context()
	if _, err := s.Acquire(ctx, "a", "alice", time.Minute); err == nil || errors.Is(err, lock.ErrHeld) {
		t.Errorf("acquire: %v", err)
	}
	if err := s.Renew(ctx, "a", "alice", time.Minute); err == nil || errors.Is(err, lock.ErrLost) {
		t.Errorf("renew: %v", err)
	}
	if err := s.Release(ctx, "a", "alice"); err == nil {
		t.Error("released")
	}
	_ = db.Close()
	if err := s.CreateTables(ctx); err == nil {
		t.Error("created a table in a closed database")
	}
}

// Tokens go on where they were when the file is opened again.
func TestSQLiteReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock.sqlite")
	var last int64
	for range 3 {
		s, db := sqliteStore(t, path)
		lease, err := newClient(t, s, lock.Config{}).TryLock(t.Context(), "a")
		if err != nil {
			t.Fatal(err)
		}
		if lease.Token() != last+1 {
			t.Fatalf("token %d after %d", lease.Token(), last)
		}
		last = lease.Token()
		if err := lease.Release(); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
	}
}

const (
	createReports = `CREATE TABLE reports (id TEXT PRIMARY KEY, body TEXT NOT NULL, fence BIGINT NOT NULL)`
	// claimReport raises the fence when a holder starts, before it reads.
	claimReport = `UPDATE reports SET fence = $1 WHERE id = $2 AND fence <= $1`
	writeReport = `UPDATE reports SET body = $1, fence = $2 WHERE id = $3 AND fence <= $2`
)

// writeFenced writes the report and tells whether the fence let it through.
func writeFenced(ctx context.Context, db *sql.DB, body string, token int64) (bool, error) {
	result, err := db.ExecContext(ctx, writeReport, body, token, "daily")
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

const childTTL = 2500 * time.Millisecond

// child takes the lock, says so and writes the report when the parent tells
// it to, without looking at its lease, as a process does that was suspended
// between the check and the write.
func child(path string) error {
	ctx := context.Background()
	db, err := openSQLite(path)
	if err != nil {
		return err
	}
	defer db.Close()
	s, err := lock.NewSQL(db, lock.SQLite, "")
	if err != nil {
		return err
	}
	c, err := lock.New(s, lock.Config{TTL: childTTL, OnError: func(string, error) {}})
	if err != nil {
		return err
	}
	lease, err := c.TryLock(ctx, "report")
	if err != nil {
		return err
	}
	fmt.Println("token", lease.Token())
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	written, err := writeFenced(ctx, db, "from the suspended process", lease.Token())
	if err != nil {
		return err
	}
	<-lease.Context().Done()
	fmt.Println("written", written, "lost", errors.Is(context.Cause(lease.Context()), lock.ErrLost), "held", lease.Held())
	return lease.Release()
}

// A process that is suspended while it holds the lock goes on after another
// one took over. The lease cannot prevent its write; the fence does.
func TestSuspendedProcess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "lock.sqlite")
	s, db := sqliteStore(t, path)
	if _, err := db.ExecContext(ctx, createReports); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO reports VALUES ('daily', '', 0)`); err != nil {
		t.Fatal(err)
	}

	cmd := exec.CommandContext(ctx, os.Args[0])
	cmd.Env = append(os.Environ(), "LOCK_TEST_CHILD="+path)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	out := bufio.NewReader(stdout)
	if line, err := out.ReadString('\n'); err != nil || line != "token 1\n" {
		t.Fatalf("the child said %q, %v", line, err)
	}

	c := newClient(t, s, lock.Config{TTL: time.Minute, Poll: 50 * time.Millisecond})
	// The child renews its lease as long as it runs.
	time.Sleep(2 * childTTL)
	if _, err := c.TryLock(ctx, "report"); !errors.Is(err, lock.ErrHeld) {
		t.Fatalf("the child's lease: %v", err)
	}
	if err := cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	err = c.Do(ctx, "report", func(ctx context.Context, token int64) error {
		if token != 2 {
			t.Errorf("token %d", token)
		}
		if _, err := db.ExecContext(ctx, claimReport, token, "daily"); err != nil {
			return err
		}
		// The child wakes up and writes while this process works.
		if err := cmd.Process.Signal(syscall.SIGCONT); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(stdin, "write"); err != nil {
			return err
		}
		if line, err := out.ReadString('\n'); err != nil || line != "written false lost true held false\n" {
			t.Errorf("the child said %q, %v", line, err)
		}
		written, err := writeFenced(ctx, db, "from the new holder", token)
		if !written {
			t.Error("the new holder's write was refused")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var body string
	if err := db.QueryRowContext(ctx, `SELECT body FROM reports WHERE id = 'daily'`).Scan(&body); err != nil || body != "from the new holder" {
		t.Fatalf("the report is %q, %v", body, err)
	}
}
