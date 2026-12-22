package lock

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// DefaultTable is the table of a [SQL] store created with an empty name.
const DefaultTable = "lock_leases"

var tableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// Dialect selects the database of a [SQL] store.
type Dialect int

// The supported databases.
const (
	Postgres Dialect = iota + 1 // PostgreSQL
	SQLite                      // SQLite 3.42 or later
)

// DB runs the statements of a [SQL] store. *sql.DB, *sql.Conn and *sql.Tx
// satisfy it. Use a *sql.DB: a lease taken in a transaction is invisible to
// others until the commit, and they block on it meanwhile.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQL is a [Store] in a table of PostgreSQL or SQLite, for services that
// already share a database. Each call is a single statement, holds no
// connection between calls and works through a connection pooler such as
// PgBouncer.
//
// Leases are timed by the database's clock: clock_timestamp() in PostgreSQL,
// and in SQLite the system clock of the host, which all processes that share
// the file also share. If that clock jumps forward, leases end early.
//
// The table has one small row per name, which stays when the lease ends,
// because it holds the last fencing token. Deleting a row starts the tokens
// of that name again at 1; a resource that has seen higher ones then refuses
// every new holder. Use a limited set of names, not one per request.
//
// PostgreSQL may forget a lease, and its token, that it had confirmed: when a
// failover promotes an asynchronous replica, when a crash hits a server with
// synchronous_commit off, or when a backup is restored. Statements are meant
// to run at the READ COMMITTED level, the default; at a stricter one, two
// contenders can get a serialization error instead of ErrHeld.
//
// It is safe for concurrent use.
type SQL struct {
	db                      DB
	table                   string
	schema                  []string
	acquire, renew, release string
}

var _ Store = (*SQL)(nil)

// NewSQL returns a store that keeps its leases in table, or in DefaultTable
// if table is empty. The name may be qualified by a schema, as in
// "jobs.leases"; it consists of ASCII letters, digits and underscores and is
// not quoted. Create the table with [SQL.CreateTables], or add [SQL.Schema]
// to your migrations.
func NewSQL(db DB, dialect Dialect, table string) (*SQL, error) {
	if db == nil {
		return nil, fmt.Errorf("lock: %w: nil database", ErrInvalid)
	}
	if table == "" {
		table = DefaultTable
	}
	if !tableName.MatchString(table) {
		return nil, fmt.Errorf("lock: %w: table name %q", ErrInvalid, table)
	}
	// now is evaluated when a row is compared, after any wait for its lock.
	var now, end, instant, param string
	switch dialect {
	case Postgres:
		now, instant, param = "clock_timestamp()", "TIMESTAMPTZ", "$"
		end = "clock_timestamp() + CAST($3 AS BIGINT) * INTERVAL '1 microsecond'"
	case SQLite:
		// Milliseconds since 1970, the resolution of SQLite's clock.
		now, instant, param = "CAST(round(unixepoch('subsec') * 1000) AS INTEGER)", "INTEGER", "?"
		end = now + " + ($3 + 999) / 1000"
	default:
		return nil, fmt.Errorf("lock: %w: dialect %d", ErrInvalid, dialect)
	}
	s := &SQL{db: db, table: table}
	s.schema = []string{`CREATE TABLE IF NOT EXISTS ` + table + ` (
	name       TEXT PRIMARY KEY,
	owner      TEXT NOT NULL,
	token      BIGINT NOT NULL,
	expires_at ` + instant + ` NOT NULL
)`}
	fill := func(query string) string {
		return strings.NewReplacer("{table}", table, "{now}", now, "{end}", strings.ReplaceAll(end, "$", param), "$", param).Replace(query)
	}
	// The subquery spares contenders that poll a held name from locking its
	// row; the condition on the conflict decides. An empty owner marks a
	// released name.
	s.acquire = fill(`INSERT INTO {table} AS l (name, owner, token, expires_at)
SELECT CAST($1 AS TEXT), CAST($2 AS TEXT), 1, {end}
WHERE NOT EXISTS (
	SELECT 1 FROM {table} WHERE name = $1 AND owner <> '' AND owner <> $2 AND expires_at > {now}
)
ON CONFLICT (name) DO UPDATE SET
	owner = excluded.owner,
	token = CASE WHEN l.owner = excluded.owner AND l.expires_at > {now} THEN l.token ELSE l.token + 1 END,
	expires_at = {end}
WHERE l.owner = '' OR l.owner = excluded.owner OR l.expires_at <= {now}
RETURNING token`)
	s.renew = fill(`UPDATE {table} SET expires_at = {end} WHERE name = $1 AND owner = $2 AND expires_at > {now}`)
	s.release = fill(`UPDATE {table} SET owner = '', expires_at = {now} WHERE name = $1 AND owner = $2`)
	return s, nil
}

// Schema returns the DDL of the store's table, one statement per element.
// Add it to your migrations, or run [SQL.CreateTables].
func (s *SQL) Schema() []string { return append([]string(nil), s.schema...) }

// CreateTables creates the store's table if it does not exist.
func (s *SQL) CreateTables(ctx context.Context) error {
	for _, stmt := range s.schema {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("lock: create table %s: %w", s.table, err)
		}
	}
	return nil
}

// Acquire implements [Store].
func (s *SQL) Acquire(ctx context.Context, name, owner string, ttl time.Duration) (int64, error) {
	var token int64
	err := s.db.QueryRowContext(ctx, s.acquire, name, owner, micros(ttl)).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrHeld
	}
	return token, err
}

// Renew implements [Store].
func (s *SQL) Renew(ctx context.Context, name, owner string, ttl time.Duration) error {
	result, err := s.db.ExecContext(ctx, s.renew, name, owner, micros(ttl))
	if err != nil {
		return err
	}
	switch n, err := result.RowsAffected(); {
	case err != nil:
		return err
	case n == 0:
		return ErrLost
	}
	return nil
}

// Release implements [Store].
func (s *SQL) Release(ctx context.Context, name, owner string) error {
	_, err := s.db.ExecContext(ctx, s.release, name, owner)
	return err
}

// micros rounds up, so that the store never keeps a lease for less than
// asked.
func micros(d time.Duration) int64 { return int64((d + time.Microsecond - 1) / time.Microsecond) }
