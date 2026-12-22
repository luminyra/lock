// Package integration tests lock's stores on real servers, using drivers
// that lock itself does not depend on: SQLite always, and with the
// integration build tag PostgreSQL, Redis and NATS. It is not meant to be
// imported.
package integration
