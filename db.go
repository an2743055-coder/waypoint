// Package waypoint is a small durable workflow engine backed by PostgreSQL.
//
// A workflow is ordinary Go code. Every completed step is saved as an event,
// so when a worker crashes, another worker replays the saved history and
// carries on from the last completed step instead of starting over.
package waypoint

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// migrationLock is a PostgreSQL advisory lock key. It stops several workers
// that start at the same moment from creating the tables concurrently.
const migrationLock = 7277001

// DB is a connection pool to the PostgreSQL database that holds all state.
type DB struct {
	pool *pgxpool.Pool
}

// Open connects to PostgreSQL. Extra URL parameters such as
// search_path=myschema are passed to the server as session settings.
func Open(ctx context.Context, url string) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("waypoint: parse database url: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("waypoint: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("waypoint: ping: %w", err)
	}
	return &DB{pool: pool}, nil
}

// MustOpen opens the database and creates the tables, or panics.
func MustOpen(url string) *DB {
	ctx := context.Background()
	db, err := Open(ctx, url)
	if err != nil {
		panic(err)
	}
	if err := db.Migrate(ctx); err != nil {
		panic(err)
	}
	return db
}

// Migrate creates the tables and indexes if they do not exist yet.
func (db *DB) Migrate(ctx context.Context) error {
	return db.WithMigrationLock(ctx, func() error {
		_, err := db.pool.Exec(ctx, schemaSQL)
		return err
	})
}

// WithMigrationLock runs fn while holding a database-wide advisory lock, so
// concurrent processes do not run schema changes at the same time.
func (db *DB) WithMigrationLock(ctx context.Context, fn func() error) error {
	conn, err := db.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", migrationLock); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", migrationLock)
	return fn()
}

// Pool exposes the underlying pgx pool, for example to let activities write
// to their own tables.
func (db *DB) Pool() *pgxpool.Pool { return db.pool }

// Close closes all connections.
func (db *DB) Close() { db.pool.Close() }
