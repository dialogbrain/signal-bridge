// Package store keeps everything the bridge remembers, in one Postgres schema.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
)

// Schema is the only Postgres schema the bridge reads or writes.
const Schema = "signal_bridge"

//go:embed schema.sql
var schemaSQL string

const (
	maxIdleConns = 5
	// maxHistoryConns is two for the archives that are built and one for the removal of old ones.
	maxHistoryConns = 3
	// DefaultConnections is the most connections a DB opens when nothing else is said, and
	// MinConnections the fewest it can work with.
	DefaultConnections = 74
	MinConnections     = 24
	// CloseWithin is how long DB.Close waits for a Signal client that still uses its
	// keys.
	CloseWithin = 2 * time.Second
)

// DB is the bridge's tables and the Signal library's, on one connection pool,
// and the advisory locks, on another: a lock is held for minutes and must not
// take a connection from the queries. The Signal clients have a third: see
// DeviceKeys.
type DB struct {
	db      *dbutil.Database
	locks   *sql.DB
	clients *pgxpool.Pool
	signal  *signalstore.Container
	// history is this same database for the work on archives, which can take long: on a
	// small pool of its own, so that it keeps nobody waiting. It has nothing but db and
	// signal.
	history *DB
	// process is how the connection of the process lock is made.
	process *pgx.ConnConfig
	// checkEvery is lockCheckEvery. Replaced by tests.
	checkEvery time.Duration
}

// poolSizes divides the connections of a DB among its pools.
type poolSizes struct{ queries, locks, clients int }

// divide leaves maxHistoryConns for the archives and one for the process lock, and gives of the
// rest three parts to the queries, two to the locks and two to all Signal clients together.
func divide(connections int) (poolSizes, error) {
	if connections < MinConnections {
		return poolSizes{}, fmt.Errorf("%d connections to the database are too few: at least %d", connections, MinConnections)
	}
	rest := connections - maxHistoryConns - 1
	part := rest * 2 / 7
	return poolSizes{queries: rest - 2*part, locks: part, clients: part}, nil
}

// Open connects to Postgres, with at most DefaultConnections. Every connection looks only into
// Schema, whatever search_path the DSN or the role names. Open creates nothing: see Migrate.
func Open(ctx context.Context, dsn string) (*DB, error) {
	return OpenWith(ctx, dsn, DefaultConnections)
}

// OpenWith is Open with at most this many connections.
func OpenWith(ctx context.Context, dsn string, connections int) (*DB, error) {
	sizes, err := divide(connections)
	if err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse database address: %w", err)
	}
	cfg.RuntimeParams["search_path"] = Schema
	sqlDB := stdlib.OpenDB(*cfg)
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	sqlDB.SetMaxOpenConns(sizes.queries)
	sqlDB.SetMaxIdleConns(maxIdleConns)
	db, err := dbutil.NewWithDB(sqlDB, "pgx")
	if err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	clients, err := openClientPool(dsn, sizes.clients)
	if err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	historyDB := stdlib.OpenDB(*cfg)
	historyDB.SetMaxOpenConns(maxHistoryConns)
	history, err := dbutil.NewWithDB(historyDB, "pgx")
	if err != nil {
		clients.Close()
		_ = errors.Join(historyDB.Close(), sqlDB.Close())
		return nil, err
	}
	locks := stdlib.OpenDB(*cfg)
	locks.SetMaxOpenConns(sizes.locks)
	process := cfg.Copy()
	maps.Copy(process.RuntimeParams, lockKeepAlive)
	return &DB{
		db: db, locks: locks, clients: clients, signal: signalstore.NewStore(db, dbutil.NoopLogger), process: process,
		history:    &DB{db: history, signal: signalstore.NewStore(history, dbutil.NoopLogger)},
		checkEvery: lockCheckEvery,
	}, nil
}

// Close closes the connection pools. A lock still held stays until it is
// unlocked or the process ends.
func (d *DB) Close() error {
	return errors.Join(closeClientPool(d.clients), d.history.db.Close(), d.locks.Close(), d.db.Close())
}

// Signal is the library's store of device keys and sessions.
func (d *DB) Signal() *signalstore.Container {
	return d.signal
}

// DeviceCreds reads what the stored device of a Signal account signs in with, and
// says whether there is one. Unlike the library's DeviceByACI it decodes no keys:
// it also reads a device whose keys are damaged, and fails only when the
// database does.
func (d *DB) DeviceCreds(ctx context.Context, aci uuid.UUID) (deviceID int, password string, found bool, err error) {
	err = d.db.QueryRow(ctx,
		`SELECT device_id, password FROM signalmeow_device WHERE aci_uuid = $1`, aci).Scan(&deviceID, &password)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, nil
	} else if err != nil {
		return 0, "", false, fmt.Errorf("read the device: %w", err)
	}
	return deviceID, password, true, nil
}

// Txn runs fn in one transaction. Everything called with the context fn gets,
// on our tables or the library's, is part of it. A Txn inside a Txn joins it.
func (d *DB) Txn(ctx context.Context, fn func(ctx context.Context) error) error {
	return d.db.DoTxn(ctx, nil, fn)
}

// Migrate creates or updates the bridge's tables and the library's. It may be
// run any number of times. A role without the right to create schemas can run
// it when Schema already exists.
func (d *DB) Migrate(ctx context.Context) error {
	var exists bool
	err := d.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, Schema).Scan(&exists)
	if err != nil {
		return fmt.Errorf("look for the schema: %w", err)
	}
	// Postgres asks for CREATE on the database even for IF NOT EXISTS.
	if !exists {
		if _, err := d.db.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+Schema); err != nil {
			return fmt.Errorf("create the schema: %w", err)
		}
	}
	if _, err := d.db.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("create the tables: %w", err)
	}
	if err := d.signal.Upgrade(ctx); err != nil {
		return fmt.Errorf("upgrade the Signal tables: %w", err)
	}
	// The library reads an archive in another order: see HistoryBuild.Items.
	if _, err := d.db.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS history_items_idx
		    ON signalmeow_backup_message (account_id, chat_id, message_id, sender_id)`); err != nil {
		return fmt.Errorf("index the archives: %w", err)
	}
	return nil
}

// Ping says whether the database answers.
func (d *DB) Ping(ctx context.Context) error {
	_, err := d.db.Exec(ctx, `SELECT 1`)
	return err
}
