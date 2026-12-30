package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
)

// ErrNoDevice: no keys are stored for the Signal account.
var ErrNoDevice = errors.New("no device is stored for the Signal account")

// DeviceKeys is a stored device on a database handle of its own, for one Signal
// client. Whatever the client does with its keys, also in goroutines nobody else
// knows of, goes through this handle, so Close can put an end to it.
//
// The handle has no connections: it borrows them from a pool all clients share,
// each for one statement or one transaction. That makes "no connection is
// borrowed" the same as "nothing is being read or written", up to and including
// the answer to a COMMIT.
type DeviceKeys struct {
	Device *signalstore.Device
	// OnFailure, unless nil, is told of every connection, statement or commit that
	// has failed, before the one who asked for it is. Set it before Device is used.
	OnFailure func(err error)

	db *sql.DB
}

// OpenDevice reads the device of a Signal account, or fails with ErrNoDevice.
func (d *DB) OpenDevice(ctx context.Context, aci uuid.UUID) (*DeviceKeys, error) {
	k := &DeviceKeys{}
	raw := sql.OpenDB(keysConnector{stdlib.GetPoolConnector(d.clients), k})
	raw.SetMaxIdleConns(0) // a connection goes back to the pool after each use
	k.db = raw
	db, err := dbutil.NewWithDB(raw, "pgx")
	if err == nil {
		k.Device, err = signalstore.NewStore(db, dbutil.NoopLogger).DeviceByACI(ctx, aci)
	}
	if err == nil && k.Device == nil {
		err = ErrNoDevice
	}
	if err != nil {
		k.Close()
		return nil, fmt.Errorf("read the keys: %w", err)
	}
	return k, nil
}

// Close refuses every statement and transaction that begins from now on, with an
// error, and returns when those that had begun are over: committed, rolled back
// or failed. How long that takes is up to them; ending their contexts makes the
// transactions roll back.
func (k *DeviceKeys) Close() {
	_ = k.db.Close()
	for k.db.Stats().OpenConnections > 0 {
		time.Sleep(5 * time.Millisecond)
	}
}

// failed reports err, if it is a failure of the database.
//
// Not one is what comes of the caller's own context, and what would be the same
// on every other try: a value Postgres cannot store, or a second row where only
// one may be. "No rows" is no error down here.
func (k *DeviceKeys) failed(ctx context.Context, err error) {
	if err == nil || k.OnFailure == nil || ctx.Err() != nil || refusesTheRow(err) || isUniqueConflict(err) {
		return
	}
	k.OnFailure(err)
}

func isUniqueConflict(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// keysConnector makes the connections of a DeviceKeys. They differ from pgx's own
// in two ways.
//
// Every failure is reported, before database/sql gives it to the caller.
//
// And a statement that was sent is always waited for. Otherwise pgx drops the
// connection when the context ends, and the server may still carry out the
// statement, a COMMIT too, when everybody here believes it is over.
type keysConnector struct {
	driver.Connector
	keys *DeviceKeys
}

func (c keysConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		c.keys.failed(ctx, err)
		return nil, err
	}
	return keysConn{conn.(*stdlib.Conn), c.keys}, nil
}

type keysConn struct {
	*stdlib.Conn
	keys *DeviceKeys
}

func (c keysConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	// The context given here is also the one of the COMMIT or ROLLBACK.
	tx, err := c.Conn.BeginTx(context.WithoutCancel(ctx), opts)
	c.keys.failed(ctx, err)
	if err != nil {
		return nil, err
	}
	return keysTx{tx, ctx, c.keys}, nil
}

func (c keysConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	result, err := c.Conn.ExecContext(context.WithoutCancel(ctx), query, args)
	c.keys.failed(ctx, err)
	return result, err
}

func (c keysConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.Conn.QueryContext(context.WithoutCancel(ctx), query, args)
	c.keys.failed(ctx, err)
	if err != nil {
		return nil, err
	}
	return keysRows{rows.(*stdlib.Rows), ctx, c.keys}, nil
}

// PrepareContext: the library prepares nothing, and what a prepared statement
// does would not be seen here.
func (c keysConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, errors.New("prepared statements are not supported")
}

type keysTx struct {
	driver.Tx
	ctx  context.Context
	keys *DeviceKeys
}

func (t keysTx) Commit() error {
	err := t.Tx.Commit()
	t.keys.failed(t.ctx, err)
	return err
}

type keysRows struct {
	*stdlib.Rows
	ctx  context.Context
	keys *DeviceKeys
}

func (r keysRows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err != io.EOF {
		r.keys.failed(r.ctx, err)
	}
	return err
}

// openClientPool makes the pool the DeviceKeys borrow from. It connects when a
// connection is first needed.
func openClientPool(dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse database address: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = Schema
	cfg.MaxConns = maxClientConns
	return pgxpool.NewWithConfig(context.Background(), cfg)
}

// closeClientPool closes the pool, but does not wait for ever for a client that
// has not stopped.
func closeClientPool(pool *pgxpool.Pool) error {
	closed := make(chan struct{})
	go func() {
		pool.Close()
		close(closed)
	}()
	select {
	case <-closed:
		return nil
	case <-time.After(CloseWithin):
		return errors.New("a Signal client still uses the database")
	}
}
