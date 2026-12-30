package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
)

// ErrBadValue: a statement has failed because of the values it was given, and would
// on every other try.
var ErrBadValue = errors.New("the database cannot take the value")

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
	// has failed, before the one who asked for it is. ctx is that of the one who
	// asked. aboutTheEvent: the error can only come from what was asked, not from an
	// outage. Set it before Device is used.
	OnFailure func(ctx context.Context, err error, aboutTheEvent bool)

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

func (k *DeviceKeys) failed(ctx context.Context, err error, aboutTheEvent bool) {
	if k.OnFailure != nil && ctx.Err() == nil {
		k.OnFailure(ctx, err, aboutTheEvent)
	}
}

// outages are the classes of Postgres's errors that can come from the state of the
// server or from our own deployment, whatever was asked: connection, transaction
// state (a server that only reads), authorization, catalog and schema names,
// serialization, missing tables and columns, resources, limits (the server's
// transaction ids among them), locks, an operator, the system.
var outages = []string{"08", "25", "28", "3D", "3F", "40", "42", "53", "54", "55", "57", "58"}

// aboutTheEvent says whether the failure of a statement can only come from what was
// asked.
func aboutTheEvent(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && len(pgErr.Code) == 5 && !slices.Contains(outages, pgErr.Code[:2])
}

// aboutTheValues says whether a statement has failed because of the values it was
// given. That is no failure of the database: it would be the same on every
// other try, and most values are chosen by whoever writes to the account. broken:
// the connection has ended.
//
// Such are a value Postgres refuses or that breaks a constraint, and one that
// pgx cannot even send, which has no error type of its own: so everything that
// is neither Postgres's answer nor about the connection counts.
func aboutTheValues(err error, broken bool) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return refusesTheRow(err) || strings.HasPrefix(pgErr.Code, "23")
	}
	var network net.Error
	return !broken && !errors.Is(err, driver.ErrBadConn) && !errors.As(err, &network) &&
		!errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, context.DeadlineExceeded)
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
		c.keys.failed(ctx, err, false)
		return nil, err
	}
	return &keysConn{Conn: conn.(*stdlib.Conn), keys: c.keys}, nil
}

type keysConn struct {
	*stdlib.Conn
	keys *DeviceKeys
	// spoilt: in this transaction a statement has failed because of its values.
	// Postgres then refuses all that follow, and the COMMIT.
	spoilt bool
}

// statement returns the error of a statement as the caller gets it, after it has
// reported it if it is a failure.
func (c *keysConn) statement(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if aboutTheValues(err, c.Conn.Conn().IsClosed()) {
		c.spoilt = true
		return fmt.Errorf("%w: %w", ErrBadValue, err)
	}
	var pgErr *pgconn.PgError
	if c.spoilt && errors.As(err, &pgErr) && pgErr.Code == "25P02" { // in a failed transaction
		return err
	}
	c.keys.failed(ctx, err, aboutTheEvent(err))
	return err
}

func (c *keysConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.spoilt = false
	// The context given here is also the one of the COMMIT or ROLLBACK.
	tx, err := c.Conn.BeginTx(context.WithoutCancel(ctx), opts)
	if err != nil {
		c.keys.failed(ctx, err, false)
		return nil, err
	}
	return keysTx{tx, ctx, c}, nil
}

func (c *keysConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	result, err := c.Conn.ExecContext(context.WithoutCancel(ctx), query, args)
	return result, c.statement(ctx, err)
}

func (c *keysConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.Conn.QueryContext(context.WithoutCancel(ctx), query, args)
	if err != nil {
		return nil, c.statement(ctx, err)
	}
	return keysRows{rows.(*stdlib.Rows), ctx, c}, nil
}

// PrepareContext: the library prepares nothing, and what a prepared statement
// does would not be seen here.
func (c *keysConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return nil, errors.New("prepared statements are not supported")
}

type keysTx struct {
	driver.Tx
	ctx  context.Context
	conn *keysConn
}

func (t keysTx) Commit() error {
	err := t.Tx.Commit()
	switch {
	case err == nil, t.conn.spoilt && errors.Is(err, pgx.ErrTxCommitRollback):
		return err
	case aboutTheValues(err, true): // a constraint that is checked only now
		return fmt.Errorf("%w: %w", ErrBadValue, err)
	}
	t.conn.keys.failed(t.ctx, err, aboutTheEvent(err))
	return err
}

type keysRows struct {
	*stdlib.Rows
	ctx  context.Context
	conn *keysConn
}

func (r keysRows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err == io.EOF {
		return err // database/sql compares it
	}
	return r.conn.statement(r.ctx, err)
}

// Close reads what is left, for a caller that wanted one row only, and so can
// meet the statement's error.
func (r keysRows) Close() error {
	return r.conn.statement(r.ctx, r.Rows.Close())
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
