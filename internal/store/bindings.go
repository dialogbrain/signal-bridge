package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.mau.fi/util/dbutil"
)

// Binding ties an account of the control server to one Signal account.
type Binding struct {
	AccountID string
	ACI       uuid.UUID
	DeviceID  int
	PairedAt  time.Time
	// ReadyAt is nil until the pairing has ended well.
	ReadyAt     *time.Time
	ConfirmedAt *time.Time
	LoggedOutAt *time.Time
	// MovedFrom is the account the last Rebind has taken the link from, "" when there was
	// none.
	MovedFrom string
}

var (
	// ErrNoBinding: the account, or the ACI, has no binding.
	ErrNoBinding = errors.New("no binding")
	// ErrACITaken: another account holds this Signal account.
	ErrACITaken = errors.New("the Signal account is bound to another account")
	// ErrOtherAccount: the account is bound to a different Signal account.
	ErrOtherAccount = errors.New("the account is bound to another Signal account")
)

// Bind stores the link a pairing has just made, not ready yet (see MarkReady).
// A zero PairedAt means now; the other times of b are ignored. Binding an
// account to the same ACI again starts it over, keeping only ConfirmedAt, and a history
// that has arrived.
func (d *DB) Bind(ctx context.Context, b Binding) error {
	return d.Txn(ctx, func(ctx context.Context) error {
		if err := d.bind(ctx, b); err != nil {
			return err
		}
		return d.NoHistory(ctx, b.AccountID) // the new device has another key for it, or none
	})
}

func (d *DB) bind(ctx context.Context, b Binding) error {
	var pairedAt *time.Time
	if !b.PairedAt.IsZero() {
		pairedAt = &b.PairedAt
	}
	res, err := d.db.Exec(ctx, `
		INSERT INTO bindings (account_id, aci, device_id, paired_at)
		VALUES ($1, $2, $3, coalesce($4, now()))
		ON CONFLICT (account_id) DO UPDATE
		   SET device_id = excluded.device_id, paired_at = excluded.paired_at,
		       ready_at = NULL, logged_out_at = NULL
		 WHERE bindings.aci = excluded.aci`,
		b.AccountID, b.ACI, b.DeviceID, pairedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.ConstraintName == "bindings_aci_key" {
		return ErrACITaken
	} else if err != nil {
		return fmt.Errorf("store the binding: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("store the binding: %w", err)
	} else if n == 0 {
		return ErrOtherAccount
	}
	return nil
}

const selectBinding = `
	SELECT account_id, aci, device_id, paired_at, ready_at, confirmed_at, logged_out_at, moved_from
	  FROM bindings `

func scanBinding(row dbutil.Scannable) (*Binding, error) {
	var b Binding
	err := row.Scan(&b.AccountID, &b.ACI, &b.DeviceID, &b.PairedAt,
		&b.ReadyAt, &b.ConfirmedAt, &b.LoggedOutAt, &b.MovedFrom)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNoBinding
	} else if err != nil {
		return nil, fmt.Errorf("read a binding: %w", err)
	}
	return &b, nil
}

// ByAccount returns the account's binding, or ErrNoBinding.
func (d *DB) ByAccount(ctx context.Context, accountID string) (*Binding, error) {
	return scanBinding(d.db.QueryRow(ctx, selectBinding+`WHERE account_id = $1`, accountID))
}

// ByACI returns the binding that holds the Signal account, or ErrNoBinding.
func (d *DB) ByACI(ctx context.Context, aci uuid.UUID) (*Binding, error) {
	return scanBinding(d.db.QueryRow(ctx, selectBinding+`WHERE aci = $1`, aci))
}

// List returns every binding, ordered by account id.
func (d *DB) List(ctx context.Context) ([]Binding, error) {
	rows, err := d.db.Query(ctx, selectBinding+`ORDER BY account_id`)
	if err != nil {
		return nil, fmt.Errorf("list the bindings: %w", err)
	}
	defer rows.Close()
	var out []Binding
	for rows.Next() {
		b, err := scanBinding(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the bindings: %w", err)
	}
	return out, nil
}

// Unbind removes the account's binding, if it has one, and with it the account's history.
func (d *DB) Unbind(ctx context.Context, accountID string) error {
	return d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.db.Exec(ctx, `DELETE FROM bindings WHERE account_id = $1`, accountID); err != nil {
			return fmt.Errorf("remove the binding: %w", err)
		}
		return d.dropBatches(ctx, accountID)
	})
}

// MarkReady records that the pairing has ended well.
func (d *DB) MarkReady(ctx context.Context, accountID string) error {
	return d.mark(ctx, "ready_at", accountID)
}

// Confirm records that the control server keeps the account.
func (d *DB) Confirm(ctx context.Context, accountID string) error {
	return d.mark(ctx, "confirmed_at", accountID)
}

// MarkLoggedOut records that Signal no longer accepts the device.
func (d *DB) MarkLoggedOut(ctx context.Context, accountID string) error {
	return d.mark(ctx, "logged_out_at", accountID)
}

// mark sets one time column of a binding, unless it is set already.
func (d *DB) mark(ctx context.Context, column, accountID string) error {
	res, err := d.db.Exec(ctx,
		`UPDATE bindings SET `+column+` = coalesce(`+column+`, now()) WHERE account_id = $1`, accountID)
	if err != nil {
		return fmt.Errorf("set %s: %w", column, err)
	}
	if n, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("set %s: %w", column, err)
	} else if n == 0 {
		return ErrNoBinding
	}
	return nil
}

// LockACI takes the lock of one Signal account, shared by every process on the
// database, waiting for it as long as ctx lasts. unlock releases it; it may be
// called twice and after ctx is done. The lock is also gone when its database
// connection dies. At most 20 are held at once; the next one waits too.
func (d *DB) LockACI(ctx context.Context, aci uuid.UUID) (unlock func(), err error) {
	conn, err := d.locks.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect for a lock: %w", err)
	}
	key := lockKey(string(aci[:]))
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, key); err != nil {
		// The lock may have been taken just as the call failed.
		discard(conn)
		return nil, fmt.Errorf("lock the Signal account: %w", errors.Join(ctx.Err(), err))
	}
	return sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, key); err != nil {
			discard(conn)
			return
		}
		_ = conn.Close()
	}), nil
}

// lockKey is the key of the advisory lock of this name.
func lockKey(name string) int64 {
	sum := sha256.Sum256([]byte(name))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

// discard closes the connection instead of returning it to its pool, so that
// the server releases whatever it holds.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}
