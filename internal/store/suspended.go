package store

import (
	"context"
	"fmt"
)

// Suspended says whether the account is suspended.
func (d *DB) Suspended(ctx context.Context, accountID string) (bool, error) {
	var suspended bool
	err := d.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM suspended WHERE account_id = $1)`, accountID).Scan(&suspended)
	if err != nil {
		return false, fmt.Errorf("look for a suspension: %w", err)
	}
	return suspended, nil
}

// HoldSuspensions keeps every suspension that begins from now on waiting until the surrounding
// Txn ends: what Suspended answers in it holds until then. It has to come before anything that
// writes to the bindings, whose place in the lock order of Rebind it keeps.
func (d *DB) HoldSuspensions(ctx context.Context) error {
	for _, statement := range []string{`LOCK TABLE bindings IN ROW EXCLUSIVE MODE`, `LOCK TABLE suspended IN SHARE MODE`} {
		if _, err := d.db.Exec(ctx, statement); err != nil {
			return fmt.Errorf("hold the suspensions: %w", err)
		}
	}
	return nil
}

// Suspend marks the account suspended, whether or not anything is known of it. An
// account that is suspended already gets the new reason and keeps its time.
func (d *DB) Suspend(ctx context.Context, accountID, reason string) error {
	if _, err := d.db.Exec(ctx, `
		INSERT INTO suspended (account_id, reason) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET reason = excluded.reason`, accountID, reason); err != nil {
		return fmt.Errorf("suspend the account: %w", err)
	}
	return nil
}

// Unsuspend removes the account's suspension, if it has one.
func (d *DB) Unsuspend(ctx context.Context, accountID string) error {
	if _, err := d.db.Exec(ctx, `DELETE FROM suspended WHERE account_id = $1`, accountID); err != nil {
		return fmt.Errorf("end the suspension: %w", err)
	}
	return nil
}
