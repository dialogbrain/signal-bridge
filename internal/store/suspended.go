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
