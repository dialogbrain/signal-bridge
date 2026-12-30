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
