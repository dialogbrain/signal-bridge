package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// CountEnvelope records that something in one envelope of Signal could not be
// stored, and returns how often that has happened. An answer also shows that the
// database takes writes now. Envelopes are forgotten 60 days after the last time:
// Signal does not keep one that long.
func (d *DB) CountEnvelope(ctx context.Context, aci uuid.UUID, id string) (times int, err error) {
	err = d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.db.Exec(ctx, `DELETE FROM envelope_failures WHERE last_at < now() - interval '60 days'`); err != nil {
			return err
		}
		return d.db.QueryRow(ctx, `
			INSERT INTO envelope_failures AS f (aci, envelope) VALUES ($1, $2)
			ON CONFLICT (aci, envelope) DO UPDATE SET times = f.times + 1, last_at = now()
			RETURNING times`, aci, id).Scan(&times)
	})
	if err != nil {
		return 0, fmt.Errorf("count the envelope: %w", err)
	}
	return times, nil
}
