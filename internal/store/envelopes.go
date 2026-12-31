package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// EnvelopeFailures is what has gone wrong with an envelope of Signal, each time in a row.
type EnvelopeFailures struct {
	// Panics is how often something has panicked on it.
	Panics int
	// Crashes is how often the process has died while it was worked on.
	Crashes int
}

// Any says whether there were any.
func (f EnvelopeFailures) Any() bool { return f != EnvelopeFailures{} }

// These statements run for every message, so they do not wait for the server's disk: their
// effect outlives this process all the same, and only a crash of the server can undo it.
const withoutDisk = `set_config('synchronous_commit', 'off', true)`

// BeginEnvelope notes that the Signal account works on an envelope, in place of any other, and
// returns what is known of it.
func (d *DB) BeginEnvelope(ctx context.Context, aci uuid.UUID, id string) (f EnvelopeFailures, err error) {
	err = d.db.QueryRow(ctx, `
		WITH noted AS (
			INSERT INTO envelopes_in_work (aci, envelope) SELECT $1::uuid, $2::text FROM `+withoutDisk+`
			ON CONFLICT (aci) DO UPDATE SET envelope = excluded.envelope)
		SELECT coalesce(sum(panics), 0), coalesce(sum(crashes), 0) FROM envelope_failures WHERE aci = $1 AND envelope = $2`,
		aci, id).Scan(&f.Panics, &f.Crashes)
	if err != nil {
		return EnvelopeFailures{}, fmt.Errorf("note the envelope: %w", err)
	}
	return f, nil
}

// EndEnvelope notes that the envelope is not worked on any more, whatever has become of it.
func (d *DB) EndEnvelope(ctx context.Context, aci uuid.UUID, id string) error {
	if _, err := d.db.Exec(ctx, `
		UPDATE envelopes_in_work SET envelope = NULL FROM `+withoutDisk+` WHERE aci = $1 AND envelope = $2`, aci, id); err != nil {
		return fmt.Errorf("note the end of the envelope: %w", err)
	}
	return nil
}

// CountCrashes counts a crash for every envelope that was in work when the last process ended.
// One that has ended in order has left none: see ProcessLock.ReleaseClean. It is for the start
// of a process, before any client is connected, and may be repeated after an error.
func (d *DB) CountCrashes(ctx context.Context) (envelopes int64, err error) {
	return d.affected(ctx, "count what was in work", `
		WITH left_over AS (DELETE FROM envelopes_in_work RETURNING aci, envelope)
		INSERT INTO envelope_failures AS f (aci, envelope, crashes) SELECT aci, envelope, 1 FROM left_over WHERE envelope IS NOT NULL
		ON CONFLICT (aci, envelope) DO UPDATE SET crashes = f.crashes + 1, last_at = now()`)
}

// CountPanic records that something has panicked on an envelope. Envelopes are forgotten 60
// days after the last time: Signal does not keep one that long.
func (d *DB) CountPanic(ctx context.Context, aci uuid.UUID, id string) error {
	err := d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.db.Exec(ctx, `DELETE FROM envelope_failures WHERE last_at < now() - interval '60 days'`); err != nil {
			return err
		}
		_, err := d.db.Exec(ctx, `
			INSERT INTO envelope_failures AS f (aci, envelope, panics) VALUES ($1, $2, 1)
			ON CONFLICT (aci, envelope) DO UPDATE SET panics = f.panics + 1, last_at = now()`, aci, id)
		return err
	})
	if err != nil {
		return fmt.Errorf("count the envelope: %w", err)
	}
	return nil
}

// ForgetEnvelope is for one that was handled well after all.
func (d *DB) ForgetEnvelope(ctx context.Context, aci uuid.UUID, id string) error {
	if _, err := d.db.Exec(ctx, `DELETE FROM envelope_failures WHERE aci = $1 AND envelope = $2`, aci, id); err != nil {
		return fmt.Errorf("forget the envelope: %w", err)
	}
	return nil
}
