package store

import (
	"context"
	"errors"
	"fmt"
)

var (
	// ErrTargetLive: the account to move to has a working link of its own.
	ErrTargetLive = errors.New("the target account has a live link")
	// ErrSuspended: one of the accounts is suspended.
	ErrSuspended = errors.New("the account is suspended")
)

// Rebind moves from's link, and everything stored for from, to the account to,
// and confirms it: all of it or, on an error, nothing. Rows both accounts have
// become one; outbox ids are not renumbered. from == to only confirms.
//
// The table locks make Rebind wait for transactions already writing, and their
// rows move too. It waits at most 5 seconds for a lock: past that it fails,
// having changed nothing, and can be tried again. Inside a surrounding Txn that
// limit stays in force until the Txn ends.
//
// Lock order: bindings, suspended, outbox, history_batches, sends, chats. Every
// other transaction that writes more than one of these tables must write them in
// this order, or it can deadlock with Rebind.
//
// The locks do nothing about later writes: the caller must have stopped
// everything that writes for from or to (their Signal clients, senders and
// imports) before calling, and must not start it again for from.
func (d *DB) Rebind(ctx context.Context, from, to string) error {
	return d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.db.Exec(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
			return fmt.Errorf("limit the wait for the locks: %w", err)
		}
		// Writers wait, readers do not. This comes before anything is read, so
		// that every statement after it sees what those writers have committed.
		if _, err := d.db.Exec(ctx, `
			LOCK TABLE bindings, suspended, outbox, history_batches, sends, chats
			  IN EXCLUSIVE MODE`); err != nil {
			return fmt.Errorf("lock the tables: %w", err)
		}
		if err := d.checkRebind(ctx, from, to); err != nil {
			return err
		}
		if from == to {
			return d.Confirm(ctx, to)
		}
		for _, statement := range rebindStatements {
			if _, err := d.db.Exec(ctx, statement, from, to); err != nil {
				return fmt.Errorf("move the account's rows: %w", err)
			}
		}
		return d.Confirm(ctx, to)
	})
}

func (d *DB) checkRebind(ctx context.Context, from, to string) error {
	var suspended bool
	err := d.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM suspended WHERE account_id IN ($1, $2))`, from, to).Scan(&suspended)
	if err != nil {
		return fmt.Errorf("look for a suspension: %w", err)
	}
	if suspended {
		return ErrSuspended
	}
	if _, err := d.ByAccount(ctx, from); err != nil || from == to {
		return err
	}
	// An ACI has one binding, so whatever `to` has is of another Signal account.
	target, err := d.ByAccount(ctx, to)
	switch {
	case errors.Is(err, ErrNoBinding):
		return nil
	case err != nil:
		return err
	case target.ReadyAt != nil && target.LoggedOutAt == nil:
		return ErrTargetLive
	default:
		return ErrOtherAccount
	}
}

// rebindStatements take $1 = from and $2 = to. For each table the rows that
// would collide are settled first, then the rest of from's rows are renamed.
var rebindStatements = []string{
	`UPDATE bindings SET account_id = $2, moved_from = $1 WHERE account_id = $1`,

	// One event on both sides: a delivered row beats an undelivered one and a
	// waiting one beats a parked one. Of two waiting rows the one with the lower
	// id stays, so that the event is not delivered after later ones. Otherwise
	// to's stays.
	`DELETE FROM outbox t USING outbox f
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.dedup_key = t.dedup_key
	    AND t.delivered_at IS NULL
	    AND (f.delivered_at IS NOT NULL
	         OR (f.parked_at IS NULL AND (t.parked_at IS NOT NULL OR f.id < t.id)))`,
	`DELETE FROM outbox f USING outbox t
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.dedup_key = t.dedup_key`,
	`UPDATE outbox SET account_id = $2 WHERE account_id = $1`,

	`UPDATE history_batches SET account_id = $2 WHERE account_id = $1`,

	// One message on both sides: the state stays that says more about who may have got
	// it, and to's if they are the same. After a failed one it would be sent again.
	`DELETE FROM sends t USING sends f
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.chat = t.chat AND f.kind = t.kind AND f.ts = t.ts
	    AND array_position(ARRAY['failed', 'unknown', 'in_progress', 'sent'], f.state)
	      > array_position(ARRAY['failed', 'unknown', 'in_progress', 'sent'], t.state)`,
	`DELETE FROM sends f USING sends t
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.chat = t.chat AND f.kind = t.kind AND f.ts = t.ts`,
	`UPDATE sends SET account_id = $2 WHERE account_id = $1`,

	// One chat on both sides: the higher revision, and the timer of the higher
	// expire_version.
	`UPDATE chats t
	    SET revision = greatest(t.revision, f.revision),
	        expire_timer = CASE WHEN f.expire_version > t.expire_version
	                            THEN f.expire_timer ELSE t.expire_timer END,
	        expire_version = greatest(t.expire_version, f.expire_version),
	        notes = t.notes + 1
	   FROM chats f
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.chat = t.chat`,
	`DELETE FROM chats f USING chats t
	  WHERE f.account_id = $1 AND t.account_id = $2 AND f.chat = t.chat`,
	`UPDATE chats SET account_id = $2 WHERE account_id = $1`,
}
