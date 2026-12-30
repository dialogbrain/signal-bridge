package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"go.mau.fi/util/dbutil"
)

// The states of a history batch that others get to see. The rest are in schema.sql.
const (
	HistoryReady     = "ready"
	HistoryImporting = "importing"
	HistoryDone      = "done"
	HistoryExpired   = "expired"
)

// historyKept is how long a history waits for somebody to ask for it.
const historyKept = 14 * 24 * time.Hour

// Why no event is made of an item of an archive.
const (
	// SkippedNoChat: the chat is with nobody and no group, such as Signal's own notes, or
	// the archive does not say with whom.
	SkippedNoChat   = "no_chat"
	SkippedNoAuthor = "no_author"
	// SkippedNoDate: it has none, or an impossible one.
	SkippedNoDate = "no_date"
	// SkippedSystem: a change of the group, a call and the like.
	SkippedSystem = "system"
	SkippedEmpty  = "empty"
	// SkippedReaction: a reaction without an author, a date or an emoji. Its message is
	// there.
	SkippedReaction = "reaction"
	// SkippedDamaged: it cannot be read, or its event cannot be stored.
	SkippedDamaged = "damaged"
)

var (
	// ErrNoBatch: the account has no such batch, or it is not ready yet.
	ErrNoBatch = errors.New("no such history batch")
	// ErrBatchDone: all of its events were acknowledged, and are gone.
	ErrBatchDone = errors.New("the history batch is done")
	// ErrBatchExpired: nobody has asked for it for 14 days, and its events are gone.
	ErrBatchExpired = errors.New("the history batch has expired")
)

// HistoryBatch is one history as its receiver sees it.
type HistoryBatch struct {
	ID     int64
	Status string
	// Total is how many events there are, and Acked how many of them were acknowledged.
	Total, Acked int64
	// Skipped counts the items of the archive no event was made of, by reason.
	Skipped map[string]int64
}

// HistoryEvent is one stored event of a history.
type HistoryEvent struct {
	ID   int64
	Kind string
	TS   time.Time
	Data json.RawMessage
}

// HistoryChat is a chat of a history. Count is of its messages, Oldest and Newest are the
// times of the first and the last of them in Unix milliseconds.
type HistoryChat struct {
	Chat, Name, Kind      string
	Count, Oldest, Newest int64
}

// HistoryBatches returns the account's batches that are ready, or have been.
func (d *DB) HistoryBatches(ctx context.Context, accountID string) ([]HistoryBatch, error) {
	list, err := dbutil.ConvertRowFn[HistoryBatch](scanBatch).NewRowIter(d.db.Query(ctx, selectBatch+`
		 WHERE account_id = $1 AND status IN ('ready', 'importing', 'done', 'expired') ORDER BY batch_id`, accountID)).AsList()
	if err != nil {
		return nil, fmt.Errorf("list the history batches: %w", err)
	}
	return list, nil
}

const selectBatch = `SELECT batch_id, status, total, acked, skipped FROM history_batches`

func scanBatch(row dbutil.Scannable) (b HistoryBatch, err error) {
	var skipped []byte
	if err = row.Scan(&b.ID, &b.Status, &b.Total, &b.Acked, &skipped); err == nil {
		err = json.Unmarshal(skipped, &b.Skipped)
	}
	return b, err
}

// openBatch returns a batch that has events to give, or fails with ErrNoBatch,
// ErrBatchDone or ErrBatchExpired. Inside a Txn nobody else changes it until the end.
func (d *DB) openBatch(ctx context.Context, accountID string, batchID int64) (HistoryBatch, error) {
	b, err := scanBatch(d.db.QueryRow(ctx, selectBatch+` WHERE batch_id = $1 AND account_id = $2 FOR UPDATE`, batchID, accountID))
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return b, ErrNoBatch
	case err != nil:
		return b, fmt.Errorf("read the history batch: %w", err)
	}
	switch b.Status {
	case HistoryReady, HistoryImporting:
		return b, nil
	case HistoryDone:
		return b, ErrBatchDone
	case HistoryExpired:
		return b, ErrBatchExpired
	}
	return b, ErrNoBatch
}

// HistoryPage returns the events of a batch that come after the id after, at most limit,
// and says whether there are more. Those that were acknowledged are not among them.
func (d *DB) HistoryPage(ctx context.Context, accountID string, batchID, after int64, limit int) (page []HistoryEvent, more bool, err error) {
	err = d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.openBatch(ctx, accountID, batchID); err != nil {
			return err
		}
		var acked int64
		err := d.db.QueryRow(ctx, `
			UPDATE history_batches SET status = 'importing', used_at = now() WHERE batch_id = $1 RETURNING ack_through`,
			batchID).Scan(&acked)
		if err != nil {
			return fmt.Errorf("note the use of the history batch: %w", err)
		}
		page, err = dbutil.ConvertRowFn[HistoryEvent](scanHistoryEvent).NewRowIter(d.db.Query(ctx, `
			SELECT id, payload FROM history_events WHERE batch_id = $1 AND id > $2 ORDER BY id LIMIT $3`,
			batchID, max(after, acked), limit+1)).AsList()
		if err != nil {
			return fmt.Errorf("read the history: %w", err)
		}
		return nil
	})
	if len(page) > limit {
		return page[:limit], true, err
	}
	return page, false, err
}

func scanHistoryEvent(row dbutil.Scannable) (HistoryEvent, error) {
	var id int64
	var stored []byte
	var p struct {
		Kind string          `json:"kind"`
		TS   int64           `json:"ts"`
		Data json.RawMessage `json:"data"`
	}
	err := row.Scan(&id, &stored)
	if err == nil {
		err = json.Unmarshal(stored, &p)
	}
	return HistoryEvent{ID: id, Kind: p.Kind, TS: time.UnixMilli(p.TS).UTC(), Data: p.Data}, err
}

// HistoryChats returns the chats of a batch, the one with the newest message first.
func (d *DB) HistoryChats(ctx context.Context, accountID string, batchID int64) (list []HistoryChat, err error) {
	err = d.Txn(ctx, func(ctx context.Context) error {
		if _, err := d.openBatch(ctx, accountID, batchID); err != nil {
			return err
		}
		scan := func(row dbutil.Scannable) (c HistoryChat, err error) {
			err = row.Scan(&c.Chat, &c.Name, &c.Kind, &c.Count, &c.Oldest, &c.Newest)
			return c, err
		}
		list, err = dbutil.ConvertRowFn[HistoryChat](scan).NewRowIter(d.db.Query(ctx, `
			SELECT chat, name, kind, count, oldest, newest FROM history_chats WHERE batch_id = $1 ORDER BY newest DESC, chat`,
			batchID)).AsList()
		if err != nil {
			return fmt.Errorf("read the chats of the history: %w", err)
		}
		return nil
	})
	return list, err
}

// AckHistory records that the receiver has the events of a batch up to an id, and removes
// them, or leaves that to SweepHistory when they are many. After the last one the batch is
// done. An id that was acknowledged before changes nothing.
func (d *DB) AckHistory(ctx context.Context, accountID string, batchID, through int64) (b HistoryBatch, err error) {
	err = d.Txn(ctx, func(ctx context.Context) error {
		b, err = d.openBatch(ctx, accountID, batchID)
		if errors.Is(err, ErrBatchDone) {
			return nil
		} else if err != nil {
			return err
		}
		b, err = scanBatch(d.db.QueryRow(ctx, `
			UPDATE history_batches b
			   SET acked = acked + (SELECT count(*) FROM history_events WHERE batch_id = $1 AND id > b.ack_through AND id <= $2),
			       ack_through = greatest(ack_through, $2), used_at = now(),
			       status = CASE WHEN EXISTS (SELECT 1 FROM history_events WHERE batch_id = $1 AND id > greatest($2, b.ack_through))
			                     THEN 'importing' ELSE 'done' END
			 WHERE batch_id = $1
			RETURNING batch_id, status, total, acked, skipped`, batchID, through))
		if err != nil {
			return fmt.Errorf("acknowledge the history: %w", err)
		}
		_, err = d.deleteEvents(ctx, batchID, through)
		return err
	})
	return b, err
}

// historyChunk is how many rows are removed at once: little enough not to keep anybody
// waiting.
const historyChunk = 5000

// deleteEvents removes one chunk of a batch's events up to an id.
func (d *DB) deleteEvents(ctx context.Context, batchID, through int64) (int64, error) {
	return d.affected(ctx, "remove old history", `
		DELETE FROM history_events WHERE id = ANY(ARRAY(
			SELECT id FROM history_events WHERE batch_id = $1 AND id <= $2 ORDER BY id LIMIT $3))`, batchID, through, historyChunk)
}

// SweepHistory removes, a chunk at a time, the histories that were acknowledged, those
// nobody has asked for in 14 days, which expire, and those of accounts that have lost
// their link. That includes what the library keeps of the archive. Some of it can be left
// over from a process that has ended.
func (d *DB) SweepHistory(ctx context.Context) error {
	h := d.history
	if _, err := h.affected(ctx, "let old history expire", `
		UPDATE history_batches SET status = 'expired'
		 WHERE status IN ('ready', 'importing') AND used_at < now() - make_interval(secs => $1)`, historyKept.Seconds()); err != nil {
		return err
	}
	type old struct{ batchID, through int64 }
	scan := func(row dbutil.Scannable) (o old, err error) {
		err = row.Scan(&o.batchID, &o.through)
		return o, err
	}
	over, err := dbutil.ConvertRowFn[old](scan).NewRowIter(h.db.Query(ctx, `
		SELECT batch_id, through FROM (
			SELECT batch_id, CASE WHEN status IN ('done', 'expired', 'dropped') THEN $1 ELSE ack_through END AS through FROM history_batches) b
		 WHERE EXISTS (SELECT 1 FROM history_events e WHERE e.batch_id = b.batch_id AND e.id <= b.through)`, int64(math.MaxInt64))).AsList()
	if err != nil {
		return fmt.Errorf("look for old history: %w", err)
	}
	for _, o := range over {
		if err := inChunks(func() (int64, error) { return h.deleteEvents(ctx, o.batchID, o.through) }); err != nil {
			return err
		}
	}
	if _, err := h.affected(ctx, "remove the chats of old history", `
		DELETE FROM history_chats USING history_batches b
		 WHERE b.batch_id = history_chats.batch_id AND b.status IN ('done', 'expired')`); err != nil {
		return err
	}
	// One that was dropped just now still has its events, which the next sweep removes.
	if _, err := h.affected(ctx, "remove the history of lost links", `
		DELETE FROM history_batches b
		 WHERE status = 'dropped' AND NOT EXISTS (SELECT 1 FROM history_events e WHERE e.batch_id = b.batch_id)`); err != nil {
		return err
	}
	archives, err := dbutil.ConvertRowFn[string](dbutil.ScanSingleColumn[string]).NewRowIter(h.db.Query(ctx, `
		SELECT d.aci_uuid FROM signalmeow_device d
		 WHERE EXISTS (SELECT 1 FROM signalmeow_backup_recipient r WHERE r.account_id = d.aci_uuid)`)).AsList()
	if err != nil {
		return fmt.Errorf("look for archives: %w", err)
	}
	for _, aci := range archives {
		if err := h.clearArchive(ctx, aci, archiveUnused); err != nil {
			return err
		}
	}
	return nil
}

// inChunks repeats what removes one chunk until there is no whole one left.
func inChunks(remove func() (int64, error)) error {
	for {
		if n, err := remove(); err != nil || n < historyChunk {
			return err
		}
	}
}

// archiveUnused is the condition that no batch still needs the library's archive of the
// Signal account $1. It is part of each statement that removes some of it: a new archive
// is stored only after its batch.
const archiveUnused = ` AND NOT EXISTS (
	SELECT 1 FROM bindings b JOIN history_batches h USING (account_id)
	 WHERE b.aci::text = $1 AND h.status IN ('waiting', 'building', 'ready', 'importing'))`

// clearArchive does what the library's ClearBackup does, but a chunk at a time, and only
// under a condition.
func (d *DB) clearArchive(ctx context.Context, aci, condition string) error {
	for _, table := range []string{"signalmeow_backup_message", "signalmeow_backup_chat", "signalmeow_backup_recipient"} {
		err := inChunks(func() (int64, error) {
			return d.affected(ctx, "remove an archive", `
				DELETE FROM `+table+` WHERE ctid = ANY(ARRAY(SELECT ctid FROM `+table+` WHERE account_id = $1 LIMIT $2))`+condition,
				aci, historyChunk)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// DropHistory is for an account that is about to lose its link to the Signal account aci:
// its batches are gone, and the library's archive is removed. Deleting the keys would
// remove that too, but all at once, in a transaction that can take very long. Afterwards
// SweepHistory removes the events.
func (d *DB) DropHistory(ctx context.Context, accountID, aci string) error {
	if err := d.dropBatches(ctx, accountID); err != nil {
		return err
	}
	return d.ClearArchive(ctx, aci)
}

// ClearArchive removes what the library has stored of the archive of a Signal account.
func (d *DB) ClearArchive(ctx context.Context, aci string) error {
	return d.history.clearArchive(ctx, aci, "")
}

func (d *DB) dropBatches(ctx context.Context, accountID string) error {
	_, err := d.affected(ctx, "drop the history", `UPDATE history_batches SET status = 'dropped' WHERE account_id = $1`, accountID)
	return err
}
