package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/util/dbutil"
	"google.golang.org/protobuf/proto"
)

// The way of an archive: AwaitHistory before the phone is asked for it, a HistoryImport
// that ends with a batch to build, and then a HistoryBuild makes events of it.

// AwaitHistory notes, at the time now, that the account's phone has offered its history. If
// that is noted already it returns since when, and whether the phone has sent an archive
// since. It must come before an import, whose archive SweepHistory would take for a left
// over one.
func (d *DB) AwaitHistory(ctx context.Context, accountID string, now time.Time) (began time.Time, answered bool, err error) {
	h := d.history
	err = h.Txn(ctx, func(ctx context.Context) error {
		if _, err := h.affected(ctx, "wait for the history", `
			INSERT INTO history_batches (account_id, status, began_at) SELECT $1, 'waiting', $2
			 WHERE NOT EXISTS (SELECT 1 FROM history_batches WHERE account_id = $1 AND status = 'waiting')`, accountID, now); err != nil {
			return err
		}
		err := h.db.QueryRow(ctx, `
			SELECT began_at, answered FROM history_batches WHERE account_id = $1 AND status = 'waiting'`, accountID).Scan(&began, &answered)
		if err != nil {
			return fmt.Errorf("read since when the history is waited for: %w", err)
		}
		return nil
	})
	return began, answered, err
}

// HistoryStep is what is tried with a history. Each try is counted before it begins, so that
// one that ends the process is counted too.
type HistoryStep string

const (
	// ReceivingHistory: the archive the phone has sent is fetched and stored.
	ReceivingHistory HistoryStep = "waiting"
	// BuildingHistory: events are made of it.
	BuildingHistory HistoryStep = "building"
)

// BeginHistoryTry counts a try. That the archive is received means that the phone has sent it,
// which is noted as well.
func (d *DB) BeginHistoryTry(ctx context.Context, accountID string, step HistoryStep) error {
	_, err := d.history.affected(ctx, "begin with the history", `
		UPDATE history_batches SET answered = true, trying = true, tries = tries + CASE WHEN trying THEN 0 ELSE 1 END
		 WHERE account_id = $1 AND status = $2`, accountID, step)
	return err
}

// HistoryTryFailed ends a try, or counts one that has failed before it began, and returns how
// many that makes.
func (d *DB) HistoryTryFailed(ctx context.Context, accountID string, step HistoryStep) (tries int, err error) {
	err = d.history.db.QueryRow(ctx, `
		UPDATE history_batches SET tries = tries + CASE WHEN trying THEN 0 ELSE 1 END, trying = false
		 WHERE account_id = $1 AND status = $2 RETURNING tries`, accountID, step).Scan(&tries)
	if err != nil {
		return 0, fmt.Errorf("count the failed history: %w", err)
	}
	return tries, nil
}

// UndoHistoryTry ends a try that says nothing of the archive: it does not count.
func (d *DB) UndoHistoryTry(ctx context.Context, accountID string, step HistoryStep) error {
	_, err := d.history.affected(ctx, "end the try of the history", `
		UPDATE history_batches SET tries = greatest(tries - 1, 0), trying = false
		 WHERE account_id = $1 AND status = $2 AND trying`, accountID, step)
	return err
}

// HistoryTries returns how many tries were counted, and whether the last of them has not ended:
// if none is running, the process has died in it.
func (d *DB) HistoryTries(ctx context.Context, accountID string, step HistoryStep) (tries int, open bool, err error) {
	err = d.history.db.QueryRow(ctx, `
		SELECT tries, trying FROM history_batches WHERE account_id = $1 AND status = $2`, accountID, step).Scan(&tries, &open)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	} else if err != nil {
		return 0, false, fmt.Errorf("read the tries of the history: %w", err)
	}
	return tries, open, nil
}

// NoHistory notes that none will come from the phone.
func (d *DB) NoHistory(ctx context.Context, accountID string) error {
	_, err := d.affected(ctx, "wait for no history",
		`DELETE FROM history_batches WHERE account_id = $1 AND status = 'waiting'`, accountID)
	return err
}

// DropBuild gives up a history that is being built.
func (d *DB) DropBuild(ctx context.Context, accountID string) error {
	_, err := d.history.affected(ctx, "give the history up",
		`UPDATE history_batches SET status = 'dropped' WHERE account_id = $1 AND status = 'building'`, accountID)
	return err
}

// ArchiveChat is a chat of the archive the library has stored.
type ArchiveChat = signalstore.BackupChat

// ArchiveItem is one message, or something like it, of a chat in the archive.
type ArchiveItem struct {
	// ChatItem is nil when what is stored cannot be read.
	*backuppb.ChatItem
	at itemPlace
}

// itemPlace orders the items of a chat. Two can have the same time, if they are of
// different senders.
type itemPlace struct{ message, sender int64 }

var (
	beforeAllItems = itemPlace{-1, -1}
	afterAllItems  = itemPlace{math.MaxInt64, math.MaxInt64}
)

// HistoryBuild makes the events of one batch out of the library's archive. What it has
// stored stays when it is opened again.
type HistoryBuild struct {
	BatchID int64
	Total   int64
	Skipped map[string]int64

	db      *DB
	aci     string
	archive signalstore.BackupStore
	// chat, unless nil, is the one that was worked on last, up to at.
	chat *int64
	at   itemPlace
}

// OpenHistoryBuild returns what there is to build for an account, or nil.
func (d *DB) OpenHistoryBuild(ctx context.Context, accountID string) (*HistoryBuild, error) {
	b := &HistoryBuild{db: d.history}
	var skipped []byte
	var message, sender sql.NullInt64
	var aci uuid.UUID
	err := b.db.db.QueryRow(ctx, `
		SELECT h.batch_id, h.total, h.skipped, h.chat_id, h.message_id, h.sender_id, b.aci
		  FROM history_batches h JOIN bindings b USING (account_id)
		 WHERE account_id = $1 AND h.status = 'building'`, accountID,
	).Scan(&b.BatchID, &b.Total, &skipped, &b.chat, &message, &sender, &aci)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err == nil {
		err = json.Unmarshal(skipped, &b.Skipped)
	}
	if err != nil {
		return nil, fmt.Errorf("read the history to build: %w", err)
	}
	b.aci, b.at = aci.String(), itemPlace{message.Int64, sender.Int64}
	device, err := b.db.signal.DeviceByACI(ctx, aci)
	if err != nil {
		return nil, fmt.Errorf("open the archive: %w", err)
	} else if device == nil {
		return nil, ErrNoDevice
	}
	b.archive = device.BackupStore
	return b, nil
}

// Recipient returns a person, a group or something else the archive names by this id, nil
// if there is none.
func (b *HistoryBuild) Recipient(ctx context.Context, id uint64) (*backuppb.Recipient, error) {
	r, err := b.archive.GetBackupRecipient(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("read a recipient of the archive: %w", err)
	}
	return r, nil
}

// Begun says whether some of the chats were worked on.
func (b *HistoryBuild) Begun() bool { return b.chat != nil }

// Recipients returns at most limit of those the archive names, after the id after.
func (b *HistoryBuild) Recipients(ctx context.Context, after int64, limit int) (list []*backuppb.Recipient, last int64, err error) {
	last = after
	scan := func(row dbutil.Scannable) (*backuppb.Recipient, error) {
		var data []byte
		if err := row.Scan(&last, &data); err != nil {
			return nil, err
		}
		r := &backuppb.Recipient{}
		if proto.Unmarshal(data, r) != nil {
			r = &backuppb.Recipient{} // nobody
		}
		return r, nil
	}
	list, err = dbutil.ConvertRowFn[*backuppb.Recipient](scan).NewRowIter(b.db.db.Query(ctx, `
		SELECT recipient_id, data FROM (
			SELECT recipient_id, data, sum(octet_length(data)) OVER (ORDER BY recipient_id) - octet_length(data) AS before FROM (
				SELECT recipient_id, data FROM signalmeow_backup_recipient
				 WHERE account_id = $1 AND recipient_id > $2 ORDER BY recipient_id LIMIT $3) next) page
		 WHERE before < $4 ORDER BY recipient_id`,
		b.aci, after, limit, bytesAtOnce)).AsList()
	if err != nil {
		return nil, after, fmt.Errorf("read the recipients of the archive: %w", err)
	}
	return list, last, nil
}

// Chats returns the chats that are left to work on, those with the newest messages first.
// The first may be done in part.
func (b *HistoryBuild) Chats(ctx context.Context) ([]*ArchiveChat, error) {
	chats, err := b.archive.GetBackupChats(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the chats of the archive: %w", err)
	}
	slices.SortFunc(chats, func(x, y *ArchiveChat) int {
		return cmp.Or(cmp.Compare(y.LatestMessageID, x.LatestMessageID), cmp.Compare(x.Id, y.Id))
	})
	if b.chat != nil {
		next := slices.IndexFunc(chats, func(c *ArchiveChat) bool { return int64(c.Id) == *b.chat })
		if b.at == afterAllItems { // it was left out
			next++
		}
		chats = chats[max(next, 0):]
	}
	return chats, nil
}

// Items returns the next items of a chat, the oldest first: none if there are no more, and at
// most limit, or fewer when they are large.
//
// The library's own GetBackupChatItems gives the newest ones after a time, not the next,
// and going on after the last time would leave out another item of that same time.
func (b *HistoryBuild) Items(ctx context.Context, chat *ArchiveChat, limit int) ([]ArchiveItem, error) {
	after := beforeAllItems
	if b.chat != nil && *b.chat == int64(chat.Id) {
		after = b.at
	}
	scan := func(row dbutil.Scannable) (item ArchiveItem, err error) {
		var data []byte
		if err := row.Scan(&item.at.message, &item.at.sender, &data); err != nil {
			return item, err
		}
		var stored backuppb.ChatItem
		if proto.Unmarshal(data, &stored) == nil {
			item.ChatItem = &stored
		}
		return item, nil
	}
	items, err := dbutil.ConvertRowFn[ArchiveItem](scan).NewRowIter(b.db.db.Query(ctx, `
		SELECT message_id, sender_id, data FROM (
			SELECT message_id, sender_id, data,
			       sum(octet_length(data)) OVER (ORDER BY message_id, sender_id) - octet_length(data) AS before FROM (
				SELECT message_id, sender_id, data FROM signalmeow_backup_message
				 WHERE account_id = $1 AND chat_id = $2 AND (message_id, sender_id) > ($3, $4)
				 ORDER BY message_id, sender_id LIMIT $5) next) page
		 WHERE before < $6 ORDER BY message_id, sender_id`,
		b.aci, int64(chat.Id), after.message, after.sender, limit, bytesAtOnce)).AsList()
	if err != nil {
		return nil, fmt.Errorf("read the archive: %w", err)
	}
	return items, nil
}

// Store adds the events made of items, which are the next ones of the chat, and notes that
// these are done. info names the chat; its numbers are counted here. skipped counts what
// was left out.
func (b *HistoryBuild) Store(
	ctx context.Context, chat *ArchiveChat, items []ArchiveItem, info HistoryChat, events []Event, skipped map[string]int64,
) error {
	return b.store(ctx, chat, items[len(items)-1].at, info, events, skipped)
}

// SkipChat notes that no event is made of any item of the chat.
func (b *HistoryBuild) SkipChat(ctx context.Context, chat *ArchiveChat, reason string) error {
	return b.store(ctx, chat, afterAllItems, HistoryChat{}, nil, map[string]int64{reason: int64(chat.TotalMessages)})
}

func (b *HistoryBuild) store(
	ctx context.Context, chat *ArchiveChat, at itemPlace, info HistoryChat, events []Event, skipped map[string]int64,
) error {
	all := make(map[string]int64)
	for _, counts := range []map[string]int64{b.Skipped, skipped} {
		for reason, n := range counts {
			if n > 0 {
				all[reason] += n
			}
		}
	}
	var payloads []string
	for _, e := range events {
		stored, err := encodePayload(payload{Kind: e.Kind, TS: e.TS.UnixMilli(), Source: e.Source, Data: e.Data})
		if err != nil {
			all[SkippedDamaged]++
			continue
		}
		payloads = append(payloads, stored)
		if ms := e.TS.UnixMilli(); e.Kind == "message" {
			if info.Count == 0 || ms < info.Oldest {
				info.Oldest = ms
			}
			info.Newest = max(info.Newest, ms)
			info.Count++
		}
	}
	reasons, err := json.Marshal(all)
	if err != nil {
		return err
	}
	chatID, total := int64(chat.Id), b.Total+int64(len(payloads))
	err = b.db.Txn(ctx, func(ctx context.Context) error {
		// The tries before this one have come less far, so they do not count any more.
		if err := b.update(ctx, `chat_id = $2, message_id = $3, sender_id = $4, total = $5, skipped = $6, tries = least(tries, 1)`,
			chatID, at.message, at.sender, total, string(reasons)); err != nil {
			return err
		}
		if _, err := b.db.db.Exec(ctx, `
			INSERT INTO history_events (batch_id, payload)
			SELECT $1, stored::jsonb FROM unnest($2::text[]) WITH ORDINALITY AS list (stored, place) ORDER BY place`,
			b.BatchID, payloads); err != nil {
			return fmt.Errorf("store the history: %w", err)
		}
		if info.Count == 0 {
			return nil
		}
		if _, err := b.db.db.Exec(ctx, `
			INSERT INTO history_chats AS c (batch_id, chat, name, kind, count, oldest, newest) VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (batch_id, chat) DO UPDATE
			   SET count = c.count + excluded.count, oldest = least(c.oldest, excluded.oldest), newest = greatest(c.newest, excluded.newest)`,
			b.BatchID, info.Chat, strings.ReplaceAll(info.Name, "\x00", "\ufffd"), info.Kind, info.Count, info.Oldest, info.Newest); err != nil {
			return fmt.Errorf("store a chat of the history: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	b.chat, b.at, b.Total, b.Skipped = &chatID, at, total, all
	return nil
}

// update changes the batch, or fails with ErrNoBatch when it is not being built any more.
func (b *HistoryBuild) update(ctx context.Context, set string, args ...any) error {
	n, err := b.db.affected(ctx, "note how far the history is",
		`UPDATE history_batches SET `+set+` WHERE batch_id = $1 AND status = 'building'`, append([]any{b.BatchID}, args...)...)
	if err == nil && n == 0 {
		return ErrNoBatch
	}
	return err
}

// Finish makes the batch ready and stores the event that tells of it, both or neither.
func (b *HistoryBuild) Finish(ctx context.Context, available Event) error {
	return b.db.Txn(ctx, func(ctx context.Context) error {
		if _, err := b.db.Append(ctx, available); err != nil { // before the batch: see Rebind
			return err
		}
		return b.update(ctx, `status = 'ready', trying = false, used_at = now()`)
	})
}
