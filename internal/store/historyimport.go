package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"google.golang.org/protobuf/proto"
)

// importedAtOnce and bytesAtOnce are how many parts of an archive, and how much, is stored in
// one transaction. Until then they are in memory.
const (
	importedAtOnce = 500
	bytesAtOnce    = 8 << 20
)

// HistoryImport takes the parts of an archive from the library, which reads it, and stores
// them in the library's tables. It stands in for two stores of the Device the import runs
// on.
//
// The library calls it in one transaction for the whole archive. Everything but the end is
// stored in short ones of its own, so that no row stays locked for as long as the import
// lasts. An archive that is there in part does no harm: only the end, PutDevice, turns the
// waiting batch into one that is built, and the next import begins with ClearBackup.
//
// What the archive tells of people and groups is left alone: the library would write that
// too, over what was learned since the archive was made.
//
// A part that cannot be stored costs only what depends on it.
type HistoryImport struct {
	signalstore.BackupStore
	signalstore.DeviceStore

	keys *DeviceKeys
	db   *DB
	// ctx is without the library's transaction.
	ctx context.Context
	// ending is called right before the one-time key is removed.
	ending func()

	recipients, chats map[uint64]bool // those that are stored, or about to be
	queue             []archivePart
	queued            int // bytes
	skipped           map[string]int64
}

type archivePart struct {
	store func(ctx context.Context) error
	size  int // in bytes
	// lost, unless nil, is told when the part cannot be stored.
	lost func()
}

// ImportHistory lets the Device of these keys store an archive that way. ctx is the one of
// the import.
func (k *DeviceKeys) ImportHistory(ctx context.Context, ending func()) {
	i := &HistoryImport{
		BackupStore: k.Device.BackupStore, DeviceStore: k.Device.DeviceStore, keys: k, db: &DB{db: k.queries}, ctx: ctx, ending: ending,
	}
	k.Device.BackupStore, k.Device.DeviceStore = i, i
}

func (i *HistoryImport) aci() string { return i.keys.Device.ACI.String() }

// ClearBackup is the beginning of an import. A batch that is being built is of the archive
// that is removed here, and cannot go on without it.
func (i *HistoryImport) ClearBackup(ctx context.Context) error {
	i.recipients, i.chats = make(map[uint64]bool), make(map[uint64]bool)
	i.queue, i.queued, i.skipped = nil, 0, make(map[string]int64)
	// The library's transaction does nothing until the end of the import, for which some
	// servers would end it.
	if _, err := i.db.db.Exec(ctx, `SET LOCAL idle_in_transaction_session_timeout = 0`); err != nil {
		return fmt.Errorf("let the import take its time: %w", err)
	}
	return i.db.Txn(i.ctx, func(ctx context.Context) error {
		if _, err := i.db.affected(ctx, "drop the history before", `
			UPDATE history_batches h SET status = 'dropped' FROM bindings b
			 WHERE b.aci::text = $1 AND h.account_id = b.account_id AND h.status = 'building'`, i.aci()); err != nil {
			return err
		}
		return i.db.clearArchive(ctx, i.aci(), "")
	})
}

// add stores a part with the next ones.
func (i *HistoryImport) add(p archivePart) error {
	i.queue, i.queued = append(i.queue, p), i.queued+p.size
	if len(i.queue) < importedAtOnce && i.queued < bytesAtOnce {
		return nil
	}
	return i.flush()
}

func (i *HistoryImport) flush() error {
	parts := i.queue
	i.queue, i.queued = nil, 0
	err := i.db.Txn(i.ctx, func(ctx context.Context) error {
		for _, p := range parts {
			if err := p.store(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, ErrBadValue) {
		return err
	}
	// One of them cannot be stored. Which one shows when each is stored alone.
	for _, p := range parts {
		if err := p.store(i.ctx); errors.Is(err, ErrBadValue) {
			if p.lost != nil {
				p.lost()
			}
		} else if err != nil {
			return err
		}
	}
	return nil
}

func (i *HistoryImport) AddBackupRecipient(_ context.Context, r *backuppb.Recipient) error {
	if r.GetId() > math.MaxInt64 || i.recipients[r.GetId()] {
		return nil
	}
	data, err := proto.Marshal(r)
	if err != nil {
		return nil // what depends on it is counted
	}
	var aci, pni, group *string
	switch {
	case r.GetContact() != nil:
		aci, pni = archivedID(r.GetContact().GetAci()), archivedID(r.GetContact().GetPni())
	case r.GetSelf() != nil:
		own := i.aci()
		aci = &own
	case r.GetGroup() != nil:
		key := base64.StdEncoding.EncodeToString(r.GetGroup().GetMasterKey())
		group = &key
	}
	i.recipients[r.GetId()] = true
	return i.add(archivePart{size: len(data), store: func(ctx context.Context) error {
		_, err := i.db.affected(ctx, "store a recipient of the archive", `
			INSERT INTO signalmeow_backup_recipient (account_id, recipient_id, aci_uuid, pni_uuid, group_master_key, data)
			VALUES ($1, $2, $3, $4, $5, $6)`, i.aci(), int64(r.GetId()), aci, pni, group, data)
		return err
	}})
}

func archivedID(raw []byte) *string {
	id, err := uuid.FromBytes(raw)
	if err != nil || id == uuid.Nil {
		return nil
	}
	text := id.String()
	return &text
}

func (i *HistoryImport) AddBackupChat(_ context.Context, chat *backuppb.Chat) error {
	// The items of a chat that is not stored are counted.
	if chat.GetId() > math.MaxInt64 || !i.recipients[chat.GetRecipientId()] || i.chats[chat.GetId()] {
		return nil
	}
	i.chats[chat.GetId()] = true
	// All chats of an archive are in memory at once when it is built. So only what is needed
	// of them is kept.
	chat = &backuppb.Chat{
		Id: chat.GetId(), RecipientId: chat.GetRecipientId(),
		ExpirationTimerMs: chat.ExpirationTimerMs, ExpireTimerVersion: chat.GetExpireTimerVersion(),
	}
	return i.add(archivePart{store: func(ctx context.Context) error { return i.BackupStore.AddBackupChat(ctx, chat) }})
}

func (i *HistoryImport) AddBackupChatItem(_ context.Context, item *backuppb.ChatItem) error {
	switch {
	case !i.chats[item.GetChatId()]:
		i.skipped[SkippedNoChat]++
	case !i.recipients[item.GetAuthorId()]:
		i.skipped[SkippedNoAuthor]++
	case item.GetDateSent() > math.MaxInt64:
		i.skipped[SkippedNoDate]++
	default:
		return i.addItem(item)
	}
	return nil
}

// addItem does what the library's AddBackupChatItem does, but keeps the item encoded until it
// is stored: that takes much less memory.
func (i *HistoryImport) addItem(item *backuppb.ChatItem) error {
	lost := func() { i.skipped[SkippedDamaged]++ }
	data, err := proto.Marshal(item)
	if err != nil {
		lost()
		return nil
	}
	chat, author, sent := int64(item.GetChatId()), int64(item.GetAuthorId()), int64(item.GetDateSent())
	return i.add(archivePart{size: len(data), lost: lost, store: func(ctx context.Context) error {
		_, err := i.db.affected(ctx, "store an item of the archive", `
			INSERT INTO signalmeow_backup_message (account_id, chat_id, sender_id, message_id, data)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, i.aci(), chat, author, sent, data)
		return err
	}})
}

func (i *HistoryImport) RecalculateChatCounts(context.Context) error {
	if err := i.flush(); err != nil {
		return err
	}
	return i.BackupStore.RecalculateChatCounts(i.ctx)
}

// PutDevice is the end of an import. The library stores the whole device then, only to
// remove the one-time key, and would undo what the connected client has stored since.
//
// The waiting batch becomes one to build in the same transaction.
func (i *HistoryImport) PutDevice(ctx context.Context, _ *signalstore.DeviceData) error {
	skipped, err := json.Marshal(i.skipped)
	if err != nil {
		return err
	}
	i.ending()
	if _, err := i.db.affected(ctx, "begin with the history", `
		UPDATE history_batches h SET status = 'building', tries = 0, trying = false, skipped = $2 FROM bindings b
		 WHERE b.aci::text = $1 AND h.account_id = b.account_id AND h.status = 'waiting'`,
		i.aci(), string(skipped)); err != nil {
		return err
	}
	return i.keys.ForgetHistoryKey(ctx)
}

// ForgetHistoryKey removes the one-time key of the phone's history, and nothing else of
// the device.
func (k *DeviceKeys) ForgetHistoryKey(ctx context.Context) error {
	if _, err := k.queries.Exec(ctx,
		`UPDATE signalmeow_device SET ephemeral_backup_key = NULL WHERE aci_uuid = $1`, k.Device.ACI.String()); err != nil {
		return fmt.Errorf("remove the key of the history: %w", err)
	}
	return nil
}

// UndoForgetHistoryKey stores the one-time key again after an import that may have failed,
// and says whether it has. If the batch waits no longer, the import has succeeded after
// all, and only the answer of the database was lost.
func (k *DeviceKeys) UndoForgetHistoryKey(ctx context.Context) (failed bool, err error) {
	n, err := (&DB{db: k.queries}).affected(ctx, "keep the key of the history", `
		UPDATE signalmeow_device SET ephemeral_backup_key = $2
		 WHERE aci_uuid = $1 AND EXISTS (
			SELECT 1 FROM history_batches h JOIN bindings b USING (account_id) WHERE b.aci::text = $1 AND h.status = 'waiting')`,
		k.Device.ACI.String(), k.historyKey)
	return n > 0, err
}
