package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

// mustLink binds the account to a stored device and returns that, which can store an
// archive as the library does.
func mustLink(t *testing.T, d *DB, account string) *signalstore.Device {
	t.Helper()
	ctx := context.Background()
	aciKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	pniKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	aci := uuid.New()
	must(t, d.Signal().PutDevice(ctx, &signalstore.DeviceData{
		ACI: aci, ACIIdentityKeyPair: aciKeys, PNI: uuid.New(), PNIIdentityKeyPair: pniKeys, DeviceID: 2, Number: "+10000000000",
	}))
	mustBind(t, d, account, aci)
	device, err := d.Signal().DeviceByACI(ctx, aci)
	must(t, err)
	return device
}

// mustAwait lets the account wait for a history.
func mustAwait(t *testing.T, d *DB, account string) {
	t.Helper()
	_, _, err := d.AwaitHistory(context.Background(), account, time.Now())
	must(t, err)
}

// mustArchive imports an archive with one chat, whose items are of the senders and times
// given. Only finish ends the import.
func mustArchive(t *testing.T, d *DB, device *signalstore.Device, finish bool, items ...itemPlace) {
	t.Helper()
	ctx := context.Background()
	keys, err := d.OpenDevice(ctx, device.ACI)
	must(t, err)
	defer keys.Close()
	keys.ImportHistory(ctx, func() {})
	to := keys.Device.BackupStore
	must(t, to.ClearBackup(ctx))
	must(t, to.AddBackupRecipient(ctx, &backuppb.Recipient{Id: 1, Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}}))
	must(t, to.AddBackupRecipient(ctx, &backuppb.Recipient{Id: 2, Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}}))
	must(t, to.AddBackupChat(ctx, &backuppb.Chat{Id: 1, RecipientId: 2}))
	for _, i := range items {
		must(t, to.AddBackupChatItem(ctx, &backuppb.ChatItem{
			ChatId: 1, AuthorId: uint64(i.sender), DateSent: uint64(i.message), Item: &backuppb.ChatItem_RemoteDeletedMessage{},
		}))
	}
	must(t, to.RecalculateChatCounts(ctx))
	if finish {
		must(t, keys.Device.DeviceStore.PutDevice(ctx, nil))
	}
}

func mustOpenBuild(t *testing.T, d *DB, account string) (*HistoryBuild, []*ArchiveChat) {
	t.Helper()
	b, err := d.OpenHistoryBuild(context.Background(), account)
	must(t, err)
	if b == nil {
		t.Fatal("there is nothing to build")
	}
	chats, err := b.Chats(context.Background())
	must(t, err)
	return b, chats
}

func batchStates(t *testing.T, d *DB) []string {
	t.Helper()
	return queryStrings(t, d, `SELECT account_id || ' ' || status FROM history_batches ORDER BY batch_id`)
}

func wantStates(t *testing.T, d *DB, want ...string) {
	t.Helper()
	if got := batchStates(t, d); !slices.Equal(got, want) {
		t.Errorf("batches = %q, want %q", got, want)
	}
}

// Whatever the size of a page is, and wherever it is opened again, each item comes once,
// also those that have the same time.
func TestItemsOfOneTime(t *testing.T) {
	ctx := context.Background()
	for limit := 1; limit <= 6; limit++ {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			d := TestDB(t)
			device := mustLink(t, d, "a")
			mustAwait(t, d, "a")
			all := []itemPlace{{0, 1}, {5, 1}, {5, 2}, {6, 2}, {1 << 62, 1}}
			mustArchive(t, d, device, true, all[3], all[1], all[4], all[0], all[2])
			var got []itemPlace
			for {
				b, chats := mustOpenBuild(t, d, "a")
				if len(chats) != 1 {
					t.Fatalf("%d chats, want 1", len(chats))
				}
				items, err := b.Items(ctx, chats[0], limit)
				must(t, err)
				if len(items) == 0 {
					break
				} else if len(items) > limit {
					t.Fatalf("%d items, want at most %d", len(items), limit)
				}
				for _, i := range items {
					got = append(got, i.at)
				}
				must(t, b.Store(ctx, chats[0], items, HistoryChat{}, nil, map[string]int64{"system": 1}))
			}
			if !slices.Equal(got, all) {
				t.Errorf("items = %v, want %v", got, all)
			}
		})
	}
}

func TestWayOfABatch(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	device := mustLink(t, d, "a")
	began := time.UnixMilli(1735689600000)
	for _, now := range []time.Time{began, began.Add(time.Hour)} {
		since, answered, err := d.AwaitHistory(ctx, "a", now)
		if err != nil || !since.Equal(began) || answered {
			t.Errorf("waited for since %v, answered %v, %v", since, answered, err)
		}
	}
	mustArchive(t, d, device, false, itemPlace{5, 1}) // which has not ended
	wantStates(t, d, "a waiting")
	must(t, d.NoHistory(ctx, "a"))
	wantStates(t, d)
	must(t, d.SweepHistory(ctx))
	if n := TestCount(t, d, `SELECT count(*) FROM signalmeow_backup_recipient`); n != 0 {
		t.Errorf("%d rows of an archive that has not ended are left", n)
	}

	mustAwait(t, d, "a")
	for want := range 3 {
		if tries, err := d.HistoryTryFailed(ctx, "a", ReceivingHistory); err != nil || tries != want+1 {
			t.Errorf("tries = %d, %v, want %d", tries, err, want+1)
		}
	}
	wantTries := func(what string, step HistoryStep, want int, open bool) {
		t.Helper()
		if tries, is, err := d.HistoryTries(ctx, "a", step); err != nil || tries != want || is != open {
			t.Errorf("%s: %d tries, open %v, %v, want %d, %v", what, tries, is, err, want, open)
		}
	}
	wantTries("nothing begun", ReceivingHistory, 3, false)
	must(t, d.BeginHistoryTry(ctx, "a", ReceivingHistory))
	wantTries("one begun", ReceivingHistory, 4, true)
	if _, answered, err := d.AwaitHistory(ctx, "a", began); err != nil || !answered {
		t.Errorf("answered %v, %v, want that the phone has sent an archive", answered, err)
	}
	must(t, d.UndoHistoryTry(ctx, "a", ReceivingHistory))
	must(t, d.UndoHistoryTry(ctx, "a", ReceivingHistory))
	wantTries("undone", ReceivingHistory, 3, false)
	must(t, d.BeginHistoryTry(ctx, "a", ReceivingHistory))
	if tries, err := d.HistoryTryFailed(ctx, "a", ReceivingHistory); err != nil || tries != 4 {
		t.Errorf("tries = %d, %v, want 4: a try counts once", tries, err)
	}
	wantTries("another step", BuildingHistory, 0, false)
	must(t, d.BeginHistoryTry(ctx, "a", ReceivingHistory))
	mustArchive(t, d, device, true, itemPlace{5, 1})
	wantStates(t, d, "a building")
	wantTries("received", BuildingHistory, 0, false)
	if list, err := d.HistoryBatches(ctx, "a"); err != nil || len(list) != 0 {
		t.Errorf("batches = %+v, %v, want none before it is ready", list, err)
	}

	old, chats := mustOpenBuild(t, d, "a")
	mustAwait(t, d, "a") // another pairing
	mustArchive(t, d, device, true, itemPlace{6, 1})
	wantStates(t, d, "a dropped", "a building")
	items, err := old.Items(ctx, chats[0], 10)
	must(t, err)
	if err := old.Store(ctx, chats[0], items, HistoryChat{}, nil, nil); !errors.Is(err, ErrNoBatch) {
		t.Errorf("to a dropped batch: %v, want ErrNoBatch", err)
	}
	available := Event{AccountID: "a", Kind: "history_available", DedupKey: "k"}
	if err := old.Finish(ctx, available); !errors.Is(err, ErrNoBatch) {
		t.Errorf("a dropped batch: %v, want ErrNoBatch", err)
	}
	if n := TestCount(t, d, `SELECT count(*) FROM outbox`); n != 0 {
		t.Error("a batch that is not ready was told of")
	}
	b, _ := mustOpenBuild(t, d, "a")
	must(t, b.Finish(ctx, available))
	must(t, d.SweepHistory(ctx))
	wantStates(t, d, "a ready")
	if n := TestCount(t, d, `SELECT count(*) FROM outbox`); n != 1 {
		t.Errorf("told %d times, want once", n)
	}
	if b, err := d.OpenHistoryBuild(ctx, "a"); err != nil || b != nil {
		t.Errorf("build = %v, %v, want nothing to build", b, err)
	}
}

func TestStoredHistory(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	device := mustLink(t, d, "a")
	mustAwait(t, d, "a")
	mustArchive(t, d, device, true, itemPlace{5, 1}, itemPlace{6, 1})
	b, chats := mustOpenBuild(t, d, "a")
	message := func(text any) Event {
		return Event{Kind: "message", Source: "history", Data: map[string]any{"text": text}}
	}
	for range 2 {
		items, err := b.Items(ctx, chats[0], 1)
		must(t, err)
		must(t, b.Store(ctx, chats[0], items, HistoryChat{Chat: "c", Name: "a\x00b", Kind: "person"}, []Event{
			message("a\x00"), message(func() {}), {Kind: "reaction"},
		}, map[string]int64{"system": 2, "empty": 0}))
	}
	must(t, b.SkipChat(ctx, chats[0], "no_chat"))
	if _, left := mustOpenBuild(t, d, "a"); len(left) != 0 {
		t.Errorf("%d chats are left, want none after the last was left out", len(left))
	}
	must(t, b.Finish(ctx, Event{AccountID: "a", DedupKey: "k"}))
	list, err := d.HistoryBatches(ctx, "a")
	must(t, err)
	if got := fmt.Sprintf("%+v", list); got != fmt.Sprintf(
		"[{ID:%d Status:ready Total:4 Acked:0 Skipped:map[damaged:2 no_chat:2 system:4]}]", b.BatchID) {
		t.Errorf("batches = %s", got)
	}
	named, err := d.HistoryChats(ctx, "a", b.BatchID)
	must(t, err)
	if len(named) != 1 || named[0].Name != "a\ufffdb" || named[0].Count != 2 {
		t.Errorf("chats = %+v", named)
	}
	page, more, err := d.HistoryPage(ctx, "a", b.BatchID, 0, 1)
	if err != nil || !more || len(page) != 1 || string(page[0].Data) != `{"text": "a`+"\ufffd"+`"}` {
		t.Errorf("page = %+v, %v, %v", page, more, err)
	}
}

func TestLostBindingDropsTheHistory(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	a, b := mustLink(t, d, "a"), mustLink(t, d, "b")
	for account, device := range map[string]*signalstore.Device{"a": a, "b": b} {
		mustAwait(t, d, account)
		mustArchive(t, d, device, true, itemPlace{5, 1})
	}
	archives := func() []string {
		return queryStrings(t, d, `SELECT DISTINCT account_id FROM signalmeow_backup_message ORDER BY 1`)
	}
	must(t, d.SweepHistory(ctx))
	if got := archives(); len(got) != 2 {
		t.Errorf("archives = %q, want both that are being built", got)
	}
	// Another account takes the Signal account over.
	must(t, d.Unbind(ctx, "a"))
	must(t, d.Bind(ctx, Binding{AccountID: "c", ACI: a.ACI, DeviceID: 3}))
	must(t, d.SweepHistory(ctx))
	wantStates(t, d, "b building")
	if got := archives(); !slices.Equal(got, []string{b.ACI.String()}) {
		t.Errorf("archives = %q, want b's only", got)
	}
	// Paired again: what has arrived stays, what was waited for has another key.
	mustAwait(t, d, "b")
	must(t, d.Bind(ctx, Binding{AccountID: "b", ACI: b.ACI, DeviceID: 4}))
	wantStates(t, d, "b building")
}

// More than one chunk of everything.
func TestSweepTakesManyRows(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	device := mustLink(t, d, "a")
	mustArchive(t, d, device, false, itemPlace{1 << 40, 1})
	const many = 2*historyChunk + 1
	TestExec(t, d, `INSERT INTO signalmeow_backup_message (account_id, chat_id, sender_id, message_id, data)
		SELECT $1, 1, 1, n, '' FROM generate_series(1, $2) n`, device.ACI.String(), many)
	TestExec(t, d, `INSERT INTO history_batches (account_id, status, total, used_at) VALUES ('a', 'ready', $1, now())`, many)
	TestExec(t, d, `INSERT INTO history_events (batch_id, payload) SELECT batch_id, '{}' FROM history_batches, generate_series(1, $1)`, many)
	id := int64(TestCount(t, d, `SELECT batch_id FROM history_batches`))
	b, err := d.AckHistory(ctx, "a", id, 1<<62)
	if err != nil || b.Status != HistoryDone || b.Acked != many {
		t.Errorf("batch = %+v, %v", b, err)
	}
	if n := TestCount(t, d, `SELECT count(*) FROM history_events`); n != many-historyChunk {
		t.Errorf("%d events are left to the sweep, want all but one chunk", n)
	}
	must(t, d.SweepHistory(ctx))
	if n := TestCount(t, d, `SELECT (SELECT count(*) FROM history_events) + (SELECT count(*) FROM signalmeow_backup_message)
		+ (SELECT count(*) FROM signalmeow_backup_recipient)`); n != 0 {
		t.Errorf("%d rows are left", n)
	}
}

// Each part of an archive the database refuses costs only itself.
func TestRefusedPartOfAnArchive(t *testing.T) {
	d := TestDB(t)
	device := mustLink(t, d, "a")
	mustAwait(t, d, "a")
	TestExec(t, d, `ALTER TABLE signalmeow_backup_message ADD CHECK (message_id <> 7)`)
	mustArchive(t, d, device, true, itemPlace{6, 1}, itemPlace{7, 1}, itemPlace{8, 1})
	b, chats := mustOpenBuild(t, d, "a")
	if len(chats) != 1 || chats[0].TotalMessages != 2 || b.Skipped["damaged"] != 1 {
		t.Errorf("chats = %+v, skipped = %v", chats, b.Skipped)
	}
}

func TestIsOutage(t *testing.T) {
	d := TestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, canceled := d.db.Exec(ctx, `SELECT 1`)
	_, refused := d.db.Exec(context.Background(), `SELECT 1 / 0`)
	_, missing := d.db.Exec(context.Background(), `SELECT 1 FROM nothing`)
	conn, err := d.db.RawDB.Conn(context.Background())
	must(t, err)
	must(t, conn.Close())
	_, closed := conn.ExecContext(context.Background(), `SELECT 1`)
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"canceled": {canceled, true}, "a missing table": {missing, true}, "a value": {refused, false},
		"anything else": {errors.New("decode"), false}, "a panic": {fmt.Errorf("panicked: %T", ""), false}, "closed": {closed, true},
	} {
		if got := IsOutage(c.err); got != c.want {
			t.Errorf("%s: IsOutage(%v) = %v, want %v", name, c.err, got, c.want)
		}
	}
}

// A batch that is dropped just before the sweep removes the dropped ones keeps its events
// until the next sweep, instead of losing them all at once.
func TestDroppedBatchGoesAfterItsEvents(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	TestExec(t, d, `INSERT INTO history_batches (account_id, status) VALUES ('done', 'done'), ('late', 'ready')`)
	TestExec(t, d, `INSERT INTO history_events (batch_id, payload) SELECT batch_id, '{}' FROM history_batches`)
	// The chats go between the events and the batches.
	TestExec(t, d, `INSERT INTO history_chats SELECT batch_id, 'c', '', '', 1, 1, 1 FROM history_batches WHERE status = 'done'`)
	TestExec(t, d, `CREATE FUNCTION drop_late() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN UPDATE history_batches SET status = 'dropped' WHERE account_id = 'late'; RETURN OLD; END $$`)
	TestExec(t, d, `CREATE TRIGGER late BEFORE DELETE ON history_chats FOR EACH ROW EXECUTE FUNCTION drop_late()`)
	must(t, d.SweepHistory(ctx))
	wantStates(t, d, "done done", "late dropped")
	must(t, d.SweepHistory(ctx))
	wantStates(t, d, "done done")
}

// A new archive takes the place of the one before as soon as it begins to be stored. If it
// then never ends, the history before must not go on with what is left.
func TestHistoryIsNotBuiltFromAClearedArchive(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	device := mustLink(t, d, "a")
	mustAwait(t, d, "a")
	mustArchive(t, d, device, true, itemPlace{5, 1}, itemPlace{6, 1})
	b, chats := mustOpenBuild(t, d, "a")
	items, err := b.Items(ctx, chats[0], 1)
	must(t, err)
	must(t, b.Store(ctx, chats[0], items, HistoryChat{}, nil, nil))

	mustAwait(t, d, "a")
	mustArchive(t, d, device, false, itemPlace{7, 1})
	must(t, d.NoHistory(ctx, "a")) // it is given up
	if b, err := d.OpenHistoryBuild(ctx, "a"); err != nil || b != nil {
		t.Errorf("build = %+v, %v, want none on another archive", b, err)
	}
	wantStates(t, d, "a dropped")
}
