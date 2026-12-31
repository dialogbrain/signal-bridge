package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The recipients of the archives in these tests, and the chats with them, by id.
const (
	inArchiveSelf = iota + 1
	inArchivePeer
	inArchiveOther
	inArchiveGroup
	inArchiveNotes
)

const (
	otherACI    = "22222222-2222-4222-8222-222222222222"
	archiveSize = 250
)

func contactOf(id uint64, aci, name string) *backuppb.Recipient {
	parsed := uuid.MustParse(aci)
	return &backuppb.Recipient{Id: id, Destination: &backuppb.Recipient_Contact{Contact: &backuppb.Contact{
		Aci: parsed[:], ProfileGivenName: &name,
	}}}
}

func textItem(chat, author uint64, ms int64, text string) *backuppb.ChatItem {
	return &backuppb.ChatItem{ChatId: chat, AuthorId: author, DateSent: uint64(ms), Item: &backuppb.ChatItem_StandardMessage{
		StandardMessage: &backuppb.StandardMessage{Text: &backuppb.Text{Body: text}},
	}}
}

// archive is what the library does when the phone has sent its history: two chats with
// people, a group, and Signal's own notes, which are left out. Of the items, two have
// the same time. It also removes the one-time key.
func (r *rig) archive(t *testing.T, account string) {
	t.Helper()
	ctx := context.Background()
	keys, err := r.db.OpenDevice(ctx, r.boundTo(t, account).ACI)
	must(t, err)
	defer keys.Close()
	keys.ImportHistory(ctx, func() {})
	to := keys.Device.BackupStore
	must(t, to.ClearBackup(ctx))
	for id, recipient := range []*backuppb.Recipient{
		{Id: inArchiveSelf, Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}},
		contactOf(inArchivePeer, peerACI, "Secret Peer"), contactOf(inArchiveOther, otherACI, "Secret Other"),
		{Id: inArchiveGroup, Destination: &backuppb.Recipient_Group{Group: &backuppb.Group{
			MasterKey: bytes.Repeat([]byte{7}, libsignalgo.GroupMasterKeyLength),
			Snapshot: &backuppb.Group_GroupSnapshot{Title: &backuppb.Group_GroupAttributeBlob{
				Content: &backuppb.Group_GroupAttributeBlob_Title{Title: "Secret Group"},
			}},
		}}},
		{Id: inArchiveNotes, Destination: &backuppb.Recipient_ReleaseNotes{ReleaseNotes: &backuppb.ReleaseNotes{}}},
	} {
		must(t, to.AddBackupRecipient(ctx, recipient))
		if id > 0 {
			chat := &backuppb.Chat{Id: recipient.Id, RecipientId: recipient.Id}
			if recipient.Id == inArchivePeer || recipient.Id == inArchiveOther {
				chat.ExpirationTimerMs, chat.ExpireTimerVersion = proto.Uint64(3600_000), 3
			}
			must(t, to.AddBackupChat(ctx, chat))
		}
	}
	add := func(item *backuppb.ChatItem) { must(t, to.AddBackupChatItem(ctx, item)) }
	for i := range int64(archiveSize) {
		chat := uint64(inArchivePeer + i%3) // the peer has the first and the last
		author := chat
		if chat == inArchiveGroup {
			author = inArchivePeer
		}
		ms := sentAt - archiveSize + i
		if chat == inArchivePeer && i == 3 { // what the peer has written as the first
			author, ms = inArchiveSelf, sentAt-archiveSize
		}
		add(textItem(chat, author, ms, fmt.Sprintf("secret %d", i)))
	}
	add(textItem(inArchiveNotes, inArchiveNotes, sentAt, "news"))
	must(t, to.RecalculateChatCounts(ctx))
	must(t, keys.Device.DeviceStore.PutDevice(ctx, nil))
}

func (r *rig) forgetHistoryKey(t *testing.T, account string) {
	store.TestExec(t, r.db, `UPDATE signalmeow_device SET ephemeral_backup_key = NULL
		WHERE aci_uuid = (SELECT aci::text FROM bindings WHERE account_id = $1)`, account)
}

// offered links an account whose phone offers its history.
func (r *rig) offered(t *testing.T, account string) uuid.UUID {
	t.Helper()
	aci := r.linked(t, account)
	r.offerHistory(t, aci)
	return aci
}

func (r *rig) offerHistory(t *testing.T, aci uuid.UUID) {
	t.Helper()
	store.TestExec(t, r.db, `UPDATE signalmeow_device SET ephemeral_backup_key = $2 WHERE aci_uuid = $1`, aci.String(), make([]byte, 32))
}

// sendsHistory makes every phone send the archive at once.
func (r *rig) sendsHistory(t *testing.T) {
	r.set(func(h *hooks) {
		h.history = func(_ context.Context, c *fakeClient) error {
			r.archive(t, c.account)
			return nil
		}
	})
}

func (r *rig) batches(t *testing.T, account string) []HistoryBatch {
	t.Helper()
	list, err := r.HistoryBatches(context.Background(), account)
	must(t, err)
	return list
}

func (r *rig) wantNoBatch(t *testing.T, account string) {
	t.Helper()
	if list := r.batches(t, account); len(list) != 0 {
		t.Errorf("batches = %+v, want none", list)
	}
}

// batch waits until the account has a batch that is ready, and returns it.
func (r *rig) batch(t *testing.T, account string) HistoryBatch {
	t.Helper()
	waitUntil(t, "the history of "+account+" is ready", func() bool { return len(r.batches(t, account)) > 0 })
	return r.batches(t, account)[0]
}

func (r *rig) page(t *testing.T, account string, batch, after int64, limit int) HistoryPage {
	t.Helper()
	p, err := r.HistoryEvents(context.Background(), account, batch, after, limit)
	must(t, err)
	return p
}

// all returns every event of a batch, read in pages of the limit, and how many pages
// that took.
func (r *rig) all(t *testing.T, account string, batch int64, limit int) (events []HistoryEvent, pages int) {
	t.Helper()
	for after := int64(0); ; {
		p := r.page(t, account, batch, after, limit)
		pages++
		if len(p.Events) > limit {
			t.Fatalf("a page of %d, want at most %d", len(p.Events), limit)
		}
		events = append(events, p.Events...)
		if p.NextAfter == nil {
			return events, pages
		}
		after = *p.NextAfter
	}
}

func fieldOf(t *testing.T, e HistoryEvent, name string) any {
	t.Helper()
	var data map[string]any
	must(t, json.Unmarshal(e.Data, &data))
	return data[name]
}

// wantWhole checks that these are the events of the archive, each once and in order: the
// chats with the newest messages first, and in each the oldest message first.
func wantWhole(t *testing.T, events []HistoryEvent) {
	t.Helper()
	if len(events) != archiveSize {
		t.Fatalf("%d events, want %d", len(events), archiveSize)
	}
	seen, chats, last := map[any]bool{}, []any{}, 0.0
	for i, e := range events {
		ref, chat, ms := fieldOf(t, e, "message_ref"), fieldOf(t, e, "chat"), fieldOf(t, e, "timestamp").(float64)
		if seen[ref] {
			t.Errorf("%v comes twice", ref)
		}
		seen[ref] = true
		if len(chats) == 0 || chats[len(chats)-1] != chat {
			chats, last = append(chats, chat), 0
		}
		if ms < last || i > 0 && e.ID <= events[i-1].ID {
			t.Errorf("event %d is out of order", i)
		}
		last = ms
	}
	// Of the 250 items the last is the peer's, and the one before the group's.
	if len(chats) != 3 || chats[0] != peerChat || !strings.HasPrefix(chats[1].(string), "signal:g:") || chats[2] != otherChat {
		t.Errorf("order of the chats = %v, want the peer, the group, the other", chats)
	}
}

func (r *rig) wantArchive(t *testing.T, aci uuid.UUID, want bool) {
	t.Helper()
	for _, table := range []string{"message", "chat", "recipient"} {
		n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_backup_`+table+` WHERE account_id = $1`, aci.String())
		if n > 0 != want {
			t.Errorf("%d rows of the archive in signalmeow_backup_%s, want some: %v", n, table, want)
		}
	}
}

func (r *rig) archiveIsGone(aci uuid.UUID) func() bool {
	return func() bool {
		return store.TestCount(r.t, r.db, `SELECT count(*) FROM signalmeow_backup_recipient WHERE account_id = $1`, aci.String()) == 0
	}
}

// asked is how often a client was asked for the history, since the last takeCalls.
func (r *rig) asked() (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, call := range r.calls {
		if call == "wait for the history" {
			n++
		}
	}
	return n
}

func (r *rig) announced(t *testing.T, account string) int {
	t.Helper()
	return store.TestCount(t, r.db, `SELECT count(*) FROM outbox WHERE account_id = $1 AND payload->>'kind' = 'history_available'`, account)
}

func TestPagesCoverEverythingOnce(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	r.offered(t, "account-a")
	r.connect(t, "account-a")
	b := r.batch(t, "account-a")
	if b.Status != "ready" || b.Total != archiveSize || b.Acked != 0 || len(b.Skipped) != 1 || b.Skipped["no_chat"] != 1 {
		t.Errorf("batch = %+v", b)
	}
	next, _, err := r.db.Next(context.Background(), "account-a")
	must(t, err)
	if next == nil || next.Kind != "history_available" || fmt.Sprint(next.Data) != fmt.Sprintf("map[batch_id:%d total:%d]", b.ID, archiveSize) {
		t.Errorf("event = %+v, want that the history is available", next)
	}
	if calls := r.takeCalls(); !slices.Contains(calls, "wake account-a") {
		t.Errorf("calls = %q, want the sender to be woken", calls)
	}

	events, pages := r.all(t, "account-a", b.ID, 100)
	wantWhole(t, events)
	if pages != 3 {
		t.Errorf("%d pages, want 3", pages)
	}
	first := events[0]
	if first.Event != "message" || first.Source != "history" || first.TS != "2024-12-31T23:59:59.750Z" ||
		fieldOf(t, first, "history") != true || fieldOf(t, first, "kind") != "text" || !strings.HasPrefix(fieldOf(t, first, "text").(string), "secret ") {
		t.Errorf("event = %+v %s", first, first.Data)
	}
	if again, _ := r.all(t, "account-a", b.ID, 500); len(again) != archiveSize {
		t.Errorf("read again: %d events", len(again))
	}
	if b := r.batch(t, "account-a"); b.Status != "importing" || r.announced(t, "account-a") != 1 {
		t.Errorf("batch = %+v, told of %d times", b, r.announced(t, "account-a"))
	}

	chats, err := r.HistoryChats(context.Background(), "account-a", b.ID)
	must(t, err)
	want := []HistoryChat{
		{peerChat, "Secret Peer", "person", 84, sentAt - 250, sentAt - 1},
		{fieldOf(t, events[84], "chat").(string), "Secret Group", "group", 83, sentAt - 248, sentAt - 2},
		{otherChat, "Secret Other", "person", 83, sentAt - 249, sentAt - 3},
	}
	if !slices.Equal(chats, want) {
		t.Errorf("chats = %+v\nwant %+v", chats, want)
	}
	logs := r.logs.String()
	for _, private := range []string{"ecret", peerACI, "account-a"} {
		if strings.Contains(logs, private) {
			t.Errorf("the log has %q: %s", private, logs)
		}
	}
}

func TestAckDeletesTheArchive(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	a, b := r.offered(t, "a"), r.offered(t, "b")
	r.connect(t, "a")
	r.connect(t, "b")
	batch := r.batch(t, "a")
	r.batch(t, "b")
	events, _ := r.all(t, "a", batch.ID, 500)
	ack := func(through int64, status string, acked int64) {
		t.Helper()
		got, err := r.AckHistory(context.Background(), "a", batch.ID, through)
		must(t, err)
		if got.Status != status || got.Acked != acked || got.Total != archiveSize || got.ID != batch.ID {
			t.Errorf("after ack %d: %+v, want %s with %d", through, got, status, acked)
		}
	}
	ack(events[99].ID, "importing", 100)
	ack(events[99].ID, "importing", 100)
	ack(events[10].ID, "importing", 100)
	ack(0, "importing", 100)
	if p := r.page(t, "a", batch.ID, 0, 500); len(p.Events) != 150 || p.Events[0].ID != events[100].ID {
		t.Errorf("%d events are left, want the 150 that were not acknowledged", len(p.Events))
	}
	r.wantArchive(t, a, true)
	ack(events[archiveSize-1].ID+1_000_000, "done", archiveSize)
	waitUntil(t, "the archive is gone", r.archiveIsGone(a))
	r.wantArchive(t, a, false)
	r.wantArchive(t, b, true)
	ack(1, "done", archiveSize)
	_, err := r.HistoryEvents(context.Background(), "a", batch.ID, 0, 100)
	wantErr(t, err, ErrBatchDone)
	_, err = r.HistoryChats(context.Background(), "a", batch.ID)
	wantErr(t, err, ErrBatchDone)
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_events WHERE batch_id = $1`, batch.ID); n != 0 {
		t.Errorf("%d events are left", n)
	}
	if other, _ := r.all(t, "b", r.batch(t, "b").ID, 500); len(other) != archiveSize {
		t.Errorf("the other account has %d events", len(other))
	}
}

func TestDeclinedTransferIsNormal(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) { h.history = func(context.Context, *fakeClient) error { return signal.ErrNoHistory } })
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "nothing is waited for", func() bool {
		return r.asked() > 0 &&
			store.TestCount(t, r.db, `SELECT count(*) FROM history_batches`) == 0
	})
	r.wantCode(t, "a", true, "")
	r.wantNoBatch(t, "a")
	if r.announced(t, "a") != 0 {
		t.Error("a history was told of")
	}

	r.linked(t, "b") // which has never offered one
	r.takeCalls()
	r.connect(t, "b")
	r.restart(t)
	if calls := r.takeCalls(); slices.Contains(calls, "wait for the history") {
		t.Errorf("calls = %q", calls)
	}
}

// Only the archive's own failures count, also over a restart. A lost connection does not.
func TestFailingArchiveIsGivenUp(t *testing.T) {
	r := newRig(t)
	r.holdPauses = true
	failWith := func(err error) {
		r.set(func(h *hooks) { h.history = func(context.Context, *fakeClient) error { return err } })
	}
	r.offered(t, "a")
	tries := func() int {
		return store.TestCount(t, r.db, `SELECT coalesce(max(tries), 0) FROM history_batches`)
	}
	waits := func() int {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.pauses)
	}
	failWith(errNoAnswer)
	r.connect(t, "a")
	for i := range 10 {
		waitUntil(t, "the pause", func() bool { return waits() == i+1 })
		if i == 9 {
			failWith(signal.ErrHistoryFailed)
		}
		r.tryAgain <- time.Time{}
	}
	waitUntil(t, "the pause", func() bool { return waits() == 11 })
	if tries() != 1 {
		t.Errorf("%d tries, want 1", tries())
	}
	for i := 2; i <= 3; i++ {
		r.tryAgain <- time.Time{}
		waitUntil(t, "the pause", func() bool { return waits() == 10+i })
	}
	r.restart(t)
	r.connect(t, "a")
	waitUntil(t, "the pause", func() bool { return waits() == 14 })
	if tries() != 4 {
		t.Errorf("%d tries, want 4", tries())
	}
	if p := r.pauses[10:]; !slices.IsSorted(p) || p[0] >= p[3] || p[0] < time.Minute {
		t.Errorf("pauses = %v, want growing ones", p)
	}
	r.takeCalls()
	r.wantCode(t, "a", true, "")
	r.tryAgain <- time.Time{}
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", true, "history_unreadable")
	r.wantCalls(t, "wait for the history", "give the history up")
	r.wantNoBatch(t, "a")
}

func (r *rig) tries(t *testing.T) (tries int, open bool) {
	t.Helper()
	return store.TestCount(t, r.db, `SELECT coalesce(max(tries), 0) FROM history_batches`),
		store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE trying`) == 1
}

// dies is what the process leaves that has died in a try of the history.
func (r *rig) dies(t *testing.T, step store.HistoryStep) {
	t.Helper()
	must(t, r.db.BeginHistoryTry(context.Background(), "a", step))
}

// An archive can end the process, and then nothing is counted afterwards. So a try counts from
// its beginning. The next one waits: something else that ends the process would be the reason
// again otherwise.
func TestArchiveThatEndsTheProcess(t *testing.T) {
	r := newRig(t)
	r.holdPauses = true
	r.offered(t, "a")
	received := make(chan struct{}, 1)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			must(t, c.answered(ctx))
			if tries, open := r.tries(t); !open || tries != 5 {
				t.Errorf("%d tries during the import, open %v, want the fifth", tries, open)
			}
			received <- struct{}{}
			return errNoAnswer
		}
	})
	_, _, err := r.db.AwaitHistory(context.Background(), "a", r.now())
	must(t, err)
	for range 4 {
		r.dies(t, store.ReceivingHistory)
		_, err := r.db.HistoryTryFailed(context.Background(), "a", store.ReceivingHistory)
		must(t, err)
	}
	r.dies(t, store.ReceivingHistory)
	store.TestExec(t, r.db, `UPDATE history_batches SET tries = 4`)

	r.connect(t, "a")
	waitUntil(t, "the pause", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return len(r.pauses) == 1 })
	if r.pauses[0] != historyPause(4) || r.asked() != 0 {
		t.Errorf("pause = %v, asked %d times, want it to wait first", r.pauses[0], r.asked())
	}
	r.tryAgain <- time.Time{}
	waitFor(t, received, "the fifth try")
	waitUntil(t, "the try is not counted, for it says nothing", func() bool { tries, open := r.tries(t); return tries == 4 && !open })
	r.wantCode(t, "a", true, "")
	must(t, r.Disconnect("a"))

	r.dies(t, store.ReceivingHistory)
	r.takeCalls()
	r.connect(t, "a")
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", true, "history_unreadable")
	r.wantCalls(t, "give the history up")
	r.wantNoBatch(t, "a")
}

func TestTooLargeArchiveIsNotFetchedAgain(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			must(t, c.answered(ctx))
			return signal.ErrHistoryTooLarge
		}
	})
	r.offered(t, "a")
	r.takeCalls()
	r.connect(t, "a")
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", true, "history_unreadable")
	r.wantCalls(t, "wait for the history", "give the history up")
	r.wantNoBatch(t, "a")
}

// The same for the making of the events. A step that is done is not in the way again.
func TestBuildThatEndsTheProcess(t *testing.T) {
	r := newRig(t)
	r.offered(t, "a")
	_, _, err := r.db.AwaitHistory(context.Background(), "a", r.now())
	must(t, err)
	r.archive(t, "a")
	store.TestExec(t, r.db, `UPDATE history_batches SET tries = 3`)
	r.dies(t, store.BuildingHistory)
	r.connect(t, "a")
	r.batch(t, "a")
	if r.pauses[0] != historyPause(4) {
		t.Errorf("pauses = %v, want one before the next try", r.pauses)
	}
	if tries, open := r.tries(t); tries != 1 || open {
		t.Errorf("%d tries, open %v, want that the early ones are forgotten", tries, open)
	}

	r.offered(t, "b")
	_, _, err = r.db.AwaitHistory(context.Background(), "b", r.now())
	must(t, err)
	r.archive(t, "b")
	store.TestExec(t, r.db, `UPDATE history_batches SET tries = 5, trying = true WHERE account_id = 'b'`)
	r.connect(t, "b")
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("b"); return last != nil })
	r.wantCode(t, "b", true, "history_unreadable")
	r.wantNoBatch(t, "b")
}

func TestEndedClientIsNoTry(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, _ *fakeClient) error {
			<-ctx.Done()
			return signal.ErrCutOff
		}
	})
	r.offered(t, "a")
	for i := range 7 {
		r.connect(t, "a")
		waitUntil(t, "the client is asked", func() bool { return r.asked() == i+1 })
		must(t, r.Disconnect("a"))
	}
	if n := store.TestCount(t, r.db, `SELECT sum(tries) FROM history_batches`); n != 0 {
		t.Errorf("%d tries", n)
	}
	r.sendsHistory(t)
	r.connect(t, "a")
	r.batch(t, "a")
}

// failAfter makes the building of a history fail once so many events are stored.
func (r *rig) failAfter(t *testing.T, events int) (repair func()) {
	t.Helper()
	store.TestExec(t, r.db, `CREATE OR REPLACE FUNCTION fail_after() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'made to fail'; END $$`)
	store.TestExec(t, r.db, fmt.Sprintf(`CREATE TRIGGER fail_after BEFORE UPDATE ON history_batches FOR EACH ROW
		WHEN (NEW.total > %d) EXECUTE FUNCTION fail_after()`, events))
	return func() {
		t.Helper()
		store.TestExec(t, r.db, `DROP TRIGGER fail_after ON history_batches`)
	}
}

func (r *rig) waitBuilt(t *testing.T, events int) {
	t.Helper()
	waitUntil(t, "a part of the history is built", func() bool {
		return store.TestCount(t, r.db, `SELECT count(*) FROM history_events`) >= events
	})
}

func TestRestartInTheMiddleContinues(t *testing.T) {
	r := newRig(t)
	r.historyPage = 20 // so that it stops in the middle of a chat
	r.sendsHistory(t)
	r.offered(t, "a")
	repair := r.failAfter(t, 104)
	r.connect(t, "a")
	r.waitBuilt(t, 104)
	r.wantNoBatch(t, "a")
	last := store.TestCount(t, r.db, `SELECT max(id) FROM history_events`)
	r.restart(t)
	r.historyPage = 20
	repair()
	r.takeCalls()
	r.connect(t, "a")
	b := r.batch(t, "a")
	events, _ := r.all(t, "a", b.ID, 500)
	wantWhole(t, events)
	if events[103].ID != int64(last) || b.Total != archiveSize || b.Skipped["no_chat"] != 1 {
		t.Errorf("event 104 is %d, want %d from before the restart; batch = %+v", events[103].ID, last, b)
	}
	if calls := r.takeCalls(); slices.Contains(calls, "wait for the history") || r.announced(t, "a") != 1 {
		t.Errorf("calls = %q, told of %d times", calls, r.announced(t, "a"))
	}
}

// The process has ended when the library had stored the archive, and before we knew.
func TestArchiveNobodyHasNotedIsBuilt(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(_ context.Context, c *fakeClient) error {
			r.archive(t, c.account)
			return signal.ErrCutOff
		}
	})
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "the client is asked", func() bool { return r.asked() == 1 })
	r.restart(t)
	r.wantNoBatch(t, "a")
	r.connect(t, "a")
	events, _ := r.all(t, "a", r.batch(t, "a").ID, 500)
	wantWhole(t, events)
}

func TestLiveMessagesFlowDuringImport(t *testing.T) {
	r := newRig(t)
	arrives := make(chan struct{})
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			<-arrives
			r.archive(t, c.account)
			return nil
		}
		h.handle = func(ctx context.Context) bool {
			_, err := r.db.Append(ctx, store.Event{AccountID: "a", DedupKey: uuid.NewString(), Kind: "message"})
			return err == nil
		}
	})
	r.offered(t, "a")
	c := r.connect(t, "a")
	live := func(what string) {
		t.Helper()
		if !waitFor(t, inBackground(func() bool { return c.handler(nil) }), what) {
			t.Errorf("%s: refused", what)
		}
	}
	live("a message while the phone uploads")
	unlock := store.TestLockTable(t, r.db, "history_events")
	close(arrives)
	store.TestWaitForLockWaiter(t, r.db, "relation")
	live("a message while the history is built")
	r.wantCounts(t, "a", 2, 0)
	unlock()
	r.batch(t, "a")
	live("a message after it")
	r.wantCounts(t, "a", 4, 0) // with the one that tells of the history
}

func TestTwoArchivesAtOnce(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	unlock := store.TestLockTable(t, r.db, "history_events")
	for _, id := range []string{"a", "b", "c"} {
		r.offered(t, id)
		r.connect(t, id)
	}
	begun := func() int {
		return store.TestCount(t, r.db, `SELECT count(*) FROM pg_locks l JOIN pg_stat_activity USING (pid)
			WHERE NOT granted AND relation = 'history_events'::regclass AND datname = current_database()`)
	}
	waitUntil(t, "all have arrived and two are built", func() bool {
		return begun() == 2 && store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status = 'building'`) == 3
	})
	time.Sleep(20 * time.Millisecond)
	if begun() != 2 {
		t.Errorf("%d are built at once, want 2", begun())
	}
	unlock()
	for _, id := range []string{"a", "b", "c"} {
		r.batch(t, id)
	}
}

func TestRebindTakesTheHistoryAlong(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	aci := r.offered(t, "a")
	repair := r.failAfter(t, 84)
	r.connect(t, "a")
	r.waitBuilt(t, 84)
	must(t, r.Rebind("a", "b"))
	r.next(t, "b")
	repair()
	b := r.batch(t, "b")
	if r.announced(t, "a") != 0 || r.announced(t, "b") != 1 {
		t.Error("the new account is not the one that is told")
	}
	first := r.page(t, "b", b.ID, 0, 100)
	_, err := r.AckHistory(context.Background(), "b", b.ID, *first.NextAfter)
	must(t, err)

	must(t, r.Rebind("b", "c"))
	r.next(t, "c")
	rest, _ := r.all(t, "c", b.ID, 100)
	wantWhole(t, append(first.Events, rest...))
	r.wantArchive(t, aci, true)
	_, err = r.HistoryBatches(context.Background(), "b")
	wantErr(t, err, ErrUnknownAccount)
	got, err := r.AckHistory(context.Background(), "c", b.ID, rest[len(rest)-1].ID)
	must(t, err)
	if got.Status != "done" || got.Acked != archiveSize {
		t.Errorf("batch = %+v", got)
	}
	waitUntil(t, "the archive is gone", r.archiveIsGone(aci))
}

func TestLostLinkLosesTheHistory(t *testing.T) {
	for name, lose := range map[string]func(t *testing.T, r *rig, c *fakeClient){
		"logout": func(t *testing.T, r *rig, _ *fakeClient) { must(t, r.Logout("a")) },
		"unlinked on the phone": func(t *testing.T, r *rig, c *fakeClient) {
			c.statuses <- signal.Status{Event: signal.LoggedOut}
			r.idle(t, "a")
		},
		"the account is gone": func(t *testing.T, r *rig, _ *fakeClient) {
			r.set(func(h *hooks) { h.control = func(string) (bool, bool) { return false, true } })
			r.reap(context.Background())
		},
	} {
		for _, state := range []string{"waiting", "building", "ready"} {
			t.Run(name+", "+state, func(t *testing.T) {
				r := newRig(t)
				r.sendsHistory(t)
				switch state {
				case "waiting":
					r.set(func(h *hooks) {
						h.history = func(ctx context.Context, _ *fakeClient) error { <-ctx.Done(); return signal.ErrCutOff }
					})
				case "building":
					defer r.failAfter(t, 84)()
				}
				aci := r.offered(t, "a")
				c := r.connect(t, "a")
				waitUntil(t, "it is "+state, func() bool {
					return store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status = $1`, state) == 1
				})
				lose(t, r, c)
				r.wantArchive(t, aci, false)
				waitUntil(t, "its batches are gone", func() bool {
					return store.TestCount(t, r.db, `SELECT (SELECT count(*) FROM history_batches) + (SELECT count(*) FROM history_events)`) == 0
				})
				if r.boundTo(t, "a") != nil {
					r.wantNoBatch(t, "a")
				}
			})
		}
	}
}

func TestHistoryNobodyPullsExpires(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	acis := map[string]uuid.UUID{}
	for _, id := range []string{"old", "new", "used"} {
		acis[id] = r.offered(t, id)
		r.connect(t, id)
		r.batch(t, id)
	}
	age := func(id string, days int) {
		store.TestExec(t, r.db, `UPDATE history_batches SET used_at = now() - make_interval(days => $2) WHERE account_id = $1`, id, days)
	}
	age("old", 15)
	age("new", 13)
	age("used", 15)
	r.page(t, "used", r.batch(t, "used").ID, 0, 10)
	r.reap(context.Background())
	r.wantArchive(t, acis["old"], false)
	r.wantArchive(t, acis["new"], true)
	r.wantArchive(t, acis["used"], true)
	old := r.batch(t, "old")
	if old.Status != "expired" || r.batch(t, "new").Status != "ready" || r.batch(t, "used").Status != "importing" {
		t.Errorf("batches = %+v, %+v, %+v", old, r.batch(t, "new"), r.batch(t, "used"))
	}
	ctx := context.Background()
	_, err := r.HistoryEvents(ctx, "old", old.ID, 0, 10)
	wantErr(t, err, ErrBatchExpired)
	_, err = r.HistoryChats(ctx, "old", old.ID)
	wantErr(t, err, ErrBatchExpired)
	_, err = r.AckHistory(ctx, "old", old.ID, 1)
	wantErr(t, err, ErrBatchExpired)
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_events WHERE batch_id = $1`, old.ID); n != 0 {
		t.Errorf("%d events are left", n)
	}
}

// Another pairing, whose archive takes the place of one that is not finished.
func TestNewArchiveReplacesAnUnfinishedOne(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	aci := r.offered(t, "a")
	repair := r.failAfter(t, 84)
	r.connect(t, "a")
	r.waitBuilt(t, 84)
	must(t, r.Disconnect("a"))
	repair()
	r.offerHistory(t, aci)
	r.connect(t, "a")
	events, _ := r.all(t, "a", r.batch(t, "a").ID, 500)
	wantWhole(t, events)
	r.reap(context.Background())
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_batches`); n != 1 {
		t.Errorf("%d batches, want only the new one", n)
	}
}

func TestBatchesOfOthers(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	r.offered(t, "a")
	r.connect(t, "a")
	id := r.batch(t, "a").ID
	r.linked(t, "b")
	r.wantNoBatch(t, "b")
	ctx := context.Background()
	for _, c := range []struct {
		account string
		batch   int64
		want    error
	}{{"b", id, ErrUnknownBatch}, {"a", id + 1, ErrUnknownBatch}, {"nobody", id, ErrUnknownAccount}} {
		_, err := r.HistoryEvents(ctx, c.account, c.batch, 0, 10)
		wantErr(t, err, c.want)
		_, err = r.HistoryChats(ctx, c.account, c.batch)
		wantErr(t, err, c.want)
		_, err = r.AckHistory(ctx, c.account, c.batch, 1<<40)
		wantErr(t, err, c.want)
	}
	if b := r.batch(t, "a"); b.Status != "ready" {
		t.Errorf("batch = %+v, want it untouched", b)
	}
	store.TestExec(t, r.db, `ALTER TABLE history_batches RENAME TO away`)
	_, err := r.HistoryBatches(ctx, "a")
	wantErr(t, err, ErrStorage)
	store.TestExec(t, r.db, `ALTER TABLE away RENAME TO history_batches`)
	must(t, r.Shutdown(ctx))
	if _, err := r.HistoryBatches(ctx, "a"); !errors.Is(err, ErrShutdown) {
		t.Errorf("after the end: %v, want ErrShutdown", err)
	}
}

func (r *rig) waited() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.withins)
}

// The hour of the phone goes on over errors and restarts. It ends when Signal has nothing
// after it, and never because Signal could not be asked.
func TestPhoneHasOneHour(t *testing.T) {
	r := newRig(t)
	r.holdPauses = true
	r.set(func(h *hooks) { h.history = func(context.Context, *fakeClient) error { return errNoAnswer } })
	r.offered(t, "a")
	r.connect(t, "a")
	wait := func(n int, want time.Duration) {
		t.Helper()
		waitUntil(t, "it is waited for", func() bool { return len(r.waited()) == n })
		if got := r.waited()[n-1]; got != want {
			t.Errorf("wait %d is for %v, want %v", n, got, want)
		}
	}
	wait(1, time.Hour)
	r.pass(20 * time.Minute)
	send(t, r.tryAgain, time.Time{}, "the pause")
	wait(2, 40*time.Minute)
	r.pass(30 * time.Minute)
	r.restart(t)
	r.connect(t, "a")
	wait(3, 10*time.Minute)
	must(t, r.Disconnect("a"))
	r.pass(24 * time.Hour)
	r.takeCalls()
	r.connect(t, "a")
	wait(4, 0)
	for n := 5; n < 15; n++ {
		send(t, r.tryAgain, time.Time{}, "the pause")
		wait(n, 0)
	}
	if slices.Contains(r.takeCalls(), "give the history up") {
		t.Fatal("it is given up although Signal was not asked")
	}
	r.set(func(h *hooks) { h.history = func(context.Context, *fakeClient) error { return errNothingThere } })
	send(t, r.tryAgain, time.Time{}, "the pause")
	waitUntil(t, "it is given up", func() bool { return store.TestCount(t, r.db, `SELECT count(*) FROM history_batches`) == 0 })
	r.wantCalls(t, "wait for the history", "give the history up")
	r.wantCode(t, "a", true, "")
	r.wantNoBatch(t, "a")
}

// The archive comes in the hour, and its import fails after it because of the database.
func TestArchiveThatCameInTimeIsNotGivenUp(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			must(t, c.answered(ctx))
			switch len(r.waited()) {
			case 1:
				r.pass(61 * time.Minute)
				return errNoAnswer
			case 2, 3, 4, 5, 6, 7:
				return errNoAnswer // more often than an archive is tried
			}
			r.archive(t, c.account)
			return nil
		}
	})
	r.offered(t, "a")
	r.connect(t, "a")
	r.batch(t, "a")
	if slices.Contains(r.takeCalls(), "give the history up") {
		t.Error("it was given up")
	}
}

// The process ends between the phone's answer and the import, and starts again much later.
func TestRestartAfterThePhoneHasAnswered(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			must(t, c.answered(ctx))
			<-ctx.Done()
			return signal.ErrCutOff
		}
	})
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "the answer is noted", func() bool {
		return store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE answered`) == 1
	})
	r.restart(t)
	r.pass(3 * time.Hour)
	r.set(func(h *hooks) {
		h.history = func(_ context.Context, c *fakeClient) error {
			if len(r.waited()) == 2 {
				return errNoAnswer
			}
			r.archive(t, c.account)
			return nil
		}
	})
	r.connect(t, "a")
	r.batch(t, "a")
}

// Once the phone has sent an archive, only the tries end it: also when Signal no longer
// has it.
func TestArchiveThatIsGoneAgain(t *testing.T) {
	r := newRig(t)
	r.set(func(h *hooks) {
		h.history = func(ctx context.Context, c *fakeClient) error {
			if len(r.waited()) == 1 {
				must(t, c.answered(ctx))
				r.pass(2 * time.Hour)
				return errNoAnswer
			}
			return errNothingThere
		}
	})
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", true, "history_unreadable")
	if n := len(r.waited()); n != 1+maxHistoryTries {
		t.Errorf("waited for %d times, want once and then %d", n, maxHistoryTries)
	}
}

// Signal refuses to say whether there is an archive. In the hour of the phone that costs
// nothing, after it only so many refusals are waited out. What is no answer never counts.
func TestRefusalForEverIsGivenUp(t *testing.T) {
	r := newRig(t)
	var refused int // after the hour
	r.set(func(h *hooks) {
		h.history = func(context.Context, *fakeClient) error {
			waited := r.waited()
			if waited[len(waited)-1] > 0 {
				return signal.ErrHistoryRefused
			}
			if len(waited)%2 == 0 {
				return errNoAnswer
			}
			refused++
			return signal.ErrHistoryRefused
		}
	})
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", true, "history_unreadable")
	if first := r.waited()[0]; first != time.Hour || refused != maxHistoryTries {
		t.Errorf("waited for %v first, and %d refusals after the hour, want an hour and %d", first, refused, maxHistoryTries)
	}
	if !slices.Contains(r.takeCalls(), "give the history up") {
		t.Error("the key stays")
	}
	r.wantNoBatch(t, "a")
}

func TestBuildThatAlwaysFailsIsGivenUp(t *testing.T) {
	for name, fail := range map[string]func([]*backuppb.Recipient) error{
		"with an error": func([]*backuppb.Recipient) error { return errNoAnswer },
		"with a panic":  func([]*backuppb.Recipient) error { panic("secret") },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.sendsHistory(t)
			var tries atomic.Int32
			r.set(func(h *hooks) {
				h.learn = func(list []*backuppb.Recipient) error { tries.Add(1); return fail(list) }
			})
			aci := r.offered(t, "a")
			r.connect(t, "a")
			waitUntil(t, "it is given up", func() bool { _, _, last := r.status("a"); return last != nil })
			r.wantCode(t, "a", true, "history_unreadable")
			if tries.Load() != maxHistoryTries {
				t.Errorf("%d tries, want %d", tries.Load(), maxHistoryTries)
			}
			waitUntil(t, "nothing is left of it", func() bool {
				return r.archiveIsGone(aci)() && store.TestCount(t, r.db, `SELECT count(*) FROM history_batches`) == 0
			})
			if strings.Contains(r.logs.String(), "secret") {
				t.Errorf("log = %s", r.logs)
			}
		})
	}
}

func TestOutageDuringTheBuildIsWaitedOut(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	repair := r.failAfter(t, 0)
	r.offered(t, "a")
	r.connect(t, "a")
	waitUntil(t, "it has failed many times", func() bool { return strings.Count(r.logs.String(), "trying again") > 2*maxHistoryTries })
	repair()
	r.batch(t, "a")
	r.wantCode(t, "a", true, "")
}

func TestLearnsFromTheArchive(t *testing.T) {
	r := newRig(t)
	r.historyPage = 2
	r.sendsHistory(t)
	learned := make(chan uint64, 10)
	r.set(func(h *hooks) {
		h.learn = func(list []*backuppb.Recipient) error {
			for _, p := range list {
				learned <- p.Id
			}
			return nil
		}
	})
	r.offered(t, "a")
	must(t, r.db.Note(context.Background(), "a", otherChat, 0, 60, 4)) // told by a message meanwhile
	r.connect(t, "a")
	r.batch(t, "a")
	close(learned)
	var got []uint64
	for id := range learned {
		got = append(got, id)
	}
	if want := []uint64{inArchiveSelf, inArchivePeer, inArchiveOther, inArchiveGroup, inArchiveNotes}; !slices.Equal(got, want) {
		t.Errorf("learned of %v, want %v", got, want)
	}
	for chat, want := range map[string]store.Chat{peerChat: {Timer: 3600, TimerVersion: 3}, otherChat: {Timer: 60, TimerVersion: 4}} {
		if got, err := r.db.Chat(context.Background(), "a", chat); err != nil || got != want {
			t.Errorf("chat = %+v, %v, want %+v", got, err, want)
		}
	}
	// So the first message has it.
	var sent *signalpb.Content
	r.set(func(h *hooks) {
		h.send = func(_ context.Context, _ string, c *signalpb.Content) (signal.Outcome, error) {
			sent = c
			return signal.Outcome{Delivered: 1}, nil
		}
	})
	_, err := r.SendContent(context.Background(), "a", hello())
	must(t, err)
	if m := sent.GetDataMessage(); m.GetExpireTimer() != 3600 || m.GetExpireTimerVersion() != 3 {
		t.Errorf("sent %v, want the timer of the archive", m)
	}
}

// Who hangs up is no failure of the storage.
func TestCallerWhoHangsUp(t *testing.T) {
	r := newRig(t)
	r.sendsHistory(t)
	r.offered(t, "a")
	r.connect(t, "a")
	b := r.batch(t, "a")
	unlock := store.TestLockTable(t, r.db, "history_batches")
	defer unlock()
	ctx, leave := context.WithCancel(context.Background())
	result := inBackground(func() error {
		_, err := r.HistoryEvents(ctx, "a", b.ID, 0, 10)
		return err
	})
	store.TestWaitForLockWaiter(t, r.db, "relation")
	leave()
	if err := waitFor(t, result, "the end of the call"); !errors.Is(err, context.Canceled) || errors.Is(err, ErrStorage) {
		t.Errorf("error = %v, want context.Canceled alone", err)
	}
}
