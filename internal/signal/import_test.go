package signal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

func recipientFrame(id uint64, r *backuppb.Recipient) *backuppb.Frame {
	r.Id = id
	return &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: r}}
}

func chatFrame(id, recipient uint64) *backuppb.Frame {
	return &backuppb.Frame{Item: &backuppb.Frame_Chat{Chat: &backuppb.Chat{Id: id, RecipientId: recipient}}}
}

func itemFrame(chat, author, ms uint64) *backuppb.Frame {
	return &backuppb.Frame{Item: &backuppb.Frame_ChatItem{ChatItem: changed(saying("hello"), func(i *backuppb.ChatItem) {
		i.ChatId, i.AuthorId, i.DateSent = chat, author, ms
	})}}
}

func waitHistory(c Client) error { return c.WaitHistory(context.Background(), time.Hour) }

// storedItems are the times of the items the archive has got.
func (r *clientRig) storedItems(t *testing.T) (times []int) {
	t.Helper()
	for i := range store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_backup_message`) {
		times = append(times, store.TestCount(t, r.db,
			`SELECT message_id - $1 FROM signalmeow_backup_message ORDER BY message_id, sender_id OFFSET $2 LIMIT 1`, int64(sentAt), i))
	}
	return times
}

// What one frame says costs only what depends on it.
func TestRestOfAnArchiveArrives(t *testing.T) {
	const bad = 50
	peer := func() *backuppb.Recipient { return testRecipients()[idPeer] }
	named := testRecipients()[idThird]
	named.GetContact().ProfileGivenName = proto.String("a\x00b")
	for name, c := range map[string]struct {
		frames  []*backuppb.Frame
		skipped string // as JSON
	}{
		"a recipient of a new type": {[]*backuppb.Frame{
			recipientFrame(bad, &backuppb.Recipient{}), chatFrame(bad, bad), itemFrame(bad, idPeer, sentAt), itemFrame(1, bad, sentAt),
		}, `{"no_chat": 1, "no_author": 1}`},
		"a chat with nobody":           {[]*backuppb.Frame{chatFrame(bad, 99)}, `{}`},
		"a chat id out of range":       {[]*backuppb.Frame{chatFrame(math.MaxUint64, idPeer), itemFrame(math.MaxUint64, idPeer, sentAt)}, `{"no_chat": 1}`},
		"a recipient id out of range":  {[]*backuppb.Frame{recipientFrame(math.MaxUint64, peer()), itemFrame(1, math.MaxUint64, sentAt)}, `{"no_author": 1}`},
		"a date out of range":          {[]*backuppb.Frame{itemFrame(1, idPeer, math.MaxUint64)}, `{"no_date": 1}`},
		"a chat that is not there":     {[]*backuppb.Frame{itemFrame(98, idPeer, sentAt)}, `{"no_chat": 1}`},
		"the same chat and recipient":  {[]*backuppb.Frame{recipientFrame(idPeer, peer()), chatFrame(1, idPeer)}, `{}`},
		"a name with NUL":              {[]*backuppb.Frame{recipientFrame(idThird, named)}, `{}`},
		"a group with half of its key": {[]*backuppb.Frame{recipientFrame(idBadGroup, testRecipients()[idBadGroup])}, `{}`},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			frames := append([]*backuppb.Frame{recipientFrame(idPeer, peer()), chatFrame(1, idPeer), itemFrame(1, idPeer, sentAt-1)}, c.frames...)
			r.withHistory(t, append(frames, itemFrame(1, idPeer, sentAt+1))...)
			r.await(t)
			client, conn, _ := r.connect(t)
			if err := waitHistory(client); err != nil {
				t.Fatalf("WaitHistory = %v", err)
			}
			if got := r.storedItems(t); !slices.Equal(got, []int{-1, 1}) {
				t.Errorf("items = %v, want those before and after it", got)
			}
			if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status = 'building' AND skipped = $1::jsonb`, c.skipped); n != 1 {
				t.Errorf("no batch is built that has left out %s", c.skipped)
			}
			r.receive(t, conn, "hello")
		})
	}
}

func (r *clientRig) await(t *testing.T) {
	t.Helper()
	_, _, err := r.db.AwaitHistory(context.Background(), "a", time.Now())
	must(t, err)
}

// An outage says nothing of the archive, and does not end the connection.
func TestOutageDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t, recipientFrame(idPeer, testRecipients()[idPeer]), chatFrame(1, idPeer), itemFrame(1, idPeer, sentAt))
	r.await(t)
	client, conn, _ := r.connect(t)
	repair := r.failWith(t, "XX000", "signalmeow_backup_message", "")
	if err := waitHistory(client); err == nil || errors.Is(err, ErrHistoryFailed) || errors.Is(err, ErrNoHistory) || errors.Is(err, ErrStopped) {
		t.Errorf("WaitHistory = %v, want an error that says nothing of the history", err)
	}
	r.receive(t, conn, "hello")
	repair()
	if err := waitHistory(client); err != nil {
		t.Fatalf("WaitHistory = %v", err)
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status = 'building' AND skipped = '{}'`); n != 1 || len(r.storedItems(t)) != 1 {
		t.Errorf("%d batches without anything left out, items %v", n, r.storedItems(t))
	}
}

func TestArchiveUnreadableAsAWhole(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, r *clientRig){
		"damaged": func(_ *testing.T, r *clientRig) { r.server.file[40]++ },
		"cut":     func(_ *testing.T, r *clientRig) { r.server.file = r.server.file[:len(r.server.file)-16] },
		"another key": func(t *testing.T, r *clientRig) {
			r.exec(t, `UPDATE signalmeow_device SET media_root_backup_key = $1`, make([]byte, 32))
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.withHistory(t, recipientFrame(idPeer, testRecipients()[idPeer]))
			spoil(t, r)
			r.await(t)
			r.device = r.read(t, r.device.ACI)
			client, conn, _ := r.connect(t)
			if err := waitHistory(client); !errors.Is(err, ErrHistoryFailed) {
				t.Errorf("WaitHistory = %v, want ErrHistoryFailed", err)
			}
			r.receive(t, conn, "hello")
		})
	}
}

// duringImport has the client store an archive that has the peer in it, and stops it after
// the recipients until goOn is called.
func (r *clientRig) duringImport(t *testing.T) (c *libClient, conn *deviceConn, goOn func()) {
	t.Helper()
	contact := testRecipients()[idPeer]
	aci, pni := r.peer.ACI, r.peer.PNI
	contact.GetContact().Aci, contact.GetContact().Pni = aci[:], pni[:]
	contact.GetContact().ProfileKey = bytes.Repeat([]byte{1}, libsignalgo.ProfileKeyLength)
	r.withHistory(t, recipientFrame(idPeer, contact), chatFrame(1, idPeer), itemFrame(1, idPeer, sentAt))
	r.await(t)
	c, conn, _ = r.connect(t)
	unlock := store.TestLockTable(t, r.db, "signalmeow_backup_chat")
	result := make(chan error, 1)
	go func() { result <- waitHistory(c) }()
	store.TestWaitForLockWaiter(t, r.db, "relation")
	return c, conn, func() {
		t.Helper()
		unlock()
		must(t, waitFor(t, result, "the import"))
		must(t, c.LearnContacts(context.Background(), []*backuppb.Recipient{contact}))
	}
}

func (r *clientRig) profileKeys(t *testing.T, aci uuid.UUID, first byte) int {
	return store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_recipients WHERE account_id = $1 AND aci_uuid = $2 AND profile_key = $3`,
		r.device.ACI.String(), aci.String(), bytes.Repeat([]byte{first}, libsignalgo.ProfileKeyLength))
}

func TestMessageOfAStrangerDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	envelope := r.fromPeer(t, "hello")
	_, conn, goOn := r.duringImport(t)
	conn.deliver(envelope)
	if got := waitFor(t, r.events, "the message during the import"); got != "hello" {
		t.Errorf("event = %q", got)
	}
	waitFor(t, r.server.confirmed, "the confirmation during the import")
	goOn()
}

func TestNewProfileKeyDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	must(t, r.device.RecipientStore.StoreProfileKey(t.Context(), r.peer.ACI, libsignalgo.ProfileKey(bytes.Repeat([]byte{2}, libsignalgo.ProfileKeyLength))))
	message := text("hello")
	message.GetDataMessage().ProfileKey = bytes.Repeat([]byte{3}, libsignalgo.ProfileKeyLength)
	envelope := encrypt(t, r.peer, r.device, message)
	_, conn, goOn := r.duringImport(t)
	conn.deliver(envelope)
	waitFor(t, r.events, "the message during the import")
	waitFor(t, r.server.confirmed, "the confirmation during the import")
	goOn()
	if r.profileKeys(t, r.peer.ACI, 3) != 1 {
		t.Error("the archive has overwritten the new profile key")
	}
}

func TestSendDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	introduce(t, r.device, r.peer)
	c, _, goOn := r.duringImport(t)
	type sent struct {
		Outcome
		err error
	}
	answer := make(chan sent, 1)
	go func() {
		o, err := c.Send(context.Background(), r.toPeer(), text("answer"))
		answer <- sent{o, err}
	}()
	if got := waitFor(t, answer, "the send during the import"); got.err != nil || got.Delivered != 1 {
		t.Errorf("Send = %+v", got)
	}
	goOn()
}

// What the library stores of the device meanwhile, a storage sync for one.
func TestDeviceIsStoredDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	c, _, goOn := r.duringImport(t)
	put := func(data *signalstore.DeviceData) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			done <- c.keys.Device.DoContactTxn(context.Background(), func(ctx context.Context) error {
				return c.keys.Device.DeviceStore.PutDevice(ctx, data)
			})
		}()
		must(t, waitFor(t, done, "the device to be stored"))
	}
	c.keys.Device.AccountRecord = &signalpb.AccountRecord{GivenName: "new"}
	before := c.keys.Device.DeviceData // which has the one-time key
	put(&before)
	goOn()
	stored := r.read(t, r.device.ACI)
	if stored.AccountRecord.GetGivenName() != "new" {
		t.Error("the import has overwritten what was stored meanwhile")
	}
	r.wantNoHistoryKey(t)
	put(&before) // one that was about to be stored when the import ended
	r.wantNoHistoryKey(t)
}

// Only what is not known is taken from an archive.
func TestLearnContacts(t *testing.T) {
	r := newClientRig(t)
	ctx := t.Context()
	key := func(b byte) []byte { return bytes.Repeat([]byte{b}, libsignalgo.ProfileKeyLength) }
	known, stranger, blocked := r.peer.ACI, uuid.New(), uuid.New()
	_, err := r.device.RecipientStore.LoadAndUpdateRecipient(ctx, known, uuid.Nil, func(p *types.Recipient) (bool, error) {
		p.Profile.Name, p.Profile.Key = "New", libsignalgo.ProfileKey(key(3))
		return true, nil
	})
	must(t, err)
	contact := func(aci uuid.UUID, name string) *backuppb.Recipient {
		return &backuppb.Recipient{Destination: &backuppb.Recipient_Contact{Contact: &backuppb.Contact{
			Aci: aci[:], ProfileKey: key(1), ProfileGivenName: &name, E164: proto.Uint64(10000000007), Blocked: aci != stranger, ProfileSharing: true,
		}}}
	}
	c := r.client(t)
	list := []*backuppb.Recipient{
		{}, contact(known, "Old"), contact(stranger, "Str\x00anger"), contact(blocked, "Blocked"), testRecipients()[idGroup],
		testRecipients()[idBadGroup], testRecipients()[idNumber], testRecipients()[idSelf], contact(r.device.ACI, "Me"),
	}
	own := func() int {
		return store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_recipients WHERE aci_uuid = $1 AND profile_name = ''`, r.device.ACI.String())
	}
	before := own()
	for range 2 {
		must(t, c.LearnContacts(ctx, list))
	}
	for aci, want := range map[uuid.UUID]string{
		known: "New 3 false true", stranger: "Str\ufffdanger 1 false true", blocked: "Blocked 1 true true",
	} {
		p, err := c.keys.Device.RecipientStore.LoadAndUpdateRecipient(ctx, aci, uuid.Nil, nil)
		must(t, err)
		if got := fmt.Sprint(p.Profile.Name, " ", p.Profile.Key[0], " ", p.Blocked, " ", *p.Whitelisted); got != want || p.E164 != "+10000000007" {
			t.Errorf("stored %s %s, want %s", got, p.E164, want)
		}
		if is, err := c.keys.Device.RecipientStore.IsBlocked(ctx, aci); err != nil || is != p.Blocked {
			t.Errorf("the client believes that blocked is %v, %v", is, err)
		}
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_groups WHERE account_id = $1`, r.device.ACI.String()); n != 1 {
		t.Errorf("%d groups are known, want 1", n)
	}
	if own() != before {
		t.Error("the account itself was changed")
	}
}

// A stop in the middle leaves nothing that uses the keys.
func TestStopDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t, recipientFrame(idPeer, testRecipients()[idPeer]), chatFrame(1, idPeer))
	r.await(t)
	c, _, _ := r.connect(t)
	unlock := store.TestLockTable(t, r.db, "signalmeow_backup_chat")
	result := make(chan error, 1)
	go func() { result <- waitHistory(c) }()
	store.TestWaitForLockWaiter(t, r.db, "relation")
	stopped := stopping(c)
	select {
	case <-stopped:
		t.Error("stopped while a statement of the import still ran")
	case r.answersOver <- time.Time{}: // which would be the end of its patience with calls
		t.Error("the keys of the import were not waited for")
	case <-time.After(50 * time.Millisecond):
	}
	unlock()
	must(t, waitFor(t, stopped, "the client to stop"))
	if err := waitFor(t, result, "the wait to end"); !errors.Is(err, ErrStopped) {
		t.Errorf("WaitHistory = %v, want an ErrStopped", err)
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status = 'waiting'`); n != 1 {
		t.Error("the history is not waited for any more")
	}
}
