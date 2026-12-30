package signal

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// Nothing Signal has sent is lost because it could not be stored: the client
// ends before Signal is told that it arrived, and the next one gets it again.

// phone is the user's own phone, which can write to the device.
func (r *clientRig) phone(t *testing.T) *signalstore.Device {
	t.Helper()
	phone := *r.peer
	phone.DeviceData = r.device.DeviceData
	phone.DeviceID = 1
	phone.ACIIdentityStore = r.device.ACIIdentityStore
	introduce(t, &phone, r.device)
	return &phone
}

func (r *clientRig) fromPhone(t *testing.T, sync *signalpb.SyncMessage) *signalpb.Envelope {
	t.Helper()
	return encrypt(t, r.phone(t), r.device, signalmeow.WrapSyncMessage(sync))
}

// sentTo is what the phone tells of a message the user has sent from it.
func (r *clientRig) sentTo(message *signalpb.DataMessage) *signalpb.SyncMessage {
	return &signalpb.SyncMessage{Content: &signalpb.SyncMessage_Sent_{Sent: &signalpb.SyncMessage_Sent{
		DestinationServiceId: proto.String(r.peer.ACI.String()), Message: message,
	}}}
}

func (r *clientRig) fromPeer(t *testing.T, body string) *signalpb.Envelope {
	t.Helper()
	return encrypt(t, r.peer, r.device, text(body))
}

// wantEnded checks that the client has ended by itself without confirming
// anything, and stops it.
func (r *clientRig) wantEnded(t *testing.T, c *libClient, statuses <-chan Status) {
	t.Helper()
	wantStatus(t, statuses, NotStored)
	wantClosed(t, statuses)
	r.server.wantUnconfirmed(t)
	if _, err := c.Send(context.Background(), r.toPeer(), text("late")); !errors.Is(err, ErrStopped) {
		t.Errorf("Send = %v, want ErrStopped", err)
	}
	stop(t, c)
	r.server.wantUnconfirmed(t)
	if len(r.events) != 0 {
		t.Errorf("the handler has also got %q", <-r.events)
	}
}

// wantAgain has the envelopes sent again to a new client, which gets the events.
func (r *clientRig) wantAgain(t *testing.T, envelopes []*signalpb.Envelope, want ...string) {
	t.Helper()
	_, conn, _ := r.connect(t)
	for _, e := range envelopes {
		conn.deliver(e)
	}
	for _, w := range want {
		if got := waitFor(t, r.events, "the event again"); got != w {
			t.Errorf("event = %q, want %q", got, w)
		}
	}
	for range envelopes {
		waitFor(t, r.server.confirmed, "a confirmation")
	}
}

func TestRefusedEventIsNotConfirmed(t *testing.T) {
	for name, c := range map[string]struct {
		envelope func(t *testing.T, r *clientRig) *signalpb.Envelope
		event    string
	}{
		"somebody's": {func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.fromPeer(t, "hello") }, "hello"},
		// The library confirms these two whatever is answered.
		"the user's own": {func(t *testing.T, r *clientRig) *signalpb.Envelope {
			return r.fromPhone(t, r.sentTo(text("hello").GetDataMessage()))
		}, "hello"},
		"the user's own group call": {func(t *testing.T, r *clientRig) *signalpb.Envelope {
			message := text("").GetDataMessage()
			message.GroupV2 = &signalpb.GroupContextV2{MasterKey: bytes.Repeat([]byte{1}, libsignalgo.GroupMasterKeyLength)}
			message.GroupCallUpdate = &signalpb.DataMessage_GroupCallUpdate{EraId: proto.String("era")}
			return r.fromPhone(t, r.sentTo(message))
		}, "*events.Call"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			envelope := c.envelope(t, r)
			r.store = func(events.SignalEvent) bool { return false }
			client, conn, statuses := r.connect(t)
			conn.deliver(envelope)
			if got := waitFor(t, r.events, "the event"); got != c.event {
				t.Errorf("event = %q, want %q", got, c.event)
			}
			r.wantEnded(t, client, statuses)
			r.store = func(events.SignalEvent) bool { return true }
			r.wantAgain(t, []*signalpb.Envelope{envelope}, c.event)
		})
	}
}

func TestOrderAfterARefusedEvent(t *testing.T) {
	r := newClientRig(t)
	envelopes := []*signalpb.Envelope{r.fromPeer(t, "A"), r.fromPeer(t, "B"), r.fromPeer(t, "C")}
	refused := false
	r.store = func(events.SignalEvent) bool { // refuses only the first
		first := !refused
		refused = true
		return !first
	}
	client, conn, statuses := r.connect(t)
	for _, e := range envelopes {
		conn.deliver(e)
	}
	waitFor(t, r.events, "the first event")
	r.wantEnded(t, client, statuses)
	r.wantAgain(t, envelopes, "A", "B", "C")
}

func TestStorageFailureLosesNothing(t *testing.T) {
	profileKey := bytes.Repeat([]byte{7}, libsignalgo.ProfileKeyLength)
	const isKey = `WHEN (NEW.profile_key = decode(repeat('07', 32), 'hex'))`
	for name, c := range map[string]struct {
		breaks   func(t *testing.T, r *clientRig) (repair func())
		envelope func(t *testing.T, r *clientRig) *signalpb.Envelope
	}{
		// The library then confirms the message without having handed it on.
		"profile key of an own message": {func(t *testing.T, r *clientRig) func() {
			return r.failOn(t, "INSERT OR UPDATE", "signalmeow_recipients", isKey)
		}, func(t *testing.T, r *clientRig) *signalpb.Envelope {
			message := text("hello").GetDataMessage()
			message.ProfileKey = profileKey
			return r.fromPhone(t, r.sentTo(message))
		}},
		"group key of an own message": {func(t *testing.T, r *clientRig) func() {
			return r.failOn(t, "INSERT OR UPDATE", "signalmeow_groups", "")
		}, func(t *testing.T, r *clientRig) *signalpb.Envelope {
			message := text("hello").GetDataMessage()
			message.GroupV2 = &signalpb.GroupContextV2{MasterKey: bytes.Repeat([]byte{1}, libsignalgo.GroupMasterKeyLength)}
			return r.fromPhone(t, r.sentTo(message))
		}},
		// The library takes these two for a message that cannot be decrypted.
		"in the decryption": {func(t *testing.T, r *clientRig) func() {
			return r.failOn(t, "INSERT", "signalmeow_event_buffer", "")
		}, func(t *testing.T, r *clientRig) *signalpb.Envelope { return urgent(r.fromPeer(t, "hello")) }},
		"before the decryption": {func(t *testing.T, r *clientRig) func() {
			r.exec(t, `ALTER TABLE signalmeow_event_buffer RENAME TO gone`)
			return func() { r.exec(t, `ALTER TABLE gone RENAME TO signalmeow_event_buffer`) }
		}, func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.fromPeer(t, "hello") }},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			envelope := c.envelope(t, r)
			client, conn, statuses := r.connect(t)
			repair := c.breaks(t, r)
			conn.deliver(envelope)
			r.wantEnded(t, client, statuses)
			repair()
			r.wantAgain(t, []*signalpb.Envelope{envelope}, "hello")
		})
	}
}

func urgent(e *signalpb.Envelope) *signalpb.Envelope {
	e.Urgent = proto.Bool(true)
	return e
}

func TestContactsThatCannotBeStored(t *testing.T) {
	r := newClientRig(t)
	r.server.answer = answerUploads
	client, conn, statuses := r.connect(t)
	contact, err := proto.Marshal(&signalpb.ContactDetails{Aci: proto.String(testUUID), Name: proto.String("somebody")})
	must(t, err)
	list := append(binary.AppendUvarint(nil, uint64(len(contact))), contact...)
	blob, err := client.Upload(context.Background(), bytes.NewReader(list), int64(len(list)))
	must(t, err)
	repair := r.failOn(t, "INSERT OR UPDATE", "signalmeow_recipients", "WHEN (NEW.contact_name = 'somebody')")
	envelope := r.fromPhone(t, &signalpb.SyncMessage{Content: &signalpb.SyncMessage_Contacts_{
		Contacts: &signalpb.SyncMessage_Contacts{Blob: blob, Complete: proto.Bool(true)},
	}})
	conn.deliver(envelope)
	r.wantEnded(t, client, statuses)
	repair()
	r.wantAgain(t, []*signalpb.Envelope{envelope})
	n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_recipients WHERE contact_name = 'somebody'`)
	if n != 1 {
		t.Errorf("%d contacts, want 1", n)
	}
}

// answerUploads is answer, but takes files too.
func answerUploads(q request) (uint32, string) {
	if strings.HasPrefix(q.path, "/v4/attachments/form/upload") {
		return 200, `{"cdn":3,"key":"key","headers":{},"signedUploadLocation":"https://cdn/attachments/new"}`
	}
	return answer(q)
}

func TestWaitHistory(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	if err := c.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) {
		t.Errorf("without a key: %v, want ErrNoHistory", err)
	}
	stop(t, c)

	key := [32]byte{1}
	r.device.EphemeralBackupKey = libsignalgo.BytesToBackupKey(key[:])
	must(t, r.db.Signal().PutDevice(t.Context(), &r.device.DeviceData))
	answers := make(chan string)
	r.server.answer = func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, "/v1/devices/transfer_archive") {
			return 200, <-answers
		}
		return answer(q)
	}
	wait := func(c *libClient) <-chan error {
		result := make(chan error, 1)
		go func() { result <- c.WaitHistory(context.Background()) }()
		r.server.waitRequest(t, "GET", "/v1/devices/transfer_archive")
		return result
	}
	c, _, _ = r.connect(t)
	result := wait(c)
	stop(t, c)
	if err := waitFor(t, result, "the wait to end"); err == nil || errors.Is(err, ErrNoHistory) {
		t.Errorf("stopped: %v, want an error that says nothing of the history", err)
	}
	send(t, answers, "", "the end of the request nobody waits for")

	c, _, _ = r.connect(t) // the key is still there
	result = wait(c)
	send(t, answers, `{"error":"RELINK_REQUESTED"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); !errors.Is(err, ErrHistoryFailed) || errors.Is(err, ErrNoHistory) {
		t.Errorf("relink: %v, want ErrHistoryFailed", err)
	}
	result = wait(c)
	send(t, answers, `{"error":"CONTINUE_WITHOUT_UPLOAD"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); !errors.Is(err, ErrNoHistory) {
		t.Errorf("no upload: %v, want ErrNoHistory", err)
	}
	r.wantNoHistoryKey(t)
	if err := c.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) { // asks nobody
		t.Errorf("again: %v, want ErrNoHistory", err)
	}
}

func (r *clientRig) wantNoHistoryKey(t *testing.T) {
	t.Helper()
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_device WHERE ephemeral_backup_key IS NOT NULL`); n != 0 {
		t.Error("the one-time key is still stored")
	}
}

// The library waits for an hour, which is too long for a test.
func TestNoUploadWithinAnHour(t *testing.T) {
	if !noneComes(signalmeow.ErrTransferTimedOut) || noneComes(errTransferRefused) || noneComes(context.DeadlineExceeded) {
		t.Error("only a phone that has not uploaded in its hour sends none")
	}
}

func TestGiveUpHistory(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t)
	r.server.file[len(r.server.file)-1]++
	c, _, _ := r.connect(t)
	if err := c.WaitHistory(t.Context()); !errors.Is(err, ErrHistoryFailed) {
		t.Errorf("a damaged archive: %v, want ErrHistoryFailed", err)
	}
	must(t, c.GiveUpHistory(t.Context()))
	r.wantNoHistoryKey(t)
	if err := c.WaitHistory(t.Context()); !errors.Is(err, ErrNoHistory) {
		t.Errorf("given up: %v, want ErrNoHistory", err)
	}
}

// withHistory makes the phone offer a history of these frames.
func (r *clientRig) withHistory(t *testing.T, frames ...*backuppb.Frame) {
	t.Helper()
	once, media := [32]byte{1}, [32]byte{2}
	r.device.EphemeralBackupKey = libsignalgo.BytesToBackupKey(once[:])
	r.device.MediaRootBackupKey = libsignalgo.BytesToBackupKey(media[:])
	must(t, r.db.Signal().PutDevice(t.Context(), &r.device.DeviceData))
	id, err := r.device.EphemeralBackupKey.DeriveBackupID(r.device.ACIServiceID())
	must(t, err)
	key, err := libsignalgo.MessageBackupKeyFromBackupKeyAndID(r.device.EphemeralBackupKey, id)
	must(t, err)
	aesKey, err := key.GetAESKey()
	must(t, err)
	macKey, err := key.GetHMACKey()
	must(t, err)

	var zipped bytes.Buffer
	w := gzip.NewWriter(&zipped)
	add := func(m proto.Message) {
		part, err := proto.Marshal(m)
		must(t, err)
		_, _ = w.Write(append(binary.AppendUvarint(nil, uint64(len(part))), part...))
	}
	add(&backuppb.BackupInfo{Version: signalmeow.BackupVersion, MediaRootBackupKey: media[:]})
	for _, f := range frames {
		add(f)
	}
	must(t, w.Close())
	pad := aes.BlockSize - zipped.Len()%aes.BlockSize
	plain := append(zipped.Bytes(), bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, err := aes.NewCipher(aesKey[:])
	must(t, err)
	file := make([]byte, aes.BlockSize+len(plain)) // the IV is zero
	cipher.NewCBCEncrypter(block, file[:aes.BlockSize]).CryptBlocks(file[aes.BlockSize:], plain)
	mac := hmac.New(sha256.New, macKey[:])
	mac.Write(file)
	r.server.file = mac.Sum(slices.Clone(file))
	r.server.answer = func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, "/v1/devices/transfer_archive") {
			return 200, `{"cdn":3,"key":"history"}`
		}
		return answer(q)
	}
}

func TestHistoryImportIsRepeatedAfterAFailure(t *testing.T) {
	t.Run("of the database", func(t *testing.T) { // which ends the client
		r := newClientRig(t)
		r.withHistory(t)
		client, _, statuses := r.connect(t)
		repair := r.failOn(t, "INSERT OR UPDATE", "signalmeow_device", "")
		if err := client.WaitHistory(context.Background()); !errors.Is(err, ErrStopped) || errors.Is(err, ErrHistoryFailed) {
			t.Errorf("WaitHistory = %v, want an ErrStopped, which says nothing of the history", err)
		}
		r.wantEnded(t, client, statuses)
		repair()
		client, _, _ = r.connect(t)
		must(t, client.WaitHistory(context.Background()))
		if err := client.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) {
			t.Errorf("once it is there: %v, want ErrNoHistory", err)
		}
	})
	t.Run("of the caller's context", func(t *testing.T) { // which does not
		r := newClientRig(t)
		r.withHistory(t)
		client, _, _ := r.connect(t)
		unlock := store.TestLockTable(t, r.db, "signalmeow_device")
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() { result <- client.WaitHistory(ctx) }()
		store.TestWaitForLockWaiter(t, r.db, "relation") // the key is gone from memory by now
		cancel()
		time.Sleep(20 * time.Millisecond)
		unlock()
		if err := waitFor(t, result, "the import to end"); err == nil || errors.Is(err, ErrNoHistory) {
			t.Errorf("WaitHistory = %v, want an error that says nothing of the history", err)
		}
		must(t, client.WaitHistory(context.Background()))
	})
}

func TestHistoryThatCannotBeRead(t *testing.T) {
	chat := func(c *backuppb.Chat) *backuppb.Frame { return &backuppb.Frame{Item: &backuppb.Frame_Chat{Chat: c}} }
	for name, frame := range map[string]*backuppb.Frame{
		"a chat with nobody": chat(&backuppb.Chat{Id: 1, RecipientId: 99}),
		"an id out of range": chat(&backuppb.Chat{Id: math.MaxUint64, RecipientId: 99}),
		"a name with NUL": {Item: &backuppb.Frame_Recipient{Recipient: &backuppb.Recipient{
			Id: 1, Destination: &backuppb.Recipient_Contact{Contact: &backuppb.Contact{
				Aci: bytes.Repeat([]byte{1}, 16), ProfileGivenName: proto.String("a\x00"),
			}},
		}}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.withHistory(t, frame)
			client, conn, statuses := r.connect(t)
			if err := client.WaitHistory(context.Background()); !errors.Is(err, ErrBadHistory) {
				t.Errorf("WaitHistory = %v, want ErrBadHistory", err)
			}
			if err := client.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) {
				t.Errorf("again: %v, want ErrNoHistory", err)
			}
			r.receive(t, conn, "hello") // the account goes on
			stop(t, client)
			wantClosed(t, statuses)
			client, _, _ = r.connect(t)
			if err := client.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) {
				t.Errorf("another client: %v, want ErrNoHistory", err)
			}
		})
	}
}

const keySevens = `WHEN (NEW.profile_key = decode(repeat('07', 32), 'hex'))`

// withKey is a message of the user's own that makes the library store a profile
// key, before it hands the message on. It confirms the message even if it cannot.
func (r *clientRig) withKey(t *testing.T) *signalpb.Envelope {
	t.Helper()
	m := text("hello").GetDataMessage()
	m.ProfileKey = bytes.Repeat([]byte{7}, libsignalgo.ProfileKeyLength)
	return r.fromPhone(t, r.sentTo(m))
}

// ends has the envelope end one client after another.
func (r *clientRig) ends(t *testing.T, e *signalpb.Envelope, times int) {
	t.Helper()
	for range times {
		client, conn, statuses := r.connect(t)
		conn.deliver(e)
		wantStatus(t, statuses, NotStored)
		stop(t, client)
		r.server.wantUnconfirmed(t)
	}
}

func (r *clientRig) noneLost(t *testing.T) {
	t.Helper()
	if len(r.lost) != 0 {
		t.Errorf("lost: %+v", <-r.lost)
	}
}

func (r *clientRig) forgetEvents() {
	for len(r.events) > 0 {
		<-r.events
	}
}

// panics is a handler that panics on this message.
func panics(on string) func(events.SignalEvent) bool {
	return func(e events.SignalEvent) bool {
		if chat, ok := e.(*events.ChatEvent); ok && chat.Event.(*signalpb.DataMessage).GetBody() == on {
			panic(on)
		}
		return true
	}
}

// panicsOnReceipts is a handler that panics on every receipt.
func panicsOnReceipts(e events.SignalEvent) bool {
	if _, ok := e.(*events.Receipt); ok {
		panic("on a receipt")
	}
	return true
}

// delivered is a delivery receipt for the messages of these times.
func (r *clientRig) delivered(t *testing.T, from *signalstore.Device, times ...uint64) *signalpb.Envelope {
	t.Helper()
	return encrypt(t, from, r.device, &signalpb.Content{Content: &signalpb.Content_ReceiptMessage{
		ReceiptMessage: &signalpb.ReceiptMessage{Type: signalpb.ReceiptMessage_DELIVERY.Enum(), Timestamp: times},
	}})
}

// An envelope the handler panics on every time does not stop its account for good.
// Its loss is recorded.
func TestEnvelopeTheHandlerPanicsOn(t *testing.T) {
	for name, c := range map[string]struct {
		envelope func(t *testing.T, r *clientRig) *signalpb.Envelope
		handler  func(events.SignalEvent) bool
	}{
		"a message": {
			func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.fromPeer(t, "hello") }, panics("hello"),
		},
		"somebody's delivery receipt": {func(t *testing.T, r *clientRig) *signalpb.Envelope {
			return r.delivered(t, r.peer, 1735689600000, math.MaxUint64)
		}, panicsOnReceipts},
		"Signal's own delivery receipt": {func(_ *testing.T, r *clientRig) *signalpb.Envelope {
			return &signalpb.Envelope{
				Type:            signalpb.Envelope_SERVER_DELIVERY_RECEIPT.Enum(),
				SourceServiceId: proto.String(r.peer.ACI.String()), ClientTimestamp: proto.Uint64(1735689600000),
			}
		}, panicsOnReceipts},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			e := c.envelope(t, r)
			r.store = c.handler
			r.ends(t, e, 5)
			r.noneLost(t)

			r.storeLost = false // the loss cannot be recorded: nothing is given up
			r.ends(t, e, 2)
			for range 2 {
				waitFor(t, r.lost, "the only try to record it")
			}
			r.noneLost(t)
			r.storeLost = true

			r.forgetEvents()
			client, conn, statuses := r.connect(t)
			id := conn.deliver(e)
			if got := waitFor(t, r.server.confirmed, "the confirmation"); got != id {
				t.Errorf("event %d was confirmed, want %d", got, id)
			}
			if got := waitFor(t, r.lost, "what is lost"); got.ID == "" || !got.SentAt.Equal(time.UnixMilli(1735689600000)) {
				t.Errorf("lost = %+v, want an id and the time", got)
			}
			r.forgetEvents()
			r.receive(t, conn, "next")
			stop(t, client)
			wantClosed(t, statuses)
			r.noneLost(t)
		})
	}
}

func TestDeliveryReceiptsAreCountedApart(t *testing.T) {
	r := newClientRig(t)
	r.store = panicsOnReceipts
	other := r.stored(t, "c")
	introduce(t, other, r.device)
	r.ends(t, r.delivered(t, r.peer, 1000, 2000), 5)
	r.ends(t, r.delivered(t, r.peer, 1000, 3000), 1)
	r.ends(t, r.delivered(t, other, 1000, 2000), 1)
	r.noneLost(t)
}

// failWith is failOn with an error of this SQLSTATE.
func (r *clientRig) failWith(t *testing.T, code, table, condition string) (repair func()) {
	t.Helper()
	r.exec(t, `CREATE OR REPLACE FUNCTION fail_with() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'made to fail' USING ERRCODE = '`+code+`'; END $$`)
	r.exec(t, `CREATE TRIGGER fail_with BEFORE INSERT OR UPDATE ON `+table+` FOR EACH ROW `+condition+` EXECUTE FUNCTION fail_with()`)
	return func() {
		t.Helper()
		r.exec(t, `DROP TRIGGER fail_with ON `+table)
	}
}

// intake makes the handler store the messages in the outbox, and the losses too.
// It tries for a moment only.
func (r *clientRig) intake(t *testing.T) {
	t.Helper()
	add := func(limit time.Duration, key string, data map[string]any) bool {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		_, err := r.db.Append(ctx, store.Event{AccountID: "a", Kind: "message", DedupKey: key, Data: data})
		return err == nil
	}
	r.store = func(e events.SignalEvent) bool {
		chat, ok := e.(*events.ChatEvent)
		if !ok {
			return true
		}
		return add(30*time.Millisecond, "message", map[string]any{"text": chat.Event.(*signalpb.DataMessage).GetBody()})
	}
	r.recordLost = func(e LostEnvelope) bool { return add(patience, "lost:"+e.ID, map[string]any{"lost": true}) }
}

func (r *clientRig) wantOutbox(t *testing.T, messages, losses int) {
	t.Helper()
	m := store.TestCount(t, r.db, `SELECT count(*) FROM outbox WHERE dedup_key = 'message'`)
	l := store.TestCount(t, r.db, `SELECT count(*) FROM outbox WHERE dedup_key LIKE 'lost:%'`)
	if m != messages || l != losses {
		t.Errorf("%d messages and %d losses stored, want %d and %d", m, l, messages, losses)
	}
}

// Whatever the database fails with, and for however long: what comes meanwhile is
// only late.
func TestOutageLosesNothing(t *testing.T) {
	type outage struct {
		envelope func(t *testing.T, r *clientRig) *signalpb.Envelope
		breaks   func(t *testing.T, r *clientRig) (repair func())
	}
	message := func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.fromPeer(t, "hello") }
	outages := map[string]outage{
		"the outbox is locked": {message, func(t *testing.T, r *clientRig) func() { return store.TestLockTable(t, r.db, "outbox") }},
		"the disk is full, for the outbox": {message, func(t *testing.T, r *clientRig) func() {
			return r.failWith(t, "53100", "outbox", "")
		}},
	}
	for name, code := range map[string]string{
		"disk full": "53100", "quota or internal error": "XX000", "damaged data": "XX001",
		"not supported": "0A000", "no such table": "42P01",
	} {
		outages[name+", for the library"] = outage{
			func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.withKey(t) },
			func(t *testing.T, r *clientRig) func() {
				return r.failWith(t, code, "signalmeow_recipients", keySevens)
			},
		}
	}
	for name, c := range outages {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.intake(t)
			e := c.envelope(t, r)
			repair := c.breaks(t, r)
			r.ends(t, e, 11)

			// It is over just after the message was refused once more.
			client, conn, statuses := r.connect(t)
			repaired := make(chan struct{})
			time.AfterFunc(100*time.Millisecond, func() {
				repair()
				close(repaired)
			})
			conn.deliver(e)
			wantStatus(t, statuses, NotStored)
			stop(t, client)
			r.server.wantUnconfirmed(t)
			waitFor(t, repaired, "the end of the outage")
			r.wantOutbox(t, 0, 0)

			_, conn, _ = r.connect(t)
			id := conn.deliver(e)
			if got := waitFor(t, r.server.confirmed, "the confirmation"); got != id {
				t.Errorf("event %d was confirmed, want %d", got, id)
			}
			r.wantOutbox(t, 1, 0)
		})
	}
}

// Such an envelope never reaches the library's buffer of events.
func TestRefusedEventOfAnUnreadableEnvelope(t *testing.T) {
	r := newClientRig(t)
	r.store = func(events.SignalEvent) bool { return false }
	e := urgent(r.fromPeer(t, "hello"))
	e.Content = []byte("garbage")
	r.ends(t, e, 8)
	r.noneLost(t)
}

func TestLossNamesTheRightEnvelope(t *testing.T) {
	r := newClientRig(t)
	unreadable := func(sent uint64) *signalpb.Envelope {
		e := urgent(r.fromPeer(t, "hello"))
		e.Content, e.ClientTimestamp = []byte("garbage"), proto.Uint64(sent)
		return e
	}
	first, second := unreadable(1000), unreadable(2000)
	good := r.fromPeer(t, "good")
	r.store = func(e events.SignalEvent) bool {
		if failed, ok := e.(*events.DecryptionError); ok && failed.Timestamp == 2000 {
			panic("on the second")
		}
		return true
	}
	for i := range 6 {
		client, conn, statuses := r.connect(t)
		conn.deliver(first)
		conn.deliver(good)
		conn.deliver(second)
		if i < 5 {
			wantStatus(t, statuses, NotStored)
		} else if got := waitFor(t, r.lost, "what is lost"); !got.SentAt.Equal(time.UnixMilli(2000)) {
			t.Errorf("lost = %+v, want the second", got)
		}
		stop(t, client)
	}
}

func TestCountStartsAgainAfterASuccess(t *testing.T) {
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	r.store = panics("hello")
	r.ends(t, e, 5)
	r.store = func(events.SignalEvent) bool { return true }
	r.forgetEvents()
	r.wantAgain(t, []*signalpb.Envelope{e}, "hello")
	r.noneLost(t)
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM envelope_failures`); n != 0 {
		t.Errorf("%d envelopes counted, want none", n)
	}
}

// What fails outside an envelope says nothing about the next thing that fails.
func TestManyFailuresDoNotSpoilAHistory(t *testing.T) {
	r := newClientRig(t)
	repair := r.failWith(t, "XX000", "signalmeow_recipients", "")
	for range 100 {
		c := r.client(t)
		if _, err := c.Contact(context.Background(), uuid.New()); err == nil {
			t.Fatal("no error")
		}
		if c.life.Err() == nil {
			t.Fatal("the client goes on")
		}
		stop(t, c)
	}
	repair()
	r.withHistory(t)
	repair = r.failWith(t, "XX000", "signalmeow_device", "")
	client, _, statuses := r.connect(t)
	if err := client.WaitHistory(context.Background()); err == nil || errors.Is(err, ErrBadHistory) || errors.Is(err, ErrNoHistory) {
		t.Errorf("WaitHistory = %v, want an error that says nothing of the history", err)
	}
	wantStatus(t, statuses, NotStored)
	stop(t, client)
	repair()
	client, _, _ = r.connect(t)
	must(t, client.WaitHistory(context.Background()))
	r.noneLost(t)
}

// From the phone's encrypted archive, through the library and its tables, to our events.
func TestArchiveOfThePhoneIsRead(t *testing.T) {
	r := newClientRig(t)
	item := func(ms uint64, author uint64) *backuppb.ChatItem {
		return changed(saying("hello"), func(i *backuppb.ChatItem) { i.ChatId, i.AuthorId, i.DateSent = 1, author, ms })
	}
	var frames []*backuppb.Frame
	for id, recipient := range testRecipients() {
		recipient.Id = id
		frames = append(frames, &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: recipient}})
	}
	frames = append(frames, &backuppb.Frame{Item: &backuppb.Frame_Chat{Chat: &backuppb.Chat{Id: 1, RecipientId: idPeer}}})
	call := item(sentAt+1, idPeer)
	call.Item = &backuppb.ChatItem_UpdateMessage{UpdateMessage: &backuppb.ChatUpdateMessage{}}
	for _, i := range []*backuppb.ChatItem{item(sentAt, idSelf), item(sentAt, idPeer), call, item(sentAt-1, idPeer)} {
		frames = append(frames, &backuppb.Frame{Item: &backuppb.Frame_ChatItem{ChatItem: i}})
	}
	r.withHistory(t, frames...)
	ctx := t.Context()
	must(t, r.db.AwaitHistory(ctx, "a"))
	client, _, _ := r.connect(t)
	must(t, client.WaitHistory(ctx))
	r.wantNoHistoryKey(t)
	must(t, r.db.HistoryArrived(ctx, "a"))
	b, err := r.db.OpenHistoryBuild(ctx, "a")
	must(t, err)
	chats, err := b.Chats(ctx)
	must(t, err)
	if len(chats) != 1 {
		t.Fatalf("%d chats, want 1", len(chats))
	}
	items, err := b.Items(ctx, chats[0], 10)
	must(t, err)
	self, err := r.db.Self(ctx, "a")
	must(t, err)
	reader := NewHistoryReader(self, b.Recipient, testRefs(t).HistoryRef, time.UnixMilli(sentAt))
	list, skipped, err := reader.Events(ctx, chats[0].GetRecipientId(), items)
	must(t, err)
	var got []string
	for _, e := range list {
		got = append(got, e.Data["message_ref"].(string))
	}
	want := []string{
		"signal:" + peerACI + ":1735689600122", "signal:" + r.device.ACI.String() + ":1735689600123", "signal:" + peerACI + ":1735689600123",
	}
	if !slices.Equal(got, want) || len(skipped) != 0 { // the library has stored no call
		t.Errorf("messages = %q, skipped = %v, want %q", got, skipped, want)
	}
	for _, private := range []string{"Ada", "hello", "0000001", "The group", peerACI} {
		if strings.Contains(r.logs.String(), private) {
			t.Errorf("the log has %q: %s", private, r.logs)
		}
	}
}

func TestTwoImportsAtOnce(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t)
	c, _, _ := r.connect(t)
	c.imports <- struct{}{}
	c.imports <- struct{}{} // two others
	result := make(chan error, 1)
	go func() { result <- c.WaitHistory(context.Background()) }()
	r.server.waitRequest(t, "GET", "/v1/devices/transfer_archive")
	select {
	case err := <-result:
		t.Errorf("WaitHistory = %v, want it to wait for one of the others", err)
	case <-time.After(20 * time.Millisecond):
	}
	<-c.imports
	must(t, waitFor(t, result, "the import"))
	if len(c.imports) != 1 {
		t.Errorf("%d imports are noted, want the other one", len(c.imports))
	}
}

// While the library stores an archive, which can take a minute. Somebody it has not looked
// up before in this connection does have to wait for that.
func TestLiveMessageDuringAnImport(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t, &backuppb.Frame{Item: &backuppb.Frame_Recipient{Recipient: testRecipients()[idSelf]}})
	first, second := r.fromPeer(t, "first"), r.fromPeer(t, "second")
	client, conn, _ := r.connect(t)
	conn.deliver(first)
	waitFor(t, r.events, "the first message")
	unlock := store.TestLockTable(t, r.db, "signalmeow_backup_recipient")
	result := make(chan error, 1)
	go func() { result <- client.WaitHistory(context.Background()) }()
	store.TestWaitForLockWaiter(t, r.db, "relation")
	conn.deliver(second)
	if got := waitFor(t, r.events, "a message during the import"); got != "second" {
		t.Errorf("event = %q, want second", got)
	}
	unlock()
	must(t, waitFor(t, result, "the import"))
}
