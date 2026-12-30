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
	"slices"
	"strings"
	"testing"
	"time"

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
	send(t, answers, `{"error":"CONTINUE_WITHOUT_UPLOAD"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); !errors.Is(err, ErrNoHistory) {
		t.Errorf("no upload: %v, want ErrNoHistory", err)
	}
	result = wait(c)
	send(t, answers, `{"error":"RELINK_REQUESTED"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); err == nil || errors.Is(err, ErrNoHistory) {
		t.Errorf("relink: %v, want another error", err)
	}
}

// withHistory makes the phone offer a history without any chats.
func (r *clientRig) withHistory(t *testing.T) {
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

	info, err := proto.Marshal(&backuppb.BackupInfo{Version: signalmeow.BackupVersion, MediaRootBackupKey: media[:]})
	must(t, err)
	var zipped bytes.Buffer
	w := gzip.NewWriter(&zipped)
	_, _ = w.Write(append(binary.AppendUvarint(nil, uint64(len(info))), info...))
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
		if err := client.WaitHistory(context.Background()); err == nil || errors.Is(err, ErrNoHistory) {
			t.Errorf("WaitHistory = %v, want an error that says nothing of the history", err)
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
