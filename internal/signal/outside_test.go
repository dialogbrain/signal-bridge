package signal

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"net/http"
	"net/url"
	"testing"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// What comes from outside is checked before it is used, by the library too: a panic in one of
// its goroutines would end the process, for all accounts. These tests go through the library.

// contactList is a list of contacts as phones send it.
func contactList(t *testing.T, contacts ...*signalpb.ContactDetails) (list []byte) {
	t.Helper()
	for _, c := range contacts {
		part, err := proto.Marshal(c)
		must(t, err)
		list = append(binary.AppendUvarint(list, uint64(len(part))), part...)
		list = append(list, make([]byte, c.GetAvatar().GetLength())...)
	}
	return list
}

func contactsSync(blob *signalpb.AttachmentPointer) *signalpb.SyncMessage {
	return &signalpb.SyncMessage{Content: &signalpb.SyncMessage_Contacts_{
		Contacts: &signalpb.SyncMessage_Contacts{Blob: blob, Complete: proto.Bool(true)},
	}}
}

func TestContactsOutOfBounds(t *testing.T) {
	somebody := &signalpb.ContactDetails{Aci: proto.String(testUUID), Name: proto.String("somebody")}
	pictured := proto.Clone(somebody).(*signalpb.ContactDetails)
	pictured.Avatar = &signalpb.ContactDetails_Avatar{Length: proto.Uint32(1)}
	for name, c := range map[string]struct {
		list  []byte
		spoil func(r *clientRig, blob *signalpb.AttachmentPointer)
		known int
	}{
		"nothing wrong":           {contactList(t, somebody), func(*clientRig, *signalpb.AttachmentPointer) {}, 1},
		"a picture of no type":    {contactList(t, pictured), func(*clientRig, *signalpb.AttachmentPointer) {}, 1},
		"an unknown file server":  {contactList(t, somebody), func(_ *clientRig, blob *signalpb.AttachmentPointer) { blob.CdnNumber = proto.Uint32(4) }, 1},
		"a length out of range":   {binary.AppendUvarint(nil, 1<<63), func(*clientRig, *signalpb.AttachmentPointer) {}, 0},
		"a length beyond the end": {append(binary.AppendUvarint(nil, 1<<40), 1), func(*clientRig, *signalpb.AttachmentPointer) {}, 0},
		"a length below zero":     {append(binary.AppendUvarint(nil, 1<<63), 1), func(*clientRig, *signalpb.AttachmentPointer) {}, 0},
		"no key":                  {contactList(t, somebody), func(_ *clientRig, blob *signalpb.AttachmentPointer) { blob.Key = nil }, 0},
		"a file of ten bytes": {contactList(t, somebody), func(r *clientRig, blob *signalpb.AttachmentPointer) {
			r.server.file = make([]byte, 10)
			digest := sha256.Sum256(r.server.file)
			blob.Digest = digest[:]
		}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.server.answer = answerUploads
			client, conn, _ := r.connect(t)
			blob, err := client.Upload(context.Background(), bytes.NewReader(c.list), int64(len(c.list)))
			must(t, err)
			c.spoil(r, blob)
			conn.deliver(r.fromPhone(t, contactsSync(blob)))
			waitFor(t, r.server.confirmed, "the confirmation")
			r.receive(t, conn, "next")
			if n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_recipients WHERE contact_name = 'somebody'`); n != c.known {
				t.Errorf("%d contacts, want %d", n, c.known)
			}
		})
	}
}

// panickingGroups is a store in which the library panics while it handles a message.
type panickingGroups struct{ signalstore.GroupStore }

func (panickingGroups) StoreMasterKey(context.Context, types.GroupIdentifier, types.SerializedGroupMasterKey) error {
	panic("secret")
}

// toGroup is a message of the peer in a group.
func (r *clientRig) toGroup(t *testing.T) *signalpb.Envelope {
	t.Helper()
	message := text("hello")
	message.GetDataMessage().GroupV2 = &signalpb.GroupContextV2{MasterKey: ones(libsignalgo.GroupMasterKeyLength)}
	return encrypt(t, r.peer, r.device, message)
}

// A panic of the library counts like one of our handler.
func TestEnvelopeTheLibraryPanicsOn(t *testing.T) {
	r := newClientRig(t)
	e := r.toGroup(t)
	deliver := func() (*libClient, *deviceConn, <-chan Status, uint64) {
		client, conn, statuses := r.connect(t)
		client.keys.Device.GroupStore = panickingGroups{client.keys.Device.GroupStore}
		return client, conn, statuses, conn.deliver(e)
	}
	for range 5 {
		client, _, statuses, _ := deliver()
		r.wantEnded(t, client, statuses)
	}
	r.noneLost(t)
	_, conn, _, id := deliver()
	if got := waitFor(t, r.server.confirmed, "the confirmation"); got != id {
		t.Errorf("event %d was confirmed, want %d", got, id)
	}
	if got := waitFor(t, r.lost, "what is lost"); got.ID == "" || got.SentAt.UnixMilli() != 1735689600000 {
		t.Errorf("lost = %+v, want an id and the time", got)
	}
	r.receive(t, conn, "next")
	if logs := r.logs.String(); !bytes.Contains([]byte(logs), []byte("StoreMasterKey")) || bytes.Contains([]byte(logs), []byte("secret")) {
		t.Errorf("the log has no stack of the panic, or its value: %s", logs)
	}
}

// panickingBuffer is a store in which the library panics inside its transaction.
type panickingBuffer struct{ signalstore.EventBuffer }

func (panickingBuffer) PutBufferedEvent(context.Context, [32]byte, []byte, uint64) error {
	panic("in it")
}

// The transaction is rolled back: whoever stops the client waits for that.
func TestPanicInATransactionOfTheLibrary(t *testing.T) {
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	client, conn, statuses := r.connect(t)
	client.keys.Device.EventBuffer = panickingBuffer{client.keys.Device.EventBuffer}
	conn.deliver(e)
	r.wantEnded(t, client, statuses)
	r.wantAgain(t, []*signalpb.Envelope{e}, "hello")
}

// panickingProfiles is a store in which the library panics when it writes to somebody.
type panickingProfiles struct{ signalstore.RecipientStore }

func (panickingProfiles) LoadProfileKey(context.Context, uuid.UUID) (*libsignalgo.ProfileKey, error) {
	panic("beside it")
}

// What the library does beside the messages, here to ask for one again, costs nothing else.
func TestPanicBesideTheMessages(t *testing.T) {
	r := newClientRig(t)
	unreadable := r.fromPeer(t, "hello")
	unreadable.Content[len(unreadable.Content)-1]++
	good := r.fromPeer(t, "good")
	client, conn, _ := r.connect(t)
	r.server.waitRequest(t, "GET", "/v2/keys/") // the library's own first requests
	client.keys.Device.RecipientStore = panickingProfiles{client.keys.Device.RecipientStore}
	conn.deliver(unreadable)
	waitFor(t, r.events, "that it cannot be read")
	waitFor(t, r.server.confirmed, "the confirmation")
	waitUntil(t, "the panic is told", func() bool { return bytes.Contains([]byte(r.logs.String()), []byte("panicked")) })
	client.keys.Device.RecipientStore = client.keys.Device.RecipientStore.(panickingProfiles).RecipientStore
	conn.deliver(good)
	if got := waitFor(t, r.events, "the next message"); got != "good" {
		t.Errorf("message = %q", got)
	}
	if client.life.Err() != nil {
		t.Error("the client has ended")
	}
}

// Requests of Signal without what each has.
func TestRequestsWithoutTheirFields(t *testing.T) {
	r := newClientRig(t)
	r.store = func(events.SignalEvent) bool { return true }
	_, conn, _ := r.connect(t)
	write(conn.ws, &signalpb.WebSocketMessage{
		Type: signalpb.WebSocketMessage_REQUEST.Enum(), Request: &signalpb.WebSocketRequestMessage{},
	})
	waitFor(t, r.server.confirmed, "the confirmation")
	conn.deliver(&signalpb.Envelope{DestinationServiceId: proto.String(r.device.ACI.String())})
	waitFor(t, r.server.confirmed, "the confirmation")
	r.receive(t, conn, "next")
}

// phoneScans plays Signal's server and the phone in a pairing: message is what the phone gives
// to the new device.
func phoneScans(t *testing.T, message *signalpb.ProvisionMessage) {
	t.Helper()
	s := newServer(t)
	s.linking = func(ws *websocket.Conn) {
		request := func(id uint64, path string, m proto.Message) {
			body, _ := proto.Marshal(m)
			write(ws, &signalpb.WebSocketMessage{Type: signalpb.WebSocketMessage_REQUEST.Enum(), Request: &signalpb.WebSocketRequestMessage{
				Id: &id, Verb: proto.String(http.MethodPut), Path: &path, Body: body,
			}})
			_, _, _ = ws.Read(context.Background())
		}
		request(1, "/v1/address", &signalpb.ProvisioningAddress{Address: proto.String("address")})
		request(2, "/v1/message", <-s.scanned)
		_, _, _ = ws.Read(context.Background())
	}
	events := signalmeow.PerformProvisioning(t.Context(), noDevices{}, "the name", true)
	for event := range events {
		switch event.State {
		case signalmeow.StateProvisioningURLReceived:
			s.scanned <- provision(t, event.ProvisioningURL, message)
		case signalmeow.StateProvisioningProcessingResponse:
			event.AllowContinue()
		case signalmeow.StateProvisioningDataReceived:
			t.Error("linked")
		case signalmeow.StateProvisioningError:
			t.Log(event.Err)
			if _, open := <-events; open {
				t.Error("more after the end")
			}
			return
		}
	}
	t.Error("it has ended without an error")
}

type noDevices struct{ signalstore.DeviceStore }

// provision encrypts what a phone sends to the device that shows a code.
func provision(t *testing.T, code string, message *signalpb.ProvisionMessage) *signalpb.ProvisionEnvelope {
	t.Helper()
	u, err := url.Parse(code)
	must(t, err)
	raw, err := base64.StdEncoding.DecodeString(u.Query().Get("pub_key"))
	must(t, err)
	theirs, err := libsignalgo.DeserializePublicKey(raw)
	must(t, err)
	own, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	secret, err := own.GetPrivateKey().Agree(theirs)
	must(t, err)
	keys, err := hkdf.Key(sha256.New, secret, nil, "TextSecure Provisioning Message", 64)
	must(t, err)
	plain, err := proto.Marshal(message)
	must(t, err)
	pad := aes.BlockSize - len(plain)%aes.BlockSize
	plain = append(plain, bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, err := aes.NewCipher(keys[:32])
	must(t, err)
	body := make([]byte, 1+aes.BlockSize+len(plain)) // the IV is zero
	body[0] = 1
	cipher.NewCBCEncrypter(block, body[1:1+aes.BlockSize]).CryptBlocks(body[1+aes.BlockSize:], plain)
	mac := hmac.New(sha256.New, keys[32:])
	mac.Write(body)
	public, err := own.GetPublicKey().Serialize()
	must(t, err)
	return &signalpb.ProvisionEnvelope{PublicKey: public, Body: mac.Sum(body)}
}

// Whoever scans the code can send anything.
func TestStrangePhone(t *testing.T) {
	keys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	public, err := keys.GetPublicKey().Serialize()
	must(t, err)
	private, err := keys.GetPrivateKey().Serialize()
	must(t, err)
	whole := func() *signalpb.ProvisionMessage {
		return &signalpb.ProvisionMessage{
			AciIdentityKeyPublic: public, AciIdentityKeyPrivate: private, Aci: proto.String(testUUID),
			ProfileKey: ones(libsignalgo.ProfileKeyLength), ProvisioningCode: proto.String("code"),
		}
	}
	short, none := whole(), whole()
	short.ProfileKey = ones(5)
	none.ProvisioningCode = nil
	for name, message := range map[string]*signalpb.ProvisionMessage{
		"nothing": {}, "a short profile key": short, "no code": none,
	} {
		t.Run(name, func(t *testing.T) { phoneScans(t, message) })
	}
}
