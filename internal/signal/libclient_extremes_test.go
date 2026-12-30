package signal

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"
)

// strangeID gives a registration id of its own choice.
type strangeID struct{ libsignalgo.IdentityKeyStore }

func (strangeID) GetLocalRegistrationID(context.Context) (uint32, error) { return math.MaxUint32, nil }

const strangeText = "a\x00b\xff\xfe"

// Everything a sender chooses, at its extremes. None of it may end the client:
// Signal would send it again to the next one, for ever.
func TestStrangeEnvelopesDoNotEndTheClient(t *testing.T) {
	type maker = func(t *testing.T, r *clientRig) *signalpb.Envelope
	usingKeys := func(ids keyIDs) maker {
		return func(t *testing.T, r *clientRig) *signalpb.Envelope {
			introduceWith(t, r.peer, r.device, ids)
			return r.fromPeer(t, "hello")
		}
	}
	changed := func(change func(e *signalpb.Envelope)) maker {
		return func(t *testing.T, r *clientRig) *signalpb.Envelope {
			e := r.fromPeer(t, "hello")
			change(e)
			return e
		}
	}
	content := func(change func(t *testing.T, r *clientRig, c *signalpb.Content)) maker {
		return func(t *testing.T, r *clientRig) *signalpb.Envelope {
			c := text("hello")
			change(t, r, c)
			return encrypt(t, r.peer, r.device, c)
		}
	}
	message := func(change func(m *signalpb.DataMessage)) maker {
		return content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) { change(c.GetDataMessage()) })
	}
	own := func(make func(t *testing.T, r *clientRig) *signalpb.SyncMessage) maker {
		return func(t *testing.T, r *clientRig) *signalpb.Envelope { return r.fromPhone(t, make(t, r)) }
	}
	group := bytes.Repeat([]byte{1}, libsignalgo.GroupMasterKeyLength)

	for name, make := range map[string]maker{
		"signed pre-key 2^31":     usingKeys(keyIDs{signed: 1 << 31, kyber: 1}),
		"signed pre-key 2^32-1":   usingKeys(keyIDs{signed: math.MaxUint32, kyber: 1}),
		"Kyber pre-key 2^31":      usingKeys(keyIDs{signed: 1, kyber: 1 << 31}),
		"one-time pre-key 2^31":   usingKeys(keyIDs{once: 1 << 31, signed: 1, kyber: 1}),
		"one-time pre-key 2^32-2": usingKeys(keyIDs{once: math.MaxUint32 - 1, signed: 1, kyber: 1}),
		"registration id 2^32-1": func(t *testing.T, r *clientRig) *signalpb.Envelope {
			r.peer.ACIIdentityStore = strangeID{r.peer.ACIIdentityStore}
			introduce(t, r.peer, r.device)
			return r.fromPeer(t, "hello")
		},

		"device 0":            changed(func(e *signalpb.Envelope) { e.SourceDeviceId = proto.Uint32(0) }),
		"device 2^31":         changed(func(e *signalpb.Envelope) { e.SourceDeviceId = proto.Uint32(1 << 31) }),
		"device 2^32-1":       changed(func(e *signalpb.Envelope) { e.SourceDeviceId = proto.Uint32(math.MaxUint32) }),
		"server time 2^63":    changed(func(e *signalpb.Envelope) { e.ServerTimestamp = proto.Uint64(1 << 63) }),
		"server time 2^64-1":  changed(func(e *signalpb.Envelope) { e.ServerTimestamp = proto.Uint64(math.MaxUint64) }),
		"client time 2^64-1":  changed(func(e *signalpb.Envelope) { e.ClientTimestamp = proto.Uint64(math.MaxUint64) }),
		"no times":            changed(func(e *signalpb.Envelope) { e.ServerTimestamp, e.ClientTimestamp = nil, nil }),
		"sender no id":        changed(func(e *signalpb.Envelope) { e.SourceServiceId = proto.String(strangeText) }),
		"sender a PNI":        changed(func(e *signalpb.Envelope) { e.SourceServiceId = proto.String("PNI:" + testUUID) }),
		"sender nobody":       changed(func(e *signalpb.Envelope) { e.SourceServiceId = proto.String(uuid.Nil.String()) }),
		"for another account": changed(func(e *signalpb.Envelope) { e.DestinationServiceId = proto.String(testUUID) }),
		"no content":          changed(func(e *signalpb.Envelope) { e.Content = nil }),
		"garbage":             changed(func(e *signalpb.Envelope) { e.Content = []byte(strangeText) }),
		"garbage in plain": changed(func(e *signalpb.Envelope) {
			e.Type, e.Content = signalpb.Envelope_PLAINTEXT_CONTENT.Enum(), []byte(strangeText+"\x80")
		}),

		"message time 2^64-1": message(func(m *signalpb.DataMessage) { m.Timestamp = proto.Uint64(math.MaxUint64) }),
		"message time 0":      message(func(m *signalpb.DataMessage) { m.Timestamp = proto.Uint64(0) }),
		"text":                message(func(m *signalpb.DataMessage) { m.Body = proto.String("a\x00b") }),
		"short profile key":   message(func(m *signalpb.DataMessage) { m.ProfileKey = []byte{1} }),
		"long profile key":    message(func(m *signalpb.DataMessage) { m.ProfileKey = ones(1000) }),
		"group revision 2^32-1": message(func(m *signalpb.DataMessage) {
			m.GroupV2 = &signalpb.GroupContextV2{MasterKey: group, Revision: proto.Uint32(math.MaxUint32), GroupChange: []byte(strangeText)}
		}),
		"short group key": message(func(m *signalpb.DataMessage) { m.GroupV2 = &signalpb.GroupContextV2{MasterKey: []byte{1}} }),
		"group call": message(func(m *signalpb.DataMessage) {
			m.GroupV2 = &signalpb.GroupContextV2{MasterKey: group}
			m.GroupCallUpdate = &signalpb.DataMessage_GroupCallUpdate{EraId: proto.String(strings.Repeat("\x00", 1000))}
		}),
		"PNI signature": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.PniSignatureMessage = &signalpb.PniSignatureMessage{Pni: ones(16), Signature: []byte(strangeText)}
		}),
		"short PNI": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.PniSignatureMessage = &signalpb.PniSignatureMessage{Pni: []byte{1}}
		}),
		"sender key garbage": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.SenderKeyDistributionMessage = []byte(strangeText)
		}),
		"sender key without an id": content(func(t *testing.T, r *clientRig, c *signalpb.Content) {
			m, err := libsignalgo.NewSenderKeyDistributionMessage(t.Context(), address(t, r.peer), uuid.Nil, r.peer.SenderKeyStore)
			must(t, err)
			c.SenderKeyDistributionMessage, err = m.Serialize()
			must(t, err)
		}),
		"retry request": content(func(t *testing.T, r *clientRig, c *signalpb.Content) {
			e := r.fromPeer(t, "another")
			m, err := libsignalgo.DecryptionErrorMessageForOriginalMessage(
				e.Content, libsignalgo.CiphertextMessageTypePreKey, math.MaxUint64, uint(r.device.DeviceID),
			)
			must(t, err)
			raw, err := m.Serialize()
			must(t, err)
			c.Content = &signalpb.Content_DecryptionErrorMessage{DecryptionErrorMessage: raw}
		}),
		"retry request garbage": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.Content = &signalpb.Content_DecryptionErrorMessage{DecryptionErrorMessage: []byte(strangeText)}
		}),
		"receipt": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.Content = &signalpb.Content_ReceiptMessage{ReceiptMessage: &signalpb.ReceiptMessage{
				Type: signalpb.ReceiptMessage_READ.Enum(), Timestamp: []uint64{0, math.MaxUint64},
			}}
		}),
		"typing": content(func(_ *testing.T, _ *clientRig, c *signalpb.Content) {
			c.Content = &signalpb.Content_TypingMessage{TypingMessage: &signalpb.TypingMessage{
				Timestamp: proto.Uint64(math.MaxUint64), GroupId: []byte{1},
			}}
		}),

		"own message to a strange number": own(func(_ *testing.T, r *clientRig) *signalpb.SyncMessage {
			m := r.sentTo(text("hello").GetDataMessage())
			m.GetSent().DestinationE164 = proto.String(strangeText)
			m.GetSent().UnidentifiedStatus = []*signalpb.SyncMessage_Sent_UnidentifiedDeliveryStatus{{
				DestinationServiceId: proto.String("PNI:" + testUUID), DestinationPniIdentityKey: []byte(strangeText),
			}}
			return m
		}),
		"new number": func(t *testing.T, r *clientRig) *signalpb.Envelope {
			keys, err := libsignalgo.GenerateIdentityKeyPair()
			must(t, err)
			pair, err := keys.Serialize()
			must(t, err)
			signed, err := signalmeow.GenerateSignedPreKey(math.MaxUint32, keys).Serialize()
			must(t, err)
			e := r.fromPhone(t, &signalpb.SyncMessage{Content: &signalpb.SyncMessage_PniChangeNumber_{
				PniChangeNumber: &signalpb.SyncMessage_PniChangeNumber{
					IdentityKeyPair: pair, SignedPreKey: signed, RegistrationId: proto.Uint32(math.MaxUint32), NewE164: proto.String(strangeText),
				},
			}})
			e.UpdatedPni = proto.String(testUUID)
			return e
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.wantHarmless(t, make(t, r))
		})
	}
}

func ones(n int) []byte { return bytes.Repeat([]byte{1}, n) }

func TestStrangeContactsDoNotEndTheClient(t *testing.T) {
	r := newClientRig(t)
	r.server.answer = answerUploads
	var list []byte
	for _, c := range []*signalpb.ContactDetails{
		{Aci: proto.String(uuid.NewString()), Name: proto.String(strangeText), Number: proto.String(strangeText)},
		{Aci: proto.String(testUUID), Name: proto.String(strings.Repeat("x", 1<<20))},
	} {
		raw, err := proto.Marshal(c)
		must(t, err)
		list = append(binary.AppendUvarint(list, uint64(len(raw))), raw...)
	}
	client, _, _ := r.connect(t)
	blob, err := client.Upload(context.Background(), bytes.NewReader(list), int64(len(list)))
	must(t, err)
	stop(t, client)
	r.wantHarmless(t, r.fromPhone(t, &signalpb.SyncMessage{Content: &signalpb.SyncMessage_Contacts_{
		Contacts: &signalpb.SyncMessage_Contacts{Blob: blob, Complete: proto.Bool(true)},
	}}))
}

// wantHarmless checks that a client gets over the envelope and handles the next.
func (r *clientRig) wantHarmless(t *testing.T, e *signalpb.Envelope) {
	t.Helper()
	other := r.stored(t, "c")
	introduce(t, other, r.device)
	client, conn, statuses := r.connect(t)
	conn.deliver(urgent(e))
	next := conn.deliver(encrypt(t, other, r.device, text("next")))
	for waitFor(t, r.events, "the next message") != "next" {
	}
	for waitFor(t, r.server.confirmed, "its confirmation") != next {
	}
	stop(t, client)
	wantClosed(t, statuses)
	if len(r.lost) != 0 {
		t.Errorf("lost: %+v", <-r.lost)
	}
}
