package signal

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// checkStorable checks what every event must have, whatever it was made from.
func checkStorable(t *testing.T, list []store.Event) {
	t.Helper()
	for _, e := range list {
		if e.Kind == "" || e.DedupKey == "" || e.Data == nil {
			t.Errorf("event = %+v, want a kind, a key and data", e)
		}
		if _, err := json.Marshal(e.Data); err != nil {
			t.Errorf("a %s cannot be encoded: %v", e.Kind, err)
		}
		if ms := e.TS.UnixMilli(); !e.TS.IsZero() && ms < 0 {
			t.Errorf("the time of a %s is %d", e.Kind, ms)
		}
	}
}

func TestStrangeEvents(t *testing.T) {
	huge, odd := proto.Uint64(math.MaxUint64), []byte("not sixteen bytes")
	strange := map[string]events.SignalEvent{
		"nothing":                     nil,
		"no chat event":               (*events.ChatEvent)(nil),
		"no receipt":                  (*events.Receipt)(nil),
		"no read":                     (*events.ReadSelf)(nil),
		"no merge":                    (*events.ACIFound)(nil),
		"no error":                    (*events.DecryptionError)(nil),
		"empty chat event":            &events.ChatEvent{},
		"empty receipt":               &events.Receipt{},
		"empty read":                  &events.ReadSelf{},
		"empty merge":                 &events.ACIFound{},
		"merge of ids of no type":     &events.ACIFound{ACI: libsignalgo.ServiceID{Type: 9, UUID: uuid.New()}, PNI: libsignalgo.ServiceID{Type: 9, UUID: uuid.New()}},
		"empty error":                 &events.DecryptionError{},
		"error at the end of time":    &events.DecryptionError{Timestamp: math.MaxUint64},
		"no data message":             said((*signalpb.DataMessage)(nil)),
		"no edit":                     said((*signalpb.EditMessage)(nil)),
		"no typing":                   said((*signalpb.TypingMessage)(nil)),
		"empty data message":          said(&signalpb.DataMessage{}),
		"empty typing":                said(&signalpb.TypingMessage{}),
		"edit of nothing":             said(&signalpb.EditMessage{DataMessage: &signalpb.DataMessage{}}),
		"chat of no form":             saidBy(peerACI, "x", data(&signalpb.DataMessage{Body: proto.String("a")})),
		"chat of nobody":              saidBy(uuid.Nil.String(), uuid.Nil.String(), data(&signalpb.DataMessage{Body: proto.String("a")})),
		"text at the end of time":     said(&signalpb.DataMessage{Body: proto.String("a"), Timestamp: huge}),
		"text that is not UTF-8":      said(&signalpb.DataMessage{Body: proto.String("\xff\x00")}),
		"no attachment in the list":   said(&signalpb.DataMessage{Attachments: []*signalpb.AttachmentPointer{nil, {}}}),
		"no range in the list":        said(&signalpb.DataMessage{Body: proto.String("a"), BodyRanges: []*signalpb.BodyRange{nil, {}}}),
		"no contact in the list":      said(&signalpb.DataMessage{Contact: []*signalpb.DataMessage_Contact{nil}}),
		"nothing in a contact":        said(&signalpb.DataMessage{Contact: []*signalpb.DataMessage_Contact{{Number: []*signalpb.DataMessage_Contact_Phone{nil}, Email: []*signalpb.DataMessage_Contact_Email{nil}}}}),
		"empty sticker":               said(&signalpb.DataMessage{Sticker: &signalpb.DataMessage_Sticker{}}),
		"empty reaction":              said(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{}}),
		"empty deletion":              said(&signalpb.DataMessage{Delete: &signalpb.DataMessage_Delete{}}),
		"empty admin deletion":        said(&signalpb.DataMessage{AdminDelete: &signalpb.DataMessage_AdminDelete{}}),
		"empty quote":                 said(&signalpb.DataMessage{Body: proto.String("a"), Quote: &signalpb.DataMessage_Quote{}}),
		"empty group":                 said(&signalpb.DataMessage{GroupV2: &signalpb.GroupContextV2{}}),
		"every flag":                  said(&signalpb.DataMessage{Flags: proto.Uint32(math.MaxUint32)}),
		"mention of the wrong length": said(&signalpb.DataMessage{Body: proto.String("a"), BodyRanges: []*signalpb.BodyRange{{Start: proto.Uint32(math.MaxUint32), AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: odd}}}}),
		"quote of the wrong length":   said(&signalpb.DataMessage{Body: proto.String("a"), Quote: &signalpb.DataMessage_Quote{Id: huge, AuthorAciBinary: odd}}),
		"target of the wrong length":  said(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{TargetAuthorAciBinary: odd, TargetSentTimestamp: huge}}),
		"target that is no id":        said(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{TargetAuthorAci: proto.String("nobody")}}),
		"no read in the list":         &events.ReadSelf{Messages: []*signalpb.SyncMessage_Read{nil, {}}},
		"receipt at the end of time":  &events.Receipt{Content: &signalpb.ReceiptMessage{Timestamp: []uint64{0, math.MaxUint64}}},
	}
	for name, e := range strange {
		t.Run(name, func(t *testing.T) {
			checkStorable(t, Convert(Identity{}, e, testRef))
			checkStorable(t, Convert(testSelf, e, testRef))
		})
	}
	safetyNumberChanged(testSelf, libsignalgo.ServiceID{Type: 9}, timeOf(math.MaxUint64))
}

// What is strange in part keeps the rest.
func TestStrangePartsAreLeftOut(t *testing.T) {
	odd := []byte("not sixteen bytes")
	got := Convert(testSelf, said(&signalpb.DataMessage{
		Body: proto.String("hello"), Timestamp: proto.Uint64(math.MaxUint64),
		BodyRanges: []*signalpb.BodyRange{{AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: odd}}},
		Quote:      &signalpb.DataMessage_Quote{Id: proto.Uint64(1), AuthorAciBinary: odd, Text: proto.String("before")},
	}), testRef)
	want := message(object{
		"text": "hello", "timestamp": uint64(math.MaxUint64), "message_ref": "signal:" + peerACI + ":18446744073709551615",
		"quote": object{"author": "", "timestamp": 1, "text": "before"},
	})
	if len(got) != 1 || canonical(t, got[0].Data) != canonical(t, want) {
		t.Fatalf("events = %+v, want %s", got, canonical(t, want))
	}
	if got[0].TS.UnixMilli() != math.MaxInt64 {
		t.Errorf("time = %v, want the last there is", got[0].TS)
	}
}

func FuzzConvert(f *testing.F) {
	for _, c := range conversions {
		var kind byte
		var m proto.Message
		switch e := c.event.(type) {
		case *events.ChatEvent:
			switch content := e.Event.(type) {
			case *signalpb.DataMessage:
				m = content
			case *signalpb.EditMessage:
				kind, m = 1, content
			}
		case *events.Receipt:
			kind, m = 2, e.Content
		}
		if m == nil {
			continue
		}
		b, err := proto.Marshal(m)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(kind, b)
	}
	f.Add(byte(0), []byte{})
	f.Add(byte(0), []byte{0x38, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}) // the last time there is
	f.Add(byte(2), []byte{0x10, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Fuzz(func(t *testing.T, kind byte, b []byte) {
		var e events.SignalEvent
		var m proto.Message
		switch kind % 3 {
		case 0:
			content := &signalpb.DataMessage{}
			e, m = said(content), content
		case 1:
			content := &signalpb.EditMessage{}
			e, m = said(content), content
		case 2:
			content := &signalpb.ReceiptMessage{}
			e, m = &events.Receipt{Sender: uuid.MustParse(peerACI), Content: content}, content
		}
		if proto.Unmarshal(b, m) != nil {
			t.Skip()
		}
		first := Convert(testSelf, e, testRef)
		checkStorable(t, first)
		if second := Convert(testSelf, e, testRef); !reflect.DeepEqual(first, second) {
			t.Errorf("two answers for one event:\n%+v\n%+v", first, second)
		}
	})
}
