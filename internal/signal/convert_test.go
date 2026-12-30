package signal

import (
	"bytes"
	"encoding/json"
	"maps"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	selfACI  = "aaaaaaaa-0000-4000-8000-000000000001"
	selfPNI  = "aaaaaaaa-0000-4000-8000-000000000002"
	peerACI  = "bbbbbbbb-0000-4000-8000-000000000001"
	peerPNI  = "bbbbbbbb-0000-4000-8000-000000000002"
	thirdACI = "cccccccc-0000-4000-8000-000000000001"

	peerChat  = "signal:u:" + peerACI
	groupChat = "signal:g:" + testGroupID

	sentAt = 1735689600123
)

var testSelf = Identity{ACI: uuid.MustParse(selfACI), PNI: uuid.MustParse(selfPNI)}

func testRef(p *signalpb.AttachmentPointer) string {
	if p.GetCdnKey() == "" {
		return ""
	}
	return "ref-" + p.GetCdnKey()
}

// testRefOf is testRef for the files of one account only.
func testRefOf(aci uuid.UUID) func(uuid.UUID, *signalpb.AttachmentPointer) string {
	return func(of uuid.UUID, p *signalpb.AttachmentPointer) string {
		if of != aci {
			return "of another account"
		}
		return testRef(p)
	}
}

type object = map[string]any

// wantEvent is an event as it is stored. ms is noTime when the event has no time of
// its own.
type wantEvent struct {
	kind, key string
	ms        int64
	data      object
}

const noTime = -1

func author(aci, pni string) object {
	name := aci
	if name == "" {
		name = "PNI:" + pni
	}
	return object{"author": name, "author_aci": aci, "author_pni": pni, "author_number": ""}
}

func with(base object, more object) object {
	base = maps.Clone(base)
	maps.Copy(base, more)
	return base
}

// message is the whole data of an incoming "message", with what is not as usual.
func message(more object) object {
	return with(with(author(peerACI, ""), object{
		"chat": peerChat, "message_ref": "signal:" + peerACI + ":1735689600123", "from_me": false,
		"timestamp": sentAt, "kind": "text", "text": "", "mentions": []any{}, "quote": nil,
		"attachments": []any{}, "expire_timer": 0,
	}), more)
}

func peerKey(kind string) string { return kind + ":" + peerChat + ":" + peerACI + ":1735689600123" }

// said is what the library hands on when somebody has sent the account this.
func said(content signalpb.ChatEventContent) *events.ChatEvent {
	return saidBy(peerACI, peerACI, content)
}

func saidBy(sender, chat string, content signalpb.ChatEventContent) *events.ChatEvent {
	return &events.ChatEvent{Info: events.MessageInfo{Sender: uuid.MustParse(sender), ChatID: chat}, Event: content}
}

func inGroup(content signalpb.ChatEventContent) *events.ChatEvent {
	e := saidBy(peerACI, testGroupID, content)
	e.Info.GroupRevision = 7
	return e
}

func data(m *signalpb.DataMessage) *signalpb.DataMessage {
	m.Timestamp = proto.Uint64(sentAt)
	return m
}

func raw(aci string) []byte {
	id := uuid.MustParse(aci)
	return id[:]
}

func file(key, mime string, more *signalpb.AttachmentPointer) *signalpb.AttachmentPointer {
	p := &signalpb.AttachmentPointer{ContentType: &mime}
	if key != "" {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnKey{CdnKey: key}
	}
	proto.Merge(p, more)
	return p
}

func attachment(more object) object {
	return with(object{
		"ref": "", "mime": "", "filename": "", "size": 0, "voice": false, "width": 0, "height": 0, "available": false,
	}, more)
}

// unknownField is a field no version of the library knows yet.
func unknownField() *signalpb.DataMessage {
	m := data(&signalpb.DataMessage{})
	m.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	return m
}

type conversion struct {
	event events.SignalEvent
	want  []wantEvent
}

func one(kind, key string, ms int64, data object) []wantEvent {
	return []wantEvent{{kind, key, ms, data}}
}

// aMessage is the one event of an incoming message.
func aMessage(more object) []wantEvent {
	return one("message", peerKey("message"), sentAt, message(more))
}

func unsupported(m *signalpb.DataMessage, field string) conversion {
	return conversion{said(data(m)), aMessage(object{"kind": "unsupported", "unsupported_type": field})}
}

// conversions has nothing in it that may appear in a log.
var conversions = map[string]conversion{
	"text": {
		said(data(&signalpb.DataMessage{Body: proto.String("hello"), ExpireTimer: proto.Uint32(60)})),
		aMessage(object{"text": "hello", "expire_timer": 60}),
	},
	"own message from the phone": {
		saidBy(selfACI, peerACI, data(&signalpb.DataMessage{Body: proto.String("hello")})),
		one("message", "message:"+peerChat+":"+selfACI+":1735689600123", sentAt, message(with(author(selfACI, selfPNI), object{
			"from_me": true, "message_ref": "signal:" + selfACI + ":1735689600123", "text": "hello",
		}))),
	},
	"own message to a number without an ACI": {
		saidBy(selfACI, "PNI:"+peerPNI, data(&signalpb.DataMessage{Body: proto.String("hello")})),
		one("message", "message:signal:u:PNI:"+peerPNI+":"+selfACI+":1735689600123", sentAt,
			message(with(author(selfACI, selfPNI), object{
				"chat": "signal:u:PNI:" + peerPNI, "from_me": true,
				"message_ref": "signal:" + selfACI + ":1735689600123", "text": "hello",
			}))),
	},
	"group message": {
		inGroup(data(&signalpb.DataMessage{Body: proto.String("hello")})),
		one("message", "message:"+groupChat+":"+peerACI+":1735689600123", sentAt,
			message(object{"chat": groupChat, "text": "hello"})),
	},
	"own message to a group": {
		func() *events.ChatEvent {
			e := inGroup(data(&signalpb.DataMessage{Body: proto.String("hello")}))
			e.Info.Sender = uuid.MustParse(selfACI)
			return e
		}(),
		one("message", "message:"+groupChat+":"+selfACI+":1735689600123", sentAt, message(with(author(selfACI, selfPNI), object{
			"chat": groupChat, "from_me": true, "message_ref": "signal:" + selfACI + ":1735689600123", "text": "hello",
		}))),
	},
	"message to oneself": {
		saidBy(selfACI, selfACI, data(&signalpb.DataMessage{Body: proto.String("hello")})),
		one("message", "message:signal:u:"+selfACI+":"+selfACI+":1735689600123", sentAt, message(with(author(selfACI, selfPNI), object{
			"chat": "signal:u:" + selfACI, "from_me": true, "message_ref": "signal:" + selfACI + ":1735689600123", "text": "hello",
		}))),
	},
	"author known by PNI only": {
		saidBy(peerPNI, "PNI:"+peerPNI, data(&signalpb.DataMessage{Body: proto.String("hello")})),
		one("message", "message:signal:u:PNI:"+peerPNI+":PNI:"+peerPNI+":1735689600123", sentAt,
			message(with(author("", peerPNI), object{
				"chat": "signal:u:PNI:" + peerPNI, "message_ref": "signal:PNI:" + peerPNI + ":1735689600123", "text": "hello",
			}))),
	},
	"quote": {
		said(data(&signalpb.DataMessage{Body: proto.String("yes"), Quote: &signalpb.DataMessage_Quote{
			Id: proto.Uint64(1735689600001), AuthorAci: proto.String(selfACI), Text: proto.String("coming?"),
		}})),
		aMessage(object{"text": "yes", "quote": object{"author": selfACI, "timestamp": 1735689600001, "text": "coming?"}}),
	},
	"quote with a binary author": {
		said(data(&signalpb.DataMessage{Body: proto.String("yes"), Quote: &signalpb.DataMessage_Quote{
			Id: proto.Uint64(1735689600001), AuthorAciBinary: raw(thirdACI),
		}})),
		aMessage(object{"text": "yes", "quote": object{"author": thirdACI, "timestamp": 1735689600001, "text": ""}}),
	},
	"mention": { // in UTF-16 units: the smile counts twice
		said(data(&signalpb.DataMessage{Body: proto.String("😀 \uFFFC and \uFFFC"), BodyRanges: []*signalpb.BodyRange{
			{Start: proto.Uint32(3), Length: proto.Uint32(1), AssociatedValue: &signalpb.BodyRange_MentionAci{MentionAci: thirdACI}},
			{Start: proto.Uint32(0), Length: proto.Uint32(2), AssociatedValue: &signalpb.BodyRange_Style_{Style: signalpb.BodyRange_BOLD}},
			{Start: proto.Uint32(9), Length: proto.Uint32(1), AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: raw(selfACI)}},
		}})),
		aMessage(object{"text": "😀 \uFFFC and \uFFFC", "mentions": []any{
			object{"aci": thirdACI, "start": 3, "length": 1}, object{"aci": selfACI, "start": 9, "length": 1},
		}}),
	},
	"three attachments": {
		said(data(&signalpb.DataMessage{Body: proto.String("see these"), Attachments: []*signalpb.AttachmentPointer{
			file("1", "image/jpeg", &signalpb.AttachmentPointer{Size: proto.Uint32(1000), Width: proto.Uint32(640), Height: proto.Uint32(480)}),
			file("2", "application/pdf", &signalpb.AttachmentPointer{Size: proto.Uint32(2000), FileName: proto.String("offer.pdf")}),
			file("", "image/png", nil),
		}})),
		aMessage(object{"kind": "media", "text": "see these", "attachments": []any{
			attachment(object{"ref": "ref-1", "mime": "image/jpeg", "size": 1000, "width": 640, "height": 480, "available": true}),
			attachment(object{"ref": "ref-2", "mime": "application/pdf", "size": 2000, "filename": "offer.pdf", "available": true}),
			attachment(object{"mime": "image/png"}),
		}}),
	},
	"voice": {
		said(data(&signalpb.DataMessage{Attachments: []*signalpb.AttachmentPointer{
			file("1", "audio/aac", &signalpb.AttachmentPointer{Flags: proto.Uint32(uint32(signalpb.AttachmentPointer_VOICE_MESSAGE))}),
		}})),
		aMessage(object{"kind": "media", "attachments": []any{
			attachment(object{"ref": "ref-1", "mime": "audio/aac", "voice": true, "available": true}),
		}}),
	},
	"long text": {
		said(data(&signalpb.DataMessage{Body: proto.String("the beginning"), Attachments: []*signalpb.AttachmentPointer{
			file("1", "text/x-signal-plain", &signalpb.AttachmentPointer{Size: proto.Uint32(9000)}),
		}})),
		aMessage(object{"text": "the beginning", "attachments": []any{
			attachment(object{"ref": "ref-1", "mime": "text/x-signal-plain", "size": 9000, "available": true, "long_text": true}),
		}}),
	},
	"sticker": {
		said(data(&signalpb.DataMessage{Sticker: &signalpb.DataMessage_Sticker{
			Data: file("1", "image/webp", &signalpb.AttachmentPointer{Width: proto.Uint32(512), Height: proto.Uint32(512)}),
		}})),
		aMessage(object{"kind": "sticker", "attachments": []any{
			attachment(object{"ref": "ref-1", "mime": "image/webp", "width": 512, "height": 512, "available": true}),
		}}),
	},
	"contacts": {
		said(data(&signalpb.DataMessage{Contact: []*signalpb.DataMessage_Contact{
			{
				Name: &signalpb.DataMessage_Contact_Name{
					Prefix: proto.String("Dr."), GivenName: proto.String("Ada"), MiddleName: proto.String("B."),
					FamilyName: proto.String("Example"), Suffix: proto.String("Jr."), Nickname: proto.String("Addy"),
				},
				Organization: proto.String("Example Ltd"),
				Number:       []*signalpb.DataMessage_Contact_Phone{{Value: proto.String("+1 000 000-0003")}, {Value: proto.String("12")}},
				Email:        []*signalpb.DataMessage_Contact_Email{{Value: proto.String("ada@example.com")}},
				Avatar:       &signalpb.DataMessage_Contact_Avatar{Avatar: file("1", "image/jpeg", nil)},
			},
			{Name: &signalpb.DataMessage_Contact_Name{Nickname: proto.String("Addy")}, Organization: proto.String("Example Ltd")},
			{Name: &signalpb.DataMessage_Contact_Name{GivenName: proto.String(" ")}, Organization: proto.String("Example Ltd")},
			{},
		}})),
		aMessage(object{"kind": "contact", "contacts": []any{
			object{"name": "Dr. Ada B. Example Jr.", "numbers": []any{"+1 000 000-0003", "12"}, "emails": []any{"ada@example.com"}},
			object{"name": "Addy", "numbers": []any{}, "emails": []any{}},
			object{"name": "Example Ltd", "numbers": []any{}, "emails": []any{}},
			object{"name": "", "numbers": []any{}, "emails": []any{}},
		}}),
	},
	"view-once": {
		said(data(&signalpb.DataMessage{IsViewOnce: proto.Bool(true), Attachments: []*signalpb.AttachmentPointer{file("1", "image/jpeg", nil)}})),
		aMessage(object{"kind": "view_once"}),
	},
	"payment":               unsupported(&signalpb.DataMessage{Payment: &signalpb.DataMessage_Payment{}}, "payment"),
	"gift badge":            unsupported(&signalpb.DataMessage{GiftBadge: &signalpb.DataMessage_GiftBadge{}}, "giftBadge"),
	"poll":                  unsupported(&signalpb.DataMessage{PollCreate: &signalpb.DataMessage_PollCreate{Question: proto.String("where to?")}}, "pollCreate"),
	"story reply, no text":  unsupported(&signalpb.DataMessage{StoryContext: &signalpb.DataMessage_StoryContext{}}, "storyContext"),
	"link preview alone":    unsupported(&signalpb.DataMessage{Preview: []*signalpb.Preview{{Title: proto.String("a title")}}}, "preview"),
	"needs a newer version": unsupported(&signalpb.DataMessage{RequiredProtocolVersion: proto.Uint32(1000)}, "requiredProtocolVersion"),
	"unknown flag":          unsupported(&signalpb.DataMessage{Flags: proto.Uint32(1 << 20)}, "flags"),
	"a field nobody knows":  unsupported(unknownField(), "field_99"),
	"reaction to a story":   unsupported(&signalpb.DataMessage{StoryContext: &signalpb.DataMessage_StoryContext{}, Reaction: &signalpb.DataMessage_Reaction{}}, "storyContext"),
	"story reply with a text": {
		said(data(&signalpb.DataMessage{Body: proto.String("nice"), StoryContext: &signalpb.DataMessage_StoryContext{}})),
		aMessage(object{"text": "nice", "story_reply": true}),
	},
	"text with a payment": {
		said(data(&signalpb.DataMessage{Body: proto.String("hello"), Payment: &signalpb.DataMessage_Payment{}})),
		aMessage(object{"text": "hello", "unsupported_type": "payment"}),
	},
	"text with a poll": {
		said(data(&signalpb.DataMessage{Body: proto.String("hello"), PollCreate: &signalpb.DataMessage_PollCreate{}})),
		aMessage(object{"text": "hello", "unsupported_type": "pollCreate"}),
	},
	"text with a pin": {
		said(data(&signalpb.DataMessage{Body: proto.String("hello"), PinMessage: &signalpb.DataMessage_PinMessage{}})),
		aMessage(object{"text": "hello", "unsupported_type": "pinMessage"}),
	},
	"text with a link preview": { // which every client adds to a link
		said(data(&signalpb.DataMessage{Body: proto.String("hello"), Preview: []*signalpb.Preview{{}}})),
		aMessage(object{"text": "hello"}),
	},
	"reaction added": {
		said(data(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{
			Emoji: proto.String("👍"), TargetAuthorAci: proto.String(selfACI), TargetSentTimestamp: proto.Uint64(1735689600001),
		}})),
		one("reaction", peerKey("reaction"), sentAt, with(author(peerACI, ""), object{
			"chat": peerChat, "target_author": selfACI, "target_timestamp": 1735689600001, "emoji": "👍", "removed": false, "timestamp": sentAt,
		})),
	},
	"reaction removed": {
		said(data(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{
			Emoji: proto.String("👍"), Remove: proto.Bool(true), TargetAuthorAciBinary: raw(selfACI), TargetSentTimestamp: proto.Uint64(1735689600001),
		}})),
		one("reaction", peerKey("reaction"), sentAt, with(author(peerACI, ""), object{
			"chat": peerChat, "target_author": selfACI, "target_timestamp": 1735689600001, "emoji": "👍", "removed": true, "timestamp": sentAt,
		})),
	},
	"deletion": {
		said(data(&signalpb.DataMessage{Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: proto.Uint64(1735689600001)}})),
		one("delete", peerKey("delete"), sentAt, with(author(peerACI, ""), object{
			"chat": peerChat, "target_author": peerACI, "target_timestamp": 1735689600001, "by_admin": false,
		})),
	},
	"deletion by an admin": {
		inGroup(data(&signalpb.DataMessage{AdminDelete: &signalpb.DataMessage_AdminDelete{
			TargetAuthorAciBinary: raw(thirdACI), TargetSentTimestamp: proto.Uint64(1735689600001),
		}})),
		one("delete", "delete:"+groupChat+":"+peerACI+":1735689600123", sentAt, with(author(peerACI, ""), object{
			"chat": groupChat, "target_author": thirdACI, "target_timestamp": 1735689600001, "by_admin": true,
		})),
	},
	"edit": {
		said(&signalpb.EditMessage{
			TargetSentTimestamp: proto.Uint64(1735689600001),
			DataMessage: data(&signalpb.DataMessage{
				Body: proto.String("\uFFFC, better"), ExpireTimer: proto.Uint32(60),
				BodyRanges: []*signalpb.BodyRange{{Length: proto.Uint32(1), AssociatedValue: &signalpb.BodyRange_MentionAci{MentionAci: thirdACI}}},
			}),
		}),
		one("edit", peerKey("edit"), sentAt, with(author(peerACI, ""), object{
			"chat": peerChat, "target_timestamp": 1735689600001, "timestamp": sentAt, "text": "\uFFFC, better",
			"mentions": []any{object{"aci": thirdACI, "start": 0, "length": 1}}, "expire_timer": 60,
		})),
	},
	"second edit": { // its target is the time of the first
		said(&signalpb.EditMessage{
			TargetSentTimestamp: proto.Uint64(sentAt),
			DataMessage:         &signalpb.DataMessage{Body: proto.String("best"), Timestamp: proto.Uint64(sentAt + 1)},
		}),
		one("edit", "edit:"+peerChat+":"+peerACI+":1735689600124", sentAt+1, with(author(peerACI, ""), object{
			"chat": peerChat, "target_timestamp": sentAt, "timestamp": sentAt + 1, "text": "best", "mentions": []any{}, "expire_timer": 0,
		})),
	},
	"edit to a long text": {
		said(&signalpb.EditMessage{
			TargetSentTimestamp: proto.Uint64(1735689600001),
			DataMessage: data(&signalpb.DataMessage{Body: proto.String("the beginning"), Attachments: []*signalpb.AttachmentPointer{
				file("1", "text/x-signal-plain", nil), file("2", "image/jpeg", nil),
			}}),
		}),
		one("edit", peerKey("edit"), sentAt, with(author(peerACI, ""), object{
			"chat": peerChat, "target_timestamp": 1735689600001, "timestamp": sentAt, "text": "the beginning",
			"mentions": []any{}, "expire_timer": 0, "attachments": []any{
				attachment(object{"ref": "ref-1", "mime": "text/x-signal-plain", "available": true, "long_text": true}),
			},
		})),
	},
	"receipts of delivery": {
		&events.Receipt{Sender: uuid.MustParse(peerACI), Content: &signalpb.ReceiptMessage{
			Type: signalpb.ReceiptMessage_DELIVERY.Enum(), Timestamp: []uint64{1735689600001, 1735689600002},
		}},
		one("receipt", "receipt:DELIVERY_HASH", noTime, with(author(peerACI, ""), object{
			"type": "delivered", "message_refs": []any{"signal:" + selfACI + ":1735689600001", "signal:" + selfACI + ":1735689600002"},
		})),
	},
	"receipt of reading": {
		&events.Receipt{Sender: uuid.MustParse(peerACI), Content: &signalpb.ReceiptMessage{
			Type: signalpb.ReceiptMessage_READ.Enum(), Timestamp: []uint64{1735689600001},
		}},
		one("receipt", "receipt:READ_HASH", noTime, with(author(peerACI, ""), object{
			"type": "read", "message_refs": []any{"signal:" + selfACI + ":1735689600001"},
		})),
	},
	"receipt of viewing": {
		&events.Receipt{Sender: uuid.MustParse(peerACI), Content: &signalpb.ReceiptMessage{
			Type: signalpb.ReceiptMessage_VIEWED.Enum(), Timestamp: []uint64{1735689600001},
		}},
		one("receipt", "receipt:VIEWED_HASH", noTime, with(author(peerACI, ""), object{
			"type": "viewed", "message_refs": []any{"signal:" + selfACI + ":1735689600001"},
		})),
	},
	"read on the phone": {
		&events.ReadSelf{Timestamp: sentAt, Messages: []*signalpb.SyncMessage_Read{
			{SenderAci: proto.String(peerACI), Timestamp: proto.Uint64(1735689600001)},
			{SenderAciBinary: raw(thirdACI), Timestamp: proto.Uint64(1735689600002)},
			{SenderAciBinary: []byte("short"), Timestamp: proto.Uint64(1735689600003)},
		}},
		one("read_self", "read_self:HASH", sentAt, object{
			"message_refs": []any{"signal:" + peerACI + ":1735689600001", "signal:" + thirdACI + ":1735689600002"},
		}),
	},
	"two ids of one person": {
		&events.ACIFound{
			PNI: libsignalgo.NewPNIServiceID(uuid.MustParse(peerPNI)), ACI: libsignalgo.NewACIServiceID(uuid.MustParse(peerACI)),
		},
		one("identity_merged", "identity_merged:"+peerPNI+":"+peerACI, noTime, object{"pni": peerPNI, "aci": peerACI}),
	},
	"group change": {
		inGroup(data(&signalpb.DataMessage{GroupV2: &signalpb.GroupContextV2{Revision: proto.Uint32(7), GroupChange: []byte("change")}})),
		one("group_changed", "group_changed:"+groupChat+":7", sentAt, object{"chat": groupChat, "revision": 7}),
	},
	"group change too large to be sent": {
		inGroup(data(&signalpb.DataMessage{
			ProfileKey: bytes.Repeat([]byte{1}, 32), GroupV2: &signalpb.GroupContextV2{Revision: proto.Uint32(7)},
		})),
		one("group_changed", "group_changed:"+groupChat+":7", sentAt, object{"chat": groupChat, "revision": 7}),
	},
	"group change with a text": {
		inGroup(data(&signalpb.DataMessage{Body: proto.String("hello"), GroupV2: &signalpb.GroupContextV2{GroupChange: []byte("change")}})),
		[]wantEvent{
			{"group_changed", "group_changed:" + groupChat + ":7", sentAt, object{"chat": groupChat, "revision": 7}},
			{"message", "message:" + groupChat + ":" + peerACI + ":1735689600123", sentAt, message(object{"chat": groupChat, "text": "hello"})},
		},
	},
	"change of the expiration timer": {
		said(data(&signalpb.DataMessage{
			Flags: proto.Uint32(uint32(signalpb.DataMessage_EXPIRATION_TIMER_UPDATE)), ExpireTimer: proto.Uint32(3600),
		})),
		aMessage(object{"kind": "system", "expire_timer": 3600, "system": object{"type": "expire_timer", "seconds": 3600}}),
	},
	"expiration timer switched off": {
		said(data(&signalpb.DataMessage{Flags: proto.Uint32(uint32(signalpb.DataMessage_EXPIRATION_TIMER_UPDATE))})),
		aMessage(object{"kind": "system", "system": object{"type": "expire_timer", "seconds": 0}}),
	},
	"cannot be decrypted": {
		&events.DecryptionError{Sender: uuid.MustParse(peerACI), Err: errNoAnswer, Timestamp: sentAt},
		one("message", "undecryptable:"+peerACI+":1735689600123", sentAt, message(object{"chat": "", "kind": "undecryptable"})),
	},
	"typing": {
		said(&signalpb.TypingMessage{Timestamp: proto.Uint64(sentAt), Action: signalpb.TypingMessage_STARTED.Enum()}),
		one("typing", peerKey("typing"), sentAt, with(author(peerACI, ""), object{"chat": peerChat, "started": true})),
	},
	"typing stopped, in a group": {
		inGroup(&signalpb.TypingMessage{Timestamp: proto.Uint64(sentAt), Action: signalpb.TypingMessage_STOPPED.Enum()}),
		one("typing", "typing:"+groupChat+":"+peerACI+":1735689600123", sentAt, with(author(peerACI, ""), object{"chat": groupChat, "started": false})),
	},
	"profile key update": {event: said(data(&signalpb.DataMessage{
		Flags: proto.Uint32(uint32(signalpb.DataMessage_PROFILE_KEY_UPDATE)), ProfileKey: bytes.Repeat([]byte{1}, 32),
	}))},
	"profile key update in a group": {event: inGroup(data(&signalpb.DataMessage{
		Flags: proto.Uint32(uint32(signalpb.DataMessage_PROFILE_KEY_UPDATE)), GroupV2: &signalpb.GroupContextV2{Revision: proto.Uint32(7)},
	}))},
	"end of the session":      {event: said(data(&signalpb.DataMessage{Flags: proto.Uint32(1), Body: proto.String("TERMINATE")}))},
	"nothing in it":           {event: said(data(&signalpb.DataMessage{Body: proto.String("")}))},
	"edit without a message":  {event: said(&signalpb.EditMessage{TargetSentTimestamp: proto.Uint64(1)})},
	"receipt for no messages": {event: &events.Receipt{Sender: uuid.MustParse(peerACI), Content: &signalpb.ReceiptMessage{}}},
	"receipt of an unknown type": {event: &events.Receipt{Content: &signalpb.ReceiptMessage{
		Type: signalpb.ReceiptMessage_Type(9).Enum(), Timestamp: []uint64{1},
	}}},
}

// The keys of these are hashes. They are written down here because a new version
// must make the same ones: the event may have been stored by the old.
var hashes = map[string]string{
	"receipt:DELIVERY_HASH": "receipt:2b8c1bf8383f648396e3c269ad3351dd",
	"receipt:READ_HASH":     "receipt:e06b154263fc97e2ef15b5935ce8755a",
	"receipt:VIEWED_HASH":   "receipt:91a1c5897ca8a0d7b8f3bc8a2e6dcf20",
	"read_self:HASH":        "read_self:13d9de28556db4f3a3b290b2ab27c859",
}

func canonical(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var plain any
	must(t, d.Decode(&plain))
	b, err = json.MarshalIndent(plain, "", " ")
	must(t, err)
	return string(b)
}

func TestConvert(t *testing.T) {
	for name, c := range conversions {
		t.Run(name, func(t *testing.T) {
			got := Convert(testSelf, c.event, testRef)
			if len(got) != len(c.want) {
				t.Fatalf("%d events %+v, want %d", len(got), got, len(c.want))
			}
			for i, w := range c.want {
				key := w.key
				if hash, ok := hashes[key]; ok {
					key = hash
				}
				if got[i].Kind != w.kind || got[i].DedupKey != key || got[i].AccountID != "" || got[i].Source != "" {
					t.Errorf("event = %+v, want a %s with the key %s", got[i], w.kind, key)
				}
				if w.ms == noTime && !got[i].TS.IsZero() || w.ms != noTime && !got[i].TS.Equal(time.UnixMilli(w.ms)) {
					t.Errorf("time = %v, want that of %d", got[i].TS, w.ms)
				}
				if data, want := canonical(t, got[i].Data), canonical(t, w.data); data != want {
					t.Errorf("data = %s\nwant %s", data, want)
				}
			}
			again := Convert(testSelf, c.event, testRef)
			if !reflect.DeepEqual(got, again) {
				t.Errorf("the second time: %+v\nthe first: %+v", again, got)
			}
		})
	}
}

// What tells two events apart has to be in their keys.
func TestKeysTellEventsApart(t *testing.T) {
	receipt := func(sender string, kind signalpb.ReceiptMessage_Type, times ...uint64) events.SignalEvent {
		return &events.Receipt{Sender: uuid.MustParse(sender), Content: &signalpb.ReceiptMessage{Type: &kind, Timestamp: times}}
	}
	at := func(ms uint64) *signalpb.DataMessage {
		return &signalpb.DataMessage{Body: proto.String("hello"), Timestamp: &ms}
	}
	delivery, read := signalpb.ReceiptMessage_DELIVERY, signalpb.ReceiptMessage_READ
	seen := map[string]int{}
	for i, e := range []events.SignalEvent{
		said(at(1)), said(at(2)), inGroup(at(1)), saidBy(thirdACI, testGroupID, at(1)), saidBy(selfACI, peerACI, at(1)),
		&events.DecryptionError{Sender: uuid.MustParse(peerACI), Timestamp: 1},
		&events.DecryptionError{Sender: uuid.MustParse(thirdACI), Timestamp: 1},
		receipt(peerACI, delivery, 1), receipt(peerACI, delivery, 1, 2), receipt(peerACI, delivery, 12),
		receipt(peerACI, read, 1), receipt(thirdACI, read, 1),
	} {
		list := Convert(testSelf, e, testRef)
		if len(list) != 1 {
			t.Fatalf("%d events, want 1", len(list))
		}
		key := list[0].DedupKey
		if other, ok := seen[key]; ok {
			t.Errorf("events %d and %d have the key %s", other, i, key)
		}
		seen[key] = i
	}
}

func TestManyContactsAreCut(t *testing.T) {
	list := func(contacts, values int) *events.ChatEvent {
		m := &signalpb.DataMessage{}
		for range contacts {
			c := &signalpb.DataMessage_Contact{}
			for range values {
				c.Number = append(c.Number, &signalpb.DataMessage_Contact_Phone{Value: proto.String("1")})
				c.Email = append(c.Email, &signalpb.DataMessage_Contact_Email{Value: proto.String("a@b")})
			}
			m.Contact = append(m.Contact, c)
		}
		return said(data(m))
	}
	for name, c := range map[string]struct {
		contacts, values         int
		wantContacts, wantValues int
		cut                      bool
	}{
		"as many as fit": {20, 20, 20, 20, false}, "contacts": {21, 1, 20, 1, true}, "values": {1, 21, 1, 20, true},
	} {
		data := Convert(testSelf, list(c.contacts, c.values), testRef)[0].Data
		contacts, _ := data["contacts"].([]any)
		if len(contacts) != c.wantContacts {
			t.Errorf("%s: %d contacts, want %d", name, len(contacts), c.wantContacts)
			continue
		}
		first := contacts[0].(object)
		if n, m := len(first["numbers"].([]any)), len(first["emails"].([]any)); n != c.wantValues || m != c.wantValues {
			t.Errorf("%s: %d numbers and %d mails, want %d", name, n, m, c.wantValues)
		}
		if _, cut := data["contacts_cut"]; cut != c.cut || cut && data["contacts_cut"] != true {
			t.Errorf("%s: contacts_cut = %v, want it: %v", name, data["contacts_cut"], c.cut)
		}
	}
}

// One revision of a group is told once, whoever's messages have it.
func TestKeyOfAGroupChange(t *testing.T) {
	change := func(sender string, ms uint64, revision uint32) string {
		e := saidBy(sender, testGroupID, &signalpb.DataMessage{Timestamp: &ms, GroupV2: &signalpb.GroupContextV2{Revision: &revision}})
		e.Info.GroupRevision = revision
		list := Convert(testSelf, e, testRef)
		if len(list) != 1 {
			t.Fatalf("%d events, want 1", len(list))
		}
		return list[0].DedupKey
	}
	if a, b := change(peerACI, 1, 7), change(thirdACI, 2, 7); a != b {
		t.Errorf("keys = %s and %s, want one", a, b)
	}
	if a, b := change(peerACI, 1, 7), change(peerACI, 1, 8); a == b {
		t.Errorf("two revisions have the key %s", a)
	}
}

func TestLostEnvelopeEvent(t *testing.T) {
	for name, c := range map[string]struct {
		envelope LostEnvelope
		ms       int64
	}{
		"with its time":  {LostEnvelope{ID: "1:2", SentAt: time.UnixMilli(sentAt)}, sentAt},
		"without a time": {LostEnvelope{ID: "1:2"}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			got := c.envelope.Event()
			want := canonical(t, message(with(object{
				"author": "", "author_aci": "", "chat": "", "message_ref": "", "kind": "undecryptable",
			}, object{"timestamp": c.ms})))
			if got.Kind != "message" || got.DedupKey != "lost:1:2" || !got.TS.Equal(time.UnixMilli(c.ms)) {
				t.Errorf("event = %+v", got)
			}
			if data := canonical(t, got.Data); data != want {
				t.Errorf("data = %s\nwant %s", data, want)
			}
		})
	}
}

func TestSafetyNumberChanged(t *testing.T) {
	now := time.UnixMilli(sentAt)
	id := libsignalgo.NewACIServiceID(uuid.MustParse(peerACI))
	got := safetyNumberChanged(testSelf, id, now)
	want := message(object{"kind": "system", "system": object{"type": "safety_number_changed"}})
	if got.Kind != "message" || got.DedupKey != "safety_number_changed:"+peerACI+":2025-01-01" || !got.TS.Equal(now) {
		t.Errorf("event = %+v", got)
	}
	if data := canonical(t, got.Data); data != canonical(t, want) {
		t.Errorf("data = %s\nwant %s", data, canonical(t, want))
	}
	if same := safetyNumberChanged(testSelf, id, now.Add(time.Hour)); same.DedupKey != got.DedupKey {
		t.Error("the same day has another key")
	}
	if next := safetyNumberChanged(testSelf, id, now.Add(24*time.Hour)); next.DedupKey == got.DedupKey {
		t.Error("the next day has the same key")
	}
	pni := safetyNumberChanged(testSelf, libsignalgo.NewPNIServiceID(uuid.MustParse(peerPNI)), now)
	if pni.Data["chat"] != "signal:u:PNI:"+peerPNI || pni.Data["author"] != "PNI:"+peerPNI {
		t.Errorf("data = %v, want the person known by PNI", pni.Data)
	}
}
