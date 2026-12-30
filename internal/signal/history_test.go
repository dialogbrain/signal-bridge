package signal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The recipients of the archives in these tests.
const (
	idSelf = iota + 1
	idPeer
	idThird
	idUnnamed // known by number only
	idGroup
	idNumber // a contact without an id on Signal
	idNotes
	idBadGroup
	idSelfContact
)

var historyKey = bytes.Repeat([]byte{7}, libsignalgo.GroupMasterKeyLength)

// historyGroup is the reference of the group with historyKey, made by the library.
func historyGroup(t *testing.T) string {
	t.Helper()
	id, err := libsignalgo.GroupMasterKey(historyKey).GroupIdentifier()
	must(t, err)
	return "signal:g:" + base64.StdEncoding.EncodeToString(id[:])
}

func testRecipients() map[uint64]*backuppb.Recipient {
	contact := func(c *backuppb.Contact) *backuppb.Recipient {
		return &backuppb.Recipient{Destination: &backuppb.Recipient_Contact{Contact: c}}
	}
	group := func(key []byte) *backuppb.Recipient {
		return &backuppb.Recipient{Destination: &backuppb.Recipient_Group{Group: &backuppb.Group{
			MasterKey: key, Snapshot: &backuppb.Group_GroupSnapshot{Title: &backuppb.Group_GroupAttributeBlob{
				Content: &backuppb.Group_GroupAttributeBlob_Title{Title: "The group"},
			}},
		}}}
	}
	return map[uint64]*backuppb.Recipient{
		idSelf: {Destination: &backuppb.Recipient_Self{Self: &backuppb.Self{}}},
		idPeer: contact(&backuppb.Contact{
			Aci: raw(peerACI), Pni: raw(peerPNI), E164: proto.Uint64(10000000001),
			ProfileGivenName: proto.String("Profile"), SystemGivenName: "Ada", SystemFamilyName: "Example",
		}),
		idThird:       contact(&backuppb.Contact{Aci: raw(thirdACI), ProfileGivenName: proto.String(" Third ")}),
		idUnnamed:     contact(&backuppb.Contact{Pni: raw(peerPNI)}),
		idGroup:       group(historyKey),
		idNumber:      contact(&backuppb.Contact{E164: proto.Uint64(10000000002)}),
		idNotes:       {Destination: &backuppb.Recipient_ReleaseNotes{ReleaseNotes: &backuppb.ReleaseNotes{}}},
		idBadGroup:    group([]byte("short")),
		idSelfContact: contact(&backuppb.Contact{Aci: raw(selfACI), ProfileGivenName: proto.String("Me")}),
	}
}

func historyReader(t *testing.T) *HistoryReader {
	recipients := testRecipients()
	return NewHistoryReader(
		store.Person{ACI: testSelf.ACI, PNI: testSelf.PNI, Number: selfNumber},
		func(_ context.Context, id uint64) (*backuppb.Recipient, error) { return recipients[id], nil },
		func(aci uuid.UUID, p *signalpb.AttachmentPointer, plainHash []byte) string {
			if ref := testRefOf(testSelf.ACI)(aci, p); ref != "" {
				return ref + string(p.GetDigest()) + string(plainHash)
			}
			return ""
		},
		time.UnixMilli(sentAt).Add(time.Hour),
	)
}

func standard(m *backuppb.StandardMessage) *backuppb.ChatItem {
	return &backuppb.ChatItem{AuthorId: idPeer, DateSent: sentAt, Item: &backuppb.ChatItem_StandardMessage{StandardMessage: m}}
}

func saying(text string) *backuppb.ChatItem {
	return standard(&backuppb.StandardMessage{Text: &backuppb.Text{Body: text}})
}

func changed(item *backuppb.ChatItem, change func(*backuppb.ChatItem)) *backuppb.ChatItem {
	change(item)
	return item
}

// readItem returns what is made of one item in the chat with a recipient.
func readItem(t *testing.T, chat uint64, item *backuppb.ChatItem) ([]store.Event, map[string]int64) {
	t.Helper()
	list, skipped, err := historyReader(t).Events(t.Context(), chat, []store.ArchiveItem{{ChatItem: item}})
	must(t, err)
	return list, skipped
}

// asJSON is data as the receiver gets it.
func asJSON(t *testing.T, data any) (out object) {
	t.Helper()
	text, err := json.Marshal(data)
	must(t, err)
	must(t, json.Unmarshal(text, &out))
	return out
}

// archived is what the peer has written, with what is not as usual.
func archived(more object) object {
	return with(message(object{
		"author_pni": peerPNI, "author_number": peerNumber, "author_name": "Ada Example", "history": true,
	}), more)
}

func transit(hash bool) *backuppb.FilePointer {
	place := &backuppb.FilePointer_LocatorInfo{
		Key: []byte("key"), Size: 1000, TransitCdnKey: proto.String("place"), TransitCdnNumber: proto.Uint32(3),
		IntegrityCheck: &backuppb.FilePointer_LocatorInfo_EncryptedDigest{EncryptedDigest: []byte("-digest")},
	}
	if hash {
		place.IntegrityCheck = &backuppb.FilePointer_LocatorInfo_PlaintextHash{PlaintextHash: []byte("-hash")}
	}
	return &backuppb.FilePointer{
		ContentType: proto.String("image/jpeg"), FileName: proto.String("a.jpg"), Width: proto.Uint32(640), Height: proto.Uint32(480),
		LocatorInfo: place,
	}
}

func fileEntry(ref string, more object) object {
	return with(object{
		"ref": ref, "mime": "image/jpeg", "filename": "a.jpg", "size": 1000, "voice": false, "width": 640, "height": 480,
		"available": ref != "",
	}, more)
}

func TestHistoryMessages(t *testing.T) {
	group := historyGroup(t)
	self := object{
		"author": selfACI, "author_aci": selfACI, "author_pni": selfPNI, "author_number": selfNumber, "author_name": "",
		"from_me": true, "message_ref": "signal:" + selfACI + ":1735689600123",
	}
	for name, c := range map[string]struct {
		chat uint64 // idPeer if it is 0
		item *backuppb.ChatItem
		want object
	}{
		"text": {item: saying("hello"), want: archived(object{"text": "hello"})},
		"own": {
			item: changed(saying("hello"), func(i *backuppb.ChatItem) { i.AuthorId = idSelf }),
			want: archived(with(self, object{"text": "hello"})),
		},
		"own, by a contact": {
			chat: idSelfContact, item: changed(saying("note"), func(i *backuppb.ChatItem) { i.AuthorId = idSelfContact }),
			want: archived(with(self, object{"text": "note", "chat": "signal:u:" + selfACI})),
		},
		"in a group": {
			chat: idGroup, item: changed(saying("hello"), func(i *backuppb.ChatItem) { i.AuthorId = idThird }),
			want: archived(object{
				"chat": group, "text": "hello", "author": thirdACI, "author_aci": thirdACI, "author_pni": "", "author_number": "",
				"author_name": "Third", "message_ref": "signal:" + thirdACI + ":1735689600123",
			}),
		},
		"of somebody with a PNI only": {
			chat: idUnnamed, item: changed(saying("hello"), func(i *backuppb.ChatItem) { i.AuthorId = idUnnamed }),
			want: archived(object{
				"chat": "signal:u:PNI:" + peerPNI, "text": "hello", "author": "PNI:" + peerPNI, "author_aci": "", "author_number": "",
				"author_name": "", "message_ref": "signal:PNI:" + peerPNI + ":1735689600123",
			}),
		},
		"mention, quote and timer": {
			item: changed(standard(&backuppb.StandardMessage{
				Text: &backuppb.Text{Body: "hi \uFFFC", BodyRanges: []*backuppb.BodyRange{
					{Start: 0, Length: 2, AssociatedValue: &backuppb.BodyRange_Style_{Style: backuppb.BodyRange_BOLD}},
					{Start: 3, Length: 1, AssociatedValue: &backuppb.BodyRange_MentionAci{MentionAci: raw(selfACI)}},
				}},
				Quote: &backuppb.Quote{TargetSentTimestamp: proto.Uint64(5), AuthorId: idSelf, Text: &backuppb.Text{Body: "coming?"}},
			}), func(i *backuppb.ChatItem) { i.ExpiresInMs = proto.Uint64(3_600_000) }),
			want: archived(object{
				"text": "hi \uFFFC", "mentions": []any{object{"aci": selfACI, "start": 3, "length": 1}},
				"quote": object{"author": selfACI, "timestamp": 5, "text": "coming?"}, "expire_timer": 3600,
			}),
		},
		"quote of nobody": {
			item: standard(&backuppb.StandardMessage{Text: &backuppb.Text{Body: "?"}, Quote: &backuppb.Quote{AuthorId: 99}}),
			want: archived(object{"text": "?", "quote": object{"author": "", "timestamp": 0, "text": ""}}),
		},
		"files": {
			item: standard(&backuppb.StandardMessage{
				LongText: &backuppb.FilePointer{LocatorInfo: transit(false).LocatorInfo}, Text: &backuppb.Text{Body: "the beginning"},
				Attachments: []*backuppb.MessageAttachment{
					{Pointer: transit(false)}, {Pointer: transit(true), Flag: backuppb.MessageAttachment_VOICE_MESSAGE}, {},
				},
			}),
			want: archived(object{"kind": "media", "text": "the beginning", "attachments": []any{
				fileEntry("ref-place-digest", object{"mime": "text/x-signal-plain", "filename": "", "width": 0, "height": 0, "long_text": true}),
				fileEntry("ref-place-digest", nil), fileEntry("ref-place-hash", object{"voice": true}),
				fileEntry("", object{"mime": "", "filename": "", "size": 0, "width": 0, "height": 0}),
			}}),
		},
		"sticker": {
			item: changed(saying(""), func(i *backuppb.ChatItem) {
				i.Item = &backuppb.ChatItem_StickerMessage{StickerMessage: &backuppb.StickerMessage{Sticker: &backuppb.Sticker{Data: transit(false)}}}
			}),
			want: archived(object{"kind": "sticker", "attachments": []any{fileEntry("ref-place-digest", nil)}}),
		},
		"contact": {
			item: changed(saying(""), func(i *backuppb.ChatItem) {
				i.Item = &backuppb.ChatItem_ContactMessage{ContactMessage: &backuppb.ContactMessage{Contact: &backuppb.ContactAttachment{
					Name:   &backuppb.ContactAttachment_Name{GivenName: "Bob", FamilyName: "Example"},
					Number: []*backuppb.ContactAttachment_Phone{{Value: "+1 000"}}, Email: []*backuppb.ContactAttachment_Email{{Value: "b@example.com"}},
				}}}
			}),
			want: archived(object{"kind": "contact", "contacts": []any{
				object{"name": "Bob Example", "numbers": []any{"+1 000"}, "emails": []any{"b@example.com"}},
			}}),
		},
		"view once": {
			item: changed(saying(""), func(i *backuppb.ChatItem) {
				i.Item = &backuppb.ChatItem_ViewOnceMessage{ViewOnceMessage: &backuppb.ViewOnceMessage{
					Attachment: &backuppb.MessageAttachment{Pointer: transit(false)},
				}}
			}),
			want: archived(object{"kind": "view_once"}),
		},
		"deleted": {
			item: changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_RemoteDeletedMessage{} }),
			want: archived(object{"kind": "deleted"}),
		},
		"deleted by an admin": {
			item: changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_AdminDeletedMessage{} }),
			want: archived(object{"kind": "deleted"}),
		},
		"poll": {
			item: changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_Poll{Poll: &backuppb.Poll{Question: "?"}} }),
			want: archived(object{"kind": "unsupported", "unsupported_type": "pollCreate"}),
		},
		"payment": {
			item: changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_PaymentNotification{} }),
			want: archived(object{"kind": "unsupported", "unsupported_type": "payment"}),
		},
		"gift": {
			item: changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_GiftBadge{} }),
			want: archived(object{"kind": "unsupported", "unsupported_type": "giftBadge"}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			list, skipped := readItem(t, max(c.chat, idPeer), c.item)
			if len(list) != 1 || len(skipped) != 0 {
				t.Fatalf("events = %+v, skipped = %v, want one event", list, skipped)
			}
			e := list[0]
			if e.Kind != "message" || e.Source != "history" || e.TS.UnixMilli() != sentAt || e.AccountID != "" {
				t.Errorf("event = %+v", e)
			}
			if got, want := asJSON(t, e.Data), asJSON(t, c.want); !reflect.DeepEqual(got, want) {
				t.Errorf("data = %v\nwant   %v", got, want)
			}
		})
	}
}

// The same message, once new and once from the history: every field the first has is in
// the second, with the same value.
func TestHistoryHasTheShapeOfLiveEvents(t *testing.T) {
	live := Convert(testSelf, said(data(&signalpb.DataMessage{
		Body: proto.String("hello"), Attachments: []*signalpb.AttachmentPointer{{
			AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: "place"}, Size: proto.Uint32(1000), Width: proto.Uint32(640),
			Height: proto.Uint32(480), ContentType: proto.String("image/jpeg"), FileName: proto.String("a.jpg"),
		}},
	})), testRef)[0]
	old, _ := readItem(t, idPeer, standard(&backuppb.StandardMessage{
		Text: &backuppb.Text{Body: "hello"}, Attachments: []*backuppb.MessageAttachment{{Pointer: transit(false)}},
	}))
	want, got := asJSON(t, live.Data), asJSON(t, old[0].Data)
	got["attachments"].([]any)[0].(object)["ref"] = "ref-place"
	for _, known := range []string{"author_pni", "author_number", "author_name", "history"} { // which Convert leaves to its caller
		delete(want, known)
		delete(got, known)
	}
	if !reflect.DeepEqual(got, want) || !old[0].TS.Equal(live.TS) || old[0].Kind != live.Kind {
		t.Errorf("history = %v\nlive    = %v", got, want)
	}
}

func TestEditedItemCarriesAllTimes(t *testing.T) {
	item := changed(saying("newest"), func(i *backuppb.ChatItem) {
		i.Revisions = []*backuppb.ChatItem{
			changed(saying("first"), func(i *backuppb.ChatItem) { i.DateSent = sentAt - 20 }),
			changed(saying("second"), func(i *backuppb.ChatItem) { i.DateSent = sentAt - 10 }),
			{}, // without a date
		}
	})
	list, _ := readItem(t, idPeer, item)
	if len(list) != 1 {
		t.Fatalf("events = %+v, want one", list)
	}
	d := asJSON(t, list[0].Data)
	if want := []any{float64(sentAt - 20), float64(sentAt - 10), float64(sentAt)}; !reflect.DeepEqual(d["edit_timestamps"], want) ||
		d["text"] != "newest" || d["message_ref"] != "signal:"+peerACI+":1735689600103" || d["timestamp"] != want[0] ||
		list[0].TS.UnixMilli() != sentAt-20 {
		t.Errorf("event = %+v, want the newest text under the first time, and all times", list[0])
	}
}

func TestReactionsComeAfterTheirMessage(t *testing.T) {
	item := changed(standard(&backuppb.StandardMessage{Text: &backuppb.Text{Body: "hello"}, Reactions: []*backuppb.Reaction{
		{Emoji: "👎", AuthorId: idSelf, SentTimestamp: sentAt + 9, SortOrder: 2},
		{Emoji: "👍", AuthorId: idThird, SentTimestamp: sentAt + 5, SortOrder: 1},
		{Emoji: "?", AuthorId: idNotes, SentTimestamp: sentAt + 5}, {Emoji: "?", AuthorId: idPeer}, {AuthorId: idPeer, SentTimestamp: sentAt},
	}}), func(i *backuppb.ChatItem) { i.Revisions = []*backuppb.ChatItem{{DateSent: sentAt - 10}} })
	list, skipped := readItem(t, idGroup, item)
	if len(list) != 3 || list[0].Kind != "message" || !maps.Equal(skipped, map[string]int64{"reaction": 3}) {
		t.Fatalf("events = %+v, skipped = %v", list, skipped)
	}
	by := func(who object, ms int, emoji string) object {
		return with(who, object{
			"chat": historyGroup(t), "target_author": peerACI, "target_timestamp": sentAt - 10, "emoji": emoji, "removed": false,
			"timestamp": ms, "history": true,
		})
	}
	for i, want := range []object{
		by(with(author(thirdACI, ""), object{"author_name": "Third"}), sentAt+5, "👍"),
		by(with(author(selfACI, selfPNI), object{"author_number": selfNumber, "author_name": ""}), sentAt+9, "👎"),
	} {
		e := list[i+1]
		if got := asJSON(t, e.Data); e.Kind != "reaction" || e.Source != "history" || !reflect.DeepEqual(got, asJSON(t, want)) {
			t.Errorf("reaction = %s %v\nwant %v", e.Kind, got, want)
		}
	}
}

func TestItemsLeftOut(t *testing.T) {
	for name, c := range map[string]struct {
		item   *backuppb.ChatItem
		reason string
	}{
		"unreadable":         {nil, "damaged"},
		"no date":            {changed(saying("a"), func(i *backuppb.ChatItem) { i.DateSent = 0 }), "no_date"},
		"in the future":      {changed(saying("a"), func(i *backuppb.ChatItem) { i.DateSent += 1000 * 3600 * 26 }), "no_date"},
		"largest date":       {changed(saying("a"), func(i *backuppb.ChatItem) { i.DateSent = 1<<64 - 1 }), "no_date"},
		"by a group":         {changed(saying("a"), func(i *backuppb.ChatItem) { i.AuthorId = idGroup }), "no_author"},
		"by a number":        {changed(saying("a"), func(i *backuppb.ChatItem) { i.AuthorId = idNumber }), "no_author"},
		"by nobody":          {changed(saying("a"), func(i *backuppb.ChatItem) { i.AuthorId = 99 }), "no_author"},
		"empty":              {saying(""), "empty"},
		"nothing at all":     {&backuppb.ChatItem{AuthorId: idPeer, DateSent: sentAt}, "system"},
		"group change, call": {changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_UpdateMessage{} }), "system"},
		"story reply":        {changed(saying(""), func(i *backuppb.ChatItem) { i.Item = &backuppb.ChatItem_DirectStoryReplyMessage{} }), "system"},
	} {
		if list, skipped := readItem(t, idPeer, c.item); len(list) != 0 || !maps.Equal(skipped, map[string]int64{c.reason: 1}) {
			t.Errorf("%s: events = %+v, skipped = %v, want %s", name, list, skipped, c.reason)
		}
	}
}

// Every kind of item without anything in it: nothing panics.
func TestHollowItems(t *testing.T) {
	fields := (&backuppb.ChatItem{}).ProtoReflect().Descriptor().Oneofs().ByName("item").Fields()
	for i := range fields.Len() {
		item := &backuppb.ChatItem{AuthorId: idPeer, DateSent: sentAt}
		item.ProtoReflect().Set(fields.Get(i), item.ProtoReflect().NewField(fields.Get(i)))
		if list, skipped := readItem(t, idPeer, item); skipped["damaged"] != 0 || len(list)+len(skipped) != 1 {
			t.Errorf("%s: events = %+v, skipped = %v", fields.Get(i).Name(), list, skipped)
		}
	}
}

func TestPanicLeavesOutOneItem(t *testing.T) {
	h := historyReader(t)
	h.ref = func(uuid.UUID, *signalpb.AttachmentPointer, []byte) string { panic("on it") }
	list, skipped, err := h.Events(t.Context(), idPeer, []store.ArchiveItem{
		{ChatItem: standard(&backuppb.StandardMessage{Attachments: []*backuppb.MessageAttachment{{Pointer: transit(false)}}})},
		{ChatItem: saying("hello")},
	})
	must(t, err)
	if len(list) != 1 || skipped["damaged"] != 1 {
		t.Errorf("events = %+v, skipped = %v", list, skipped)
	}
}

func TestHistoryChats(t *testing.T) {
	h := historyReader(t)
	for id, want := range map[uint64]store.HistoryChat{
		idSelf:        {Chat: "signal:u:" + selfACI, Kind: "self"},
		idSelfContact: {Chat: "signal:u:" + selfACI, Kind: "self"},
		idPeer:        {Chat: peerChat, Name: "Ada Example", Kind: "person"},
		idUnnamed:     {Chat: "signal:u:PNI:" + peerPNI, Kind: "person"},
		idGroup:       {Chat: historyGroup(t), Name: "The group", Kind: "group"},
		idNumber:      {}, idNotes: {}, idBadGroup: {}, 99: {},
	} {
		got, ok, err := h.Chat(t.Context(), id)
		if err != nil || got != want || ok != (want != store.HistoryChat{}) {
			t.Errorf("chat with %d = %+v, %v, %v, want %+v", id, got, ok, err, want)
		}
	}
	h.recipient = func(context.Context, uint64) (*backuppb.Recipient, error) { return nil, errors.New("no answer") }
	if _, _, err := h.Chat(t.Context(), 100); err == nil {
		t.Error("a failure of the database was not told")
	}
	if _, _, err := h.Events(t.Context(), idPeer, []store.ArchiveItem{{ChatItem: changed(saying("a"), func(i *backuppb.ChatItem) { i.AuthorId = 100 })}}); err == nil {
		t.Error("a failure of the database left out an item")
	}
}

func TestArchivedNames(t *testing.T) {
	c := &backuppb.Contact{
		ProfileGivenName: proto.String("P"), ProfileFamilyName: proto.String("Q"), SystemNickname: "S",
		SystemGivenName: "G", SystemFamilyName: "F", Nickname: &backuppb.Contact_Name{Given: "N", Family: "M"},
	}
	var names []string
	for _, clear := range []func(){
		func() {}, func() { c.Nickname = nil }, func() { c.SystemGivenName, c.SystemFamilyName = "", " " }, func() { c.SystemNickname = "" },
		func() { c.ProfileGivenName = nil }, func() { c.ProfileFamilyName = nil },
	} {
		clear()
		names = append(names, archivedName(c))
	}
	if want := []string{"N M", "G F", "S", "P Q", "Q", ""}; !slices.Equal(names, want) {
		t.Errorf("names = %q, want %q", names, want)
	}
}

// A file that is only in the phone's own archive, and one that is nowhere.
func TestOldFileHasNoRef(t *testing.T) {
	refs := testRefs(t)
	h := historyReader(t)
	h.ref = refs.HistoryRef
	entry := func(change func(*backuppb.FilePointer)) object {
		f := transit(false)
		f.LocatorInfo.Key, f.LocatorInfo.IntegrityCheck = make([]byte, 64), &backuppb.FilePointer_LocatorInfo_EncryptedDigest{EncryptedDigest: make([]byte, 32)}
		change(f)
		list, _, err := h.Events(t.Context(), idPeer, []store.ArchiveItem{{ChatItem: standard(&backuppb.StandardMessage{
			Attachments: []*backuppb.MessageAttachment{{Pointer: f}},
		})}})
		must(t, err)
		return list[0].Data["attachments"].([]any)[0].(object)
	}
	if e := entry(func(*backuppb.FilePointer) {}); e["available"] != true || e["ref"] == "" {
		t.Errorf("on its way: %v, want a ref", e)
	}
	for name, change := range map[string]func(*backuppb.FilePointer){
		"in the archive only": func(f *backuppb.FilePointer) {
			f.LocatorInfo.TransitCdnKey, f.LocatorInfo.TransitCdnNumber, f.LocatorInfo.MediaTierCdnNumber = nil, nil, proto.Uint32(3)
		},
		"nowhere": func(f *backuppb.FilePointer) { f.LocatorInfo = nil },
	} {
		if e := entry(change); e["available"] != false || e["ref"] != "" || e["filename"] != "a.jpg" {
			t.Errorf("%s: %v, want no ref", name, e)
		}
	}
}

// The phone has the hash of the decrypted file only.
func TestHistoryFileIsFetched(t *testing.T) {
	r := newMediaRig(t, 1<<20)
	want := bytes.Repeat([]byte("0123456789"), 1000)
	p, body := encrypted(want, 10500)
	r.server.setCDN(answerWith(body))
	hash := sha256.Sum256(want)
	p.Digest = nil
	before := proto.Clone(p)
	f, err := r.Open(t.Context(), testSelf.ACI, r.refs.HistoryRef(testSelf.ACI, p, hash[:]))
	must(t, err)
	if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, want) {
		t.Errorf("read %d bytes, %v", len(got), err)
	}
	must(t, f.Close())
	hash[0]++
	if _, err := r.Open(t.Context(), testSelf.ACI, r.refs.HistoryRef(testSelf.ACI, p, hash[:])); !errors.Is(err, ErrMediaDamaged) {
		t.Errorf("another file: %v, want ErrMediaDamaged", err)
	}
	if ref := r.refs.HistoryRef(testSelf.ACI, p, nil); ref != "" || !proto.Equal(p, before) {
		t.Errorf("without any hash: %q, want no ref; the pointer is %v", ref, p)
	}
	ref := []byte(r.refs.HistoryRef(testSelf.ACI, p, hash[:]))
	ref[0], ref[1] = 'A', 'Q' // the version of the other kind
	if _, _, err := r.refs.open(testSelf.ACI, string(ref)); !errors.Is(err, ErrBadMediaRef) || strings.HasPrefix(string(ref), "Ag") {
		t.Errorf("of the wrong kind: %v, want ErrBadMediaRef", err)
	}
	r.wantNoSpool(t)
}
