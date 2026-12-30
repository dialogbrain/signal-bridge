package signal

import (
	"fmt"
	"maps"
	"slices"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The flags of a DataMessage. Signal's clients no longer send flagEndSession, whose
// name is gone from the protocol.
const (
	flagEndSession       = 1
	flagExpirationTimer  = uint32(signalpb.DataMessage_EXPIRATION_TIMER_UPDATE)
	flagProfileKeyUpdate = uint32(signalpb.DataMessage_PROFILE_KEY_UPDATE)
	flagForward          = uint32(signalpb.DataMessage_FORWARD)

	knownFlags = flagEndSession | flagExpirationTimer | flagProfileKeyUpdate | flagForward
)

// LongTextType is the type of the attachment that has the whole of a text over
// Signal's limit. The body then has only the beginning.
const LongTextType = "text/x-signal-plain"

// noContent are the fields of a DataMessage that say nothing by themselves. An empty
// body is one of them; one with a text never gets as far as this list.
var noContent = map[protoreflect.Name]bool{
	"body": true, "groupV2": true, "flags": true, "expireTimer": true, "expireTimerVersion": true,
	"profileKey": true, "timestamp": true, "requiredProtocolVersion": true, "isViewOnce": true,
}

// besideContent are the fields that are known, or usual, in a message of a kind we
// know. Any other says something the receiver would miss.
var besideContent = map[protoreflect.Name]bool{
	"attachments": true, "quote": true, "contact": true, "preview": true, "sticker": true, "reaction": true,
	"delete": true, "bodyRanges": true, "storyContext": true, "adminDelete": true,
}

// written is something somebody has written to a chat.
type written struct {
	self   Identity
	chat   Chat
	author libsignalgo.ServiceID
	ref    func(*signalpb.AttachmentPointer) string
}

func (w written) key(kind string, ms uint64) string {
	return fmt.Sprintf("%s:%s:%s:%d", kind, w.chat, authorName(w.author), ms)
}

// event is one about the author in the chat.
func (w written) event(kind string, ms uint64, more map[string]any) store.Event {
	data := authorFields(w.self, w.author)
	data["chat"] = w.chat.String()
	maps.Copy(data, more)
	return store.Event{Kind: kind, DedupKey: w.key(kind, ms), TS: timeOf(ms), Data: data}
}

func (w written) dataMessage(m *signalpb.DataMessage, revision uint32) []store.Event {
	ms := m.GetTimestamp()
	var list []store.Event
	if w.chat.Group != "" && isGroupChange(m) {
		// What has changed is not told: the receiver asks for the group. So one event
		// for each revision is enough, whoever's messages tell of it.
		list = append(list, store.Event{
			Kind: kindGroupChanged, DedupKey: fmt.Sprintf("%s:%s:%d", kindGroupChanged, w.chat, revision), TS: timeOf(ms),
			Data: map[string]any{"chat": w.chat.String(), "revision": revision},
		})
	}
	reaction := m.GetReaction()
	switch {
	case m.GetFlags()&flagEndSession != 0:
		// Any text in it is not the user's.
	case m.GetFlags()&flagExpirationTimer != 0:
		e := w.message(m, "system")
		e.Data["system"] = map[string]any{"type": "expire_timer", "seconds": m.GetExpireTimer()}
		list = append(list, e)
	case reaction != nil && m.GetStoryContext() == nil: // stories never reach the receiver
		target := idText(aciOf(reaction.GetTargetAuthorAci(), reaction.GetTargetAuthorAciBinary()))
		list = append(list, w.reaction(target, reaction.GetTargetSentTimestamp(), reaction.GetEmoji(), reaction.GetRemove(), ms))
	case m.GetDelete() != nil: // everybody can delete their own messages only
		list = append(list, w.event(kindDelete, ms, map[string]any{
			"target_author": authorName(w.author), "by_admin": false,
			"target_timestamp": m.GetDelete().GetTargetSentTimestamp(),
		}))
	case m.GetAdminDelete() != nil:
		target := m.GetAdminDelete()
		list = append(list, w.event(kindDelete, ms, map[string]any{
			"target_author": idText(aciOf("", target.GetTargetAuthorAciBinary())), "by_admin": true,
			"target_timestamp": target.GetTargetSentTimestamp(),
		}))
	default:
		if e, ok := w.content(m); ok {
			list = append(list, e)
		}
	}
	return list
}

func (w written) reaction(targetAuthor string, targetMS uint64, emoji string, removed bool, ms uint64) store.Event {
	return w.event(kindReaction, ms, map[string]any{
		"target_author": targetAuthor, "target_timestamp": targetMS, "emoji": emoji, "removed": removed, "timestamp": ms,
	})
}

// content is the event of a message that has something to say. ok is false for an empty
// one: an update of the profile key, for one.
func (w written) content(m *signalpb.DataMessage) (e store.Event, ok bool) {
	if kind := contentKind(m); kind != "" {
		e = w.message(m, kind)
		if m.GetStoryContext() != nil {
			e.Data["story_reply"] = true
		}
		if field := firstField(m, besideContent); field != "" {
			e.Data["unsupported_type"] = field
		}
		return e, true
	}
	field := unknownContent(m)
	if field == "" {
		return e, false
	}
	e = w.message(m, "unsupported")
	e.Data["unsupported_type"] = field
	return e, true
}

// isGroupChange says whether a message tells that its group has changed. A change too
// large to travel inside the message leaves it empty but for the group. An update of
// the profile key is as empty, but has its flag.
func isGroupChange(m *signalpb.DataMessage) bool {
	return len(m.GetGroupV2().GetGroupChange()) > 0 ||
		m.GetGroupV2() != nil && m.GetFlags() == 0 && contentKind(m) == "" && unknownContent(m) == ""
}

// contentKind is the kind of a message we know, or "".
func contentKind(m *signalpb.DataMessage) string {
	switch {
	case m.GetIsViewOnce():
		return "view_once"
	case m.GetSticker() != nil:
		return "sticker"
	case len(m.GetContact()) > 0:
		return "contact"
	case slices.ContainsFunc(m.GetAttachments(), func(p *signalpb.AttachmentPointer) bool { return !isLongText(p) }):
		return "media"
	case m.GetBody() != "" || len(m.GetAttachments()) > 0:
		return "text"
	}
	return ""
}

// unknownContent names what is in a message without anything we know, or returns ""
// if there is nothing at all.
func unknownContent(m *signalpb.DataMessage) string {
	if m.GetStoryContext() != nil {
		return "storyContext" // whatever else there is belongs to the story
	}
	if field := firstField(m, nil); field != "" {
		return field
	}
	if unknown := m.ProtoReflect().GetUnknown(); len(unknown) > 0 {
		number, _, _ := protowire.ConsumeTag(unknown)
		return fmt.Sprintf("field_%d", number)
	}
	if m.GetFlags()&^knownFlags != 0 {
		return "flags"
	}
	if m.GetRequiredProtocolVersion() > uint32(signalpb.DataMessage_CURRENT) {
		return "requiredProtocolVersion"
	}
	return ""
}

// firstField names the first field that is set, or returns "". It leaves out those in
// noContent and in except.
func firstField(m *signalpb.DataMessage, except map[protoreflect.Name]bool) string {
	var first protoreflect.FieldDescriptor
	m.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if !noContent[field.Name()] && !except[field.Name()] && (first == nil || field.Number() < first.Number()) {
			first = field
		}
		return true
	})
	if first == nil {
		return ""
	}
	return string(first.Name())
}

// message is an event of the kind "message" with everything in m that we know.
func (w written) message(m *signalpb.DataMessage, kind string) store.Event {
	ms := m.GetTimestamp()
	e := messageEvent(w.self, w.chat, w.author, ms, kind, w.key(kindMessage, ms))
	e.Data["text"] = m.GetBody()
	e.Data["mentions"] = mentions(m.GetBodyRanges())
	e.Data["expire_timer"] = m.GetExpireTimer()
	if q := m.GetQuote(); q != nil {
		e.Data["quote"] = map[string]any{
			"author": idText(aciOf(q.GetAuthorAci(), q.GetAuthorAciBinary())), "timestamp": q.GetId(), "text": q.GetText(),
		}
	}
	if kind == "contact" {
		list, cut := contacts(m.GetContact())
		e.Data["contacts"] = list
		if cut {
			e.Data["contacts_cut"] = true
		}
	}
	switch kind {
	case "view_once": // nobody but the phone may show it
	case "sticker":
		e.Data["attachments"] = w.attachments([]*signalpb.AttachmentPointer{m.GetSticker().GetData()})
	default:
		e.Data["attachments"] = w.attachments(m.GetAttachments())
	}
	return e
}

func (w written) edit(m *signalpb.EditMessage) []store.Event {
	now := m.GetDataMessage()
	if now == nil {
		return nil
	}
	e := w.event(kindEdit, now.GetTimestamp(), map[string]any{
		"target_timestamp": m.GetTargetSentTimestamp(), "timestamp": now.GetTimestamp(),
		"text": now.GetBody(), "mentions": mentions(now.GetBodyRanges()), "expire_timer": now.GetExpireTimer(),
	})
	// An edit changes the text only, so no other attachment is of interest.
	var long []*signalpb.AttachmentPointer
	for _, p := range now.GetAttachments() {
		if isLongText(p) {
			long = append(long, p)
		}
	}
	if long != nil {
		e.Data["attachments"] = w.attachments(long)
	}
	return []store.Event{e}
}

// mentions are where Signal says: start and length count UTF-16 units of the text,
// which has U+FFFC in these places.
func mentions(ranges []*signalpb.BodyRange) []any {
	list := []any{}
	for _, r := range ranges {
		if aci := idText(aciOf(r.GetMentionAci(), r.GetMentionAciBinary())); aci != "" {
			list = append(list, map[string]any{"aci": aci, "start": r.GetStart(), "length": r.GetLength()})
		}
	}
	return list
}

func isLongText(p *signalpb.AttachmentPointer) bool { return p.GetContentType() == LongTextType }

func (w written) attachments(pointers []*signalpb.AttachmentPointer) []any {
	list := []any{}
	for _, p := range pointers {
		ref := ""
		if p != nil {
			ref = w.ref(p)
		}
		entry := map[string]any{
			"ref": ref, "mime": p.GetContentType(), "filename": p.GetFileName(), "size": p.GetSize(),
			"voice": p.GetFlags()&uint32(signalpb.AttachmentPointer_VOICE_MESSAGE) != 0,
			"width": p.GetWidth(), "height": p.GetHeight(), "available": ref != "",
		}
		if isLongText(p) {
			entry["long_text"] = true
		}
		list = append(list, entry)
	}
	return list
}
