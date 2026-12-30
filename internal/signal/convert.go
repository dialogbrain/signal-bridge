package signal

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The kinds of our events.
const (
	kindMessage        = "message"
	kindReaction       = "reaction"
	kindEdit           = "edit"
	kindDelete         = "delete"
	kindReceipt        = "receipt"
	kindReadSelf       = "read_self"
	kindGroupChanged   = "group_changed"
	kindIdentityMerged = "identity_merged"
	kindTyping         = "typing"
)

// Identity is who an account is on Signal.
type Identity struct{ ACI, PNI uuid.UUID }

// Convert makes our events of one of the library's. It asks nobody, so what it does
// not know is left to its caller: the AccountID, the numbers of people, and the
// time (TS is zero) of what Signal gives none for. ref names an attachment so that it
// can be fetched later, or answers "" when it cannot be.
//
// Senders choose nearly everything in an event. Whatever that is, Convert must not
// panic, and the same event always gets the same DedupKey, because Signal sends it
// again until it is confirmed. No key contains any content.
func Convert(self Identity, evt events.SignalEvent, ref func(*signalpb.AttachmentPointer) string) []store.Event {
	switch e := evt.(type) {
	case *events.ChatEvent:
		if e != nil {
			return convertChatEvent(self, e, ref)
		}
	case *events.DecryptionError:
		if e != nil {
			return []store.Event{undecryptable(self, e)}
		}
	case *events.Receipt:
		if e != nil {
			return convertReceipt(self, e)
		}
	case *events.ReadSelf:
		if e != nil {
			return convertReadSelf(e)
		}
	case *events.ACIFound:
		if e != nil {
			return convertACIFound(e)
		}
	}
	return nil
}

func convertChatEvent(self Identity, e *events.ChatEvent, ref func(*signalpb.AttachmentPointer) string) []store.Event {
	w := written{self: self, chat: libraryChat(e.Info.ChatID), ref: ref}
	w.author = authorOf(e.Info.Sender, w.chat)
	switch content := e.Event.(type) {
	case *signalpb.DataMessage:
		return w.dataMessage(content, e.Info.GroupRevision)
	case *signalpb.EditMessage:
		return w.edit(content)
	case *signalpb.TypingMessage:
		return []store.Event{w.event(kindTyping, content.GetTimestamp(), map[string]any{
			"started": content.GetAction() == signalpb.TypingMessage_STARTED,
		})}
	}
	return nil
}

// authorOf tells whether the library's sender is an ACI or a PNI, which it does not
// say. It is a PNI only in the private chat with that same PNI.
func authorOf(sender uuid.UUID, chat Chat) libsignalgo.ServiceID {
	if chat.User.Type == libsignalgo.ServiceIDTypePNI && (sender == chat.User.UUID || sender == uuid.Nil) {
		return chat.User
	}
	return libsignalgo.NewACIServiceID(sender)
}

// authorFields name the person an event is about, in every event about one. "author"
// is the id that is in references, the others are "" as long as they are not known.
//
// The receiver has to join two ids of one person from these fields. The event
// identity_merged is only the faster way: the library tells of it once, and
// whatever the handler answers.
func authorFields(self Identity, author libsignalgo.ServiceID) map[string]any {
	aci, pni := author.ToACIAndPNI()
	if self.is(author) {
		pni = self.PNI
	}
	return map[string]any{
		"author": authorName(author), "author_aci": idText(aci), "author_pni": idText(pni), "author_number": "",
	}
}

// authorName is the id of an author as it is in references: <aci>, PNI:<uuid>, or ""
// when nobody is known.
func authorName(author libsignalgo.ServiceID) string {
	if author.IsEmpty() {
		return ""
	}
	return author.String()
}

func (self Identity) is(id libsignalgo.ServiceID) bool {
	return !id.IsEmpty() && id == libsignalgo.NewACIServiceID(self.ACI)
}

func idText(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

// aciOf reads an ACI, which Signal writes in one of two ways. It is uuid.Nil when it
// is in neither.
func aciOf(text string, binary []byte) uuid.UUID {
	id, err := signalmeow.ParseStringOrBinaryUUID(text, binary)
	if err != nil {
		return uuid.Nil
	}
	return id
}

// timeOf is the time of a message. A sender can give one that no time.Time holds.
func timeOf(ms uint64) time.Time {
	return time.UnixMilli(int64(min(ms, math.MaxInt64)))
}

func hashKey(kind string, parts ...any) string {
	sum := sha256.Sum256([]byte(strings.TrimSuffix(fmt.Sprintln(parts...), "\n")))
	return fmt.Sprintf("%s:%x", kind, sum[:16])
}

// messageEvent is an event of the kind "message", which always has all of these
// fields.
func messageEvent(self Identity, chat Chat, author libsignalgo.ServiceID, ms uint64, kind, key string) store.Event {
	data := authorFields(self, author)
	maps.Copy(data, map[string]any{
		"chat": chat.String(), "message_ref": MessageRef(author, ms), "from_me": self.is(author),
		"timestamp": ms, "kind": kind, "text": "", "mentions": []any{}, "quote": nil, "attachments": []any{},
		"expire_timer": uint32(0),
	})
	return store.Event{Kind: kindMessage, DedupKey: key, TS: timeOf(ms), Data: data}
}

// undecryptable tells that somebody has written something that cannot be read. The
// chat is empty, because the library does not say which it is.
//
// The library also asks the sender to send it again. So the message itself may still
// come, with the same message_ref. Its dedup key is another one, so both are
// delivered, and the receiver has to replace this one with it.
func undecryptable(self Identity, e *events.DecryptionError) store.Event {
	sender := libsignalgo.NewACIServiceID(e.Sender)
	key := fmt.Sprintf("undecryptable:%s:%d", e.Sender, e.Timestamp)
	return messageEvent(self, Chat{}, sender, e.Timestamp, "undecryptable", key)
}

// Event tells the receiver that something has come that could not be handled. It need
// not have been a message, and nothing is known of it but its time.
func (e LostEnvelope) Event() store.Event {
	ms := uint64(max(0, e.SentAt.UnixMilli()))
	return messageEvent(Identity{}, Chat{}, libsignalgo.EmptyServiceID, ms, "undecryptable", "lost:"+e.ID)
}

// safetyNumberChanged tells that somebody has new keys, usually a new phone. Signal
// gives no time for it, and the library can tell of it several times, also once for
// each id of the person: one a day is enough. So id is the ACI if that is known.
func safetyNumberChanged(self Identity, id libsignalgo.ServiceID, now time.Time) store.Event {
	aci, pni := id.ToACIAndPNI()
	chat := userChat(aci, pni)
	key := fmt.Sprintf("safety_number_changed:%s:%s", chat.User, now.UTC().Format(time.DateOnly))
	e := messageEvent(self, chat, chat.User, uint64(max(0, now.UnixMilli())), "system", key)
	e.Data["system"] = map[string]any{"type": "safety_number_changed"}
	return e
}

var receiptTypes = map[signalpb.ReceiptMessage_Type]string{
	signalpb.ReceiptMessage_DELIVERY: "delivered",
	signalpb.ReceiptMessage_READ:     "read",
	signalpb.ReceiptMessage_VIEWED:   "viewed",
}

// convertReceipt: receipts are always for messages of the account itself.
func convertReceipt(self Identity, e *events.Receipt) []store.Event {
	kind, times := e.Content.GetType(), e.Content.GetTimestamp()
	if receiptTypes[kind] == "" || len(times) == 0 {
		return nil
	}
	refs := make([]any, len(times))
	for i, ms := range times {
		refs[i] = MessageRef(libsignalgo.NewACIServiceID(self.ACI), ms)
	}
	data := authorFields(self, libsignalgo.NewACIServiceID(e.Sender))
	data["type"], data["message_refs"] = receiptTypes[kind], refs
	return []store.Event{{Kind: kindReceipt, DedupKey: hashKey(kindReceipt, int32(kind), e.Sender, times), Data: data}}
}

// convertReadSelf tells which messages the account's user has read on another device.
func convertReadSelf(e *events.ReadSelf) []store.Event {
	refs := []any{}
	for _, m := range e.Messages {
		author := libsignalgo.NewACIServiceID(aciOf(m.GetSenderAci(), m.GetSenderAciBinary()))
		if ref := MessageRef(author, m.GetTimestamp()); ref != "" {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	return []store.Event{{
		Kind: kindReadSelf, DedupKey: hashKey(kindReadSelf, append([]any{e.Timestamp}, refs...)...),
		TS: timeOf(e.Timestamp), Data: map[string]any{"message_refs": refs},
	}}
}

func convertACIFound(e *events.ACIFound) []store.Event {
	aci, pni := idText(e.ACI.UUID), idText(e.PNI.UUID)
	if aci == "" || pni == "" {
		return nil
	}
	return []store.Event{{
		Kind: kindIdentityMerged, DedupKey: kindIdentityMerged + ":" + pni + ":" + aci,
		Data: map[string]any{"pni": pni, "aci": aci},
	}}
}
