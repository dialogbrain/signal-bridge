package signal

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// HistorySource is the Source of every event of a history.
const HistorySource = "history"

// Why no event is made of an item of an archive, besides store.SkippedDamaged.
const (
	// SkippedNoChat: the chat is with nobody and no group, such as Signal's own notes, or
	// the archive tells no id of the person.
	SkippedNoChat   = "no_chat"
	SkippedNoAuthor = "no_author"
	// SkippedNoDate: it has none, or one in the future.
	SkippedNoDate = "no_date"
	// SkippedSystem: a change of the group, a call and the like.
	SkippedSystem = "system"
	SkippedEmpty  = "empty"
	// SkippedReaction: a reaction without an author, a date or an emoji. Its message is
	// there.
	SkippedReaction = "reaction"
)

// The kinds of the chats of a history.
const (
	chatPerson = "person"
	chatGroup  = "group"
	chatSelf   = "self"
)

// maxHistoryAhead is how far the clock of somebody's phone may be ahead.
const maxHistoryAhead = 24 * time.Hour

// HistoryReader makes our events of the items of one archive. They are those that Convert
// makes of messages, and each says "history": true.
type HistoryReader struct {
	self      store.Person
	recipient func(ctx context.Context, id uint64) (*backuppb.Recipient, error)
	ref       func(aci uuid.UUID, p *signalpb.AttachmentPointer, plainHash []byte) string
	now       time.Time

	// known has what was asked of the archive: as many as there are contacts and groups.
	known map[uint64]*member
}

// NewHistoryReader returns the reader of an archive of the account self. recipient finds
// whom the archive names by an id, and ref is MediaRefs.HistoryRef.
func NewHistoryReader(
	self store.Person, recipient func(ctx context.Context, id uint64) (*backuppb.Recipient, error),
	ref func(aci uuid.UUID, p *signalpb.AttachmentPointer, plainHash []byte) string, now time.Time,
) *HistoryReader {
	return &HistoryReader{self: self, recipient: recipient, ref: ref, now: now, known: make(map[uint64]*member)}
}

// member is a person or a group of the archive.
type member struct {
	chat Chat // empty when there can be none
	kind string
	store.Person
	name string
}

// isPerson says whether somebody can have written something.
func (m *member) isPerson() bool { return !m.chat.User.IsEmpty() }

func (h *HistoryReader) member(ctx context.Context, id uint64) (*member, error) {
	if m := h.known[id]; m != nil {
		return m, nil
	}
	r, err := h.recipient(ctx, id)
	if err != nil {
		return nil, err
	}
	m := &member{}
	switch {
	case r.GetSelf() != nil:
		m = h.selfMember()
	case r.GetContact() != nil:
		c := r.GetContact()
		m.ACI, m.PNI = aciOf("", c.GetAci()), aciOf("", c.GetPni())
		if m.ACI == h.self.ACI {
			m = h.selfMember()
			break
		}
		if c.GetE164() != 0 {
			m.Number = fmt.Sprintf("+%d", c.GetE164())
		}
		m.name = archivedName(c)
		if m.ACI != uuid.Nil || m.PNI != uuid.Nil {
			m.chat, m.kind = userChat(m.ACI, m.PNI), chatPerson
		}
	case r.GetGroup() != nil:
		if key := r.GetGroup().GetMasterKey(); len(key) == libsignalgo.GroupMasterKeyLength {
			if id, err := libsignalgo.GroupMasterKey(key).GroupIdentifier(); err == nil {
				m.chat, m.kind = Chat{Group: types.BytesToGroupIdentifier(id)}, chatGroup
				m.name = r.GetGroup().GetSnapshot().GetTitle().GetTitle()
			}
		}
	}
	h.known[id] = m
	return m, nil
}

func (h *HistoryReader) selfMember() *member {
	return &member{chat: userChat(h.self.ACI, h.self.PNI), kind: chatSelf, Person: h.self}
}

// archivedName is what the user calls somebody, or else what they call themselves.
func archivedName(c *backuppb.Contact) string {
	full := func(parts ...string) string { return strings.Join(strings.Fields(strings.Join(parts, " ")), " ") }
	return cmp.Or(
		full(c.GetNickname().GetGiven(), c.GetNickname().GetFamily()),
		full(c.GetSystemGivenName(), c.GetSystemFamilyName()), full(c.GetSystemNickname()),
		full(c.GetProfileGivenName(), c.GetProfileFamilyName()),
	)
}

// Chat names the chat with a recipient of the archive. ok is false when it is to be left
// out, for SkippedNoChat.
func (h *HistoryReader) Chat(ctx context.Context, recipientID uint64) (info store.HistoryChat, ok bool, err error) {
	m, err := h.member(ctx, recipientID)
	if err != nil || m.chat == (Chat{}) {
		return info, false, err
	}
	return store.HistoryChat{Chat: m.chat.String(), Name: m.name, Kind: m.kind}, true, nil
}

// Events makes the events of some items of the chat with a recipient, in their order, and
// counts those it makes none of by reason. An error is that of recipient.
func (h *HistoryReader) Events(
	ctx context.Context, recipientID uint64, items []store.ArchiveItem,
) (list []store.Event, skipped map[string]int64, err error) {
	chat, err := h.member(ctx, recipientID)
	if err != nil {
		return nil, nil, err
	}
	skipped = make(map[string]int64)
	for _, item := range items {
		made, reasons, err := h.item(ctx, chat.chat, item.ChatItem)
		if err != nil {
			return nil, nil, err
		}
		list = append(list, made...)
		for _, reason := range reasons {
			skipped[reason]++
		}
	}
	return list, skipped, nil
}

// item makes the events of one item. A panic on what is in it only leaves it out.
func (h *HistoryReader) item(ctx context.Context, chat Chat, item *backuppb.ChatItem) (list []store.Event, skipped []string, err error) {
	defer func() {
		if recover() != nil {
			list, skipped, err = nil, []string{store.SkippedDamaged}, nil
		}
	}()
	if item == nil {
		return nil, []string{store.SkippedDamaged}, nil
	}
	times := timesOf(item)
	if len(times) == 0 || !h.usable(times[0]) {
		return nil, []string{SkippedNoDate}, nil
	}
	author, err := h.member(ctx, item.GetAuthorId())
	if err != nil {
		return nil, nil, err
	} else if !author.isPerson() {
		return nil, []string{SkippedNoAuthor}, nil
	}
	m, err := h.message(ctx, item)
	if err != nil {
		return nil, nil, err
	} else if m == nil {
		return nil, []string{SkippedSystem}, nil
	}
	first := times[0]
	m.Timestamp = &first
	w := h.written(chat, author, m.plainHashes)
	var e store.Event
	if m.deleted {
		e = w.message(m.DataMessage, "deleted")
	} else if made, ok := w.content(m.DataMessage); ok {
		e = made
	} else {
		return nil, []string{SkippedEmpty}, nil
	}
	if len(item.GetRevisions()) > 0 {
		all := make([]any, len(times))
		for i, ms := range times {
			all[i] = ms
		}
		e.Data["edit_timestamps"] = all
	}
	list = append(list, fromHistory(e, author))

	slices.SortStableFunc(m.reactions, func(a, b *backuppb.Reaction) int { return cmp.Compare(a.GetSortOrder(), b.GetSortOrder()) })
	for _, r := range m.reactions {
		by, err := h.member(ctx, r.GetAuthorId())
		if err != nil {
			return nil, nil, err
		}
		if !by.isPerson() || !h.usable(r.GetSentTimestamp()) || r.GetEmoji() == "" {
			skipped = append(skipped, SkippedReaction)
			continue
		}
		e := h.written(chat, by, nil).reaction(authorName(author.chat.User), first, r.GetEmoji(), false, r.GetSentTimestamp())
		list = append(list, fromHistory(e, by))
	}
	return list, skipped, nil
}

func (h *HistoryReader) usable(ms uint64) bool {
	return ms > 0 && ms <= uint64(h.now.Add(maxHistoryAhead).UnixMilli())
}

// timesOf returns every time the message has had, the first one first.
func timesOf(item *backuppb.ChatItem) []uint64 {
	times := []uint64{item.GetDateSent()}
	for _, r := range item.GetRevisions() {
		times = append(times, r.GetDateSent())
	}
	times = slices.DeleteFunc(times, func(ms uint64) bool { return ms == 0 })
	slices.Sort(times)
	return slices.Compact(times)
}

func (h *HistoryReader) written(chat Chat, author *member, plainHashes map[*signalpb.AttachmentPointer][]byte) written {
	return written{
		self: Identity{ACI: h.self.ACI, PNI: h.self.PNI}, chat: chat, author: author.chat.User,
		ref: func(p *signalpb.AttachmentPointer) string { return h.ref(h.self.ACI, p, plainHashes[p]) },
	}
}

// fromHistory adds what the archive knows of the author, and that it is of a history.
func fromHistory(e store.Event, author *member) store.Event {
	e.Source = HistorySource
	e.Data["history"] = true
	e.Data["author_aci"], e.Data["author_pni"] = idText(author.ACI), idText(author.PNI)
	e.Data["author_number"], e.Data["author_name"] = author.Number, author.name
	return e
}
