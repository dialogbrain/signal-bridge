package session

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/util/variationselector"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// The kinds of what can be sent.
const (
	KindMessage  = "message"
	KindEdit     = "edit"
	KindDelete   = "delete"
	KindReaction = "reaction"
)

const (
	// inlineText is how many bytes of a text Signal's clients put into the message
	// itself. The library's own bridge has the same limit.
	inlineText = 2 << 10
	maxText    = 64 << 10
	maxEmoji   = 64 // bytes: the longest there are have about 40

	maxAhead = time.Hour
	maxAge   = 7 * 24 * time.Hour
)

// BadRequest is why something can never be sent as it is. Code is a fixed word, and
// neither has anything of the content.
type BadRequest struct{ Code, Message string }

func (e *BadRequest) Error() string { return e.Message }

// SendRequest is something to send to a chat.
type SendRequest struct {
	Kind string
	Chat string
	// Timestamp is the time of the message in Unix milliseconds, and its identity:
	// the same one makes a repeated request the same send.
	Timestamp int64
	// ResendUnknown sends again what may have been sent already.
	ResendUnknown bool

	// Of a message and an edit. The text may be empty when there are files.
	Text     string
	Mentions []Mention
	Quote    *Quote
	// Files are fetched and uploaded when the turn of the message has come. Only a
	// message has them.
	Files []File

	// Target is the message that is edited, deleted or reacted to.
	Target Target
	// Of a reaction.
	Emoji  string
	Remove bool
}

// Mention is a place in the text that stands for a person. Start and Length count
// UTF-16 units.
type Mention struct {
	ACI    string `json:"aci"`
	Start  int    `json:"start"`
	Length int    `json:"length"`
}

// Target is a message: its author's ACI and its time.
type Target struct {
	Author    string `json:"author"`
	Timestamp uint64 `json:"timestamp"`
}

// Quote is the message that is answered.
type Quote struct {
	Target
	Text string `json:"text"`
}

// outgoing is a SendRequest that can be sent.
type outgoing struct {
	SendRequest
	chat                      signal.Chat
	targetAuthor, quoteAuthor uuid.UUID
	mentions                  []*signalpb.BodyRange
}

// check returns the request ready to be sent, or a BadRequest.
func (r SendRequest) check(now time.Time) (*outgoing, error) {
	o := &outgoing{SendRequest: r}
	var err error
	if o.chat, err = checkChat(r.Chat); err != nil {
		return nil, err
	}
	sent := time.UnixMilli(r.Timestamp)
	switch {
	case r.Timestamp == 0:
		return nil, &BadRequest{"timestamp_required", "timestamp is missing: the time of the message in Unix milliseconds"}
	case r.Timestamp < 0 || sent.After(now.Add(maxAhead)) || sent.Before(now.Add(-maxAge)):
		return nil, &BadRequest{"bad_timestamp", "timestamp must be at most 1 hour ahead and 7 days old, in Unix milliseconds"}
	}
	if r.Kind != KindMessage {
		if o.targetAuthor, err = checkTarget(r.Target); err != nil {
			return nil, err
		}
	}
	switch r.Kind {
	case KindMessage, KindEdit:
		return o, o.checkText()
	case KindReaction:
		if r.Emoji == "" {
			return nil, &BadRequest{"emoji_required", "emoji is missing, also to remove a reaction"}
		} else if len(r.Emoji) > maxEmoji {
			return nil, &BadRequest{"bad_emoji", "emoji is longer than 64 bytes"}
		}
	}
	return o, nil
}

func checkChat(ref string) (signal.Chat, error) {
	chat, err := signal.ParseChat(ref)
	if err != nil {
		return chat, &BadRequest{"bad_chat", "chat must be signal:u:<aci>, signal:u:PNI:<uuid> or signal:g:<group id>"}
	}
	return chat, nil
}

func checkTarget(t Target) (author uuid.UUID, err error) {
	author, ok := parseACI(t.Author)
	if !ok || t.Timestamp == 0 {
		return author, &BadRequest{"bad_target", "target needs the author's ACI and the timestamp of a message"}
	}
	return author, nil
}

func (o *outgoing) checkText() error {
	switch {
	case strings.TrimSpace(o.Text) == "" && len(o.Files) == 0:
		return &BadRequest{"text_required", "text is missing"}
	case len(o.Text) > maxText:
		return &BadRequest{"text_too_long", "text is longer than 65536 bytes"}
	}
	if o.Quote != nil {
		author, ok := parseACI(o.Quote.Author)
		if !ok || o.Quote.Timestamp == 0 {
			return &BadRequest{"bad_quote", "quote needs the author's ACI and the timestamp of a message"}
		} else if len(o.Quote.Text) > maxText {
			return &BadRequest{"bad_quote", "the text of the quote is longer than 65536 bytes"}
		}
		o.quoteAuthor = author
	}
	return o.checkMentions()
}

// checkMentions makes sure that every mention is inside the text, cuts no character
// in two and overlaps no other. Clients replace these places with names.
func (o *outgoing) checkMentions() error {
	units := utf16.Encode([]rune(o.Text))
	// inside: the place is between two halves of one character.
	inside := func(at int) bool {
		return at > 0 && at < len(units) && utf16.IsSurrogate(rune(units[at])) && units[at] >= 0xDC00
	}
	sorted := slices.SortedFunc(slices.Values(o.Mentions), func(a, b Mention) int { return cmp.Compare(a.Start, b.Start) })
	end := 0
	for _, m := range sorted {
		aci, ok := parseACI(m.ACI)
		if !ok || m.Start < end || m.Length <= 0 || m.Length > len(units)-m.Start || inside(m.Start) || inside(m.Start+m.Length) {
			return &BadRequest{"bad_mentions", "each mention needs an ACI and a place of its own in the text, in UTF-16 units"}
		}
		end = m.Start + m.Length
		o.mentions = append(o.mentions, &signalpb.BodyRange{
			Start: proto.Uint32(uint32(m.Start)), Length: proto.Uint32(uint32(m.Length)),
			AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: aci[:]},
		})
	}
	return nil
}

// parseACI reads an ACI in the form in which events have it.
func parseACI(text string) (uuid.UUID, bool) {
	id, err := uuid.Parse(text)
	return id, err == nil && id != uuid.Nil && id.String() == text
}

// hash tells one content from another. Of the files it has the number, and of each the
// name, the type and whether it is a voice message. It does not have the address: a
// repeated request may name the same file by a freshly signed one.
func (o *outgoing) hash() string {
	type file struct {
		Mime, Name string
		Voice      bool
	}
	files := []file{}
	for _, f := range o.Files {
		files = append(files, file{f.Mime, f.Filename, f.Voice})
	}
	mentions := append([]Mention{}, o.Mentions...) // none is none, however it is written
	// Which cannot fail.
	content, _ := json.Marshal([]any{o.Text, mentions, o.Quote, files, o.Target, o.Emoji, o.Remove})
	return fmt.Sprintf("%x", sha256.Sum256(content))
}

// content makes what the library sends. It has to be made anew for every attempt,
// because the library changes it. files are the uploaded ones.
func (o *outgoing) content(
	ctx context.Context, c signal.Client, t timer, files []*signalpb.AttachmentPointer,
) (*signalpb.Content, error) {
	m := &signalpb.DataMessage{Timestamp: proto.Uint64(uint64(o.Timestamp))}
	switch o.Kind {
	case KindDelete:
		m.Delete = &signalpb.DataMessage_Delete{TargetSentTimestamp: proto.Uint64(o.Target.Timestamp)}
		return signalmeow.WrapDataMessage(m), nil
	case KindReaction:
		m.RequiredProtocolVersion = proto.Uint32(uint32(signalpb.DataMessage_REACTIONS))
		m.Reaction = &signalpb.DataMessage_Reaction{
			Emoji: proto.String(variationselector.FullyQualify(o.Emoji)), Remove: proto.Bool(o.Remove),
			TargetAuthorAciBinary: o.targetAuthor[:], TargetSentTimestamp: proto.Uint64(o.Target.Timestamp),
		}
		return signalmeow.WrapDataMessage(m), nil
	}
	m.BodyRanges, m.Attachments = o.mentions, files
	if o.Text != "" {
		m.Body = proto.String(o.Text)
	}
	if o.Quote != nil {
		m.Quote = &signalpb.DataMessage_Quote{
			Id: proto.Uint64(o.Quote.Timestamp), AuthorAciBinary: o.quoteAuthor[:], Text: proto.String(o.Quote.Text),
			Type: signalpb.DataMessage_Quote_NORMAL.Enum(),
		}
	}
	t.set(m)
	if err := moveLongText(ctx, c, m); err != nil {
		return nil, err
	}
	if o.Kind == KindEdit {
		return signalmeow.WrapEditMessage(&signalpb.EditMessage{
			TargetSentTimestamp: proto.Uint64(o.Target.Timestamp), DataMessage: m,
		}), nil
	}
	return signalmeow.WrapDataMessage(m), nil
}

// moveLongText puts a text that is too long for a message into an attachment, and
// leaves the beginning. The places of mentions go on counting in the whole.
func moveLongText(ctx context.Context, c signal.Client, m *signalpb.DataMessage) error {
	text := m.GetBody()
	if len(text) <= inlineText {
		return nil
	}
	whole, err := c.Upload(ctx, strings.NewReader(text), int64(len(text)))
	if err != nil {
		return fmt.Errorf("upload the long text: %w", err)
	}
	whole.ContentType = proto.String(signal.LongTextType)
	m.Attachments = append([]*signalpb.AttachmentPointer{whole}, m.Attachments...)
	cut := inlineText
	for !utf8.RuneStart(text[cut]) {
		cut--
	}
	m.Body = proto.String(text[:cut])
	return nil
}

// timer is after how long the messages of a chat disappear. version is 0 for a group,
// and as long as nobody has told of one.
type timer struct{ seconds, version uint32 }

// set also tells a version when the timer is off: that is a setting like any other.
func (t timer) set(m *signalpb.DataMessage) {
	if t.seconds > 0 || t.version > 0 {
		m.ExpireTimer = proto.Uint32(t.seconds)
	}
	if t.version > 0 {
		m.ExpireTimerVersion = proto.Uint32(t.version)
	}
}
