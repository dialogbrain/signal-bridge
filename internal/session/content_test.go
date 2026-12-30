package session

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"
)

func TestTimestampRequired(t *testing.T) {
	now := time.UnixMilli(sentAt)
	for ts, code := range map[int64]string{
		0:                                 "timestamp_required",
		-1:                                "bad_timestamp",
		now.Add(maxAhead).UnixMilli():     "",
		now.Add(maxAhead).UnixMilli() + 1: "bad_timestamp",
		now.Add(-maxAge).UnixMilli():      "",
		now.Add(-maxAge).UnixMilli() - 1:  "bad_timestamp",
		1<<63 - 1:                         "bad_timestamp",
	} {
		_, err := helloTo(peerChat, ts).check(now)
		if code == "" {
			must(t, err)
		} else {
			wantBad(t, err, code)
		}
	}
	// Nothing is begun for it.
	r := newSendRig(t)
	_, err := r.SendContent(context.Background(), "a", helloTo(peerChat, 0))
	wantBad(t, err, "timestamp_required")
	_, err = r.Sent(context.Background(), "a", peerChat, KindMessage, 0)
	wantErr(t, err, ErrUnknownSend)
}

func TestBadRequests(t *testing.T) {
	r := newSendRig(t)
	target := Target{r.aci.String(), 1}
	mention := func(text string, m ...Mention) func(*SendRequest) {
		return func(req *SendRequest) { req.Text, req.Mentions = text, m }
	}
	for name, c := range map[string]struct {
		change func(req *SendRequest)
		code   string // "" when it is fine
	}{
		"chat":               {func(req *SendRequest) { req.Chat = peerACI }, "bad_chat"},
		"no text":            {func(req *SendRequest) { req.Text = "" }, "text_required"},
		"blank text":         {func(req *SendRequest) { req.Text = " \n" }, "text_required"},
		"only an attachment": {func(req *SendRequest) { req.Text, req.Attachments = "", []*signalpb.AttachmentPointer{{}} }, ""},
		"longest text":       {func(req *SendRequest) { req.Text = strings.Repeat("a", 65536) }, ""},
		"too long a text":    {func(req *SendRequest) { req.Text = strings.Repeat("a", 65537) }, "text_too_long"},

		"quote without a time": {func(req *SendRequest) { req.Quote = &Quote{Target: Target{peerACI, 0}} }, "bad_quote"},
		"quote without author": {func(req *SendRequest) { req.Quote = &Quote{Target: Target{"", 1}} }, "bad_quote"},
		"longest quote":        {func(req *SendRequest) { req.Quote = &Quote{Target{peerACI, 1}, strings.Repeat("a", 65536)} }, ""},
		"too long quote":       {func(req *SendRequest) { req.Quote = &Quote{Target{peerACI, 1}, strings.Repeat("a", 65537)} }, "bad_quote"},
		"quote without text":   {func(req *SendRequest) { req.Quote = &Quote{Target: Target{peerACI, 1}} }, ""},

		"mentions":              {mention("👍￼￼", Mention{peerACI, 3, 1}, Mention{peerACI, 2, 1}), ""},
		"mention of nobody":     {mention("￼", Mention{"", 0, 1}), "bad_mentions"},
		"mention after the end": {mention("￼", Mention{peerACI, 0, 2}), "bad_mentions"},
		"mention far away":      {mention("￼", Mention{peerACI, 1<<63 - 1, 1}), "bad_mentions"},
		"mention without end":   {mention("￼", Mention{peerACI, 0, 1<<63 - 1}), "bad_mentions"},
		"mention before":        {mention("￼", Mention{peerACI, -1, 1}), "bad_mentions"},
		"empty mention":         {mention("￼", Mention{peerACI, 0, 0}), "bad_mentions"},
		"mentions overlap":      {mention("abc", Mention{peerACI, 0, 2}, Mention{peerACI, 1, 1}), "bad_mentions"},
		"half a character":      {mention("👍a", Mention{peerACI, 1, 1}), "bad_mentions"},
		"to half a character":   {mention("a👍", Mention{peerACI, 0, 2}), "bad_mentions"},

		"edit": {func(req *SendRequest) { req.Kind, req.Target = KindEdit, target }, ""},
		"edit without text": {
			func(req *SendRequest) { req.Kind, req.Target, req.Text = KindEdit, target, "" }, "text_required",
		},
		"edit of nothing": {func(req *SendRequest) { req.Kind = KindEdit }, "bad_target"},
		"edit of another's": {
			func(req *SendRequest) { req.Kind, req.Target = KindEdit, Target{peerACI, 1} }, "not_own_message",
		},
		"delete": {func(req *SendRequest) { req.Kind, req.Target = KindDelete, target }, ""},
		"delete without a time": {
			func(req *SendRequest) { req.Kind, req.Target = KindDelete, Target{r.aci.String(), 0} }, "bad_target",
		},
		"delete another's": {
			func(req *SendRequest) { req.Kind, req.Target = KindDelete, Target{peerACI, 1} }, "not_own_message",
		},
		"react to another's": {
			func(req *SendRequest) { req.Kind, req.Target, req.Emoji = KindReaction, Target{peerACI, 1}, "👍" }, "",
		},
		"longest emoji": {
			func(req *SendRequest) {
				req.Kind, req.Target, req.Emoji = KindReaction, target, strings.Repeat("a", 64)
			}, "",
		},
		"too long an emoji": {
			func(req *SendRequest) {
				req.Kind, req.Target, req.Emoji = KindReaction, target, strings.Repeat("a", 65)
			}, "bad_emoji",
		},
		"react with nothing": {
			func(req *SendRequest) { req.Kind, req.Target, req.Remove = KindReaction, target, true }, "emoji_required",
		},
	} {
		t.Run(name, func(t *testing.T) {
			r.pass(time.Second)
			req := helloTo(peerChat, r.now().UnixMilli())
			c.change(&req)
			_, err := r.SendContent(context.Background(), "a", req)
			if c.code == "" {
				must(t, err)
				return
			}
			wantBad(t, err, c.code)
		})
	}
}

// The limit is where the library's own bridge has it.
func TestLongText(t *testing.T) {
	r := newSendRig(t)
	var uploaded string
	r.set(func(h *hooks) {
		h.upload = func(_ context.Context, content []byte) (*signalpb.AttachmentPointer, error) {
			uploaded = string(content)
			return &signalpb.AttachmentPointer{Size: proto.Uint32(uint32(len(content)))}, nil
		}
	})
	a := func(n int) string { return strings.Repeat("a", n) }
	n := 0
	for name, c := range map[string]struct {
		text  string
		begin int // how much of it is in the message
	}{
		"at the limit":                    {a(2048), 2048},
		"one over it":                     {a(2049), 2048},
		"ends with a character of 4":      {a(2044) + "👍", 2048},
		"4 bytes, 3 of them inside":       {a(2045) + "👍", 2045},
		"4 bytes, 1 of them inside":       {a(2047) + "👍", 2047},
		"3 bytes, 2 of them inside":       {a(2046) + "€", 2046},
		"2 bytes, 1 of them inside":       {a(2047) + "é", 2047},
		"a character right after it":      {a(2048) + "👍", 2048},
		"much longer, all of it in parts": {strings.Repeat("€", 20000), 2046},
	} {
		for _, kind := range []string{KindMessage, KindEdit} {
			n++
			uploaded = ""
			req := helloTo(peerChat, sentAt+int64(n))
			req.Kind, req.Text, req.Target = kind, c.text, Target{r.aci.String(), 1}
			req.Mentions = []Mention{{peerACI, 1500, 1}}
			req.Quote = &Quote{Target: Target{peerACI, 9}, Text: "?"}
			r.want(t, req, "sent", "")
			m := dataOf(r.contents(t, n)[n-1])
			if m.GetBody() != c.text[:c.begin] || !utf8.ValidString(m.GetBody()) {
				t.Errorf("%s: %d bytes in the message, want %d", name, len(m.GetBody()), c.begin)
			}
			long := c.begin < len(c.text)
			if long != (uploaded == c.text) || long != (len(m.GetAttachments()) == 1) {
				t.Errorf("%s: uploaded %d bytes, %d attachments", name, len(uploaded), len(m.GetAttachments()))
			}
			if long && m.GetAttachments()[0].GetContentType() != "text/x-signal-plain" {
				t.Errorf("%s: attachment %v", name, m.GetAttachments()[0])
			}
			if len(m.GetBodyRanges()) != 1 || m.GetBodyRanges()[0].GetStart() != 1500 || m.GetQuote().GetId() != 9 {
				t.Errorf("%s: mentions %v, quote %v", name, m.GetBodyRanges(), m.GetQuote())
			}
		}
	}
}

func TestLongTextThatIsNotUploaded(t *testing.T) {
	r := newSendRig(t)
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) { return nil, errNoAnswer }
	})
	req := hello()
	req.Text = strings.Repeat("a", 2049)
	r.want(t, req, "failed", "network")
	r.contents(t, 0)
}

func TestContents(t *testing.T) {
	r := newSendRig(t)
	aci := func(text string) []byte { id, _ := parseACI(text); return id[:] }
	common := func(m *signalpb.DataMessage) *signalpb.DataMessage {
		m.Timestamp = proto.Uint64(uint64(sentAt))
		return m
	}
	photo := func() []*signalpb.AttachmentPointer {
		return []*signalpb.AttachmentPointer{{ContentType: proto.String("image/png")}}
	}
	for name, c := range map[string]struct {
		req  SendRequest
		want *signalpb.Content
	}{
		"text with a quote and a mention": {
			SendRequest{
				Kind: KindMessage, Text: "hi \uFFFC", Mentions: []Mention{{peerACI, 3, 1}},
				Quote: &Quote{Target: Target{peerACI, 9}, Text: "?"},
			},
			&signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: common(&signalpb.DataMessage{
				Body: proto.String("hi \uFFFC"),
				BodyRanges: []*signalpb.BodyRange{{
					Start: proto.Uint32(3), Length: proto.Uint32(1),
					AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: aci(peerACI)},
				}},
				Quote: &signalpb.DataMessage_Quote{
					Id: proto.Uint64(9), AuthorAciBinary: aci(peerACI), Text: proto.String("?"),
					Type: signalpb.DataMessage_Quote_NORMAL.Enum(),
				},
			})}},
		},
		"file without a text": {
			SendRequest{Kind: KindMessage, Attachments: photo()},
			&signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: common(&signalpb.DataMessage{Attachments: photo()})}},
		},
		"edit": {
			SendRequest{Kind: KindEdit, Text: "better", Target: Target{r.aci.String(), 7}},
			&signalpb.Content{Content: &signalpb.Content_EditMessage{EditMessage: &signalpb.EditMessage{
				TargetSentTimestamp: proto.Uint64(7), DataMessage: common(&signalpb.DataMessage{Body: proto.String("better")}),
			}}},
		},
		"delete": {
			SendRequest{Kind: KindDelete, Target: Target{r.aci.String(), 7}},
			&signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: common(&signalpb.DataMessage{
				Delete: &signalpb.DataMessage_Delete{TargetSentTimestamp: proto.Uint64(7)},
			})}},
		},
		"reaction": { // which other clients take only in its full form
			SendRequest{Kind: KindReaction, Target: Target{peerACI, 7}, Emoji: "❤", Remove: true},
			&signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: common(&signalpb.DataMessage{
				RequiredProtocolVersion: proto.Uint32(uint32(signalpb.DataMessage_REACTIONS)),
				Reaction: &signalpb.DataMessage_Reaction{
					Emoji: proto.String("❤\uFE0F"), Remove: proto.Bool(true),
					TargetAuthorAciBinary: aci(peerACI), TargetSentTimestamp: proto.Uint64(7),
				},
			})}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c.req.Chat, c.req.Timestamp = "signal:u:"+newID(), sentAt
			got := r.want(t, c.req, "sent", "")
			if isMessage := c.req.Kind == KindMessage || c.req.Kind == KindEdit; (got.MessageRef != "") != isMessage {
				t.Errorf("message_ref = %q", got.MessageRef)
			}
			r.sentMu.Lock()
			defer r.sentMu.Unlock()
			if sent := r.sent[len(r.sent)-1]; !proto.Equal(sent, c.want) {
				t.Errorf("sent %v\nwant %v", sent, c.want)
			}
		})
	}
}

// Every difference counts, but for what is new whenever a file is uploaded, and how
// nothing is written.
func TestHash(t *testing.T) {
	file := func(key, name string) []*signalpb.AttachmentPointer {
		return []*signalpb.AttachmentPointer{{Key: []byte(key), FileName: &name}}
	}
	base := SendRequest{Text: "a", Attachments: file("1", "a")}
	hash := func(change func(*SendRequest)) string {
		req := base
		change(&req)
		return (&outgoing{SendRequest: req}).hash()
	}
	seen := map[string]string{}
	for name, change := range map[string]func(*SendRequest){
		"base":          func(*SendRequest) {},
		"text":          func(r *SendRequest) { r.Text = "b" },
		"mention":       func(r *SendRequest) { r.Mentions = []Mention{{peerACI, 0, 1}} },
		"quote":         func(r *SendRequest) { r.Quote = &Quote{Target: Target{peerACI, 1}} },
		"text of quote": func(r *SendRequest) { r.Quote = &Quote{Target: Target{peerACI, 1}, Text: "a"} },
		"file":          func(r *SendRequest) { r.Attachments = file("1", "b") },
		"target":        func(r *SendRequest) { r.Target = Target{peerACI, 1} },
		"emoji":         func(r *SendRequest) { r.Emoji = "a" },
		"remove":        func(r *SendRequest) { r.Remove = true },
	} {
		h := hash(change)
		if other, taken := seen[h]; taken {
			t.Errorf("%s and %s have the same hash", name, other)
		}
		seen[h] = name
	}
	same := hash(func(r *SendRequest) {
		r.Attachments, r.Mentions, r.ResendUnknown = file("2", "a"), []Mention{}, true
	})
	if seen[same] != "base" {
		t.Error("the hash has something the caller has not chosen")
	}
}

func TestSendResultAsJSON(t *testing.T) {
	for want, r := range map[string]SendResult{
		`{"state":"sent","message_ref":"signal:x:1","timestamp":1,"delivered":2,"missed":1,"error":""}`: {
			State: "sent", MessageRef: "signal:x:1", Timestamp: 1, Delivered: 2, Missed: 1,
		},
		`{"state":"failed","message_ref":"","timestamp":1,"delivered":0,"missed":0,"error":"rate_limited","retry_after":30}`: {
			State: "failed", Timestamp: 1, Error: "rate_limited", RetryAfter: 30,
		},
	} {
		if got, err := json.Marshal(r); err != nil || string(got) != want {
			t.Errorf("JSON = %s, %v, want %s", got, err, want)
		}
	}
}
