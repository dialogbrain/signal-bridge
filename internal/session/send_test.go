package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	peerACI   = "11111111-1111-4111-8111-111111111111"
	peerChat  = "signal:u:" + peerACI
	otherChat = "signal:u:22222222-2222-4222-8222-222222222222"
	groupChat = "signal:g:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	sentAt    = int64(1735689600000) // the rig's time
)

// sendRig is a rig with the connected account "a", whose sends are kept.
type sendRig struct {
	*rig
	aci uuid.UUID

	sentMu sync.Mutex
	sent   []*signalpb.Content
}

func newSendRig(t *testing.T) *sendRig {
	t.Helper()
	r := &sendRig{rig: newRig(t)}
	r.aci = r.linked(t, "a")
	r.connect(t, "a")
	r.answer(signal.Outcome{Delivered: 1}, nil)
	r.groupIs(signal.Group{Members: []uuid.UUID{r.aci}})
	return r
}

// answer makes this the end of every send.
func (r *sendRig) answer(o signal.Outcome, err error) {
	r.set(func(h *hooks) {
		h.send = func(_ context.Context, _ string, content *signalpb.Content) (signal.Outcome, error) {
			r.keep(content)
			return o, err
		}
	})
}

func (r *sendRig) keep(content *signalpb.Content) {
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	r.sent = append(r.sent, proto.Clone(content).(*signalpb.Content))
}

func (r *sendRig) groupIs(g signal.Group) {
	r.set(func(h *hooks) {
		h.group = func(context.Context, string, uint32) (*signal.Group, error) { return &g, nil }
	})
}

// contents returns what was sent, of which there must be n.
func (r *sendRig) contents(t *testing.T, n int) []*signalpb.Content {
	t.Helper()
	r.sentMu.Lock()
	defer r.sentMu.Unlock()
	if len(r.sent) != n {
		t.Fatalf("sent %d times, want %d", len(r.sent), n)
	}
	return r.sent
}

// dataOf is the text of a message or of an edit.
func dataOf(c *signalpb.Content) *signalpb.DataMessage {
	if edit := c.GetEditMessage(); edit != nil {
		return edit.GetDataMessage()
	}
	return c.GetDataMessage()
}

func hello() SendRequest {
	return SendRequest{Kind: KindMessage, Chat: peerChat, Timestamp: sentAt, Text: "hello"}
}

func helloTo(chat string, timestamp int64) SendRequest {
	req := hello()
	req.Chat, req.Timestamp = chat, timestamp
	return req
}

func (r *sendRig) want(t *testing.T, req SendRequest, state, code string) SendResult {
	t.Helper()
	got, err := r.SendContent(context.Background(), "a", req)
	must(t, err)
	r.wantResult(t, got, state, code)
	return got
}

func (r *sendRig) wantResult(t *testing.T, got SendResult, state, code string) {
	t.Helper()
	if got.State != state || got.Error != code {
		t.Errorf("result = %+v, want %s %q", got, state, code)
	}
}

func (r *sendRig) wantStored(t *testing.T, req SendRequest, state, code string) {
	t.Helper()
	got, err := r.Sent(context.Background(), "a", req.Chat, req.Kind, req.Timestamp)
	must(t, err)
	r.wantResult(t, got, state, code)
}

func (r *sendRig) waitStored(t *testing.T, req SendRequest, state, code string) {
	t.Helper()
	waitUntil(t, "the send is stored as "+state, func() bool {
		got, err := r.Sent(context.Background(), "a", req.Chat, req.Kind, req.Timestamp)
		return err == nil && got.State == state && got.Error == code
	})
}

func (r *sendRig) waitLogged(t *testing.T, message string, times int) {
	t.Helper()
	waitUntil(t, "the log says "+message, func() bool { return strings.Count(r.logs.String(), message) == times })
}

func wantBad(t *testing.T, err error, code string) {
	t.Helper()
	var bad *BadRequest
	if !errors.As(err, &bad) || bad.Code != code || bad.Message == "" {
		t.Errorf("error = %#v, want a BadRequest %s", err, code)
	}
}

// inFlight makes every send wait until it is released with its answer.
type inFlight struct {
	started chan string // the chat
	release chan error
}

func (r *sendRig) hold() inFlight {
	f := inFlight{started: make(chan string, 100), release: make(chan error)}
	r.set(func(h *hooks) {
		h.send = func(_ context.Context, chat string, content *signalpb.Content) (signal.Outcome, error) {
			r.keep(content)
			f.started <- chat
			if err := <-f.release; err != nil {
				return signal.Outcome{}, err
			}
			return signal.Outcome{Delivered: 1}, nil
		}
	})
	return f
}

type sendAnswer struct {
	SendResult
	err error
}

func (r *sendRig) sending(req SendRequest) <-chan sendAnswer {
	return inBackground(func() sendAnswer {
		result, err := r.SendContent(context.Background(), "a", req)
		return sendAnswer{result, err}
	})
}

func TestSendResult(t *testing.T) {
	r := newSendRig(t)
	got := r.want(t, hello(), "sent", "")
	want := SendResult{
		State: "sent", MessageRef: fmt.Sprintf("signal:%s:%d", r.aci, sentAt), Timestamp: sentAt, Delivered: 1,
	}
	if got != want {
		t.Errorf("result = %+v, want %+v", got, want)
	}
	if m := r.contents(t, 1)[0].GetDataMessage(); m.GetBody() != "hello" || m.GetTimestamp() != uint64(sentAt) || m.ExpireTimer != nil {
		t.Errorf("sent %v", m)
	}
}

func TestGroupIsRefreshedBeforeSend(t *testing.T) {
	r := newSendRig(t)
	must(t, r.db.Note(context.Background(), "a", groupChat, 3, 0, 0))
	joined := uuid.New()
	members := []uuid.UUID{r.aci, uuid.New()} // what is known until revision 3 is asked for
	r.set(func(h *hooks) {
		h.group = func(_ context.Context, id string, minRevision uint32) (*signal.Group, error) {
			if minRevision == 3 {
				members = append(members, joined)
			}
			return &signal.Group{ID: id, Revision: minRevision, Members: members}, nil
		}
		h.send = func(context.Context, string, *signalpb.Content) (signal.Outcome, error) {
			return signal.Outcome{Delivered: len(members) - 1}, nil
		}
	})
	r.takeCalls()
	if got := r.want(t, helloTo(groupChat, sentAt), "sent", ""); got.Delivered != 2 {
		t.Errorf("result = %+v, want 2 delivered", got)
	}
	r.wantCalls(t, "group 3", "send")
}

// Members can tell of any revision: that must not close the group to the account.
func TestRevisionNobodyHas(t *testing.T) {
	r := newSendRig(t)
	must(t, r.db.NoteRevision(context.Background(), "a", groupChat, 1<<32-1))
	r.set(func(h *hooks) {
		h.group = func(_ context.Context, _ string, minRevision uint32) (*signal.Group, error) {
			if minRevision > 3 {
				return nil, signal.ErrOldGroup
			}
			return &signal.Group{Revision: 3, Members: []uuid.UUID{r.aci}}, nil
		}
	})
	r.takeCalls()
	r.want(t, helloTo(groupChat, sentAt), "sent", "")
	r.wantCalls(t, "group 4294967295", "group 0", "send")
}

// Whoever tells of such a revision again and again must not make every send ask
// Signal's server.
func TestRevisionNobodyHasIsAskedForOnceAMinute(t *testing.T) {
	r := newSendRig(t)
	ctx := context.Background()
	server := uint32(3)
	r.set(func(h *hooks) {
		h.group = func(_ context.Context, _ string, minRevision uint32) (*signal.Group, error) {
			if minRevision > server {
				return nil, signal.ErrOldGroup
			}
			return &signal.Group{Revision: server, Members: []uuid.UUID{r.aci}}, nil
		}
	})
	ts := sentAt
	step := func(noted uint32, calls ...string) {
		t.Helper()
		if noted > 0 {
			must(t, r.db.NoteRevision(ctx, "a", groupChat, noted))
		}
		r.takeCalls()
		ts++
		r.want(t, helloTo(groupChat, ts), "sent", "")
		r.wantCalls(t, append(calls, "send")...)
	}
	step(100, "group 100", "group 0")
	if noted, err := r.db.Chat(ctx, "a", groupChat); err != nil || noted.Revision != 3 {
		t.Errorf("noted %+v, %v, want the server's revision 3", noted, err)
	}
	step(0, "group 3")
	step(100, "group 0")
	step(200, "group 0") // no more likely than 100
	r.pass(59 * time.Second)
	step(100, "group 0")
	store.TestExec(t, r.db, `UPDATE chats SET revision = 3`)
	server = 4 // a real change in the meantime
	step(4, "group 4")
	r.pass(2 * time.Second)
	step(100, "group 100", "group 0")

	// Of another group nothing is known.
	other := "signal:g:AQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	must(t, r.db.NoteRevision(ctx, "a", other, 100))
	r.takeCalls()
	r.want(t, helloTo(other, sentAt), "sent", "")
	r.wantCalls(t, "group 100", "group 0", "send")
}

// The false revision hides the real one: it must not be lost with it.
func TestRevisionNotedWhileAFalseOneIsLowered(t *testing.T) {
	r := newSendRig(t)
	ctx := context.Background()
	must(t, r.db.NoteRevision(ctx, "a", groupChat, 100))
	server := uint32(3)
	r.set(func(h *hooks) {
		h.group = func(_ context.Context, _ string, minRevision uint32) (*signal.Group, error) {
			group := &signal.Group{Revision: server, Members: []uuid.UUID{r.aci}}
			if minRevision == 0 && server == 3 {
				server = 5
				return group, r.db.NoteRevision(ctx, "a", groupChat, 5)
			} else if minRevision > server {
				return nil, signal.ErrOldGroup
			}
			return group, nil
		}
	})
	r.takeCalls()
	r.want(t, helloTo(groupChat, sentAt), "sent", "")
	r.wantCalls(t, "group 100", "group 0", "send")
	r.want(t, helloTo(groupChat, sentAt+1), "sent", "")
	r.wantCalls(t, "group 100", "group 0", "send") // the server is asked, and has 5
	if noted, err := r.db.Chat(ctx, "a", groupChat); err != nil || noted.Revision != 5 {
		t.Errorf("noted %+v, %v, want revision 5", noted, err)
	}
}

func TestTimerGoesWithEveryKind(t *testing.T) {
	r := newSendRig(t)
	must(t, r.db.Note(context.Background(), "a", peerChat, 0, 60, 7))
	must(t, r.db.Note(context.Background(), "a", otherChat, 0, 0, 8)) // switched off
	must(t, r.db.Note(context.Background(), "a", groupChat, 1, 60, 0))
	r.groupIs(signal.Group{Members: []uuid.UUID{r.aci}, Timer: 90}) // changed since the last message
	kinds := map[string]func(req SendRequest) SendRequest{
		"text": func(req SendRequest) SendRequest { return req },
		"edit": func(req SendRequest) SendRequest {
			req.Kind, req.Target = KindEdit, Target{r.aci.String(), 1}
			return req
		},
	}
	ts, n := sentAt, 0
	for chat, want := range map[string]*signalpb.DataMessage{
		peerChat:  {ExpireTimer: proto.Uint32(60), ExpireTimerVersion: proto.Uint32(7)},
		otherChat: {ExpireTimer: proto.Uint32(0), ExpireTimerVersion: proto.Uint32(8)},
		groupChat: {ExpireTimer: proto.Uint32(90)},
	} {
		for kind, make := range kinds {
			ts, n = ts+1, n+1
			r.want(t, make(helloTo(chat, ts)), "sent", "")
			m := dataOf(r.contents(t, n)[n-1])
			got := &signalpb.DataMessage{ExpireTimer: m.ExpireTimer, ExpireTimerVersion: m.ExpireTimerVersion}
			if !proto.Equal(got, want) {
				t.Errorf("%s to %s: %v, want %v", kind, chat, got, want)
			}
		}
	}
}

func TestSentIsNotSentAgain(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{Delivered: 2, Missed: 1}, nil)
	first := r.want(t, hello(), "sent", "")
	r.answer(signal.Outcome{}, errNoAnswer)
	again := hello()
	again.ResendUnknown = true
	if second := r.want(t, again, "sent", ""); second != first {
		t.Errorf("result = %+v, want %+v again", second, first)
	}
	r.contents(t, 1)
}

func TestTwentyAtOnceAreOneSend(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	var answers []<-chan sendAnswer
	for range 20 {
		answers = append(answers, r.sending(hello()))
	}
	waitFor(t, f.started, "the send")
	running, sent := 0, 0
	results := make(chan sendAnswer, 20)
	for _, a := range answers {
		go func() { results <- <-a }()
	}
	for range 19 { // they do not wait for the one that sends
		a := waitFor(t, results, "an answer")
		must(t, a.err)
		if a.State == "in_progress" {
			running++
		}
	}
	send(t, f.release, nil, "the send to be answered")
	if a := waitFor(t, results, "the answer of the send"); a.State == "sent" {
		sent++
	}
	if running != 19 || sent != 1 {
		t.Errorf("%d in progress and %d sent, want 19 and 1", running, sent)
	}
	r.contents(t, 1)
}

func TestRunningIsInProgress(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	first := r.sending(hello())
	waitFor(t, f.started, "the send")
	r.want(t, hello(), "in_progress", "")
	r.wantStored(t, hello(), "in_progress", "")
	send(t, f.release, nil, "the send to be answered")
	r.wantResult(t, waitFor(t, first, "the first").SendResult, "sent", "")
	r.wantStored(t, hello(), "sent", "")
}

func TestFailedIsSentAgainWithTheSameTime(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, &signal.RateLimited{RetryAfter: 1500 * time.Millisecond})
	if got := r.want(t, hello(), "failed", "rate_limited"); got.RetryAfter != 2 {
		t.Errorf("result = %+v, want to retry after 2 seconds", got)
	}
	r.answer(signal.Outcome{Delivered: 1}, nil)
	if got := r.want(t, hello(), "sent", ""); got.RetryAfter != 0 {
		t.Errorf("result = %+v, want nothing left of the first", got)
	}
	for _, c := range r.contents(t, 2) {
		if c.GetDataMessage().GetTimestamp() != uint64(sentAt) {
			t.Errorf("sent %v, want the time %d", c, sentAt)
		}
	}
	r.wantStored(t, hello(), "sent", "")
}

func TestUnknownIsAnsweredNotResent(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, errNoAnswer)
	r.want(t, hello(), "unknown", "network")
	r.answer(signal.Outcome{Delivered: 1}, nil)
	r.want(t, hello(), "unknown", "network")
	r.contents(t, 1)
	again := hello()
	again.ResendUnknown = true
	r.want(t, again, "sent", "")
	if got := r.contents(t, 2)[1].GetDataMessage().GetTimestamp(); got != uint64(sentAt) {
		t.Errorf("time = %d, want %d", got, sentAt)
	}
}

// The first attempt may have reached somebody, whatever becomes of the second.
func TestUnknownDoesNotBecomeFailed(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, errNoAnswer)
	r.want(t, hello(), "unknown", "network")
	r.answer(signal.Outcome{}, &signal.RateLimited{})
	again := hello()
	again.ResendUnknown = true
	r.want(t, again, "unknown", "rate_limited")
	r.wantStored(t, hello(), "unknown", "rate_limited")
}

func TestPartialGroupIsSentWithMissed(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{Delivered: 2, Missed: 1}, nil)
	if got := r.want(t, helloTo(groupChat, sentAt), "sent", ""); got.Delivered != 2 || got.Missed != 1 {
		t.Errorf("result = %+v, want 2 delivered and 1 missed", got)
	}
}

func TestNobodyGotItIsFailed(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, fmt.Errorf("all of them: %w", signalmeow.ErrUnregisteredUser))
	r.want(t, helloTo(groupChat, sentAt), "failed", "unregistered")
	r.want(t, hello(), "failed", "unregistered")
}

func TestGroupOfOneIsSent(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, nil)
	if got := r.want(t, helloTo(groupChat, sentAt), "sent", ""); got.Delivered != 0 || got.Missed != 0 {
		t.Errorf("result = %+v, want nobody", got)
	}
}

func TestWhoMayWriteToAGroup(t *testing.T) {
	r := newSendRig(t)
	me := []uuid.UUID{r.aci}
	target := Target{r.aci.String(), 1}
	reaction := SendRequest{Kind: KindReaction, Target: target, Emoji: "👍"}
	edit := SendRequest{Kind: KindEdit, Target: target, Text: "better"}
	deletion := SendRequest{Kind: KindDelete, Target: target}
	for i, c := range []struct {
		group       signal.Group
		req         SendRequest
		state, code string
	}{
		{signal.Group{Members: []uuid.UUID{uuid.New()}}, hello(), "failed", "not_in_group"},
		{signal.Group{Members: me, AdminsOnly: true}, hello(), "failed", "admins_only"},
		{signal.Group{Members: me, AdminsOnly: true}, edit, "failed", "admins_only"},
		{signal.Group{Members: me, AdminsOnly: true}, reaction, "sent", ""},
		{signal.Group{Members: me, AdminsOnly: true}, deletion, "sent", ""},
		{signal.Group{Members: me, AdminsOnly: true, Admins: me}, hello(), "sent", ""},
		{signal.Group{Members: me, Ended: true}, hello(), "failed", "refused"},
	} {
		r.groupIs(c.group)
		r.takeCalls()
		c.req.Chat, c.req.Timestamp = groupChat, sentAt+int64(i)
		r.want(t, c.req, c.state, c.code)
		if sent := slices.Contains(r.takeCalls(), "send"); sent != (c.state == "sent") {
			t.Errorf("%d: sent = %v", i, sent)
		}
	}
}

func TestOtherContentWithTheSameTime(t *testing.T) {
	r := newSendRig(t)
	r.want(t, hello(), "sent", "")
	other := hello()
	other.Text = "bye"
	_, err := r.SendContent(context.Background(), "a", other)
	wantErr(t, err, ErrTimestampReused)

	// A reaction of the same millisecond is something else.
	r.want(t, SendRequest{
		Kind: KindReaction, Chat: peerChat, Timestamp: sentAt, Target: Target{peerACI, 1}, Emoji: "👍",
	}, "sent", "")
	r.contents(t, 2)
}

func TestCallerGoneStillFinishes(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	ctx, leave := context.WithCancel(context.Background())
	answer := inBackground(func() error {
		_, err := r.SendContent(ctx, "a", hello())
		return err
	})
	waitFor(t, f.started, "the send")
	leave()
	wantErr(t, waitFor(t, answer, "the end of the wait"), context.Canceled)
	send(t, f.release, nil, "the send to be answered")
	waitUntil(t, "the outcome is stored", func() bool {
		got, err := r.Sent(context.Background(), "a", peerChat, KindMessage, sentAt)
		return err == nil && got.State == "sent"
	})
}

func TestNoAnswerInTime(t *testing.T) {
	for name, c := range map[string]struct {
		late        error
		state, code string
	}{
		"then it was sent":    {nil, "sent", ""},
		"then it was not":     {signalmeow.ErrUnregisteredUser, "failed", "unregistered"},
		"then nobody can say": {errNoAnswer, "unknown", "timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSendRig(t)
			f := r.hold()
			answer := r.sending(hello())
			waitFor(t, f.started, "the send")
			next := r.sending(helloTo(peerChat, sentAt+1))
			send(t, r.sendOver, time.Time{}, "a limit of the send")
			// Which of the two has met its limit is not known here.
			var first sendAnswer
			select {
			case first = <-answer:
			case a := <-next:
				r.wantResult(t, a.SendResult, "failed", "timeout")
				send(t, r.sendOver, time.Time{}, "the limit of the other")
				first = waitFor(t, answer, "the answer")
				next = nil
			}
			r.wantResult(t, first.SendResult, "unknown", "timeout")
			r.wantStored(t, hello(), "unknown", "timeout")
			if next != nil { // it does not wait any longer
				waitFor(t, f.started, "the next send of the chat")
				send(t, f.release, c.late, "one of them to be answered")
			}
			send(t, f.release, c.late, "the first to be answered")
			waitUntil(t, "the late answer is stored", func() bool {
				got, err := r.Sent(context.Background(), "a", peerChat, KindMessage, sentAt)
				return err == nil && got.State == c.state && got.Error == c.code
			})
			if next != nil {
				waitFor(t, next, "the next")
			}
		})
	}
}

// The caller is answered after a minute, but the send is not cut in the middle.
func TestBegunSendIsNotCutAtOnce(t *testing.T) {
	r := newSendRig(t)
	started, cut := make(chan struct{}), make(chan struct{})
	r.set(func(h *hooks) {
		h.send = func(ctx context.Context, _ string, _ *signalpb.Content) (signal.Outcome, error) {
			close(started)
			<-ctx.Done()
			close(cut)
			return signal.Outcome{}, ctx.Err()
		}
	})
	answer := r.sending(hello())
	waitFor(t, started, "the send")
	send(t, r.sendOver, time.Time{}, "the limit of the send")
	r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "unknown", "timeout")
	select {
	case <-cut:
		t.Fatal("the send was cut")
	case <-time.After(20 * time.Millisecond):
	}
	send(t, r.attemptOver, time.Time{}, "the limit of the attempt")
	waitFor(t, cut, "the end of the send")
	r.wantStored(t, hello(), "unknown", "timeout")
}

// Nothing has left yet: that is certain, and nothing leaves later.
func TestTimeIsOverBeforeItBegan(t *testing.T) {
	r := newSendRig(t)
	uploading, goOn := make(chan struct{}), make(chan struct{})
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) {
			close(uploading)
			<-goOn
			return &signalpb.AttachmentPointer{}, nil
		}
	})
	long := hello()
	long.Text = strings.Repeat("a", 3000)
	answer := r.sending(long)
	waitFor(t, uploading, "the upload")
	send(t, r.sendOver, time.Time{}, "the limit of the send")
	r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "failed", "timeout")
	close(goOn)
	r.want(t, helloTo(peerChat, sentAt+1), "sent", "")
	r.contents(t, 1)
}

func TestTurnThatDoesNotCome(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	first := r.sending(hello())
	waitFor(t, f.started, "the first")
	second := r.sending(helloTo(peerChat, sentAt+1))
	send(t, r.turnOver, time.Time{}, "the wait for the turn")
	r.wantResult(t, waitFor(t, second, "the second").SendResult, "failed", "timeout")
	send(t, f.release, nil, "the first to be answered")
	r.wantResult(t, waitFor(t, first, "the first").SendResult, "sent", "")
	r.contents(t, 1)
}

// waitQueued waits until so many sends are in the queue, those that run included.
func (r *sendRig) waitQueued(t *testing.T, want int) {
	t.Helper()
	waitUntil(t, fmt.Sprintf("%d sends are in the queue", want), func() bool {
		r.sends.mu.Lock()
		defer r.sends.mu.Unlock()
		n := 0
		for _, places := range r.sends.chats {
			n += len(places)
		}
		return n == want
	})
}

func TestOrderAndHowManyAtOnce(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	var answers []<-chan sendAnswer
	enter := func(chat string, ts int64) {
		answers = append(answers, r.sending(helloTo(chat, ts)))
		r.waitQueued(t, len(answers))
	}
	for i := range 5 {
		enter(peerChat, sentAt+int64(i))
	}
	for range maxSends { // of which the last has to wait for the account
		enter("signal:u:"+uuid.NewString(), sentAt)
	}
	started := map[string]int{}
	for range maxSends {
		started[waitFor(t, f.started, "a send")]++
	}
	if started[peerChat] != 1 {
		t.Errorf("%d of one chat at once, want 1", started[peerChat])
	}
	select {
	case <-f.started:
		t.Errorf("more than %d at once", maxSends)
	case <-time.After(20 * time.Millisecond):
	}
	for range answers {
		send(t, f.release, nil, "a send to be answered")
	}
	for _, a := range answers {
		r.wantResult(t, waitFor(t, a, "an answer").SendResult, "sent", "")
	}
	var times []uint64
	for _, c := range r.contents(t, len(answers)) {
		if ts := c.GetDataMessage().GetTimestamp(); ts > uint64(sentAt) {
			times = append(times, ts-uint64(sentAt))
		}
	}
	if !slices.Equal(times, []uint64{1, 2, 3, 4}) {
		t.Errorf("order = %v, want that in which they came", times)
	}
	if len(r.sends.chats)+len(r.sends.running)+len(r.sends.full) != 0 {
		t.Errorf("left in the queue: %+v", r.sends.chats)
	}
}

func TestNotConnected(t *testing.T) {
	r := newSendRig(t)
	r.want(t, hello(), "sent", "")
	must(t, r.Disconnect("a"))
	r.want(t, helloTo(peerChat, sentAt+1), "failed", "not_connected")
	r.want(t, hello(), "sent", "") // it is known all the same
	r.contents(t, 1)

	c := r.connect(t, "a")
	c.statuses <- signal.Status{Event: signal.Disconnected}
	r.waitConnected(t, "a", false)
	r.want(t, helloTo(peerChat, sentAt+1), "failed", "not_connected")
	c.statuses <- signal.Status{Event: signal.Connected}
	r.waitConnected(t, "a", true)
	r.want(t, helloTo(peerChat, sentAt+1), "sent", "")
}

func TestConnectionLostBeforeItBegan(t *testing.T) {
	r := newSendRig(t)
	must(t, r.Disconnect("a"))
	c := r.connect(t, "a")
	r.set(func(h *hooks) {
		h.group = func(context.Context, string, uint32) (*signal.Group, error) {
			c.statuses <- signal.Status{Event: signal.Disconnected}
			r.waitConnected(t, "a", false)
			return &signal.Group{Members: []uuid.UUID{r.aci}}, nil
		}
	})
	r.want(t, helloTo(groupChat, sentAt), "failed", "not_connected")
	r.contents(t, 0)
}

func TestUnknownAccount(t *testing.T) {
	r := newSendRig(t)
	_, err := r.SendContent(context.Background(), "nobody", hello())
	wantErr(t, err, ErrUnknownAccount)
	_, err = r.Sent(context.Background(), "nobody", peerChat, KindMessage, sentAt)
	wantErr(t, err, ErrUnknownAccount)
	_, err = r.Sent(context.Background(), "a", peerChat, "other", sentAt)
	wantBad(t, err, "bad_kind")
}

func TestInterruptedByTheEndOfTheProcess(t *testing.T) {
	r := newSendRig(t)
	f := r.hold()
	answer := r.sending(hello())
	waitFor(t, f.started, "the send")
	waiting := r.sending(helloTo(peerChat, sentAt+1))
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error { // as the real client does
			f.release <- signal.ErrCutOff
			return nil
		}
	})
	must(t, r.Shutdown(context.Background()))
	r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "unknown", "interrupted")
	if a := waitFor(t, waiting, "the one that waited"); a.err == nil {
		r.wantResult(t, a.SendResult, "failed", "not_connected")
	} else {
		wantErr(t, a.err, ErrShutdown)
	}
	_, err := r.SendContent(context.Background(), "a", hello())
	wantErr(t, err, ErrShutdown)
}

func TestCrashLeavesItUnknown(t *testing.T) {
	r := newSendRig(t)
	msg, err := hello().check(r.now())
	must(t, err)
	key := store.SendKey{AccountID: "a", Chat: peerChat, Kind: KindMessage, TS: sentAt}
	_, _, err = r.db.BeginSend(context.Background(), key, uuid.New(), msg.hash(), false)
	must(t, err)
	must(t, r.Shutdown(context.Background()))
	r.Manager = r.manager()
	r.Manager.mu.Lock()
	r.started = false
	r.Manager.mu.Unlock()

	_, err = r.SendContent(context.Background(), "a", hello())
	wantErr(t, err, ErrStarting)
	_, err = r.Sent(context.Background(), "a", peerChat, KindMessage, sentAt)
	wantErr(t, err, ErrStarting)
	repair := r.failOn(t, "UPDATE", "sends")
	r.mu.Lock()
	r.holdPauses = true
	r.mu.Unlock()
	restored := inBackground(func() error { return r.RestoreAll(context.Background()) })
	send(t, r.tryAgain, time.Time{}, "another try")
	r.waitLogged(t, "not settled", 2)
	_, err = r.SendContent(context.Background(), "a", hello())
	wantErr(t, err, ErrStarting)
	repair()
	send(t, r.tryAgain, time.Time{}, "the last try")
	must(t, waitFor(t, restored, "RestoreAll"))
	r.want(t, hello(), "unknown", "interrupted")
	r.contents(t, 0)
}

// The caller hears the truth, and the row gets it as soon as it can.
func TestOutcomeThatCannotBeStored(t *testing.T) {
	r := newSendRig(t)
	repair := r.failOn(t, "UPDATE", "sends")
	r.mu.Lock()
	r.holdPauses = true
	r.mu.Unlock()
	r.want(t, hello(), "sent", "")
	r.wantStored(t, hello(), "in_progress", "")
	send(t, r.tryAgain, time.Time{}, "another try")
	r.waitLogged(t, "not recorded", 2)
	repair()
	send(t, r.tryAgain, time.Time{}, "the last try")
	waitUntil(t, "it is stored", func() bool {
		got, err := r.Sent(context.Background(), "a", peerChat, KindMessage, sentAt)
		return err == nil && got.State == "sent"
	})
}

// It cannot be known whether the same was sent before: that is no result.
func TestNothingIsSentWithoutTheDatabase(t *testing.T) {
	r := newSendRig(t)
	repair := r.failOn(t, "INSERT", "sends")
	_, err := r.SendContent(context.Background(), "a", hello())
	wantErr(t, err, ErrStorage)
	r.contents(t, 0)
	repair()
	r.want(t, hello(), "sent", "")
}

func TestChatThatCannotBeRead(t *testing.T) {
	r := newSendRig(t)
	store.TestExec(t, r.db, `ALTER TABLE chats RENAME TO away`)
	r.want(t, hello(), "failed", "storage")
	r.contents(t, 0)
	store.TestExec(t, r.db, `ALTER TABLE away RENAME TO chats`)
}

func TestReaperPrunesSends(t *testing.T) {
	r := newSendRig(t)
	r.want(t, hello(), "sent", "")
	store.TestExec(t, r.db, `UPDATE sends SET created_at = now() - interval '7 days 23 hours'`)
	r.reap(context.Background())
	r.wantStored(t, hello(), "sent", "")
	store.TestExec(t, r.db, `UPDATE sends SET created_at = now() - interval '8 days 1 hour'`)
	r.reap(context.Background())
	_, err := r.Sent(context.Background(), "a", peerChat, KindMessage, sentAt)
	wantErr(t, err, ErrUnknownSend)
}

func TestPanicWhileSending(t *testing.T) {
	r := newSendRig(t)
	r.set(func(h *hooks) {
		h.send = func(context.Context, string, *signalpb.Content) (signal.Outcome, error) { panic("hello") }
	})
	r.want(t, hello(), "unknown", "network")
	if logs := r.logs.String(); !strings.Contains(logs, "panicked") || strings.Contains(logs, "hello") {
		t.Errorf("log = %s, want the panic without its text", logs)
	}
}

func TestLogOfASend(t *testing.T) {
	r := newSendRig(t)
	r.answer(signal.Outcome{}, fmt.Errorf("to %s: %w", peerACI, errNoAnswer))
	r.want(t, hello(), "unknown", "network")
	logs := r.logs.String()
	for _, secret := range []string{"hello", peerACI, fmt.Sprint(sentAt), errNoAnswer.Error()} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log has %q: %s", secret, logs)
		}
	}
	if !strings.Contains(logs, `"kind":"message","state":"unknown","code":"network"`) {
		t.Errorf("log = %s, want the kind, state and code", logs)
	}
}

func TestNotices(t *testing.T) {
	r := newSendRig(t)
	ctx := context.Background()
	var chats []string
	var outcome atomic.Pointer[error]
	r.set(func(h *hooks) {
		h.send = func(_ context.Context, chat string, content *signalpb.Content) (signal.Outcome, error) {
			r.keep(content)
			chats = append(chats, chat)
			if err := outcome.Load(); err != nil {
				return signal.Outcome{}, *err
			}
			return signal.Outcome{Delivered: 1}, nil
		}
	})
	want := func(state, code string) func(SendResult, error) {
		return func(got SendResult, err error) {
			t.Helper()
			must(t, err)
			r.wantResult(t, got, state, code)
		}
	}
	want("sent", "")(r.Read(ctx, "a", groupChat, Target{peerACI, 5}))
	want("sent", "")(r.Read(ctx, "a", groupChat, Target{r.aci.String(), 5})) // nobody to tell
	want("sent", "")(r.Typing(ctx, "a", groupChat, true))
	want("sent", "")(r.Typing(ctx, "a", peerChat, false))
	want("sent", "")(r.Typing(ctx, "a", "signal:u:"+r.aci.String(), true)) // nobody to tell
	sent := r.contents(t, 3)
	if !slices.Equal(chats, []string{peerChat, groupChat, peerChat}) {
		t.Errorf("sent to %v", chats)
	}
	receipt := sent[0].GetReceiptMessage()
	if receipt.GetType() != signalpb.ReceiptMessage_READ || !slices.Equal(receipt.GetTimestamp(), []uint64{5}) {
		t.Errorf("receipt = %v", receipt)
	}
	if sent[1].GetTypingMessage().GetAction() != signalpb.TypingMessage_STARTED ||
		sent[2].GetTypingMessage().GetAction() != signalpb.TypingMessage_STOPPED {
		t.Errorf("typing = %v, %v", sent[1], sent[2])
	}
	outcome.Store(&errNoAnswer)
	want("unknown", "network")(r.Typing(ctx, "a", peerChat, true))
	r.contents(t, 4) // tried once
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM sends`); n != 0 {
		t.Errorf("%d kept, want none", n)
	}
	must(t, r.Disconnect("a"))
	want("failed", "not_connected")(r.Typing(ctx, "a", peerChat, true))
	_, err := r.Read(ctx, "a", peerChat, Target{"nobody", 5})
	wantBad(t, err, "bad_target")
	_, err = r.Typing(ctx, "a", "nobody", true)
	wantBad(t, err, "bad_chat")
}
