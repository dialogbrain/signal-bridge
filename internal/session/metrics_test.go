package session

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func (r *rig) wantAccounts(t *testing.T, want map[string]int) {
	t.Helper()
	if got := r.Metrics(context.Background()).Accounts; !maps.Equal(got, want) {
		t.Errorf("accounts = %v, want %v", got, want)
	}
}

func TestAccountsByState(t *testing.T) {
	r := newRig(t)
	r.wantAccounts(t, map[string]int{
		"connected": 0, "disconnected": 0, "off": 0, "suspended": 0, "logged_out": 0, "not_ready": 0,
	})
	for _, id := range []string{"up 1", "up 2", "lost", "off", "suspended", "logged out", "not ready", "not tried"} {
		r.linked(t, id)
	}
	for _, id := range []string{"up 1", "up 2", "off", "suspended"} {
		r.connect(t, id)
	}
	lost := r.connect(t, "lost")
	lost.statuses <- signal.Status{Event: signal.Disconnected}
	r.waitConnected(t, "lost", false)
	must(t, r.Disconnect("off"))
	must(t, r.Suspend("suspended", ""))
	must(t, r.Suspend("without a link", ""))
	must(t, r.Logout("logged out"))
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL WHERE account_id = 'not ready'`)
	r.wantAccounts(t, map[string]int{
		"connected": 2, "disconnected": 2, "off": 1, "suspended": 1, "logged_out": 1, "not_ready": 1,
	})
	if !r.Metrics(context.Background()).Database {
		t.Error("the database counts as down")
	}

	// Somebody wants them again.
	r.connect(t, "off")
	must(t, r.Resume("suspended"))
	r.next(t, "suspended")
	r.wantAccounts(t, map[string]int{
		"connected": 4, "disconnected": 2, "off": 0, "suspended": 0, "logged_out": 1, "not_ready": 1,
	})
}

func TestDisconnectOfAnUnknownAccountIsForgotten(t *testing.T) {
	r := newRig(t)
	wantErr(t, r.Disconnect("a"), ErrUnknownAccount)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Manager.mu.Lock()
	defer r.Manager.mu.Unlock()
	if len(r.accounts) != 0 {
		t.Errorf("remembered = %v, want nothing", r.accounts)
	}
}

func TestOutboxMetrics(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	must(t, r.Confirm("a"))
	must(t, r.db.Park(context.Background(), r.add(t, "a", "1"), ""))
	r.add(t, "a", "2")
	store.TestExec(t, r.db, `UPDATE outbox SET created_at = now() - interval '1 hour'`)
	o := r.Metrics(context.Background()).Outbox
	if o == nil || o.Oldest < time.Hour || o.Oldest > time.Hour+time.Minute || o.Parked != 1 {
		t.Errorf("outbox = %+v, want an hour and 1 parked", o)
	}
}

// What the process knows by itself is told also when the database does not answer.
func TestMetricsWithoutTheDatabase(t *testing.T) {
	r := newRig(t)
	for _, id := range []string{"up", "off", "suspended"} {
		r.linked(t, id)
		r.connect(t, id)
	}
	must(t, r.Disconnect("off"))
	must(t, r.Suspend("suspended", ""))
	unlock := store.TestLockReads(t, r.db, "bindings")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	m := waitFor(t, inBackground(func() Metrics { return r.Metrics(ctx) }), "the metrics")
	if m.Database || m.Outbox != nil || m.Sends == nil {
		t.Errorf("metrics = %+v, want those without the database", m)
	}
	if want := map[string]int{"connected": 1, "disconnected": 0, "off": 1}; !maps.Equal(m.Accounts, want) {
		t.Errorf("accounts = %v, want %v", m.Accounts, want)
	}
	unlock()
	r.wantAccounts(t, map[string]int{
		"connected": 1, "disconnected": 0, "off": 1, "suspended": 1, "logged_out": 0, "not_ready": 0,
	})
}

func (r *sendRig) wantSends(t *testing.T, sent, failed, unknown uint64) {
	t.Helper()
	want := map[string]uint64{"sent": sent, "failed": failed, "unknown": unknown, "in_progress": 0}
	if got := r.Metrics(context.Background()).Sends; !maps.Equal(got, want) {
		t.Errorf("sends = %v, want %v", got, want)
	}
}

func TestSendsAreCounted(t *testing.T) {
	r := newSendRig(t)
	r.wantSends(t, 0, 0, 0)
	r.want(t, hello(), "sent", "")
	r.want(t, hello(), "sent", "") // only told again
	r.wantSends(t, 1, 0, 0)
	r.answer(signal.Outcome{}, signalmeow.ErrUnregisteredUser)
	r.want(t, helloTo(peerChat, sentAt+1), "failed", "unregistered")
	r.wantSends(t, 1, 1, 0)
	r.answer(signal.Outcome{}, errNoAnswer)
	r.want(t, helloTo(peerChat, sentAt+2), "unknown", "network")
	r.wantSends(t, 1, 1, 1)
	_, err := r.Typing(context.Background(), "a", peerChat, true)
	must(t, err)
	_, err = r.SendContent(context.Background(), "a", SendRequest{})
	if err == nil {
		t.Error("an empty request is no error")
	}
	r.wantSends(t, 1, 1, 1)
}

// What is unknown at first may be settled later: it counts then, and once.
func TestSendIsCountedByItsFinalOutcome(t *testing.T) {
	for name, c := range map[string]struct {
		late                  error
		sent, failed, unknown uint64
	}{
		"sent": {nil, 1, 0, 0}, "failed": {signalmeow.ErrUnregisteredUser, 0, 1, 0}, "unknown": {errNoAnswer, 0, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSendRig(t)
			f := r.hold()
			answer := r.sending(hello())
			waitFor(t, f.started, "the send")
			r.wantSends(t, 0, 0, 0)
			send(t, r.sendOver, time.Time{}, "the limit of the send")
			r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "unknown", "timeout")
			r.wantSends(t, 0, 0, 0)
			send(t, f.release, c.late, "the send to be answered")
			waitUntil(t, "it is counted", func() bool {
				s := r.Metrics(context.Background()).Sends
				return s["sent"]+s["failed"]+s["unknown"] > 0
			})
			r.wantSends(t, c.sent, c.failed, c.unknown)
		})
	}
}

// Its caller was told that it is in progress.
func TestSendsBehindAFileAreCountedOnce(t *testing.T) {
	r := newFilesRig(t)
	file, texts, release := r.uploading(t)
	for range texts {
		send(t, r.turnOver, time.Time{}, "the wait for the turn")
	}
	for _, text := range texts {
		r.wantResult(t, waitFor(t, text, "the answer").SendResult, "in_progress", "")
	}
	r.wantSends(t, 0, 0, 0)
	release()
	waitFor(t, file, "the file")
	waitUntil(t, "all are counted", func() bool { return r.Metrics(context.Background()).Sends["sent"] == 3 })
	r.wantSends(t, 3, 0, 0)
}

// The process before cannot have counted what it was sending when it ended.
func TestInterruptedSendsAreCounted(t *testing.T) {
	r := newSendRig(t)
	msg, err := hello().check(r.now())
	must(t, err)
	key := store.SendKey{AccountID: "a", Chat: peerChat, Kind: KindMessage, TS: sentAt}
	_, _, err = r.db.BeginSend(context.Background(), key, uuid.New(), msg.hash(), false)
	must(t, err)
	r.restart(t)
	r.wantSends(t, 0, 0, 0)
	must(t, r.RestoreAll(context.Background()))
	r.wantSends(t, 0, 0, 1)
}
