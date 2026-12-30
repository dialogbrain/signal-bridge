package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

var sendKey = SendKey{AccountID: "a", Chat: "c", Kind: "message", TS: 1}

func mustBegin(t *testing.T, d *DB, key SendKey, resendUnknown bool) (attempt uuid.UUID, doubtful bool) {
	t.Helper()
	attempt = uuid.New()
	earlier, doubtful, err := d.BeginSend(context.Background(), key, attempt, "hash", resendUnknown)
	if err != nil || earlier != nil {
		t.Fatalf("BeginSend = %+v, %v, want that it begins", earlier, err)
	}
	return attempt, doubtful
}

func mustFinish(t *testing.T, d *DB, key SendKey, attempt uuid.UUID, r, want SendResult) {
	t.Helper()
	if got, err := d.FinishSend(context.Background(), key, attempt, r); err != nil || got != want {
		t.Errorf("FinishSend = %+v, %v, want %+v", got, err, want)
	}
}

func wantSend(t *testing.T, d *DB, key SendKey, want SendResult) {
	t.Helper()
	if got, err := d.Send(context.Background(), key); err != nil || *got != want {
		t.Errorf("Send = %+v, %v, want %+v", got, err, want)
	}
}

func TestWhatBeginsAgain(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		state            string
		resend           bool
		begins, doubtful bool
	}{
		"running":           {SendRunning, true, false, false},
		"sent":              {SendSent, true, false, false},
		"failed":            {SendFailed, false, true, false},
		"unknown":           {SendUnknown, false, false, false},
		"unknown and asked": {SendUnknown, true, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			first, _ := mustBegin(t, d, sendKey, false)
			was := SendResult{State: SendRunning}
			if c.state != SendRunning {
				was = SendResult{State: c.state, Delivered: 2, Missed: 1, Error: "code", RetryAfter: 30}
				mustFinish(t, d, sendKey, first, was, was)
			}
			earlier, doubtful, err := d.BeginSend(ctx, sendKey, uuid.New(), "hash", c.resend)
			if err != nil || (earlier == nil) != c.begins || doubtful != c.doubtful {
				t.Fatalf("BeginSend = %+v, %v, %v", earlier, doubtful, err)
			}
			if earlier != nil && *earlier != was {
				t.Errorf("earlier = %+v, want %+v", *earlier, was)
			}
			if c.begins {
				was = SendResult{State: SendRunning}
			}
			wantSend(t, d, sendKey, was)

			if _, _, err := d.BeginSend(ctx, sendKey, uuid.New(), "other", true); !errors.Is(err, ErrTimestampReused) {
				t.Errorf("error = %v, want ErrTimestampReused", err)
			}
			wantSend(t, d, sendKey, was)
		})
	}
}

func TestSendsAreToldApart(t *testing.T) {
	d := TestDB(t)
	for _, key := range []SendKey{
		sendKey, {"b", "c", "message", 1}, {"a", "d", "message", 1}, {"a", "c", "reaction", 1}, {"a", "c", "message", 2},
	} {
		if _, err := d.Send(context.Background(), key); !errors.Is(err, ErrNoSend) {
			t.Errorf("%+v: %v, want ErrNoSend", key, err)
		}
		mustBegin(t, d, key, false)
	}
}

// An answer that comes late must not undo what is known better.
func TestOnceSentStaysSent(t *testing.T) {
	d := TestDB(t)
	unknown, failed := SendResult{State: SendUnknown}, SendResult{State: SendFailed}
	sent := SendResult{State: SendSent, Delivered: 1}
	first, _ := mustBegin(t, d, sendKey, false)
	mustFinish(t, d, sendKey, first, unknown, unknown)
	second, _ := mustBegin(t, d, sendKey, true)
	mustFinish(t, d, sendKey, first, failed, failed) // but nothing is changed
	wantSend(t, d, sendKey, SendResult{State: SendRunning})
	mustFinish(t, d, sendKey, first, sent, sent)
	wantSend(t, d, sendKey, sent)
	mustFinish(t, d, sendKey, second, unknown, sent)
	mustFinish(t, d, sendKey, second, SendResult{State: SendSent, Delivered: 9}, sent)
	wantSend(t, d, sendKey, sent)
}

func TestSendIsFinishedAfterAMove(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "a", uuid.New())
	attempt, _ := mustBegin(t, d, sendKey, false)
	if err := d.Rebind(ctx, "a", "b"); err != nil {
		t.Fatal(err)
	}
	unknown := SendResult{State: SendUnknown, Error: "interrupted"}
	mustFinish(t, d, sendKey, attempt, unknown, unknown)
	wantSend(t, d, SendKey{"b", "c", "message", 1}, unknown)
}

func TestInterruptedAndOldSends(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	sent := SendResult{State: SendSent, Delivered: 1}
	attempt, _ := mustBegin(t, d, sendKey, false)
	mustFinish(t, d, sendKey, attempt, sent, sent)
	running := SendKey{"a", "c", "message", 2}
	mustBegin(t, d, running, false)
	if n, err := d.InterruptSends(ctx, "interrupted"); n != 1 || err != nil {
		t.Errorf("InterruptSends = %d, %v, want 1", n, err)
	}
	wantSend(t, d, sendKey, sent)
	wantSend(t, d, running, SendResult{State: SendUnknown, Error: "interrupted"})

	mustExec(t, ctx, d, `UPDATE sends SET created_at = now() - interval '23 hours 59 minutes' WHERE ts = 1`)
	mustExec(t, ctx, d, `UPDATE sends SET created_at = now() - interval '24 hours 1 minute' WHERE ts = 2`)
	if n, err := d.PruneSends(ctx); n != 1 || err != nil {
		t.Errorf("PruneSends = %d, %v, want 1", n, err)
	}
	wantSend(t, d, sendKey, sent)
}
