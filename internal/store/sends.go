package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// The states of a send.
const (
	// SendRunning: it is being sent, or waits for its turn.
	SendRunning = "in_progress"
	// SendSent: somebody has got it, or there was nobody else to get it.
	SendSent = "sent"
	// SendFailed: nobody has got it, for certain.
	SendFailed = "failed"
	// SendUnknown: somebody may have got it.
	SendUnknown = "unknown"
)

// sendsKept is how long it is known what became of a send: longer than the 7 days for
// which the same request can be repeated.
const sendsKept = 8 * 24 * time.Hour

var (
	// ErrTimestampReused: something else was sent to the chat with this time.
	ErrTimestampReused = errors.New("the timestamp belongs to another message")
	// ErrNoSend: nothing is known of such a send.
	ErrNoSend = errors.New("no such send")
)

// SendKey is what tells a send from the others.
type SendKey struct {
	AccountID, Chat string
	// Kind keeps a reaction apart from a message of the same millisecond.
	Kind string
	// TS is the time of the message in Unix milliseconds.
	TS int64
}

// SendResult is what became of a send.
type SendResult struct {
	State             string
	Delivered, Missed int
	// Error is a fixed word, "" if there is nothing to say.
	Error string
	// RetryAfter is in seconds, 0 when it is not known.
	RetryAfter int
}

// BeginSend records that a send begins, as the given attempt, and returns nil for
// earlier. It does not begin, and earlier is what is known, when the same was begun
// before: unless that has failed, or is unknown and resendUnknown is set. In the
// last case doubtful is true, and somebody may have got the message whatever
// becomes of this attempt.
//
// content is a hash of what is sent. If it was another one, the error is
// ErrTimestampReused. After any other error the attempt may be recorded all the
// same.
func (d *DB) BeginSend(
	ctx context.Context, key SendKey, attempt uuid.UUID, content string, resendUnknown bool,
) (earlier *SendResult, doubtful bool, err error) {
	for {
		again := false
		err = d.Txn(ctx, func(ctx context.Context) error {
			begun, err := d.affected(ctx, "begin the send", `
				INSERT INTO sends (account_id, chat, kind, ts, content, attempt, state) VALUES ($1, $2, $3, $4, $5, $6, $7)
				ON CONFLICT DO NOTHING`, key.AccountID, key.Chat, key.Kind, key.TS, content, attempt, SendRunning)
			if err != nil || begun == 1 {
				return err
			}
			var was string
			found, err := d.send(ctx, key, "FOR UPDATE", &was)
			switch {
			case errors.Is(err, ErrNoSend): // it was removed just now
				again = true
				return nil
			case err != nil:
				return err
			case was != content:
				return ErrTimestampReused
			case found.State != SendFailed && (found.State != SendUnknown || !resendUnknown):
				earlier = found
				return nil
			}
			doubtful = found.State == SendUnknown
			_, err = d.affected(ctx, "begin the send again", `
				UPDATE sends SET attempt = $5, state = $6, delivered = 0, missed = 0, error = '', retry_after = 0, created_at = now()
				 WHERE account_id = $1 AND chat = $2 AND kind = $3 AND ts = $4`,
				key.AccountID, key.Chat, key.Kind, key.TS, attempt, SendRunning)
			return err
		})
		if err != nil {
			return nil, false, err
		} else if !again {
			return earlier, doubtful, nil
		}
	}
}

// FinishSend records what became of an attempt, and returns what is known of the send
// then: once somebody has got it, by whichever attempt, it stays sent. An attempt
// that is not the last one can only make it that.
//
// The attempt is found also when its account was given another id meanwhile.
func (d *DB) FinishSend(ctx context.Context, key SendKey, attempt uuid.UUID, r SendResult) (SendResult, error) {
	changed, err := d.affected(ctx, "record the send", `
		UPDATE sends SET state = $6::text, delivered = $7, missed = $8, error = $9, retry_after = $10
		 WHERE ts = $4 AND chat = $2 AND kind = $3 AND state <> 'sent'
		   AND (attempt = $5 OR (account_id = $1 AND $6::text = 'sent'))`,
		key.AccountID, key.Chat, key.Kind, key.TS, attempt, r.State, r.Delivered, r.Missed, r.Error, r.RetryAfter)
	if err != nil || changed > 0 {
		return r, err
	}
	found, err := d.Send(ctx, key)
	switch {
	case errors.Is(err, ErrNoSend):
		return r, nil
	case err != nil:
		return r, err
	case found.State == SendSent:
		return *found, nil
	}
	return r, nil
}

// Send returns what is known of a send, or ErrNoSend.
func (d *DB) Send(ctx context.Context, key SendKey) (*SendResult, error) {
	return d.send(ctx, key, "", new(string))
}

func (d *DB) send(ctx context.Context, key SendKey, lock string, content *string) (*SendResult, error) {
	var r SendResult
	err := d.db.QueryRow(ctx, `
		SELECT content, state, delivered, missed, error, retry_after FROM sends
		 WHERE account_id = $1 AND chat = $2 AND kind = $3 AND ts = $4 `+lock,
		key.AccountID, key.Chat, key.Kind, key.TS,
	).Scan(content, &r.State, &r.Delivered, &r.Missed, &r.Error, &r.RetryAfter)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNoSend
	} else if err != nil {
		return nil, fmt.Errorf("read the send: %w", err)
	}
	return &r, nil
}

// InterruptSends is for the start of the process, before anything is sent: what was
// being sent when the last one ended may have reached somebody. code is why it is
// not known.
func (d *DB) InterruptSends(ctx context.Context, code string) (int64, error) {
	return d.affected(ctx, "settle the interrupted sends",
		`UPDATE sends SET state = $1, error = $2 WHERE state = $3`, SendUnknown, code, SendRunning)
}

// PruneSends removes the sends begun more than 8 days ago.
func (d *DB) PruneSends(ctx context.Context) (int64, error) {
	return d.affected(ctx, "prune sends",
		`DELETE FROM sends WHERE created_at < now() - make_interval(secs => $1)`, sendsKept.Seconds())
}
