package session

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/source"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func newID() string { return uuid.NewString() }

// "failed" makes the caller send again, so it is only for what is certain.
func TestOutcomeOf(t *testing.T) {
	const both, before, after = 0, 1, 2 // the message was given to the library
	for name, c := range map[string]struct {
		outcome     signal.Outcome
		err         error
		when        int
		state, code string
	}{
		"delivered":        {signal.Outcome{Delivered: 1}, nil, both, "sent", ""},
		"partly delivered": {signal.Outcome{Delivered: 1, Missed: 5}, nil, both, "sent", ""},
		"nobody to get it": {signal.Outcome{}, nil, both, "sent", ""},
		"all missed":       {signal.Outcome{Missed: 2}, nil, both, "unknown", "network"},

		"not connected":     {err: errNotConnected, state: "failed", code: "not_connected"},
		"stopped before":    {err: signal.ErrStopped, state: "failed", code: "not_connected"},
		"unregistered":      {err: signalmeow.ErrUnregisteredUser, state: "failed", code: "unregistered"},
		"rate limited":      {err: &signal.RateLimited{}, state: "failed", code: "rate_limited"},
		"challenge":         {err: &signal.RateLimited{Challenge: true}, state: "failed", code: "challenge_required"},
		"refused":           {err: signal.ErrRefused, state: "failed", code: "refused"},
		"not given":         {err: signal.ErrNotSent, state: "failed", code: "network"},
		"not given in time": {err: fmt.Errorf("%w: %w", signal.ErrNotSent, context.DeadlineExceeded), state: "failed", code: "timeout"},
		"group ended":       {err: errGroupEnded, state: "failed", code: "refused"},
		"not in the group":  {err: errNotInGroup, state: "failed", code: "not_in_group"},
		"unknown group":     {err: signalmeow.ErrGroupMasterKeyNotFound, state: "failed", code: "not_in_group"},
		"group is closed":   {err: signalmeow.AuthorizationFailedError, state: "failed", code: "not_in_group"},
		"no such group":     {err: signalmeow.NotFoundError, state: "failed", code: "not_in_group"},
		"admins only":       {err: errAdminsOnly, state: "failed", code: "admins_only"},
		"turn did not come": {err: errNoTurn, when: before, state: "failed", code: "timeout"},
		"database":          {err: ErrStorage, when: before, state: "failed", code: "storage"},
		"source is gone":    {err: source.ErrUnreachable, when: before, state: "failed", code: "source_unreachable"},
		"source refuses":    {err: source.ErrRefused, when: before, state: "failed", code: "source_refused"},
		"file too large":    {err: source.ErrTooLarge, when: before, state: "failed", code: "too_large"},
		"upload":            {err: errUpload, when: before, state: "failed", code: "upload_failed"},
		"no time to upload": {err: fmt.Errorf("%w: %w", errUpload, context.DeadlineExceeded), when: before, state: "failed", code: "timeout"},

		"cut before":        {err: signal.ErrCutOff, when: before, state: "failed", code: "interrupted"},
		"cut":               {err: signal.ErrCutOff, when: after, state: "unknown", code: "interrupted"},
		"canceled before":   {err: context.Canceled, when: before, state: "failed", code: "interrupted"},
		"canceled":          {err: context.Canceled, when: after, state: "unknown", code: "interrupted"},
		"no time before":    {err: context.DeadlineExceeded, when: before, state: "failed", code: "timeout"},
		"no time":           {err: context.DeadlineExceeded, when: after, state: "unknown", code: "timeout"},
		"any other before":  {err: errNoAnswer, when: before, state: "failed", code: "network"},
		"any other":         {err: errNoAnswer, when: after, state: "unknown", code: "network"},
		"rate limit hidden": {err: signalmeow.ErrRateLimited, when: after, state: "unknown", code: "network"},
	} {
		for _, begun := range []bool{false, true} {
			if c.when == before && begun || c.when == after && !begun {
				continue
			}
			err := c.err
			if err != nil {
				err = fmt.Errorf("as it comes: %w", err)
			}
			got := outcomeOf(c.outcome, err, begun)
			want := store.SendResult{State: c.state, Error: c.code, Delivered: c.outcome.Delivered, Missed: c.outcome.Missed}
			if got != want {
				t.Errorf("%s, begun %v: %+v, want %+v", name, begun, got, want)
			}
		}
	}
	for wait, want := range map[time.Duration]int{0: 0, time.Millisecond: 1, 30 * time.Second: 30} {
		if got := outcomeOf(signal.Outcome{}, &signal.RateLimited{RetryAfter: wait}, true).RetryAfter; got != want {
			t.Errorf("retry after %v = %d seconds, want %d", wait, got, want)
		}
	}
}
