package deliver

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	firstWritePause = 200 * time.Millisecond
	maxWritePause   = 5 * time.Second
	writeFor        = 60 * time.Second
)

// Appender stores events. A *store.DB is one.
type Appender interface {
	Append(ctx context.Context, e store.Event) (int64, error)
}

// Intake writes incoming events to the outbox, before Signal is told that they
// arrived.
type Intake struct {
	out     Appender
	wake    func(accountID string)
	onStuck func(accountID string)
	log     zerolog.Logger
	clock   clock
}

// NewIntake returns an Intake that calls wake after every stored event, and
// onStuck when it gives an event up: the account must then be reconnected.
func NewIntake(out Appender, wake, onStuck func(accountID string), log zerolog.Logger) *Intake {
	return &Intake{out: out, wake: wake, onStuck: onStuck, log: log, clock: realClock}
}

// Accept stores the event and says whether it is in the outbox. Only then may
// Signal be told that it arrived.
//
// Accept blocks, trying a failed write again for up to a minute, because the
// next event must not be taken before this one is stored. After that it answers
// false and calls onStuck: Signal sends unconfirmed events again on a new
// connection, not on this one. When ctx ends it answers false without onStuck.
//
// It must not be called inside a store.DB.Txn: a failed write ends the
// transaction, and the sender would be woken before the event can be seen.
func (in *Intake) Accept(ctx context.Context, e store.Event) bool {
	log := in.log.With().Str("account", logid.Short(e.AccountID)).Str("event", e.Kind).Logger()
	if e.DedupKey == "" {
		// A mistake in our code. A repeat of this event will be delivered twice,
		// which is better than never.
		in.log.Error().Str("event", e.Kind).Msg("Event without a dedup key, stored with a random one")
		e.DedupKey = "random:" + uuid.NewString()
	}
	deadline := in.clock.now().Add(writeFor)
	pause := firstWritePause
	for {
		err := in.write(ctx, e, deadline.Sub(in.clock.now()))
		if err == nil {
			in.wake(e.AccountID)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.Warn().Err(err).Msg("Event not stored")
		if !in.clock.sleep(ctx, min(pause, deadline.Sub(in.clock.now()))) {
			return false
		}
		if !in.clock.now().Before(deadline) {
			log.Error().Msg("Event given up, the account has to reconnect")
			// Reconnecting stops the handler that is calling Accept and waits for
			// it, so it cannot happen in this goroutine.
			go in.onStuck(e.AccountID)
			return false
		}
		pause = min(2*pause, maxWritePause)
	}
}

// write tries once, for no longer than limit: a dead connection may never answer.
func (in *Intake) write(ctx context.Context, e store.Event, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	_, err := in.out.Append(ctx, e)
	return err
}
