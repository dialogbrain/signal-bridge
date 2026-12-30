package deliver

import (
	"context"
	"errors"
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

	// dataIncomplete is set to true in the data of an event that could not be
	// stored whole.
	dataIncomplete = "data_incomplete"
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
// An event that can never be stored as it is does not count as a failed write:
// it would come again after every reconnect and stop its account for good. It is
// stored without the values that cannot be encoded or, when Postgres refuses it,
// without its data; "data_incomplete" in the data says so. When that fails too,
// the next attempt after the pause starts again from the event as it came.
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
	original := e.Data
	cleaned, emptied := false, false
	for {
		err := in.write(ctx, e, deadline.Sub(in.clock.now()))
		if err == nil {
			in.wake(e.AccountID)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		notEncodable := errors.Is(err, store.ErrNotEncodable)
		if notEncodable && !cleaned && !emptied {
			cleaned = true
			in.log.Error().Str("event", e.Kind).Msg("Event has values that cannot be encoded, stored without them")
			e.Data = store.Encodable(e.Data)
			e.Data[dataIncomplete] = true
			continue
		}
		if (notEncodable || errors.Is(err, store.ErrRefused)) && !emptied {
			emptied = true
			in.log.Error().Str("event", e.Kind).Msg("Event has data that cannot be stored, stored without it")
			e.Data = map[string]any{dataIncomplete: true}
			continue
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
		e.Data, cleaned, emptied = original, false, false
	}
}

// write tries once. A dead connection may never answer, so an attempt has its own
// limit within the time that is left.
func (in *Intake) write(ctx context.Context, e store.Event, left time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, min(left, databaseTimeout))
	defer cancel()
	_, err := in.out.Append(ctx, e)
	return err
}
