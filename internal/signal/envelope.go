package signal

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	// maxEnds is how many clients in a row one envelope may end by a panic, and how many
	// processes in a row may die while it is worked on.
	maxEnds = 5
	// noteWithin is how long the end of the work on an envelope may take to be noted.
	noteWithin = 5 * time.Second
	// suspectWait is how long an envelope waits for others that may end the process.
	suspectWait = 5 * time.Minute
)

var errPanicked = errors.New("something has panicked on an event")

// identify tells an envelope from the others of its account. It has the same id when it comes
// again.
func identify(e *signalpb.Envelope) LostEnvelope {
	sum := sha256.New()
	fmt.Fprintf(sum, "%d %q %x %d ", e.GetType(), e.GetSourceServiceId(), e.GetSourceServiceIdBinary(), e.GetSourceDeviceId())
	sum.Write(e.GetContent())
	return LostEnvelope{
		ID:     fmt.Sprintf("%d:%d:%x", e.GetServerTimestamp(), e.GetClientTimestamp(), sum.Sum(nil)[:8]),
		SentAt: time.UnixMilli(int64(e.GetClientTimestamp())),
	}
}

// envelope is what the library calls for each envelope in place of handling it, which handle
// does. The envelope is confirmed only if this returns nil.
//
// # How an envelope that cannot be handled is found
//
// A panic can be recovered. It is counted, the client ends, and Signal sends the envelope
// again to the next one.
//
// Other failures end the process, and nothing can be counted then. So the envelope is noted
// before it is handled, and the note is taken back afterwards. A process that starts and finds
// notes knows what the one before was working on when it died: DB.CountCrashes.
//
// One that has failed 5 times in a row in one of these ways is let go when it comes again,
// once its loss is recorded.
//
// # Why that does not cost a healthy one
//
// The count is of one envelope, and goes when that was handled. A process that ends in order
// leaves no notes, whatever was in work. What was only near when another envelope, or
// something else, has ended the process has a count of 1 then, and from then on is a suspect:
// of these only one at a time is worked on, for all accounts. So when a suspect ends the
// process, no other one is counted for it.
//
// Nothing else is ever counted. What could not be stored is tried again for as long as that
// lasts, whatever the database's error: none tells for certain that it is about the envelope
// and not about the server. A refusal of the handler means the same.
func (c *libClient) envelope(ctx context.Context, envelope *signalpb.Envelope, handle func(context.Context) error) error {
	e := identify(envelope)
	failures, err := c.beginEnvelope(ctx, e)
	if err != nil {
		return err
	}
	defer func() { c.endEnvelope(e) }() // the last one that was begun
	if failures.Panics >= maxEnds || failures.Crashes >= maxEnds {
		return c.letGo(e, failures)
	}
	if failures.Crashes > 0 {
		c.endEnvelope(e) // it is not worked on while it waits
		select {
		case c.suspects <- struct{}{}:
			defer func() { <-c.suspects }()
		case <-c.after(suspectWait):
		case <-ctx.Done():
			return ctx.Err()
		}
		if _, err := c.beginEnvelope(ctx, e); err != nil {
			return err
		}
	}
	c.current.Store(&e)
	defer c.current.Store(nil)
	if err := c.guarded(ctx, e, handle); err != nil {
		return err
	}
	// For some envelopes, such as those with the user's own messages, the library does not tell
	// that the handler has refused. The client's life has ended then.
	if failures.Any() && c.life.Err() == nil {
		c.forgetEnvelope(e)
	}
	return nil
}

// guarded handles an envelope. A panic there would end the process.
func (c *libClient) guarded(ctx context.Context, e LostEnvelope, handle func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			failure := web.NewPanicError("an envelope", r)
			logPanic(c.ownLog, failure)
			c.countPanic(e)
			// This ends the context too, and so the transaction the library may have open.
			c.refuse(errPanicked)
			err = failure
		}
	}()
	return handle(ctx)
}

// refuse ends the client before anything else can be confirmed. While it is being stopped that
// does not cut the sends a stop still lets finish: it ends the client's life right after them.
func (c *libClient) refuse(why error) {
	if c.isStopping() {
		<-c.life.Done()
	}
	c.giveUp(why)
}

func (c *libClient) beginEnvelope(ctx context.Context, e LostEnvelope) (store.EnvelopeFailures, error) {
	limited, cancel := context.WithTimeout(ctx, handlerDatabaseWithin)
	defer cancel()
	failures, err := c.db.BeginEnvelope(limited, c.aci, e.ID)
	if err != nil {
		if ctx.Err() == nil {
			c.refuse(err)
		}
		return failures, err
	}
	return failures, nil
}

// endEnvelope notes that the envelope is not worked on any more. If that fails the note stays
// until the next envelope, or an end of the process in order.
func (c *libClient) endEnvelope(e LostEnvelope) {
	c.note("The end of the work on an envelope is not noted", func(ctx context.Context) error { return c.db.EndEnvelope(ctx, c.aci, e.ID) })
}

func (c *libClient) forgetEnvelope(e LostEnvelope) {
	c.note("An envelope stays counted", func(ctx context.Context) error { return c.db.ForgetEnvelope(ctx, c.aci, e.ID) })
}

func (c *libClient) countPanic(e LostEnvelope) {
	c.note("A panic on an envelope is not counted", func(ctx context.Context) error { return c.db.CountPanic(ctx, c.aci, e.ID) })
}

// note writes to the bridge's own tables. The context of the envelope may have ended.
func (c *libClient) note(failed string, write func(ctx context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), noteWithin)
	defer cancel()
	if err := write(ctx); err != nil {
		c.ownLog.Warn().Err(logid.Error(err)).Msg(failed)
	}
}

// letGo gives an envelope up without looking at it again, once its loss is recorded. Until then
// it comes again.
func (c *libClient) letGo(e LostEnvelope, failures store.EnvelopeFailures) error {
	ctx, cancel := context.WithTimeout(context.Background(), letGoWithin)
	defer cancel()
	if !c.recordLost(ctx, e) {
		c.refuse(errEventRefused)
		return errEventRefused
	}
	c.ownLog.Error().Int("panics", failures.Panics).Int("crashes", failures.Crashes).
		Msg("An envelope cannot be handled, going on without it")
	// It stays counted: it comes once more if the confirmation gets lost.
	return nil
}

// envelopeOfEvent returns the envelope an event has come in, or nil when that is not certain:
// for events that the library sends from other goroutines too.
func (c *libClient) envelopeOfEvent(e events.SignalEvent) *LostEnvelope {
	switch e := e.(type) {
	case *events.ContactList:
		if e.IsFromDB {
			return nil
		}
	case *events.QueueEmpty, *events.IdentityChange, *events.ProfileKeyChanged:
		return nil
	}
	return c.current.Load()
}
