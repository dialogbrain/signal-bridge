package signal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/logid"
)

// maxEnds is how many clients in a row one envelope may end by a panic.
const maxEnds = 5

// envelopeOf returns the envelope of Signal that the library works on with ctx,
// or the zero value if it is none.
//
// The library passes no envelope on, but gives the logger in the context both of
// its times, before it does anything else with it. TestEnvelopeTheHandlerPanicsOn
// fails when a new version no longer does.
func envelopeOf(ctx context.Context) LostEnvelope {
	var line bytes.Buffer
	log := zerolog.Ctx(ctx).Output(&line).Level(zerolog.InfoLevel)
	log.Log().Send()
	var times struct {
		Sent   *uint64 `json:"envelope_timestamp"`
		Server *uint64 `json:"server_timestamp"`
	}
	if json.Unmarshal(line.Bytes(), &times) != nil || times.Sent == nil || times.Server == nil {
		return LostEnvelope{}
	}
	return LostEnvelope{ID: fmt.Sprintf("%d:%d", *times.Server, *times.Sent), SentAt: time.UnixMilli(int64(*times.Sent))}
}

// recipientStore tells which envelope is being handled: the library marks its
// sender as registered right before it hands on anything that was in it.
type recipientStore struct {
	signalstore.RecipientStore
	c *libClient
}

func (s recipientStore) MarkUnregistered(ctx context.Context, id libsignalgo.ServiceID, unregistered bool) {
	if !unregistered {
		e := envelopeOf(ctx)
		s.c.current.Store(&e)
	}
	s.RecipientStore.MarkUnregistered(ctx, id, unregistered)
}

// eventBuffer tells when an envelope was handled well: the library then removes the
// text it has kept of it.
type eventBuffer struct {
	signalstore.EventBuffer
	c *libClient
}

func (b eventBuffer) ClearBufferedEventPlaintext(ctx context.Context, hash [32]byte) error {
	b.c.current.Store(nil)
	if err := b.c.db.ForgetEnvelope(ctx, b.c.aci, envelopeOf(ctx).ID); err != nil && ctx.Err() == nil {
		b.c.ownLog.Warn().Err(logid.Error(err)).Msg("An envelope stays counted")
	}
	return b.EventBuffer.ClearBufferedEventPlaintext(ctx, hash)
}

// envelopeOfEvent returns the envelope an event has come in, or the zero value when
// that is not certain: for events that the library sends from other goroutines
// too, or before it says which envelope it is at.
func (c *libClient) envelopeOfEvent(e events.SignalEvent) LostEnvelope {
	switch e := e.(type) {
	case *events.Receipt:
		if e.Content.GetType() == signalpb.ReceiptMessage_DELIVERY {
			// Signal's own come before the library says which envelope it is at. So they
			// are all told apart by what is in them.
			var sent time.Time
			times := e.Content.GetTimestamp()
			if len(times) > 0 {
				sent = time.UnixMilli(int64(times[0]))
			}
			sum := sha256.Sum256(fmt.Append(nil, e.Sender, e.Content.GetType(), times))
			return LostEnvelope{ID: fmt.Sprintf("receipt:%x", sum[:16]), SentAt: sent}
		}
	case *events.ContactList:
		if e.IsFromDB {
			return LostEnvelope{}
		}
	case *events.QueueEmpty, *events.IdentityChange, *events.ProfileKeyChanged:
		return LostEnvelope{}
	}
	if current := c.current.Load(); current != nil {
		return *current
	}
	return LostEnvelope{}
}

// letGo decides about an envelope the handler has panicked on. Usually it returns
// false, and the client ends, for Signal to send the envelope again. One that has
// ended 5 clients in a row is let go, once its loss is recorded.
//
// Nothing else is ever let go. What could not be stored is tried again for as long
// as that lasts, whatever the database's error: none tells for certain that it is
// about the envelope and not about the server. A refusal of the handler means the
// same.
func (c *libClient) letGo(e LostEnvelope) bool {
	if e.ID == "" {
		return false
	}
	// Not the context of the envelope: it may be about to end.
	ctx, cancel := context.WithTimeout(context.Background(), letGoWithin)
	defer cancel()
	times, err := c.db.CountEnvelope(ctx, c.aci, e.ID)
	if err != nil {
		c.ownLog.Warn().Err(logid.Error(err)).Msg("An envelope the handler has panicked on is not counted")
	}
	if err != nil || times <= maxEnds || !c.recordLost(ctx, e) {
		return false
	}
	c.ownLog.Error().Int("times", times).Msg("The handler panics on an envelope every time, going on without it")
	return true
}
