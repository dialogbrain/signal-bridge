package signal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/logid"
)

// maxEnds is how many clients in a row one envelope may end.
const maxEnds = 5

// envelopeOf returns the envelope of Signal that the library works on with ctx,
// or the zero value if it is none.
//
// The library passes no envelope on, but gives the logger in the context both of
// its times, before it does anything else with it. TestEnvelopeThatCanNeverBeStored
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

// eventBuffer is the library's store of decrypted messages. The library asks it
// for every envelope before it decrypts it, one after the other: so it knows
// which one an event comes from.
type eventBuffer struct {
	signalstore.EventBuffer
	current atomic.Pointer[LostEnvelope]
}

func (b *eventBuffer) GetBufferedEvent(ctx context.Context, hash [32]byte) (*signalstore.BufferedEvent, error) {
	e := envelopeOf(ctx)
	b.current.Store(&e)
	return b.EventBuffer.GetBufferedEvent(ctx, hash)
}

// envelopeOfEvent returns the envelope an event has come in.
func (b *eventBuffer) envelopeOfEvent(e events.SignalEvent) LostEnvelope {
	switch e := e.(type) {
	case *events.Receipt:
		// Signal's own receipts are not encrypted, and so never in the buffer.
		times := e.Content.GetTimestamp()
		var sent time.Time
		if len(times) > 0 {
			sent = time.UnixMilli(int64(times[0]))
		}
		sum := sha256.Sum256(fmt.Append(nil, e.Sender, e.Content.GetType(), times))
		return LostEnvelope{ID: fmt.Sprintf("receipt:%x", sum[:16]), SentAt: sent}
	case *events.IdentityChange:
		return LostEnvelope{}
	case *events.ContactList:
		if e.IsFromDB { // from the storage sync
			return LostEnvelope{}
		}
	}
	if current := b.current.Load(); current != nil {
		return *current
	}
	return LostEnvelope{}
}

// letGo decides about an envelope, or about something that comes from none, that
// could not be stored. It returns false when the client has to end, for Signal
// to send the envelope again. But one that has ended 5 clients already, although
// the database takes writes, is let go: the library treats it as it always does
// when something fails, and what was in it is recorded as lost.
func (c *libClient) letGo(e LostEnvelope) bool {
	c.lettingGo.Lock()
	defer c.lettingGo.Unlock()
	if gone, known := c.gone[e.ID]; known {
		return gone
	}
	// Not the context of the envelope: it may be about to end.
	ctx, cancel := context.WithTimeout(context.Background(), countWithin)
	defer cancel()
	times, err := c.db.CountEnvelope(ctx, c.aci, e.ID)
	if err != nil {
		c.ownLog.Warn().Err(logid.Error(err)).Msg("The database takes no writes")
	}
	gone := err == nil && times > maxEnds && (e.ID == "" || c.recordLost(c.life, e))
	c.gone[e.ID] = gone
	if gone {
		c.ownLog.Error().Int("times", times).Bool("envelope", e.ID != "").
			Msg("Something could not be stored again and again, going on without it")
	}
	return gone
}
