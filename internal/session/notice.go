package session

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// noticeWithin is how long a notice may take.
const noticeWithin = 15 * time.Second

// Read tells the author of a message, and the account's phone, that it was read. It
// is tried once, and what became of it is not kept. The errors are those of
// SendContent.
func (m *Manager) Read(ctx context.Context, accountID, chat string, target Target) (SendResult, error) {
	if _, err := checkChat(chat); err != nil {
		return SendResult{}, err
	}
	author, err := checkTarget(target)
	if err != nil {
		return SendResult{}, err
	}
	return m.notice(ctx, accountID, func(
		ctx context.Context, c signal.Client, self uuid.UUID, begin func() bool,
	) (signal.Outcome, error) {
		if author == self {
			return signal.Outcome{}, nil // there is nobody to tell
		}
		if !begin() {
			return signal.Outcome{}, ctx.Err()
		}
		// Not to the chat, which may be a group.
		to := signal.Chat{User: libsignalgo.NewACIServiceID(author)}
		return c.Send(ctx, to.String(), signalmeow.ReadReceptMessageForTimestamps([]uint64{target.Timestamp}))
	})
}

// Typing shows in the chat that the account is writing, or no longer is. It is like
// Read otherwise.
func (m *Manager) Typing(ctx context.Context, accountID, chat string, started bool) (SendResult, error) {
	to, err := checkChat(chat)
	if err != nil {
		return SendResult{}, err
	}
	return m.notice(ctx, accountID, func(
		ctx context.Context, c signal.Client, self uuid.UUID, begin func() bool,
	) (signal.Outcome, error) {
		if to.User == libsignalgo.NewACIServiceID(self) {
			return signal.Outcome{}, nil
		}
		if _, err := m.prepareChat(ctx, c, accountID, self, to, false); err != nil {
			return signal.Outcome{}, err
		}
		if !begin() {
			return signal.Outcome{}, ctx.Err()
		}
		return c.Send(ctx, chat, signalmeow.TypingMessage(started))
	})
}

func (m *Manager) notice(ctx context.Context, accountID string, do func(
	ctx context.Context, c signal.Client, self uuid.UUID, begin func() bool,
) (signal.Outcome, error)) (SendResult, error) {
	end, err := m.beginSend()
	if err != nil {
		return SendResult{}, err
	}
	return detached(ctx, func() (SendResult, error) {
		defer end()
		b, err := m.linked(accountID)
		if err != nil {
			return SendResult{}, err
		}
		r, _ := m.try(noticeWithin, func(ctx context.Context, begin func() bool) (signal.Outcome, error) {
			c, connected := m.connectedClient(accountID)
			if !connected {
				return signal.Outcome{}, ErrNotConnected
			}
			return do(ctx, c, b.ACI, begin)
		}, nil)
		return resultOf(r, b.ACI, "", 0), nil
	})
}
