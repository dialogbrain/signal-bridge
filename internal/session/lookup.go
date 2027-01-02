package session

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// lookupWithin is how long a lookup may take: less than the 30 seconds after which many
// HTTP clients give up, and than the 20 of the library.
const lookupWithin = 18 * time.Second

var (
	// ErrUnknownGroup: the account has never seen the group.
	ErrUnknownGroup = errors.New("nothing is known of the group")
	// ErrLookupTimeout: there was no answer in time.
	ErrLookupTimeout = errors.New("Signal has not answered in time")
	// ErrLookupFailed: Signal, or the way to it, has failed.
	ErrLookupFailed = errors.New("the lookup has failed")
)

// Resolve finds the chat of a phone number. Its errors are signal.ErrBadNumber,
// signal.ErrNotOnSignal, a *signal.RateLimited, and those of lookUp.
func (m *Manager) Resolve(ctx context.Context, accountID, number string) (signal.Resolved, error) {
	if !signal.IsNumber(number) {
		return signal.Resolved{}, signal.ErrBadNumber
	}
	return lookUp(ctx, m, accountID, func(ctx context.Context, c signal.Client) (signal.Resolved, error) {
		return c.Resolve(ctx, number)
	})
}

// Contact returns what is known of a person, which can be nothing but the ACI. Its errors
// are a BadRequest and those of lookUp.
func (m *Manager) Contact(ctx context.Context, accountID, aci string) (*signal.Contact, error) {
	id, ok := parseACI(aci)
	if !ok {
		return nil, &BadRequest{"bad_aci", "the contact in the path must be an ACI"}
	}
	return lookUp(ctx, m, accountID, func(ctx context.Context, c signal.Client) (*signal.Contact, error) {
		return c.Contact(ctx, id)
	})
}

// Group returns a group by its bare id, at least at the revision anybody has told of. Its
// errors are a BadRequest, ErrUnknownGroup, ErrNotInGroup and those of lookUp.
func (m *Manager) Group(ctx context.Context, accountID, id string) (*signal.Group, error) {
	chat, err := signal.ParseChat(signal.Chat{Group: types.GroupIdentifier(id)}.String())
	if err != nil {
		return nil, &BadRequest{"bad_group", "the group in the path must be the id of one, in base64"}
	}
	return lookUp(ctx, m, accountID, func(ctx context.Context, c signal.Client) (*signal.Group, error) {
		noted, err := m.notedChat(ctx, accountID, chat.String())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStorage, err)
		}
		return m.readGroup(ctx, c, chatOf{accountID, chat.String()}, id, noted)
	})
}

// lookUp asks the account's client, which has to be connected. It fails with
// ErrUnknownAccount, ErrSuspended, ErrLoggedOut, ErrNotReady, ErrNotConnected,
// ErrLookupTimeout, ErrLookupFailed, ErrStorage, ErrStarting, ErrShutdown or the error of
// ctx. The library can wait for ever for an answer that is lost, so nobody waits for it
// longer than lookupWithin.
func lookUp[T any](
	ctx context.Context, m *Manager, accountID string, ask func(ctx context.Context, c signal.Client) (T, error),
) (result T, err error) {
	end, err := m.beginSend()
	if err != nil {
		return result, err
	}
	defer end()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		result T
		err    error
	}
	over := make(chan outcome, 1)
	go func() {
		var o outcome
		defer func() {
			if r := recover(); r != nil { // it would end the process, for all accounts
				o.err = fmt.Errorf("the lookup has panicked: %T", r)
			}
			over <- o
		}()
		var c signal.Client
		if c, o.err = m.clientToAsk(ctx, accountID); o.err == nil {
			o.result, o.err = ask(ctx, c)
		}
	}()
	select {
	case o := <-over:
		if o.err != nil && ctx.Err() == nil {
			o.err = m.lookupError(accountID, o.err)
		}
		return o.result, o.err
	case <-m.After(lookupWithin):
		return result, ErrLookupTimeout
	case <-ctx.Done():
		return result, ctx.Err()
	}
}

func (m *Manager) clientToAsk(ctx context.Context, accountID string) (signal.Client, error) {
	if _, err := m.connectable(ctx, accountID); refused(err) {
		return nil, err
	} else if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStorage, err)
	}
	c, connected := m.connectedClient(accountID)
	if !connected {
		return nil, ErrNotConnected
	}
	return c, nil
}

// lookupError tells the errors a caller can do something about from the others.
func (m *Manager) lookupError(accountID string, err error) error {
	switch {
	case refused(err), errors.Is(err, ErrNotConnected), errors.Is(err, ErrStorage), errors.Is(err, signal.ErrRateLimited),
		errors.Is(err, signal.ErrNotOnSignal), errors.Is(err, signal.ErrBadNumber), errors.Is(err, ErrGroupEnded),
		errors.Is(err, ErrMayNotAdd), errors.Is(err, ErrBanned), errors.Is(err, ErrGroupFull), errors.Is(err, ErrMemberRefused),
		errors.Is(err, ErrGroupBusy):
		return err
	case errors.Is(err, signal.ErrStopped):
		return ErrNotConnected
	case errors.Is(err, signalmeow.ErrGroupMasterKeyNotFound):
		return ErrUnknownGroup
	case errors.Is(err, signalmeow.AuthorizationFailedError), errors.Is(err, signalmeow.NotFoundError),
		errors.Is(err, signalmeow.ErrNotAMember):
		return ErrNotInGroup
	case errors.Is(err, context.DeadlineExceeded): // the library has limits of its own
		return ErrLookupTimeout
	}
	// Its text can have the number or the group in it.
	kind := err
	for inner := err; inner != nil; inner = errors.Unwrap(inner) {
		kind = inner
	}
	m.Log.Warn().Str("account", logid.Short(accountID)).Str("error", fmt.Sprintf("%T", kind)).Msg("A lookup has failed")
	return ErrLookupFailed
}
