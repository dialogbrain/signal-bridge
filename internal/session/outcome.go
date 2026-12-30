package session

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/source"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// Why something was not sent, or may not have been. These are all the words there are.
const (
	SendNotConnected = "not_connected"
	// SendUnregistered: the person, or everybody in the group, is not on Signal any more.
	SendUnregistered = "unregistered"
	SendNotInGroup   = "not_in_group"
	SendAdminsOnly   = "admins_only"
	SendRateLimited  = "rate_limited"
	// SendChallenge: Signal wants a person to prove on the phone to be one.
	SendChallenge = "challenge_required"
	// SendNetwork: the connection to Signal, or Signal itself, has failed.
	SendNetwork = "network"
	// SendStorage: the bridge's own database, or its disk, has failed.
	SendStorage = "storage"
	SendTimeout = "timeout"
	// SendInterrupted: the connection, or the process, was ended meanwhile.
	SendInterrupted = "interrupted"
	SendRefused     = "refused"

	// SendSourceUnreachable: the server a file is on has not given it, or not all of it.
	SendSourceUnreachable = "source_unreachable"
	// SendSourceRefused: that server has answered with something else than the file.
	SendSourceRefused = "source_refused"
	SendTooLarge      = "too_large"
	SendUploadFailed  = "upload_failed"
)

var (
	// ErrNotConnected: the account has no connection to Signal at the moment.
	ErrNotConnected = errors.New("the account is not connected")
	// ErrNotInGroup: Signal does not show the group to the account, or no longer.
	ErrNotInGroup = errors.New("the account is not in the group")

	errAdminsOnly  = errors.New("only admins may write to the group")
	errGroupEnded  = errors.New("the group was ended")
	errNoTurn      = errors.New("others were sent first for too long")
	errBehindFiles = errors.New("files are sent first, and it waits for them")
	errPanicked    = errors.New("sending has panicked")
)

// outcomeOf says what became of a send from what it has returned. begun says whether
// the message itself was given to the library: before that nobody can have got it.
// After it an error means that only when it says so. An error nobody has named here
// is one after which somebody may have the message.
func outcomeOf(o signal.Outcome, err error, begun bool) store.SendResult {
	var limited *signal.RateLimited
	failed := func(code string) store.SendResult { return store.SendResult{State: store.SendFailed, Error: code} }
	switch {
	case err == nil && o.Delivered == 0 && o.Missed > 0: // a Client answers this with an error
		return store.SendResult{State: store.SendUnknown, Missed: o.Missed, Error: SendNetwork}
	case err == nil:
		return store.SendResult{State: store.SendSent, Delivered: o.Delivered, Missed: o.Missed}
	case errors.Is(err, errBehindFiles):
		return store.SendResult{State: store.SendRunning}

	case errors.Is(err, ErrNotConnected), errors.Is(err, signal.ErrStopped) && !errors.Is(err, signal.ErrCutOff):
		return failed(SendNotConnected)
	case errors.Is(err, signalmeow.ErrUnregisteredUser):
		return failed(SendUnregistered)
	case errors.As(err, &limited):
		r := failed(SendRateLimited)
		if limited.Challenge {
			r.Error = SendChallenge
		}
		r.RetryAfter = int(math.Ceil(limited.RetryAfter.Seconds()))
		return r
	// The library asks for the group before it sends.
	case errors.Is(err, ErrNotInGroup), errors.Is(err, signalmeow.ErrGroupMasterKeyNotFound),
		errors.Is(err, signalmeow.AuthorizationFailedError), errors.Is(err, signalmeow.NotFoundError):
		return failed(SendNotInGroup)
	case errors.Is(err, errAdminsOnly):
		return failed(SendAdminsOnly)
	case errors.Is(err, signal.ErrRefused), errors.Is(err, errGroupEnded):
		return failed(SendRefused)
	}

	r := store.SendResult{State: store.SendUnknown, Error: SendNetwork}
	if !begun || errors.Is(err, signal.ErrNotSent) {
		r.State = store.SendFailed
	}
	switch {
	case errors.Is(err, ErrStorage):
		r.Error = SendStorage
	case errors.Is(err, errNoTurn), errors.Is(err, context.DeadlineExceeded):
		r.Error = SendTimeout
	case errors.Is(err, signal.ErrCutOff), errors.Is(err, context.Canceled):
		r.Error = SendInterrupted
	case errors.Is(err, source.ErrUnreachable):
		r.Error = SendSourceUnreachable
	case errors.Is(err, source.ErrRefused):
		r.Error = SendSourceRefused
	case errors.Is(err, source.ErrTooLarge):
		r.Error = SendTooLarge
	case errors.Is(err, errUpload):
		r.Error = SendUploadFailed
	}
	return r
}

// try runs one attempt to send, and waits for it for the given time. do calls begin
// right before it gives the message to the library, and stops there if that is false.
// After the time is over nothing begins any more, and what had begun is unknown.
//
// Without late, that is cut then. Otherwise it may go on for lateWithin more, because
// cutting it is what would leave some of a group without the message. Then goesOn is
// true, and late gets what becomes of it, which can still be unknown.
func (m *Manager) try(
	within time.Duration, do func(ctx context.Context, begin func() bool) (signal.Outcome, error), late func(store.SendResult),
) (r store.SendResult, goesOn bool) {
	const begun, over = 1, 2
	var stage atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan store.SendResult, 1)
	go func() {
		defer cancel()
		o, err := m.guarded(func() (signal.Outcome, error) {
			return do(ctx, func() bool { return stage.CompareAndSwap(0, begun) })
		})
		result <- outcomeOf(o, err, stage.Load() == begun)
	}()
	select {
	case r := <-result:
		return r, false
	case <-m.After(within):
	}
	if stage.CompareAndSwap(0, over) {
		cancel()
		return store.SendResult{State: store.SendFailed, Error: SendTimeout}, false
	}
	if late == nil {
		cancel()
	} else {
		go func() {
			var r store.SendResult
			select {
			case r = <-result:
			case <-m.After(lateWithin):
				cancel()
				r = <-result // the library may have an answer all the same
			}
			late(r)
		}()
	}
	return store.SendResult{State: store.SendUnknown, Error: SendTimeout}, late != nil
}

// guarded makes a panic an error: it would end the process, for all accounts.
func (m *Manager) guarded(do func() (signal.Outcome, error)) (o signal.Outcome, err error) {
	defer func() {
		if r := recover(); r != nil {
			m.Log.Error().Str("panic", fmt.Sprintf("%T", r)).Bytes("stack", debug.Stack()).Msg("Sending has panicked")
			o, err = signal.Outcome{}, errPanicked
		}
	}()
	return do()
}
