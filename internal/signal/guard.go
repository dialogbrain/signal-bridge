package signal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// refusal is a pairing the bridge itself turns down. It is the state's code.
type refusal string

func (r refusal) Error() string { return "refused: " + string(r) }

// guard is the device store one pairing gives to the library. The library
// stores a newly linked device by its Signal account alone, over the keys of a
// connection that works; which account was scanned is known only then. So the
// guard checks in PutDevice whose Signal account it is, before anything is
// written. The rest is the library's own store.
//
// From PutDevice on the guard holds the lock of the Signal account, until
// release. Its fields are for the Pairer once the library has finished.
type guard struct {
	signalstore.DeviceStore

	db        *store.DB
	control   Control
	stopper   Stopper
	after     func(time.Duration) <-chan time.Time
	accountID string
	log       zerolog.Logger

	// linked is the device Signal has just linked, whatever became of it here.
	linked *Creds
	// old is the device the new one replaces and that is still to be unlinked.
	old *Creds
	// stopped is the account whose client was stopped, or was asked to stop.
	stopped string
	// tried: the write was begun. written: it is known to have succeeded.
	tried, written bool
	unlock         func()
}

func (p *Pairer) newGuard(accountID string, log zerolog.Logger) *guard {
	return &guard{
		DeviceStore: p.db.Signal(),
		db:          p.db, control: p.control, stopper: p.stopper,
		after: p.after, accountID: accountID, log: log,
	}
}

// release gives up the lock of the Signal account, if it is held.
func (g *guard) release() {
	if g.unlock != nil {
		g.unlock()
	}
}

// PutDevice stores the new device and binds the account to it, if the account
// may have this Signal account. The library calls it in a goroutine of its own,
// where a panic would end the process.
func (g *guard) PutDevice(ctx context.Context, device *signalstore.DeviceData) (err error) {
	defer recovered(&err)
	if g.linked != nil {
		return errors.New("a second device in one pairing")
	}
	linked := credsOf(device)
	g.linked = &linked
	if g.unlock, err = g.db.LockACI(ctx, device.ACI); err != nil {
		return err
	}
	replaced, err := g.check(ctx, device.ACI)
	if err != nil {
		return err
	}
	if replaced != nil {
		if err := g.stop(ctx, replaced.AccountID); err != nil {
			return fmt.Errorf("stop the old client: %w", err)
		}
	}
	stored, err := g.DeviceStore.DeviceByACI(ctx, device.ACI)
	if err != nil {
		return fmt.Errorf("read the old device: %w", err)
	}
	if stored != nil && replaced == nil {
		g.log.Warn().Str("aci", logid.Short(device.ACI.String())).
			Msg("Keys with no binding are replaced, their device will be unlinked")
	}
	// Signal has let go of a device that was logged out. This account's own is
	// unlinked all the same, in case the mark is wrong.
	letGo := replaced != nil && replaced.AccountID != g.accountID && replaced.LoggedOutAt != nil
	if stored != nil && !letGo {
		old := credsOf(&stored.DeviceData)
		g.old = &old
	}
	return g.write(ctx, device, stored, replaced)
}

// stop stops the account's client, but does not wait for ever: the lock is held.
func (g *guard) stop(ctx context.Context, accountID string) error {
	g.stopped = accountID
	stopped := make(chan error, 1)
	go func() {
		var err error
		defer func() { stopped <- err }()
		defer recovered(&err)
		err = g.stopper.Stop(accountID)
	}()
	select {
	case err := <-stopped:
		return err
	case <-g.after(stopWithin):
		return errors.New("it took too long")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// check decides whether the account may have the Signal account. It returns the
// binding the new one replaces, nil when there is none, or a refusal.
func (g *guard) check(ctx context.Context, aci uuid.UUID) (*store.Binding, error) {
	if suspended, err := g.db.Suspended(ctx, g.accountID); err != nil {
		return nil, err
	} else if suspended {
		return nil, refusal(CodeSuspended)
	}
	own, err := g.db.ByAccount(ctx, g.accountID)
	switch {
	case errors.Is(err, store.ErrNoBinding):
	case err != nil:
		return nil, err
	case own.ACI == aci:
		return own, nil
	default:
		return nil, refusal(CodeOtherAccount)
	}

	other, err := g.db.ByACI(ctx, aci)
	if errors.Is(err, store.ErrNoBinding) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if suspended, err := g.db.Suspended(ctx, other.AccountID); err != nil {
		return nil, err
	} else if suspended {
		return nil, refusal(CodeAlreadyConnected)
	}
	if other.LoggedOutAt != nil {
		return other, nil
	}
	if exists, known := g.control.Exists(ctx, other.AccountID); known && !exists {
		return other, nil
	}
	return nil, refusal(CodeAlreadyConnected)
}

// notSuspended checks once more, in the transaction that writes, what check has found long
// before. Whoever suspends one of the accounts from then on waits for the end of that.
func (g *guard) notSuspended(ctx context.Context, replaced *store.Binding) error {
	if err := g.db.HoldSuspensions(ctx); err != nil {
		return err
	}
	if suspended, err := g.db.Suspended(ctx, g.accountID); err != nil {
		return err
	} else if suspended {
		return refusal(CodeSuspended)
	}
	if replaced == nil || replaced.AccountID == g.accountID {
		return nil
	}
	if suspended, err := g.db.Suspended(ctx, replaced.AccountID); err != nil {
		return err
	} else if suspended {
		return refusal(CodeAlreadyConnected)
	}
	return nil
}

// write stores the device and the binding, both or neither.
func (g *guard) write(ctx context.Context, device *signalstore.DeviceData, stored *signalstore.Device, replaced *store.Binding) error {
	g.tried = true
	err := g.db.Txn(ctx, func(ctx context.Context) error {
		if err := g.notSuspended(ctx, replaced); err != nil {
			return err
		}
		if replaced != nil && replaced.AccountID != g.accountID {
			if err := g.db.Unbind(ctx, replaced.AccountID); err != nil {
				return err
			}
		}
		// The library does this too, but goes on when it fails: the new device
		// would then use the old one's sessions.
		if stored != nil {
			if err := stored.ClearDeviceKeys(ctx); err != nil {
				return fmt.Errorf("clear the old device's keys: %w", err)
			}
		}
		if err := g.DeviceStore.PutDevice(ctx, device); err != nil {
			return fmt.Errorf("store the device: %w", err)
		}
		return g.db.Bind(ctx, store.Binding{AccountID: g.accountID, ACI: device.ACI, DeviceID: device.DeviceID})
	})
	g.written = err == nil
	if g.written && replaced != nil && replaced.AccountID != g.accountID {
		// The history of the other account's phone is not this account's. If this fails
		// nobody builds it, and the sweep removes it.
		if err := g.db.ClearArchive(ctx, device.ACI.String()); err != nil {
			g.log.Warn().Err(logid.Error(err)).Msg("The archive of the account before is not removed yet")
		}
	}
	return err
}

// recovered turns a panic into an error. It must be deferred itself. The error tells the type
// of the panic only: its value can have anything in it.
func recovered(err *error) {
	if r := recover(); r != nil {
		*err = web.NewPanicError("a call of the library", r)
	}
}

// logPanic logs where something has panicked.
func logPanic(log zerolog.Logger, err *web.PanicError) {
	log.Error().Str("where", err.Where).Str("panic", err.Type).Bytes("stack", err.Stack).Msg("The Signal library has panicked")
}
