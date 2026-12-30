package session

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// Logout unlinks the account's device from Signal and deletes its keys. The
// binding stays, logged out, so that events that wait are still delivered. No
// logged_out event is sent.
//
// A pairing of the account that nobody has scanned yet is cancelled, whatever comes after.
// While one that was scanned makes its link, nothing is done and ErrBusy is returned: only
// when it has ended is there a link to remove, or none.
//
// When the client does not stop or Signal does not unlink the device, nothing is
// deleted, a client that ran is started again, and ErrNotStopped or ErrNotUnlinked is
// returned. ErrBusy also says that the link could not be looked at. When
// only the deletion fails the client stays stopped: Logout has to be repeated.
// Logging out an account that is logged out does nothing.
func (m *Manager) Logout(accountID string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	m.CancelPairing(accountID)
	if m.pairing(accountID) {
		return ErrBusy
	}
	b, err := m.readyBinding(accountID)
	if err != nil || b.LoggedOutAt != nil {
		return err
	}
	unlock, err := m.lockACI(context.Background(), b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	// A pairing may have changed it before the lock was free.
	if b, err = m.readyBinding(accountID); err != nil || b.LoggedOutAt != nil {
		return err
	}
	if err := m.stopAndUnlink(accountID, b.ACI); err != nil {
		m.startAgain(accountID)
		return err
	}
	m.mu.Lock()
	m.accounts[accountID].wanted = false
	m.mu.Unlock()
	return m.deleteKeys(context.Background(), accountID, b.ACI, func(ctx context.Context) error {
		return m.DB.MarkLoggedOut(ctx, accountID)
	})
}

// startAgain starts the client that an operation has stopped, if one was wanted.
// The caller holds the operation lock.
func (m *Manager) startAgain(accountID string) {
	m.mu.Lock()
	wanted := m.accounts[accountID].wanted
	m.mu.Unlock()
	if wanted {
		_, _ = m.startRun(accountID) // which fails only at shutdown
	}
}

// stopAndUnlink stops the account's client and removes its device from the Signal
// account, whose lock the caller holds. Without keys there is nothing to remove.
func (m *Manager) stopAndUnlink(accountID string, aci uuid.UUID) error {
	if err := m.Stop(accountID); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	deviceID, password, found, err := m.DB.DeviceCreds(ctx, aci)
	if err != nil || !found {
		return err
	}
	ctx, cancel = context.WithTimeout(context.Background(), unlinkTimeout)
	defer cancel()
	if err := m.Unlink(ctx, signal.Creds{ACI: aci, DeviceID: deviceID, Password: password}); err != nil {
		return unlinkError{err}
	}
	return nil
}

// ErrNotUnlinked: Signal has not unlinked the device, and nothing was deleted.
var ErrNotUnlinked = errors.New("Signal has not unlinked the device")

// unlinkError: Signal has not unlinked the device.
type unlinkError struct{ error }

func (e unlinkError) Unwrap() error { return e.error }

func (e unlinkError) Is(target error) bool { return target == ErrNotUnlinked }

// deleteKeys deletes the keys of a Signal account, whose lock the caller holds,
// together with what record writes, both or neither. Before that it deletes the account's
// history, which can be large. The client has stopped.
func (m *Manager) deleteKeys(ctx context.Context, accountID string, aci uuid.UUID, record func(ctx context.Context) error) error {
	dropping, cancel := context.WithTimeout(ctx, dropWithin)
	defer cancel()
	if err := m.DB.DropHistory(dropping, accountID, aci.String()); err != nil {
		return err
	}
	m.sweepSoon()
	ctx, cancel = context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	return m.DB.Txn(ctx, func(ctx context.Context) error {
		if err := record(ctx); err != nil {
			return err
		}
		if err := m.DB.Signal().DeleteDevice(ctx, &signalstore.DeviceData{ACI: aci}); err != nil {
			return fmt.Errorf("delete the keys: %w", err)
		}
		return nil
	})
}

// recordLoggedOut tells the control server that Signal has unlinked the device of
// the binding b, marks the account and deletes the keys. The client has stopped.
// After an error, or a stop in the middle, nothing is lost: the next connection
// is refused by Signal too, and the event is stored once.
func (m *Manager) recordLoggedOut(ctx context.Context, accountID string, b *store.Binding) error {
	unlock, err := m.lockACI(ctx, b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	now, err := m.connectable(ctx, accountID)
	if err != nil {
		return err
	}
	if now.ACI != b.ACI || now.DeviceID != b.DeviceID || !now.PairedAt.Equal(b.PairedAt) {
		return errors.New("another device was linked meanwhile")
	}
	stored := m.Intake.Accept(ctx, store.Event{
		AccountID: accountID,
		Kind:      "logged_out",
		// Signal gives a device id again once it is free: only with the time of the
		// pairing is it this link's.
		DedupKey: fmt.Sprintf("logged_out:%d:%d", b.DeviceID, b.PairedAt.UnixMilli()),
		TS:       m.Now(),
		Data:     map[string]any{"device_id": b.DeviceID},
	})
	if !stored {
		return errors.New("the logged_out event is not stored")
	}
	return m.deleteKeys(ctx, accountID, b.ACI, func(ctx context.Context) error {
		return m.DB.MarkLoggedOut(ctx, accountID)
	})
}
