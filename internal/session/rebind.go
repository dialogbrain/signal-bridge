package session

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

var (
	// ErrTargetLive: the account to move to has a working link of its own.
	ErrTargetLive = store.ErrTargetLive
	// ErrOtherAccount: it is, or was, linked to another Signal account.
	ErrOtherAccount = store.ErrOtherAccount
)

// Rebind moves the link of from, and everything stored for it, to the account to,
// which is confirmed and connected. After an error both are as they were, unless
// the database could not even be asked whether the link has moved: repeating the
// call settles that.
//
// Errors: ErrPairing, ErrBusy, ErrUnknownAccount, ErrNotReady, ErrNotStopped,
// ErrSuspended, ErrTargetLive, ErrOtherAccount, and those of the database. Repeating
// a Rebind that has succeeded succeeds.
func (m *Manager) Rebind(from, to string) error {
	end, err := m.begin(from, to)
	if err != nil {
		return err
	}
	defer end()
	if m.pairing(from) || m.pairing(to) {
		return ErrPairing
	}
	if from == to {
		return m.confirm(to)
	}
	b, err := m.bindingToRebind(from, to)
	if err != nil {
		return err
	} else if b == nil {
		// The call that has moved it may have failed before it was connected, and
		// from's client, which has the same keys, may even run.
		if err := m.Stop(from); err != nil {
			return err
		}
		m.connectMoved(from, to)
		return nil
	}
	unlock, err := m.lockACI(context.Background(), b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	// It may have been paired again, or lost its link, before the lock was free.
	if now, err := m.readyBinding(from); err != nil {
		return err
	} else if now.ACI != b.ACI {
		return errOtherLink
	}
	if err := m.stopAndRebind(from, to); err != nil && !m.holds(to, b.ACI) {
		for _, id := range []string{from, to} {
			m.startSender(id)
			m.startAgain(id)
		}
		return err
	}
	m.connectMoved(from, to)
	m.Log.Info().Str("from", logid.Short(from)).Str("to", logid.Short(to)).Msg("Link moved to another account")
	return nil
}

// connectMoved connects the account to, which has from's link now.
func (m *Manager) connectMoved(from, to string) {
	m.forget(from)
	m.startSender(to)
	_, _ = m.startRun(to) // which fails only at shutdown
}

// holds says whether the account is linked to the Signal account. After a failed
// move that tells whether only the answer of the database was lost.
func (m *Manager) holds(accountID string, aci uuid.UUID) bool {
	b, err := m.binding(context.Background(), accountID)
	return err == nil && b.ACI == aci
}

// pairing says whether a pairing of the account is running.
func (m *Manager) pairing(accountID string) bool {
	switch m.PairState(accountID).State {
	case signal.StatePending, signal.StateScanned:
		return true
	}
	return false
}

// bindingToRebind returns from's binding, nil when it has moved to the account to
// already: the answer to an earlier call may have been lost.
func (m *Manager) bindingToRebind(from, to string) (*store.Binding, error) {
	b, err := m.readyBinding(from)
	if errors.Is(err, ErrUnknownAccount) {
		moved, err := m.binding(context.Background(), to)
		switch {
		case err != nil:
			return nil, err
		case moved.MovedFrom != from:
			return nil, ErrUnknownAccount // to's link was never from's
		case moved.ReadyAt == nil:
			return nil, ErrNotReady
		}
		return nil, nil
	}
	return b, err
}

// stopAndRebind stops all that writes for the two accounts and moves the link.
func (m *Manager) stopAndRebind(from, to string) error {
	for _, id := range []string{from, to} {
		if err := m.Stop(id); err != nil {
			return err
		}
	}
	for _, id := range []string{from, to} {
		m.Sender.Stop(id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	return m.rebind(ctx, from, to)
}
