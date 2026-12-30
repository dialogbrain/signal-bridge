package session

import (
	"context"
	"errors"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// Rebind moves the link of from, and everything stored for it, to the account to,
// which is confirmed and connected. After an error both are as they were.
//
// Errors: ErrPairing, ErrUnknownAccount, ErrNotReady, ErrNotStopped, ErrSuspended,
// store.ErrTargetLive, store.ErrOtherAccount, and those of the database. Repeating
// a Rebind that has succeeded succeeds.
func (m *Manager) Rebind(from, to string) error {
	defer m.lockOperations(from, to)()
	if m.pairing(from) || m.pairing(to) {
		return ErrPairing
	}
	if from == to {
		return m.confirm(to)
	}
	b, err := m.bindingToRebind(from, to)
	if err != nil || b == nil {
		return err
	}
	unlock, err := m.lockACI(context.Background(), b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	if err := m.stopAndRebind(from, to); err != nil {
		for _, id := range []string{from, to} {
			m.startSender(id)
			m.startAgain(id)
		}
		return err
	}
	m.mu.Lock()
	m.account(from).wanted = false
	m.mu.Unlock()
	m.startSender(to)
	_, _ = m.startRun(to) // which fails only at shutdown
	m.Log.Info().Str("from", logid.Short(from)).Str("to", logid.Short(to)).Msg("Link moved to another account")
	return nil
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
		_, err = m.readyBinding(to)
		return nil, err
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
	return m.DB.Rebind(ctx, from, to)
}
