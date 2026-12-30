package session

import "context"

// Suspend stops the account's client and keeps it from being connected or paired
// until Resume, also after the process starts again. The link stays, and events
// that wait are still delivered. An account that was never seen can be suspended.
//
// The suspension is recorded first. When the client then does not stop,
// ErrNotStopped is returned and the account is suspended all the same: Suspend
// can be called again to wait for the client.
func (m *Manager) Suspend(accountID, reason string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	if err := m.DB.Suspend(ctx, accountID, reason); err != nil {
		return err
	}
	return m.disconnect(accountID)
}

// Resume ends the suspension and connects the account. The suspension is over
// also when the account then cannot be connected, for which the errors are those
// of Connect.
func (m *Manager) Resume(accountID string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	if err := m.DB.Unsuspend(ctx, accountID); err != nil {
		return err
	}
	return m.connect(accountID)
}
