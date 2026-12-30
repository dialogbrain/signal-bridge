package session

import (
	"context"
	"errors"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	reapEvery = 10 * time.Minute
	// reapGrace is how old a pairing must be: the control server may store its row
	// only after the pairing has ended.
	reapGrace = 30 * time.Minute
	// unlinkFor is how long the device of an account that is gone is kept because
	// Signal does not unlink it. A new start of the process starts the time again.
	unlinkFor    = 24 * time.Hour
	pruneTimeout = time.Minute
)

// RunReaper removes, every 10 minutes until ctx ends, what belongs to accounts
// the control server no longer has, so that no Signal account stays taken by an
// account nobody can reach. Only the server's plain "no such account" counts: no
// answer, or age, never does.
func (m *Manager) RunReaper(ctx context.Context) {
	for {
		select {
		case <-m.After(reapEvery):
		case <-ctx.Done():
			return
		}
		m.reap(ctx)
	}
}

func (m *Manager) reap(ctx context.Context) {
	bindings, waiting, err := m.listAll(ctx)
	if err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("The accounts that are gone could not be looked for")
		return
	}
	bound := make(map[string]bool)
	for _, b := range bindings {
		bound[b.AccountID] = true
		if m.Now().Sub(b.PairedAt) < reapGrace || m.spared(ctx, b.AccountID) {
			continue
		}
		exists, known := m.Control.Exists(ctx, b.AccountID)
		if known && exists {
			delete(m.unlinkFailedSince, b.AccountID)
		} else if known {
			if err := m.remove(ctx, b); err != nil {
				m.reapFailed(b.AccountID, err)
			}
		}
	}
	for _, id := range waiting {
		if !bound[id] {
			m.settleUnbound(ctx, id)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, pruneTimeout)
	defer cancel()
	if err := m.Sender.Prune(ctx); err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("Old events are not removed")
	}
}

// listAll returns every binding, and every account that has waiting events.
func (m *Manager) listAll(ctx context.Context) (bindings []store.Binding, waiting []string, err error) {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	if bindings, err = m.DB.List(ctx); err != nil {
		return nil, nil, err
	}
	waiting, err = m.DB.Accounts(ctx)
	return bindings, waiting, err
}

func (m *Manager) reapFailed(accountID string, err error) {
	m.Log.Error().Err(logid.Error(err)).Str("account", logid.Short(accountID)).
		Msg("An account that is gone is not removed yet")
}

// spared says whether the account must not be removed whatever the control server
// says: while it is suspended, which it is when it moves elsewhere, and while it
// is being paired.
func (m *Manager) spared(ctx context.Context, accountID string) bool {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	suspended, err := m.DB.Suspended(ctx, accountID)
	return err != nil || suspended || m.pairing(accountID)
}

// remove unlinks the device of an account that is gone and deletes what is stored
// for it, but for the events, which are parked.
func (m *Manager) remove(ctx context.Context, b store.Binding) error {
	id := b.AccountID
	defer m.lockOperations(id)()
	unlock, err := m.lockACI(ctx, b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	if same, err := m.stillRemovable(ctx, b); err != nil || !same {
		return err
	}
	m.mu.Lock()
	m.account(id).wanted = false
	m.mu.Unlock()
	if err := m.stopAndUnlink(id, b.ACI); err != nil {
		if !m.giveUpUnlinking(id, err) {
			return err
		}
		m.Log.Error().Err(logid.Error(err)).Str("account", logid.Short(id)).
			Msg("Device of an account that is gone not unlinked: it stays in the phone's list")
	}
	if err := m.deleteKeys(ctx, b.ACI, func(ctx context.Context) error { return m.DB.Unbind(ctx, id) }); err != nil {
		return err
	}
	delete(m.unlinkFailedSince, id)
	m.Log.Warn().Str("account", logid.Short(id)).Msg("Account is gone, its link is removed")
	unlock() // the Signal account is free, and the sender may take its time
	return m.parkAll(ctx, id)
}

// parkAll sets the events aside that wait for an account that is gone.
func (m *Manager) parkAll(ctx context.Context, accountID string) error {
	m.Sender.Stop(accountID)
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	_, err := m.DB.ParkAll(ctx, accountID, deliver.ReasonGone)
	return err
}

// stillRemovable looks again once the locks are held: the account may have been
// suspended, paired or moved while they were waited for.
func (m *Manager) stillRemovable(ctx context.Context, b store.Binding) (bool, error) {
	now, err := m.binding(ctx, b.AccountID)
	if errors.Is(err, store.ErrNoBinding) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	return now.ACI == b.ACI && now.PairedAt.Equal(b.PairedAt) && !m.spared(ctx, b.AccountID), nil
}

// giveUpUnlinking says whether err is Signal's failure to unlink the device, and
// has been so for a day.
func (m *Manager) giveUpUnlinking(accountID string, err error) bool {
	if !errors.As(err, new(unlinkError)) {
		return false
	}
	since, known := m.unlinkFailedSince[accountID]
	if !known {
		since = m.Now()
		m.unlinkFailedSince[accountID] = since
	}
	return m.Now().Sub(since) >= unlinkFor
}

// settleUnbound decides about the events that wait for an account without a
// link, such as one whose Signal account was taken over by another: they are
// delivered if the account exists, and parked if it is gone.
func (m *Manager) settleUnbound(ctx context.Context, accountID string) {
	exists, known := m.Control.Exists(ctx, accountID)
	switch {
	case !known:
	case exists:
		m.release(accountID)
	case !m.spared(ctx, accountID):
		if err := m.parkUnbound(ctx, accountID); err != nil {
			m.reapFailed(accountID, err)
		}
	}
}

// release lets the account's events go although it has no link, unless the
// process ends.
func (m *Manager) release(accountID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.Sender.Release(accountID)
	}
}

func (m *Manager) parkUnbound(ctx context.Context, accountID string) error {
	defer m.lockOperations(accountID)()
	// It may have been paired since it was listed.
	if _, err := m.binding(ctx, accountID); !errors.Is(err, store.ErrNoBinding) {
		return err
	}
	return m.parkAll(ctx, accountID)
}
