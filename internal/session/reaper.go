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

// unlinkFailure is since when the device of one pairing could not be unlinked.
type unlinkFailure struct{ pairedAt, since time.Time }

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
			delete(m.unlinkFailed, b.AccountID)
			m.bringBack(b.AccountID)
		} else if known {
			if err := m.remove(ctx, b); err != nil {
				m.reapFailed(b.AccountID, err)
			}
		}
	}
	m.forgetUnbound(ctx, bound)
	for _, id := range waiting {
		if !bound[id] {
			m.settleUnbound(ctx, id)
		}
	}
	m.removeLeftovers(ctx)
	m.sweepHistory(ctx)
	ctx, cancel := context.WithTimeout(ctx, pruneTimeout)
	defer cancel()
	if err := m.Sender.Prune(ctx); err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("Old events are not removed")
	}
	if _, err := m.DB.PruneSends(ctx); err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("Old sends are not removed")
	}
}

// removeLeftovers removes what is stored of the messages of accounts that have lost their link
// to another one, or whose removal was not finished, once they are gone.
func (m *Manager) removeLeftovers(ctx context.Context) {
	listing, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	list, err := m.DB.Leftovers(listing)
	if err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("What accounts have left could not be looked for")
		return
	}
	for _, id := range list {
		if exists, known := m.Control.Exists(ctx, id); !known || exists || m.spared(ctx, id) {
			continue
		}
		if err := m.parkUnbound(ctx, id); err != nil {
			m.reapFailed(id, err)
		}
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

// bringBack connects an account that exists, should be connected, and has no
// client: its removal was begun and not finished, or a pairing of another account
// has stopped the client and then failed.
func (m *Manager) bringBack(accountID string) {
	if !m.leftStopped(accountID) {
		return
	}
	end, err := m.begin(accountID)
	if err != nil {
		return
	}
	defer end()
	if m.leftStopped(accountID) {
		_, _ = m.startRun(accountID) // which fails only at shutdown
	}
}

func (m *Manager) leftStopped(accountID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.accounts[accountID]
	return a != nil && a.wanted && (a.run == nil || a.run.ctx.Err() != nil)
}

// forgetUnbound forgets the accounts that have lost their link to another one.
func (m *Manager) forgetUnbound(ctx context.Context, bound map[string]bool) {
	var unbound []string
	m.mu.Lock()
	for id := range m.accounts {
		if !bound[id] {
			unbound = append(unbound, id)
		}
	}
	m.mu.Unlock()
	for _, id := range unbound {
		end, err := m.begin(id)
		if err != nil {
			return
		}
		// It may have been paired since the accounts were listed.
		if _, err := m.binding(ctx, id); errors.Is(err, store.ErrNoBinding) {
			m.forget(id)
		}
		end()
	}
}

// remove unlinks the device of an account that is gone and deletes what is stored
// for it, but for the events that wait, which are parked.
func (m *Manager) remove(ctx context.Context, b store.Binding) error {
	id := b.AccountID
	end, err := m.begin(id)
	if err != nil {
		return err
	}
	defer end()
	unlock, err := m.lockACI(ctx, b.ACI)
	if err != nil {
		return err
	}
	defer unlock()
	if same, err := m.stillRemovable(ctx, b); err != nil || !same {
		return err
	}
	// Until all of it is done the account stays wanted: see bringBack.
	if err := m.stopAndUnlink(id, b.ACI); err != nil {
		if !m.giveUpUnlinking(b, err) {
			return err
		}
		m.Log.Error().Err(logid.Error(err)).Str("account", logid.Short(id)).
			Msg("Device of an account that is gone not unlinked: it stays in the phone's list")
	}
	if err := m.deleteKeys(ctx, id, b.ACI, func(ctx context.Context) error { return m.DB.Unbind(ctx, id) }); err != nil {
		return err
	}
	m.forget(id)
	delete(m.unlinkFailed, id)
	m.Log.Warn().Str("account", logid.Short(id)).Msg("Account is gone, its link is removed")
	unlock() // the Signal account is free, and the sender may take its time
	return m.parkAll(ctx, id)
}

// parkAll sets the events aside that wait for an account that is gone, and removes what else
// there is of its messages.
func (m *Manager) parkAll(ctx context.Context, accountID string) error {
	m.Sender.Stop(accountID)
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	return m.DB.Abandon(ctx, accountID, deliver.ReasonGone)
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
func (m *Manager) giveUpUnlinking(b store.Binding, err error) bool {
	if !errors.As(err, new(unlinkError)) {
		return false
	}
	first, known := m.unlinkFailed[b.AccountID]
	if !known || !first.pairedAt.Equal(b.PairedAt) {
		first = unlinkFailure{pairedAt: b.PairedAt, since: m.Now()}
		m.unlinkFailed[b.AccountID] = first
	}
	return m.Now().Sub(first.since) >= unlinkFor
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
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	// It may have been paired since it was listed.
	if _, err := m.binding(ctx, accountID); !errors.Is(err, store.ErrNoBinding) {
		return err
	}
	return m.parkAll(ctx, accountID)
}
