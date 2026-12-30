package session

import (
	"context"
	"errors"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The states of a linked account in the metrics.
const (
	AccountConnected = "connected"
	// AccountDisconnected: it should be connected and is not.
	AccountDisconnected = "disconnected"
	// AccountOff: Disconnect has switched it off.
	AccountOff       = "off"
	AccountSuspended = "suspended"
	AccountLoggedOut = "logged_out"
	// AccountNotReady: a pairing is making its link, or is being undone.
	AccountNotReady = "not_ready"
)

// AccountStates and SendStates are all there are.
var (
	AccountStates = []string{
		AccountConnected, AccountDisconnected, AccountOff, AccountSuspended, AccountLoggedOut, AccountNotReady,
	}
	SendStates = []string{store.SendSent, store.SendFailed, store.SendUnknown, store.SendRunning}
)

// Metrics are numbers over all accounts.
type Metrics struct {
	// Database: it has answered all that was asked. What only it knows is left out of the
	// rest otherwise.
	Database bool
	// Accounts counts the linked accounts by state.
	Accounts map[string]int
	// Outbox is nil when it is not known.
	Outbox *OutboxMetrics
	// Sends counts the attempts of this process to send a message, an edit, a deletion or a
	// reaction, by the final outcome of each. That is never SendRunning.
	Sends map[string]uint64
}

// OutboxMetrics are about the events of all accounts.
type OutboxMetrics struct {
	// Oldest is how long the oldest event has waited that may be delivered.
	Oldest time.Duration
	Parked int64
}

// Metrics returns the numbers of now. It takes as long as the database does, at most until
// ctx ends.
func (m *Manager) Metrics(ctx context.Context) Metrics {
	links, linksErr := m.DB.LinkStates(ctx)
	oldest, parked, outboxErr := m.DB.Backlog(ctx)
	if err := errors.Join(linksErr, outboxErr); err != nil {
		m.Log.Warn().Err(logid.Error(err)).Msg("Metrics without the database")
	}
	result := Metrics{Database: linksErr == nil && outboxErr == nil, Sends: make(map[string]uint64)}
	if outboxErr == nil {
		result.Outbox = &OutboxMetrics{Oldest: oldest, Parked: parked}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, state := range SendStates {
		result.Sends[state] = m.sent[state]
	}
	if linksErr == nil {
		result.Accounts = m.countLinks(links)
	} else {
		result.Accounts = m.countRemembered()
	}
	return result
}

// countLinks counts all linked accounts. It needs Manager.mu.
func (m *Manager) countLinks(links []store.LinkState) map[string]int {
	counts := make(map[string]int)
	for _, state := range AccountStates {
		counts[state] = 0
	}
	for _, link := range links {
		a := m.accounts[link.AccountID]
		switch {
		case link.Suspended:
			counts[AccountSuspended]++
		case link.LoggedOut:
			counts[AccountLoggedOut]++
		case !link.Ready:
			counts[AccountNotReady]++
		case a != nil && a.run != nil && a.run.connected:
			counts[AccountConnected]++
		case a != nil && a.off:
			counts[AccountOff]++
		default:
			// Also one that was not tried yet since the start.
			counts[AccountDisconnected]++
		}
	}
	return counts
}

// countRemembered counts what the process knows without the database. It needs Manager.mu.
func (m *Manager) countRemembered() map[string]int {
	counts := map[string]int{AccountConnected: 0, AccountDisconnected: 0, AccountOff: 0}
	for _, a := range m.accounts {
		switch {
		case a.run != nil && a.run.connected:
			counts[AccountConnected]++
		case a.off:
			counts[AccountOff]++
		case a.wanted:
			counts[AccountDisconnected]++
		}
	}
	return counts
}

// countSends counts sends whose final outcome is known.
func (m *Manager) countSends(state string, n uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent[state] += n
}
