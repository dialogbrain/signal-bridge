package session

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// What was last wrong with an account's connection.
const (
	CodeNetwork   = "network"
	CodeLoggedOut = "logged_out"
	// CodeStuck: the bridge's own database could not be read or written.
	CodeStuck    = "stuck"
	CodeProtocol = "protocol"
	// CodeStorage: something Signal has sent could not be stored. It comes again.
	CodeStorage = "storage"
	// CodeHistory: the history of the phone is given up, though there may be one.
	CodeHistory = "history_unreadable"
)

// messages are all there is to say to a person: the text of an error goes to the
// log only.
var messages = map[string]string{
	CodeNetwork:   "There was no connection to Signal",
	CodeLoggedOut: "The device is no longer linked to the Signal account",
	CodeStuck:     "The bridge could not read or store its data",
	CodeProtocol:  "The connection to Signal ended with an unexpected error",
	CodeHistory:   "The message history of the phone could not be read",
	CodeStorage:   "Something Signal has sent could not be stored yet",
}

// LastError is the last thing that went wrong. It may be over.
type LastError struct {
	Code    string    `json:"code"`
	Message string    `json:"message"`
	At      time.Time `json:"at"`
}

// Health is how an account's connection is. LastError stays after the account has
// connected again, until its next pairing.
type Health struct {
	Connected bool       `json:"connected"`
	ACI       uuid.UUID  `json:"aci"`
	Number    string     `json:"number,omitempty"`
	LastError *LastError `json:"last_error,omitempty"`
}

// State is what the control server has to know before it moves or removes an
// account. A suspended account is at rest once it is not connected and has no
// pending events.
type State struct {
	Suspended bool `json:"suspended"`
	// Connected stays true for a suspended account until its client has stopped, and until a
	// link that was being made is made or refused.
	Connected     bool  `json:"connected"`
	Confirmed     bool  `json:"confirmed"`
	PendingEvents int64 `json:"pending_events"`
	ParkedEvents  int64 `json:"parked_events"`
	// LastEventAt is when the newest event was stored, nil when there was none in
	// the last 24 hours.
	LastEventAt *time.Time `json:"last_event_at"`
}

func (m *Manager) setError(accountID, code string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accounts[accountID].lastError = &LastError{Code: code, Message: messages[code], At: m.Now()}
}

// status is what the process itself knows of the account. running: it has a
// client, or is about to have one, connected or not.
func (m *Manager) status(accountID string) (running, connected bool, last *LastError) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.accounts[accountID]
	if a == nil {
		return false, false, nil
	}
	return a.run != nil, a.run != nil && a.run.connected, a.lastError
}

// Health returns how the account's connection is, or ErrUnknownAccount.
func (m *Manager) Health(ctx context.Context, accountID string) (Health, error) {
	b, err := m.DB.ByAccount(ctx, accountID)
	if err != nil {
		return Health{}, err
	}
	h := Health{ACI: b.ACI}
	_, h.Connected, h.LastError = m.status(accountID)
	if b.LoggedOutAt != nil {
		h.LastError = &LastError{Code: CodeLoggedOut, Message: messages[CodeLoggedOut], At: *b.LoggedOutAt}
		return h, nil
	}
	device, err := m.DB.Signal().DeviceByACI(ctx, b.ACI)
	if err != nil {
		return Health{}, fmt.Errorf("read the number: %w", err)
	} else if device != nil {
		h.Number = device.Number
	}
	return h, nil
}

// State returns where the account stands. For one that was never seen all of it
// is zero, but Suspended.
func (m *Manager) State(ctx context.Context, accountID string) (State, error) {
	var s State
	var err error
	// In this order: a suspended account starts no client, and without a client no
	// new events come.
	if s.Suspended, err = m.DB.Suspended(ctx, accountID); err != nil {
		return State{}, err
	}
	running, connected, _ := m.status(accountID)
	s.Connected = connected || s.Suspended && (running || m.PairState(accountID).State == signal.StateScanned)
	b, err := m.DB.ByAccount(ctx, accountID)
	if err != nil && !errors.Is(err, store.ErrNoBinding) {
		return State{}, err
	}
	s.Confirmed = err == nil && b.ConfirmedAt != nil
	if s.PendingEvents, s.ParkedEvents, _, err = m.DB.Counts(ctx, accountID); err != nil {
		return State{}, err
	}
	s.LastEventAt, err = m.DB.LastEventAt(ctx, accountID)
	if err != nil {
		return State{}, err
	}
	return s, nil
}
