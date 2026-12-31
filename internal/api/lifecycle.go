package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// Accounts controls the linked accounts. A *session.Manager does.
type Accounts interface {
	Ready() error
	Connect(accountID string) error
	Disconnect(accountID string) error
	Logout(accountID string) error
	Confirm(accountID string) error
	Rebind(from, to string) error
	Suspend(accountID, reason string) error
	Resume(accountID string) error
	State(ctx context.Context, accountID string) (session.State, error)
	Health(ctx context.Context, accountID string) (session.Health, error)
}

// ProcessHealth is how the whole process is.
type ProcessHealth struct {
	// Database: it answers.
	Database bool `json:"database"`
	// ProcessLock is one of the Lock words.
	ProcessLock string `json:"process_lock"`
	// Restored: the process has found the accounts, and has begun to work for them.
	Restored bool `json:"restored"`
}

// What the process has of the lock that keeps it the only one on the database.
const (
	LockHeld = "held"
	// LockWaiting: another process still has it, and works for the accounts.
	LockWaiting = "waiting"
	// LockLost: this process is ending.
	LockLost = "lost"
)

// Process knows how the process is.
type Process interface {
	Health(ctx context.Context) ProcessHealth
}

const (
	// readWithin is how long the database may take to tell of an account.
	readWithin = 10 * time.Second
	// checkWithin is how long it may take to answer at all.
	checkWithin = 2 * time.Second
	// maxReason is how many bytes the reason of a suspension may have.
	maxReason = 1000
)

type okAnswer struct {
	OK bool `json:"ok"`
}

func (s *server) lifecycleRoutes() {
	s.change("connect", s.Accounts.Connect)
	s.change("disconnect", s.Accounts.Disconnect)
	s.change("confirm", s.Accounts.Confirm)
	s.change("logout", func(id string) error {
		// There is no link, which is what was asked for: the answer to an earlier call may
		// have been lost, and what the logout had left been removed since.
		return except(s.Accounts.Logout(id), session.ErrUnknownAccount)
	})
	s.change("resume", func(id string) error {
		// These are about the connection. The suspension is over.
		return except(s.Accounts.Resume(id), session.ErrUnknownAccount, session.ErrLoggedOut, session.ErrNotReady)
	})
	s.handleAccount("POST /accounts/{id}/suspend", func(w http.ResponseWriter, r *http.Request, id string) (any, error) {
		var body struct {
			Reason string `json:"reason"`
		}
		if err := readOptional(w, r, &body); err != nil {
			return nil, err
		}
		if len(body.Reason) > maxReason || strings.ContainsRune(body.Reason, 0) {
			return nil, &refusal{http.StatusBadRequest, "bad_reason", "reason must be a text of at most 1000 bytes"}
		}
		return changed(s.Accounts.Suspend(id, body.Reason))
	})
	s.handleAccount("POST /accounts/{id}/rebind", func(w http.ResponseWriter, r *http.Request, id string) (any, error) {
		var body struct {
			To string `json:"to"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		if !isAccountID(body.To) {
			return nil, &refusal{http.StatusBadRequest, "bad_to", "to must be the id of an account"}
		}
		return changed(s.Accounts.Rebind(id, body.To))
	})
	s.handleAccount("GET /accounts/{id}/state", s.state)
	s.handleAccount("GET /accounts/{id}/health", s.accountHealth)
	s.handle("GET /health", func(_ http.ResponseWriter, r *http.Request) (any, error) {
		ctx, cancel := context.WithTimeout(r.Context(), checkWithin)
		defer cancel()
		h := s.Process.Health(ctx)
		return struct {
			okAnswer
			ProcessHealth
			LibraryVersion string `json:"library_version"`
		}{okAnswer{h.Database && h.ProcessLock == LockHeld && h.Restored}, h, s.LibraryVersion}, nil
	})
}

// change adds a route that needs nothing but the account. It works to its end also when
// the caller has gone.
func (s *server) change(name string, do func(accountID string) error) {
	s.handleAccount("POST /accounts/{id}/"+name, func(w http.ResponseWriter, r *http.Request, id string) (any, error) {
		if err := readNothing(w, r); err != nil {
			return nil, err
		}
		return changed(do(id))
	})
}

func changed(err error) (any, error) { return okAnswer{true}, orStorage(err) }

// except makes an error nil that is one of these.
func except(err error, these ...error) error {
	if slices.ContainsFunc(these, func(this error) bool { return errors.Is(err, this) }) {
		return nil
	}
	return err
}

// orStorage tells of an outage of the database. Other than after a session.ErrStorage, a
// part of the change can have been done.
func orStorage(err error) error {
	if err == nil || known(err) != nil || !store.IsOutage(err) {
		return err
	}
	return &refusal{
		http.StatusServiceUnavailable, "storage", "the bridge's storage has failed: repeat the same request",
	}
}

// state answers for an account whose link has just been made, and for one that is only
// suspended or has only events, but not for one of which there is nothing at all.
func (s *server) state(_ http.ResponseWriter, r *http.Request, id string) (any, error) {
	if err := s.Accounts.Ready(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), readWithin)
	defer cancel()
	state, err := s.Accounts.State(ctx, id)
	if err == nil && state == (session.State{}) {
		_, err = s.Accounts.Health(ctx, id)
	}
	return state, orStorage(err)
}

func (s *server) accountHealth(_ http.ResponseWriter, r *http.Request, id string) (any, error) {
	if err := s.Accounts.Ready(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), readWithin)
	defer cancel()
	health, err := s.Accounts.Health(ctx, id)
	return struct {
		session.Health
		LibraryVersion string `json:"library_version"`
	}{health, s.LibraryVersion}, orStorage(err)
}
