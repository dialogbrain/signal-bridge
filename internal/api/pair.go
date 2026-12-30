package api

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// Pairings links accounts. A *signal.Pairer does.
type Pairings interface {
	Start(ctx context.Context, accountID string) (signal.PairState, error)
	State(accountID string) signal.PairState
	Cancel(accountID string)
}

// firstCodeWithin is how long the first code is waited for. After that the pairing goes on,
// and the code is told to whoever asks for the state.
const firstCodeWithin = 20 * time.Second

func (s *server) pairRoutes() {
	s.handleAccount("POST /accounts/{id}/pair", func(w http.ResponseWriter, r *http.Request, id string) (any, error) {
		if err := readNothing(w, r); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(r.Context(), firstCodeWithin)
		defer cancel()
		state, err := s.Pairings.Start(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", session.ErrStorage, err)
		}
		if e := notStarted[state.Code]; e != nil {
			return nil, e
		}
		return secret(w, state), nil
	})
	s.handleAccount("GET /accounts/{id}/pair", func(w http.ResponseWriter, _ *http.Request, id string) (any, error) {
		state := s.Pairings.State(id)
		if state.State != "" {
			return secret(w, state), nil
		}
		if err := s.Accounts.Ready(); err != nil {
			return nil, err
		}
		return nil, &refusal{
			http.StatusNotFound, "unknown_pairing",
			"no pairing of the account has run in the last 10 minutes, or the bridge has started again since",
		}
	})
	s.handleAccount("DELETE /accounts/{id}/pair", func(w http.ResponseWriter, _ *http.Request, id string) (any, error) {
		if err := s.Accounts.Ready(); err != nil {
			return nil, err
		}
		s.Pairings.Cancel(id)
		// Once somebody has scanned the code it is not cancelled, and there can be a link.
		state := s.Pairings.State(id)
		state.State = cmp.Or(state.State, "none")
		return secret(w, state), nil
	})
}

// notStarted are the codes that say that nothing was begun.
var notStarted = map[string]*refusal{
	signal.CodeSuspended: {http.StatusConflict, signal.CodeSuspended, "the account is suspended"},
	signal.CodeCleaningUp: {
		http.StatusServiceUnavailable, signal.CodeCleaningUp,
		"what an earlier pairing of the account has left is being removed: try again in a minute",
	},
	signal.CodeStarting: {
		http.StatusServiceUnavailable, "starting", "the bridge is starting, nothing was done",
	},
	signal.CodeStopping: {
		http.StatusServiceUnavailable, "stopping", "the bridge is stopping, nothing was done",
	},
}

// secret keeps an answer that can have a code in it out of every cache.
func secret(w http.ResponseWriter, state signal.PairState) signal.PairState {
	w.Header().Set("Cache-Control", "no-store")
	return state
}
