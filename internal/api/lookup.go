package api

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// Lookups asks Signal for an account. A *session.Manager does.
type Lookups interface {
	Resolve(ctx context.Context, accountID, number string) (signal.Resolved, error)
	Contact(ctx context.Context, accountID, aci string) (*signal.Contact, error)
	Group(ctx context.Context, accountID, id string) (*signal.Group, error)
	AddMember(ctx context.Context, accountID, group, member string) (session.Member, error)
}

type resolved struct {
	Chat         string `json:"chat"`
	NotConfirmed string `json:"not_confirmed,omitempty"`
}

type contact struct {
	ACI    uuid.UUID `json:"aci"`
	Name   string    `json:"name"`
	Number string    `json:"number"`
}

type group struct {
	ID          string      `json:"id"`
	Revision    uint32      `json:"revision"`
	Title       string      `json:"title"`
	Members     []uuid.UUID `json:"members"`
	Admins      []uuid.UUID `json:"admins"`
	ExpireTimer uint32      `json:"expire_timer"`
	AdminsOnly  bool        `json:"admins_only"`
	Ended       bool        `json:"ended"`
}

func (s *server) lookupRoutes() {
	s.handleAccount("GET /accounts/{id}/resolve", func(_ http.ResponseWriter, r *http.Request, id string) (any, error) {
		found, err := s.Lookups.Resolve(r.Context(), id, numberOf(r))
		if err != nil {
			return nil, err
		}
		answer := resolved{Chat: found.Chat}
		if found.NotConfirmed != uuid.Nil {
			answer.NotConfirmed = found.NotConfirmed.String()
		}
		return answer, nil
	})
	s.handleAccount("GET /accounts/{id}/contacts/{aci}", func(_ http.ResponseWriter, r *http.Request, id string) (any, error) {
		c, err := s.Lookups.Contact(r.Context(), id, r.PathValue("aci"))
		if err != nil {
			return nil, err
		}
		return contact{ACI: c.ACI, Name: c.Name, Number: c.Number}, nil
	})
	s.handleAccount("GET /accounts/{id}/groups/{gid}", func(_ http.ResponseWriter, r *http.Request, id string) (any, error) {
		g, err := s.Lookups.Group(r.Context(), id, r.PathValue("gid"))
		if err != nil {
			return nil, err
		}
		return group{
			ID: g.ID, Revision: g.Revision, Title: g.Title,
			Members: append([]uuid.UUID{}, g.Members...), Admins: append([]uuid.UUID{}, g.Admins...), // [] and not null
			ExpireTimer: g.Timer, AdminsOnly: g.AdminsOnly, Ended: g.Ended,
		}, nil
	})
}

func (s *server) memberRoutes() {
	s.handleAccount("POST /accounts/{id}/groups/{gid}/members", func(w http.ResponseWriter, r *http.Request, id string) (any, error) {
		var body struct {
			Member string `json:"member"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		return s.Lookups.AddMember(r.Context(), id, r.PathValue("gid"), body.Member)
	})
}

// numberOf is the number of the query. A plus that was not escaped arrives as a space.
func numberOf(r *http.Request) string {
	number := r.URL.Query().Get("number")
	plain := slices.ContainsFunc(strings.Split(r.URL.RawQuery, "&"), func(part string) bool {
		return strings.HasPrefix(part, "number=+")
	})
	if rest, ok := strings.CutPrefix(number, " "); ok && plain {
		return "+" + rest
	}
	return number
}
