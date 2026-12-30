package api

import (
	"cmp"
	"context"
	"net/http"
	"strconv"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

// Sends sends for the accounts. A *session.Manager does.
type Sends interface {
	SendContent(ctx context.Context, accountID string, req session.SendRequest) (session.SendResult, error)
	Sent(ctx context.Context, accountID, chat, kind string, timestamp int64) (session.SendResult, error)
	Read(ctx context.Context, accountID, chat string, target session.Target) (session.SendResult, error)
	Typing(ctx context.Context, accountID, chat string, started bool) (session.SendResult, error)
}

// envelope is in every request that is sent as a message of its own.
type envelope struct {
	Chat          string `json:"chat"`
	Timestamp     int64  `json:"timestamp"`
	ResendUnknown bool   `json:"resend_unknown"`
}

func (e envelope) request(kind string) session.SendRequest {
	return session.SendRequest{Kind: kind, Chat: e.Chat, Timestamp: e.Timestamp, ResendUnknown: e.ResendUnknown}
}

type writing struct {
	Text     string            `json:"text"`
	Mentions []session.Mention `json:"mentions"`
	Quote    *session.Quote    `json:"quote"`
}

func (t writing) addTo(req session.SendRequest) session.SendRequest {
	req.Text, req.Mentions, req.Quote = t.Text, t.Mentions, t.Quote
	return req
}

func (s *server) sendRoutes() {
	s.handle("POST /accounts/{id}/send", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			envelope
			writing
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		return s.send(r, body.addTo(body.request(session.KindMessage)))
	})
	s.handle("POST /accounts/{id}/edit", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			envelope
			writing
			Target session.Target `json:"target"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		req := body.addTo(body.request(session.KindEdit))
		req.Target = body.Target
		return s.send(r, req)
	})
	s.handle("POST /accounts/{id}/delete", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			envelope
			Target session.Target `json:"target"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		req := body.request(session.KindDelete)
		req.Target = body.Target
		return s.send(r, req)
	})
	s.handle("POST /accounts/{id}/react", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			envelope
			Target session.Target `json:"target"`
			Emoji  string         `json:"emoji"`
			Remove bool           `json:"remove"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		req := body.request(session.KindReaction)
		req.Target, req.Emoji, req.Remove = body.Target, body.Emoji, body.Remove
		return s.send(r, req)
	})
	s.handle("POST /accounts/{id}/read", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var body struct {
			Chat   string         `json:"chat"`
			Target session.Target `json:"target"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		return s.Sends.Read(r.Context(), r.PathValue("id"), body.Chat, body.Target)
	})
	s.handle("POST /accounts/{id}/typing", func(w http.ResponseWriter, r *http.Request) (any, error) {
		body := struct {
			Chat    string `json:"chat"`
			Started bool   `json:"started"`
		}{Started: true}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		return s.Sends.Typing(r.Context(), r.PathValue("id"), body.Chat, body.Started)
	})
	s.handle("GET /accounts/{id}/sends/{timestamp}", func(_ http.ResponseWriter, r *http.Request) (any, error) {
		timestamp, err := strconv.ParseInt(r.PathValue("timestamp"), 10, 64)
		if err != nil {
			return nil, &refusal{http.StatusBadRequest, "bad_timestamp", "the timestamp in the path is not a number"}
		}
		query := r.URL.Query()
		kind := cmp.Or(query.Get("kind"), session.KindMessage)
		return s.Sends.Sent(r.Context(), r.PathValue("id"), query.Get("chat"), kind, timestamp)
	})
}

func (s *server) send(r *http.Request, req session.SendRequest) (any, error) {
	return s.Sends.SendContent(r.Context(), r.PathValue("id"), req)
}
