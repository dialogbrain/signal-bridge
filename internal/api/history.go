package api

import (
	"cmp"
	"context"
	"net/http"
	"strconv"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

const (
	defaultPage = 200
	maxPage     = 500
)

// History gives out the histories phones have sent. A *session.Manager does.
type History interface {
	HistoryBatches(ctx context.Context, accountID string) ([]session.HistoryBatch, error)
	HistoryEvents(ctx context.Context, accountID string, batchID, after int64, limit int) (session.HistoryPage, error)
	HistoryChats(ctx context.Context, accountID string, batchID int64) ([]session.HistoryChat, error)
	AckHistory(ctx context.Context, accountID string, batchID, through int64) (session.HistoryBatch, error)
}

func (s *server) historyRoutes() {
	s.handle("GET /accounts/{id}/history/batches", func(_ http.ResponseWriter, r *http.Request) (any, error) {
		list, err := s.History.HistoryBatches(r.Context(), r.PathValue("id"))
		return map[string]any{"batches": list}, err
	})
	s.handle("GET /accounts/{id}/history/batches/{batch}/events", func(_ http.ResponseWriter, r *http.Request) (any, error) {
		batch, err := batchOf(r)
		if err != nil {
			return nil, err
		}
		query := r.URL.Query()
		after, err := strconv.ParseInt(cmp.Or(query.Get("after"), "0"), 10, 64)
		if err != nil || after < 0 {
			return nil, &refusal{http.StatusBadRequest, "bad_after", "after must be the id of an event"}
		}
		limit, err := strconv.Atoi(cmp.Or(query.Get("limit"), strconv.Itoa(defaultPage)))
		if err != nil || limit < 1 || limit > maxPage {
			return nil, &refusal{http.StatusBadRequest, "bad_limit", "limit must be from 1 to 500"}
		}
		return s.History.HistoryEvents(r.Context(), r.PathValue("id"), batch, after, limit)
	})
	s.handle("GET /accounts/{id}/history/batches/{batch}/chats", func(_ http.ResponseWriter, r *http.Request) (any, error) {
		batch, err := batchOf(r)
		if err != nil {
			return nil, err
		}
		list, err := s.History.HistoryChats(r.Context(), r.PathValue("id"), batch)
		return map[string]any{"chats": list}, err
	})
	s.handle("POST /accounts/{id}/history/batches/{batch}/ack", func(w http.ResponseWriter, r *http.Request) (any, error) {
		batch, err := batchOf(r)
		if err != nil {
			return nil, err
		}
		var body struct {
			Through *int64 `json:"through"`
		}
		if err := read(w, r, &body); err != nil {
			return nil, err
		}
		if body.Through == nil || *body.Through < 0 {
			return nil, &refusal{http.StatusBadRequest, "bad_through", "through must be the id of the last event that is stored"}
		}
		return s.History.AckHistory(r.Context(), r.PathValue("id"), batch, *body.Through)
	})
}

func batchOf(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("batch"), 10, 64)
	if err != nil {
		return 0, &refusal{http.StatusBadRequest, "bad_batch", "the batch in the path is not a number"}
	}
	return id, nil
}
