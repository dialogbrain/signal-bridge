package api

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

type fakeHistory struct {
	called []any
	err    error
	last   bool // the page has no next one
}

func (f *fakeHistory) HistoryBatches(_ context.Context, id string) ([]session.HistoryBatch, error) {
	f.called = []any{"batches", id}
	return []session.HistoryBatch{f.batch()}, f.err
}

func (f *fakeHistory) batch() session.HistoryBatch {
	return session.HistoryBatch{ID: 7, Status: "importing", Total: 250, Acked: 100, Skipped: map[string]int64{"system": 3}}
}

func (f *fakeHistory) HistoryEvents(_ context.Context, id string, batch, after int64, limit int) (session.HistoryPage, error) {
	f.called = []any{"events", id, batch, after, limit}
	p := session.HistoryPage{Events: []session.HistoryEvent{
		{ID: 1 << 60, Event: "message", TS: "2025-01-01T00:00:00.000Z", Source: "history", Data: json.RawMessage(`{"timestamp":18446744073709551615}`)},
	}}
	if !f.last {
		p.NextAfter = &p.Events[0].ID
	}
	return p, f.err
}

func (f *fakeHistory) HistoryChats(_ context.Context, id string, batch int64) ([]session.HistoryChat, error) {
	f.called = []any{"chats", id, batch}
	return []session.HistoryChat{{Chat: "c", Name: "n", Kind: "group", Count: 3, Oldest: 1, Newest: 2}}, f.err
}

func (f *fakeHistory) AckHistory(_ context.Context, id string, batch, through int64) (session.HistoryBatch, error) {
	f.called = []any{"ack", id, batch, through}
	return f.batch(), f.err
}

func TestHistoryRoutes(t *testing.T) {
	const (
		batch = `{"id":7,"status":"importing","total":250,"acked":100,"skipped":{"system":3}}`
		event = `{"events":[{"id":1152921504606846976,"event":"message","ts":"2025-01-01T00:00:00.000Z","source":"history",` +
			`"data":{"timestamp":18446744073709551615}}],"next_after":`
	)
	for _, c := range []struct {
		method, path, body string
		want               []any
		answer             string
	}{
		{"GET", "", "", []any{"batches", "a"}, `{"batches":[` + batch + `]}`},
		{"GET", "/7/events", "", []any{"events", "a", int64(7), int64(0), 200}, event + `1152921504606846976}`},
		{"GET", "/7/events?after=1152921504606846976&limit=500", "", []any{"events", "a", int64(7), int64(1 << 60), 500}, event + `1152921504606846976}`},
		{"GET", "/7/chats", "", []any{"chats", "a", int64(7)}, `{"chats":[{"chat":"c","name":"n","kind":"group","count":3,"oldest":1,"newest":2}]}`},
		{"POST", "/7/ack", `{"through":5}`, []any{"ack", "a", int64(7), int64(5)}, batch},
		{"POST", "/7/ack", `{"through":0}`, []any{"ack", "a", int64(7), int64(0)}, batch},
	} {
		r := newRig()
		w := r.ask(c.method, "/accounts/a/history/batches"+c.path, c.body)
		if w.Code != 200 || w.Body.String() != c.answer || !reflect.DeepEqual(r.history.called, c.want) {
			t.Errorf("%s %s = %d %s\nwant %s\ncalled with %v, want %v", c.method, c.path, w.Code, w.Body, c.answer, r.history.called, c.want)
		}
	}
	r := newRig()
	r.history.last = true
	if w := r.ask("GET", "/accounts/a/history/batches/7/events", ""); w.Body.String() != event+`null}` {
		t.Errorf("the last page = %s", w.Body)
	}
}

func TestWhatIsNoRequestForHistory(t *testing.T) {
	r := newRig()
	for _, c := range [][3]string{
		{"GET", "/x/events", "bad_batch"}, {"GET", "/x/chats", "bad_batch"}, {"POST", "/x/ack", "bad_batch"},
		{"GET", "/7/events?after=x", "bad_after"}, {"GET", "/7/events?after=-1", "bad_after"},
		{"GET", "/7/events?limit=0", "bad_limit"}, {"GET", "/7/events?limit=501", "bad_limit"}, {"GET", "/7/events?limit=x", "bad_limit"},
	} {
		wantError(t, r.ask(c[0], "/accounts/a/history/batches"+c[1], `{"through":1}`), 400, c[2])
	}
	for body, code := range map[string]string{`{}`: "bad_through", `{"through":-1}`: "bad_through", `{"through":"1"}`: "bad_json", ``: "bad_json"} {
		wantError(t, r.ask("POST", "/accounts/a/history/batches/7/ack", body), 400, code)
	}
	if r.history.called != nil {
		t.Errorf("called with %v", r.history.called)
	}
}

func TestHistoryErrors(t *testing.T) {
	r := newRig()
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{session.ErrUnknownAccount, 404, "unknown_account"}, {session.ErrUnknownBatch, 404, "unknown_batch"},
		{session.ErrBatchDone, 409, "batch_done"}, {session.ErrBatchExpired, 410, "batch_expired"}, {session.ErrStarting, 503, "starting"},
	} {
		r.history.err = c.err
		for _, path := range []string{"", "/7/events", "/7/chats"} {
			wantError(t, r.ask("GET", "/accounts/a/history/batches"+path, ""), c.status, c.code)
		}
		wantError(t, r.ask("POST", "/accounts/a/history/batches/7/ack", `{"through":1}`), c.status, c.code)
	}
	if strings.Contains(r.logs.String(), "/accounts/a/") {
		t.Errorf("the log has a path: %s", r.logs)
	}
}
