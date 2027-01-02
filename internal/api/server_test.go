package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

const token = "the-token"

// fakeSends keeps the last call and answers what it is told to.
type fakeSends struct {
	called []any
	result session.SendResult
	err    error
	panics bool
	// wait, if set, is how long a call takes, unless its context ends first.
	wait time.Duration
}

func (f *fakeSends) call(args ...any) (session.SendResult, error) {
	if f.panics {
		panic("secret")
	}
	f.called = args
	return f.result, f.err
}

func (f *fakeSends) SendContent(ctx context.Context, id string, req session.SendRequest) (session.SendResult, error) {
	select {
	case <-time.After(f.wait):
	case <-ctx.Done():
		return session.SendResult{}, ctx.Err()
	}
	return f.call(id, req)
}

func (f *fakeSends) Sent(_ context.Context, id, chat, kind string, timestamp int64) (session.SendResult, error) {
	return f.call(id, chat, kind, timestamp)
}

func (f *fakeSends) Read(_ context.Context, id, chat string, target session.Target) (session.SendResult, error) {
	return f.call(id, chat, target)
}

func (f *fakeSends) Typing(_ context.Context, id, chat string, started bool) (session.SendResult, error) {
	return f.call(id, chat, started)
}

type rig struct {
	http.Handler
	sends   *fakeSends
	media   *fakeMedia
	history *fakeHistory
	known   *fakeKnown
	logs    *bytes.Buffer
}

func newRig() *rig {
	r := &rig{
		sends: &fakeSends{result: session.SendResult{State: "sent", Timestamp: 1}},
		media: &fakeMedia{closed: make(chan struct{}, 10)}, logs: &bytes.Buffer{},
		history: &fakeHistory{}, known: &fakeKnown{},
	}
	r.Handler = New(Deps{
		Token: token, Pairings: r.known, Accounts: accounts{r.known}, Lookups: r.known, Sends: r.sends, Media: r.media,
		History: r.history, Process: r.known, Metrics: r.known, LibraryVersion: "v1.2.3", Log: zerolog.New(r.logs),
	})
	return r
}

func (r *rig) do(method, path, body, authorization string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func (r *rig) ask(method, path, body string) *httptest.ResponseRecorder {
	return r.do(method, path, body, "Bearer "+token)
}

func wantError(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var body map[string]map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("answer = %s, want JSON", w.Body)
	}
	e := body["error"]
	if w.Code != status || len(body) != 1 || len(e) != 2 || e["code"] != code || e["message"] == "" ||
		w.Header().Get("Content-Type") != "application/json" {
		t.Errorf("answer = %d %s, want %d with the code %s", w.Code, w.Body, status, code)
	}
}

func TestOnlyWithTheToken(t *testing.T) {
	r := newRig()
	for _, authorization := range []string{"", token, "Bearer", "Bearer ", "Bearer x", "Bearer " + token + "x", "Bearer  " + token, "Basic " + token} {
		wantError(t, r.do("POST", "/accounts/a/typing", `{}`, authorization), 401, "unauthorized")
	}
	wantError(t, r.do("GET", "/nothing", "", ""), 401, "unauthorized")
	if r.sends.called != nil {
		t.Errorf("called with %v", r.sends.called)
	}
	if w := r.do("GET", "/live", "", ""); w.Code != 200 || w.Body.String() != `{"ok":true}` {
		t.Errorf("GET /live = %d %s", w.Code, w.Body)
	}
	if w := r.do("POST", "/accounts/a/typing", `{}`, "bearer "+token); w.Code != 200 {
		t.Errorf("with the token: %d %s", w.Code, w.Body)
	}
	open := New(Deps{Accounts: accounts{r.known}, Sends: r.sends, Log: zerolog.Nop()})
	w, req := httptest.NewRecorder(), httptest.NewRequest("POST", "/accounts/a/typing", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer ")
	open.ServeHTTP(w, req)
	wantError(t, w, 401, "unauthorized") // no token is configured
}

// The whole table of the README, and nothing else.
func TestEveryRouteNeedsTheToken(t *testing.T) {
	r := newRig()
	patterns := slices.Clone(r.Handler.(*server).patterns)
	slices.Sort(patterns)
	want := []string{
		"DELETE /accounts/{id}/pair",
		"GET /accounts/{id}/contacts/{aci}",
		"GET /accounts/{id}/groups/{gid}",
		"GET /accounts/{id}/health",
		"GET /accounts/{id}/history/batches",
		"GET /accounts/{id}/history/batches/{batch}/chats",
		"GET /accounts/{id}/history/batches/{batch}/events",
		"GET /accounts/{id}/media/{ref}",
		"GET /accounts/{id}/pair",
		"GET /accounts/{id}/resolve",
		"GET /accounts/{id}/sends/{timestamp}",
		"GET /accounts/{id}/state",
		"GET /health",
		"GET /metrics",
		"POST /accounts/{id}/confirm",
		"POST /accounts/{id}/connect",
		"POST /accounts/{id}/delete",
		"POST /accounts/{id}/disconnect",
		"POST /accounts/{id}/edit",
		"POST /accounts/{id}/groups/{gid}/members",
		"POST /accounts/{id}/history/batches/{batch}/ack",
		"POST /accounts/{id}/logout",
		"POST /accounts/{id}/pair",
		"POST /accounts/{id}/react",
		"POST /accounts/{id}/read",
		"POST /accounts/{id}/rebind",
		"POST /accounts/{id}/resume",
		"POST /accounts/{id}/send",
		"POST /accounts/{id}/send-media",
		"POST /accounts/{id}/suspend",
		"POST /accounts/{id}/typing",
	}
	if !slices.Equal(patterns, want) {
		t.Errorf("routes = %q\nwant %q", patterns, want)
	}
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range want {
		method, path, _ := strings.Cut(pattern, " ")
		wantError(t, r.do(method, path, "", ""), 401, "unauthorized")
		wantError(t, r.do(method, path, "", "Bearer other"), 401, "unauthorized")
		if !strings.Contains(string(readme), "| `"+pattern+"` |") {
			t.Errorf("the README has no %s", pattern)
		}
	}
	if r.sends.called != nil || r.media.called != nil || r.history.called != nil || r.known.called != nil {
		t.Error("something was done without the token")
	}
}

func TestRoutes(t *testing.T) {
	const chat = "signal:u:x"
	target := session.Target{Author: "x", Timestamp: 1<<64 - 1}
	for name, c := range map[string]struct {
		method, path, body string
		want               []any
	}{
		"send": {
			"POST", "/accounts/a/send",
			`{"chat":"signal:u:x","timestamp":5,"text":"hi","mentions":[{"aci":"x","start":1,"length":2}],
			  "quote":{"author":"x","timestamp":18446744073709551615,"text":"?"},"resend_unknown":true}`,
			[]any{"a", session.SendRequest{
				Kind: "message", Chat: chat, Timestamp: 5, Text: "hi", ResendUnknown: true,
				Mentions: []session.Mention{{ACI: "x", Start: 1, Length: 2}}, Quote: &session.Quote{Target: target, Text: "?"},
			}},
		},
		"edit": {
			"POST", "/accounts/a%2Fb/edit",
			`{"chat":"signal:u:x","timestamp":5,"text":"hi","target":{"author":"x","timestamp":18446744073709551615}}`,
			[]any{"a/b", session.SendRequest{Kind: "edit", Chat: chat, Timestamp: 5, Text: "hi", Target: target}},
		},
		"delete": {
			"POST", "/accounts/a/delete",
			`{"chat":"signal:u:x","timestamp":5,"target":{"author":"x","timestamp":18446744073709551615}}`,
			[]any{"a", session.SendRequest{Kind: "delete", Chat: chat, Timestamp: 5, Target: target}},
		},
		"react": {
			"POST", "/accounts/a/react",
			`{"chat":"signal:u:x","timestamp":5,"target":{"author":"x","timestamp":18446744073709551615},"emoji":"👍","remove":true}`,
			[]any{"a", session.SendRequest{Kind: "reaction", Chat: chat, Timestamp: 5, Target: target, Emoji: "👍", Remove: true}},
		},
		"read": {
			"POST", "/accounts/a/read", `{"chat":"signal:u:x","target":{"author":"x","timestamp":18446744073709551615}}`,
			[]any{"a", chat, target},
		},
		"typing":         {"POST", "/accounts/a/typing", `{"chat":"signal:u:x"}`, []any{"a", chat, true}},
		"typing no more": {"POST", "/accounts/a/typing", `{"chat":"signal:u:x","started":false}`, []any{"a", chat, false}},
		"sent":           {"GET", "/accounts/a/sends/5?chat=signal%3Au%3Ax", "", []any{"a", chat, "message", int64(5)}},
		"sent edit":      {"GET", "/accounts/a/sends/5?chat=signal:u:x&kind=edit", "", []any{"a", chat, "edit", int64(5)}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig()
			w := r.ask(c.method, c.path, c.body)
			const want = `{"state":"sent","message_ref":"","timestamp":1,"delivered":0,"missed":0,"error":""}`
			if w.Code != 200 || w.Body.String() != want || w.Header().Get("Content-Type") != "application/json" {
				t.Errorf("answer = %d %s", w.Code, w.Body)
			}
			if !reflect.DeepEqual(r.sends.called, c.want) {
				t.Errorf("called with %+v\nwant %+v", r.sends.called, c.want)
			}
		})
	}
}

// Whatever became of it is a result, and no error of the request.
func TestFailedSendIsAnAnswer(t *testing.T) {
	r := newRig()
	r.sends.result = session.SendResult{State: "failed", Error: "rate_limited", RetryAfter: 3}
	if w := r.ask("POST", "/accounts/a/send", `{}`); w.Code != 200 || !strings.Contains(w.Body.String(), `"retry_after":3`) {
		t.Errorf("answer = %d %s", w.Code, w.Body)
	}
}

func TestErrors(t *testing.T) {
	r := newRig()
	for err, want := range map[error]struct {
		status int
		code   string
	}{
		&session.BadRequest{Code: "bad_chat", Message: "no"}: {400, "bad_chat"},
		session.ErrUnknownAccount:                            {404, "unknown_account"},
		session.ErrUnknownSend:                               {404, "unknown_send"},
		session.ErrTimestampReused:                           {409, "timestamp_reused"},
		session.ErrStarting:                                  {503, "starting"},
		session.ErrShutdown:                                  {503, "stopping"},
		session.ErrStorage:                                   {503, "storage"},
		errors.New("something"):                              {500, "internal"},
	} {
		r.sends.err = fmt.Errorf("secret: %w", err)
		w := r.ask("POST", "/accounts/a/send", `{}`)
		wantError(t, w, want.status, want.code)
		if strings.Contains(w.Body.String(), "secret") {
			t.Errorf("answer = %s, which has the text of the error", w.Body)
		}
	}
	r.sends.panics = true
	wantError(t, r.ask("POST", "/accounts/a/send", `{}`), 500, "internal")
	if strings.Contains(r.logs.String(), "secret") {
		t.Errorf("log = %s", r.logs)
	}
}

// The text of an unexpected error can have ids in it, so the log gets its type.
func TestLogOfAnInternalError(t *testing.T) {
	r := newRig()
	r.sends.err = fmt.Errorf("secret: %w", fmt.Errorf("%w: %w", errors.New("secret"), &os.PathError{Op: "secret", Err: os.ErrInvalid}))
	wantError(t, r.ask("POST", "/accounts/a/send", `{}`), 500, "internal")
	if log := r.logs.String(); !strings.Contains(log, `"error":"*fmt.wrapError > *fmt.wrapErrors > *fs.PathError > *errors.errorString"`) ||
		strings.Contains(log, "secret") {
		t.Errorf("log = %s, want the types of the error", log)
	}
	r = newRig()
	r.sends.err = session.ErrUnknownAccount
	r.ask("POST", "/accounts/a/send", `{}`)
	if log := r.logs.String(); strings.Contains(log, "error") {
		t.Errorf("log = %s, want no error for what is told to the caller", log)
	}
}

func TestWhatIsNoRequest(t *testing.T) {
	r := newRig()
	for _, body := range []string{
		``, `[]`, `"text"`, `{`, `{} {}`, `{}]`, `{"text":1}`, `{"timestamp":"5"}`, `{"timestamp":1.5}`, `{"txt":"hi"}`,
		`{"quote":{"id":1}}`, `{"target":{"author":"x"}}`,
	} {
		wantError(t, r.ask("POST", "/accounts/a/send", body), 400, "bad_json")
	}
	large := `{"text":"` + strings.Repeat("a", maxBody) + `"}`
	wantError(t, r.ask("POST", "/accounts/a/send", large), 413, "body_too_large")
	wantError(t, r.ask("GET", "/accounts/a/sends/x?chat=c", ""), 400, "bad_timestamp")
	wantError(t, r.ask("GET", "/accounts/a/send", ""), 404, "unknown_route")
	wantError(t, r.ask("GET", "/nothing", ""), 404, "unknown_route")
	if r.sends.called != nil {
		t.Errorf("called with %v", r.sends.called)
	}
}

func TestLogOfARequest(t *testing.T) {
	r := newRig()
	r.ask("POST", "/accounts/some-account/send", `{"text":"some-text"}`)
	r.ask("GET", "/accounts/some-account/sends/5?chat=some-chat", "")
	r.do("GET", "/accounts/some-account/other", "", "Bearer some-token")
	r.do("SOME-WORD", "/some-path", "", "Bearer "+token)
	lines := strings.Split(strings.TrimSpace(r.logs.String()), "\n")
	for i, want := range []string{
		`"method":"POST","route":"POST /accounts/{id}/send","status":200,"duration":`,
		`"method":"GET","route":"GET /accounts/{id}/sends/{timestamp}","status":200,"duration":`,
		`"method":"GET","route":"none","status":401,"duration":`,
		`"method":"other","route":"/","status":404,"duration":`,
	} {
		if len(lines) != 4 || !strings.Contains(lines[i], want) {
			t.Fatalf("log = %s\nwant %s in line %d of 4", r.logs, want, i+1)
		}
	}
	if strings.Contains(strings.ToLower(r.logs.String()), "some-") {
		t.Errorf("the log tells too much: %s", r.logs)
	}
}

// The limit for reading a request must not end one that was read and is being worked
// on: net/http takes it for a caller who has gone.
func TestSlowSendOutlivesTheReadTimeout(t *testing.T) {
	r := newRig()
	r.sends.wait = 300 * time.Millisecond
	s := httptest.NewUnstartedServer(r)
	s.Config.ReadTimeout = 50 * time.Millisecond
	s.Start()
	defer s.Close()
	for range 2 { // on one connection
		req, err := http.NewRequest("POST", s.URL+"/accounts/a/send", strings.NewReader(`{"text":"hi"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := s.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if _ = resp.Body.Close(); resp.StatusCode != 200 {
			t.Errorf("status = %d, want 200", resp.StatusCode)
		}
	}
}
