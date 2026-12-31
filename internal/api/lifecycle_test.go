package api

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

const done = `{"ok":true}`

// changes are the routes that change something of an account, but for logout and resume,
// for whom an account without a link is no error.
var changes = []string{"connect", "disconnect", "confirm", "suspend", "rebind"}

func bodyOf(change string) string {
	if change == "rebind" {
		return `{"to":"b"}`
	}
	return ""
}

func TestChanges(t *testing.T) {
	r := newRig()
	for range 2 { // each can be repeated
		for _, change := range []string{"connect", "disconnect", "logout", "confirm", "resume"} {
			for _, body := range []string{``, `{}`} {
				r.wantAnswer(t, "POST", "/accounts/a/"+change, body, done, change, "a")
			}
		}
		r.wantAnswer(t, "POST", "/accounts/a/suspend", "", done, "suspend", "a", "")
		r.wantAnswer(t, "POST", "/accounts/a/suspend", `{"reason":"moves"}`, done, "suspend", "a", "moves")
		r.wantAnswer(t, "POST", "/accounts/a/rebind", `{"to":"b/c"}`, done, "rebind", "a", "b/c")
	}
}

func TestChangesThatAreRefused(t *testing.T) {
	r := newRig()
	outage := &pgconn.PgError{Code: "57P01", Message: "secret"}
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{session.ErrUnknownAccount, 404, "unknown_account"},
		{session.ErrSuspended, 409, "suspended"},
		{session.ErrLoggedOut, 409, "logged_out"},
		{session.ErrNotReady, 409, "not_ready"},
		{session.ErrPairing, 409, "pairing"},
		{session.ErrTargetLive, 409, "target_has_live_link"},
		{session.ErrOtherAccount, 409, "other_account"},
		{fmt.Errorf("%w: %w", session.ErrBusy, context.DeadlineExceeded), 503, "busy"},
		{session.ErrNotStopped, 503, "not_stopped"},
		{fmt.Errorf("%w: %w", session.ErrNotUnlinked, context.DeadlineExceeded), 502, "not_unlinked"},
		{session.ErrStarting, 503, "starting"},
		{session.ErrShutdown, 503, "stopping"},
		{outage, 503, "storage"},
		{context.DeadlineExceeded, 503, "storage"},
		{errors.New("something"), 500, "internal"},
	} {
		r.known.err = fmt.Errorf("secret: %w", c.err)
		for _, change := range changes {
			w := r.ask("POST", "/accounts/a/"+change, bodyOf(change))
			wantError(t, w, c.status, c.code)
			if strings.Contains(w.Body.String(), "secret") {
				t.Errorf("answer = %s, which has the text of the error", w.Body)
			}
		}
	}
	if strings.Contains(r.logs.String(), "secret") {
		t.Errorf("log = %s", r.logs)
	}
}

// The first answer may have been lost, and the account been removed since.
func TestLogoutWithoutALink(t *testing.T) {
	r := newRig()
	r.known.err = session.ErrUnknownAccount
	r.wantAnswer(t, "POST", "/accounts/a/logout", "", done, "logout", "a")
	r.known.err = session.ErrNotUnlinked
	wantError(t, r.ask("POST", "/accounts/a/logout", ""), 502, "not_unlinked")
}

// The suspension is over, whether or not there is something to connect.
func TestResumeWithoutAConnection(t *testing.T) {
	r := newRig()
	for _, err := range []error{session.ErrUnknownAccount, session.ErrLoggedOut, session.ErrNotReady} {
		r.known.err = err
		r.wantAnswer(t, "POST", "/accounts/a/resume", "", done, "resume", "a")
	}
	r.known.err = session.ErrShutdown
	wantError(t, r.ask("POST", "/accounts/a/resume", ""), 503, "stopping")
}

func TestWhatIsNoChange(t *testing.T) {
	r := newRig()
	for _, change := range append([]string{"logout", "resume"}, changes...) {
		wantError(t, r.ask("POST", "/accounts/a/"+change, `{"other":1}`), 400, "bad_json")
		wantError(t, r.ask("POST", "/accounts/%00/"+change, bodyOf(change)), 400, "bad_account")
		wantError(t, r.ask("GET", "/accounts/a/"+change, ""), 404, "unknown_route")
	}
	wantError(t, r.ask("POST", "/accounts/a/rebind", ""), 400, "bad_json")
	wantError(t, r.ask("POST", "/accounts/a/logout", strings.Repeat(" ", maxBody+1)), 413, "body_too_large")
	for _, to := range []string{`{}`, `{"to":""}`, `{"to":"a\u0000"}`} {
		wantError(t, r.ask("POST", "/accounts/a/rebind", to), 400, "bad_to")
	}
	for _, reason := range []string{`"a\u0000"`, `"` + strings.Repeat("a", 1001) + `"`} {
		wantError(t, r.ask("POST", "/accounts/a/suspend", `{"reason":`+reason+`}`), 400, "bad_reason")
	}
	if r.known.called != nil {
		t.Errorf("called with %v", r.known.called)
	}
}

func TestState(t *testing.T) {
	r := newRig()
	at := time.Unix(1735689600, 0).UTC()
	r.known.state = session.State{Suspended: true, Connected: true, Confirmed: true, PendingEvents: 2, ParkedEvents: 1, LastEventAt: &at}
	r.wantAnswer(t, "GET", "/accounts/a/state", "",
		`{"suspended":true,"connected":true,"confirmed":true,"pending_events":2,"parked_events":1,"last_event_at":"2025-01-01T00:00:00Z"}`,
		"state", "a")
	if r.known.limit <= 0 || r.known.limit > 10*time.Second {
		t.Errorf("the state is waited for %v", r.known.limit)
	}
	// A new link of which there is nothing to tell is not an account nobody knows.
	r.known.state = session.State{}
	r.wantAnswer(t, "GET", "/accounts/a/state", "",
		`{"suspended":false,"connected":false,"confirmed":false,"pending_events":0,"parked_events":0,"last_event_at":null}`,
		"health", "a")
	r.known.healthErr = session.ErrUnknownAccount
	wantError(t, r.ask("GET", "/accounts/a/state", ""), 404, "unknown_account")
	r.known.state = session.State{Suspended: true}
	if w := r.ask("GET", "/accounts/a/state", ""); w.Code != 200 {
		t.Errorf("answer = %d %s, want the state of an account that is only suspended", w.Code, w.Body)
	}
	r.known.err = context.DeadlineExceeded
	wantError(t, r.ask("GET", "/accounts/a/state", ""), 503, "storage")
	// It would say that nothing runs while another process still does.
	r.known.starting = true
	wantError(t, r.ask("GET", "/accounts/a/state", ""), 503, "starting")
}

func TestAccountHealth(t *testing.T) {
	r := newRig()
	r.known.health = session.Health{
		Connected: true, ACI: someACI, Number: "+10000000001",
		LastError: &session.LastError{Code: "network", Message: "m", At: time.Unix(1735689600, 0).UTC()},
	}
	r.wantAnswer(t, "GET", "/accounts/a/health", "", `{"connected":true,"aci":"`+someACI.String()+`","number":"+10000000001",`+
		`"last_error":{"code":"network","message":"m","at":"2025-01-01T00:00:00Z"},"library_version":"v1.2.3"}`, "health", "a")
	if r.known.limit <= 0 || r.known.limit > 10*time.Second {
		t.Errorf("the health is waited for %v", r.known.limit)
	}
	r.known.err = session.ErrUnknownAccount
	wantError(t, r.ask("GET", "/accounts/a/health", ""), 404, "unknown_account")
	r.known.starting = true
	wantError(t, r.ask("GET", "/accounts/a/health", ""), 503, "starting")
}

func TestProcessHealth(t *testing.T) {
	r := newRig()
	r.known.starting = true // which does not matter
	for want, health := range map[string]ProcessHealth{
		`{"ok":true,"database":true,"process_lock":"held","restored":true,"library_version":"v1.2.3"}`:      {true, LockHeld, true},
		`{"ok":false,"database":true,"process_lock":"held","restored":false,"library_version":"v1.2.3"}`:    {true, LockHeld, false},
		`{"ok":false,"database":false,"process_lock":"held","restored":true,"library_version":"v1.2.3"}`:    {false, LockHeld, true},
		`{"ok":false,"database":true,"process_lock":"waiting","restored":false,"library_version":"v1.2.3"}`: {true, LockWaiting, false},
		`{"ok":false,"database":true,"process_lock":"lost","restored":true,"library_version":"v1.2.3"}`:     {true, LockLost, true},
	} {
		r.known.process = health
		r.wantAnswer(t, "GET", "/health", "", want, "process")
	}
	if r.known.limit <= 0 || r.known.limit > 3*time.Second {
		t.Errorf("the process is waited for %v", r.known.limit)
	}
}
