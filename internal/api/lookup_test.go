package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

var lookupPaths = []string{"/accounts/a/resolve?number=%2B10000000001", "/accounts/a/contacts/x", "/accounts/a/groups/x"}

func TestLookupRoutes(t *testing.T) {
	r := newRig()
	r.known.resolved = signal.Resolved{Chat: "signal:u:" + someACI.String()}
	chat := `{"chat":"signal:u:` + someACI.String() + `"}`
	for _, query := range []string{"?number=%2B10000000001", "?number=+10000000001", "?x=1&number=+10000000001"} {
		r.wantAnswer(t, "GET", "/accounts/a/resolve"+query, "", chat, "resolve", "a", "+10000000001")
	}
	r.wantAnswer(t, "GET", "/accounts/a/resolve?number=%2010000000001", "", chat, "resolve", "a", " 10000000001")
	r.wantAnswer(t, "GET", "/accounts/a/resolve", "", chat, "resolve", "a", "")

	r.known.resolved = signal.Resolved{Chat: "signal:u:PNI:x", NotConfirmed: someACI}
	r.wantAnswer(t, "GET", "/accounts/a/resolve?number=%2B10000000001", "",
		`{"chat":"signal:u:PNI:x","not_confirmed":"`+someACI.String()+`"}`, "resolve", "a", "+10000000001")

	r.known.contact = signal.Contact{ACI: someACI, Name: "Ada Example", Number: "+10000000001"}
	r.wantAnswer(t, "GET", "/accounts/a/contacts/x", "",
		`{"aci":"`+someACI.String()+`","name":"Ada Example","number":"+10000000001"}`, "contact", "a", "x")
	r.known.contact = signal.Contact{ACI: someACI}
	r.wantAnswer(t, "GET", "/accounts/a/contacts/x", "", `{"aci":"`+someACI.String()+`","name":"","number":""}`, "contact", "a", "x")

	r.known.group = signal.Group{
		ID: "ab/c+d=", Revision: 7, Title: "t", Members: []uuid.UUID{someACI}, Admins: []uuid.UUID{someACI}, Timer: 60, AdminsOnly: true,
		Ended: true,
	}
	aci := `["` + someACI.String() + `"]`
	r.wantAnswer(t, "GET", "/accounts/a/groups/ab%2Fc%2Bd=", "", `{"id":"ab/c+d=","revision":7,"title":"t","members":`+aci+`,"admins":`+aci+
		`,"expire_timer":60,"admins_only":true,"ended":true}`, "group", "a", "ab/c+d=")
	r.known.group = signal.Group{ID: "x"}
	r.wantAnswer(t, "GET", "/accounts/a/groups/x", "",
		`{"id":"x","revision":0,"title":"","members":[],"admins":[],"expire_timer":0,"admins_only":false,"ended":false}`, "group", "a", "x")
}

func TestResolveUnknownNumber(t *testing.T) {
	r := newRig()
	r.known.err = signal.ErrNotOnSignal
	wantError(t, r.ask("GET", lookupPaths[0], ""), 404, "not_on_signal")
}

func TestLookupRefusals(t *testing.T) {
	r := newRig()
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{session.ErrUnknownAccount, 404, "unknown_account"},
		{session.ErrNotConnected, 409, "not_connected"},
		{session.ErrSuspended, 409, "suspended"},
		{session.ErrLoggedOut, 409, "logged_out"},
		{session.ErrNotReady, 409, "not_ready"},
		{signal.ErrBadNumber, 400, "bad_number"},
		{&session.BadRequest{Code: "bad_aci", Message: "no"}, 400, "bad_aci"},
		{session.ErrUnknownGroup, 404, "unknown_group"},
		{session.ErrNotInGroup, 403, "not_in_group"},
		{session.ErrLookupTimeout, 504, "timeout"},
		{session.ErrLookupFailed, 502, "lookup_failed"},
		{session.ErrStorage, 503, "storage"},
		{session.ErrStarting, 503, "starting"},
		{errors.New("something"), 500, "internal"},
	} {
		r.known.err = fmt.Errorf("+10000000001: %w", c.err)
		for _, path := range lookupPaths {
			w := r.ask("GET", path, "")
			wantError(t, w, c.status, c.code)
			if strings.Contains(w.Body.String(), "10000000001") {
				t.Errorf("answer = %s, which has the text of the error", w.Body)
			}
		}
	}
	wantError(t, r.ask("GET", "/accounts/%00/resolve", ""), 400, "bad_account")
	wantError(t, r.ask("GET", "/accounts/%00/contacts/x", ""), 400, "bad_account")
	wantError(t, r.ask("GET", "/accounts/%00/groups/x", ""), 400, "bad_account")
}

func TestLookupIsRateLimited(t *testing.T) {
	r := newRig()
	for after, seconds := range map[time.Duration]int{90 * time.Second: 90, 1500 * time.Millisecond: 2, 0: 0, -time.Second: 0} {
		r.known.err = fmt.Errorf("secret: %w", &signal.RateLimited{RetryAfter: after})
		w := r.ask("GET", lookupPaths[0], "")
		var body struct {
			Error struct {
				Code, Message string
				RetryAfter    *int `json:"retry_after"`
			}
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != 429 || body.Error.Code != "rate_limited" || body.Error.Message == "" {
			t.Errorf("answer = %d %s, want 429 rate_limited", w.Code, w.Body)
		}
		header, told := w.Header().Get("Retry-After"), body.Error.RetryAfter
		if seconds == 0 {
			if header != "" || told != nil {
				t.Errorf("after %v: %q and %s, want no time", after, header, w.Body)
			}
		} else if told == nil || *told != seconds || header != fmt.Sprint(seconds) {
			t.Errorf("after %v: %q and %s, want %d", after, header, w.Body, seconds)
		}
	}
}

// The number is in the address.
func TestLogOfALookup(t *testing.T) {
	r := newRig()
	for _, err := range []error{nil, signal.ErrNotOnSignal, errors.New("+10000000001")} {
		r.known.err = err
		r.ask("GET", "/accounts/some-account/resolve?number=%2B10000000001", "")
		r.ask("GET", "/accounts/some-account/resolve?number=+10000000001;x", "")
		r.ask("GET", "/accounts/some-account/contacts/some-aci", "")
		r.ask("GET", "/accounts/some-account/groups/some-group", "")
	}
	r.do("GET", "/accounts/some-account/resolve?number=%2B10000000001", "", "")
	logs := r.logs.String()
	if strings.Contains(logs, "0000001") || strings.Contains(logs, "some-") || !strings.Contains(logs, `"route":"GET /accounts/{id}/resolve"`) {
		t.Errorf("log = %s", logs)
	}
}
