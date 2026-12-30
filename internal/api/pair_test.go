package api

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const someQR = "sgnl://linkdevice?uuid=some-secret"

func (r *rig) wantAnswer(t *testing.T, method, path, body, want string, called ...any) {
	t.Helper()
	r.known.called = nil
	w := r.ask(method, path, body)
	if w.Code != 200 || w.Body.String() != want || w.Header().Get("Content-Type") != "application/json" {
		t.Errorf("%s %s = %d %s\nwant %s", method, path, w.Code, w.Body, want)
	}
	if !reflect.DeepEqual(r.known.called, called) {
		t.Errorf("%s %s has called %v, want %v", method, path, r.known.called, called)
	}
}

func TestPair(t *testing.T) {
	r := newRig()
	r.known.pairing = signal.PairState{State: "pending", QR: someQR, ExpiresAt: time.Unix(1735689600, 0).UTC()}
	const pending = `{"state":"pending","qr":"` + someQR + `","expires_at":"2025-01-01T00:00:00Z"}`
	for _, body := range []string{``, `{}`, " \n"} {
		r.wantAnswer(t, "POST", "/accounts/a%2Fb/pair", body, pending, "pair", "a/b")
	}
	if r.known.limit <= 0 || r.known.limit >= 30*time.Second {
		t.Errorf("the first code is waited for %v", r.known.limit)
	}
	r.wantAnswer(t, "GET", "/accounts/a/pair", "", pending)
	if w := r.ask("GET", "/accounts/a/pair", ""); w.Header().Get("Cache-Control") != "no-store" {
		t.Error("a code may be kept by a cache")
	}
	r.known.pairing = signal.PairState{State: "paired", ACI: someACI, Number: "+10000000001", HistoryOffered: true}
	r.wantAnswer(t, "GET", "/accounts/a/pair", "",
		`{"state":"paired","aci":"`+someACI.String()+`","number":"+10000000001","history_offered":true}`)
	r.known.pairing = signal.PairState{State: "failed", Code: "other_account"}
	r.wantAnswer(t, "GET", "/accounts/a/pair", "", `{"state":"failed","code":"other_account"}`)
	if logs := r.logs.String(); strings.Contains(logs, "some-secret") || strings.Contains(logs, "sgnl") || strings.Contains(logs, "+1") {
		t.Errorf("the log tells too much: %s", logs)
	}
}

func TestCancelledPairing(t *testing.T) {
	r := newRig()
	r.wantAnswer(t, "DELETE", "/accounts/a/pair", "", `{"state":"none"}`, "cancel", "a")
	r.known.pairing = signal.PairState{State: "pending", QR: someQR}
	r.known.afterCancel = signal.PairState{State: "failed", Code: "cancelled"}
	for range 2 {
		r.wantAnswer(t, "DELETE", "/accounts/a/pair", "", `{"state":"failed","code":"cancelled"}`, "cancel", "a")
	}
	// Too late: whoever asks has to know that there will be, or is, a link.
	for _, state := range []string{"scanned", "paired"} {
		r.known.afterCancel = signal.PairState{State: state}
		r.wantAnswer(t, "DELETE", "/accounts/a/pair", "", `{"state":"`+state+`"}`, "cancel", "a")
	}
}

func TestPairRefusals(t *testing.T) {
	r := newRig()
	wantError(t, r.ask("GET", "/accounts/a/pair", ""), 404, "unknown_pairing")
	for code, status := range map[string]int{"suspended": 409, "starting": 503, "stopping": 503, "cleaning_up": 503} {
		r.known.pairing = signal.PairState{State: "failed", Code: code}
		wantError(t, r.ask("POST", "/accounts/a/pair", "{}"), status, code)
	}
	// A pairing that was begun and has failed is an answer.
	r.known.pairing = signal.PairState{State: "failed", Code: "link_failed"}
	r.wantAnswer(t, "POST", "/accounts/a/pair", "", `{"state":"failed","code":"link_failed"}`, "pair", "a")

	r.known.err = errors.New("secret")
	wantError(t, r.ask("POST", "/accounts/a/pair", "{}"), 503, "storage")
	r.known.err, r.known.called = nil, nil
	for _, body := range []string{`{"id":1}`, `[]`, `{`, `{} {}`} {
		wantError(t, r.ask("POST", "/accounts/a/pair", body), 400, "bad_json")
	}
	for _, id := range []string{"%00", "a%00", "%FF"} {
		for _, method := range []string{"POST", "GET", "DELETE"} {
			wantError(t, r.ask(method, "/accounts/"+id+"/pair", ""), 400, "bad_account")
		}
	}
	// Another process may be pairing the account right now.
	r.known.pairing, r.known.starting = signal.PairState{}, true
	wantError(t, r.ask("GET", "/accounts/a/pair", ""), 503, "starting")
	wantError(t, r.ask("DELETE", "/accounts/a/pair", ""), 503, "starting")
	if r.known.called != nil {
		t.Errorf("called with %v", r.known.called)
	}
}
