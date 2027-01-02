// Package api is the bridge's HTTP interface for the program whose accounts it
// serves.
package api

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const maxBody = 1 << 20

// Deps is what the interface works with.
type Deps struct {
	// Token is the bearer token callers must send. Without one nobody is let in.
	Token    string
	Pairings Pairings
	Accounts Accounts
	Lookups  Lookups
	Sends    Sends
	Media    Media
	History  History
	Process  Process
	Metrics  Metrics
	// LibraryVersion is that of the Signal library.
	LibraryVersion string
	Log            zerolog.Logger
}

type server struct {
	Deps
	mux *http.ServeMux
	// patterns are those of all routes that need the token.
	patterns []string
	// stall is how long a caller may take nothing of a file. Replaced by tests.
	stall time.Duration
}

// New returns the interface. Everything but GET /live needs the token.
func New(deps Deps) http.Handler {
	s := &server{Deps: deps, mux: http.NewServeMux(), stall: callerStallsAfter}
	s.mux.HandleFunc("GET /live", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, http.StatusOK, map[string]bool{"ok": true})
	})
	s.mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		fail(w, &refusal{http.StatusNotFound, "unknown_route", "there is no such route"})
	})
	s.pairRoutes()
	s.lifecycleRoutes()
	s.lookupRoutes()
	s.memberRoutes()
	s.sendRoutes()
	s.mediaRoutes()
	s.historyRoutes()
	s.route("GET /metrics", s.serveMetrics)
	return s
}

// route adds a route.
func (s *server) route(pattern string, handler http.HandlerFunc) {
	s.patterns = append(s.patterns, pattern)
	s.mux.HandleFunc(pattern, handler)
}

// handleAccount is handle for a route whose path has the id of an account.
func (s *server) handleAccount(pattern string, fn func(w http.ResponseWriter, r *http.Request, id string) (any, error)) {
	s.handle(pattern, func(w http.ResponseWriter, r *http.Request) (any, error) {
		id := r.PathValue("id")
		if !isAccountID(id) {
			return nil, &refusal{http.StatusBadRequest, "bad_account", "this cannot be the id of an account"}
		}
		return fn(w, r, id)
	})
}

// isAccountID says whether the database can store the id.
func isAccountID(id string) bool {
	return id != "" && utf8.ValidString(id) && !strings.ContainsRune(id, 0)
}

// handle adds a route. What fn returns is the answer, as JSON.
func (s *server) handle(pattern string, fn func(w http.ResponseWriter, r *http.Request) (any, error)) {
	s.route(pattern, func(w http.ResponseWriter, r *http.Request) {
		result, err := fn(w, r)
		if err != nil {
			fail(w, err)
			return
		}
		answer(w, http.StatusOK, result)
	})
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	began := time.Now()
	seen := &statusWriter{ResponseWriter: w}
	defer func() {
		if p := recover(); p != nil {
			s.Log.Error().Str("panic", fmt.Sprintf("%T", p)).Bytes("stack", debug.Stack()).Msg("A request has panicked")
			if seen.status == 0 {
				fail(seen, errors.New("panic"))
			}
		}
		event := s.Log.Info()
		if seen.internal != nil {
			event = s.Log.Error().Str("error", logid.Types(seen.internal))
		}
		// The pattern, because a path has ids in it.
		event.Str("method", methodOf(r)).Str("route", cmp.Or(r.Pattern, "none")).
			Int("status", seen.status).Dur("duration", time.Since(began)).Msg("Request")
	}()
	if r.URL.Path != "/live" && !s.allowed(r) {
		fail(seen, &refusal{http.StatusUnauthorized, "unauthorized", "the bearer token is missing or wrong"})
		return
	}
	s.mux.ServeHTTP(seen, r)
}

// methodOf is the method for the log: callers can write anything there.
func methodOf(r *http.Request) string {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return r.Method
	}
	return "other"
}

// allowed compares hashes: their length says nothing about the token's.
func (s *server) allowed(r *http.Request) bool {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	got, want := sha256.Sum256([]byte(token)), sha256.Sum256([]byte(s.Token))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1 && strings.EqualFold(scheme, "Bearer") && s.Token != ""
}

// statusWriter remembers the status of an answer, for the log.
type statusWriter struct {
	http.ResponseWriter
	status int
	// internal is the error that was told as "internal".
	internal error
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// Unwrap is for http.ResponseController.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// refusal is an answer that is an error. code is a fixed word.
type refusal struct {
	status        int
	code, message string
}

func (e *refusal) Error() string { return e.message }

// statusCallerGone is for the log only: nobody gets it any more.
const statusCallerGone = 499

// refusals are the errors of the packages behind the interface. Any other is told as
// "internal": its text may have ids in it.
var refusals = []struct {
	err error
	refusal
}{
	{session.ErrUnknownAccount, refusal{http.StatusNotFound, "unknown_account", "the account is not linked to a Signal account"}},
	{session.ErrSuspended, refusal{http.StatusConflict, "suspended", "the account is suspended"}},
	{session.ErrLoggedOut, refusal{
		http.StatusConflict, "logged_out", "the link is gone, the account needs a new pairing",
	}},
	{session.ErrNotReady, refusal{http.StatusConflict, "not_ready", "the account's pairing is not finished"}},
	{session.ErrPairing, refusal{http.StatusConflict, "pairing", "one of the accounts is being paired"}},
	{session.ErrTargetLive, refusal{
		http.StatusConflict, "target_has_live_link", "the account to move to has a working link of its own",
	}},
	{session.ErrOtherAccount, refusal{
		http.StatusConflict, "other_account", "the account to move to belongs to another Signal account",
	}},
	{session.ErrBusy, refusal{
		http.StatusServiceUnavailable, "busy", "the link is being worked on, nothing was done: try again later",
	}},
	{session.ErrNotStopped, refusal{
		http.StatusServiceUnavailable, "not_stopped",
		"the connection to Signal has not ended yet: repeat the same request",
	}},
	{session.ErrNotUnlinked, refusal{
		http.StatusBadGateway, "not_unlinked",
		"Signal has not unlinked the device, nothing was deleted: repeat the same request",
	}},
	{session.ErrNotConnected, refusal{
		http.StatusConflict, "not_connected", "the account is not connected to Signal at the moment",
	}},
	{session.ErrUnknownGroup, refusal{http.StatusNotFound, "unknown_group", "the account knows no such group"}},
	{session.ErrNotInGroup, refusal{
		http.StatusForbidden, "not_in_group", "Signal does not show the group to the account",
	}},
	{session.ErrMayNotAdd, refusal{http.StatusForbidden, "admins_only", "only admins may add members to the group"}},
	{session.ErrGroupEnded, refusal{http.StatusConflict, "group_ended", "the group was ended"}},
	{session.ErrGroupFull, refusal{http.StatusConflict, "group_full", "the group has as many members as Signal allows"}},
	{session.ErrBanned, refusal{http.StatusConflict, "banned", "the person is banned from the group"}},
	{session.ErrMemberRefused, refusal{http.StatusBadGateway, "refused", "Signal has refused the new member, nothing was changed"}},
	{session.ErrGroupBusy, refusal{
		http.StatusServiceUnavailable, "busy", "others are changing the group, nothing was changed: try again later",
	}},
	{session.ErrUnknownAddition, refusal{
		http.StatusBadGateway, "unknown", "the answer of Signal was lost, the member may have been added: repeat the same request",
	}},
	{session.ErrLookupTimeout, refusal{http.StatusGatewayTimeout, "timeout", "Signal has not answered in time"}},
	{session.ErrLookupFailed, refusal{
		http.StatusBadGateway, "lookup_failed", "Signal, or the way to it, has failed: try again later",
	}},
	{signal.ErrBadNumber, refusal{
		http.StatusBadRequest, "bad_number", "number must be a phone number with a plus and digits only",
	}},
	{signal.ErrRateLimited, refusal{http.StatusTooManyRequests, "rate_limited", "Signal wants fewer requests of the account"}},
	{signal.ErrNotOnSignal, refusal{http.StatusNotFound, "not_on_signal", "nobody on Signal can be found by this number"}},
	{session.ErrUnknownSend, refusal{http.StatusNotFound, "unknown_send", "nothing is known of such a send"}},
	{session.ErrUnknownBatch, refusal{
		http.StatusNotFound, "unknown_batch", "the account has no such history, or it is not ready yet",
	}},
	{session.ErrBatchDone, refusal{http.StatusConflict, "batch_done", "all events of this history were acknowledged"}},
	{session.ErrBatchExpired, refusal{http.StatusGone, "batch_expired", "nobody has asked for this history for 14 days"}},
	{session.ErrTimestampReused, refusal{
		http.StatusConflict, "timestamp_reused", "something else was sent to this chat with this timestamp",
	}},
	{session.ErrStarting, refusal{http.StatusServiceUnavailable, "starting", "the bridge is starting, nothing was done"}},
	{session.ErrShutdown, refusal{http.StatusServiceUnavailable, "stopping", "the bridge is stopping, nothing was done"}},
	{session.ErrStorage, refusal{
		http.StatusServiceUnavailable, "storage", "the bridge's storage has failed, nothing was done: repeat the same request",
	}},
	{session.ErrNoSources, refusal{
		http.StatusForbidden, "media_source_not_allowed", "the bridge is not told of any server it may fetch files from",
	}},
	{signal.ErrBadMediaRef, refusal{http.StatusBadRequest, "bad_ref", "this is not a ref of a file of this account"}},
	{signal.ErrMediaExpired, refusal{http.StatusGone, "expired", "Signal no longer has the file"}},
	{signal.ErrTooLarge, refusal{http.StatusRequestEntityTooLarge, "too_large", "the file is larger than the bridge fetches"}},
	{signal.ErrMediaDamaged, refusal{
		http.StatusUnprocessableEntity, "damaged", "the file is not the one its sender has described",
	}},
	{signal.ErrCDN, refusal{http.StatusBadGateway, "cdn", "Signal's file server has failed: try again later"}},
	{signal.ErrMediaBusy, refusal{http.StatusServiceUnavailable, "busy", "too many files are being fetched: try again later"}},
	{context.Canceled, refusal{statusCallerGone, "gone", "the caller has gone"}},
}

// known returns what is told of an error, or nil if nothing is.
func known(err error) *refusal {
	var bad *session.BadRequest
	var e *refusal
	switch {
	case errors.As(err, &e):
		return e
	case errors.As(err, &bad):
		return &refusal{http.StatusBadRequest, bad.Code, bad.Message}
	}
	for _, entry := range refusals {
		if errors.Is(err, entry.err) {
			return &entry.refusal
		}
	}
	return nil
}

func fail(w http.ResponseWriter, err error) {
	e := known(err)
	if e == nil {
		e = &refusal{http.StatusInternalServerError, "internal", "the bridge has failed"}
		if seen, ok := w.(*statusWriter); ok {
			seen.internal = err
		}
	}
	var limited *signal.RateLimited
	retryAfter := 0 // when Signal has not told
	if errors.As(err, &limited) && limited.RetryAfter > 0 {
		retryAfter = int(math.Ceil(limited.RetryAfter.Seconds()))
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	type body struct {
		Code       string `json:"code"`
		Message    string `json:"message"`
		RetryAfter int    `json:"retry_after,omitempty"`
	}
	answer(w, e.status, map[string]body{"error": {e.code, e.message, retryAfter}})
}

func answer(w http.ResponseWriter, status int, result any) {
	body, err := json.Marshal(result)
	if err != nil {
		status, body = http.StatusInternalServerError, []byte(`{"error":{"code":"internal","message":"the bridge has failed"}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// readNothing reads the body of a request that needs none: it is empty, or {}.
func readNothing(w http.ResponseWriter, r *http.Request) error {
	return readOptional(w, r, &struct{}{})
}

// readOptional is read for a body that can be left out.
func readOptional(w http.ResponseWriter, r *http.Request, into any) error {
	body := bufio.NewReader(http.MaxBytesReader(w, r.Body, maxBody))
	for {
		c, _, err := body.ReadRune()
		if err == io.EOF {
			return nil
		} else if err != nil || !unicode.IsSpace(c) {
			break
		}
	}
	_ = body.UnreadRune()
	r.Body = struct {
		io.Reader
		io.Closer
	}{body, r.Body}
	return read(w, r, into)
}

// read reads the body of a request, one JSON object, into a struct. A field it does
// not have is refused: it is most likely a mistake that would change what is sent.
func read(w http.ResponseWriter, r *http.Request, into any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil {
		if _, err = decoder.Token(); err == nil {
			err = errors.New("there is more after the JSON object")
		} else if err == io.EOF {
			return nil
		}
	}
	if errors.As(err, new(*http.MaxBytesError)) {
		return &refusal{http.StatusRequestEntityTooLarge, "body_too_large", "the body is larger than 1 MB"}
	}
	return &refusal{http.StatusBadRequest, "bad_json", "the body is not the JSON object this route takes: " + err.Error()}
}
