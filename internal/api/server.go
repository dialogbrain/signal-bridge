// Package api is the bridge's HTTP interface for the program whose accounts it
// serves.
package api

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const maxBody = 1 << 20

// Deps is what the interface works with.
type Deps struct {
	// Token is the bearer token callers must send. Without one nobody is let in.
	Token   string
	Sends   Sends
	Media   Media
	History History
	Log     zerolog.Logger
}

type server struct {
	Deps
	mux *http.ServeMux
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
	s.sendRoutes()
	s.mediaRoutes()
	s.historyRoutes()
	return s
}

// handle adds a route. What fn returns is the answer, as JSON.
func (s *server) handle(pattern string, fn func(w http.ResponseWriter, r *http.Request) (any, error)) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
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
		// The pattern, because a path has ids in it.
		s.Log.Info().Str("method", methodOf(r)).Str("route", cmp.Or(r.Pattern, "none")).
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

// statusWriter remembers the status of an answer.
type statusWriter struct {
	http.ResponseWriter
	status int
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

func fail(w http.ResponseWriter, err error) {
	var bad *session.BadRequest
	var e *refusal
	switch {
	case errors.As(err, &e):
	case errors.As(err, &bad):
		e = &refusal{http.StatusBadRequest, bad.Code, bad.Message}
	default:
		e = &refusal{http.StatusInternalServerError, "internal", "the bridge has failed"}
		for _, known := range refusals {
			if errors.Is(err, known.err) {
				e = &known.refusal
				break
			}
		}
	}
	type body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	answer(w, e.status, map[string]body{"error": {e.code, e.message}})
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
