// Package deliver brings every event from Signal to the control server: first
// into the outbox (Intake), then over HTTP, in order (Sender).
package deliver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	provider = "signal-bridge"

	maxRequests    = 32
	requestTimeout = 30 * time.Second
	postNowTimeout = 5 * time.Second
	// databaseTimeout bounds one call of the outbox, here and in Intake.
	databaseTimeout = 10 * time.Second
	// lookAgain is how long an account with nothing to post waits for a Wake.
	lookAgain = time.Minute
	maxAnswer = 4 << 10

	codeUnprocessable = "unprocessable_event"
	codeAccountGone   = "account_gone"
	// codePanic parks an event whose posting has panicked maxPanics times in a row.
	codePanic = "panic"
	maxPanics = 5

	// ReasonGone is the park reason of the events of an account that is gone.
	ReasonGone = "account_gone"
	goneKept   = 7 * 24 * time.Hour
	// refusedKept is how long an event stays that the receiver has refused for good. The
	// README names it.
	refusedKept = 30 * 24 * time.Hour
)

var errPanicked = errors.New("posting the event has panicked")

// Outbox is what the sender needs of the store. A *store.DB is one.
type Outbox interface {
	ByAccount(ctx context.Context, accountID string) (*store.Binding, error)
	Next(ctx context.Context, accountID string) (*store.Event, time.Duration, error)
	Done(ctx context.Context, id int64) error
	Retry(ctx context.Context, id int64, errText string) error
	Park(ctx context.Context, id int64, errText string) error
	ParkAll(ctx context.Context, accountID, reason string) (int64, error)
	PruneDelivered(ctx context.Context) (int64, error)
	PruneParked(ctx context.Context, reason string, olderThan time.Duration) (int64, error)
	PruneRefused(ctx context.Context, olderThan time.Duration) (int64, error)
}

// Control is asked whether an account still exists. A *control.Client is one.
type Control interface {
	Exists(ctx context.Context, accountID string) (exists, known bool)
}

// Sender posts the events of the outbox, one goroutine per started account. An
// event is posted until it is answered with 2xx, and the ones after it wait. An
// account whose binding is not confirmed is held: nothing of it is posted. So is
// one without a binding, until it is released.
//
// Delivery is at least once. When an answer is lost, or cannot be recorded, the
// event is posted again although the receiver may have processed it: receivers
// tell a repeat by its "id".
type Sender struct {
	out     Outbox
	control Control
	url     string
	secret  string
	log     zerolog.Logger

	client         *http.Client
	requestTimeout time.Duration
	postNowTimeout time.Duration
	slots          chan struct{} // one per request that may be in flight
	clock          clock

	mu      sync.Mutex
	workers map[string]*worker
}

// worker is the goroutine of one account.
type worker struct {
	accountID string
	// ctx ends when the account is stopped. It ends waiting, but not a request
	// that is already out.
	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	// ending, guarded by Sender.mu: it will take no more events, so a Start
	// needs a new worker.
	ending bool
	done   chan struct{}
	// panics counts those in a row on the first event that waits. Only run uses it.
	panics int
	// released, guarded by Sender.mu: post although there is no binding.
	released bool
	// previous, guarded by Sender.mu, is the ending worker this one replaces and
	// waits for, or nil.
	previous *worker
}

// New returns a sender that posts to url with secret in X-Bridge-Secret.
func New(out Outbox, control Control, url, secret string, log zerolog.Logger) *Sender {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = maxRequests
	return &Sender{
		out:     out,
		control: control,
		url:     url,
		secret:  secret,
		log:     log,
		client: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		requestTimeout: requestTimeout,
		postNowTimeout: postNowTimeout,
		slots:          make(chan struct{}, maxRequests),
		clock:          realClock,
		workers:        make(map[string]*worker),
	}
}

// Start begins posting the account's events, unless that is running already.
// Call it only once the control server has the account, and before the account's
// new events are accepted: its word that the account is gone gives them up.
// While an earlier goroutine of the account is ending, the new one waits for it.
func (s *Sender) Start(accountID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.start(accountID)
}

// start returns the account's worker, a new one unless one is running. It needs
// Sender.mu.
func (s *Sender) start(accountID string) *worker {
	old := s.workers[accountID]
	if old != nil && !old.ending {
		return old
	}
	w := &worker{accountID: accountID, wake: make(chan struct{}, 1), done: make(chan struct{})}
	w.ctx, w.cancel = context.WithCancel(context.Background())
	if old != nil {
		// It may be parking the events of an account that was gone and now is not.
		old.cancel()
		w.previous = old
	}
	s.workers[accountID] = w
	go s.run(w)
	return w
}

// Release starts the account and lets its events go although it has no binding:
// they came before it lost its link. The control server must have said that the
// account exists. It holds until the account is stopped; one that has a binding
// is still held until that is confirmed.
func (s *Sender) Release(accountID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.start(accountID)
	w.released = true
	w.notify()
}

// Wake makes a started account look for events now: after a new event, and after
// its binding was confirmed.
func (s *Sender) Wake(accountID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if w := s.workers[accountID]; w != nil {
		w.notify()
	}
}

func (w *worker) notify() {
	select {
	case w.wake <- struct{}{}:
	default: // it has yet to notice the last one
	}
}

// Stop ends posting the account's outbox, and returns when that has ended. A
// request that is out is waited for, at most its 30 seconds, and then its result
// is written, which can take 10 seconds more. What is not delivered stays in the
// outbox. A PostNow is not waited for and may still be running afterwards.
func (s *Sender) Stop(accountID string) {
	s.mu.Lock()
	w := s.workers[accountID]
	if w != nil {
		w.stop()
	}
	s.mu.Unlock()
	if w != nil {
		<-w.done
	}
}

// StopAll stops every account like Stop. When ctx ends first it returns its
// error; the accounts still stop. The caller must have stopped calling Start.
func (s *Sender) StopAll(ctx context.Context) error {
	s.mu.Lock()
	var running []*worker
	for _, w := range s.workers {
		w.stop()
		running = append(running, w)
	}
	s.mu.Unlock()
	for _, w := range running {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// stop ends the worker and those it waits for. It needs Sender.mu.
func (w *worker) stop() {
	for ; w != nil; w = w.previous {
		w.ending = true
		w.cancel()
	}
}

// Prune removes what the outbox no longer needs: events delivered more than 24
// hours ago, those of accounts gone for 7 days, and those refused 30 days ago.
func (s *Sender) Prune(ctx context.Context) error {
	_, delivered := s.out.PruneDelivered(ctx)
	_, gone := s.out.PruneParked(ctx, ReasonGone, goneKept)
	_, refused := s.out.PruneRefused(ctx, refusedKept)
	return errors.Join(delivered, gone, refused)
}

// PostNow posts an event that is worth nothing later, such as a typing
// indicator, past the outbox: one attempt of at most 5 seconds, whose failure is
// ignored, and only for a confirmed account. The event has no "id". PostNow
// blocks, so a handler of Signal's events should call it in a goroutine.
func (s *Sender) PostNow(ctx context.Context, e store.Event) {
	ctx, cancel := context.WithTimeout(ctx, s.postNowTimeout)
	defer cancel()
	if !s.takeSlot(ctx) {
		return
	}
	defer s.freeSlot()
	if confirmed, err := s.confirmed(ctx, e.AccountID); err != nil || !confirmed {
		return
	}
	e.ID = 0
	_ = s.post(ctx, &e)
}

func (s *Sender) run(w *worker) {
	defer s.finish(w)
	s.awaitPrevious(w)
	failures := 0
	for w.ctx.Err() == nil {
		posted, wait, err := s.postNext(w)
		switch {
		case posted != nil:
			failures = 0
			if !s.record(w, posted) {
				return
			}
		case w.ctx.Err() != nil:
			return
		case err != nil:
			s.databaseFailed(w, err)
			s.clock.sleep(w.ctx, databasePause(failures))
			failures++
		default:
			failures = 0
			select {
			case <-w.wake:
			case <-s.clock.after(wait):
			case <-w.ctx.Done():
			}
		}
	}
}

func (s *Sender) awaitPrevious(w *worker) {
	s.mu.Lock()
	previous := w.previous
	s.mu.Unlock()
	if previous == nil {
		return
	}
	<-previous.done
	s.mu.Lock()
	w.previous = nil
	s.mu.Unlock()
}

func (s *Sender) finish(w *worker) {
	w.cancel()
	s.mu.Lock()
	if s.workers[w.accountID] == w {
		delete(s.workers, w.accountID)
	}
	s.mu.Unlock()
	close(w.done)
}

// result is an event and the answer to its post.
type result struct {
	event  *store.Event
	answer answer
}

// postNext posts the account's next event. Without one that is due and may be
// posted, the result is nil and wait says when to look again. An error is the
// database's. The slot is taken before the event is read, so that the event is
// posted as its row is now and not as it was before a long wait.
func (s *Sender) postNext(w *worker) (posted *result, wait time.Duration, err error) {
	if !s.takeSlot(w.ctx) {
		return nil, 0, w.ctx.Err()
	}
	defer s.freeSlot()
	e, wait, err := s.next(w)
	if e == nil || err != nil || w.ctx.Err() != nil {
		return nil, wait, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), s.requestTimeout)
	defer cancel()
	return &result{event: e, answer: s.post(ctx, e)}, 0, nil
}

// next returns the account's next event if it is due and the account confirmed,
// and otherwise how long to wait.
func (s *Sender) next(w *worker) (*store.Event, time.Duration, error) {
	ctx, cancel := context.WithTimeout(w.ctx, databaseTimeout)
	defer cancel()
	if allowed, err := s.allowed(ctx, w); err != nil || !allowed {
		return nil, lookAgain, err
	}
	e, dueIn, err := s.out.Next(ctx, w.accountID)
	switch {
	case err != nil:
		return nil, 0, err
	case e == nil:
		return nil, lookAgain, nil
	case dueIn > 0:
		return nil, min(dueIn, lookAgain), nil
	default:
		return e, 0, nil
	}
}

// allowed says whether the account's events may be posted now.
func (s *Sender) allowed(ctx context.Context, w *worker) (bool, error) {
	confirmed, err := s.confirmed(ctx, w.accountID)
	if errors.Is(err, store.ErrNoBinding) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return w.released, nil
	}
	return confirmed, err
}

// confirmed says whether the account's binding is, or store.ErrNoBinding.
func (s *Sender) confirmed(ctx context.Context, accountID string) (bool, error) {
	b, err := s.out.ByAccount(ctx, accountID)
	if err != nil {
		return false, err
	}
	return b.ConfirmedAt != nil, nil
}

// record writes down what became of a posted event, and says whether the account
// goes on.
func (s *Sender) record(w *worker, r *result) bool {
	e, a := r.event, r.answer
	// Once an event was posted its result is written even if the account is being
	// stopped.
	kept := context.WithoutCancel(w.ctx)
	log := s.log.With().Int64("event_id", e.ID).Str("event", e.Kind).Logger()
	if a.err == errPanicked {
		w.panics++
	} else {
		w.panics = 0
	}
	switch {
	case w.panics >= maxPanics:
		w.panics = 0
		log.Error().Msg("Event parked: posting it panics every time")
		return s.write(kept, w, func(ctx context.Context) error { return s.out.Park(ctx, e.ID, codePanic) })

	case a.delivered():
		return s.write(kept, w, func(ctx context.Context) error { return s.out.Done(ctx, e.ID) })

	case a.status == http.StatusUnprocessableEntity && a.code == codeUnprocessable:
		log.Error().Msg("Event parked: the receiver can never process it")
		return s.write(kept, w, func(ctx context.Context) error { return s.out.Park(ctx, e.ID, a.code) })

	case a.status == http.StatusGone && a.code == codeAccountGone && s.gone(w):
		// From here on a Start is for an account that came back. It ends w.ctx, and
		// with it the parking, which must not take the new events.
		s.mu.Lock()
		w.ending = true
		s.mu.Unlock()
		s.write(w.ctx, w, func(ctx context.Context) error {
			n, err := s.out.ParkAll(ctx, w.accountID, ReasonGone)
			if err == nil {
				s.log.Warn().Str("account", logid.Short(w.accountID)).Int64("events", n).
					Msg("Account is gone, its events are parked")
			}
			return err
		})
		return false

	default:
		log.Warn().Str("account", logid.Short(w.accountID)).Str("error", a.failure()).Msg("Event not delivered")
		return s.write(kept, w, func(ctx context.Context) error { return s.out.Retry(ctx, e.ID, a.failure()) })
	}
}

// gone says whether the control server confirms that it has no such account.
func (s *Sender) gone(w *worker) bool {
	exists, known := s.control.Exists(w.ctx, w.accountID)
	return known && !exists
}

// write repeats a write until it succeeds, and says false when the account was
// stopped first. Each attempt runs under ctx: one that outlives w.ctx gives the
// write an attempt even when the account is already stopped.
func (s *Sender) write(ctx context.Context, w *worker, write func(ctx context.Context) error) bool {
	for failures := 0; ctx.Err() == nil; failures++ {
		attempt, cancel := context.WithTimeout(ctx, databaseTimeout)
		err := write(attempt)
		cancel()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			break
		}
		s.databaseFailed(w, err)
		if !s.clock.sleep(w.ctx, databasePause(failures)) {
			break
		}
	}
	return false
}

func (s *Sender) databaseFailed(w *worker, err error) {
	s.log.Error().Err(err).Str("account", logid.Short(w.accountID)).Msg("Outbox not available, trying again")
}

// databasePause is the pause after a number of earlier failures in a row: 1, 2,
// 4, 8, 16 and from then on 30 seconds.
func databasePause(failures int) time.Duration {
	return min(time.Second<<min(failures, 5), 30*time.Second)
}

func (s *Sender) takeSlot(ctx context.Context) bool {
	select {
	case s.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *Sender) freeSlot() { <-s.slots }

// envelope is the body of a post.
type envelope struct {
	// ID is the outbox id. An event that skipped the outbox has none.
	ID        int64          `json:"id,omitempty"`
	AccountID string         `json:"account_id"`
	Provider  string         `json:"provider"`
	Event     string         `json:"event"`
	TS        string         `json:"ts"`
	Source    string         `json:"source"`
	Data      map[string]any `json:"data"`
}

// FormatTime formats ts, the time of an event, as RFC 3339 in UTC with milliseconds. A year that
// needs more than four digits, or a sign, becomes the nearest time that does not.
func FormatTime(ts time.Time) string {
	ts = ts.UTC()
	if ts.Year() > 9999 {
		ts = time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC)
	} else if ts.Year() < 0 {
		ts = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return ts.Format("2006-01-02T15:04:05.000Z07:00")
}

// answer is what came back for a post: a status, or the err that kept it away.
type answer struct {
	status int
	code   string // "code" of the body, read for 410 and 422 only
	err    error
}

func (a answer) delivered() bool { return a.err == nil && a.status/100 == 2 }

// failure describes an answer that is not 2xx, without quoting it.
func (a answer) failure() string {
	var netErr *net.OpError
	var urlErr *url.Error
	switch {
	case a.err == nil:
		return fmt.Sprintf("HTTP %d", a.status)
	case a.err == errPanicked:
		return a.err.Error()
	case errors.Is(a.err, context.DeadlineExceeded):
		return "no answer in time"
	case errors.Is(a.err, io.EOF):
		return "the connection was closed without an answer"
	case errors.As(a.err, &netErr):
		return netErr.Error()
	case errors.As(a.err, &urlErr):
		// Its text has the address in it, and may quote the answer.
		return fmt.Sprintf("the request failed (%T)", urlErr.Err)
	default:
		return fmt.Sprintf("the request failed (%T)", a.err)
	}
}

// post sends one event, once. A panic on what is in it is no answer: it would end the
// process, for all accounts.
func (s *Sender) post(ctx context.Context, e *store.Event) (a answer) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error().Str("account", logid.Short(e.AccountID)).Str("event", e.Kind).Str("panic", fmt.Sprintf("%T", r)).
				Bytes("stack", debug.Stack()).Msg("Posting an event has panicked")
			a = answer{err: errPanicked}
		}
	}()
	data := e.Data
	if data == nil {
		data = map[string]any{} // the receiver always gets an object
	}
	body, err := json.Marshal(envelope{
		ID: e.ID, AccountID: e.AccountID, Provider: provider, Event: e.Kind,
		TS: FormatTime(e.TS), Source: e.Source, Data: data,
	})
	if err != nil {
		return answer{err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return answer{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Bridge-Secret", s.secret)
	resp, err := s.client.Do(req)
	if err != nil {
		return answer{err: err}
	}
	defer resp.Body.Close()
	// The status decides. Of the body only the code matters, and a body that
	// breaks off has none.
	text, _ := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	a = answer{status: resp.StatusCode}
	if a.status == http.StatusGone || a.status == http.StatusUnprocessableEntity {
		var refusal struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(text, &refusal) == nil {
			a.code = refusal.Code
		}
	}
	return a
}
