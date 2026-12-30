package deliver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

const patience = 20 * time.Second

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// waitFor fails the test when ch neither closes nor gets a value.
func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(patience):
		t.Fatalf("waited in vain for %s", what)
		panic("unreachable")
	}
}

// inBackground runs fn and returns a channel closed when it has returned.
func inBackground(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}

// fakeClock lets every pause pass at once and records it, except the pause of
// an account with nothing to do, which ends when the test calls look.
type fakeClock struct {
	mu     sync.Mutex
	time   time.Time
	pauses []time.Duration
	idle   chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{time: time.Unix(1735689600, 0), idle: make(chan time.Time)}
}

func (c *fakeClock) clock() clock { return clock{now: c.now, after: c.after} }

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.time
}

func (c *fakeClock) after(d time.Duration) <-chan time.Time {
	if d == lookAgain {
		return c.idle
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.time = c.time.Add(d)
	c.pauses = append(c.pauses, d)
	passed := make(chan time.Time, 1)
	passed <- c.time
	return passed
}

func (c *fakeClock) recorded() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.pauses)
}

// look waits until an account has nothing to do and makes it look again.
func (c *fakeClock) look(t *testing.T) {
	t.Helper()
	select {
	case c.idle <- time.Time{}:
	case <-time.After(patience):
		t.Fatal("the account never became idle")
	}
}

// testOutbox is the real store, except that a retry is due at once, or after
// the pauses in dueIn, and that the calls named in failures fail that many times
// first.
type testOutbox struct {
	*store.DB
	mu       sync.Mutex
	failures map[string]int
	dueIn    []time.Duration
	pruned   []string
	// next, if set, may change what Next returns.
	next func(e *store.Event)
	// parkAll, if set, replaces ParkAll.
	parkAll func(ctx context.Context) error
}

var errDatabase = errors.New("the database is away")

func (o *testOutbox) fail(call string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failures[call] == 0 {
		return nil
	}
	o.failures[call]--
	return errDatabase
}

func (o *testOutbox) Append(ctx context.Context, e store.Event) (int64, error) {
	if err := o.fail("Append"); err != nil {
		return 0, err
	}
	return o.DB.Append(ctx, e)
}

func (o *testOutbox) ByAccount(ctx context.Context, accountID string) (*store.Binding, error) {
	if err := o.fail("ByAccount"); err != nil {
		return nil, err
	}
	return o.DB.ByAccount(ctx, accountID)
}

func (o *testOutbox) Next(ctx context.Context, accountID string) (*store.Event, time.Duration, error) {
	if err := o.fail("Next"); err != nil {
		return nil, 0, err
	}
	e, _, err := o.DB.Next(ctx, accountID)
	o.mu.Lock()
	defer o.mu.Unlock()
	var dueIn time.Duration
	if e != nil && len(o.dueIn) > 0 {
		dueIn, o.dueIn = o.dueIn[0], o.dueIn[1:]
	}
	if e != nil && o.next != nil {
		o.next(e)
	}
	return e, dueIn, err
}

func (o *testOutbox) Done(ctx context.Context, id int64) error {
	if err := o.fail("Done"); err != nil {
		return err
	}
	return o.DB.Done(ctx, id)
}

func (o *testOutbox) Retry(ctx context.Context, id int64, errText string) error {
	if err := o.fail("Retry"); err != nil {
		return err
	}
	return o.DB.Retry(ctx, id, errText)
}

func (o *testOutbox) Park(ctx context.Context, id int64, errText string) error {
	if err := o.fail("Park"); err != nil {
		return err
	}
	return o.DB.Park(ctx, id, errText)
}

func (o *testOutbox) ParkAll(ctx context.Context, accountID, reason string) (int64, error) {
	if err := o.fail("ParkAll"); err != nil {
		return 0, err
	}
	if o.parkAll != nil {
		return 0, o.parkAll(ctx)
	}
	return o.DB.ParkAll(ctx, accountID, reason)
}

func (o *testOutbox) PruneParked(ctx context.Context, reason string, olderThan time.Duration) (int64, error) {
	o.mu.Lock()
	o.pruned = append(o.pruned, reason+" "+olderThan.String())
	o.mu.Unlock()
	return o.DB.PruneParked(ctx, reason, olderThan)
}

// request is what the receiver got.
type request struct {
	envelope
	path   string
	header http.Header
	body   string
}

// receiver is the server events are posted to. answer may block.
type receiver struct {
	*httptest.Server
	got chan request

	mu     sync.Mutex
	answer func(request) (status int, body string)
}

// respond sets what the requests from now on are answered.
func (r *receiver) respond(answer func(request) (status int, body string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.answer = answer
}

func newReceiver(t *testing.T) *receiver {
	r := &receiver{
		got:    make(chan request, 1000),
		answer: func(request) (int, string) { return http.StatusOK, "" },
	}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, in *http.Request) {
		body, _ := io.ReadAll(in.Body)
		req := request{path: in.URL.Path, header: in.Header, body: string(body)}
		if err := json.Unmarshal(body, &req.envelope); err != nil {
			t.Errorf("body %q: %v", body, err)
		}
		r.got <- req
		r.mu.Lock()
		respond := r.answer
		r.mu.Unlock()
		status, answer := respond(req)
		if status/100 == 3 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(r.Close)
	return r
}

// answers gives the statuses in turn and 200 after the last.
func answers(statuses ...int) func(request) (int, string) {
	var mu sync.Mutex
	return func(request) (int, string) {
		mu.Lock()
		defer mu.Unlock()
		if len(statuses) == 0 {
			return http.StatusOK, ""
		}
		status := statuses[0]
		statuses = statuses[1:]
		return status, ""
	}
}

// ids are the ids of the next n requests.
func (r *receiver) ids(t *testing.T, n int) []int64 {
	t.Helper()
	var out []int64
	for range n {
		out = append(out, waitFor(t, r.got, "a request").ID)
	}
	return out
}

func (r *receiver) nothingMore(t *testing.T) {
	t.Helper()
	select {
	case req := <-r.got:
		t.Errorf("unexpected request: %s", req.body)
	default:
	}
}

type fakeControl func(accountID string) (exists, known bool)

func (f fakeControl) Exists(_ context.Context, accountID string) (exists, known bool) {
	return f(accountID)
}

// logBuffer collects the log of several goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// rig is a sender over a real database and a receiver of its own.
type rig struct {
	*Sender
	db       *testOutbox
	receiver *receiver
	clock    *fakeClock
	logs     *logBuffer
	// control answers for the control server; by default nothing is known.
	control fakeControl
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{
		db:       &testOutbox{DB: store.TestDB(t), failures: map[string]int{}},
		receiver: newReceiver(t),
		clock:    newFakeClock(),
		logs:     &logBuffer{},
		control:  func(string) (bool, bool) { return false, false },
	}
	ask := fakeControl(func(accountID string) (bool, bool) { return r.control(accountID) })
	r.Sender = New(r.db, ask, r.receiver.URL, "the-secret", zerolog.New(r.logs))
	r.Sender.clock = r.clock.clock()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		if err := r.StopAll(ctx); err != nil {
			t.Errorf("StopAll: %v", err)
		}
	})
	return r
}

func (r *rig) bind(t *testing.T, account string) {
	t.Helper()
	must(t, r.db.Bind(context.Background(), store.Binding{AccountID: account, ACI: uuid.New(), DeviceID: 2}))
}

func (r *rig) confirmed(t *testing.T, account string) {
	t.Helper()
	r.bind(t, account)
	must(t, r.db.Confirm(context.Background(), account))
}

// add stores one event per key and returns their ids.
func (r *rig) add(t *testing.T, account string, keys ...string) []int64 {
	t.Helper()
	var ids []int64
	for _, key := range keys {
		id, err := r.db.DB.Append(context.Background(), store.Event{
			AccountID: account, DedupKey: key, Kind: "message", Data: map[string]any{"text": "private words"},
		})
		must(t, err)
		ids = append(ids, id)
	}
	return ids
}

func (r *rig) wantCounts(t *testing.T, account string, pending, parked int64) {
	t.Helper()
	gotPending, gotParked, oldest, err := r.db.Counts(context.Background(), account)
	must(t, err)
	if gotPending != pending || gotParked != parked || (oldest != nil) != (pending > 0) {
		t.Errorf("pending, parked, oldest = %d, %d, %v, want %d, %d", gotPending, gotParked, oldest, pending, parked)
	}
}

// running is the account's goroutine.
func (r *rig) running(t *testing.T, account string) *worker {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.workers[account]
	if w == nil {
		t.Fatalf("nothing runs for %s", account)
	}
	return w
}

func wantIDs(t *testing.T, got, want []int64) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("posted ids = %v, want %v", got, want)
	}
}
