package deliver

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// intakeRig is an Intake over a real database. woken and stuck get the account
// of each call.
type intakeRig struct {
	*Intake
	db           *testOutbox
	clock        *fakeClock
	logs         *logBuffer
	woken, stuck chan string
}

func newIntakeRig(t *testing.T) *intakeRig {
	t.Helper()
	r := &intakeRig{
		db:    &testOutbox{DB: store.TestDB(t), failures: map[string]int{}},
		clock: newFakeClock(),
		logs:  &logBuffer{},
		woken: make(chan string, 10),
		stuck: make(chan string, 10),
	}
	r.Intake = NewIntake(r.db,
		func(accountID string) { r.woken <- accountID },
		func(accountID string) { r.stuck <- accountID },
		zerolog.New(r.logs))
	r.Intake.clock = r.clock.clock()
	return r
}

func (r *intakeRig) wantPending(t *testing.T, want int64) {
	t.Helper()
	pending, _, _, err := r.db.Counts(context.Background(), "a")
	must(t, err)
	if pending != want {
		t.Errorf("%d rows, want %d", pending, want)
	}
}

func (r *intakeRig) wantNotStuck(t *testing.T) {
	t.Helper()
	select {
	case <-r.stuck:
		t.Error("onStuck was called")
	case <-time.After(20 * time.Millisecond):
	}
}

var incoming = store.Event{
	AccountID: "a", Kind: "message", DedupKey: "k", Data: map[string]any{"text": "private words"},
}

func TestAcceptBlocksUntilWritten(t *testing.T) {
	r := newIntakeRig(t)
	r.db.failures["Append"] = 2
	if !r.Accept(context.Background(), incoming) {
		t.Fatal("Accept = false")
	}
	r.wantPending(t, 1)
	if got := waitFor(t, r.woken, "the sender to be woken"); got != "a" {
		t.Errorf("woke %q", got)
	}
	want := []time.Duration{200 * time.Millisecond, 400 * time.Millisecond}
	if got := r.clock.recorded(); !slices.Equal(got, want) {
		t.Errorf("pauses = %v, want %v", got, want)
	}
	r.wantNotStuck(t)
}

func TestAcceptGivesUpAndAsksToReconnect(t *testing.T) {
	r := newIntakeRig(t)
	r.db.failures["Append"] = 1000
	start := r.clock.now()
	accepted := make(chan struct{})
	calls := make(chan string, 10)
	// Reconnecting waits for the handler that calls Accept to return.
	r.onStuck = func(accountID string) {
		<-accepted
		calls <- accountID
	}
	waitFor(t, inBackground(func() {
		if r.Accept(context.Background(), incoming) {
			t.Error("Accept = true")
		}
	}), "Accept to give up")
	close(accepted)
	if got := waitFor(t, calls, "onStuck"); got != "a" {
		t.Errorf("onStuck(%q)", got)
	}
	select {
	case <-calls:
		t.Error("onStuck was called twice")
	case <-time.After(20 * time.Millisecond):
	}
	if waited := r.clock.now().Sub(start); waited != time.Minute {
		t.Errorf("gave up after %v, want 1m", waited)
	}
	pauses := r.clock.recorded()
	if longest := slices.Max(pauses); longest != 5*time.Second {
		t.Errorf("longest pause = %v, want 5s", longest)
	}
	r.wantPending(t, 0)
	if len(r.woken) != 0 {
		t.Error("the sender was woken for nothing")
	}
	if logs := r.logs.String(); strings.Contains(logs, "private") {
		t.Errorf("the log has data in it: %s", logs)
	}
}

// A write that hangs must leave time for another on a new connection.
func TestAcceptLimitsEachAttempt(t *testing.T) {
	var limits []time.Duration
	r := newIntakeRig(t)
	r.Intake.out = appendFunc(func(ctx context.Context) error {
		deadline, _ := ctx.Deadline()
		limits = append(limits, time.Until(deadline))
		return errDatabase
	})
	r.Accept(context.Background(), incoming)
	if first := limits[0]; first <= 5*time.Second || first > 10*time.Second {
		t.Errorf("the first attempt may take %v, want 10s", first)
	}
	if longest := slices.Max(limits); longest > 10*time.Second {
		t.Errorf("an attempt may take %v, want at most 10s", longest)
	}
	if last := limits[len(limits)-1]; last > 4*time.Second {
		t.Errorf("the last attempt may take %v, want what is left of the minute", last)
	}
}

type appendFunc func(ctx context.Context) error

func (f appendFunc) Append(ctx context.Context, _ store.Event) (int64, error) { return 0, f(ctx) }

// One event that cannot be stored as it is must not stop its account: Signal
// would send it again after every reconnect.
func TestAcceptStoresWhatCannotBeStored(t *testing.T) {
	random := make([]byte, 6000)
	_, _ = rand.Read(random)
	deep := any("bottom")
	for range 10_500 {
		deep = []any{deep}
	}
	const whole, lost = `{"text":"private words"}`, `{"data_incomplete":true}`
	for name, c := range map[string]struct {
		key  string
		data map[string]any
		want string
	}{
		"NUL in the key":          {"a\x00b", incoming.Data, whole},
		"key that is not UTF-8":   {"a\xffb", incoming.Data, whole},
		"long incompressible key": {base64.StdEncoding.EncodeToString(random), incoming.Data, whole},
		"NaN":                     {"k", map[string]any{"text": "private words", "n": math.NaN()}, `{"data_incomplete":true,"n":null,"text":"private words"}`},
		"a channel, further down": {"k", map[string]any{"list": []any{1, map[string]any{"c": make(chan int), "x": "y"}}}, `{"data_incomplete":true,"list":[1,{"c":null,"x":"y"}]}`},
		"nested too deep to read": {"k", map[string]any{"deep": deep}, ""},
		"number Postgres refuses": {"k", map[string]any{"n": json.Number("1e999999")}, lost},
		"text Postgres refuses":   {"k", map[string]any{"t": json.RawMessage(`"\ud800"`)}, lost},
		"both at once":            {"a\x00b", map[string]any{"n": json.Number("1e999999"), "c": make(chan int)}, lost},
		"more than can be stored": {"k", map[string]any{"text": strings.Repeat("x", 17<<20)}, lost},
		"text that is not UTF-8":  {"k", map[string]any{"t": "a\xff\x00"}, "{\"t\":\"a\ufffd\ufffd\"}"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.confirmed(t, "a")
			clock := newFakeClock()
			in := NewIntake(r.db, r.Wake, func(string) { t.Error("onStuck was called") }, zerolog.New(r.logs))
			in.clock = clock.clock()
			bad := store.Event{AccountID: "a", Kind: "message", DedupKey: c.key, Data: c.data}
			next := incoming
			next.DedupKey = "next"
			for _, e := range []store.Event{bad, bad, next} {
				if !in.Accept(context.Background(), e) {
					t.Fatal("Accept = false")
				}
			}
			if pauses := clock.recorded(); len(pauses) != 0 {
				t.Errorf("it was taken for an outage: pauses %v", pauses)
			}
			r.wantCounts(t, "a", 2, 0)

			r.Start("a")
			got := waitFor(t, r.receiver.got, "the event")
			var body struct{ Data json.RawMessage }
			must(t, json.Unmarshal([]byte(got.body), &body))
			if c.want != "" && string(body.Data) != c.want {
				t.Errorf("data = %.200s\nwant %s", body.Data, c.want)
			}
			incomplete := c.want == "" || strings.Contains(c.want, "data_incomplete")
			if flag, _ := got.Data["data_incomplete"].(bool); got.Event != "message" || flag != incomplete {
				t.Errorf("event %q, data_incomplete = %v, want %v", got.Event, flag, incomplete)
			}
			waitFor(t, r.receiver.got, "the next event")
			logs := r.logs.String()
			if incomplete != strings.Contains(logs, `{"level":"error","event":"message","message":`) {
				t.Errorf("log = %s", logs)
			}
			if strings.Contains(logs, "private") {
				t.Errorf("the log has data in it: %s", logs)
			}
		})
	}
}

// Losing the data is for an event that is refused, not for one that meets an
// outage on the way: after a pause everything is tried again as it came.
func TestAcceptStartsAgainFromTheOriginal(t *testing.T) {
	original := map[string]any{"text": "private words", "n": math.NaN()}
	const whole, cleaned, emptied = "whole", "cleaned", "emptied"
	for name, c := range map[string]struct {
		fails []error
		want  []string
	}{
		"emptied, then an outage":        {[]error{store.ErrRefused, errDatabase}, []string{whole, emptied, whole}},
		"emptied and refused too":        {[]error{store.ErrRefused, store.ErrRefused}, []string{whole, emptied, whole}},
		"cleaned, then an outage":        {[]error{store.ErrNotEncodable, errDatabase}, []string{whole, cleaned, whole}},
		"cleaned, emptied, then refused": {[]error{store.ErrNotEncodable, store.ErrRefused, store.ErrRefused}, []string{whole, cleaned, emptied, whole}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newIntakeRig(t)
			var got []string
			r.Intake.out = appendEvent(func(e store.Event) error {
				_, text := e.Data["text"]
				_, flagged := e.Data["data_incomplete"]
				switch {
				case text && !flagged:
					got = append(got, whole)
				case text:
					got = append(got, cleaned)
				default:
					got = append(got, emptied)
				}
				if len(got) <= len(c.fails) {
					return c.fails[len(got)-1]
				}
				return nil
			})
			e := incoming
			e.Data = original
			if !r.Accept(context.Background(), e) {
				t.Fatal("Accept = false")
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("tried %v, want %v", got, c.want)
			}
			if pauses := r.clock.recorded(); len(pauses) != 1 {
				t.Errorf("pauses = %v, want one", pauses)
			}
		})
	}
}

type appendEvent func(e store.Event) error

func (f appendEvent) Append(_ context.Context, e store.Event) (int64, error) { return 0, f(e) }

func TestAcceptEndsWithItsContext(t *testing.T) {
	r := newIntakeRig(t)
	r.db.failures["Append"] = 1000
	ctx, cancel := context.WithCancel(context.Background())
	r.Intake.clock.after = func(time.Duration) <-chan time.Time {
		cancel()
		return nil
	}
	waitFor(t, inBackground(func() {
		if r.Accept(ctx, incoming) {
			t.Error("Accept = true")
		}
	}), "Accept to return")
	r.wantNotStuck(t)
}

// An event without a dedup key is a mistake in our code. It is not lost for it.
func TestAcceptWithoutADedupKey(t *testing.T) {
	r := newIntakeRig(t)
	e := incoming
	e.DedupKey = ""
	r.db.failures["Append"] = 1
	for range 2 {
		if !r.Accept(context.Background(), e) {
			t.Fatal("Accept = false")
		}
	}
	r.wantPending(t, 2)
	logs := r.logs.String()
	if n := strings.Count(logs, `"level":"error"`); n != 2 {
		t.Errorf("%d error lines, want 2: %s", n, logs)
	}
	if !strings.Contains(logs, `"event":"message"`) || strings.Contains(logs, "private") {
		t.Errorf("log = %s", logs)
	}
}

// The process died after the write and before Signal was told: Signal sends the
// event again.
func TestRepeatAfterKill(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	unused := func(string) { t.Error("onStuck was called") }
	if !NewIntake(r.db, r.Wake, unused, zerolog.Nop()).Accept(context.Background(), incoming) {
		t.Fatal("Accept = false")
	}
	in := NewIntake(r.db, r.Wake, unused, zerolog.Nop())
	r.Start("a")
	for range 2 { // before or after the delivery, and certainly after it
		if !in.Accept(context.Background(), incoming) {
			t.Fatal("Accept of the repeat = false")
		}
		r.clock.look(t)
	}
	r.receiver.ids(t, 1)
	r.clock.look(t)
	r.receiver.nothingMore(t)
}
