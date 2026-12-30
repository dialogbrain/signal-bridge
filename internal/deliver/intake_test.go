package deliver

import (
	"context"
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
