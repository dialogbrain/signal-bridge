package deliver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

func TestEnvelope(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	id, err := r.db.DB.Append(context.Background(), store.Event{
		AccountID: "a", Kind: "message", DedupKey: "k", Source: "history",
		TS:   time.Date(2025, 1, 2, 5, 4, 5, 60_700_000, time.FixedZone("", 2*3600)),
		Data: map[string]any{"ms": int64(1<<53 + 1)},
	})
	must(t, err)
	r.Start("a")
	got := waitFor(t, r.receiver.got, "the event")
	want := fmt.Sprintf(`{"id":%d,"account_id":"a","provider":"signal-bridge","event":"message",`+
		`"ts":"2025-01-02T03:04:05.060Z","source":"history","data":{"ms":9007199254740993}}`, id)
	if got.body != want {
		t.Errorf("body = %s\nwant   %s", got.body, want)
	}
	if secret := got.header.Get("X-Bridge-Secret"); secret != "the-secret" {
		t.Errorf("X-Bridge-Secret = %q", secret)
	}
	if kind := got.header.Get("Content-Type"); kind != "application/json" {
		t.Errorf("Content-Type = %q", kind)
	}
}

func TestEnvelopeWithoutDataHasAnObject(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	_, err := r.db.DB.Append(context.Background(), store.Event{AccountID: "a", Kind: "logged_out", DedupKey: "k"})
	must(t, err)
	r.Start("a")
	if got := waitFor(t, r.receiver.got, "the event"); !strings.HasSuffix(got.body, `"data":{}}`) {
		t.Errorf("body = %s, want an empty object as data", got.body)
	}
}

// RFC 3339 has four digits for the year, and a time comes from a sender's phone.
func TestEnvelopeTimeIsAlwaysRFC3339(t *testing.T) {
	for want, ts := range map[string]time.Time{
		"0001-01-01T00:00:00.000Z": {},
		"9999-12-31T23:59:59.999Z": time.Date(60000, 1, 1, 0, 0, 0, 0, time.UTC),
		"0000-01-01T00:00:00.000Z": time.Date(-5, 1, 1, 0, 0, 0, 0, time.UTC),
	} {
		if got := envelopeTime(ts); got != want {
			t.Errorf("envelopeTime(%v) = %s, want %s", ts, got, want)
		}
	}
}

func TestOrderHeldWhileFirstFails(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	ids := r.add(t, "a", "1", "2", "3")
	r.receiver.respond(answers(503, 503))
	r.Start("a")
	wantIDs(t, r.receiver.ids(t, 5), []int64{ids[0], ids[0], ids[0], ids[1], ids[2]})
	r.clock.look(t)
	r.wantCounts(t, "a", 0, 0)
}

func TestNothingIsPostedBeforeItIsDue(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	ids := r.add(t, "a", "1")
	r.db.dueIn = []time.Duration{5 * time.Second, 2 * time.Minute}
	pending := 2 // pauses before the event is due
	pause := r.Sender.clock.after
	r.Sender.clock.after = func(d time.Duration) <-chan time.Time {
		// Later pauses come after the request, which the test may not have read yet.
		if pending > 0 {
			pending--
			if pending == 0 && d != lookAgain {
				t.Errorf("a pause of %v, want at most a minute", d)
			}
			r.receiver.nothingMore(t)
		}
		return pause(d)
	}
	r.Start("a")
	// The second pause is cut to a minute: only such a pause is ended by look.
	r.clock.look(t)
	wantIDs(t, r.receiver.ids(t, 1), ids)
	if got, want := r.clock.recorded(), []time.Duration{5 * time.Second}; !slices.Equal(got, want) {
		t.Errorf("pauses before that minute = %v, want %v", got, want)
	}
}

func TestOneAccountDoesNotWaitForAnother(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "slow")
	r.confirmed(t, "b")
	r.add(t, "slow", "1")
	ids := r.add(t, "b", "1", "2", "3")
	release := make(chan struct{})
	defer close(release)
	r.receiver.respond(func(req request) (int, string) {
		if req.AccountID == "slow" {
			<-release
		}
		return 200, ""
	})
	r.Start("slow")
	waitFor(t, r.receiver.got, "the slow account's request")
	r.Start("b")
	wantIDs(t, r.receiver.ids(t, 3), ids)
}

func TestAtMost32RequestsAtOnce(t *testing.T) {
	r := newRig(t)
	const accounts = 40
	var now, most atomic.Int32
	release := make(chan struct{})
	r.receiver.respond(func(request) (int, string) {
		n := now.Add(1)
		defer now.Add(-1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		<-release
		return 200, ""
	})
	for i := range accounts {
		account := fmt.Sprint("account ", i)
		r.confirmed(t, account)
		r.add(t, account, "k")
		r.Start(account)
	}
	r.receiver.ids(t, 32)
	time.Sleep(100 * time.Millisecond) // for a 33rd to come, if it can
	r.receiver.nothingMore(t)
	close(release)
	r.receiver.ids(t, accounts-32)
	if got := most.Load(); got != 32 {
		t.Errorf("%d requests at once, want 32", got)
	}
}

func TestNon2xxIsNeverDelivered(t *testing.T) {
	long := `{"x":"` + strings.Repeat("x", 5000) + `","code":"unprocessable_event"}`
	for name, c := range map[string]struct {
		status int
		body   string
	}{
		"301":                       {301, ""},
		"307":                       {307, ""},
		"400":                       {400, ""},
		"400 with the code":         {400, `{"code":"unprocessable_event"}`},
		"401":                       {401, ""},
		"404":                       {404, ""},
		"409":                       {409, ""},
		"422 without a body":        {422, ""},
		"422 with another code":     {422, `{"code":"account_gone"}`},
		"422 of a framework":        {422, `{"detail":[{"msg":"unprocessable_event"}]}`},
		"422 with a long body":      {422, long},
		"410 without a body":        {410, ""},
		"410 with another code":     {410, `{"code":"unprocessable_event"}`},
		"500":                       {500, "private answer"},
		"503 with the code of gone": {503, `{"code":"account_gone"}`},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.control = func(string) (bool, bool) {
				t.Error("the control server was asked")
				return true, true
			}
			r.confirmed(t, "a")
			ids := r.add(t, "a", "1", "2")
			var requests atomic.Int32
			r.receiver.respond(func(req request) (int, string) {
				if req.path != "/" {
					t.Errorf("posted to %s: the redirect was followed", req.path)
				}
				if requests.Add(1) == 1 {
					return c.status, c.body
				}
				return 200, ""
			})
			r.Start("a")
			wantIDs(t, r.receiver.ids(t, 3), []int64{ids[0], ids[0], ids[1]})
			r.clock.look(t)
			r.wantCounts(t, "a", 0, 0)
			if logs := r.logs.String(); strings.Contains(logs, "private") {
				t.Errorf("the log has data in it: %s", logs)
			}
		})
	}
}

func TestNoAnswerIsNotDelivered(t *testing.T) {
	r := newRig(t)
	if r.requestTimeout != 30*time.Second {
		t.Errorf("request timeout = %v, want 30s", r.requestTimeout)
	}
	r.requestTimeout = 100 * time.Millisecond
	r.confirmed(t, "a")
	ids := r.add(t, "a", "1")
	release := make(chan struct{})
	defer close(release)
	var requests atomic.Int32
	r.receiver.respond(func(request) (int, string) {
		switch requests.Add(1) {
		case 1:
			<-release
		case 2:
			panic(http.ErrAbortHandler) // the connection is cut without an answer
		}
		return 200, ""
	})
	r.Start("a")
	wantIDs(t, r.receiver.ids(t, 3), []int64{ids[0], ids[0], ids[0]})
}

func TestUnprocessableIsParked(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "account-a")
	ids := r.add(t, "account-a", "1", "2")
	r.receiver.respond(func(req request) (int, string) {
		if req.ID == ids[0] {
			return 422, `{"code":"unprocessable_event","detail":"private answer"}`
		}
		return 200, ""
	})
	r.Start("account-a")
	wantIDs(t, r.receiver.ids(t, 2), ids)
	r.clock.look(t)
	r.wantCounts(t, "account-a", 0, 1)
	logs := r.logs.String()
	if !strings.Contains(logs, fmt.Sprintf(`"event_id":%d,"event":"message"`, ids[0])) {
		t.Errorf("the log does not name the event: %s", logs)
	}
	if strings.Contains(logs, "private") || strings.Contains(logs, "account-a") {
		t.Errorf("the log has data or a whole account id in it: %s", logs)
	}
}

func TestUnconfirmedAccountIsHeld(t *testing.T) {
	ctx := context.Background()
	for name, again := range map[string]func(*rig, *testing.T){
		"woken":             func(r *rig, _ *testing.T) { r.Wake("a") },
		"looking by itself": func(r *rig, t *testing.T) { r.clock.look(t) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			ids := r.add(t, "a", "1", "2")
			r.Start("a")
			r.clock.look(t) // no binding
			r.clock.look(t)
			r.bind(t, "a")
			r.clock.look(t) // bound, not confirmed
			r.clock.look(t)
			r.receiver.nothingMore(t)
			r.wantCounts(t, "a", 2, 0)
			must(t, r.db.Confirm(ctx, "a"))
			again(r, t)
			wantIDs(t, r.receiver.ids(t, 2), ids)
			if logs := r.logs.String(); logs != "" {
				t.Errorf("a held account was taken for a failure: %s", logs)
			}
		})
	}
}

// What came before an account lost its link is still delivered.
func TestReleasedAccountNeedsNoBinding(t *testing.T) {
	for name, started := range map[string]bool{"started": true, "not started": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			ids := r.add(t, "a", "1", "2")
			if started {
				r.Start("a")
				r.clock.look(t) // no binding
			}
			r.Release("a")
			wantIDs(t, r.receiver.ids(t, 2), ids)

			// One with a binding still has to be confirmed.
			r.clock.look(t)
			r.bind(t, "a")
			ids = r.add(t, "a", "3")
			r.clock.look(t)
			r.clock.look(t)
			r.receiver.nothingMore(t)
			must(t, r.db.Confirm(context.Background(), "a"))
			r.Wake("a")
			wantIDs(t, r.receiver.ids(t, 1), ids)
		})
	}
}

func TestReleaseEndsWithStop(t *testing.T) {
	r := newRig(t)
	r.Release("a")
	r.Stop("a")
	r.add(t, "a", "1")
	r.Start("a")
	r.clock.look(t)
	r.clock.look(t)
	r.receiver.nothingMore(t)
}

func TestLooksAgainWithinAMinute(t *testing.T) {
	if lookAgain > time.Minute {
		t.Errorf("an idle account looks again after %v, want at most a minute", lookAgain)
	}
}

func TestWakeSendsANewEventAtOnce(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	r.Wake("a") // nothing runs yet: no effect
	r.Start("a")
	r.clock.look(t)
	ids := r.add(t, "a", "1")
	r.Wake("a")
	wantIDs(t, r.receiver.ids(t, 1), ids)
}

func TestGoneAccountIsClosed(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	ids := r.add(t, "a", "1", "2", "3")
	r.receiver.respond(func(request) (int, string) { return 410, `{"code":"account_gone"}` })
	r.control = func(accountID string) (bool, bool) {
		if accountID != "a" {
			t.Errorf("asked about %q", accountID)
		}
		return false, true
	}
	r.Start("a")
	ended := r.running(t, "a").done
	wantIDs(t, r.receiver.ids(t, 1), ids[:1])
	waitFor(t, ended, "the account's goroutine to end")
	r.receiver.nothingMore(t)
	r.wantCounts(t, "a", 0, 3)

	// The rows go after 7 days, together with the delivered ones after a day.
	must(t, r.Prune(context.Background()))
	r.wantCounts(t, "a", 0, 3)
	if want := []string{"account_gone 168h0m0s"}; !slices.Equal(r.db.pruned, want) {
		t.Errorf("pruned %v, want %v", r.db.pruned, want)
	}
	n, err := r.db.DB.PruneParked(context.Background(), "account_gone", 0)
	must(t, err)
	if n != 3 {
		t.Errorf("%d rows are parked as account_gone, want 3", n)
	}

	// The account can be started again.
	r.receiver.respond(answers())
	ids = r.add(t, "a", "4")
	r.Start("a")
	wantIDs(t, r.receiver.ids(t, 1), ids)
}

// The account came back while its old goroutine is still busy parking: that must
// neither take the new events nor hold up the new goroutine or a Stop.
func TestAccountComesBackWhileItIsParked(t *testing.T) {
	for name, hang := range map[string]bool{"between two attempts": false, "during an attempt": true} {
		for _, then := range []string{"delivers", "stops"} {
			t.Run(name+" "+then, func(t *testing.T) {
				r := newRig(t)
				r.confirmed(t, "a")
				ids := r.add(t, "a", "1")
				r.receiver.respond(func(request) (int, string) { return 410, `{"code":"account_gone"}` })
				r.control = func(string) (bool, bool) { return false, true }
				parking := make(chan struct{}, 10)
				if hang {
					r.db.parkAll = func(ctx context.Context) error {
						parking <- struct{}{}
						<-ctx.Done()
						if !errors.Is(ctx.Err(), context.Canceled) {
							t.Errorf("the attempt ended with %v, want it cancelled", ctx.Err())
						}
						return ctx.Err()
					}
				} else {
					r.db.failures["ParkAll"] = 1
				}
				r.Sender.clock.after = func(d time.Duration) <-chan time.Time {
					if d == lookAgain {
						return r.clock.idle
					}
					parking <- struct{}{}
					return nil // the pause after a failure never ends
				}
				r.Start("a")
				waitFor(t, parking, "the events to be parked")
				waitFor(t, r.receiver.got, "the first request")

				r.receiver.respond(answers())
				ids = append(ids, r.add(t, "a", "2")...)
				r.Start("a")
				if then == "stops" {
					waitFor(t, inBackground(func() { r.Stop("a") }), "Stop")
					return
				}
				wantIDs(t, r.receiver.ids(t, 2), ids)
				r.clock.look(t)
				r.wantCounts(t, "a", 0, 0)
			})
		}
	}
}

func TestGoneButNotConfirmedIsTriedAgain(t *testing.T) {
	for name, answer := range map[string]struct{ exists, known bool }{
		"exists": {true, true}, "not known": {false, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.confirmed(t, "a")
			ids := r.add(t, "a", "1", "2")
			var requests atomic.Int32
			r.receiver.respond(func(request) (int, string) {
				if requests.Add(1) == 1 {
					return 410, `{"code":"account_gone"}`
				}
				return 200, ""
			})
			r.control = func(string) (bool, bool) { return answer.exists, answer.known }
			r.Start("a")
			wantIDs(t, r.receiver.ids(t, 3), []int64{ids[0], ids[0], ids[1]})
			r.clock.look(t)
			r.wantCounts(t, "a", 0, 0)
		})
	}
}

func TestRebindTakesEffectByItself(t *testing.T) {
	r := newRig(t)
	r.bind(t, "from")
	ids := r.add(t, "from", "1")
	r.Start("from")
	r.clock.look(t)
	r.Stop("from")
	must(t, r.db.Rebind(context.Background(), "from", "to"))
	r.Start("to")
	got := waitFor(t, r.receiver.got, "the event")
	if got.ID != ids[0] || got.AccountID != "to" {
		t.Errorf("posted %d for %q, want %d for to", got.ID, got.AccountID, ids[0])
	}
}

func TestDatabaseErrorsAreWaitedOut(t *testing.T) {
	const s = time.Second
	want := []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 30 * s, 30 * s}
	for call, c := range map[string]struct {
		first  int // the answer to the first request
		body   string
		posted []int // indexes of the events, in the order posted
		parked int64
	}{
		"ByAccount": {200, "", []int{0, 1}, 0},
		"Next":      {200, "", []int{0, 1}, 0},
		"Done":      {200, "", []int{0, 1}, 0}, // the first is not posted again
		"Retry":     {500, "", []int{0, 0, 1}, 0},
		"Park":      {422, `{"code":"unprocessable_event"}`, []int{0, 1}, 1},
		"ParkAll":   {410, `{"code":"account_gone"}`, []int{0}, 2},
	} {
		t.Run(call, func(t *testing.T) {
			r := newRig(t)
			r.control = func(string) (bool, bool) { return false, true }
			r.confirmed(t, "a")
			ids := r.add(t, "a", "1", "2")
			var requests atomic.Int32
			r.receiver.respond(func(request) (int, string) {
				if requests.Add(1) == 1 {
					return c.first, c.body
				}
				return 200, ""
			})
			r.db.failures[call] = len(want)
			r.Start("a")
			w := r.running(t, "a")
			var posted []int64
			for _, i := range c.posted {
				posted = append(posted, ids[i])
			}
			wantIDs(t, r.receiver.ids(t, len(posted)), posted)
			if call == "ParkAll" {
				waitFor(t, w.done, "the account's goroutine to end")
			} else {
				r.clock.look(t)
			}
			if got := r.clock.recorded(); !slices.Equal(got, want) {
				t.Errorf("pauses = %v, want %v", got, want)
			}
			r.receiver.nothingMore(t)
			r.wantCounts(t, "a", 0, c.parked)
		})
	}
}

func TestStartTwiceIsOneGoroutine(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	r.Start("a")
	first := r.running(t, "a")
	r.Start("a")
	if r.running(t, "a") != first {
		t.Error("the second Start replaced the goroutine")
	}
	r.clock.look(t)
	r.Stop("a")
	select {
	case r.clock.idle <- time.Time{}:
		t.Error("a goroutine still runs after Stop")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestStopWaitsForTheRunningRequest(t *testing.T) {
	for status, pending := range map[int]int64{200: 1, 500: 2} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			r := newRig(t)
			r.confirmed(t, "a")
			r.add(t, "a", "1", "2")
			release := make(chan struct{})
			r.receiver.respond(func(request) (int, string) {
				<-release
				return status, ""
			})
			r.Start("a")
			waitFor(t, r.receiver.got, "the request")
			w := r.running(t, "a")
			stopped := inBackground(func() { r.Stop("a") })
			<-w.ctx.Done()
			select {
			case <-stopped:
				t.Error("Stop returned while the request runs")
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			waitFor(t, stopped, "Stop")
			r.receiver.nothingMore(t)
			r.wantCounts(t, "a", pending, 0)
		})
	}
}

// Stop must not wait for a database that is away.
func TestStopEndsTheWaitForTheDatabase(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	r.add(t, "a", "1")
	r.db.failures["Done"] = 1
	paused := make(chan struct{})
	r.Sender.clock.after = func(time.Duration) <-chan time.Time {
		close(paused)
		return nil
	}
	r.Start("a")
	waitFor(t, paused, "the pause after the failed write")
	waitFor(t, inBackground(func() { r.Stop("a") }), "Stop")
	r.wantCounts(t, "a", 1, 0)
}

// A Start that comes while the account is being stopped is not lost, and the
// new goroutine posts nothing before the old one has finished.
func TestStartWhileStopping(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "a")
	ids := r.add(t, "a", "1", "2")
	release := make(chan struct{})
	var requests atomic.Int32
	r.receiver.respond(func(request) (int, string) {
		if requests.Add(1) == 1 {
			<-release
		}
		return 200, ""
	})
	r.Start("a")
	wantIDs(t, r.receiver.ids(t, 1), ids[:1])
	old := r.running(t, "a")
	stopped := inBackground(func() { r.Stop("a") })
	<-old.ctx.Done()
	r.Start("a")
	time.Sleep(50 * time.Millisecond) // for a second request to come, if it can
	r.receiver.nothingMore(t)
	close(release)
	waitFor(t, stopped, "Stop")
	wantIDs(t, r.receiver.ids(t, 1), ids[1:])
}

func TestStopAll(t *testing.T) {
	r := newRig(t)
	release := make(chan struct{})
	r.receiver.respond(func(request) (int, string) {
		<-release
		return 200, ""
	})
	for _, account := range []string{"a", "b"} {
		r.confirmed(t, account)
		r.add(t, account, "1", "2")
		r.Start(account)
	}
	r.receiver.ids(t, 2)
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.StopAll(ended); !errors.Is(err, context.Canceled) {
		t.Errorf("StopAll = %v, want context.Canceled: requests are running", err)
	}
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	must(t, r.StopAll(ctx))
	r.receiver.nothingMore(t)
	for _, account := range []string{"a", "b"} {
		r.wantCounts(t, account, 1, 0)
	}
}

func TestPostNow(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	typing := store.Event{AccountID: "a", Kind: "typing", TS: time.UnixMilli(0), Data: map[string]any{"on": true}}
	r.PostNow(ctx, typing) // no binding
	r.bind(t, "a")
	r.PostNow(ctx, typing) // not confirmed
	r.receiver.nothingMore(t)

	must(t, r.db.Confirm(ctx, "a"))
	r.receiver.respond(answers(500))
	r.PostNow(ctx, typing)
	got := waitFor(t, r.receiver.got, "the event")
	want := `{"account_id":"a","provider":"signal-bridge","event":"typing",` +
		`"ts":"1970-01-01T00:00:00.000Z","source":"","data":{"on":true}}`
	if got.body != want {
		t.Errorf("body = %s\nwant   %s", got.body, want)
	}
	r.receiver.nothingMore(t) // one attempt
	r.wantCounts(t, "a", 0, 0)
}

func TestPostNowGivesUp(t *testing.T) {
	r := newRig(t)
	if r.postNowTimeout != 5*time.Second {
		t.Errorf("timeout = %v, want 5s", r.postNowTimeout)
	}
	r.confirmed(t, "a")
	release := make(chan struct{})
	defer close(release)
	r.receiver.respond(func(request) (int, string) {
		<-release
		return 200, ""
	})
	r.postNowTimeout = 200 * time.Millisecond
	waitFor(t, inBackground(func() {
		r.PostNow(context.Background(), store.Event{AccountID: "a", Kind: "typing"})
	}), "PostNow to give up")
}

// An event that breaks something every time must not stop those after it.
func TestEventThatPanicsEveryTimeIsParked(t *testing.T) {
	r := newRig(t)
	r.confirmed(t, "account-a")
	ids := r.add(t, "account-a", "1", "2", "3")
	var tries atomic.Int32
	r.db.next = func(e *store.Event) {
		// The first is answered with an error in between: that is another reason.
		if e.ID == ids[0] && tries.Add(1) != 5 || e.ID == ids[1] {
			e.Data = map[string]any{"text": panicsAsJSON{}}
		}
	}
	r.receiver.respond(func(req request) (int, string) {
		if req.ID == ids[0] {
			return 500, ""
		}
		return 200, ""
	})
	r.Start("account-a")
	wantIDs(t, r.receiver.ids(t, 2), []int64{ids[0], ids[2]})
	r.clock.look(t)
	r.wantCounts(t, "account-a", 0, 2)
	if n := tries.Load(); n != 10 {
		t.Errorf("the first was tried %d times, want 4, an answer, and 5 in a row", n)
	}
	if n := store.TestCount(t, r.db.DB, `SELECT count(*) FROM outbox WHERE last_error = 'panic' AND parked_at IS NOT NULL`); n != 2 {
		t.Errorf("%d are parked because of a panic, want 2", n)
	}
}

type panicsAsJSON struct{}

func (panicsAsJSON) MarshalJSON() ([]byte, error) { panic("on the text of a stranger") }

// Events are posted by goroutines of their own: a panic would end the process, for
// all accounts.
func TestPanicOnAnEventIsNoAnswer(t *testing.T) {
	r := newRig(t)
	a := r.post(context.Background(), &store.Event{Kind: "message", Data: map[string]any{"text": panicsAsJSON{}}})
	if a.err == nil || a.delivered() {
		t.Errorf("answer = %+v, want an error", a)
	}
	if text := a.failure(); strings.Contains(text, "stranger") {
		t.Errorf("failure = %q, want nothing of the event", text)
	}
}
