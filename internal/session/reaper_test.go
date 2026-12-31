package session

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// reapOnce runs the reaper for one round.
func (r *rig) reapOnce(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		r.RunReaper(ctx)
	}()
	send(t, r.reapNow, time.Time{}, "the reaper")
	waitUntil(t, "the round is over", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return slices.Contains(r.calls, "prune")
	})
	cancel()
	waitFor(t, ended, "the end of the reaper")
}

// goneExcept answers for a control server that has only the given accounts.
func goneExcept(accounts ...string) func(string) (bool, bool) {
	return func(account string) (bool, bool) { return slices.Contains(accounts, account), true }
}

func TestReapsOnlyExplicitlyGone(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	accounts := []string{"exists", "gone", "new", "pairing", "suspended", "unknown"}
	for _, account := range accounts {
		r.linked(t, account)
		r.connect(t, account)
		r.add(t, account, "1")
	}
	gone := r.boundTo(t, "gone").ACI
	must(t, r.Suspend("suspended", ""))
	store.TestExec(t, r.db, `UPDATE bindings SET paired_at = $1 WHERE account_id = 'new'`, r.now().Add(-5*time.Minute))
	r.set(func(h *hooks) {
		h.pairing = isPairing("pairing", signal.StatePending)
		h.control = func(account string) (bool, bool) { return account == "exists", account != "unknown" }
		h.unlink = func() error {
			r.wantLive(t, "gone", 0)
			return nil
		}
	})
	r.takeCalls()
	r.reapOnce(t)
	r.wantUnlinked(t, signal.Creds{ACI: gone, DeviceID: 2, Password: "gone"})
	r.wantPassword(t, gone, "")
	r.wantCalls(t, "stop gone", "prune")
	r.wantCounts(t, "gone", 0, 1)
	if n, err := r.db.PruneParked(ctx, "account_gone", 0); err != nil || n != 1 {
		t.Errorf("%d events parked as account_gone, %v, want 1", n, err)
	}
	for _, account := range accounts {
		if b := r.boundTo(t, account); (b == nil) != (account == "gone") {
			t.Errorf("binding of %s = %+v", account, b)
		}
		if account != "gone" && account != "suspended" {
			r.wantLive(t, account, 1)
			r.wantCounts(t, account, 1, 0)
		}
	}
	r.wantLive(t, "gone", 0)

	// The grace is over, and still nobody has said that the account is wanted.
	r.pass(25 * time.Minute)
	r.reapOnce(t)
	if r.boundTo(t, "new") != nil {
		t.Error("an account that is gone stays after the grace")
	}
}

func (r *rig) leftOf(t *testing.T, account string) (events, chats int) {
	t.Helper()
	return store.TestCount(t, r.db, `SELECT count(*) FROM outbox WHERE account_id = $1`, account),
		store.TestCount(t, r.db, `SELECT count(*) FROM chats WHERE account_id = $1`, account)
}

// What messages have said does not stay when their account is removed. The events that waited
// are kept for a week: see deliver.Sender.Prune.
func TestNothingStaysOfARemovedAccount(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	accounts := []string{"exists", "gone", "gone without a link", "exists without a link", "nobody knows"}
	for _, account := range accounts {
		must(t, r.db.Park(ctx, r.add(t, account, "refused"), "422"))
		must(t, r.db.Note(ctx, account, peerChat, 0, 1, 1))
	}
	r.linked(t, "exists")
	r.linked(t, "gone")
	r.add(t, "gone", "waits")
	r.set(func(h *hooks) {
		h.control = func(account string) (bool, bool) {
			return account == "exists" || account == "exists without a link", account != "nobody knows"
		}
	})
	r.takeCalls()
	r.reapOnce(t)
	for account, want := range map[string][2]int{
		"exists": {1, 1}, "gone": {1, 0}, "gone without a link": {0, 0}, "exists without a link": {1, 1}, "nobody knows": {1, 1},
	} {
		if events, chats := r.leftOf(t, account); events != want[0] || chats != want[1] {
			t.Errorf("%s: %d events and %d chats are left, want %v", account, events, chats, want)
		}
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM outbox WHERE account_id = 'gone' AND dedup_key = 'waits' AND park_reason = 'account_gone'`); n != 1 {
		t.Error("the event that waited is not kept for the week")
	}
	if calls := r.takeCalls(); slices.Contains(calls, "release exists without a link") {
		t.Errorf("calls = %q: nothing of it waits", calls)
	}
}

func TestReaperTriesToUnlinkForADay(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	r.connect(t, "a")
	r.set(func(h *hooks) {
		h.control = goneExcept()
		h.unlink = func() error { return errNoAnswer }
	})
	r.reapOnce(t)
	r.wantPassword(t, aci, "a")
	r.wantLive(t, "a", 0)
	r.takeCalls()
	r.pass(24*time.Hour - time.Second)
	r.reapOnce(t)
	if r.boundTo(t, "a") == nil {
		t.Fatal("given up too early")
	}
	r.takeCalls()
	r.pass(time.Second)
	r.reapOnce(t)
	if r.boundTo(t, "a") != nil {
		t.Error("the Signal account stays taken")
	}
	r.wantPassword(t, aci, "")
}

func TestReaperKeepsWhatItCannotStop(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	r.connect(t, "a")
	release := make(chan struct{})
	r.set(func(h *hooks) {
		h.control = goneExcept()
		h.stop = func(*fakeClient) error {
			<-release
			return nil
		}
	})
	go func() { r.stopOver <- time.Time{} }()
	r.reapOnce(t)
	r.wantUnlinked(t)
	r.wantPassword(t, aci, "a")
	close(release)
	r.takeCalls()
	r.reapOnce(t)
	if r.boundTo(t, "a") != nil {
		t.Error("not removed once the client has stopped")
	}
}

// The control server had only lost sight of the account for a while.
func TestReaperBringsBackAnAccountThatExists(t *testing.T) {
	for name, abort := range map[string]func(t *testing.T, r *rig) (repair func()){
		"not unlinked": func(_ *testing.T, r *rig) func() {
			r.set(func(h *hooks) { h.unlink = func() error { return errNoAnswer } })
			return func() {}
		},
		"keys not deleted": func(t *testing.T, r *rig) func() {
			return r.failOn(t, "DELETE", "signalmeow_device")
		},
		"client not stopped": func(_ *testing.T, r *rig) func() {
			release := make(chan struct{})
			r.set(func(h *hooks) {
				h.stop = func(*fakeClient) error {
					<-release
					return nil
				}
			})
			go func() { r.stopOver <- time.Time{} }()
			return func() { close(release) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.linked(t, "a")
			r.connect(t, "a")
			repair := abort(t, r)
			r.set(func(h *hooks) { h.control = goneExcept() })
			r.reapOnce(t)
			if _, ok := r.Get("a"); ok {
				t.Fatal("the client still runs")
			}
			repair()
			r.set(func(h *hooks) { h.control = goneExcept("a") })
			r.takeCalls()
			r.reapOnce(t)
			r.next(t, "a")
		})
	}
}

func TestReaperLeavesADisconnectedAccountAlone(t *testing.T) {
	r := newRig(t)
	r.linked(t, "disconnected")
	r.connect(t, "disconnected")
	must(t, r.Disconnect("disconnected"))
	r.takeCalls()
	r.reapOnce(t)
	r.idle(t, "disconnected")
	r.noneConnected(t)
}

func TestReaperLeavesAPauseAlone(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.failing(t, "a")
	r.set(func(h *hooks) { h.connect = up })
	r.reapOnce(t)
	time.Sleep(20 * time.Millisecond)
	r.noneConnected(t)
}

func TestDayOfUnlinkingBelongsToOnePairing(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	r.set(func(h *hooks) {
		h.control = goneExcept()
		h.unlink = func() error { return errNoAnswer }
	})
	r.reapOnce(t)
	r.pass(25 * time.Hour)
	r.link(t, "a", aci, 3, "new")
	r.takeCalls()
	r.reapOnce(t)
	r.wantPassword(t, aci, "new")
}

func TestReaperSettlesEventsWithoutABinding(t *testing.T) {
	r := newRig(t)
	for _, account := range []string{"exists", "gone", "suspended", "unknown"} {
		r.add(t, account, "1")
	}
	must(t, r.Suspend("suspended", ""))
	r.set(func(h *hooks) {
		h.control = func(account string) (bool, bool) { return account == "exists", account != "unknown" }
	})
	r.reapOnce(t)
	r.wantCalls(t, "release exists", "stop gone", "prune")
	r.wantCounts(t, "exists", 1, 0)
	r.wantCounts(t, "gone", 0, 1)
	r.wantCounts(t, "suspended", 1, 0)
	r.wantCounts(t, "unknown", 1, 0)
}

func TestReaperRunsEvery10Minutes(t *testing.T) {
	if reapEvery != 10*time.Minute || reapGrace != 30*time.Minute {
		t.Errorf("every %v with a grace of %v, want 10m and 30m", reapEvery, reapGrace)
	}
}
