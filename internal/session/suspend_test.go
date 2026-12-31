package session

import (
	"context"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/signal"
)

func TestSuspendSurvivesRestart(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	aci := r.linked(t, "a")
	r.connect(t, "a")
	r.takeCalls()
	must(t, r.Suspend("a", "unpaid"))
	r.wantLive(t, "a", 0)
	r.wantCalls(t) // what waits is still delivered
	r.wantPassword(t, aci, "a")
	wantErr(t, r.Connect("a"), ErrSuspended)
	must(t, r.Suspend("a", "unpaid"))

	r.restart(t)
	must(t, r.RestoreAll(ctx))
	r.idle(t, "a")
	r.noneConnected(t)
	if s := r.state(t, "a"); !s.Suspended || s.Connected {
		t.Errorf("state = %+v, want suspended", s)
	}
	must(t, r.Resume("a"))
	r.next(t, "a")
	if s := r.state(t, "a"); s.Suspended || !s.Connected {
		t.Errorf("state = %+v, want connected", s)
	}
}

// Until the link is made or refused the keys can still change.
func TestSuspendedDuringAScan(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	must(t, r.Suspend("a", ""))
	for state, atRest := range map[string]bool{signal.StateScanned: false, signal.StatePending: true, signal.StateFailed: true} {
		r.set(func(h *hooks) { h.pairing = isPairing("a", state) })
		if s := r.state(t, "a"); s.Connected == atRest {
			t.Errorf("during a pairing that is %s: %+v, want at rest: %v", state, s, atRest)
		}
	}
}

func TestSuspendedStateNeedsEmptyOutbox(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	r.linked(t, "a")
	must(t, r.Confirm("a"))
	r.connect(t, "a")
	first, second := r.add(t, "a", "1"), r.add(t, "a", "2")
	must(t, r.Suspend("a", ""))
	s := r.state(t, "a")
	if s.LastEventAt == nil {
		t.Fatal("no time of the last event")
	}
	s.LastEventAt = nil
	if want := (State{Suspended: true, Confirmed: true, PendingEvents: 2}); s != want {
		t.Errorf("state = %+v, want %+v", s, want)
	}
	must(t, r.db.Done(ctx, first))
	must(t, r.db.Park(ctx, second, ""))
	s = r.state(t, "a")
	s.LastEventAt = nil
	if want := (State{Suspended: true, Confirmed: true, ParkedEvents: 1}); s != want {
		t.Errorf("state = %+v, want %+v", s, want)
	}
}

func TestSuspendAnAccountNeverSeen(t *testing.T) {
	r := newRig(t)
	if s := r.state(t, "a"); s != (State{}) {
		t.Errorf("state = %+v, want none", s)
	}
	must(t, r.Suspend("a", ""))
	if s := r.state(t, "a"); s != (State{Suspended: true}) {
		t.Errorf("state = %+v, want suspended only", s)
	}
	wantErr(t, r.Resume("a"), ErrUnknownAccount)
	if s := r.state(t, "a"); s.Suspended {
		t.Error("still suspended")
	}
}

func TestSuspendWhenTheClientDoesNotStop(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	c := r.connect(t, "a")
	c.statuses <- signal.Status{Event: signal.Disconnected}
	r.waitConnected(t, "a", false)
	release := make(chan struct{})
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			<-release
			return nil
		}
	})
	suspended := inBackground(func() error { return r.Suspend("a", "") })
	send(t, r.stopOver, time.Time{}, "the wait for the client")
	wantErr(t, waitFor(t, suspended, "Suspend"), ErrNotStopped)
	// It may still bring events, so the account is not at rest.
	if s := r.state(t, "a"); !s.Suspended || !s.Connected {
		t.Errorf("state = %+v, want suspended and connected", s)
	}
	close(release)
	must(t, r.Suspend("a", ""))
	if s := r.state(t, "a"); s.Connected {
		t.Errorf("state = %+v, want not connected", s)
	}
}

// Else a Resume in the middle of a Suspend could leave the account neither
// suspended nor connected.
func TestOperationsOfAnAccountWaitForEachOther(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	stopping, proceed := make(chan struct{}, 10), make(chan struct{})
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			stopping <- struct{}{}
			<-proceed
			return nil
		}
	})
	suspended := inBackground(func() error { return r.Suspend("a", "") })
	waitFor(t, stopping, "the client to be stopped")
	resumed := inBackground(func() error { return r.Resume("a") })
	select {
	case <-resumed:
		t.Error("Resume did not wait")
	case <-time.After(20 * time.Millisecond):
	}
	if !r.state(t, "a").Suspended {
		t.Error("the suspension ended before it was complete")
	}
	close(proceed)
	must(t, waitFor(t, suspended, "Suspend"))
	must(t, waitFor(t, resumed, "Resume"))
	r.next(t, "a")
}
