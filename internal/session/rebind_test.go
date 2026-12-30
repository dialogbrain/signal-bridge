package session

import (
	"context"
	"testing"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func TestRebind(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	r.add(t, "a", "1")
	r.connect(t, "a")
	r.takeCalls()
	must(t, r.Rebind("a", "b"))
	if c := r.next(t, "b"); c.password != "a" {
		t.Errorf("connected with the keys %q", c.password)
	}
	r.wantLive(t, "a", 0)
	r.wantCalls(t, "stop a", "stop b", "start b")
	if b := r.boundTo(t, "b"); b == nil || b.ACI != aci || b.ConfirmedAt == nil {
		t.Errorf("binding = %+v, want a's, confirmed", b)
	}
	r.wantCounts(t, "b", 1, 0)
	r.wantCounts(t, "a", 0, 0)
	wantErr(t, r.Connect("a"), ErrUnknownAccount)

	// The answer may have been lost.
	must(t, r.Rebind("a", "b"))
	r.wantCalls(t, "start b")
	r.noneConnected(t)
	r.wantLive(t, "b", 1)
}

// The link has moved, but whoever moved it could not go on: the old account's
// client may even run.
func TestRepeatedRebindConnectsTheTarget(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	r.linked(t, "a")
	r.connect(t, "a")
	must(t, r.db.Rebind(ctx, "a", "b"))
	r.set(func(h *hooks) {
		h.connect = func(c *fakeClient) error {
			r.wantLive(t, "a", 0) // the keys are the same
			return up(c)
		}
	})
	r.takeCalls()
	must(t, r.Rebind("a", "b"))
	r.next(t, "b")
	r.wantCalls(t, "start b")
}

func TestRebindWhoseAnswerIsLost(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	r.takeCalls()
	r.rebind = func(ctx context.Context, from, to string) error {
		must(t, r.db.Rebind(ctx, from, to))
		return errNoAnswer
	}
	must(t, r.Rebind("a", "b"))
	r.next(t, "b")
	r.wantLive(t, "a", 0)
	r.wantCalls(t, "stop a", "stop b", "start b")
}

func TestRebindLooksAgainOnceItHasTheLock(t *testing.T) {
	for name, c := range map[string]struct {
		change func(t *testing.T, r *rig)
		want   error
	}{
		"another Signal account": {func(t *testing.T, r *rig) {
			must(t, r.db.Unbind(context.Background(), "a"))
			r.linked(t, "a")
		}, errOtherLink},
		"not ready": {func(t *testing.T, r *rig) {
			store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
		}, ErrNotReady},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			unlock, err := r.db.LockACI(context.Background(), r.linked(t, "a"))
			must(t, err)
			rebound := inBackground(func() error { return r.Rebind("a", "b") })
			store.TestWaitForLockWaiter(t, r.db, "advisory")
			c.change(t, r)
			unlock()
			wantErr(t, waitFor(t, rebound, "Rebind"), c.want)
			if r.boundTo(t, "a") == nil || r.boundTo(t, "b") != nil {
				t.Error("the link was moved")
			}
			r.wantCalls(t)
		})
	}
}

func TestRebindToItselfConfirms(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	must(t, r.Rebind("a", "a"))
	if !r.state(t, "a").Confirmed {
		t.Error("not confirmed")
	}
	r.wantCalls(t, "wake a")
	r.wantLive(t, "a", 1)
}

func TestRebindRefuses(t *testing.T) {
	for name, c := range map[string]struct {
		prepare func(t *testing.T, r *rig)
		want    error
	}{
		"nothing to move": {func(*testing.T, *rig) {}, ErrUnknownAccount},
		"not ready": {func(t *testing.T, r *rig) {
			r.linked(t, "a")
			store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
		}, ErrNotReady},
		"moved, not ready": {func(t *testing.T, r *rig) {
			r.linked(t, "a")
			must(t, r.db.Rebind(context.Background(), "a", "b"))
			store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
		}, ErrNotReady},
		"nothing to move, to has a link of its own": {func(t *testing.T, r *rig) {
			r.linked(t, "b")
			must(t, r.db.Confirm(context.Background(), "b"))
		}, ErrUnknownAccount},
		"nothing to move, to has the link of a third": {func(t *testing.T, r *rig) {
			r.linked(t, "c")
			must(t, r.db.Rebind(context.Background(), "c", "b"))
		}, ErrUnknownAccount},
		"from is being paired": {func(t *testing.T, r *rig) {
			r.linked(t, "a")
			r.set(func(h *hooks) { h.pairing = isPairing("a", signal.StatePending) })
		}, ErrPairing},
		"to is being paired": {func(t *testing.T, r *rig) {
			r.linked(t, "a")
			r.set(func(h *hooks) { h.pairing = isPairing("b", signal.StateScanned) })
		}, ErrPairing},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			c.prepare(t, r)
			wantErr(t, r.Rebind("a", "b"), c.want)
			r.wantCalls(t)
		})
	}
}

func isPairing(account, state string) func(string) string {
	return func(asked string) string {
		if asked == account {
			return state
		}
		return signal.StateFailed // an earlier one, which is over
	}
}

func TestRebindThatFailsLeavesBothAsTheyWere(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.linked(t, "b")
	r.connect(t, "a")
	r.connect(t, "b")
	r.takeCalls()
	wantErr(t, r.Rebind("a", "b"), store.ErrTargetLive)
	r.waitConnected(t, "a", true)
	r.waitConnected(t, "b", true)
	r.wantCalls(t, "stop a", "stop b", "start a", "start b")

	must(t, r.Disconnect("a"))
	must(t, r.Disconnect("b"))
	wantErr(t, r.Rebind("a", "b"), store.ErrTargetLive)
	r.idle(t, "a")
	r.idle(t, "b")
	r.wantLive(t, "a", 0)
	r.wantLive(t, "b", 0)
}

func TestRebindOfALoggedOutAccount(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	must(t, r.Logout("a"))
	must(t, r.Rebind("a", "b"))
	r.idle(t, "b")
	r.noneConnected(t)
	if b := r.boundTo(t, "b"); b == nil || b.LoggedOutAt == nil {
		t.Errorf("binding = %+v, want a's", b)
	}
}
