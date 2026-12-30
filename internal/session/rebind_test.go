package session

import (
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
	r.wantCalls(t)
	r.noneConnected(t)
	r.wantLive(t, "b", 1)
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
			r.linked(t, "b")
			store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
		}, ErrNotReady},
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
