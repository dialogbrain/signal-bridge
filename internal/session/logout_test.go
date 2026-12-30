package session

import (
	"context"
	"testing"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func TestLogoutUnlinksThenDeletesKeys(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	creds := signal.Creds{ACI: aci, DeviceID: 2, Password: "a"}
	r.add(t, "a", "1")
	r.connect(t, "a")
	r.set(func(h *hooks) {
		h.unlink = func() error {
			r.wantLive(t, "a", 0)
			r.wantPassword(t, aci, "a")
			return errNoAnswer
		}
	})
	err := r.Logout("a")
	wantErr(t, err, errNoAnswer)
	wantErr(t, err, ErrNotUnlinked)
	r.wantPassword(t, aci, "a")
	if b := r.boundTo(t, "a"); b.LoggedOutAt != nil {
		t.Error("marked logged out")
	}
	r.next(t, "a")

	r.set(func(h *hooks) { h.unlink = func() error { return nil } })
	must(t, r.Logout("a"))
	r.wantUnlinked(t, creds, creds)
	r.wantPassword(t, aci, "")
	if b := r.boundTo(t, "a"); b == nil || b.LoggedOutAt == nil {
		t.Errorf("binding = %+v, want it logged out", b)
	}
	r.wantCounts(t, "a", 1, 0) // the one that waited; no logged_out
	wantErr(t, r.Connect("a"), ErrLoggedOut)
	r.noneConnected(t)
	must(t, r.Logout("a"))
	r.wantUnlinked(t, creds, creds)
	r.PairingEnded("a", signal.PairState{State: signal.StateFailed})
	r.idle(t, "a")
	r.noneConnected(t)
}

func TestLogoutThatFailsLeavesADisconnectedAccountSo(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.set(func(h *hooks) { h.unlink = func() error { return errNoAnswer } })
	wantErr(t, r.Logout("a"), errNoAnswer)
	r.idle(t, "a")
	r.noneConnected(t)
}

func TestLogoutRefuses(t *testing.T) {
	r := newRig(t)
	wantErr(t, r.Logout("a"), ErrUnknownAccount)
	r.linked(t, "a")
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
	wantErr(t, r.Logout("a"), ErrNotReady)
	r.wantUnlinked(t)
}

// The device is unlinked: a client started now would report a logout that was
// asked for.
func TestLogoutIsRepeatedWhenTheKeysStay(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	r.connect(t, "a")
	repair := r.failOn(t, "DELETE", "signalmeow_device")
	if err := r.Logout("a"); err == nil {
		t.Error("no error")
	}
	if b := r.boundTo(t, "a"); b.LoggedOutAt != nil {
		t.Error("marked logged out with keys")
	}
	r.idle(t, "a")
	r.noneConnected(t)
	repair()
	must(t, r.Logout("a"))
	r.wantPassword(t, aci, "")
	r.wantCounts(t, "a", 0, 0)
}

// A pairing that waits for the lock calls Stop as soon as it has it, and a
// logout holds the lock while it waits for the client.
func TestLogoutAndPairingDoNotLockEachOther(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	aci := r.linked(t, "a")
	r.connect(t, "a")
	unlock, err := r.db.LockACI(ctx, aci)
	must(t, err)
	loggedOut := inBackground(func() error { return r.Logout("a") })
	store.TestWaitForLockWaiter(t, r.db, "advisory")
	must(t, r.Stop("a"))
	r.link(t, "a", aci, 3, "new")
	unlock()
	must(t, waitFor(t, loggedOut, "the logout"))
	r.wantUnlinked(t, signal.Creds{ACI: aci, DeviceID: 3, Password: "new"})
}
