package session

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"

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

// A code that is still open on some screen must not link an account its owner has just
// removed, whether or not it has a link.
func TestLogoutCancelsAnOpenPairing(t *testing.T) {
	r := newRig(t)
	r.linked(t, "linked")
	r.linked(t, "logged out")
	must(t, r.Logout("logged out"))
	for account, want := range map[string]error{"linked": nil, "logged out": nil, "without a link": ErrUnknownAccount} {
		state := signal.StatePending
		r.set(func(h *hooks) {
			h.pairing = func(string) string { return state }
			h.cancel = func(cancelled string) {
				if cancelled != account {
					t.Errorf("the pairing of %s is cancelled, want that of %s", cancelled, account)
				}
				state = signal.StateFailed
			}
		})
		if err := r.Logout(account); !errors.Is(err, want) {
			t.Errorf("%s: error = %v, want %v", account, err, want)
		}
		if state != signal.StateFailed {
			t.Errorf("%s: the pairing goes on", account)
		}
	}
	if b := r.boundTo(t, "linked"); b.LoggedOutAt == nil {
		t.Error("not logged out")
	}
}

// Once the code is scanned nobody can say yet whether there will be a link.
func TestLogoutDuringAScan(t *testing.T) {
	for _, linked := range []bool{false, true} {
		t.Run(fmt.Sprint("linked ", linked), func(t *testing.T) {
			r := newRig(t)
			if linked {
				r.linked(t, "a")
				r.connect(t, "a")
			}
			r.set(func(h *hooks) { h.pairing = func(string) string { return signal.StateScanned } })
			wantErr(t, r.Logout("a"), ErrBusy)
			r.wantUnlinked(t)
			if linked {
				r.wantLive(t, "a", 1)
			}

			r.set(func(h *hooks) { h.pairing = func(string) string { return signal.StatePaired } })
			aci := uuid.New()
			if linked {
				aci = r.boundTo(t, "a").ACI
			}
			r.link(t, "a", aci, 3, "new")
			must(t, r.Logout("a"))
			r.wantUnlinked(t, signal.Creds{ACI: aci, DeviceID: 3, Password: "new"})
			r.wantPassword(t, aci, "")
		})
	}
}
