package signal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/logid"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

func TestQRRenewsEvery45s(t *testing.T) {
	if codeLife != 45*time.Second {
		t.Errorf("a code lives %v, want 45s", codeLife)
	}
	r := newRig(t)
	s := r.start(t, "a")
	if s.State != StatePending || s.QR != "sgnl://code-1" || !s.ExpiresAt.Equal(r.now().Add(45*time.Second)) {
		t.Errorf("state = %+v, want pending with the first code for 45 s", s)
	}
	r.pass(45 * time.Second)
	send(t, r.codeOver, time.Time{}, "the wait for the first code's end")
	r.waitQR(t, "a", "sgnl://code-2")
	if s := r.State("a"); s.State != StatePending || !s.ExpiresAt.Equal(r.now().Add(45*time.Second)) {
		t.Errorf("state = %+v, want pending for another 45 s", s)
	}
	d := device(t, uuid.New(), 2, "new")
	r.scan(t, scan{device: d})
	r.settle(t)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.wantReady(t, "a", d)
	if want := []string{"the name true", "the name true"}; !slices.Equal(r.library.names, want) {
		t.Errorf("asked the library for %v, want %v", r.library.names, want)
	}
}

func TestPairExpiresAfter20Codes(t *testing.T) {
	r := newRig(t)
	r.start(t, "a")
	for range 20 {
		send(t, r.codeOver, time.Time{}, "the wait for a code's end")
	}
	r.settle(t)
	r.wantState(t, r.State("a"), StateExpired, "")
	if n := r.library.shown(); n != 20 {
		t.Errorf("%d codes, want 20", n)
	}
	r.wantUnlinked(t)
	if s := r.start(t, "a"); s.State != StatePending || s.QR != "sgnl://code-21" {
		t.Errorf("state after another Start = %+v, want pending", s)
	}
}

func TestSignalRefusesTheDevice(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		code string
	}{
		"411":           {signalmeow.DeviceLinkError{StatusCode: 411}, CodeDeviceLimit},
		"403":           {signalmeow.DeviceLinkError{StatusCode: 403}, CodeInvalid},
		"429":           {signalmeow.DeviceLinkError{StatusCode: 429}, CodeRateLimited},
		"409":           {signalmeow.DeviceLinkError{StatusCode: 409}, CodeMissingCapability},
		"422":           {signalmeow.DeviceLinkError{StatusCode: 422}, CodeLinkFailed},
		"another error": {errNoAnswer, CodeLinkFailed},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.start(t, "a")
			r.scan(t, scan{refused: c.err})
			r.settle(t)
			r.wantState(t, r.State("a"), StateFailed, c.code)
			r.wantNoBinding(t, "a")
			r.wantUnlinked(t)
		})
	}
}

func TestHistoryOffered(t *testing.T) {
	r := newRig(t)
	d := device(t, uuid.New(), 2, "new")
	d.EphemeralBackupKey = &libsignalgo.BackupKey{1}
	if s := r.pair(t, "a", d); !s.HistoryOffered {
		t.Errorf("state = %+v, want history offered", s)
	}
}

func TestOneAttemptPerAccount(t *testing.T) {
	r := newRig(t)
	first := r.start(t, "a")
	if again := r.start(t, "a"); again != first {
		t.Errorf("a second Start = %+v, want %+v", again, first)
	}
	if n := r.library.shown(); n != 1 {
		t.Errorf("%d codes, want 1", n)
	}
	if other := r.start(t, "b"); other.QR == first.QR {
		t.Error("two accounts share a code")
	}
}

func TestStartOutlivesItsRequest(t *testing.T) {
	r := newRig(t)
	ctx, cancel := context.WithCancel(context.Background())
	_, err := r.Start(ctx, "a")
	must(t, err)
	cancel()
	r.scan(t, scan{device: device(t, uuid.New(), 2, "new")})
	r.settle(t)
	r.wantState(t, r.State("a"), StatePaired, "")
	if s, err := r.Start(ctx, "b"); err == nil {
		t.Errorf("Start with an ended context = %+v, want an error", s)
	}
}

func TestStatesAreKept10Minutes(t *testing.T) {
	r := newRig(t)
	r.pair(t, "a", device(t, uuid.New(), 2, "new"))
	r.pass(10*time.Minute - time.Second)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.pass(time.Second)
	if s := r.State("a"); s != (PairState{}) {
		t.Errorf("state = %+v, want none", s)
	}
	r.start(t, "b")
	if len(r.attempts) != 1 {
		t.Errorf("%d attempts remembered, want 1", len(r.attempts))
	}
	if s := r.State("never"); s != (PairState{}) {
		t.Errorf("state of an unknown account = %+v, want none", s)
	}
}

func TestCancel(t *testing.T) {
	r := newRig(t)
	r.Cancel("a") // nothing to cancel
	r.start(t, "a")
	r.Cancel("a")
	r.wantState(t, r.State("a"), StateFailed, CodeCancelled)
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeCancelled)
	if s := r.start(t, "a"); s.State != StatePending {
		t.Errorf("state after another Start = %+v, want pending", s)
	}
}

// Ending a reconnect half way would cost the account the link it has.
func TestCancelAfterTheScanDoesNothing(t *testing.T) {
	r := newRig(t)
	d := scan{device: device(t, uuid.New(), 2, "new"), written: make(chan struct{}), proceed: make(chan struct{})}
	r.start(t, "a")
	r.scan(t, d)
	waitFor(t, d.written, "the device to be stored")
	r.Cancel("a")
	if s := r.State("a"); s.State != StateScanned || s.QR != "" {
		t.Errorf("state = %+v, want scanned", s)
	}
	close(d.proceed)
	r.settle(t)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.Cancel("a")
	r.wantState(t, r.State("a"), StatePaired, "")
}

// Whoever cancels must be able to go by the state: after "cancelled" there is no link.
func TestCancelAtTheMomentOfTheScan(t *testing.T) {
	r := newRig(t)
	for i := range 20 {
		account := fmt.Sprint("a", i)
		d := device(t, uuid.New(), 2, account)
		r.start(t, account)
		scanned := make(chan struct{})
		go func() {
			defer close(scanned)
			select {
			case r.library.scans <- scan{device: d}:
			case <-time.After(100 * time.Millisecond): // it was cancelled first
			}
		}()
		time.Sleep(time.Duration(i) * 5 * time.Microsecond)
		r.Cancel(account)
		told := r.State(account)
		<-scanned
		r.settle(t)
		if told.Code == CodeCancelled {
			r.wantNoBinding(t, account)
			r.wantPassword(t, d.ACI, "")
		} else {
			r.wantReady(t, account, d)
		}
	}
	r.wantUnlinked(t)
}

func TestLibraryThatNeverFinishes(t *testing.T) {
	r := newRig(t)
	d := scan{device: device(t, uuid.New(), 2, "new"), written: make(chan struct{})}
	r.start(t, "a")
	r.scan(t, d)
	waitFor(t, d.written, "the device to be stored")
	send(t, r.finishOver, time.Time{}, "the wait for the library")
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeLinkFailed)
	r.wantNoBinding(t, "a")
	r.wantPassword(t, d.device.ACI, "")
	r.wantUnlinked(t, d.device)
}

func TestFailureAfterPutDevice(t *testing.T) {
	for step, c := range map[string]struct{ event, table, condition string }{
		"identity":        {"INSERT OR UPDATE", "signalmeow_identity_keys", ""},
		"signed pre-key":  {"INSERT", "signalmeow_pre_keys", ""},
		"last-resort key": {"INSERT", "signalmeow_kyber_pre_keys", ""},
		"profile key":     {"INSERT OR UPDATE", "signalmeow_recipients", ""},
		"ready":           {"UPDATE", "bindings", "WHEN (NEW.ready_at IS NOT NULL)"},
	} {
		for _, reconnect := range []bool{false, true} {
			name := step
			if reconnect {
				name += ", reconnect"
			}
			t.Run(name, func(t *testing.T) {
				r := newRig(t)
				old := device(t, uuid.New(), 2, "old")
				if reconnect {
					r.linked(t, "a", old)
				}
				repair := r.failOn(t, c.event, c.table, c.condition)
				d := device(t, old.ACI, 3, "new")
				// Should the process die here, the clean-up needs the row.
				r.onUnlink = func(Creds) { r.wantUnfinished(t, "a", d) }
				r.wantState(t, r.pair(t, "a", d), StateFailed, CodeLinkFailed)
				r.onUnlink = nil
				r.wantNoBinding(t, "a")
				r.wantPassword(t, d.ACI, "")
				if reconnect {
					r.wantUnlinked(t, old, d) // the old one's credentials are only in memory
				} else {
					r.wantUnlinked(t, d)
				}

				repair()
				again := device(t, old.ACI, 4, "newer")
				r.wantState(t, r.pair(t, "a", again), StatePaired, "")
				r.wantReady(t, "a", again)
			})
		}
	}
}

func TestWhatAFailedPairingLeftIsRemovedLater(t *testing.T) {
	r := newRig(t)
	r.failOn(t, "INSERT", "signalmeow_pre_keys", "")
	repair := r.failOn(t, "DELETE", "bindings", "")
	d := device(t, uuid.New(), 2, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d})
	r.waitState(t, "a", StateFailed, CodeLinkFailed)
	if b, err := r.db.ByAccount(context.Background(), "a"); err != nil || b.ReadyAt != nil {
		t.Errorf("binding = %+v, %v, want one that is not ready", b, err)
	}
	r.wantUnlinked(t, d)
	repair()
	send(t, r.tryAgain, time.Time{}, "another try")
	r.settle(t)
	r.wantNoBinding(t, "a")
	r.wantPassword(t, d.ACI, "")
}

// The database did what it was asked, but its answer was lost.
func TestWriteWhoseAnswerIsLost(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	d := device(t, old.ACI, 3, "new")
	g := r.newGuard("a", zerolog.Nop())
	must(t, g.PutDevice(context.Background(), d))
	g.written = false
	r.fail(&attempt{accountID: "a", answered: func() {}}, g, errNoAnswer, zerolog.Nop())
	g.release()
	r.settle(t)
	r.wantNoBinding(t, "a")
	r.wantPassword(t, d.ACI, "")
	r.wantUnlinked(t, old, d) // the old one's credentials are only in memory
}

// As long as the new device may still be linked, its keys stay, for the clean-up
// of the next start.
func TestKeysStayUntilTheUnlinkIsSettled(t *testing.T) {
	for name, failures := range map[string]int{"a later try succeeds": 4, "given up": 5} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.failOn(t, "INSERT", "signalmeow_pre_keys", "")
			r.unlinkErrors = failures
			d := device(t, uuid.New(), 2, "new")
			r.start(t, "a")
			r.scan(t, scan{device: d})
			r.waitState(t, "a", StateFailed, CodeLinkFailed)
			for range 4 {
				waitFor(t, r.paused, "a pause")
				r.wantUnfinished(t, "a", d)
				send(t, r.tryAgain, time.Time{}, "another try")
			}
			r.settle(t)
			r.wantNoBinding(t, "a")
			r.wantPassword(t, d.ACI, "")
			r.wantUnlinked(t, d, d, d, d, d)
		})
	}
}

// Its row still names the Signal account of the failed pairing: a scan with
// another one would be refused as if the account were connected.
func TestNoPairingWhileOneIsUndone(t *testing.T) {
	r := newRig(t)
	repair := r.failOn(t, "INSERT", "signalmeow_pre_keys", "")
	r.unlinkErrors = 1
	ended := make(chan PairState, 10)
	r.onEnded = func(_ string, state PairState) { ended <- state }
	r.start(t, "a")
	r.scan(t, scan{device: device(t, uuid.New(), 2, "new")})
	r.waitState(t, "a", StateFailed, CodeLinkFailed)
	codes := r.library.shown()
	r.wantState(t, r.start(t, "a"), StateFailed, CodeCleaningUp)
	r.wantState(t, r.State("a"), StateFailed, CodeLinkFailed)
	if r.library.shown() != codes {
		t.Error("a code was shown")
	}
	if s := r.start(t, "b"); s.State != StatePending {
		t.Errorf("state of another account = %+v, want pending", s)
	}
	r.Cancel("b")
	r.wantState(t, waitFor(t, ended, "the end of the other pairing"), StateFailed, CodeCancelled)

	repair()
	send(t, r.tryAgain, time.Time{}, "another try")
	r.wantState(t, waitFor(t, ended, "the end of the pairing"), StateFailed, CodeLinkFailed)
	r.settle(t)
	if len(ended) != 0 {
		t.Error("the refused Start counts as a pairing")
	}
	other := device(t, uuid.New(), 2, "other")
	r.wantState(t, r.pair(t, "a", other), StatePaired, "")
	r.wantReady(t, "a", other)
}

func TestUnlinkFailureIsRetriedAndTold(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "b", old)
	r.unlinkErrors = 2
	d := device(t, old.ACI, 3, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d})
	r.waitState(t, "a", StateFailed, CodeAlreadyConnectedExtraDevice)
	send(t, r.tryAgain, time.Time{}, "a second try")
	waitFor(t, r.paused, "the first pause")
	waitFor(t, r.paused, "the second pause")
	r.wantState(t, r.State("a"), StateFailed, CodeAlreadyConnectedExtraDevice)
	send(t, r.tryAgain, time.Time{}, "a third try")
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeAlreadyConnected)
	r.wantUnlinked(t, d, d, d)
	r.wantReady(t, "b", old)
}

func TestUnlinkIsGivenUpAfter5Tries(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	r.unlinkErrors = 100
	d := device(t, old.ACI, 3, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d})
	r.waitState(t, "a", StatePaired, "")
	var waited time.Duration
	for range 4 {
		send(t, r.tryAgain, time.Time{}, "another try")
		waited += waitFor(t, r.paused, "a pause")
	}
	r.settle(t)
	if waited != 2*time.Minute {
		t.Errorf("tried for %v, want 2m", waited)
	}
	r.wantUnlinked(t, old, old, old, old, old)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.wantReady(t, "a", d)
}

// killed leaves the database as a process does that died after the keys were
// written: its lock is gone with it.
func (r *rig) killed(t *testing.T, account string, password string) scan {
	t.Helper()
	d := scan{device: device(t, uuid.New(), 2, password)}
	g := r.newGuard(account, zerolog.Nop())
	must(t, g.PutDevice(context.Background(), d.device))
	g.release()
	return d
}

func TestKilledAfterPutDevice(t *testing.T) {
	for name, c := range map[string]struct {
		unlinkErrors int
		loseKeys     bool
	}{
		"the unlink succeeds": {},
		"the unlink fails":    {unlinkErrors: 1},
		"the keys are gone":   {loseKeys: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			working := device(t, uuid.New(), 2, "working")
			r.linked(t, "b", working)
			d := r.killed(t, "a", "new").device
			if b, err := r.db.ByAccount(context.Background(), "a"); err != nil || b.ReadyAt != nil {
				t.Fatalf("binding = %+v, %v, want one that is not ready", b, err)
			}
			r.unlinkErrors = c.unlinkErrors
			r.onUnlink = func(Creds) {
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()
				if unlock, err := r.db.LockACI(ctx, d.ACI); err == nil {
					unlock()
					t.Error("a pairing could begin during the clean-up")
				}
			}
			if c.loseKeys {
				r.exec(t, `DELETE FROM signalmeow_device WHERE aci_uuid = $1`, d.ACI)
			}

			r.Pairer = r.pairer()
			must(t, r.CleanIncomplete(context.Background()))
			r.wantNoBinding(t, "a")
			r.wantPassword(t, d.ACI, "")
			if c.loseKeys {
				r.wantUnlinked(t)
			} else {
				r.wantUnlinked(t, d)
			}
			if told := strings.Contains(r.logs.String(), logid.Short(d.ACI.String())); told != (c.unlinkErrors > 0) {
				t.Errorf("log = %s", r.logs)
			}
			r.onUnlink = nil
			r.wantReady(t, "b", working)
			r.wantState(t, r.pair(t, "a", device(t, d.ACI, 3, "newer")), StatePaired, "")
		})
	}
}

func TestCleanIncompleteGoesOnAfterAnError(t *testing.T) {
	r := newRig(t)
	r.killed(t, "a", "1")
	r.killed(t, "b", "2")
	r.failOn(t, "DELETE", "bindings", "WHEN (OLD.account_id = 'a')")
	if err := r.CleanIncomplete(context.Background()); err == nil {
		t.Error("no error")
	}
	r.wantNoBinding(t, "b")
}

func TestCleanIncompleteKeepsWhatItCannotRead(t *testing.T) {
	r := newRig(t)
	d := r.killed(t, "a", "new").device
	r.exec(t, `ALTER TABLE signalmeow_device RENAME COLUMN password TO hidden`)
	if err := r.CleanIncomplete(context.Background()); err == nil {
		t.Error("no error")
	}
	r.exec(t, `ALTER TABLE signalmeow_device RENAME COLUMN hidden TO password`)
	r.wantUnfinished(t, "a", d)
	r.wantUnlinked(t)
}

func TestCleanIncompleteRemovesKeysThatCannotBeDecoded(t *testing.T) {
	r := newRig(t)
	d := r.killed(t, "a", "new").device
	r.exec(t, `UPDATE signalmeow_device SET aci_identity_key_pair = ''`)
	must(t, r.CleanIncomplete(context.Background()))
	r.wantNoBinding(t, "a")
	r.wantPassword(t, d.ACI, "")
	r.wantUnlinked(t, d)
}

// Another process may still be running, with a pairing half way.
func TestCleanIncompleteLeavesARunningPairing(t *testing.T) {
	r := newRig(t)
	d := scan{device: device(t, uuid.New(), 2, "new"), written: make(chan struct{}), proceed: make(chan struct{})}
	r.start(t, "a")
	r.scan(t, d)
	waitFor(t, d.written, "the device to be stored")
	starting := r.pairer()
	starting.cleanLockWait = 50 * time.Millisecond
	must(t, starting.CleanIncomplete(context.Background()))
	close(d.proceed)
	r.settle(t)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.wantReady(t, "a", d.device)
	r.wantUnlinked(t)
}

func TestCleanIncompleteLeavesWhatWasFinishedMeanwhile(t *testing.T) {
	r := newRig(t)
	d := scan{device: device(t, uuid.New(), 2, "new"), written: make(chan struct{}), proceed: make(chan struct{})}
	r.start(t, "a")
	r.scan(t, d)
	waitFor(t, d.written, "the device to be stored")
	starting := r.pairer()
	starting.cleanLockWait = patience
	cleaned := make(chan error, 1)
	go func() { cleaned <- starting.CleanIncomplete(context.Background()) }()
	r.waitForLock(t)
	close(d.proceed)
	must(t, waitFor(t, cleaned, "the clean-up"))
	r.settle(t)
	r.wantReady(t, "a", d.device)
	r.wantUnlinked(t)
}

func TestLogTellsNoSecrets(t *testing.T) {
	r := newRig(t)
	const account = "account-with-a-long-id"
	old := device(t, uuid.New(), 2, "old-password")
	r.linked(t, account, old)
	r.unlinkErrors = 5
	r.stop = func(string) error { return errStop }
	d := device(t, old.ACI, 3, "new-password")
	r.start(t, account)
	r.scan(t, scan{device: d})
	for range 4 {
		send(t, r.tryAgain, time.Time{}, "another try")
	}
	r.settle(t)
	r.start(t, account)
	r.Cancel(account)
	r.settle(t)
	r.library.fail = errors.New("unexpected websocket message: sgnl://address")
	r.start(t, account)
	r.settle(t)
	logs := r.logs.String()
	if !strings.Contains(logs, errStop.Error()) || !strings.Contains(logs, logid.Short(account)) {
		t.Errorf("the log does not tell what failed: %s", logs)
	}
	for _, secret := range []string{account, d.ACI.String(), d.Number, "password", "sgnl:"} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log has %q: %s", secret, logs)
		}
	}
}

func TestLogShortensIDsInErrors(t *testing.T) {
	r := newRig(t)
	d := device(t, uuid.New(), 2, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d, broken: fmt.Errorf("account %s has no PNI identity set", d.ACI)})
	r.settle(t)
	logs := r.logs.String()
	if !strings.Contains(logs, "account "+logid.Short(d.ACI.String())+" has no PNI") || strings.Contains(logs, d.ACI.String()) {
		t.Errorf("log = %s", logs)
	}
}

func TestEndedIsCalledOnce(t *testing.T) {
	aci := uuid.New()
	for name, c := range map[string]struct {
		pairing     func(t *testing.T, r *rig)
		state, code string
	}{
		"paired": {func(t *testing.T, r *rig) {
			r.scan(t, scan{device: device(t, aci, 2, "new")})
		}, StatePaired, ""},
		"failed": {func(t *testing.T, r *rig) {
			r.scan(t, scan{device: device(t, aci, 2, "new"), broken: errNoAnswer})
		}, StateFailed, CodeLinkFailed},
		"expired": {func(t *testing.T, r *rig) {
			for range maxCodes {
				send(t, r.codeOver, time.Time{}, "the wait for a code's end")
			}
		}, StateExpired, ""},
		"cancelled": {func(_ *testing.T, r *rig) { r.Cancel("a") }, StateFailed, CodeCancelled},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			calls := make(chan PairState, 10)
			r.onEnded = func(accountID string, state PairState) {
				ctx, cancel := context.WithTimeout(context.Background(), patience)
				defer cancel()
				if unlock, err := r.db.LockACI(ctx, aci); err != nil {
					t.Errorf("the lock is still held: %v", err)
				} else {
					unlock()
				}
				if accountID != "a" || state != r.State("a") {
					t.Errorf("ended(%s, %+v), want the final state of a", accountID, state)
				}
				calls <- state
			}
			r.start(t, "a")
			c.pairing(t, r)
			r.wantState(t, waitFor(t, calls, "the call"), c.state, c.code)
			r.settle(t)
			if len(calls) != 0 {
				t.Error("called again")
			}
		})
	}
	t.Run("suspended", func(t *testing.T) {
		r := newRig(t)
		r.exec(t, `INSERT INTO suspended (account_id) VALUES ('a')`)
		calls := make(chan PairState, 10)
		r.onEnded = func(_ string, state PairState) { calls <- state }
		r.start(t, "a")
		r.wantState(t, waitFor(t, calls, "the call"), StateFailed, CodeSuspended)
	})
	t.Run("nil", func(t *testing.T) {
		r := newRig(t)
		r.Pairer.ended = nil
		r.wantState(t, r.pair(t, "a", device(t, aci, 2, "new")), StatePaired, "")
	})
}

// It would find the pairing's row unfinished, and remove it.
func TestNoPairingBeforeTheCleaning(t *testing.T) {
	r := newRig(t)
	r.Pairer.cleaned = false
	r.wantState(t, r.start(t, "a"), StateFailed, CodeStarting)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if r.CleanIncomplete(ctx) == nil {
		t.Error("no error")
	}
	if s := r.start(t, "a"); s.State != StatePending {
		t.Errorf("state = %+v, want pending", s)
	}
	r.Cancel("a")
	r.settle(t)
}

func TestShutdownOfThePairings(t *testing.T) {
	r := newRig(t)
	r.start(t, "pending")
	s := scan{device: device(t, uuid.New(), 2, "new"), written: make(chan struct{}), proceed: make(chan struct{})}
	r.start(t, "scanned")
	r.start(t, "third")
	r.scan(t, s) // one of the three
	waitFor(t, s.written, "the device to be stored")

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 10)
	go func() { stopped <- r.Shutdown(ctx) }()
	cancelled := func() (n int) {
		for _, a := range []string{"pending", "scanned", "third"} {
			if r.State(a).Code == CodeCancelled {
				n++
			}
		}
		return n
	}
	for deadline := time.Now().Add(patience); cancelled() != 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d pairings cancelled, want 2", cancelled())
		}
	}
	r.wantState(t, r.start(t, "another"), StateFailed, CodeStopping)
	cancel()
	if err := waitFor(t, stopped, "Shutdown to give up"); !errors.Is(err, context.Canceled) {
		t.Errorf("Shutdown = %v, want that of the context", err)
	}
	go func() { stopped <- r.Shutdown(context.Background()) }()
	select {
	case <-stopped:
		t.Error("Shutdown has not waited for the scanned one")
	case <-time.After(20 * time.Millisecond):
	}
	close(s.proceed)
	must(t, waitFor(t, stopped, "Shutdown"))
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM bindings WHERE ready_at IS NOT NULL`); n != 1 {
		t.Errorf("%d accounts paired, want 1", n)
	}
}

// What is left is for the next process to remove.
func TestShutdownDoesNotWaitForUndoing(t *testing.T) {
	r := newRig(t)
	r.failOn(t, "INSERT", "signalmeow_pre_keys", "")
	r.unlinkErrors = 100
	d := device(t, uuid.New(), 2, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d})
	r.waitState(t, "a", StateFailed, CodeLinkFailed)
	waitFor(t, r.paused, "the pause before another try")
	stopped := make(chan error, 1)
	go func() { stopped <- r.Shutdown(context.Background()) }()
	must(t, waitFor(t, stopped, "Shutdown"))
	r.wantPassword(t, d.ACI, "new")
	if b, err := r.db.ByAccount(context.Background(), "a"); err != nil || b.ReadyAt != nil {
		t.Errorf("binding = %+v, %v, want one that is not ready", b, err)
	}
	must(t, r.pairer().CleanIncomplete(context.Background()))
	r.wantNoBinding(t, "a")
}

func TestCancelAllEndsAScannedPairing(t *testing.T) {
	r := newRig(t)
	d := device(t, uuid.New(), 2, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d, written: make(chan struct{}), proceed: make(chan struct{})})
	r.waitState(t, "a", StateScanned, "")
	r.CancelAll()
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeLinkFailed)
	r.wantUnlinked(t, d)
	r.wantNoBinding(t, "a")
}

// Its client is to be started again.
func TestFailedTakeOverNamesTheStoppedAccount(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "b", old)
	r.control = func(string) (bool, bool) { return false, true }
	r.failOn(t, "INSERT OR UPDATE", "signalmeow_device", "")
	ended := make(chan PairState, 10)
	r.onEnded = func(_ string, state PairState) { ended <- state }
	r.pair(t, "a", device(t, old.ACI, 3, "new"))
	s := waitFor(t, ended, "the end of the pairing")
	r.wantState(t, s, StateFailed, CodeLinkFailed)
	if s.Stopped != "b" {
		t.Errorf("stopped = %q, want b", s.Stopped)
	}
}

func TestPairStateJSON(t *testing.T) {
	r := newRig(t)
	pending, err := json.Marshal(r.start(t, "a"))
	must(t, err)
	if want := `{"state":"pending","qr":"sgnl://code-1","expires_at":"` +
		r.now().Add(codeLife).Format(time.RFC3339) + `"}`; string(pending) != want {
		t.Errorf("pending = %s, want %s", pending, want)
	}
	d := device(t, uuid.New(), 2, "new")
	d.EphemeralBackupKey = &libsignalgo.BackupKey{1}
	r.scan(t, scan{device: d})
	r.settle(t)
	paired, err := json.Marshal(r.State("a"))
	must(t, err)
	if want := `{"state":"paired","aci":"` + d.ACI.String() + `","number":"+10000000000","history_offered":true}`; string(paired) != want {
		t.Errorf("paired = %s, want %s", paired, want)
	}
}
