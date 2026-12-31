package signal

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

var errStop = errors.New("the client does not stop")

func TestFirstLink(t *testing.T) {
	r := newRig(t)
	d := device(t, uuid.New(), 2, "new")
	s := r.pair(t, "a", d)
	r.wantState(t, s, StatePaired, "")
	if s.ACI != d.ACI || s.Number != d.Number || s.HistoryOffered {
		t.Errorf("state = %+v, want the ACI and the number, and no history", s)
	}
	r.wantReady(t, "a", d)
	r.wantUnlinked(t)
	r.wantStopped(t)
}

func TestReconnect(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	must(t, r.db.Confirm(context.Background(), "a"))
	must(t, r.db.MarkLoggedOut(context.Background(), "a"))
	r.stop = func(string) error {
		r.wantPassword(t, old.ACI, "old") // nothing is written under a running client
		return nil
	}
	d := device(t, old.ACI, 3, "new")
	r.onUnlink = func(Creds) { r.wantReady(t, "a", d) }
	r.wantState(t, r.pair(t, "a", d), StatePaired, "")
	r.wantReady(t, "a", d)
	if b, _ := r.db.ByAccount(context.Background(), "a"); b.ConfirmedAt == nil {
		t.Error("the account is not confirmed any more")
	}
	r.wantStopped(t, "a")
	r.wantUnlinked(t, old)
}

func TestScannedWithAnotherSignalAccount(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	d := device(t, uuid.New(), 2, "new")
	r.wantState(t, r.pair(t, "a", d), StateFailed, CodeOtherAccount)
	r.wantReady(t, "a", old)
	r.wantPassword(t, d.ACI, "")
	r.wantUnlinked(t, d)
	r.wantStopped(t)
}

func TestTakeOverFromALoggedOutAccount(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "b", old)
	must(t, r.db.MarkLoggedOut(context.Background(), "b"))
	d := device(t, old.ACI, 3, "new")
	r.wantState(t, r.pair(t, "a", d), StatePaired, "")
	r.wantReady(t, "a", d)
	r.wantNoBinding(t, "b")
	r.wantUnlinked(t) // Signal has let go of the old device already
}

func TestTakeOverFromAnAccountThatIsGone(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "b", old)
	r.control = func(accountID string) (bool, bool) { return accountID != "b", true }
	r.stop = func(string) error {
		r.wantReady(t, "b", old)
		return nil
	}
	r.exec(t, `INSERT INTO history_batches (account_id, status) VALUES ('b', 'building')`)
	r.exec(t, `INSERT INTO signalmeow_backup_recipient (account_id, recipient_id, data) VALUES ($1, 1, '')`, old.ACI.String())
	d := device(t, old.ACI, 3, "new")
	r.wantState(t, r.pair(t, "a", d), StatePaired, "")
	r.wantReady(t, "a", d)
	r.wantNoBinding(t, "b")
	r.wantStopped(t, "b")
	r.wantUnlinked(t, old)
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM history_batches WHERE status <> 'dropped'`); n != 0 {
		t.Error("the history of the account before is still there")
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM signalmeow_backup_recipient`); n != 0 {
		t.Error("the archive of the account before is still there")
	}
}

func TestAlreadyConnected(t *testing.T) {
	for name, c := range map[string]struct {
		exists, known, suspended, loggedOut bool
	}{
		"the other account exists": {exists: true, known: true},
		"nobody knows":             {},
		"suspended and gone":       {known: true, suspended: true},
		"suspended and logged out": {suspended: true, loggedOut: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := device(t, uuid.New(), 2, "old")
			r.linked(t, "b", old)
			r.control = func(string) (bool, bool) { return c.exists, c.known }
			if c.suspended {
				r.exec(t, `INSERT INTO suspended (account_id) VALUES ('b')`)
			}
			if c.loggedOut {
				must(t, r.db.MarkLoggedOut(context.Background(), "b"))
			}
			d := device(t, old.ACI, 3, "new")
			r.wantState(t, r.pair(t, "a", d), StateFailed, CodeAlreadyConnected)
			if c.loggedOut {
				r.wantPassword(t, old.ACI, "old")
			} else {
				r.wantReady(t, "b", old)
			}
			r.wantNoBinding(t, "a")
			r.wantUnlinked(t, d)
			r.wantStopped(t)
		})
	}
}

func TestSuspendedAccountIsNotPaired(t *testing.T) {
	r := newRig(t)
	r.start(t, "a")
	r.exec(t, `INSERT INTO suspended (account_id) VALUES ('a')`)
	d := device(t, uuid.New(), 2, "new")
	r.scan(t, scan{device: d})
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeSuspended)
	r.wantPassword(t, d.ACI, "")
	r.wantUnlinked(t, d)

	codes := r.library.shown()
	r.wantState(t, r.start(t, "a"), StateFailed, CodeSuspended)
	r.wantState(t, r.State("a"), StateFailed, CodeSuspended)
	if r.library.shown() != codes {
		t.Error("a code was shown for a suspended account")
	}
}

// The running client has the old keys: they are not replaced under it.
// The old client can take half a minute to stop. Whoever suspends the account meanwhile relies
// on it that its keys stay as they are.
func TestSuspendedWhileTheOldClientStops(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	r.stop = func(string) error { return r.db.Suspend(context.Background(), "a", "moves") }
	d := device(t, old.ACI, 3, "new")
	r.wantState(t, r.pair(t, "a", d), StateFailed, CodeSuspended)
	r.wantReady(t, "a", old)
	r.wantUnlinked(t, d)
}

func TestTakenOverWhileSuspended(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	r.control = func(string) (bool, bool) { return false, true }
	r.stop = func(string) error { return r.db.Suspend(context.Background(), "a", "moves") }
	d := device(t, old.ACI, 3, "new")
	r.wantState(t, r.pair(t, "b", d), StateFailed, CodeAlreadyConnected)
	r.wantReady(t, "a", old)
	r.wantNoBinding(t, "b")
	r.wantUnlinked(t, d)
}

func TestNothingIsWrittenWhenTheClientDoesNotStop(t *testing.T) {
	for name, stop := range map[string]func(string) error{
		"error": func(string) error { return errStop },
		"panic": func(string) error { panic("in the client") },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := device(t, uuid.New(), 2, "old")
			r.linked(t, "a", old)
			working := r.stop
			r.stop = stop
			d := device(t, old.ACI, 3, "new")
			r.wantState(t, r.pair(t, "a", d), StateFailed, CodeLinkFailed)
			r.wantReady(t, "a", old)
			r.wantUnlinked(t, d)

			r.stop = working
			again := device(t, old.ACI, 4, "newer") // waits for ever if the lock is still held
			r.wantState(t, r.pair(t, "a", again), StatePaired, "")
		})
	}
}

// A client that never stops must not hold the lock of the Signal account.
func TestClientThatNeverStops(t *testing.T) {
	r := newRig(t)
	old := device(t, uuid.New(), 2, "old")
	r.linked(t, "a", old)
	working := r.stop
	asked, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	r.stop = func(string) error {
		close(asked)
		<-release
		return nil
	}
	d := device(t, old.ACI, 3, "new")
	r.start(t, "a")
	r.scan(t, scan{device: d})
	waitFor(t, asked, "the client to be stopped")
	send(t, r.stopOver, time.Time{}, "the wait for the client")
	r.settle(t)
	r.wantState(t, r.State("a"), StateFailed, CodeLinkFailed)
	r.wantReady(t, "a", old)
	r.wantUnlinked(t, d)

	r.stop = working
	r.wantState(t, r.pair(t, "a", device(t, old.ACI, 4, "newer")), StatePaired, "")
}

func TestKeysWithoutABinding(t *testing.T) {
	r := newRig(t)
	stray := device(t, uuid.New(), 2, "stray")
	r.linked(t, "b", stray)
	must(t, r.db.Unbind(context.Background(), "b"))
	d := device(t, stray.ACI, 3, "new")
	r.onUnlink = func(Creds) { r.wantReady(t, "a", d) }
	r.wantState(t, r.pair(t, "a", d), StatePaired, "")
	r.wantUnlinked(t, stray)
	if !strings.Contains(r.logs.String(), "no binding") {
		t.Errorf("the log does not tell of it: %s", r.logs)
	}
}

// What fails before the new keys are stored leaves the old link as it was.
func TestFailedWriteKeepsTheOldLink(t *testing.T) {
	for name, table := range map[string]struct{ event, name string }{
		"clear the pre-keys": {"DELETE", "signalmeow_pre_keys"},
		"clear the sessions": {"DELETE", "signalmeow_sessions"},
		"store the device":   {"INSERT OR UPDATE", "signalmeow_device"},
		"store the binding":  {"INSERT OR UPDATE", "bindings"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			old := device(t, uuid.New(), 2, "old")
			r.linked(t, "a", old)
			r.exec(t, `INSERT INTO signalmeow_sessions (account_id, service_id, their_service_id, their_device_id, record)
				VALUES ($1, $1, 'x', 1, '')`, old.ACI)
			count := func(table string) int {
				return store.TestCount(t, r.db, `SELECT count(*) FROM `+table+` WHERE account_id = $1`, old.ACI.String())
			}
			keys := []string{"signalmeow_pre_keys", "signalmeow_kyber_pre_keys", "signalmeow_sessions"}
			before := map[string]int{}
			for _, table := range keys {
				if before[table] = count(table); before[table] == 0 {
					t.Fatalf("no rows in %s to lose", table)
				}
			}
			repair := r.failOn(t, table.event, table.name, "")
			d := device(t, old.ACI, 3, "new")
			r.wantState(t, r.pair(t, "a", d), StateFailed, CodeLinkFailed)
			r.wantReady(t, "a", old)
			for _, table := range keys {
				if n := count(table); n != before[table] {
					t.Errorf("%d rows of the old device in %s, want %d", n, table, before[table])
				}
			}
			r.wantUnlinked(t, d)

			repair()
			r.wantState(t, r.pair(t, "a", device(t, old.ACI, 4, "newer")), StatePaired, "")
		})
	}
}

func TestLockHeldUntilPairingEnds(t *testing.T) {
	r := newRig(t)
	first := scan{
		device:  device(t, uuid.New(), 2, "first"),
		written: make(chan struct{}), proceed: make(chan struct{}),
	}
	r.start(t, "a")
	r.scan(t, first)
	waitFor(t, first.written, "the first device to be stored")

	asked := make(chan struct{})
	r.control = func(string) (bool, bool) {
		close(asked)
		return true, true
	}
	second := device(t, first.device.ACI, 3, "second")
	r.start(t, "b")
	r.scan(t, scan{device: second})
	r.waitForLock(t)
	select {
	case <-asked:
		t.Error("the second pairing did not wait")
	default:
	}
	if s := r.State("b"); s.State != StateScanned {
		t.Errorf("state = %+v, want scanned", s)
	}
	close(first.proceed)
	r.settle(t)
	r.wantState(t, r.State("a"), StatePaired, "")
	r.wantState(t, r.State("b"), StateFailed, CodeAlreadyConnected)
	waitFor(t, asked, "the question to the control server")
	r.wantReady(t, "a", first.device)
	r.wantUnlinked(t, second)
}

// The library may use the store for more than PutDevice.
func TestGuardDelegates(t *testing.T) {
	r := newRig(t)
	d := device(t, uuid.New(), 2, "new")
	r.linked(t, "a", d)
	var g signalstore.DeviceStore = r.newGuard("a", zerolog.Nop())
	for name, find := range map[string]func() (*signalstore.Device, error){
		"ACI": func() (*signalstore.Device, error) { return g.DeviceByACI(context.Background(), d.ACI) },
		"PNI": func() (*signalstore.Device, error) { return g.DeviceByPNI(context.Background(), d.PNI) },
	} {
		if got, err := find(); err != nil || got == nil || got.Password != "new" {
			t.Errorf("device by %s = %v, %v", name, got, err)
		}
	}
}
