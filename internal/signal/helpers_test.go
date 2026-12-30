package signal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

const patience = 20 * time.Second

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(patience):
		t.Fatalf("waited in vain for %s", what)
		panic("unreachable")
	}
}

func send[T any](t *testing.T, ch chan<- T, v T, what string) {
	t.Helper()
	select {
	case ch <- v:
	case <-time.After(patience):
		t.Fatalf("waited in vain for %s", what)
	}
}

// device is a linked device with real keys. Its password tells it apart.
func device(t *testing.T, aci uuid.UUID, id int, password string) *signalstore.DeviceData {
	t.Helper()
	aciKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	pniKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	return &signalstore.DeviceData{
		ACI: aci, ACIIdentityKeyPair: aciKeys, ACIRegistrationID: 1,
		PNI: uuid.NewSHA1(aci, []byte("pni")), PNIIdentityKeyPair: pniKeys, PNIRegistrationID: 2,
		DeviceID: id, Number: "+10000000000", Password: password,
	}
}

// scan is a phone that has read the code.
type scan struct {
	device *signalstore.DeviceData
	// refused is Signal's answer when it does not link the device.
	refused error
	// written, if set, is closed when PutDevice has returned; the library's next
	// step then waits for proceed.
	written, proceed chan struct{}
	// broken, if set, is what the library ends with after PutDevice.
	broken error
}

// library plays the Signal library: a code per call, then the steps the real one
// takes after a scan, on the real tables.
type library struct {
	scans chan scan
	// fail, if set, is what the library ends with before there is a code.
	fail error

	mu    sync.Mutex
	codes int
	names []string
}

func (l *library) shown() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.codes
}

func (l *library) provision(
	ctx context.Context, ds signalstore.DeviceStore, name string, allowBackup bool,
) chan signalmeow.ProvisioningResponse {
	l.mu.Lock()
	l.codes++
	code := l.codes
	l.names = append(l.names, fmt.Sprint(name, " ", allowBackup))
	l.mu.Unlock()
	events := make(chan signalmeow.ProvisioningResponse, 4)
	go func() {
		defer close(events)
		data, err := l.link(ctx, ds, code, events)
		if err != nil {
			events <- signalmeow.ProvisioningResponse{State: signalmeow.StateProvisioningError, Err: err}
			return
		}
		events <- signalmeow.ProvisioningResponse{State: signalmeow.StateProvisioningDataReceived, ProvisioningData: data}
	}()
	return events
}

func (l *library) link(
	ctx context.Context, ds signalstore.DeviceStore, code int, events chan<- signalmeow.ProvisioningResponse,
) (*signalstore.DeviceData, error) {
	if l.fail != nil {
		return nil, l.fail
	}
	events <- signalmeow.ProvisioningResponse{
		State: signalmeow.StateProvisioningURLReceived, ProvisioningURL: fmt.Sprint("sgnl://code-", code),
	}
	var s scan
	select {
	case s = <-l.scans:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	allowed := make(chan struct{})
	events <- signalmeow.ProvisioningResponse{
		State: signalmeow.StateProvisioningProcessingResponse, AllowContinue: sync.OnceFunc(func() { close(allowed) }),
	}
	select {
	case <-allowed:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.refused != nil {
		return nil, fmt.Errorf("failed to confirm device: %w", s.refused)
	}
	return s.device, s.store(ctx, ds)
}

func (s scan) store(ctx context.Context, ds signalstore.DeviceStore) error {
	if err := ds.PutDevice(ctx, s.device); err != nil {
		return fmt.Errorf("failed to store new device: %w", err)
	}
	if s.written != nil {
		close(s.written)
		select {
		case <-s.proceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.broken != nil {
		return s.broken
	}
	d, err := ds.DeviceByACI(ctx, s.device.ACI)
	if err != nil {
		return err
	}
	_ = d.ClearDeviceKeys(ctx) // the library goes on when this fails
	for _, side := range []struct {
		id      libsignalgo.ServiceID
		keys    *libsignalgo.IdentityKeyPair
		preKeys signalstore.PreKeyStore
	}{
		{d.ACIServiceID(), d.ACIIdentityKeyPair, d.ACIPreKeyStore},
		{d.PNIServiceID(), d.PNIIdentityKeyPair, d.PNIPreKeyStore},
	} {
		if _, err := d.IdentityKeyStore.SaveIdentityKey(ctx, side.id, side.keys.GetIdentityKey()); err != nil {
			return err
		}
		if err := side.preKeys.StoreSignedPreKey(ctx, 1, signalmeow.GenerateSignedPreKey(1, side.keys)); err != nil {
			return err
		}
		lastResort := signalmeow.GenerateKyberPreKeys(1, 1, side.keys)[0]
		if err := side.preKeys.StoreLastResortKyberPreKey(ctx, 1, lastResort); err != nil {
			return err
		}
	}
	_, err = d.RecipientStore.LoadAndUpdateRecipient(ctx, d.ACI, d.PNI, func(r *types.Recipient) (bool, error) {
		r.E164 = d.Number
		return true, nil
	})
	return err
}

// logBuffer collects the log of several goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitUntil(t *testing.T, what string, is func() bool) {
	t.Helper()
	for deadline := time.Now().Add(patience); !is(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited in vain until %s", what)
		}
	}
}

var errNoAnswer = errors.New("no answer")

// rig is a Pairer over a real database with everything around it played.
type rig struct {
	*Pairer
	db      *store.DB
	library *library
	logs    *logBuffer
	// Sending on these ends a wait of the Pairer: for the end of a code, for the
	// library to finish after a scan, for the old client to stop, and before the
	// next try of something.
	codeOver, finishOver, stopOver, tryAgain chan time.Time
	// paused gets the length of every wait before another try.
	paused chan time.Duration

	mu           sync.Mutex
	time         time.Time
	unlinked     []Creds
	unlinkErrors int // that many calls of unlink fail first
	onUnlink     func(creds Creds)
	stopped      []string
	stop         func(accountID string) error
	control      func(accountID string) (exists, known bool)
	onEnded      func(accountID string, state PairState)
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{
		db:         store.TestDB(t),
		library:    &library{scans: make(chan scan)},
		logs:       &logBuffer{},
		codeOver:   make(chan time.Time),
		finishOver: make(chan time.Time),
		stopOver:   make(chan time.Time),
		tryAgain:   make(chan time.Time),
		paused:     make(chan time.Duration, 100),
		time:       time.Unix(1735689600, 0),
		stop:       func(string) error { return nil },
		control:    func(string) (bool, bool) { return false, false },
	}
	r.Pairer = r.pairer()
	return r
}

// pairer is another Pairer on the same database, as after a restart. It pairs
// without a CleanIncomplete.
func (r *rig) pairer() *Pairer {
	p := NewPairer(r.db, r, r, "the name", r.pairingEnded, zerolog.New(r.logs))
	p.provision = r.library.provision
	p.unlink = r.unlink
	p.now = r.now
	p.after = r.after
	p.cleaned = true
	return p
}

func (r *rig) pairingEnded(accountID string, state PairState) {
	if r.onEnded != nil {
		r.onEnded(accountID, state)
	}
}

func (r *rig) now() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.time
}

func (r *rig) pass(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.time = r.time.Add(d)
}

func (r *rig) after(d time.Duration) <-chan time.Time {
	switch d {
	case codeLife:
		return r.codeOver
	case finishWithin:
		return r.finishOver
	case stopWithin:
		return r.stopOver
	}
	r.paused <- d
	return r.tryAgain
}

func (r *rig) unlink(_ context.Context, creds Creds) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.onUnlink != nil {
		r.onUnlink(creds)
	}
	r.unlinked = append(r.unlinked, creds)
	if r.unlinkErrors > 0 {
		r.unlinkErrors--
		return errNoAnswer
	}
	return nil
}

func (r *rig) Exists(_ context.Context, accountID string) (exists, known bool) {
	return r.control(accountID)
}

func (r *rig) Stop(accountID string) error {
	r.mu.Lock()
	r.stopped = append(r.stopped, accountID)
	r.mu.Unlock()
	return r.stop(accountID)
}

func (r *rig) start(t *testing.T, account string) PairState {
	t.Helper()
	s, err := r.Start(context.Background(), account)
	must(t, err)
	return s
}

func (r *rig) scan(t *testing.T, s scan) {
	t.Helper()
	send(t, r.library.scans, s, "a code to scan")
}

// pair starts a pairing, scans with d, and waits until all of it is over.
func (r *rig) pair(t *testing.T, account string, d *signalstore.DeviceData) PairState {
	t.Helper()
	r.start(t, account)
	r.scan(t, scan{device: d})
	r.settle(t)
	return r.State(account)
}

// settle waits until the Pairer does nothing any more.
func (r *rig) settle(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		r.work.Wait()
		close(done)
	}()
	waitFor(t, done, "the end of the pairing")
}

// waitState polls until the account's state is as wanted.
func (r *rig) waitState(t *testing.T, account, state, code string) PairState {
	t.Helper()
	deadline := time.Now().Add(patience)
	for {
		s := r.State(account)
		if s.State == state && s.Code == code {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("state = %+v, want %s %s", s, state, code)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitQR polls until the account's code is as wanted.
func (r *rig) waitQR(t *testing.T, account, qr string) {
	t.Helper()
	for deadline := time.Now().Add(patience); r.State(account).QR != qr; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("state = %+v, want the code %s", r.State(account), qr)
		}
	}
}

// waitForLock waits until something waits for the lock of a Signal account.
func (r *rig) waitForLock(t *testing.T) {
	t.Helper()
	store.TestWaitForLockWaiter(t, r.db, "advisory")
}

// linked gives the account a working link, with keys, made by a pairing.
func (r *rig) linked(t *testing.T, account string, d *signalstore.DeviceData) {
	t.Helper()
	if s := r.pair(t, account, d); s.State != StatePaired {
		t.Fatalf("state = %+v, want paired", s)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unlinked, r.stopped = nil, nil
}

func (r *rig) wantState(t *testing.T, s PairState, state, code string) {
	t.Helper()
	if s.State != state || s.Code != code || s.QR != "" {
		t.Errorf("state = %+v, want %s %q without a code to scan", s, state, code)
	}
}

func (r *rig) wantUnlinked(t *testing.T, want ...*signalstore.DeviceData) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var creds []Creds
	for _, d := range want {
		creds = append(creds, Creds{ACI: d.ACI, DeviceID: d.DeviceID, Password: d.Password})
	}
	if !slices.Equal(r.unlinked, creds) {
		t.Errorf("unlinked %v, want %v", r.unlinked, creds)
	}
}

func (r *rig) wantStopped(t *testing.T, want ...string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.stopped, want) {
		t.Errorf("stopped %v, want %v", r.stopped, want)
	}
}

// wantPassword checks which device's keys are stored; "" for none.
func (r *rig) wantPassword(t *testing.T, aci uuid.UUID, want string) {
	t.Helper()
	d, err := r.db.Signal().DeviceByACI(context.Background(), aci)
	must(t, err)
	got := ""
	if d != nil {
		got = d.Password
	}
	if got != want {
		t.Errorf("stored password = %q, want %q", got, want)
	}
}

// wantReady checks that the account has a finished link to the device.
func (r *rig) wantReady(t *testing.T, account string, d *signalstore.DeviceData) {
	t.Helper()
	b, err := r.db.ByAccount(context.Background(), account)
	must(t, err)
	if b.ACI != d.ACI || b.DeviceID != d.DeviceID || b.ReadyAt == nil || b.LoggedOutAt != nil {
		t.Errorf("binding = %+v, want a ready one of device %d", b, d.DeviceID)
	}
	r.wantPassword(t, d.ACI, d.Password)
}

// wantUnfinished checks that the device is stored, with a binding not ready.
func (r *rig) wantUnfinished(t *testing.T, account string, d *signalstore.DeviceData) {
	t.Helper()
	b, err := r.db.ByAccount(context.Background(), account)
	if err != nil || b.ACI != d.ACI || b.ReadyAt != nil {
		t.Errorf("binding = %+v, %v, want one that is not ready", b, err)
	}
	r.wantPassword(t, d.ACI, d.Password)
}

func (r *rig) wantNoBinding(t *testing.T, account string) {
	t.Helper()
	if b, err := r.db.ByAccount(context.Background(), account); !errors.Is(err, store.ErrNoBinding) {
		t.Errorf("binding = %+v, %v, want none", b, err)
	}
}

func (r *rig) exec(t *testing.T, statement string, args ...any) {
	t.Helper()
	store.TestExec(t, r.db, statement, args...)
}

// failOn makes every such change of the table fail, until the returned func is
// called. The event is what a trigger takes, such as INSERT OR UPDATE, and so is
// the condition.
func (r *rig) failOn(t *testing.T, event, table, condition string) (repair func()) {
	t.Helper()
	r.exec(t, `CREATE OR REPLACE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'made to fail'; END $$`)
	r.exec(t, `CREATE TRIGGER fail BEFORE `+event+` ON `+table+` FOR EACH ROW `+condition+` EXECUTE FUNCTION fail()`)
	return func() {
		t.Helper()
		r.exec(t, `DROP TRIGGER fail ON `+table)
	}
}
