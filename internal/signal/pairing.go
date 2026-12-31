package signal

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// The states of a pairing.
const (
	StatePending = "pending" // a code is, or is about to be, shown
	StateScanned = "scanned" // the phone has read it, the link is being made
	StatePaired  = "paired"
	StateFailed  = "failed" // the code of the state says why
	StateExpired = "expired"
)

// Why a pairing failed.
const (
	CodeAlreadyConnected = "already_connected"
	// CodeAlreadyConnectedExtraDevice: as above, and the device that Signal had
	// linked by then could not be removed yet. It becomes already_connected when
	// a later try succeeds.
	CodeAlreadyConnectedExtraDevice = "already_connected_extra_device"
	CodeOtherAccount                = "other_account"
	CodeSuspended                   = "suspended"
	CodeCancelled                   = "cancelled"
	CodeDeviceLimit                 = "device_limit"
	CodeInvalid                     = "code_invalid"
	CodeRateLimited                 = "rate_limited"
	CodeMissingCapability           = "missing_capability"
	CodeLinkFailed                  = "link_failed"
	// CodeCleaningUp: no pairing was started, because an earlier one of the
	// account is still being undone. That takes about 3 minutes at most.
	CodeCleaningUp = "cleaning_up"
	// CodeStarting: no pairing was started, because CleanIncomplete is not over yet.
	CodeStarting = "starting"
	// CodeStopping: no pairing was started, because the process is ending.
	CodeStopping = "stopping"
)

const (
	codeLife  = 45 * time.Second // as in Signal's own desktop app
	maxCodes  = 20
	stateKept = 10 * time.Minute
	// finishWithin is how long the library may take after a scan. It has no limit
	// of its own.
	finishWithin = 2 * time.Minute
	// stopWithin is how long stopping the old client may take.
	stopWithin      = 30 * time.Second
	unlinkTimeout   = 10 * time.Second
	databaseTimeout = 10 * time.Second
)

// retryPauses are the waits between the tries of something that must be undone.
var retryPauses = []time.Duration{5 * time.Second, 15 * time.Second, 40 * time.Second, time.Minute}

var (
	errCodeOver    = errors.New("nobody has scanned the code in time")
	errNobody      = errors.New("nobody has scanned any of the codes")
	errCancelled   = errors.New("cancelled")
	errNotFinished = errors.New("the link was not finished in time")
)

// PairState is where the pairing of an account stands. It is the zero value for
// an account without one.
type PairState struct {
	State string `json:"state"`
	// QR is what the phone has to scan, set only while pending. Whoever has it can
	// link a device: it is never logged.
	QR             string    `json:"qr,omitempty"`
	ExpiresAt      time.Time `json:"expires_at,omitzero"`
	ACI            uuid.UUID `json:"aci,omitzero"`
	Number         string    `json:"number,omitempty"`
	HistoryOffered bool      `json:"history_offered,omitempty"`
	Code           string    `json:"code,omitempty"`
	// Stopped is the account whose client a failed pairing has stopped. It is to be
	// started again.
	Stopped string `json:"-"`
}

// Control knows which accounts still exist. A *control.Client is one.
type Control interface {
	Exists(ctx context.Context, accountID string) (exists, known bool)
}

// Stopper stops the running Signal client of an account.
//
// Stop must wait until the client no longer uses its keys, which are replaced
// next, and return nil when none is running. It is called with the lock of the
// Signal account held, so it must not take that lock (store.DB.LockACI). It must
// return within 30 seconds: after that the pairing fails without it, and a later
// one may call Stop again while the first call still runs. A Stop that returns
// late must not affect a client started after it was called.
type Stopper interface {
	Stop(accountID string) error
}

// Pairer links Signal accounts to accounts of the control server, one attempt
// per account at a time.
type Pairer struct {
	db         *store.DB
	control    Control
	stopper    Stopper
	deviceName string
	ended      func(accountID string, state PairState)
	log        zerolog.Logger

	// Replaced by tests.
	provision     func(context.Context, signalstore.DeviceStore, string, bool) chan signalmeow.ProvisioningResponse
	unlink        func(context.Context, Creds) error
	now           func() time.Time
	after         func(time.Duration) <-chan time.Time
	cleanLockWait time.Duration

	// work counts the goroutines that are running.
	work sync.WaitGroup
	// closing is closed by Shutdown and CancelAll: nothing is tried again any more.
	closing chan struct{}

	mu       sync.Mutex
	cleaned  bool // CleanIncomplete is over
	closed   bool
	attempts map[string]*attempt // the last one of each account
}

// attempt is one pairing. state, ended and undoing are guarded by Pairer.mu.
type attempt struct {
	accountID string
	cancel    context.CancelFunc
	state     PairState
	ended     time.Time // zero while it runs
	// undoing: it has failed, and its row, not ready, is still there.
	undoing bool
	// ready is closed, by answered, once there is a code to show or the end.
	ready    chan struct{}
	answered func()
}

// NewPairer returns a Pairer whose devices are shown on the phone as deviceName.
//
// ended, unless nil, is called once for every attempt, however it ended, in a
// goroutine of its own: after the state is final and the lock of the Signal
// account is free. When a failed pairing has to be undone that can be minutes
// after the state was final. One code can still change after the call, without
// another call: already_connected_extra_device to already_connected.
func NewPairer(
	db *store.DB, control Control, stopper Stopper, deviceName string,
	ended func(accountID string, state PairState), log zerolog.Logger,
) *Pairer {
	return &Pairer{
		db: db, control: control, stopper: stopper, deviceName: deviceName, ended: ended, log: log,
		provision:     signalmeow.PerformProvisioning,
		unlink:        Unlink,
		now:           time.Now,
		after:         time.After,
		cleanLockWait: 5 * time.Second,
		closing:       make(chan struct{}),
		attempts:      make(map[string]*attempt),
	}
}

// Start begins a pairing and returns its state once there is a code to scan. If
// one is running for the account already, its state is returned. When ctx ends
// first, the state has no code yet and the pairing goes on. An error means that
// none was started, and so do the codes cleaning_up, starting and stopping, which
// State does not tell.
func (p *Pairer) Start(ctx context.Context, accountID string) (PairState, error) {
	suspended, err := p.db.Suspended(ctx, accountID)
	if err != nil {
		return PairState{}, err
	}
	a, refused := p.begin(accountID, suspended)
	if a == nil {
		return PairState{State: StateFailed, Code: refused}, nil
	}
	select {
	case <-a.ready:
	case <-ctx.Done():
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return a.state, nil
}

// begin returns the account's running attempt, or a new one, or the code that says
// why there can be none now.
func (p *Pairer) begin(accountID string, suspended bool) (a *attempt, refused string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, CodeStopping
	} else if !p.cleaned {
		return nil, CodeStarting
	}
	for id, a := range p.attempts {
		if p.forgotten(a) {
			delete(p.attempts, id)
		}
	}
	if a := p.attempts[accountID]; a != nil && a.undoing {
		return nil, CodeCleaningUp
	} else if a != nil && a.ended.IsZero() {
		return a, ""
	}
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	a = &attempt{
		accountID: accountID, cancel: cancel, state: PairState{State: StatePending},
		ready: ready, answered: sync.OnceFunc(func() { close(ready) }),
	}
	p.attempts[accountID] = a
	if suspended {
		p.endLocked(a, PairState{State: StateFailed, Code: CodeSuspended})
		p.work.Go(func() { p.tell(a) })
		cancel()
		return a, ""
	}
	p.work.Go(func() { p.run(ctx, a) })
	return a, ""
}

// State returns where the account's pairing stands. The outcome is kept for 10
// minutes after its end.
func (p *Pairer) State(accountID string) PairState {
	p.mu.Lock()
	defer p.mu.Unlock()
	a := p.attempts[accountID]
	if a == nil || p.forgotten(a) {
		return PairState{}
	}
	return a.state
}

func (p *Pairer) forgotten(a *attempt) bool {
	return !a.ended.IsZero() && !a.undoing && p.now().Sub(a.ended) >= stateKept
}

// Cancel ends the account's pairing if nobody has scanned a code yet. After the
// scan it does nothing: ending a reconnect half way would cost the account the
// link it has.
func (p *Pairer) Cancel(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.attempts[accountID]; a != nil {
		p.cancelLocked(a)
	}
}

func (p *Pairer) cancelLocked(a *attempt) {
	if a.state.State == StatePending {
		p.endLocked(a, PairState{State: StateFailed, Code: CodeCancelled})
		a.cancel()
	}
}

// Shutdown accepts no more pairings, cancels those nobody has scanned, and waits
// for the others, as long as ctx lasts. What could not be undone at the first try
// is left for the CleanIncomplete of the next process. When it returns nil, no
// pairing uses any keys.
func (p *Pairer) Shutdown(ctx context.Context) error {
	p.close(p.cancelLocked)
	done := make(chan struct{})
	go func() {
		p.work.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("end the pairings: %w", ctx.Err())
	}
}

// CancelAll is for a process that must end soon: it also cancels the pairings
// that were scanned. Shutdown then waits for them.
func (p *Pairer) CancelAll() {
	p.close(func(a *attempt) {
		p.cancelLocked(a)
		a.cancel()
	})
}

func (p *Pairer) close(end func(a *attempt)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.closing)
	}
	for _, a := range p.attempts {
		if a.ended.IsZero() {
			end(a)
		}
	}
}

// set changes the state of an attempt that is still running, and says whether
// it is.
func (p *Pairer) set(a *attempt, s PairState) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !a.ended.IsZero() {
		return false
	}
	a.state = s
	return true
}

// end sets the final state, unless the attempt has one, which it says.
func (p *Pairer) end(a *attempt, s PairState) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.endLocked(a, s)
}

func (p *Pairer) endLocked(a *attempt, s PairState) bool {
	if !a.ended.IsZero() {
		return false
	}
	a.state, a.ended = s, p.now()
	a.answered()
	return true
}

// run is one pairing from the first code to its end, whatever that is.
func (p *Pairer) run(ctx context.Context, a *attempt) {
	defer a.cancel()
	log := p.log.With().Str("account", logid.Short(a.accountID)).Logger()
	g := p.newGuard(a.accountID, log)
	defer p.work.Go(func() { p.tell(a) }) // after the release
	defer g.release()

	device, err := p.link(ctx, a, g)
	if err == nil {
		err = p.markReady(ctx, a.accountID)
	}
	if err != nil {
		a.cancel()
		p.fail(a, g, err, log)
		return
	}
	log.Info().Msg("Paired")
	p.end(a, PairState{
		State: StatePaired, ACI: device.ACI, Number: device.Number,
		HistoryOffered: device.EphemeralBackupKey != nil,
	})
	if g.old != nil {
		p.work.Go(func() { p.remove(*g.old, log) })
	}
}

// tell calls the hook with the final state.
func (p *Pairer) tell(a *attempt) {
	if p.ended == nil {
		return
	}
	p.mu.Lock()
	state := a.state
	p.mu.Unlock()
	p.ended(a.accountID, state)
}

func (p *Pairer) markReady(ctx context.Context, accountID string) error {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	return p.db.MarkReady(ctx, accountID)
}

// link shows one code after another until one is scanned and the library has
// finished with it. When it returns, the library no longer runs.
func (p *Pairer) link(ctx context.Context, a *attempt, g *guard) (device *signalstore.DeviceData, err error) {
	defer recovered(&err)
	for range maxCodes {
		device, err = p.tryCode(ctx, a, g)
		if !errors.Is(err, errCodeOver) {
			return device, err
		}
	}
	return nil, errNobody
}

func (p *Pairer) tryCode(ctx context.Context, a *attempt, g *guard) (*signalstore.DeviceData, error) {
	ctx, cancel := context.WithCancel(ctx)
	events := p.provision(ctx, g, p.deviceName, true)
	defer func() {
		cancel()
		for range events { // until the library has returned
		}
	}()
	var limit <-chan time.Time
	overdue := errCodeOver
	for {
		var event signalmeow.ProvisioningResponse
		var running bool
		select {
		case event, running = <-events:
		case <-limit:
			// A scan may have come at the same moment.
			select {
			case event, running = <-events:
			default:
				if overdue == errCodeOver {
					p.set(a, PairState{State: StatePending}) // the code is of no use any more
				}
				return nil, overdue
			}
		}
		switch {
		case !running:
			return nil, errors.New("the library ended without a result")
		case event.State == signalmeow.StateProvisioningURLReceived:
			if !p.set(a, PairState{State: StatePending, QR: event.ProvisioningURL, ExpiresAt: p.now().Add(codeLife)}) {
				return nil, errCancelled
			}
			a.answered()
			limit = p.after(codeLife)
		case event.State == signalmeow.StateProvisioningProcessingResponse:
			if !p.set(a, PairState{State: StateScanned}) {
				return nil, errCancelled
			}
			event.AllowContinue()
			limit, overdue = p.after(finishWithin), errNotFinished
		case event.State == signalmeow.StateProvisioningDataReceived:
			return event.ProvisioningData, nil
		default:
			if failure := (*web.PanicError)(nil); errors.As(event.Err, &failure) {
				logPanic(p.log, failure)
			}
			return nil, libraryError{event.Err}
		}
	}
}

// fail ends a pairing that did not succeed, and undoes what it has done: the
// account must not look connected, nor keep a device that nothing here uses.
func (p *Pairer) fail(a *attempt, g *guard, cause error, log zerolog.Logger) {
	ended := outcome(cause)
	log = log.With().Str("state", ended.State).Str("code", ended.Code).Logger()
	if g.linked == nil {
		if p.end(a, ended) { // else it was cancelled
			log.Warn().Str("cause", describe(cause)).Msg("Not paired")
		}
		return
	}
	log.Warn().Err(logid.Error(cause)).Msg("Not paired")
	ended.Stopped = g.stopped
	created := *g.linked
	unlinkCreated := func() error { return p.tryUnlink(created) }
	unlinkOld := sync.OnceFunc(func() {
		if g.old != nil {
			p.remove(*g.old, log)
		}
	})

	// Credentials that are only in memory go first: if the process ends, nobody
	// can unlink that device any more. Once the new keys are written those are the
	// old device's. The new device's are in its row, which stays until the device
	// is unlinked, for CleanIncomplete to find.
	written, stored := g.written, g.written
	if g.tried && !g.written {
		// The write may have succeeded and only its answer been lost.
		var err error
		written, err = p.holds(created)
		stored = written || err != nil
	}
	if written {
		unlinkOld()
	}
	unlinkErr := unlinkCreated()
	drop := func() error {
		found, err := p.drop(created)
		if found {
			unlinkOld()
		}
		return err
	}
	var dropErr error
	if stored && unlinkErr == nil {
		dropErr = drop()
	}
	if unlinkErr != nil && ended.Code == CodeAlreadyConnected {
		ended.Code = CodeAlreadyConnectedExtraDevice
	}
	p.endUndoing(a, ended, stored && (unlinkErr != nil || dropErr != nil))
	defer p.undone(a)

	// What failed is tried again. The new device's row, not ready, stays until its
	// device is unlinked or that is given up, about 3 minutes at most; a process
	// that starts meanwhile finishes the job with CleanIncomplete. The lock is held
	// as long, so another scan of the same Signal account waits.
	if unlinkErr != nil {
		retry := func() (over bool) {
			unlinked, over := p.again(unlinkErr, "unlink a device", log, unlinkCreated)
			if unlinked {
				p.extraDeviceGone(a)
			}
			return over
		}
		if !stored {
			p.work.Go(func() { retry() })
			return
		}
		if !retry() {
			return // the process ends, and the row is what the next one goes by
		}
		dropErr = drop()
	}
	if dropErr != nil {
		p.again(dropErr, "remove what a failed pairing left", log, drop)
	}
}

// endUndoing is end for an attempt that may still have to be undone.
func (p *Pairer) endUndoing(a *attempt, s PairState, undoing bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a.undoing = undoing
	p.endLocked(a, s)
}

func (p *Pairer) undone(a *attempt) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a.undoing = false
}

func (p *Pairer) extraDeviceGone(a *attempt) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a.state.Code == CodeAlreadyConnectedExtraDevice {
		a.state.Code = CodeAlreadyConnected
	}
}

// outcome is the final state of a pairing that ended with err.
func outcome(err error) PairState {
	if errors.Is(err, errNobody) {
		return PairState{State: StateExpired}
	}
	code := CodeLinkFailed
	var refused refusal
	var answer signalmeow.DeviceLinkError
	if errors.As(err, &refused) {
		code = string(refused)
	} else if errors.As(err, &answer) {
		switch answer.StatusCode {
		case 411:
			code = CodeDeviceLimit
		case 403:
			code = CodeInvalid
		case 429:
			code = CodeRateLimited
		case 409:
			code = CodeMissingCapability
		}
	}
	return PairState{State: StateFailed, Code: code}
}

// libraryError is what the library ended with. Before a device is linked its text
// may quote what Signal sent, the address that is in the QR code included.
type libraryError struct{ error }

func (e libraryError) Unwrap() error { return e.error }

// describe is the text for the log of an error that came before a device was
// linked. Of the library's it tells what is certain to quote nothing.
func describe(err error) string {
	var library libraryError
	if !errors.As(err, &library) {
		return logid.Error(err).Error()
	}
	var answer signalmeow.DeviceLinkError
	if errors.As(err, &answer) {
		return fmt.Sprintf("Signal answered %d", answer.StatusCode)
	}
	var network net.Error
	if errors.As(err, &network) {
		return logid.Error(network).Error()
	}
	for inner := library.error; inner != nil; inner = errors.Unwrap(inner) {
		err = inner
	}
	return fmt.Sprintf("the library failed with a %T", err)
}

// remove unlinks a device. It tries once, and again in the background.
func (p *Pairer) remove(creds Creds, log zerolog.Logger) {
	try := func() error { return p.tryUnlink(creds) }
	if err := try(); err != nil {
		p.work.Go(func() { p.again(err, "unlink a device", log, try) })
	}
}

func (p *Pairer) tryUnlink(creds Creds) error {
	ctx, cancel := context.WithTimeout(context.Background(), unlinkTimeout)
	defer cancel()
	return p.unlink(ctx, creds)
}

// again repeats what has failed with err, 4 times within 2 minutes, and says
// whether it succeeded. over is false when the process has begun to end instead.
func (p *Pairer) again(err error, what string, log zerolog.Logger, try func() error) (done, over bool) {
	for _, pause := range retryPauses {
		log.Warn().Err(logid.Error(err)).Msg("Could not " + what + ", trying again")
		select {
		case <-p.after(pause):
		case <-p.closing:
			return false, false
		}
		if err = try(); err == nil {
			return true, true
		}
	}
	log.Error().Err(logid.Error(err)).Msg("Could not " + what + ", given up")
	return false, true
}
