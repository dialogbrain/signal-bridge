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
)

const (
	codeLife  = 45 * time.Second // as in Signal's own desktop app
	maxCodes  = 20
	stateKept = 10 * time.Minute
	// finishWithin is how long the library may take after a scan. It has no limit
	// of its own.
	finishWithin    = 2 * time.Minute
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
}

// Control knows which accounts still exist. A *control.Client is one.
type Control interface {
	Exists(ctx context.Context, accountID string) (exists, known bool)
}

// Stopper stops the running Signal client of an account and waits until it no
// longer uses its keys. Without one running it does nothing.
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
	log        zerolog.Logger

	// Replaced by tests.
	provision     func(context.Context, signalstore.DeviceStore, string, bool) chan signalmeow.ProvisioningResponse
	unlink        func(context.Context, Creds) error
	now           func() time.Time
	after         func(time.Duration) <-chan time.Time
	cleanLockWait time.Duration

	// work counts the goroutines that are running.
	work sync.WaitGroup

	mu       sync.Mutex
	attempts map[string]*attempt // the last one of each account
}

// attempt is one pairing. state and ended are guarded by Pairer.mu.
type attempt struct {
	accountID string
	cancel    context.CancelFunc
	state     PairState
	ended     time.Time // zero while it runs
	// ready is closed, by answered, once there is a code to show or the end.
	ready    chan struct{}
	answered func()
}

// NewPairer returns a Pairer whose devices are shown on the phone as deviceName.
func NewPairer(db *store.DB, control Control, stopper Stopper, deviceName string, log zerolog.Logger) *Pairer {
	return &Pairer{
		db: db, control: control, stopper: stopper, deviceName: deviceName, log: log,
		provision:     signalmeow.PerformProvisioning,
		unlink:        Unlink,
		now:           time.Now,
		after:         time.After,
		cleanLockWait: 5 * time.Second,
		attempts:      make(map[string]*attempt),
	}
}

// Start begins a pairing and returns its state once there is a code to scan. If
// one is running for the account already, its state is returned. When ctx ends
// first, the state has no code yet and the pairing goes on. An error means that
// none was started.
func (p *Pairer) Start(ctx context.Context, accountID string) (PairState, error) {
	suspended, err := p.db.Suspended(ctx, accountID)
	if err != nil {
		return PairState{}, err
	}
	a := p.begin(accountID, suspended)
	select {
	case <-a.ready:
	case <-ctx.Done():
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return a.state, nil
}

// begin returns the account's running attempt, or a new one.
func (p *Pairer) begin(accountID string, suspended bool) *attempt {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, a := range p.attempts {
		if p.forgotten(a) {
			delete(p.attempts, id)
		}
	}
	if a := p.attempts[accountID]; a != nil && a.ended.IsZero() {
		return a
	}
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	a := &attempt{
		accountID: accountID, cancel: cancel, state: PairState{State: StatePending},
		ready: ready, answered: sync.OnceFunc(func() { close(ready) }),
	}
	p.attempts[accountID] = a
	if suspended {
		p.endLocked(a, PairState{State: StateFailed, Code: CodeSuspended})
		cancel()
		return a
	}
	p.work.Go(func() { p.run(ctx, a) })
	return a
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
	return !a.ended.IsZero() && p.now().Sub(a.ended) >= stateKept
}

// Cancel ends the account's pairing if nobody has scanned a code yet. After the
// scan it does nothing: ending a reconnect half way would cost the account the
// link it has.
func (p *Pairer) Cancel(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.attempts[accountID]; a != nil && a.state.State == StatePending {
		p.endLocked(a, PairState{State: StateFailed, Code: CodeCancelled})
		a.cancel()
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
	g := p.newGuard(a.accountID)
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
	log.Warn().Err(cause).Msg("Not paired")
	created := *g.linked
	dropped := g.written
	drop := func() error {
		found, err := p.drop(created)
		dropped = dropped || found
		return err
	}
	var dropErr error
	if g.tried {
		dropErr = drop()
	}
	unlinkErr := p.tryUnlink(created)
	if unlinkErr != nil && ended.Code == CodeAlreadyConnected {
		ended.Code = CodeAlreadyConnectedExtraDevice
	}
	p.end(a, ended)

	if unlinkErr != nil {
		p.work.Go(func() {
			if p.again(unlinkErr, "unlink a device", log, func() error { return p.tryUnlink(created) }) {
				p.extraDeviceGone(a)
			}
		})
	}
	// The lock is held until this has succeeded or is given up.
	if dropErr != nil {
		p.again(dropErr, "remove what a failed pairing left", log, drop)
	}
	if g.old != nil && dropped { // its keys are gone
		p.work.Go(func() { p.remove(*g.old, log) })
	}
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
		return err.Error()
	}
	var answer signalmeow.DeviceLinkError
	if errors.As(err, &answer) {
		return fmt.Sprintf("Signal answered %d", answer.StatusCode)
	}
	var network net.Error
	if errors.As(err, &network) {
		return network.Error()
	}
	for inner := library.error; inner != nil; inner = errors.Unwrap(inner) {
		err = inner
	}
	return fmt.Sprintf("the library failed with a %T", err)
}

// remove unlinks a device, trying again if necessary.
func (p *Pairer) remove(creds Creds, log zerolog.Logger) {
	try := func() error { return p.tryUnlink(creds) }
	if err := try(); err != nil {
		p.again(err, "unlink a device", log, try)
	}
}

func (p *Pairer) tryUnlink(creds Creds) error {
	ctx, cancel := context.WithTimeout(context.Background(), unlinkTimeout)
	defer cancel()
	return p.unlink(ctx, creds)
}

// again repeats what has failed with err, 4 times within 2 minutes, and says
// whether it succeeded.
func (p *Pairer) again(err error, what string, log zerolog.Logger, try func() error) bool {
	for _, pause := range retryPauses {
		log.Warn().Err(err).Msg("Could not " + what + ", trying again")
		<-p.after(pause)
		if err = try(); err == nil {
			return true
		}
	}
	log.Error().Err(err).Msg("Could not " + what + ", given up")
	return false
}

// drop removes the device's keys and its binding, if these are the keys that are
// stored, and says whether they were.
func (p *Pairer) drop(creds Creds) (found bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	stored, err := p.db.Signal().DeviceByACI(ctx, creds.ACI)
	if err != nil {
		return false, fmt.Errorf("read the device: %w", err)
	}
	if stored == nil || stored.Password != creds.Password {
		return false, nil
	}
	return true, p.forget(ctx, creds.ACI)
}

// forget deletes the keys and the binding of a Signal account. The caller holds
// its lock.
func (p *Pairer) forget(ctx context.Context, aci uuid.UUID) error {
	return p.db.Txn(ctx, func(ctx context.Context) error {
		bound, err := p.db.ByACI(ctx, aci)
		if err == nil {
			err = p.db.Unbind(ctx, bound.AccountID)
		}
		if err != nil && !errors.Is(err, store.ErrNoBinding) {
			return err
		}
		if err := p.db.Signal().DeleteDevice(ctx, &signalstore.DeviceData{ACI: aci}); err != nil {
			return fmt.Errorf("delete the keys: %w", err)
		}
		return nil
	})
}

// CleanIncomplete removes what pairings left that ended with the process: every
// binding that is not ready, with its device and keys. Call it when the process
// starts, before anything is connected. It goes on after an error and returns all
// of them.
func (p *Pairer) CleanIncomplete(ctx context.Context) error {
	bindings, err := p.db.List(ctx)
	if err != nil {
		return err
	}
	var failed []error
	for _, b := range bindings {
		if b.ReadyAt == nil {
			if err := p.clean(ctx, b.ACI); err != nil {
				failed = append(failed, fmt.Errorf("clean up after a pairing: %w", err))
			}
		}
	}
	return errors.Join(failed...)
}

func (p *Pairer) clean(ctx context.Context, aci uuid.UUID) error {
	log := p.log.With().Str("aci", logid.Short(aci.String())).Logger()
	lockCtx, cancel := context.WithTimeout(ctx, p.cleanLockWait)
	defer cancel()
	unlock, err := p.db.LockACI(lockCtx, aci)
	if err != nil {
		if ctx.Err() == nil && lockCtx.Err() != nil {
			log.Warn().Msg("Unfinished pairing left alone: another process holds it")
			return nil
		}
		return err
	}
	defer unlock()
	// It may have been finished, or removed, before the lock was free.
	b, err := p.db.ByACI(ctx, aci)
	if errors.Is(err, store.ErrNoBinding) || err == nil && b.ReadyAt != nil {
		return nil
	} else if err != nil {
		return err
	}
	stored, err := p.db.Signal().DeviceByACI(ctx, aci)
	if err != nil {
		log.Warn().Err(err).Msg("Device of an unfinished pairing not readable")
	} else if stored != nil {
		if err := p.tryUnlink(credsOf(&stored.DeviceData)); err != nil {
			log.Error().Err(err).Msg("Device of an unfinished pairing not unlinked: it stays in the phone's list")
		}
	}
	return p.forget(ctx, aci)
}
