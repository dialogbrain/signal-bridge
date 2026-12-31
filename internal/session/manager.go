// Package session keeps the Signal clients of all accounts: which of them run,
// when they start again, and how an account ends.
package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/source"
	"github.com/dialogbrain/signal-bridge/internal/spool"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

var (
	// ErrUnknownAccount: the account is not linked to a Signal account.
	ErrUnknownAccount = store.ErrNoBinding
	// ErrNotReady: the account's pairing has not ended well, or not yet.
	ErrNotReady = errors.New("the account's pairing is not finished")
	// ErrLoggedOut: the link is gone, the account needs a new pairing.
	ErrLoggedOut = errors.New("the account is logged out")
	// ErrSuspended: the account is suspended.
	ErrSuspended = store.ErrSuspended
	// ErrPairing: a pairing of the account is running.
	ErrPairing = errors.New("a pairing of the account is running")
	// ErrNotStopped: the client still runs. No other one is started for the account
	// until it has ended, which it does by itself as soon as it can.
	ErrNotStopped = errors.New("the Signal client does not stop")
	// ErrBusy: somebody else is working on the link, a pairing for one.
	ErrBusy = errors.New("the link of the account is being worked on")
	// ErrStarting: RestoreAll has not begun to connect accounts yet.
	ErrStarting = errors.New("the bridge is starting")
	// ErrShutdown: the process is ending.
	ErrShutdown = errors.New("the bridge is shutting down")

	errOtherLink = errors.New("the account was linked to another Signal account meanwhile")
)

const (
	// stopWithin is less than the 30 seconds a pairing waits for Stop.
	stopWithin      = 25 * time.Second
	databaseTimeout = 10 * time.Second
	// lockTimeout is how long the lock of a Signal account is waited for. A pairing
	// can hold it for minutes.
	lockTimeout   = 10 * time.Second
	unlinkTimeout = 10 * time.Second

	restoreAtOnce = 5
	// settleWithin is how long the restoring of an account may keep others waiting.
	settleWithin = 30 * time.Second
)

// Sender delivers the stored events. A *deliver.Sender is one.
type Sender interface {
	Start(accountID string)
	Stop(accountID string)
	Wake(accountID string)
	Release(accountID string)
	StopAll(ctx context.Context) error
	Prune(ctx context.Context) error
}

// Intake stores events for delivery. A *deliver.Intake is one.
type Intake interface {
	Accept(ctx context.Context, e store.Event) bool
}

// Control knows which accounts still exist. A *control.Client is one.
type Control interface {
	Exists(ctx context.Context, accountID string) (exists, known bool)
}

// Deps is what a Manager works with.
type Deps struct {
	DB      *store.DB
	Sender  Sender
	Intake  Intake
	Control Control
	// Factory makes the clients.
	Factory signal.Factory
	// Handle takes an event of an account's client and says whether it is stored.
	// ctx ends when the client is being stopped, which waits for Handle to return.
	Handle func(ctx context.Context, accountID string, e events.SignalEvent) bool
	// PairState, CleanIncomplete and CancelPairing are those of the signal.Pairer, which needs the
	// Manager to be made and so comes after it.
	PairState       func(accountID string) signal.PairState
	CleanIncomplete func(ctx context.Context) error
	// CancelPairing ends the account's pairing if nobody has scanned the code yet, and
	// does nothing otherwise.
	CancelPairing func(accountID string)
	// StopPairings ends those nobody has scanned and waits for the others.
	StopPairings func(ctx context.Context) error
	// Unlink removes a device from its Signal account.
	Unlink func(ctx context.Context, creds signal.Creds) error
	// Media fetches the files accounts have received. Sources fetches those that are to
	// be sent, into the Spool.
	Media   *signal.Media
	Sources *source.Sources
	Spool   *spool.Dir
	// HistoryRef makes the references of the files in a history: that of signal.MediaRefs.
	HistoryRef func(aci uuid.UUID, p *signalpb.AttachmentPointer, plainHash []byte) string
	// Now and After are the clock; nil means the real one.
	Now   func() time.Time
	After func(time.Duration) <-chan time.Time
	Log   zerolog.Logger
}

// Manager runs at most one Signal client per account.
//
// Every client belongs to a run, a goroutine that connects it, watches it and
// stops it. A run that replaces another first waits until that one's client has
// stopped, however long it takes: that is what keeps two clients from ever using
// the same keys.
//
// Locks, in the order they are taken:
//
//  1. the operation lock of an account (account.op; of two accounts, the lower
//     id first). It makes operations of several steps, such as a logout, one
//     after the other.
//  2. the lock of the Signal account (store.DB.LockACI). Whoever starts a client
//     or changes its keys holds it. A pairing holds it too, for minutes.
//  3. Manager.mu, only for moments, and the Sender's own.
//
// A pairing calls Stop with 2 held, so Stop takes no operation lock. A run takes
// 2 but never 1, and gives up waiting for it when it is stopped: an operation
// that holds both can wait for a run to end.
type Manager struct {
	Deps

	mu       sync.Mutex
	accounts map[string]*account
	started  bool // operations are accepted
	restored bool // see Restored
	closed   bool
	// operations counts those that have begun and not ended, sends too. idle, unless
	// nil, is closed when there are none.
	operations int
	idle       chan struct{}
	// over is closed at the end of Shutdown.
	over    chan struct{}
	endOnce sync.Once

	sends queue
	// uploads has an element for each file that is being fetched and uploaded.
	uploads chan struct{}
	// working ends at the beginning of Shutdown, and with it the fetching of files.
	working context.Context
	endWork context.CancelFunc
	// missing and sent are guarded by mu. sent counts the sends by their final outcome.
	missing map[chatOf]noSuchRevision
	sent    map[string]uint64

	// unlinkFailed is used by the reaper's goroutine only.
	unlinkFailed map[string]unlinkFailure

	// builds has an element for each history events are being made of.
	builds chan struct{}
	// sweeping lets one goroutine at a time remove old history.
	sweeping sync.Mutex
	// historyPage is historyItems. Replaced by tests.
	historyPage int

	// rebind is DB.Rebind. Replaced by tests.
	rebind func(ctx context.Context, from, to string) error
}

// account is what is remembered of an account while the process lives, as long as
// there is something. All but op is guarded by Manager.mu.
type account struct {
	op    sync.Mutex
	users int // operations that hold op or wait for it
	// wanted: the account should be connected. It stays true when only a pairing
	// has stopped the client.
	wanted bool
	// off: Disconnect was called, and nobody has asked for a connection since.
	off       bool
	run       *run // the last one, nil when it has ended
	lastError *LastError
}

// New returns a Manager with no account connected: see RestoreAll.
func New(deps Deps) *Manager {
	if deps.Now == nil {
		deps.Now = time.Now
	}
	if deps.After == nil {
		deps.After = time.After
	}
	working, endWork := context.WithCancel(context.Background())
	return &Manager{
		Deps:         deps,
		uploads:      make(chan struct{}, maxUploads),
		builds:       make(chan struct{}, maxBuilds),
		historyPage:  historyItems,
		working:      working,
		endWork:      endWork,
		accounts:     make(map[string]*account),
		over:         make(chan struct{}),
		missing:      make(map[chatOf]noSuchRevision),
		sent:         make(map[string]uint64),
		unlinkFailed: make(map[string]unlinkFailure),
		rebind:       deps.DB.Rebind,
	}
}

// begin starts an operation on the accounts: it takes the operation lock of each.
// It fails before RestoreAll, and at shutdown, which waits for the operations that
// have begun.
func (m *Manager) begin(accountIDs ...string) (end func(), err error) {
	slices.Sort(accountIDs)
	accountIDs = slices.Compact(accountIDs)
	var locked []*account
	m.mu.Lock()
	m.operations++
	for _, id := range accountIDs {
		a := m.accounts[id]
		if a == nil {
			a = &account{}
			m.accounts[id] = a
		}
		a.users++
		locked = append(locked, a)
	}
	m.mu.Unlock()
	for _, a := range locked {
		a.op.Lock()
	}
	end = func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for i, a := range locked {
			a.op.Unlock()
			a.users--
			m.tidy(accountIDs[i])
		}
		m.operationEnded()
	}
	m.mu.Lock()
	started, closed := m.started, m.closed
	m.mu.Unlock()
	switch {
	case closed:
		err = ErrShutdown
	case !started:
		err = ErrStarting
	default:
		return end, nil
	}
	end()
	return nil, err
}

// Ready fails with ErrStarting for as long as no operation is accepted. Until then another
// process can still be working for the accounts, and State and Health, which answer all the
// same, know nothing of that.
func (m *Manager) Ready() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started {
		return ErrStarting
	}
	return nil
}

// Restored says whether RestoreAll has found the accounts, delivers their events, and has begun
// to connect them.
func (m *Manager) Restored() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.restored
}

// operationEnded needs Manager.mu.
func (m *Manager) operationEnded() {
	if m.operations--; m.operations == 0 && m.idle != nil {
		close(m.idle)
		m.idle = nil
	}
}

// tidy drops the account's record when there is nothing in it. It needs
// Manager.mu.
func (m *Manager) tidy(accountID string) {
	a := m.accounts[accountID]
	if a != nil && a.users == 0 && a.run == nil && !a.wanted && !a.off && a.lastError == nil {
		delete(m.accounts, accountID)
	}
}

// forget clears what is remembered of an account that has no link any more. The
// caller holds the operation lock.
func (m *Manager) forget(accountID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.accounts[accountID]
	a.wanted, a.off, a.lastError = false, false, nil
}

// lockACI takes the lock of a Signal account, or fails with ErrBusy when that takes too
// long.
func (m *Manager) lockACI(ctx context.Context, aci uuid.UUID) (unlock func(), err error) {
	return m.lockACIWithin(ctx, aci, lockTimeout)
}

func (m *Manager) lockACIWithin(ctx context.Context, aci uuid.UUID, within time.Duration) (unlock func(), err error) {
	limited, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	unlock, err = m.DB.LockACI(limited, aci)
	if err != nil && limited.Err() != nil && ctx.Err() == nil {
		err = fmt.Errorf("%w: %w", ErrBusy, err)
	}
	return unlock, err
}

func (m *Manager) binding(ctx context.Context, accountID string) (*store.Binding, error) {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	return m.DB.ByAccount(ctx, accountID)
}

// readyBinding returns the account's binding, ErrUnknownAccount or ErrNotReady.
func (m *Manager) readyBinding(accountID string) (*store.Binding, error) {
	b, err := m.binding(context.Background(), accountID)
	if err != nil {
		return nil, err
	} else if b.ReadyAt == nil {
		return nil, ErrNotReady
	}
	return b, nil
}

// connectable returns the account's binding, or why it cannot be connected.
func (m *Manager) connectable(ctx context.Context, accountID string) (*store.Binding, error) {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	b, err := m.DB.ByAccount(ctx, accountID)
	if err != nil {
		return nil, err
	}
	suspended, err := m.DB.Suspended(ctx, accountID)
	switch {
	case err != nil:
		return nil, err
	case suspended:
		return nil, ErrSuspended
	case b.LoggedOutAt != nil:
		return nil, ErrLoggedOut
	case b.ReadyAt == nil:
		return nil, ErrNotReady
	}
	return b, nil
}

// refused says whether err is an answer of connectable, and not a failure to
// find out.
func refused(err error) bool {
	return errors.Is(err, ErrUnknownAccount) || errors.Is(err, ErrSuspended) ||
		errors.Is(err, ErrLoggedOut) || errors.Is(err, ErrNotReady)
}

// RestoreAll makes the state of the database true again when the process starts:
// it removes what unfinished pairings left, settles the sends that were cut off, counts what
// the process before has died of,
// starts delivering what waits, and connects every account that was linked, a few at
// a time. It returns when each has been tried once; those that failed are tried again
// in the background. No operation on an account is accepted before it has begun to
// connect them. A failing database is waited for. An error means that ctx has ended before all
// accounts were found and tried.
func (m *Manager) RestoreAll(ctx context.Context) error {
	if err := m.CleanIncomplete(ctx); err != nil {
		m.Log.Error().Err(logid.Error(err)).Msg("Unfinished pairings are not all removed")
	}
	if err := m.interruptSends(ctx); err != nil {
		return err
	}
	if err := m.countCrashes(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	m.started = true
	m.mu.Unlock()
	var bindings []store.Binding
	var waiting []string
	err := m.untilItWorks(ctx, "The accounts are not found, trying again", func(ctx context.Context) (err error) {
		bindings, waiting, err = m.listAll(ctx)
		return err
	})
	if err != nil {
		return err
	}
	for _, b := range bindings {
		m.startSender(b.AccountID)
	}
	for _, id := range waiting {
		m.startSender(id)
	}
	m.mu.Lock()
	m.restored = true
	m.mu.Unlock()

	var restoring sync.WaitGroup
	defer restoring.Wait()
	slots := make(chan struct{}, restoreAtOnce)
	for _, b := range bindings {
		if b.ReadyAt == nil || b.LoggedOutAt != nil {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		restoring.Go(func() {
			defer func() { <-slots }()
			m.restore(ctx, b.AccountID)
		})
	}
	return nil
}

// countCrashes counts what the process before was working on when it died, if it has. It tries
// until it can: nothing may be worked on before.
func (m *Manager) countCrashes(ctx context.Context) error {
	return m.untilItWorks(ctx, "What was in work is not counted, trying again", func(ctx context.Context) error {
		n, err := m.DB.CountCrashes(ctx)
		if err == nil && n > 0 {
			m.Log.Warn().Int64("envelopes", n).Msg("The process before has died while it worked on something")
		}
		return err
	})
}

// untilItWorks repeats a short step of the start for as long as the database fails. It returns
// an error only when ctx has ended.
func (m *Manager) untilItWorks(ctx context.Context, failed string, step func(ctx context.Context) error) error {
	for failures := 0; ; failures++ {
		attempt, cancel := context.WithTimeout(ctx, databaseTimeout)
		err := step(attempt)
		cancel()
		if err == nil {
			return nil
		}
		m.Log.Error().Err(logid.Error(err)).Msg(failed)
		select {
		case <-m.After(pause(failures)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// restore starts the account's client and waits until its first try is over. A
// suspended account's run ends by itself.
func (m *Manager) restore(ctx context.Context, accountID string) {
	end, err := m.begin(accountID)
	if err != nil {
		return
	}
	r, err := m.startRun(accountID)
	end()
	if err != nil {
		return
	}
	select {
	case <-r.settled:
	case <-m.After(settleWithin):
	case <-ctx.Done():
	}
}

// Connect connects the account and keeps it connected. It does not wait for the
// connection, but ends the pause between two tries. It returns nil when the
// account is connected, or being connected, already, and otherwise may refuse with ErrUnknownAccount, ErrNotReady,
// ErrLoggedOut or ErrSuspended.
func (m *Manager) Connect(accountID string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	return m.connect(accountID)
}

// connect is Connect for a caller that holds the operation lock.
func (m *Manager) connect(accountID string) error {
	if _, err := m.connectable(context.Background(), accountID); err != nil {
		return err
	}
	_, err := m.startRun(accountID)
	return err
}

// Disconnect closes the account's connection and keeps its link. That holds
// until the next Connect, or until the process starts again: RestoreAll connects
// the account like any other. What has to last is a Suspend. It fails with
// ErrNotStopped, or with ErrUnknownAccount when there was nothing to disconnect.
func (m *Manager) Disconnect(accountID string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	m.mu.Lock()
	m.accounts[accountID].off = true
	m.mu.Unlock()
	if err := m.disconnect(accountID); err != nil {
		return err
	}
	// Whether the database can be asked makes no difference to a client that has stopped.
	if _, err := m.binding(context.Background(), accountID); errors.Is(err, ErrUnknownAccount) {
		m.forget(accountID)
		return err
	}
	return nil
}

// disconnect is Disconnect for a caller that holds the operation lock.
func (m *Manager) disconnect(accountID string) error {
	m.mu.Lock()
	m.accounts[accountID].wanted = false
	m.mu.Unlock()
	return m.Stop(accountID)
}

// Stop stops the account's client for a pairing that is about to replace its
// keys; PairingEnded starts it again. It returns nil when the client no longer
// uses its keys, or none was running, and ErrNotStopped after 25 seconds.
//
// It concerns only the runs there are when it is called: one that starts later,
// even while Stop still waits, is not touched.
func (m *Manager) Stop(accountID string) error {
	m.mu.Lock()
	var r *run
	if a := m.accounts[accountID]; a != nil && a.run != nil {
		r = a.run
		r.cancel()
	}
	m.mu.Unlock()
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return nil
	case <-m.After(stopWithin):
		return ErrNotStopped
	}
}

// PairingEnded is the hook of the signal.Pairer for the end of a pairing. A
// paired account is connected; after a failure the client that ran before the
// pairing is started again, if the pairing had stopped it: the account's own, or
// that of the account whose Signal account it was about to take over.
func (m *Manager) PairingEnded(accountID string, state signal.PairState) {
	m.pairingEnded(accountID, state)
	if state.State != signal.StatePaired && state.Stopped != "" {
		m.bringBack(state.Stopped)
	}
}

func (m *Manager) pairingEnded(accountID string, state signal.PairState) {
	end, err := m.begin(accountID)
	if err != nil {
		return
	}
	defer end()
	m.mu.Lock()
	a := m.accounts[accountID]
	paired := state.State == signal.StatePaired
	if paired {
		a.lastError = nil // of the old link
	}
	connect := paired || a.wanted
	m.mu.Unlock()
	if paired {
		m.startSender(accountID)
	}
	if connect {
		_, _ = m.startRun(accountID) // which fails only at shutdown
	}
}

// Reconnect stops the account's client and connects it anew, in the background.
// Calls that come before the new connection is
// begun count as one, and an account that is not connected stays so.
func (m *Manager) Reconnect(accountID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := m.accounts[accountID]; a != nil && a.run != nil {
		select {
		case a.run.restart <- struct{}{}:
		default:
		}
	}
}

// Get returns the account's client, if one runs. It may be without a connection
// for the moment: see State. It must be asked for anew for every use.
func (m *Manager) Get(accountID string) (signal.Client, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := m.accounts[accountID]; a != nil && a.run != nil && a.run.client != nil {
		return a.run.client, true
	}
	return nil, false
}

// Confirm records that the control server keeps the account. From then on its
// events are delivered.
func (m *Manager) Confirm(accountID string) error {
	end, err := m.begin(accountID)
	if err != nil {
		return err
	}
	defer end()
	return m.confirm(accountID)
}

func (m *Manager) confirm(accountID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	if err := m.DB.Confirm(ctx, accountID); err != nil {
		return err
	}
	m.Sender.Wake(accountID)
	return nil
}

// Shutdown stops every client, all at once, ends the pairings, waits for the
// operations that have begun, and stops the sender. Nothing is started any more.
// When ctx ends first, its error is returned and what still runs goes on
// stopping. When it returns nil, nothing uses any keys.
func (m *Manager) Shutdown(ctx context.Context) error {
	defer m.endOnce.Do(func() { close(m.over) })
	m.endWork()
	m.mu.Lock()
	m.closed = true
	running := make(map[string]*run)
	for id, a := range m.accounts {
		if a.run != nil {
			a.run.cancel()
			running[id] = a.run
		}
	}
	var idle chan struct{} // nil when there is nothing to wait for
	if m.operations > 0 {
		if m.idle == nil {
			m.idle = make(chan struct{})
		}
		idle = m.idle
	}
	m.mu.Unlock()
	pairings := make(chan error, 1)
	go func() { pairings <- m.StopPairings(ctx) }()
	var failed error
	for id, r := range running {
		select {
		case <-r.done:
		case <-ctx.Done():
			m.Log.Error().Str("account", logid.Short(id)).Msg("The Signal client did not stop before the end")
			failed = fmt.Errorf("stop the Signal clients: %w", ctx.Err())
		}
	}
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
			m.Log.Error().Msg("An operation did not end before the end")
			failed = fmt.Errorf("end the operations: %w", ctx.Err())
		}
	}
	return errors.Join(failed, <-pairings, m.Sender.StopAll(ctx))
}

// startSender starts delivering the account's events, unless the process ends.
func (m *Manager) startSender(accountID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.Sender.Start(accountID)
	}
}
