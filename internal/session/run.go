package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	firstPause = 5 * time.Second
	maxPause   = 5 * time.Minute
	// steadyAfter is how long a connection must have lasted for the pauses to start
	// from the first again.
	steadyAfter = time.Minute
)

// run keeps one account connected, with one client after another, until it is
// stopped or the link has ended.
type run struct {
	accountID string
	log       zerolog.Logger
	// ctx ends when the run has to stop.
	ctx    context.Context
	cancel context.CancelFunc
	// restart asks for a new client in place of the one that runs.
	restart chan struct{}
	// asked tells that startRun was called, with Manager.mu held, while this run was
	// there but not connected. It ends a pause, and what the run has read before may
	// be out of date.
	asked chan struct{}
	// settled is closed, by settle, when the first client has connected or failed.
	settled chan struct{}
	settle  func()
	// done is closed when no client of this run, or of one before it, is left.
	done chan struct{}

	// Guarded by Manager.mu. previous is the run this one replaces and waits for.
	// client is there while it may be used.
	previous  *run
	client    signal.Client
	connected bool
}

// startRun returns the account's run, a new one if none runs or the last one is
// stopping. It fails only at shutdown. The caller holds the operation lock.
func (m *Manager) startRun(accountID string) (*run, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrShutdown
	}
	a := m.accounts[accountID]
	a.wanted, a.off = true, false
	if a.run != nil && a.run.ctx.Err() == nil {
		if !a.run.connected {
			select {
			case a.run.asked <- struct{}{}:
			default:
			}
		}
		return a.run, nil
	}
	settled := make(chan struct{})
	r := &run{
		accountID: accountID,
		log:       m.Log.With().Str("account", logid.Short(accountID)).Logger(),
		restart:   make(chan struct{}, 1),
		asked:     make(chan struct{}, 1),
		settled:   settled,
		settle:    sync.OnceFunc(func() { close(settled) }),
		done:      make(chan struct{}),
		previous:  a.run,
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	a.run = r
	go m.keep(r)
	return r, nil
}

// failure is a reason to try again later, with the code that tells of it.
type failure struct {
	code string
	err  error
}

func (f failure) Error() string { return f.err.Error() }
func (f failure) Unwrap() error { return f.err }

var (
	errRestart   = errors.New("a new connection was asked for")
	errLoggedOut = errors.New("Signal no longer accepts the device")
	errEnded     = errors.New("the connection has ended")
)

func (m *Manager) keep(r *run) {
	defer m.finish(r)
	m.awaitPrevious(r)
	for failures := 0; r.ctx.Err() == nil; failures++ {
		steady, err := m.connection(r)
		r.settle()
		switch {
		case r.ctx.Err() != nil:
			return
		case err == nil || refused(err):
			if !m.giveUp(r) {
				failures = -1
				continue
			}
			if err == nil {
				err = ErrLoggedOut
			}
			r.log.Info().Err(err).Msg("The account cannot be connected")
			return
		}
		code := CodeStuck
		var f failure
		if errors.As(err, &f) {
			code = f.code
		}
		m.setError(r.accountID, code)
		r.log.Warn().Err(logid.Error(err)).Str("code", code).Msg("Connection given up, making a new one")
		if errors.Is(err, errRestart) {
			failures = -1
			continue
		}
		if steady {
			failures = 0
		}
		select {
		case <-m.After(pause(failures)):
		case <-r.asked:
		case <-r.ctx.Done():
		}
	}
}

// giveUp ends a run whose account cannot be connected, unless a connection was
// asked for since the run looked. A later startRun makes another run.
func (m *Manager) giveUp(r *run) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-r.asked:
		return false
	default:
	}
	r.cancel()
	if a := m.accounts[r.accountID]; a.run == r {
		a.wanted = false
	}
	return true
}

// pause is the wait after a number of earlier failures in a row: 5, 10, 20, 40,
// 80, 160 and from then on 300 seconds.
func pause(failures int) time.Duration {
	return min(firstPause<<min(failures, 6), maxPause)
}

func (m *Manager) awaitPrevious(r *run) {
	m.mu.Lock()
	previous := r.previous
	m.mu.Unlock()
	if previous == nil {
		return
	}
	<-previous.done
	m.mu.Lock()
	r.previous = nil
	m.mu.Unlock()
}

func (m *Manager) finish(r *run) {
	m.mu.Lock()
	if a := m.accounts[r.accountID]; a.run == r {
		a.run = nil
		m.tidy(r.accountID)
	}
	m.mu.Unlock()
	r.settle()
	close(r.done)
}

// connection is the life of one client. When it returns, the client has stopped.
// The error is nil when the device was logged out and that is recorded; steady
// says that the client was connected for a while.
func (m *Manager) connection(r *run) (steady bool, err error) {
	select {
	case <-r.restart: // the new connection is what was asked for
	default:
	}
	select {
	case <-r.asked: // before anything is read
	default:
	}
	c, b, err := m.open(r)
	if err == nil {
		steady, err = m.watch(r, c)
		m.close(r, c)
	}
	if errors.Is(err, errLoggedOut) {
		return steady, m.recordLoggedOut(r.ctx, r.accountID, b)
	}
	return steady, err
}

// openClient is a client that was connected, and what belongs to it.
type openClient struct {
	client   signal.Client
	statuses <-chan signal.Status
	handler  *handler
	// disconnect ends the context the client was connected with.
	disconnect context.CancelFunc
	// endHistory ends followHistory, and historyOver is closed when it has ended.
	endHistory  context.CancelFunc
	historyOver chan struct{}
}

// open makes the account's client and connects it. The lock of the Signal account
// keeps a pairing from replacing the keys just then; a later one finds the run,
// and stops it.
func (m *Manager) open(r *run) (*openClient, *store.Binding, error) {
	b, err := m.connectable(r.ctx, r.accountID)
	if err != nil {
		return nil, nil, err
	}
	unlock, err := m.lockACI(r.ctx, b.ACI)
	if err != nil {
		return nil, nil, err
	}
	defer unlock()
	aci := b.ACI
	if b, err = m.connectable(r.ctx, r.accountID); err != nil {
		return nil, nil, err
	} else if b.ACI != aci {
		return nil, nil, errOtherLink
	}
	ctx, cancel := context.WithTimeout(r.ctx, databaseTimeout)
	defer cancel()
	device, err := m.DB.Signal().DeviceByACI(ctx, b.ACI)
	if err != nil {
		return nil, nil, fmt.Errorf("read the keys: %w", err)
	} else if device == nil {
		return nil, b, errLoggedOut // without keys only a new pairing helps
	}

	c := &openClient{handler: newHandler(func(ctx context.Context, e events.SignalEvent) bool {
		return m.Handle(ctx, r.accountID, e)
	})}
	if c.client, err = m.Factory(r.accountID, device, c.handler.handle); err != nil {
		c.handler.close()
		return nil, nil, failure{CodeProtocol, err}
	}
	// A stop ends a Connect that hangs, but not a connection: that one is closed in
	// order, by the client's Stop.
	life, disconnect := context.WithCancel(context.WithoutCancel(r.ctx))
	c.disconnect = disconnect
	connecting := context.AfterFunc(r.ctx, disconnect)
	c.statuses, err = c.client.Connect(life)
	connecting()
	if err != nil {
		disconnect()
		c.handler.close()
		return nil, nil, failure{CodeNetwork, err}
	}
	m.mu.Lock()
	r.client = c.client
	m.mu.Unlock()
	following, endHistory := context.WithCancel(context.Background())
	c.endHistory, c.historyOver = endHistory, make(chan struct{})
	go func() {
		defer close(c.historyOver)
		m.followHistory(following, r.log, r.accountID, c.client, device.EphemeralBackupKey != nil)
	}()
	return c, b, nil
}

// watch follows the client's connection until the client has to be stopped, and
// returns why.
func (m *Manager) watch(r *run, c *openClient) (steady bool, err error) {
	var since time.Time // zero while not connected
	note := func() {
		steady = steady || !since.IsZero() && m.Now().Sub(since) >= steadyAfter
		since = time.Time{}
	}
	for {
		var s signal.Status
		var open bool
		select {
		case <-r.ctx.Done():
			return false, r.ctx.Err()
		case <-r.restart:
			return false, failure{CodeStuck, errRestart}
		case s, open = <-c.statuses:
		}
		m.setConnected(r, open && s.Event == signal.Connected)
		if open && s.Event == signal.Connected {
			if since.IsZero() {
				since = m.Now()
			}
			r.log.Info().Msg("Connected to Signal")
			r.settle()
			continue
		}
		note()
		switch {
		case !open:
			return steady, failure{CodeNetwork, errEnded}
		case s.Event == signal.Disconnected:
			m.setError(r.accountID, CodeNetwork)
			r.log.Warn().Err(logid.Error(s.Err)).Msg("Connection to Signal lost, the client is connecting again")
		case s.Event == signal.LoggedOut:
			return steady, errLoggedOut
		case s.Event == signal.Failed:
			return steady, failure{CodeNetwork, statusError(s)}
		case s.Event == signal.NotStored:
			return steady, failure{CodeStorage, statusError(s)}
		default:
			return steady, failure{CodeProtocol, statusError(s)}
		}
	}
}

func statusError(s signal.Status) error {
	if s.Err == nil {
		return errEnded
	}
	return s.Err
}

func (m *Manager) setConnected(r *run, connected bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r.connected = connected
}

// close stops the client and returns when it has stopped, none of its events is being
// handled, and nothing works on the account's history.
func (m *Manager) close(r *run, c *openClient) {
	m.mu.Lock()
	r.client, r.connected = nil, false
	m.mu.Unlock()
	c.endHistory()
	c.client.PrepareStop() // before its events are refused
	c.handler.cancel()
	for failures := 0; ; failures++ {
		err := c.client.Stop()
		if err == nil {
			break
		}
		r.log.Error().Err(logid.Error(err)).Msg("The Signal client does not stop, trying again")
		<-m.After(pause(failures))
	}
	c.handler.close()
	<-c.historyOver
	c.disconnect()
}

// handler passes the events of one client on, until it is closed.
type handler struct {
	handleEvent func(ctx context.Context, e events.SignalEvent) bool
	ctx         context.Context
	cancel      context.CancelFunc // events are refused from now on

	mu      sync.Mutex
	closed  bool
	running sync.WaitGroup
}

func newHandler(handle func(context.Context, events.SignalEvent) bool) *handler {
	h := &handler{handleEvent: handle}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	return h
}

func (h *handler) handle(e events.SignalEvent) bool {
	h.mu.Lock()
	if h.closed || h.ctx.Err() != nil {
		h.mu.Unlock()
		return false
	}
	h.running.Add(1)
	h.mu.Unlock()
	defer h.running.Done()
	return h.handleEvent(h.ctx, e)
}

// close refuses every event from now on and waits for those being handled.
func (h *handler) close() {
	h.cancel()
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.running.Wait()
}
