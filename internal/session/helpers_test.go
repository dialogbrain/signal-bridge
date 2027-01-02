package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const patience = 20 * time.Second

var errNoAnswer = errors.New("no answer")

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Errorf("error = %v, want %v", got, want)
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

func waitUntil(t *testing.T, what string, is func() bool) {
	t.Helper()
	for deadline := time.Now().Add(patience); !is(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited in vain until %s", what)
		}
	}
}

func inBackground[T any](fn func() T) <-chan T {
	result := make(chan T, 1)
	go func() { result <- fn() }()
	return result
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

// fakeClient plays the connection of one device. What it does is up to the rig.
type fakeClient struct {
	signal.Client // nil: nothing else is called
	rig           *rig
	account       string
	password      string
	handler       func(events.SignalEvent) bool
	statuses      chan signal.Status
	life          context.Context
	// handling is the context an event was handled with.
	handling context.Context
	// tellAnswer is what the running WaitHistory was given.
	tellAnswer func(ctx context.Context) error
}

func (c *fakeClient) PrepareStop() { c.rig.hooks().prepare(c) }

func (c *fakeClient) Connect(ctx context.Context) (<-chan signal.Status, error) {
	c.life = ctx
	c.rig.running(c.account, 1)
	if err := c.rig.hooks().connect(c); err != nil {
		c.rig.running(c.account, -1)
		return nil, err
	}
	c.rig.connected <- c
	return c.statuses, nil
}

func (c *fakeClient) Stop() error {
	if err := c.rig.hooks().stop(c); err != nil {
		return err
	}
	c.rig.running(c.account, -1)
	return nil
}

func (c *fakeClient) Send(ctx context.Context, chat string, content *signalpb.Content) (signal.Outcome, error) {
	c.rig.called("send")
	return c.rig.hooks().send(ctx, chat, content)
}

func (c *fakeClient) Group(ctx context.Context, id string, minRevision uint32) (*signal.Group, error) {
	c.rig.called(fmt.Sprint("group ", minRevision))
	return c.rig.hooks().group(ctx, id, minRevision)
}

func (c *fakeClient) AddMember(ctx context.Context, group string, who signal.Newcomer, begin func() bool) (*signal.Addition, error) {
	c.rig.called("add member")
	return c.rig.hooks().add(ctx, group, who, begin)
}

func (c *fakeClient) TellMembers(ctx context.Context, a *signal.Addition, newcomerOnly bool) error {
	c.rig.called(map[bool]string{true: "tell the new one", false: "tell all"}[newcomerOnly])
	return c.rig.hooks().tell(ctx, a, newcomerOnly)
}

func (c *fakeClient) Contact(ctx context.Context, aci uuid.UUID) (*signal.Contact, error) {
	c.rig.called("contact")
	return c.rig.hooks().contact(ctx, aci)
}

func (c *fakeClient) Resolve(ctx context.Context, number string) (signal.Resolved, error) {
	c.rig.called("resolve")
	return c.rig.hooks().resolve(ctx, number)
}

func (c *fakeClient) Upload(ctx context.Context, r io.Reader, size int64) (*signalpb.AttachmentPointer, error) {
	c.rig.called("upload")
	content, err := io.ReadAll(r)
	if err != nil || int64(len(content)) != size {
		return nil, fmt.Errorf("%d bytes, not %d: %w", len(content), size, err)
	}
	return c.rig.hooks().upload(ctx, content)
}

func (c *fakeClient) WaitHistory(ctx context.Context, within time.Duration, answered func(context.Context) error) error {
	c.tellAnswer = answered
	c.rig.called("wait for the history")
	c.rig.mu.Lock()
	c.rig.withins = append(c.rig.withins, within)
	c.rig.mu.Unlock()
	return c.rig.hooks().history(ctx, c)
}

func (c *fakeClient) GiveUpHistory(context.Context) error {
	c.rig.called("give the history up")
	c.rig.forgetHistoryKey(c.rig.t, c.account)
	return nil
}

func (c *fakeClient) LearnContacts(_ context.Context, list []*backuppb.Recipient) error {
	return c.rig.hooks().learn(list)
}

// errNothingThere: Signal was asked, and has no archive.
var errNothingThere = signal.ErrNoArchive

// answered tells that the phone has sent an archive.
func (c *fakeClient) answered(ctx context.Context) error { return c.tellAnswer(ctx) }

// up is a connect hook, the usual one: the connection is there at once.
func up(c *fakeClient) error {
	c.statuses <- signal.Status{Event: signal.Connected}
	return nil
}

type hooks struct {
	factory  func(account string) error
	connect  func(c *fakeClient) error
	prepare  func(c *fakeClient)
	stop     func(c *fakeClient) error
	pairings func(ctx context.Context) error
	handle   func(ctx context.Context) bool
	accept   func(e store.Event) bool
	unlink   func() error
	control  func(account string) (exists, known bool)
	pairing  func(account string) string // the state
	cancel   func(account string)        // the pairing
	clean    func() error
	send     func(ctx context.Context, chat string, content *signalpb.Content) (signal.Outcome, error)
	group    func(ctx context.Context, id string, minRevision uint32) (*signal.Group, error)
	contact  func(ctx context.Context, aci uuid.UUID) (*signal.Contact, error)
	resolve  func(ctx context.Context, number string) (signal.Resolved, error)
	add      func(ctx context.Context, group string, who signal.Newcomer, begin func() bool) (*signal.Addition, error)
	tell     func(ctx context.Context, a *signal.Addition, newcomerOnly bool) error
	upload   func(ctx context.Context, content []byte) (*signalpb.AttachmentPointer, error)
	history  func(ctx context.Context, c *fakeClient) error
	learn    func(list []*backuppb.Recipient) error
}

// rig is a Manager over a real database with everything around it played.
type rig struct {
	*Manager
	t    *testing.T
	db   *store.DB
	logs *logBuffer
	// connected gets every client whose Connect has succeeded.
	connected chan *fakeClient
	// Sending on these ends a wait: for a client to stop, before the next round of
	// the reaper and, with holdPauses, before another try.
	stopOver, reapNow, tryAgain chan time.Time
	// So do these: for a send, and for its turn.
	sendOver, filesOver, turnOver, queueOver, attemptOver, lookupOver, addOver chan time.Time

	mu         sync.Mutex
	h          hooks
	time       time.Time
	holdPauses bool
	pauses     []time.Duration
	live       map[string]int
	calls      []string // of the sender, of clean and of what sends
	unlinked   []signal.Creds
	withins    []time.Duration // how long the history was waited for each time
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{
		t: t, db: store.TestDB(t), logs: &logBuffer{},
		connected: make(chan *fakeClient, 1000),
		stopOver:  make(chan time.Time), reapNow: make(chan time.Time), tryAgain: make(chan time.Time),
		sendOver: make(chan time.Time), filesOver: make(chan time.Time), turnOver: make(chan time.Time), attemptOver: make(chan time.Time),
		queueOver: make(chan time.Time), lookupOver: make(chan time.Time), addOver: make(chan time.Time),
		time: time.Unix(1735689600, 0),
		live: map[string]int{},
	}
	r.h = hooks{
		factory:  func(string) error { return nil },
		connect:  up,
		prepare:  func(*fakeClient) {},
		stop:     func(*fakeClient) error { return nil },
		pairings: func(context.Context) error { return nil },
		handle:   func(context.Context) bool { return true },
		accept:   func(store.Event) bool { return true },
		unlink:   func() error { return nil },
		control:  func(string) (bool, bool) { return true, true },
		pairing:  func(string) string { return "" },
		cancel:   func(string) {},
		clean:    func() error { return nil },
		send: func(context.Context, string, *signalpb.Content) (signal.Outcome, error) {
			return signal.Outcome{Delivered: 1}, nil
		},
		learn:   func([]*backuppb.Recipient) error { return nil },
		history: func(context.Context, *fakeClient) error { return errNoAnswer },
		tell:    func(context.Context, *signal.Addition, bool) error { return nil },
		upload: func(context.Context, []byte) (*signalpb.AttachmentPointer, error) {
			return &signalpb.AttachmentPointer{}, nil
		},
	}
	r.Manager = r.manager()
	return r
}

// manager is another Manager on the same database, as after a restart.
func (r *rig) manager() *Manager {
	m := New(Deps{
		DB: r.db, Sender: fakeSender{r}, Intake: r, Control: r,
		Factory: r.factory,
		Handle: func(ctx context.Context, _ string, _ events.SignalEvent) bool {
			return r.hooks().handle(ctx)
		},
		PairState: func(account string) signal.PairState {
			return signal.PairState{State: r.hooks().pairing(account)}
		},
		CancelPairing: func(account string) { r.hooks().cancel(account) },
		CleanIncomplete: func(context.Context) error {
			r.called("clean")
			return r.hooks().clean()
		},
		StopPairings: func(ctx context.Context) error { return r.hooks().pairings(ctx) },
		Unlink: func(_ context.Context, creds signal.Creds) error {
			r.mu.Lock()
			r.unlinked = append(r.unlinked, creds)
			r.mu.Unlock()
			return r.hooks().unlink()
		},
		HistoryRef: func(_ uuid.UUID, p *signalpb.AttachmentPointer, _ []byte) string { return p.GetCdnKey() },
		Now:        r.now, After: r.after, Log: zerolog.New(r.logs),
	})
	m.started = true // without a RestoreAll
	r.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), patience)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			r.t.Errorf("Shutdown: %v", err)
		}
	})
	return m
}

// restart stops the Manager and makes another.
func (r *rig) restart(t *testing.T) {
	t.Helper()
	must(t, r.Shutdown(context.Background()))
	r.Manager = r.manager()
}

func (r *rig) hooks() hooks {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.h
}

func (r *rig) set(change func(h *hooks)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	change(&r.h)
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

// after lets the pauses between tries pass at once, unless holdPauses is set.
func (r *rig) after(d time.Duration) <-chan time.Time {
	switch d {
	case stopWithin:
		return r.stopOver
	case reapEvery:
		return r.reapNow
	case sendWithin, noticeWithin:
		return r.sendOver
	case filesWithin:
		return r.filesOver
	case lateWithin:
		return r.attemptOver
	case lookupWithin:
		return r.lookupOver
	case addWithin:
		return r.addOver
	case startWithin:
		return r.turnOver
	case queuedWithin - startWithin:
		return r.queueOver
	case settleWithin:
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pauses = append(r.pauses, d)
	if r.holdPauses {
		return r.tryAgain
	}
	r.time = r.time.Add(d)
	passed := make(chan time.Time, 1)
	passed <- r.time
	return passed
}

// running counts the clients that use an account's keys.
func (r *rig) running(account string, change int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live[account] += change
	if n := r.live[account]; n < 0 || n > 1 {
		r.t.Errorf("%d clients of %s at once", n, account)
	}
}

func (r *rig) called(call string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *rig) factory(account string, dev *signalstore.Device, handler func(events.SignalEvent) bool) (signal.Client, error) {
	if err := r.hooks().factory(account); err != nil {
		return nil, err
	}
	return &fakeClient{
		rig: r, account: account, password: dev.Password, handler: handler,
		statuses: make(chan signal.Status, 10),
	}, nil
}

func (r *rig) Accept(ctx context.Context, e store.Event) bool {
	if !r.hooks().accept(e) {
		return false
	}
	_, err := r.db.Append(ctx, e)
	return err == nil
}

func (r *rig) Exists(_ context.Context, account string) (exists, known bool) {
	return r.hooks().control(account)
}

type fakeSender struct{ r *rig }

func (s fakeSender) Start(account string)          { s.r.called("start " + account) }
func (s fakeSender) Stop(account string)           { s.r.called("stop " + account) }
func (s fakeSender) Wake(account string)           { s.r.called("wake " + account) }
func (s fakeSender) Release(account string)        { s.r.called("release " + account) }
func (s fakeSender) StopAll(context.Context) error { s.r.called("stop all"); return nil }
func (s fakeSender) Prune(context.Context) error   { s.r.called("prune"); return nil }

// takeCalls returns the calls since the last time.
func (r *rig) takeCalls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

func (r *rig) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	if got := r.takeCalls(); !slices.Equal(got, want) {
		t.Errorf("calls = %q, want %q", got, want)
	}
}

// linked gives the account a finished link, with keys, older than the reaper's
// grace, and returns its Signal account. Its password is the account's id.
func (r *rig) linked(t *testing.T, account string) uuid.UUID {
	t.Helper()
	aci := uuid.New()
	r.link(t, account, aci, 2, account)
	return aci
}

func (r *rig) link(t *testing.T, account string, aci uuid.UUID, deviceID int, password string) {
	t.Helper()
	ctx := context.Background()
	aciKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	pniKeys, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	must(t, r.db.Signal().PutDevice(ctx, &signalstore.DeviceData{
		ACI: aci, ACIIdentityKeyPair: aciKeys, ACIRegistrationID: 1,
		PNI: uuid.NewSHA1(aci, []byte("pni")), PNIIdentityKeyPair: pniKeys, PNIRegistrationID: 2,
		DeviceID: deviceID, Number: "+10000000000", Password: password,
	}))
	must(t, r.db.Bind(ctx, store.Binding{
		AccountID: account, ACI: aci, DeviceID: deviceID, PairedAt: r.now().Add(-time.Hour),
	}))
	must(t, r.db.MarkReady(ctx, account))
}

// connect connects a linked account and returns its client once it is up.
func (r *rig) connect(t *testing.T, account string) *fakeClient {
	t.Helper()
	must(t, r.Connect(account))
	return r.next(t, account)
}

// next is the next client that connects, which must be the account's.
func (r *rig) next(t *testing.T, account string) *fakeClient {
	t.Helper()
	c := waitFor(t, r.connected, "a client of "+account)
	if c.account != account {
		t.Fatalf("a client of %s connected, want %s", c.account, account)
	}
	r.waitConnected(t, account, true)
	return c
}

func (r *rig) waitConnected(t *testing.T, account string, want bool) {
	t.Helper()
	waitUntil(t, account+" is, or is not, connected", func() bool {
		_, connected, _ := r.status(account)
		return connected == want
	})
}

// idle waits until nothing runs for the account.
func (r *rig) idle(t *testing.T, account string) {
	t.Helper()
	waitUntil(t, "nothing runs for "+account, func() bool {
		running, _, _ := r.status(account)
		return !running
	})
}

func (r *rig) noneConnected(t *testing.T) {
	t.Helper()
	select {
	case c := <-r.connected:
		t.Errorf("a client of %s was connected", c.account)
	default:
	}
}

func (r *rig) wantLive(t *testing.T, account string, want int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if got := r.live[account]; got != want {
		t.Errorf("%d clients of %s, want %d", got, account, want)
	}
}

// wantPassword checks which device's keys are stored; "" for none.
func (r *rig) wantPassword(t *testing.T, aci uuid.UUID, want string) {
	t.Helper()
	_, got, _, err := r.db.DeviceCreds(context.Background(), aci)
	must(t, err)
	if got != want {
		t.Errorf("stored password = %q, want %q", got, want)
	}
}

func (r *rig) wantUnlinked(t *testing.T, want ...signal.Creds) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.unlinked, want) {
		t.Errorf("unlinked %v, want %v", r.unlinked, want)
	}
}

func (r *rig) boundTo(t *testing.T, account string) *store.Binding {
	t.Helper()
	b, err := r.db.ByAccount(context.Background(), account)
	if err != nil && !errors.Is(err, store.ErrNoBinding) {
		t.Fatal(err)
	}
	return b
}

func (r *rig) wantCode(t *testing.T, account string, connected bool, code string) {
	t.Helper()
	h, err := r.Health(context.Background(), account)
	must(t, err)
	got := ""
	if h.LastError != nil {
		got = h.LastError.Code
		if h.LastError.Message != messages[got] || h.LastError.Message == "" || h.LastError.At.IsZero() {
			t.Errorf("last error = %+v, want a message and a time", h.LastError)
		}
	}
	if h.Connected != connected || got != code {
		t.Errorf("health = %+v with code %q, want connected %v and code %q", h, got, connected, code)
	}
}

func (r *rig) state(t *testing.T, account string) State {
	t.Helper()
	s, err := r.State(context.Background(), account)
	must(t, err)
	return s
}

// add stores one event and returns its id.
func (r *rig) add(t *testing.T, account, key string) int64 {
	t.Helper()
	id, err := r.db.Append(context.Background(), store.Event{AccountID: account, DedupKey: key, Kind: "message"})
	must(t, err)
	return id
}

func (r *rig) wantCounts(t *testing.T, account string, pending, parked int64) {
	t.Helper()
	if s := r.state(t, account); s.PendingEvents != pending || s.ParkedEvents != parked {
		t.Errorf("state = %+v, want %d pending and %d parked", s, pending, parked)
	}
}

// failOn makes such changes of the table fail, until the returned func is called.
func (r *rig) failOn(t *testing.T, event, table string) (repair func()) {
	t.Helper()
	store.TestExec(t, r.db, `CREATE OR REPLACE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'made to fail'; END $$`)
	store.TestExec(t, r.db, `CREATE TRIGGER fail BEFORE `+event+` ON `+table+` FOR EACH ROW EXECUTE FUNCTION fail()`)
	return func() {
		t.Helper()
		store.TestExec(t, r.db, `DROP TRIGGER fail ON `+table)
	}
}
