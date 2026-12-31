package signal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/spool"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// clientRig is a client of a linked device, and somebody who writes to it.
type clientRig struct {
	*rig
	server       *server
	device, peer *signalstore.Device
	// events gets the text of every message handled, and the type of every other
	// event but QueueEmpty and what is about contacts; store says what is answered.
	events chan string
	store  func(e events.SignalEvent) bool
	// lost gets every LostEnvelope; storeLost says what is answered.
	lost      chan LostEnvelope
	storeLost bool
	// recordLost, if set, is asked instead.
	recordLost func(e LostEnvelope) bool
	// Sending on these ends a wait of a client.
	stopOver, sendsOver, answersOver, refusalOver, endOver, historyOver, lastAskOver chan time.Time
}

// historyInTests is a time for the history that historyOver ends.
const historyInTests = 42 * time.Second

func newClientRig(t *testing.T) *clientRig {
	t.Helper()
	r := &clientRig{
		rig: newRig(t), server: newServer(t), events: make(chan string, 100),
		store: func(events.SignalEvent) bool { return true },
		lost:  make(chan LostEnvelope, 100), storeLost: true,
		stopOver: make(chan time.Time), sendsOver: make(chan time.Time), answersOver: make(chan time.Time),
		refusalOver: make(chan time.Time), endOver: make(chan time.Time), historyOver: make(chan time.Time), lastAskOver: make(chan time.Time),
	}
	r.device = r.stored(t, "a")
	r.peer = r.stored(t, "b")
	introduce(t, r.peer, r.device)
	return r
}

func (r *clientRig) stored(t *testing.T, account string) *signalstore.Device {
	t.Helper()
	d := device(t, uuid.New(), 2, account)
	r.linked(t, account, d)
	return r.read(t, d.ACI)
}

func (r *clientRig) read(t *testing.T, aci uuid.UUID) *signalstore.Device {
	t.Helper()
	d, err := r.db.Signal().DeviceByACI(context.Background(), aci)
	must(t, err)
	return d
}

func testSpool(t *testing.T) *spool.Dir {
	t.Helper()
	files, err := spool.Open(t.TempDir())
	must(t, err)
	return files
}

func (r *clientRig) client(t *testing.T) *libClient {
	t.Helper()
	lost := func(_ context.Context, account string, e LostEnvelope) bool {
		if account != "a" {
			t.Errorf("an envelope of %q is lost, want a", account)
		}
		if r.recordLost != nil {
			return r.recordLost(e)
		}
		r.lost <- e
		return r.storeLost
	}
	made, err := NewFactory(r.db, testSpool(t), lost, zerolog.New(r.logs))("a", r.device, func(e events.SignalEvent) bool {
		switch e := e.(type) {
		case *events.ChatEvent:
			if m, ok := e.Event.(*signalpb.DataMessage); ok {
				r.events <- m.GetBody()
			}
		case *events.QueueEmpty, *events.PrimaryDeviceSeen, *events.ContactList, *events.ProfileKeyChanged:
		default:
			r.events <- fmt.Sprintf("%T", e)
		}
		return r.store(e)
	})
	must(t, err)
	c := made.(*libClient)
	c.after = func(d time.Duration) <-chan time.Time {
		return map[time.Duration]chan time.Time{
			clientStopWithin: r.stopOver, sendGrace: r.sendsOver, answerGrace: r.answersOver,
			refusalSettles: r.refusalOver, endSettles: r.endOver, historyInTests: r.historyOver, lastAsk: r.lastAskOver,
		}[d]
	}
	return c
}

// skipWithRaceDetector is for tests in which the library is connected: it has
// races of its own, harmless ones, when it connects and disconnects.
func skipWithRaceDetector(t *testing.T) {
	t.Helper()
	if raceDetector {
		t.Skip("the library's connection does not pass the race detector")
	}
}

// connect returns a client whose connection is up, and the server's side of it.
func (r *clientRig) connect(t *testing.T) (*libClient, *deviceConn, <-chan Status) {
	t.Helper()
	skipWithRaceDetector(t)
	c := r.client(t)
	statuses, err := c.Connect(context.Background())
	must(t, err)
	t.Cleanup(func() { stop(t, c) })
	conn := waitFor(t, r.server.devices, "the device to connect")
	wantStatus(t, statuses, Connected)
	return c, conn, statuses
}

func stop(t *testing.T, c Client) {
	t.Helper()
	must(t, waitFor(t, stopping(c), "the client to stop"))
}

func stopping(c Client) <-chan error {
	stopped := make(chan error, 1)
	go func() { stopped <- c.Stop() }()
	return stopped
}

func wantRunning(t *testing.T, stopped <-chan error) {
	t.Helper()
	select {
	case err := <-stopped:
		t.Fatalf("Stop has returned %v while the keys were in use", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func wantStatus(t *testing.T, statuses <-chan Status, want StatusEvent) {
	t.Helper()
	if s := waitFor(t, statuses, "a status"); s.Event != want {
		t.Fatalf("status = %+v, want %d", s, want)
	}
}

func wantClosed(t *testing.T, statuses <-chan Status) {
	t.Helper()
	if s := waitFor(t, statuses, "the end of the statuses"); s != (Status{}) {
		t.Errorf("status = %+v, want no more", s)
	}
}

func text(body string) *signalpb.Content {
	return signalmeow.WrapDataMessage(&signalpb.DataMessage{Body: &body, Timestamp: proto.Uint64(1735689600000)})
}

func (r *clientRig) session(t *testing.T) []byte {
	t.Helper()
	s, err := r.device.ACISessionStore.LoadSession(context.Background(), address(t, r.peer))
	must(t, err)
	if s == nil {
		return nil
	}
	record, err := s.Serialize()
	must(t, err)
	return record
}

func (r *clientRig) toPeer() string { return Chat{User: r.peer.ACIServiceID()}.String() }

// receive delivers a message of the peer, which is to be handled and confirmed.
func (r *clientRig) receive(t *testing.T, conn *deviceConn, body string) {
	t.Helper()
	id := conn.deliver(encrypt(t, r.peer, r.device, text(body)))
	if got := waitFor(t, r.events, "the message"); got != body {
		t.Errorf("message = %q, want %q", got, body)
	}
	if got := waitFor(t, r.server.confirmed, "the confirmation"); got != id {
		t.Errorf("event %d was confirmed, want %d", got, id)
	}
}

func TestReceiveSendAndStop(t *testing.T) {
	r := newClientRig(t)
	c, conn, statuses := r.connect(t)
	r.receive(t, conn, "hello")
	r.server.waitRequest(t, "PUT", "/v1/messages/"+r.peer.ACI.String()) // the delivery receipt
	o, err := c.Send(context.Background(), r.toPeer(), text("answer"))
	if err != nil || o != (Outcome{Delivered: 1}) {
		t.Errorf("Send = %+v, %v, want 1 delivered", o, err)
	}
	r.server.waitRequest(t, "PUT", "/v1/messages/"+r.peer.ACI.String())
	stop(t, c)
	stop(t, c)
	wantClosed(t, statuses)
	if _, err := c.Send(context.Background(), r.toPeer(), text("late")); !errors.Is(err, ErrStopped) || errors.Is(err, ErrCutOff) {
		t.Errorf("Send after Stop: %v, want ErrStopped", err)
	}
	if _, err := c.Contact(context.Background(), r.peer.ACI); !errors.Is(err, ErrStopped) {
		t.Errorf("Contact after Stop: %v, want ErrStopped", err)
	}
	if logs := r.logs.String(); strings.Contains(logs, "hello") || strings.Contains(logs, r.peer.ACI.String()) {
		t.Errorf("the log tells too much: %s", logs)
	}
}

// These texts of the library decide whether a message is sent again.
func TestRefusalsAreTold(t *testing.T) {
	r := newClientRig(t)
	var status atomic.Uint32
	r.server.answer = func(q request) (uint32, string) {
		if s := status.Load(); s != 0 && strings.HasPrefix(q.path, "/v1/messages/") {
			return s, "{}"
		}
		return answer(q)
	}
	r.server.headers = []string{"Retry-After:30"}
	c, conn, _ := r.connect(t)
	r.receive(t, conn, "hello")
	r.server.waitRequest(t, "PUT", "/v1/messages/"+r.peer.ACI.String()) // the delivery receipt
	for _, want := range []struct {
		status uint32
		is     error
		limit  RateLimited
	}{
		{429, ErrRateLimited, RateLimited{}},
		{428, ErrRateLimited, RateLimited{RetryAfter: 30 * time.Second, Challenge: true}},
		{403, ErrRefused, RateLimited{}},
		{404, signalmeow.ErrUnregisteredUser, RateLimited{}}, // the last one: the library remembers it
	} {
		status.Store(want.status)
		o, err := c.Send(context.Background(), r.toPeer(), text("answer"))
		if o != (Outcome{}) || !errors.Is(err, want.is) {
			t.Errorf("after %d: %+v, %v, want %v", want.status, o, err, want.is)
		}
		var limited *RateLimited
		if errors.As(err, &limited) && *limited != want.limit {
			t.Errorf("after %d: %+v, want %+v", want.status, *limited, want.limit)
		}
	}
}

func TestContactsAndStorageAreAskedForOnceConnected(t *testing.T) {
	r := newClientRig(t)
	r.device.MasterKey = bytes.Repeat([]byte{1}, 32)
	must(t, r.db.Signal().PutDevice(t.Context(), &r.device.DeviceData))
	_, _, _ = r.connect(t)
	var contacts, storage bool
	for !contacts || !storage {
		q := waitFor(t, r.server.requests, "the requests for contacts and storage")
		contacts = contacts || strings.HasPrefix(q.path, "/v2/keys/"+r.device.ACI.String()) // to write to the phone
		storage = storage || q.path == "/v1/storage/auth"
	}
}

// The session is stored in the transaction, but not committed: a client that
// starts now would read the old one, and lose this step.
func TestStopWaitsForAMessageBeingDecrypted(t *testing.T) {
	r := newClientRig(t)
	c, conn, _ := r.connect(t)
	r.receive(t, conn, "first")
	before := r.session(t)

	unlock := store.TestLockTable(t, r.db, "signalmeow_event_buffer")
	envelope := encrypt(t, r.peer, r.device, text("second"))
	conn.deliver(envelope)
	store.TestWaitForLockWaiter(t, r.db, "relation")
	stopped := stopping(c)
	wantRunning(t, stopped)
	send(t, r.stopOver, time.Time{}, "Stop to wait")
	if err := waitFor(t, stopped, "Stop to give up"); !errors.Is(err, errStillStopping) {
		t.Errorf("Stop = %v, want that it still runs", err)
	}
	stopped = stopping(c)
	wantRunning(t, stopped)
	unlock()
	must(t, waitFor(t, stopped, "Stop"))
	if !bytes.Equal(r.session(t), before) {
		t.Error("the session has moved on without the message")
	}
	r.server.wantUnconfirmed(t)

	// Signal sends it again, and the keys still fit.
	_, conn, _ = r.connect(t)
	conn.deliver(envelope)
	if got := waitFor(t, r.events, "the message again"); got != "second" {
		t.Errorf("message = %q, want second", got)
	}
	waitFor(t, r.server.confirmed, "the confirmation")
	r.receive(t, conn, "third")
}

func TestStopWaitsForASendThatStoresItsSession(t *testing.T) {
	r := newClientRig(t)
	c, conn, _ := r.connect(t)
	r.receive(t, conn, "first")
	unlock := store.TestLockTable(t, r.db, "signalmeow_sessions")
	sent := make(chan error, 1)
	go func() {
		_, err := c.Send(context.Background(), r.toPeer(), text("answer"))
		sent <- err
	}()
	store.TestWaitForLockWaiter(t, r.db, "relation")
	stopped := stopping(c)
	send(t, r.sendsOver, time.Time{}, "Stop to wait for the send")
	wantRunning(t, stopped)
	unlock()
	must(t, waitFor(t, stopped, "Stop"))
	if err := waitFor(t, sent, "the send"); err == nil {
		t.Error("a send that was cut has succeeded")
	}
	_, conn, _ = r.connect(t)
	r.receive(t, conn, "second")
}

func TestStopLetsASendFinish(t *testing.T) {
	r := newClientRig(t)
	var hold atomic.Bool
	asked, release := make(chan struct{}, 10), make(chan struct{})
	r.server.answer = func(q request) (uint32, string) {
		if hold.Load() && q.path == "/v1/messages/"+r.peer.ACI.String() {
			asked <- struct{}{}
			<-release
		}
		return answer(q)
	}
	c, conn, _ := r.connect(t)
	r.receive(t, conn, "first")
	hold.Store(true)
	sent := make(chan error, 1)
	go func() {
		_, err := c.Send(context.Background(), r.toPeer(), text("answer"))
		sent <- err
	}()
	waitFor(t, asked, "the send")
	// The manager refuses events from the moment it has said that it stops the client.
	c.PrepareStop()
	c.PrepareStop()
	r.store = func(events.SignalEvent) bool { return false }
	conn.deliver(encrypt(t, r.peer, r.device, text("refused")))
	waitFor(t, r.events, "the event")
	stopped := stopping(c)
	wantRunning(t, stopped)
	close(release)
	must(t, waitFor(t, sent, "the send to finish"))
	must(t, waitFor(t, stopped, "Stop"))
	r.server.wantUnconfirmed(t)
}

// A call the library never comes back from does not keep the account down.
func TestStopLeavesACallThatHangs(t *testing.T) {
	r := newClientRig(t)
	c, _, _ := r.connect(t)
	hanging, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	result := make(chan error, 1)
	go func() {
		_, err := call(context.Background(), c, func(context.Context) (int, error) {
			close(hanging)
			<-release
			return 0, nil
		})
		result <- err
	}()
	waitFor(t, hanging, "the call")
	stopped := stopping(c)
	send(t, r.answersOver, time.Time{}, "Stop to wait for the call")
	must(t, waitFor(t, stopped, "Stop"))
	if err := waitFor(t, result, "the call"); !errors.Is(err, ErrCutOff) || !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want ErrCutOff", err)
	}
}

func TestPanicInACallIsAnError(t *testing.T) {
	r := newClientRig(t)
	c, _, _ := r.connect(t)
	if _, err := c.Send(context.Background(), r.toPeer(), &signalpb.Content{}); err == nil {
		t.Error("no error")
	}
}

func TestRefusedSignIn(t *testing.T) {
	skipWithRaceDetector(t)
	t.Run("of the device", func(t *testing.T) {
		r := newClientRig(t)
		r.server.refuse = func(signedIn bool) int {
			if signedIn {
				return 403
			}
			return 0
		}
		c := r.client(t)
		statuses, err := c.Connect(context.Background())
		must(t, err)
		wantStatus(t, statuses, LoggedOut)
		wantClosed(t, statuses)
		stop(t, c)
	})
	t.Run("of nobody", func(t *testing.T) {
		r := newClientRig(t)
		r.server.refuse = func(signedIn bool) int {
			if signedIn {
				return 0
			}
			return 403
		}
		c := r.client(t)
		statuses, err := c.Connect(context.Background())
		must(t, err)
		send(t, r.refusalOver, time.Time{}, "the library to go on")
		wantStatus(t, statuses, Failed)
		stop(t, c)
	})
}

// follower is a client whose library is only a channel of statuses.
func follower(t *testing.T) (c *libClient, r *clientRig, raw chan signalmeow.SignalConnectionStatus, statuses chan Status) {
	t.Helper()
	r = newClientRig(t)
	c = r.client(t)
	raw, statuses = make(chan signalmeow.SignalConnectionStatus), make(chan Status)
	go c.follow(raw, statuses, false)
	t.Cleanup(func() { stop(t, c) })
	return c, r, raw, statuses
}

func TestStatuses(t *testing.T) {
	_, r, raw, statuses := follower(t)
	pairs := []struct {
		library signalmeow.SignalConnectionEvent
		want    StatusEvent
	}{
		{signalmeow.SignalConnectionEventConnected, Connected},
		{signalmeow.SignalConnectionEventDisconnected, Disconnected},
		{signalmeow.SignalConnectionCleanShutdown, Disconnected},
		{signalmeow.SignalConnectionEventError, Failed},
		{signalmeow.SignalConnectionEventFatalError, FatallyFailed},
	}
	for range 100 { // nobody reads yet: the library is not held up
		for _, p := range pairs {
			send(t, raw, signalmeow.SignalConnectionStatus{Event: p.library, Err: errNoAnswer}, "a status to be taken")
		}
	}
	for range 100 {
		for _, p := range pairs {
			if s := waitFor(t, statuses, "a status"); s != (Status{p.want, errNoAnswer}) {
				t.Fatalf("status = %+v for %v, want %d", s, p.library, p.want)
			}
		}
	}
	close(raw)
	send(t, r.endOver, time.Time{}, "the wait for a lost link")
	wantClosed(t, statuses)
}

func TestRefusalFollowedByAnotherStatusIsNotALogout(t *testing.T) {
	_, _, raw, statuses := follower(t)
	raw <- signalmeow.SignalConnectionStatus{Event: signalmeow.SignalConnectionEventLoggedOut}
	raw <- signalmeow.SignalConnectionStatus{Event: signalmeow.SignalConnectionEventDisconnected}
	wantStatus(t, statuses, Failed)
	wantStatus(t, statuses, Disconnected)
}

// The library closes its connection first, and then tells.
func TestLinkFoundLostByTheLibrary(t *testing.T) {
	c, _, raw, statuses := follower(t)
	close(raw)
	if !c.handle(&events.LoggedOut{Error: errNoAnswer}) {
		t.Error("not confirmed")
	}
	wantStatus(t, statuses, LoggedOut)
	wantClosed(t, statuses)
}

// It would end the process, for all accounts, and again when the event comes back.
func TestPanicInTheHandlerIsARefusal(t *testing.T) {
	r := newClientRig(t)
	r.store = func(events.SignalEvent) bool { panic("on this event") }
	client, conn, statuses := r.connect(t)
	conn.deliver(r.fromPeer(t, "hello"))
	waitFor(t, r.events, "the event")
	r.wantEnded(t, client, statuses)
}

func TestUploadAndDownload(t *testing.T) {
	r := newClientRig(t)
	r.server.answer = answerUploads
	c, _, _ := r.connect(t)
	want := bytes.Repeat([]byte("0123456789"), 10000)
	p, err := c.Upload(context.Background(), bytes.NewReader(want), int64(len(want)))
	must(t, err)
	if bytes.Contains(r.server.file, want[:100]) {
		t.Error("the file was sent as it is")
	}
	download := func() ([]byte, error) {
		f, err := os.Create(filepath.Join(t.TempDir(), "file"))
		must(t, err)
		defer f.Close()
		if err := download(context.Background(), p, nil, f, 1<<20, time.Minute); err != nil {
			return nil, err
		}
		return os.ReadFile(f.Name())
	}
	if got, err := download(); err != nil || !bytes.Equal(got, want) {
		t.Errorf("Download = %d bytes, %v, want what was uploaded", len(got), err)
	}
	p.Key = p.Key[:10] // the library panics
	if _, err := download(); err == nil {
		t.Error("no error for a pointer with a bad key")
	}
	p.Digest = nil
	if _, err := download(); err == nil {
		t.Error("no error for a pointer without a digest")
	}
}
