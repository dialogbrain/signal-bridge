package signal

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// clientRig is a client of a linked device, and somebody who writes to it.
type clientRig struct {
	*rig
	server       *server
	device, peer *signalstore.Device
	// events gets the text of every message handled; store says what is answered.
	events chan string
	store  func(e events.SignalEvent) bool
	// Sending on these ends a wait of a client.
	stopOver, sendsOver, answersOver, refusalOver, endOver chan time.Time
}

func newClientRig(t *testing.T) *clientRig {
	t.Helper()
	r := &clientRig{
		rig: newRig(t), server: newServer(t), events: make(chan string, 100),
		store:    func(events.SignalEvent) bool { return true },
		stopOver: make(chan time.Time), sendsOver: make(chan time.Time), answersOver: make(chan time.Time),
		refusalOver: make(chan time.Time), endOver: make(chan time.Time),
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

func (r *clientRig) client(t *testing.T) *libClient {
	t.Helper()
	made, err := NewFactory(r.db, zerolog.New(r.logs))("a", r.device, func(e events.SignalEvent) bool {
		if chat, ok := e.(*events.ChatEvent); ok {
			r.events <- chat.Event.(*signalpb.DataMessage).GetBody()
		}
		return r.store(e)
	})
	must(t, err)
	c := made.(*libClient)
	c.after = func(d time.Duration) <-chan time.Time {
		return map[time.Duration]chan time.Time{
			clientStopWithin: r.stopOver, sendGrace: r.sendsOver, answerGrace: r.answersOver,
			refusalSettles: r.refusalOver, endSettles: r.endOver,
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
	if _, err := c.Send(context.Background(), r.toPeer(), text("late")); !errors.Is(err, ErrStopped) {
		t.Errorf("Send after Stop: %v, want ErrStopped", err)
	}
	if _, err := c.Contact(context.Background(), r.peer.ACI); !errors.Is(err, ErrStopped) {
		t.Errorf("Contact after Stop: %v, want ErrStopped", err)
	}
	if logs := r.logs.String(); strings.Contains(logs, "hello") || strings.Contains(logs, r.peer.ACI.String()) {
		t.Errorf("the log tells too much: %s", logs)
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
	stopped := stopping(c)
	wantRunning(t, stopped)
	close(release)
	must(t, waitFor(t, sent, "the send to finish"))
	must(t, waitFor(t, stopped, "Stop"))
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
	if err := waitFor(t, result, "the call"); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want ErrStopped", err)
	}
}

func TestPanicInACallIsAnError(t *testing.T) {
	r := newClientRig(t)
	c, _, _ := r.connect(t)
	if _, err := c.Send(context.Background(), r.toPeer(), &signalpb.Content{}); err == nil {
		t.Error("no error")
	}
}

func TestRefusedEventIsNotConfirmed(t *testing.T) {
	for name, content := range map[string]func(r *clientRig) (from *signalstore.Device, content *signalpb.Content){
		"somebody's": func(r *clientRig) (*signalstore.Device, *signalpb.Content) { return r.peer, text("hello") },
		// Sent from the user's phone. The library confirms these whatever is answered.
		"the user's own": func(r *clientRig) (*signalstore.Device, *signalpb.Content) {
			phone := *r.peer
			phone.DeviceData = r.device.DeviceData
			phone.DeviceID = 1
			phone.ACIIdentityStore = r.device.ACIIdentityStore
			introduce(t, &phone, r.device)
			return &phone, signalmeow.WrapSyncMessage(&signalpb.SyncMessage{Content: &signalpb.SyncMessage_Sent_{
				Sent: &signalpb.SyncMessage_Sent{
					DestinationServiceId: proto.String(r.peer.ACI.String()),
					Message:              text("hello").GetDataMessage(),
				},
			}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			from, message := content(r)
			envelope := encrypt(t, from, r.device, message)
			refused := true
			r.store = func(events.SignalEvent) bool { return !refused }
			c, conn, _ := r.connect(t)
			conn.deliver(envelope)
			waitFor(t, r.events, "the message")
			r.server.wantUnconfirmed(t)
			stop(t, c)
			r.server.wantUnconfirmed(t)

			refused = false
			_, conn, _ = r.connect(t)
			conn.deliver(envelope)
			if got := waitFor(t, r.events, "the message again"); got != "hello" {
				t.Errorf("message = %q, want hello", got)
			}
			waitFor(t, r.server.confirmed, "the confirmation")
		})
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

func TestOutcomes(t *testing.T) {
	limited := signalmeow.ErrRateLimited
	group := func(delivered, missed int) *signalmeow.GroupMessageSendResult {
		return &signalmeow.GroupMessageSendResult{
			SuccessfullySentTo: make([]signalmeow.SuccessfulSendResult, delivered),
			FailedToSendTo:     slices.Repeat([]signalmeow.FailedSendResult{{Error: errNoAnswer}}, missed),
		}
	}
	private := func(ok bool, err error) signalmeow.SendMessageResult {
		return signalmeow.SendMessageResult{WasSuccessful: ok, FailedSendResult: signalmeow.FailedSendResult{Error: err}}
	}
	for name, c := range map[string]struct {
		outcome func() (Outcome, error)
		want    Outcome
		err     error
	}{
		"private":            {func() (Outcome, error) { return privateOutcome(private(true, nil), false) }, Outcome{1, 0}, nil},
		"to myself":          {func() (Outcome, error) { return privateOutcome(private(true, nil), true) }, Outcome{}, nil},
		"private failed":     {func() (Outcome, error) { return privateOutcome(private(false, errNoAnswer), false) }, Outcome{}, errNoAnswer},
		"to myself, failed":  {func() (Outcome, error) { return privateOutcome(private(false, nil), true) }, Outcome{}, errNobodyReached},
		"private limited":    {func() (Outcome, error) { return privateOutcome(private(false, limited), false) }, Outcome{}, ErrRateLimited},
		"group":              {func() (Outcome, error) { return groupOutcome(group(3, 2), nil) }, Outcome{3, 2}, nil},
		"group of me alone":  {func() (Outcome, error) { return groupOutcome(group(0, 0), nil) }, Outcome{}, nil},
		"nobody in a group":  {func() (Outcome, error) { return groupOutcome(group(0, 2), nil) }, Outcome{}, errNoAnswer},
		"group send failed":  {func() (Outcome, error) { return groupOutcome(nil, errNoAnswer) }, Outcome{}, errNoAnswer},
		"group send limited": {func() (Outcome, error) { return groupOutcome(nil, limited) }, Outcome{}, ErrRateLimited},
	} {
		if got, err := c.outcome(); got != c.want || !errors.Is(err, c.err) || (err == nil) != (c.err == nil) {
			t.Errorf("%s: %+v, %v, want %+v, %v", name, got, err, c.want, c.err)
		}
	}
}

func TestContactName(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	defer stop(t, c)
	for _, p := range []struct {
		types.Recipient
		want string
	}{
		{types.Recipient{ContactName: "contact", Nickname: "nick", Profile: types.Profile{Name: "profile"}, E164: "+10000000001"}, "contact"},
		{types.Recipient{Nickname: "nick", Profile: types.Profile{Name: "profile"}, E164: "+10000000002"}, "nick"},
		{types.Recipient{Profile: types.Profile{Name: "profile"}, E164: "+10000000003"}, "profile"},
		{types.Recipient{E164: "+10000000004"}, "+10000000004"},
		{types.Recipient{}, ""},
	} {
		p.ACI = uuid.New()
		must(t, r.device.RecipientStore.StoreRecipient(context.Background(), &p.Recipient))
		got, err := c.Contact(context.Background(), p.ACI)
		if err != nil || *got != (Contact{ACI: p.ACI, Name: p.want, Number: p.E164}) {
			t.Errorf("Contact = %+v, %v, want the name %q", got, err, p.want)
		}
	}
}

func TestResolveRefusesWhatIsNoNumber(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	stop(t, c) // so that nothing could be asked
	for _, number := range []string{"", "+", "10000000000", "+0000000000", "+123456", "+1234567890123456", "+1 000 000 00 00", "+1000000000a"} {
		if _, err := c.Resolve(context.Background(), number); !errors.Is(err, ErrBadNumber) {
			t.Errorf("Resolve(%q): %v, want ErrBadNumber", number, err)
		}
	}
	if _, err := c.Resolve(context.Background(), "+10000000000"); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want that a number is asked about", err)
	}
}

func TestLookupRateLimit(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		want time.Duration
	}{
		"while connecting": {signalmeow.ContactDiscoveryRateLimitError{RetryAfter: time.Minute}, time.Minute},
		"later":            {websocket.CloseError{Code: closedForRate, Reason: `{"retry_after":90}`}, 90 * time.Second},
		"without a time":   {websocket.CloseError{Code: closedForRate}, 0},
	} {
		var limited *RateLimited
		if err := lookupError(c.err); !errors.As(err, &limited) || limited.RetryAfter != c.want || !errors.Is(err, ErrRateLimited) {
			t.Errorf("%s: %v, want to retry after %v", name, err, c.want)
		}
	}
	if err := lookupError(websocket.CloseError{Code: 1011}); errors.Is(err, ErrRateLimited) {
		t.Errorf("error = %v, want no rate limit", err)
	}
}

func TestUploadLimit(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	stop(t, c)
	file := strings.NewReader("0123456789")
	if _, err := c.Upload(context.Background(), file, 4); !errors.Is(err, ErrTooLarge) {
		t.Errorf("error = %v, want ErrTooLarge", err)
	}
	if file.Len() != 5 {
		t.Errorf("%d bytes left, want 5: no more than one over the size is read", file.Len())
	}
	if _, err := c.Upload(context.Background(), strings.NewReader(""), math.MaxUint32+1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("error = %v, want ErrTooLarge", err)
	}
	if _, err := c.Upload(context.Background(), strings.NewReader("0123"), 4); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want that the file is accepted", err)
	}
}

func TestUploadAndDownload(t *testing.T) {
	r := newClientRig(t)
	r.server.answer = func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, "/v4/attachments/form/upload") {
			return 200, `{"cdn":3,"key":"key","headers":{},"signedUploadLocation":"https://cdn/attachments/new"}`
		}
		return answer(q)
	}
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
		if err := c.Download(context.Background(), p, f); err != nil {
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

func TestGroupOf(t *testing.T) {
	member := uuid.New()
	g := &signalmeow.Group{
		GroupIdentifier: testGroupID, Revision: 5, Title: "title", Members: []*signalmeow.GroupMember{{ACI: member}},
	}
	for _, revision := range []uint32{0, 5} {
		got, err := groupOf(g, revision)
		if err != nil || got.ID != testGroupID || got.Revision != 5 || got.Title != "title" || !slices.Equal(got.Members, []uuid.UUID{member}) {
			t.Errorf("at %d: %+v, %v", revision, got, err)
		}
	}
	if _, err := groupOf(g, 6); !errors.Is(err, errOldGroup) {
		t.Errorf("error = %v, want errOldGroup", err)
	}
}

func TestWaitHistory(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	if err := c.WaitHistory(context.Background()); !errors.Is(err, ErrNoHistory) {
		t.Errorf("without a key: %v, want ErrNoHistory", err)
	}
	stop(t, c)

	key := [32]byte{1}
	r.device.EphemeralBackupKey = libsignalgo.BytesToBackupKey(key[:])
	must(t, r.db.Signal().PutDevice(t.Context(), &r.device.DeviceData))
	answers := make(chan string)
	r.server.answer = func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, "/v1/devices/transfer_archive") {
			return 200, <-answers
		}
		return answer(q)
	}
	wait := func(c *libClient) <-chan error {
		result := make(chan error, 1)
		go func() { result <- c.WaitHistory(context.Background()) }()
		r.server.waitRequest(t, "GET", "/v1/devices/transfer_archive")
		return result
	}
	c, _, _ = r.connect(t)
	result := wait(c)
	stop(t, c)
	if err := waitFor(t, result, "the wait to end"); err == nil || errors.Is(err, ErrNoHistory) {
		t.Errorf("stopped: %v, want an error that says nothing of the history", err)
	}
	send(t, answers, "", "the end of the request nobody waits for")

	c, _, _ = r.connect(t) // the key is still there
	result = wait(c)
	send(t, answers, `{"error":"CONTINUE_WITHOUT_UPLOAD"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); !errors.Is(err, ErrNoHistory) {
		t.Errorf("no upload: %v, want ErrNoHistory", err)
	}
	result = wait(c)
	send(t, answers, `{"error":"RELINK_REQUESTED"}`, "the phone's answer")
	if err := waitFor(t, result, "the answer"); err == nil || errors.Is(err, ErrNoHistory) {
		t.Errorf("relink: %v, want another error", err)
	}
}
