package signal

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
	"google.golang.org/protobuf/proto"
)

// serverAddress is where every request of the library goes, whatever host it is
// for. Without a server requests fail: no test can reach Signal.
var serverAddress atomic.Pointer[string]

func TestMain(m *testing.M) {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		address := serverAddress.Load()
		if address == nil {
			return nil, errors.New("no server in this test")
		}
		return new(net.Dialer).DialContext(ctx, "tcp", *address)
	}
	transport := &http.Transport{DialContext: dial, DialTLSContext: dial, DisableKeepAlives: true}
	client := &http.Client{Transport: mediaTransport{transport}}
	web.SignalHTTPClient, web.SignalUploadHTTPClient = client, client
	os.Exit(m.Run())
}

type request struct{ verb, path string }

// server plays Signal's server: the websockets with and without a sign-in.
type server struct {
	t *testing.T
	// refuse, unless 0, is the status a websocket is refused with.
	refuse func(signedIn bool) int
	// answer gives the status and body for a request of the client.
	answer func(r request) (uint32, string)
	// bodies, if set, gets the body of every request before it is answered.
	bodies func(r request, body []byte)
	// headers go with every answer.
	headers []string
	// requests gets what the client has asked, confirmed the ids of the events it
	// has confirmed.
	requests  chan request
	confirmed chan uint64
	// devices gets every connection of a device that signs in.
	devices chan *deviceConn

	// linking serves the websocket of a new device, to which scanned gives what a phone sends.
	linking func(ws *websocket.Conn)
	scanned chan *signalpb.ProvisionEnvelope

	mu     sync.Mutex
	nextID uint64
	file   []byte // the last one uploaded
	cdn    http.HandlerFunc
}

// setCDN makes somebody else answer who asks for a file, instead of the last one uploaded.
func (s *server) setCDN(answer http.HandlerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cdn = answer
}

type deviceConn struct {
	server *server
	ws     *websocket.Conn
}

// answer takes every message, and has nothing of what is asked for.
func answer(r request) (uint32, string) {
	if r.verb == http.MethodPut && strings.HasPrefix(r.path, "/v1/messages/") {
		return 200, "{}"
	}
	return 404, ""
}

func newServer(t *testing.T) *server {
	t.Helper()
	s := &server{
		t:        t,
		refuse:   func(bool) int { return 0 },
		answer:   answer,
		requests: make(chan request, 1000), confirmed: make(chan uint64, 100), devices: make(chan *deviceConn, 10),
		scanned: make(chan *signalpb.ProvisionEnvelope, 1),
	}
	listening := httptest.NewServer(http.HandlerFunc(s.serve))
	address := listening.Listener.Addr().String()
	serverAddress.Store(&address)
	t.Cleanup(func() {
		serverAddress.Store(nil)
		listening.CloseClientConnections()
		listening.Close()
	})
	return s
}

func (s *server) serve(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/attachments/") {
		s.mu.Lock()
		cdn := s.cdn
		s.mu.Unlock()
		if cdn != nil {
			cdn(w, r)
			return
		}
		s.serveFile(w, r)
		return
	}
	_, _, signedIn := r.BasicAuth()
	if status := s.refuse(signedIn); status != 0 {
		w.WriteHeader(status)
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer ws.CloseNow()
	ws.SetReadLimit(1 << 20)
	if strings.HasPrefix(r.URL.Path, web.WebsocketProvisioningPath) && s.linking != nil {
		s.linking(ws)
		return
	}
	if signedIn {
		s.devices <- &deviceConn{s, ws}
	}
	for {
		_, data, err := ws.Read(context.Background())
		if err != nil {
			return
		}
		var m signalpb.WebSocketMessage
		if err := proto.Unmarshal(data, &m); err != nil {
			s.t.Errorf("message of the client: %v", err)
			return
		}
		if m.GetType() == signalpb.WebSocketMessage_RESPONSE {
			s.confirmed <- m.Response.GetId()
			continue
		}
		req := request{m.Request.GetVerb(), m.Request.GetPath()}
		s.requests <- req
		if s.bodies != nil {
			s.bodies(req, m.Request.GetBody())
		}
		go func() {
			status, body := s.answer(req)
			write(ws, &signalpb.WebSocketMessage{
				Type:     signalpb.WebSocketMessage_RESPONSE.Enum(),
				Response: &signalpb.WebSocketResponseMessage{Id: m.Request.Id, Status: &status, Body: []byte(body), Headers: s.headers},
			})
		}()
	}
}

func (s *server) serveFile(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.Method == http.MethodPost {
		s.file, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusCreated)
		return
	}
	_, _ = w.Write(s.file)
}

func write(ws *websocket.Conn, m *signalpb.WebSocketMessage) {
	data, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	_ = ws.Write(context.Background(), websocket.MessageBinary, data)
}

// deliver sends the device an envelope and returns the id it is confirmed by.
func (d *deviceConn) deliver(e *signalpb.Envelope) uint64 {
	body, err := proto.Marshal(e)
	if err != nil {
		panic(err)
	}
	return d.request("/api/v1/message", body)
}

func (d *deviceConn) request(path string, body []byte) uint64 {
	d.server.mu.Lock()
	d.server.nextID++
	id := d.server.nextID
	d.server.mu.Unlock()
	write(d.ws, &signalpb.WebSocketMessage{
		Type:    signalpb.WebSocketMessage_REQUEST.Enum(),
		Request: &signalpb.WebSocketRequestMessage{Id: &id, Verb: proto.String(http.MethodPut), Path: &path, Body: body},
	})
	return id
}

// waitRequest waits for a request whose path begins so.
func (s *server) waitRequest(t *testing.T, verb, prefix string) {
	t.Helper()
	for {
		if r := waitFor(t, s.requests, verb+" "+prefix); r.verb == verb && strings.HasPrefix(r.path, prefix) {
			return
		}
	}
}

func (s *server) wantUnconfirmed(t *testing.T) {
	t.Helper()
	select {
	case id := <-s.confirmed:
		t.Errorf("event %d was confirmed", id)
	case <-time.After(20 * time.Millisecond):
	}
}

// introduce gives from a session with to, as if from had asked Signal's server
// for to's keys.
func introduce(t *testing.T, from, to *signalstore.Device) {
	t.Helper()
	introduceWith(t, from, to, keyIDs{signed: 1, kyber: 1})
}

// keyIDs is which of the device's keys somebody says to have used. once is a
// one-time key, 0 for none.
type keyIDs struct{ once, signed, kyber uint32 }

func introduceWith(t *testing.T, from, to *signalstore.Device, ids keyIDs) {
	t.Helper()
	ctx := context.Background()
	signed, err := to.ACIPreKeyStore.LoadSignedPreKey(ctx, 1)
	must(t, err)
	signedKey, err := signed.GetPublicKey()
	must(t, err)
	signedSignature, err := signed.GetSignature()
	must(t, err)
	kyber, err := to.ACIPreKeyStore.LoadKyberPreKey(ctx, 1)
	must(t, err)
	kyberKey, err := kyber.GetPublicKey()
	must(t, err)
	kyberSignature, err := kyber.GetSignature()
	must(t, err)
	var onceKey *libsignalgo.PublicKey
	if ids.once != 0 {
		onceKey = signedKey // any will do
	}
	bundle, err := libsignalgo.NewPreKeyBundle(
		uint32(to.ACIRegistrationID), uint32(to.DeviceID), ids.once, onceKey, ids.signed, signedKey, signedSignature,
		ids.kyber, kyberKey, kyberSignature, to.ACIIdentityKeyPair.GetIdentityKey(),
	)
	must(t, err)
	must(t, libsignalgo.ProcessPreKeyBundle(
		ctx, bundle, address(t, to), address(t, from), from.ACISessionStore, from.ACIIdentityStore,
	))
}

func address(t *testing.T, d *signalstore.Device) *libsignalgo.Address {
	t.Helper()
	a, err := d.ACIServiceID().Address(uint(d.DeviceID))
	must(t, err)
	return a
}

// encrypt makes the envelope in which from sends content to to.
func encrypt(t *testing.T, from, to *signalstore.Device, content *signalpb.Content) *signalpb.Envelope {
	t.Helper()
	plain, err := proto.Marshal(content)
	must(t, err)
	message, err := libsignalgo.Encrypt(
		context.Background(), append(plain, 0x80), address(t, to), address(t, from), from.ACISessionStore, from.ACIIdentityStore,
	)
	must(t, err)
	encrypted, err := message.Serialize()
	must(t, err)
	kind, err := message.MessageType()
	must(t, err)
	envelope := signalpb.Envelope_DOUBLE_RATCHET
	if kind == libsignalgo.CiphertextMessageTypePreKey {
		envelope = signalpb.Envelope_PREKEY_MESSAGE
	}
	return &signalpb.Envelope{
		Type:                 envelope.Enum(),
		SourceServiceId:      proto.String(from.ACI.String()),
		SourceDeviceId:       proto.Uint32(uint32(from.DeviceID)),
		DestinationServiceId: proto.String(to.ACI.String()),
		ClientTimestamp:      proto.Uint64(1735689600000),
		ServerTimestamp:      proto.Uint64(1735689600000),
		Content:              encrypted,
	}
}
