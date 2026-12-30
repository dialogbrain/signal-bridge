package signal

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

// lostConnection, in place of a status: the connection is lost before the answer.
const lostConnection = 0

// answers plays Signal's answers to the requests whose path begins so, one after
// another. Later ones, and all others, get the usual answer.
type answers struct {
	mu     sync.Mutex
	prefix string
	next   []uint32
	lose   func()
	usual  func(r request) (uint32, string)
}

func (a *answers) answer(r request) (uint32, string) {
	a.mu.Lock()
	if a.prefix == "" || !strings.HasPrefix(r.path, a.prefix) || len(a.next) == 0 {
		a.mu.Unlock()
		return a.usual(r)
	}
	status := a.next[0]
	a.next = a.next[1:]
	a.mu.Unlock()
	switch {
	case status == lostConnection:
		a.lose()
	case status == 409 && strings.Contains(r.path, "multi_recipient"):
		return status, "[]"
	}
	return status, "{}"
}

func (a *answers) give(prefix string, statuses ...uint32) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prefix, a.next = prefix, statuses
}

func (a *answers) wantAllGiven(t *testing.T) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.next) != 0 {
		t.Errorf("%v: nobody has asked for these answers", a.next)
	}
}

// wantSendError checks that an error is this one of those after which nobody has got
// the message, or none of them for nil.
func wantSendError(t *testing.T, err, want error) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	for _, is := range []error{ErrRateLimited, ErrRefused, ErrNotSent, signalmeow.ErrUnregisteredUser} {
		if errors.Is(err, is) != (is == want) {
			t.Errorf("error = %v, want %v", err, want)
			return
		}
	}
}

// retryCase is what Signal answers one after another. want is nil when somebody may
// have got the message.
type retryCase struct {
	statuses []uint32
	want     error
}

// The library repeats a request by itself, and tells only how the last try ended. The
// one before may have arrived. It says so in its log alone: when a new version words
// that differently, this fails.
func TestRefusalAfterARetryOfTheLibrary(t *testing.T) {
	for name, c := range map[string]retryCase{
		"500, 429":             {[]uint32{500, 429}, nil},
		"503, 403":             {[]uint32{503, 403}, nil},
		"500, 404":             {[]uint32{500, 404}, nil},
		"500, 409, 429":        {[]uint32{500, 409, 429}, nil},
		"409, 500, 429":        {[]uint32{409, 500, 429}, nil},
		"lost connection, 429": {[]uint32{lostConnection, 429}, nil},
		"lost connection, 404": {[]uint32{lostConnection, 404}, nil},
		"always 500":           {[]uint32{500, 500, 500, 500}, nil},
		"409, 429":             {[]uint32{409, 429}, ErrRateLimited},
		"410, 404":             {[]uint32{410, 404}, signalmeow.ErrUnregisteredUser},
		"409, 409, 403":        {[]uint32{409, 409, 403}, ErrRefused},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			a := &answers{usual: answer}
			r.server.answer = a.answer
			c1, conn, _ := r.connect(t)
			a.lose = c1.authed.ForceReconnect // after any other loss the library waits 10 seconds
			r.receive(t, conn, "hello")
			path := "/v1/messages/" + r.peer.ACI.String()
			r.server.waitRequest(t, "PUT", path) // the delivery receipt
			a.give(path, c.statuses...)
			_, err := c1.Send(context.Background(), r.toPeer(), text("answer"))
			wantSendError(t, err, c.want)
			a.wantAllGiven(t)
			a.give(path)
			if _, err := c1.Send(context.Background(), r.toPeer(), text("next")); c.statuses[len(c.statuses)-1] != 404 && err != nil {
				t.Errorf("the next send: %v, want no trace of the one before", err)
			}
		})
	}
}

const testMasterKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

// inGroup gives the library a group of these people as if it had read it, and what it
// needs to send one message for all of them. A real endorsement takes the secret keys
// of Signal's server, so this goes past the library's own way.
func (r *clientRig) inGroup(t *testing.T, c *libClient, endorsed bool, members ...uuid.UUID) string {
	t.Helper()
	group := &signalmeow.Group{GroupIdentifier: testGroupID, GroupMasterKey: testMasterKey, Revision: 1}
	endorsements := &signalmeow.SendEndorsementCache{
		Expiration: time.Now().Add(time.Hour), MemberEndorsements: map[libsignalgo.ServiceID]libsignalgo.GroupSendEndorsement{},
	}
	for _, m := range members {
		group.Members = append(group.Members, &signalmeow.GroupMember{ACI: m})
		if endorsed {
			endorsements.MemberEndorsements[libsignalgo.NewACIServiceID(m)] = nil
			must(t, r.device.RecipientStore.StoreProfileKey(context.Background(), m, libsignalgo.ProfileKey{1}))
		}
	}
	field := reflect.ValueOf(c.lib.GroupCache).Elem().FieldByName("data")
	groups := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem()
	entry := reflect.New(groups.Type().Elem().Elem())
	entry.Elem().FieldByName("Group").Set(reflect.ValueOf(group))
	entry.Elem().FieldByName("SendEndorsementCache").Set(reflect.ValueOf(endorsements))
	groups.SetMapIndex(reflect.ValueOf(types.GroupIdentifier(testGroupID)), entry)
	return Chat{Group: testGroupID}.String()
}

// certificate is what a device shows instead of its name. The receiver checks it, the
// library does not.
func (r *clientRig) certificate(t *testing.T) string {
	t.Helper()
	root, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	server, err := libsignalgo.GenerateIdentityKeyPair()
	must(t, err)
	serverCertificate, err := libsignalgo.NewServerCertificate(1, server.GetPublicKey(), root.GetPrivateKey())
	must(t, err)
	own, err := libsignalgo.NewSenderCertificate(
		libsignalgo.NewSealedSenderAddress("", r.device.ACI, uint32(r.device.DeviceID)), r.device.ACIIdentityKeyPair.GetPublicKey(),
		time.Now().Add(30*24*time.Hour), serverCertificate, server.GetPrivateKey(),
	)
	must(t, err)
	serialized, err := own.Serialize()
	must(t, err)
	return fmt.Sprintf(`{"certificate":%q}`, base64.StdEncoding.EncodeToString(serialized))
}

func (r *clientRig) groupClient(t *testing.T) (*libClient, *answers) {
	t.Helper()
	introduce(t, r.device, r.peer)
	certificate := r.certificate(t)
	a := &answers{usual: func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, "/v1/certificate/delivery") {
			return 200, certificate
		}
		return answer(q)
	}}
	r.server.answer = a.answer
	c, _, _ := r.connect(t)
	a.lose = c.unauthed.ForceReconnect
	return c, a
}

func TestGroupRefusalAfterARetryOfTheLibrary(t *testing.T) {
	for name, c := range map[string]retryCase{
		"429":                  {[]uint32{429}, ErrRateLimited},
		"413":                  {[]uint32{413}, ErrRefused},
		"403":                  {[]uint32{403}, ErrRefused},
		"409, 429":             {[]uint32{409, 429}, ErrRateLimited},
		"500, 429":             {[]uint32{500, 429}, nil},
		"503, 403":             {[]uint32{503, 403}, nil},
		"lost connection, 429": {[]uint32{lostConnection, 429}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			client, a := r.groupClient(t)
			chat := r.inGroup(t, client, true, r.device.ACI, r.peer.ACI)
			a.give("/v1/messages/multi_recipient", c.statuses...)
			_, err := client.Send(context.Background(), chat, text("hello"))
			wantSendError(t, err, c.want)
			a.wantAllGiven(t)
			a.give("")
			if o, err := client.Send(context.Background(), chat, text("next")); err != nil || o != (Outcome{Delivered: 1}) {
				t.Errorf("the next send: %+v, %v", o, err)
			}
		})
	}
}

// Without a common key each member gets a message of their own, and the library tells
// the error of one of them only.
func TestGroupWhoseMembersAreSentToOneByOne(t *testing.T) {
	for name, c := range map[string]retryCase{
		"404":      {[]uint32{404}, signalmeow.ErrUnregisteredUser},
		"500, 404": {[]uint32{500, 404}, nil},
		"429":      {[]uint32{429}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			client, a := r.groupClient(t)
			chat := r.inGroup(t, client, false, r.device.ACI, r.peer.ACI)
			a.give("/v1/messages/"+r.peer.ACI.String(), c.statuses...)
			_, err := client.Send(context.Background(), chat, text("hello"))
			wantSendError(t, err, c.want)
			a.wantAllGiven(t)
		})
	}
}

// The first message to somebody needs their keys first. Without them nothing has left.
func TestKeysThatAreNotGiven(t *testing.T) {
	r := newClientRig(t)
	a := &answers{usual: answer}
	r.server.answer = a.answer
	r.server.headers = []string{"Retry-After:30"}
	c, _, _ := r.connect(t)
	for status, want := range map[uint32]struct {
		err       error
		challenge bool
	}{
		429: {ErrRateLimited, false},
		413: {ErrRateLimited, false},
		428: {ErrRateLimited, true},
		500: {ErrNotSent, false},
		404: {signalmeow.ErrUnregisteredUser, false},
	} {
		stranger := uuid.NewString()
		a.give("/v2/keys/"+stranger, status)
		_, err := c.Send(context.Background(), userPrefix+stranger, text("hello"))
		wantSendError(t, err, want.err)
		var limited *RateLimited
		if errors.As(err, &limited) && limited.Challenge != want.challenge {
			t.Errorf("after %d: %+v", status, limited)
		}
		a.wantAllGiven(t)
	}
}

func TestWhichLogLinesTellOfAnUnclearRetry(t *testing.T) {
	type line struct {
		message string
		status  int // 0 for none
	}
	for l, unclear := range map[line]bool{
		{"Received nil response, retrying recursively", 0}:                                               true,
		{"Multi-recipient send failed with server error, retrying", 0}:                                   true,
		{"2nd try sendMessage error", 500}:                                                               true,
		{"2nd try sendMessage error", 503}:                                                               true,
		{"2nd try sendMessage error", 0}:                                                                 true,
		{"2nd try sendMessage error", 504}:                                                               true,
		{"2nd try sendMessage error", 401}:                                                               false,
		{"2nd try sendMessage error", 409}:                                                               false,
		{"2nd try sendMessage error", 410}:                                                               false,
		{"Something a later version writes, trying again", 0}:                                            true,
		{"Will Retry this somehow", 0}:                                                                   true,
		{"3rd try sendMessage error", 409}:                                                               true,
		{"Failed to send to user", 0}:                                                                    false,
		{"Got session not found error from libsignal, trying to refetch prekeys", 0}:                     false,
		{"Got session not found error for group send from libsignal, resetting session and retrying", 0}: false,
		{"Failed to send sender key distribution message due to device changes, will retry", 0}:          false,
		{"Multi-recipient send failed due to outdated device list, refreshing and retrying", 0}:          false,
		{"Multi-recipient send failed, falling back to normal send", 0}:                                  false,
	} {
		var logs logBuffer
		watch := &retryWatch{}
		log := watch.logger(zerolog.New(&logs))
		log = log.With().Str("action", "send content").Logger()
		event := log.Warn()
		if l.status != 0 {
			event.Uint32("response_status", uint32(l.status))
		}
		event.Msg(l.message)
		if watch.unclear() != unclear {
			t.Errorf("%+v: unclear = %v, want %v", l, !unclear, unclear)
		}
		if !strings.Contains(logs.String(), l.message) {
			t.Errorf("%+v is not in the log: %s", l, &logs)
		}
	}
}
