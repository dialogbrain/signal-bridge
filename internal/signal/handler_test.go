package signal

import (
	"context"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	selfNumber = "+10000000009"
	peerNumber = "+10000000001"
)

// handlerRig is a Handler of the account "a" of testSelf, which knows the peer's ids
// and number.
type handlerRig struct {
	*Handler
	db   *store.DB
	logs *logBuffer
	// accept answers for the intake. accepted is what it was given.
	accept   func(store.Event) bool
	accepted []store.Event
	posted   chan store.Event
	// proceed, if set, is what the poster waits for.
	proceed chan struct{}
	// panics makes the poster panic.
	panics bool
}

func (r *handlerRig) Accept(_ context.Context, e store.Event) bool {
	r.accepted = append(r.accepted, e)
	return r.accept(e)
}

func (r *handlerRig) PostNow(_ context.Context, e store.Event) {
	if r.proceed != nil {
		<-r.proceed
	}
	if r.panics {
		panic("on " + peerNumber)
	}
	r.posted <- e
}

func newHandlerRig(t *testing.T) *handlerRig {
	t.Helper()
	ctx := context.Background()
	r := &handlerRig{
		db: store.TestDB(t), logs: &logBuffer{}, posted: make(chan store.Event, 100),
		accept: func(store.Event) bool { return true },
	}
	self := device(t, testSelf.ACI, 2, "password")
	self.PNI, self.Number = testSelf.PNI, selfNumber
	must(t, r.db.Signal().PutDevice(ctx, self))
	must(t, r.db.Bind(ctx, store.Binding{AccountID: "a", ACI: testSelf.ACI, DeviceID: 2}))
	keys, err := r.db.Signal().DeviceByACI(ctx, testSelf.ACI)
	must(t, err)
	_, err = keys.RecipientStore.UpdateRecipientE164(ctx, uuid.MustParse(peerACI), uuid.MustParse(peerPNI), peerNumber)
	must(t, err)
	r.Handler = NewHandler(r.db, r, r, testRefOf(testSelf.ACI), zerolog.New(r.logs))
	r.now = func() time.Time { return time.UnixMilli(sentAt) }
	return r
}

func (r *handlerRig) handle(t *testing.T, e events.SignalEvent, want bool) {
	t.Helper()
	if got := r.Handle(context.Background(), "a", e); got != want {
		t.Errorf("Handle(%T) = %v, want %v", e, got, want)
	}
}

func hello() *signalpb.DataMessage { return data(&signalpb.DataMessage{Body: proto.String("hello")}) }

func TestHandlerStoresWhatItKnows(t *testing.T) {
	peer := object{"author_pni": peerPNI, "author_number": peerNumber}
	receipt := &events.Receipt{Sender: uuid.MustParse(peerACI), Content: &signalpb.ReceiptMessage{Timestamp: []uint64{1}}}
	for name, c := range map[string]struct {
		event events.SignalEvent
		want  object
	}{
		"a message": {said(hello()), message(with(peer, object{"text": "hello"}))},
		"of a stranger": {saidBy(thirdACI, testGroupID, hello()), message(with(author(thirdACI, ""), object{
			"text": "hello", "chat": groupChat, "message_ref": "signal:" + thirdACI + ":1735689600123",
		}))},
		"of somebody known by PNI": { // the reference stays as it was
			saidBy(peerPNI, "PNI:"+peerPNI, hello()),
			message(with(author(peerACI, peerPNI), object{
				"author": "PNI:" + peerPNI, "author_number": peerNumber, "text": "hello",
				"chat": "signal:u:PNI:" + peerPNI, "message_ref": "signal:PNI:" + peerPNI + ":1735689600123",
			})),
		},
		// These two have no time of their own.
		"a receipt": {receipt, with(with(author(peerACI, ""), peer), object{
			"type": "delivered", "message_refs": []any{"signal:" + selfACI + ":1"},
		})},
		"a merge": {
			&events.ACIFound{
				PNI: libsignalgo.NewPNIServiceID(uuid.MustParse(peerPNI)), ACI: libsignalgo.NewACIServiceID(uuid.MustParse(peerACI)),
			},
			object{"pni": peerPNI, "aci": peerACI},
		},
		"the account's own": { // whose number only the device has
			saidBy(selfACI, peerACI, hello()),
			message(with(author(selfACI, selfPNI), object{
				"author_number": selfNumber, "from_me": true, "text": "hello", "message_ref": "signal:" + selfACI + ":1735689600123",
			})),
		},
		"a new safety number": {
			&events.IdentityChange{ServiceID: libsignalgo.NewACIServiceID(uuid.MustParse(peerACI))},
			message(with(peer, object{"kind": "system", "system": object{"type": "safety_number_changed"}})),
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newHandlerRig(t)
			r.handle(t, c.event, true)
			if len(r.accepted) != 1 {
				t.Fatalf("stored %+v, want one event", r.accepted)
			}
			e := r.accepted[0]
			if e.AccountID != "a" || !e.TS.Equal(time.UnixMilli(sentAt)) {
				t.Errorf("event = %+v, want one of a, now", e)
			}
			if data, want := canonical(t, e.Data), canonical(t, c.want); data != want {
				t.Errorf("data = %s\nwant %s", data, want)
			}
		})
	}
}

// Both ids of a person have keys of their own, which change together.
func TestSafetyNumberOfAPersonIsOne(t *testing.T) {
	r := newHandlerRig(t)
	r.handle(t, &events.IdentityChange{ServiceID: libsignalgo.NewPNIServiceID(uuid.MustParse(peerPNI))}, true)
	r.handle(t, &events.IdentityChange{ServiceID: libsignalgo.NewACIServiceID(uuid.MustParse(peerACI))}, true)
	if len(r.accepted) != 2 {
		t.Fatalf("%d events, want 2", len(r.accepted))
	}
	want := message(object{
		"author_pni": peerPNI, "author_number": peerNumber, "kind": "system", "system": object{"type": "safety_number_changed"},
	})
	for _, e := range r.accepted {
		if e.DedupKey != "safety_number_changed:"+peerACI+":2025-01-01" || canonical(t, e.Data) != canonical(t, want) {
			t.Errorf("event = %+v, want %v", e, want)
		}
	}
}

func TestIdentityChangeOfNobody(t *testing.T) {
	r := newHandlerRig(t)
	r.handle(t, &events.IdentityChange{}, true)
	r.handle(t, (*events.IdentityChange)(nil), true)
	if len(r.accepted) != 0 {
		t.Errorf("stored %+v, want nothing", r.accepted)
	}
}

func TestHandlerNotesTheChat(t *testing.T) {
	timed := func(m *signalpb.DataMessage) *signalpb.DataMessage {
		m.ExpireTimer, m.ExpireTimerVersion = proto.Uint32(60), proto.Uint32(3)
		return m
	}
	before := store.Chat{Revision: 5, Timer: 10, TimerVersion: 2}
	for name, c := range map[string]struct {
		event events.SignalEvent
		chat  string
		want  store.Chat
	}{
		"a message":        {said(timed(hello())), peerChat, store.Chat{Revision: 5, Timer: 60, TimerVersion: 3}},
		"in a group":       {inGroup(timed(hello())), groupChat, store.Chat{Revision: 7, Timer: 60, TimerVersion: 3}},
		"from the phone":   {saidBy(selfACI, peerACI, timed(hello())), peerChat, store.Chat{Revision: 5, Timer: 60, TimerVersion: 3}},
		"without a timer":  {said(hello()), peerChat, before},
		"a changed timer":  {said(timed(&signalpb.DataMessage{Flags: proto.Uint32(flagExpirationTimer)})), peerChat, store.Chat{Revision: 5, Timer: 60, TimerVersion: 3}},
		"a group's change": {inGroup(&signalpb.DataMessage{GroupV2: &signalpb.GroupContextV2{GroupChange: []byte("change")}}), groupChat, store.Chat{Revision: 7, Timer: 10, TimerVersion: 2}},
		"nothing in it":    {inGroup(&signalpb.DataMessage{}), groupChat, store.Chat{Revision: 7, Timer: 10, TimerVersion: 2}},
		// Clients do not tell the timer of the chat with these.
		"a reaction": {inGroup(timed(&signalpb.DataMessage{Reaction: &signalpb.DataMessage_Reaction{}})), groupChat, store.Chat{Revision: 7, Timer: 10, TimerVersion: 2}},
		"an edit":    {inGroup(&signalpb.EditMessage{DataMessage: timed(hello())}), groupChat, store.Chat{Revision: 7, Timer: 10, TimerVersion: 2}},
		"typing":     {inGroup(&signalpb.TypingMessage{}), groupChat, before},
	} {
		t.Run(name, func(t *testing.T) {
			r := newHandlerRig(t)
			must(t, r.db.Note(context.Background(), "a", c.chat, before.Revision, before.Timer, before.TimerVersion))
			r.handle(t, c.event, true)
			got, err := r.db.Chat(context.Background(), "a", c.chat)
			if got.Notes = 0; err != nil || got != c.want {
				t.Errorf("chat = %+v, %v, want %+v", got, err, c.want)
			}
		})
	}
}

// The two events of one of the library's are stored in order, and nothing goes on
// after the first that is not.
func TestRefusedEventEndsTheHandling(t *testing.T) {
	for refused, want := range map[string]struct{ stored, chats int }{"group_changed": {1, 0}, "message": {2, 0}, "": {2, 1}} {
		r := newHandlerRig(t)
		r.accept = func(e store.Event) bool { return e.Kind != refused }
		r.handle(t, conversions["group change with a text"].event, refused == "")
		if len(r.accepted) != want.stored {
			t.Errorf("without %q: %d events, want %d", refused, len(r.accepted), want.stored)
		}
		if n := store.TestCount(t, r.db, `SELECT count(*) FROM chats`); n != want.chats {
			t.Errorf("without %q: %d chats noted, want %d", refused, n, want.chats)
		}
	}
}

func TestDatabaseFailureRefusesTheEvent(t *testing.T) {
	for table, stored := range map[string]int{"bindings": 0, "signalmeow_recipients": 0, "chats": 1} {
		t.Run(table, func(t *testing.T) {
			r := newHandlerRig(t)
			store.TestExec(t, r.db, `ALTER TABLE `+table+` RENAME TO gone`)
			r.handle(t, said(hello()), false)
			if len(r.accepted) != stored {
				t.Errorf("%d events stored, want %d", len(r.accepted), stored)
			}
			r.handle(t, said(&signalpb.TypingMessage{}), true)
			store.TestExec(t, r.db, `ALTER TABLE gone RENAME TO `+table)
			r.handle(t, said(hello()), true)
			if last := len(r.accepted) - 1; r.accepted[last].DedupKey != r.accepted[0].DedupKey {
				t.Errorf("the repeat has another key: %+v", r.accepted)
			}
		})
	}
}

func TestTypingSkipsTheOutbox(t *testing.T) {
	r := newHandlerRig(t)
	r.accept = func(store.Event) bool { return false }
	r.proceed = make(chan struct{})
	r.handle(t, conversions["typing"].event, true) // while the poster still waits
	close(r.proceed)
	e := waitFor(t, r.posted, "the typing notice")
	want := with(author(peerACI, peerPNI), object{"author_number": peerNumber, "chat": peerChat, "started": true})
	if e.Kind != "typing" || e.AccountID != "a" || canonical(t, e.Data) != canonical(t, want) {
		t.Errorf("event = %+v, want %v", e, want)
	}
	if len(r.accepted) != 0 {
		t.Errorf("stored %+v, want nothing", r.accepted)
	}
}

// The handler takes one event at a time: typing must not hold up the messages.
func TestTypingDoesNotWaitForTheDatabase(t *testing.T) {
	r := newHandlerRig(t)
	unlock := store.TestLockReads(t, r.db, "bindings")
	typing := conversions["typing"].event
	answered := make(chan bool, 1)
	go func() { answered <- r.Handle(context.Background(), "a", typing) }()
	select {
	case ok := <-answered:
		if !ok {
			t.Error("Handle = false, want true")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Handle waits for the database")
	}
	unlock()
	waitFor(t, r.posted, "the typing notice, once the database answers")

	store.TestLockReads(t, r.db, "bindings")
	r.typingWithin = 20 * time.Millisecond
	r.typing(context.Background(), "a", typing)
	if len(r.posted) != 0 {
		t.Errorf("posted %+v, want it dropped", <-r.posted)
	}
}

// It runs outside of what the client guards: a panic would end the process, for all
// accounts.
func TestPanicOnATypingNoticeDropsIt(t *testing.T) {
	r := newHandlerRig(t)
	r.panics = true
	r.handle(t, conversions["typing"].event, true)
	waitUntil(t, "the panic is logged", func() bool { return strings.Contains(r.logs.String(), "panicked") })
	if logs := r.logs.String(); !strings.Contains(logs, "typing") || strings.Contains(logs, peerNumber) || strings.Contains(logs, peerACI) {
		t.Errorf("log = %s, want the kind and nothing of the event", logs)
	}
	r.panics = false
	r.handle(t, conversions["typing"].event, true)
	waitFor(t, r.posted, "the next typing notice")
}

func TestIgnoredEvents(t *testing.T) {
	r := newHandlerRig(t)
	must(t, r.db.Close()) // they do not need it
	for _, e := range []events.SignalEvent{
		&events.QueueEmpty{}, &events.PrimaryDeviceSeen{}, &events.ContactList{}, &events.ViewOnceOpen{},
		&events.ProfileKeyChanged{}, &events.Call{}, &events.DeleteForMe{}, &events.MessageRequestResponse{}, &events.LoggedOut{},
	} {
		r.handle(t, e, true)
	}
	if len(r.accepted) != 0 || r.logs.String() != "" {
		t.Errorf("stored %+v, logged %s, want nothing", r.accepted, r.logs)
	}
}

// futureEvent is an event only a later version of the library has.
type futureEvent struct{ events.SignalEvent }

func TestUnknownEventDoesNotStopTheQueue(t *testing.T) {
	r := newHandlerRig(t)
	r.handle(t, futureEvent{}, true)
	r.handle(t, futureEvent{}, true)
	if n := r.unknown.Load(); n != 2 {
		t.Errorf("%d counted, want 2", n)
	}
	if n := strings.Count(r.logs.String(), `"type":"signal.futureEvent"`); n != 2 {
		t.Errorf("log = %s, want the type's name twice", r.logs)
	}
	r.handle(t, said(hello()), true)
	if len(r.accepted) != 1 {
		t.Errorf("%d events stored after it, want 1", len(r.accepted))
	}
}

// futureContent is something to say that only a later version of the library has.
type futureContent struct{ signalpb.ChatEventContent }

func TestUnknownPartOfAKnownEvent(t *testing.T) {
	r := newHandlerRig(t)
	r.handle(t, said(futureContent{}), true)
	r.handle(t, &events.Receipt{Content: &signalpb.ReceiptMessage{
		Type: signalpb.ReceiptMessage_Type(9).Enum(), Timestamp: []uint64{1},
	}}, true)
	if n := r.unknown.Load(); n != 2 {
		t.Errorf("%d counted, want 2", n)
	}
	for _, name := range []string{`"type":"signal.futureContent"`, `"type":"signalpb.ReceiptMessage_Type(9)"`} {
		if !strings.Contains(r.logs.String(), name) {
			t.Errorf("log = %s, want %s in it", r.logs, name)
		}
	}
	if len(r.accepted) != 0 {
		t.Errorf("stored %+v, want nothing", r.accepted)
	}
}

// receivers names the types of a package of the library that have this method.
func receivers(t *testing.T, path, method string) []string {
	t.Helper()
	pkg, err := build.Import("go.mau.fi/mautrix-signal/pkg/signalmeow/"+path, ".", build.FindOnly)
	must(t, err)
	files, err := filepath.Glob(filepath.Join(pkg.Dir, "*.go"))
	must(t, err)
	var names []string
	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		must(t, err)
		for _, decl := range file.Decls {
			if f, ok := decl.(*ast.FuncDecl); ok && f.Name.Name == method && f.Recv != nil {
				names = append(names, "*"+file.Name.Name+"."+f.Recv.List[0].Type.(*ast.StarExpr).X.(*ast.Ident).Name)
			}
		}
	}
	slices.Sort(names)
	return names
}

// A new version of the library that adds an event, or something to say in a chat,
// fails here: somebody has to say what becomes of it.
func TestEveryLibraryEventIsNamed(t *testing.T) {
	library := receivers(t, "events", "isSignalEvent")
	named := slices.Sorted(maps.Keys(convertedEvents))
	named = slices.Sorted(slices.Values(append(named, slices.Collect(maps.Keys(ignoredEvents))...)))
	if len(library) == 0 || !slices.Equal(library, named) {
		t.Errorf("the library has %v\nnamed are %v", library, named)
	}
	contents := receivers(t, "protobuf/signalpb", "isChatEventContent")
	if named := slices.Sorted(maps.Keys(convertedContents)); len(contents) == 0 || !slices.Equal(contents, named) {
		t.Errorf("the library has %v to say in a chat\nnamed are %v", contents, named)
	}
	made := map[string]bool{"*events.IdentityChange": true} // see TestHandlerStoresWhatItKnows
	for _, c := range conversions {
		if len(c.want) > 0 {
			made[fmt.Sprintf("%T", c.event)] = true
		}
	}
	if !maps.Equal(made, convertedEvents) {
		t.Errorf("events are made of %v, named as converted are %v", made, convertedEvents)
	}
}

func TestNoTextInLogs(t *testing.T) {
	r := newHandlerRig(t)
	list := slices.Collect(maps.Values(conversions))
	list = append(list, conversion{event: futureEvent{said(hello())}}, conversion{event: said(futureContent{hello()})},
		conversion{event: &events.IdentityChange{ServiceID: libsignalgo.NewACIServiceID(uuid.MustParse(peerACI))}})
	every := func() {
		t.Helper()
		for _, c := range list {
			r.Handle(context.Background(), "an-account-id", c.event) // which has no link
			r.Handle(context.Background(), "a", c.event)
		}
	}
	every()
	r.accept = func(store.Event) bool { return false }
	every()
	r.accept = func(store.Event) bool { return true }
	store.TestExec(t, r.db, `ALTER TABLE chats RENAME TO no_chats`)
	every()
	store.TestExec(t, r.db, `ALTER TABLE signalmeow_recipients RENAME TO no_recipients`)
	every()

	log := r.logs.String()
	if !strings.Contains(log, "chat") || !strings.Contains(log, "person") {
		t.Errorf("log = %s, want the failures in it", log)
	}
	for _, secret := range []string{
		"hello", "coming?", "yes", "see these", "offer.pdf", "the beginning", "where to?", "a title", "nice", "better", "best",
		"TERMINATE", "Ada", "Addy", "Example", "000-0003", "ada@", "👍", "😀", "ref-", selfNumber, peerNumber, "+1000", selfACI, selfPNI, peerACI, peerPNI, thirdACI, testGroupID, "an-account-id",
	} {
		if strings.Contains(log, secret) {
			t.Errorf("the log has %q in it", secret)
		}
	}
}
