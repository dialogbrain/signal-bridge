package signal

import (
	"context"
	"encoding/base64"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// inWork is how many envelopes are noted as being worked on.
func (r *rig) inWork(t *testing.T) int {
	t.Helper()
	return store.TestCount(t, r.db, `SELECT count(envelope) FROM envelopes_in_work`)
}

func (r *rig) crashed(t *testing.T, want int64) {
	t.Helper()
	if n, err := r.db.CountCrashes(context.Background()); err != nil || n != want {
		t.Errorf("%d envelopes counted, %v, want %d", n, err, want)
	}
}

const diesOf = 3 // the status a process ends with in TestEnvelopeThatEndsTheProcess

// It is started by TestEnvelopeThatEndsTheProcess, and ends in the middle of an envelope, as if
// the library had run out of memory.
func TestDyingProcess(t *testing.T) {
	if os.Getenv("DYING_DATABASE") == "" {
		t.Skip("not started by the other test")
	}
	db, err := store.Open(t.Context(), os.Getenv("DYING_DATABASE"))
	must(t, err)
	_, err = db.CountCrashes(t.Context())
	must(t, err)
	raw, err := base64.StdEncoding.DecodeString(os.Getenv("DYING_ENVELOPE"))
	must(t, err)
	var e signalpb.Envelope
	must(t, proto.Unmarshal(raw, &e))
	r := &clientRig{rig: &rig{db: db, logs: &logBuffer{}}, server: newServer(t), events: make(chan string, 100)}
	r.device = r.read(t, uuid.MustParse(os.Getenv("DYING_ACI")))
	r.store = func(events.SignalEvent) bool { os.Exit(diesOf); return true }
	_, conn, _ := r.connect(t)
	conn.deliver(&e)
	time.Sleep(patience)
}

// Nothing can be counted when the process is gone. So it is noted before.
func TestEnvelopeThatEndsTheProcess(t *testing.T) {
	skipWithRaceDetector(t)
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	raw, err := proto.Marshal(e)
	must(t, err)
	address, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	must(t, err)
	address.Path = "/" + store.TestName(t, r.db)
	for i := range 5 {
		dying := exec.Command(os.Args[0], "-test.run=^TestDyingProcess$", "-test.timeout=60s")
		dying.Env = append(os.Environ(), "DYING_DATABASE="+address.String(), "DYING_ACI="+r.device.ACI.String(),
			"DYING_ENVELOPE="+base64.StdEncoding.EncodeToString(raw))
		output, _ := dying.CombinedOutput()
		if code := dying.ProcessState.ExitCode(); code != diesOf {
			t.Fatalf("process %d has ended with %d: %s", i, code, output)
		}
	}
	r.crashed(t, 1)
	_, conn, _ := r.connect(t)
	id := conn.deliver(e)
	if got := waitFor(t, r.server.confirmed, "the confirmation"); got != id {
		t.Errorf("event %d was confirmed, want %d", got, id)
	}
	waitFor(t, r.lost, "what is lost")
	if len(r.events) != 0 {
		t.Error("it was worked on once more")
	}
	r.receive(t, conn, "next")
	// The confirmation may not have reached Signal.
	conn.deliver(e)
	waitFor(t, r.server.confirmed, "the confirmation of the same again")
	if len(r.events) != 0 {
		t.Error("it was worked on when it came again")
	}
}

func TestEnvelopeInWorkIsNoted(t *testing.T) {
	r := newClientRig(t)
	in, out := make(chan struct{}), make(chan bool)
	r.store = func(e events.SignalEvent) bool {
		if _, ok := e.(*events.ChatEvent); !ok {
			return true
		}
		in <- struct{}{}
		return <-out
	}
	client, conn, statuses := r.connect(t)
	step := func(answer bool) {
		t.Helper()
		if n := r.inWork(t); n != 0 {
			t.Errorf("%d envelopes in work before", n)
		}
		conn.deliver(r.fromPeer(t, "hello"))
		waitFor(t, in, "the event")
		if n := r.inWork(t); n != 1 {
			t.Errorf("%d envelopes in work, want 1", n)
		}
		out <- answer
	}
	step(true)
	waitFor(t, r.server.confirmed, "the confirmation")
	step(false) // refused, as when the bridge is stopping or the database is away
	wantStatus(t, statuses, NotStored)
	stop(t, client)
	waitUntil(t, "nothing is in work", func() bool { return r.inWork(t) == 0 })
	r.crashed(t, 0)
}

// What was in work when something else has ended the process is not blamed for that: it was
// handled in between, or ends up alone.
func TestHealthyEnvelopesSurviveCrashes(t *testing.T) {
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	for range 4 { // the process dies while it is in work, whatever of
		_, err := r.db.BeginEnvelope(t.Context(), r.device.ACI, identify(e).ID)
		must(t, err)
		r.crashed(t, 1)
	}
	_, conn, _ := r.connect(t)
	conn.deliver(e)
	if got := waitFor(t, r.events, "the event"); got != "hello" {
		t.Errorf("event = %q", got)
	}
	waitFor(t, r.server.confirmed, "the confirmation")
	r.noneLost(t)
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM envelope_failures`); n != 0 {
		t.Errorf("%d envelopes stay counted", n)
	}
}

// Of those the process may have died of only one is worked on, so that the next crash is
// counted for no other.
func TestSuspectsAreWorkedOnOneAtATime(t *testing.T) {
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	_, err := r.db.BeginEnvelope(t.Context(), r.device.ACI, identify(e).ID)
	must(t, err)
	r.crashed(t, 1)
	client, conn, _ := r.connect(t)
	client.suspects <- struct{}{} // somebody else's
	conn.deliver(e)
	select {
	case <-r.events:
		t.Error("it was worked on beside another suspect")
	case <-time.After(100 * time.Millisecond):
	}
	if n := r.inWork(t); n != 0 {
		t.Error("it is noted while it waits")
	}
	<-client.suspects
	waitFor(t, r.events, "the event")
	waitFor(t, r.server.confirmed, "the confirmation")
	waitUntil(t, "the place is free", func() bool { return len(client.suspects) == 0 })

	r.receive(t, conn, "no suspect") // and needs no place
}

// An envelope that cannot be noted is not handled: it comes again.
func TestEnvelopeThatCannotBeNoted(t *testing.T) {
	r := newClientRig(t)
	e := r.fromPeer(t, "hello")
	client, conn, statuses := r.connect(t)
	repair := r.failOn(t, "INSERT OR UPDATE", "envelopes_in_work", "")
	conn.deliver(e)
	r.wantEnded(t, client, statuses)
	repair()
	r.wantAgain(t, []*signalpb.Envelope{e}, "hello")
}

// BenchmarkNote is what noting costs for each message.
func BenchmarkNote(b *testing.B) {
	db, err := store.Open(b.Context(), os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(b.Context()); err != nil {
		b.Fatal(err)
	}
	aci := uuid.New()
	for b.Loop() {
		if _, err := db.BeginEnvelope(b.Context(), aci, "1735689600000:1735689600000:0123456789abcdef"); err != nil {
			b.Fatal(err)
		}
		if err := db.EndEnvelope(b.Context(), aci, "1735689600000:1735689600000:0123456789abcdef"); err != nil {
			b.Fatal(err)
		}
	}
}
