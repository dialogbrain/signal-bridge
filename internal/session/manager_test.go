package session

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func TestRestoreSkipsSuspendedLoggedOutAndNotReady(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	for _, account := range []string{"ready", "suspended", "logged-out", "not-ready"} {
		r.linked(t, account)
	}
	must(t, r.db.Suspend(ctx, "suspended", ""))
	must(t, r.db.MarkLoggedOut(ctx, "logged-out"))
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL WHERE account_id = 'not-ready'`)
	r.add(t, "unbound", "1")
	r.add(t, "ready", "1")
	r.set(func(h *hooks) {
		h.connect = func(c *fakeClient) error {
			r.called("connect " + c.account)
			return up(c)
		}
	})
	must(t, r.RestoreAll(ctx))
	r.next(t, "ready")
	r.noneConnected(t)
	calls := r.takeCalls()
	if len(calls) < 2 || calls[0] != "clean" || calls[len(calls)-1] != "connect ready" {
		t.Fatalf("calls = %q, want the clean-up first and the client last", calls)
	}
	starts := calls[1 : len(calls)-1]
	slices.Sort(starts)
	if want := []string{"start logged-out", "start not-ready", "start ready", "start suspended", "start unbound"}; !slices.Equal(slices.Compact(starts), want) {
		t.Errorf("senders: %q, want %q", starts, want)
	}
}

func TestRestoreFiveAtATime(t *testing.T) {
	r := newRig(t)
	for i := range 12 {
		r.linked(t, fmt.Sprint("account-", i))
	}
	begun, proceed := make(chan struct{}, 12), make(chan struct{})
	r.set(func(h *hooks) {
		h.connect = func(c *fakeClient) error {
			begun <- struct{}{}
			go func() { // the connection takes its time, not the call
				<-proceed
				c.statuses <- signal.Status{Event: signal.Connected}
			}()
			return nil
		}
	})
	restored := inBackground(func() error { return r.RestoreAll(context.Background()) })
	for range 5 {
		waitFor(t, begun, "a client")
	}
	for range 7 {
		time.Sleep(5 * time.Millisecond)
		if len(begun) != 0 {
			t.Fatal("more than five at a time")
		}
		proceed <- struct{}{}
		waitFor(t, begun, "the next client")
	}
	close(proceed)
	must(t, waitFor(t, restored, "the end of the restoring"))
}

func TestRestoreGoesOnAfterFailures(t *testing.T) {
	r := newRig(t)
	for _, account := range []string{"a", "b", "c", "d"} {
		r.linked(t, account)
	}
	r.holdPauses = true
	r.set(func(h *hooks) {
		h.clean = func() error { return errNoAnswer }
		h.factory = func(account string) error {
			if account == "a" {
				return errNoAnswer
			}
			return nil
		}
		h.connect = func(c *fakeClient) error {
			if c.account == "b" {
				return errNoAnswer
			}
			return up(c)
		}
	})
	must(t, r.RestoreAll(context.Background()))
	r.waitConnected(t, "c", true)
	r.waitConnected(t, "d", true)
	r.wantCode(t, "a", false, CodeProtocol)
	r.wantCode(t, "b", false, CodeNetwork)
}

// Everything depends on this list: without it no account would be connected and no event
// delivered, until the next start.
func TestRestoreWaitsForTheDatabase(t *testing.T) {
	for name, table := range map[string]string{"the accounts": "bindings", "the events": "outbox", "what was in work": "envelopes_in_work"} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.linked(t, "a")
			r.add(t, "b", "1")
			r.holdPauses = true
			store.TestExec(t, r.db, `ALTER TABLE `+table+` RENAME TO gone`)
			restored := inBackground(func() error { return r.RestoreAll(context.Background()) })
			for range 3 {
				send(t, r.tryAgain, time.Time{}, "another try")
			}
			waitUntil(t, "it has failed once more", func() bool {
				r.mu.Lock()
				defer r.mu.Unlock()
				return len(r.pauses) == 4
			})
			if r.Restored() {
				t.Error("it says that the accounts are restored")
			}
			store.TestExec(t, r.db, `ALTER TABLE gone RENAME TO `+table)
			send(t, r.tryAgain, time.Time{}, "another try")
			must(t, waitFor(t, restored, "the end of the restoring"))
			r.next(t, "a")
			if calls := r.takeCalls(); !slices.Contains(calls, "start a") || !slices.Contains(calls, "start b") {
				t.Errorf("calls = %q, want that the events of both are delivered", calls)
			}
			if !r.Restored() {
				t.Error("it does not say that the accounts are restored")
			}
		})
	}
}

func TestRestoreStopsWithItsContext(t *testing.T) {
	r := newRig(t)
	for i := range 6 {
		r.linked(t, fmt.Sprint("account-", i))
	}
	r.set(func(h *hooks) { h.connect = func(*fakeClient) error { return nil } }) // never up
	ctx, cancel := context.WithCancel(context.Background())
	restored := inBackground(func() error { return r.RestoreAll(ctx) })
	for range 5 {
		waitFor(t, r.connected, "a client")
	}
	cancel()
	wantErr(t, waitFor(t, restored, "the end of the restoring"), context.Canceled)
}

func TestOneClientPerAccount(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	var all sync.WaitGroup
	for range 20 {
		all.Go(func() {
			if err := r.Connect("a"); err != nil {
				t.Errorf("Connect: %v", err)
			}
		})
	}
	all.Wait()
	r.next(t, "a")
	r.wantLive(t, "a", 1)
	r.noneConnected(t)

	// Whatever comes together, the rig never sees two at once.
	for i := range 20 {
		all.Go(func() {
			switch i % 5 {
			case 0:
				_ = r.Disconnect("a")
			case 1:
				r.Reconnect("a")
			case 2:
				_ = r.Stop("a")
				r.PairingEnded("a", signal.PairState{State: signal.StateFailed})
			case 3:
				_ = r.Suspend("a", "")
				_ = r.Resume("a")
			default:
				_ = r.Connect("a")
			}
		})
	}
	all.Wait()
	_ = r.Connect("a")
	r.waitConnected(t, "a", true)
	r.wantLive(t, "a", 1)
}

func TestConnectRefuses(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	for _, account := range []string{"suspended", "logged-out", "not-ready"} {
		r.linked(t, account)
	}
	must(t, r.db.Suspend(ctx, "suspended", ""))
	must(t, r.db.MarkLoggedOut(ctx, "logged-out"))
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL WHERE account_id = 'not-ready'`)
	for account, want := range map[string]error{
		"never-seen": ErrUnknownAccount, "suspended": ErrSuspended,
		"logged-out": ErrLoggedOut, "not-ready": ErrNotReady,
	} {
		wantErr(t, r.Connect(account), want)
		if _, ok := r.Get(account); ok {
			t.Errorf("%s has a client", account)
		}
	}
	r.noneConnected(t)
}

func TestGet(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	if _, ok := r.Get("a"); ok {
		t.Error("a client before Connect")
	}
	c := r.connect(t, "a")
	if got, ok := r.Get("a"); !ok || got != signal.Client(c) {
		t.Errorf("Get = %v, %v, want the client", got, ok)
	}
	must(t, r.Disconnect("a"))
	if _, ok := r.Get("a"); ok {
		t.Error("a client after Disconnect")
	}
}

func TestDisconnectOfAnUnknownAccount(t *testing.T) {
	r := newRig(t)
	wantErr(t, r.Disconnect("a"), ErrUnknownAccount)
}

// A process that waits for another one knows nothing of the accounts yet.
func TestReady(t *testing.T) {
	r := newRig(t)
	must(t, r.Ready())
	r.Manager.mu.Lock()
	r.started = false
	r.Manager.mu.Unlock()
	wantErr(t, r.Ready(), ErrStarting)
	must(t, r.RestoreAll(context.Background()))
	must(t, r.Ready())
}

// Whoever holds the lock can do so for minutes.
func TestLockOfAnotherIsNotWaitedForLong(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	unlock, err := r.db.LockACI(context.Background(), aci)
	must(t, err)
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = r.lockACIWithin(ctx, aci, time.Hour)
	if errors.Is(err, ErrBusy) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want that of the caller's own time", err)
	}
	_, err = r.lockACIWithin(context.Background(), aci, 50*time.Millisecond)
	wantErr(t, err, ErrBusy)
}

func TestDisconnectLastsForTheLifeOfTheProcess(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	must(t, r.Disconnect("a")) // nothing runs
	r.connect(t, "a")
	must(t, r.Disconnect("a"))
	r.wantLive(t, "a", 0)
	r.wantPassword(t, aci, "a")
	r.Reconnect("a")
	r.PairingEnded("a", signal.PairState{State: signal.StateExpired})
	r.idle(t, "a")
	r.noneConnected(t)

	r.restart(t)
	must(t, r.RestoreAll(context.Background()))
	r.next(t, "a")
}

func TestStopWaitsForTheRunningHandler(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	c := r.connect(t, "a")
	handling, proceed := make(chan struct{}), make(chan struct{})
	r.set(func(h *hooks) {
		h.handle = func(ctx context.Context) bool {
			close(handling)
			<-ctx.Done() // Stop ends a wait for the database
			<-proceed
			return true
		}
	})
	handled := inBackground(func() bool { return c.handler(&events.QueueEmpty{}) })
	waitFor(t, handling, "the event")
	stopped := inBackground(func() error { return r.Stop("a") })
	waitUntil(t, "the client is stopped", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.live["a"] == 0
	})
	select {
	case <-stopped:
		t.Error("Stop did not wait")
	case <-time.After(20 * time.Millisecond):
	}
	if c.handler(&events.QueueEmpty{}) {
		t.Error("an event was taken after Stop")
	}
	close(proceed)
	must(t, waitFor(t, stopped, "Stop"))
	if !waitFor(t, handled, "the handler") {
		t.Error("the event that was stored counts as not stored")
	}
	must(t, r.Stop("a"))
	if c.life.Err() == nil {
		t.Error("the context of the connection never ends")
	}
}

// Two clients with the same keys would destroy the link.
func TestNoSecondClientUntilTheFirstHasStopped(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	release := make(chan struct{})
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			<-release
			return nil
		}
	})
	stopped := inBackground(func() error { return r.Stop("a") })
	send(t, r.stopOver, time.Time{}, "the wait for the client")
	wantErr(t, waitFor(t, stopped, "Stop"), ErrNotStopped)

	r.PairingEnded("a", signal.PairState{State: signal.StateFailed})
	again := inBackground(func() error { return r.Stop("a") }) // of the one that waits, too
	send(t, r.stopOver, time.Time{}, "the wait for the client")
	wantErr(t, waitFor(t, again, "Stop"), ErrNotStopped)
	late := inBackground(func() error { return r.Stop("a") })
	waitUntil(t, "the late Stop waits", func() bool { return r.stopping("a") })
	must(t, r.Connect("a"))
	time.Sleep(20 * time.Millisecond)
	r.noneConnected(t)

	close(release)
	r.next(t, "a")
	must(t, waitFor(t, late, "the late Stop"))
	r.wantLive(t, "a", 1) // which the late Stop has not touched
	r.waitConnected(t, "a", true)
}

// stopping says whether the account's last run has been told to stop.
func (r *rig) stopping(account string) bool {
	r.Manager.mu.Lock()
	defer r.Manager.mu.Unlock()
	last := r.accounts[account].run
	return last != nil && last.ctx.Err() != nil
}

// Else the event a stop refuses would cut the client's running sends.
func TestClientIsToldBeforeItsEventsAreRefused(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	c := r.connect(t, "a")
	handling, order := make(chan struct{}), make(chan string, 10)
	r.set(func(h *hooks) {
		h.handle = func(ctx context.Context) bool {
			close(handling)
			<-ctx.Done()
			order <- "refused"
			return false
		}
		h.prepare = func(*fakeClient) {
			time.Sleep(20 * time.Millisecond)
			order <- "told"
		}
		h.stop = func(*fakeClient) error {
			order <- "stopped"
			return nil
		}
	})
	go c.handler(&events.QueueEmpty{})
	waitFor(t, handling, "the event")
	must(t, r.Stop("a"))
	if first := <-order; first != "told" {
		t.Errorf("first the event was %s", first)
	}
}

func TestShutdownStopsThePairings(t *testing.T) {
	r := newRig(t)
	proceed := make(chan struct{})
	r.set(func(h *hooks) {
		h.pairings = func(ctx context.Context) error {
			select {
			case <-proceed:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	ended, end := context.WithCancel(context.Background())
	end()
	wantErr(t, r.Shutdown(ended), context.Canceled)
	stopped := inBackground(func() error { return r.Shutdown(context.Background()) })
	select {
	case <-stopped:
		t.Error("Shutdown has not waited")
	case <-time.After(20 * time.Millisecond):
	}
	close(proceed)
	must(t, waitFor(t, stopped, "Shutdown"))
}

func TestConnectionIsNotCutBeforeStop(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	var cut error
	r.set(func(h *hooks) {
		h.stop = func(c *fakeClient) error {
			time.Sleep(20 * time.Millisecond)
			cut = c.life.Err()
			return nil
		}
	})
	must(t, r.Stop("a"))
	if cut != nil {
		t.Error("the connection was cut before the client had stopped")
	}
}

// Else a Connect that hangs would hold the lock of the Signal account.
func TestStopEndsAConnectThatHangs(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	connecting := make(chan struct{})
	for name, result := range map[string]func(c *fakeClient) error{
		"it fails":                       func(c *fakeClient) error { return c.life.Err() },
		"it succeeds at the last moment": func(*fakeClient) error { return nil },
	} {
		r.set(func(h *hooks) {
			h.connect = func(c *fakeClient) error {
				connecting <- struct{}{}
				<-c.life.Done()
				return result(c)
			}
		})
		must(t, r.Connect("a"))
		waitFor(t, connecting, "Connect, where "+name)
		must(t, r.Stop("a"))
		r.wantLive(t, "a", 0)
	}
}

func TestStopIsRepeatedAfterAnError(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	tries := 0
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			if tries++; tries < 3 {
				return errNoAnswer
			}
			return nil
		}
	})
	must(t, r.Stop("a"))
	if tries != 3 {
		t.Errorf("%d tries, want 3", tries)
	}
	r.wantLive(t, "a", 0)
}

// While a pairing holds the Signal account its keys may be half replaced.
func TestNoClientWhileAPairingReplacesTheKeys(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	aci := r.linked(t, "a")
	r.connect(t, "a")
	unlock, err := r.db.LockACI(ctx, aci)
	must(t, err)
	must(t, r.Stop("a"))
	must(t, r.Connect("a")) // somebody presses the button
	store.TestWaitForLockWaiter(t, r.db, "advisory")
	must(t, r.Stop("a")) // does not wait for the lock
	must(t, r.Connect("a"))
	store.TestWaitForLockWaiter(t, r.db, "advisory")
	r.noneConnected(t)
	r.link(t, "a", aci, 3, "new")
	unlock()
	r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
	if c := r.next(t, "a"); c.password != "new" {
		t.Errorf("connected with the keys %q, want the new ones", c.password)
	}
	r.noneConnected(t)
}

// A pairing of another account has stopped the client, to take its Signal
// account over, and has failed.
func TestFailedTakeOverBringsTheClientBack(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	must(t, r.Stop("a"))
	r.PairingEnded("other", signal.PairState{State: signal.StateFailed, Stopped: "a"})
	r.next(t, "a")

	must(t, r.Disconnect("a"))
	r.PairingEnded("other", signal.PairState{State: signal.StateFailed, Stopped: "a"})
	r.idle(t, "a")
	r.noneConnected(t)
}

func TestPairingEnded(t *testing.T) {
	for name, c := range map[string]struct {
		state      string
		before     func(t *testing.T, r *rig)
		connected  bool
		wantSender bool
	}{
		"paired":                      {signal.StatePaired, nil, true, true},
		"failed, never connected":     {signal.StateFailed, nil, false, false},
		"failed, client was stopped":  {signal.StateFailed, wasStopped, true, false},
		"expired, client was stopped": {signal.StateExpired, wasStopped, true, false},
		"failed, disconnected by request": {signal.StateFailed, func(t *testing.T, r *rig) {
			wasStopped(t, r)
			must(t, r.Disconnect("a"))
		}, false, false},
		"paired, suspended meanwhile": {signal.StatePaired, func(t *testing.T, r *rig) {
			must(t, r.Suspend("a", ""))
		}, false, true},
		"failed, logged out": {signal.StateFailed, func(t *testing.T, r *rig) {
			wasStopped(t, r)
			must(t, r.db.MarkLoggedOut(context.Background(), "a"))
		}, false, false},
		"failed, not ready": {signal.StateFailed, func(t *testing.T, r *rig) {
			wasStopped(t, r)
			store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
		}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.linked(t, "a")
			if c.before != nil {
				c.before(t, r)
			}
			r.takeCalls()
			r.PairingEnded("a", signal.PairState{State: c.state})
			if c.connected {
				r.next(t, "a")
			} else {
				r.idle(t, "a")
				r.noneConnected(t)
			}
			if c.wantSender {
				r.wantCalls(t, "start a")
			} else {
				r.wantCalls(t)
			}
		})
	}
}

// The run has read that the pairing is not finished, and is about to give up.
func TestPairingEndsWhileARunGivesUp(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	r.linked(t, "a")
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL`)
	held := uuid.New()
	unlock, err := r.db.LockACI(ctx, held)
	must(t, err)
	sum := sha256.Sum256(held[:])
	reading := inBackground(func() bool { // the binding, but not the suspension
		store.TestExec(t, r.db, fmt.Sprintf(`DO $$ BEGIN
			LOCK TABLE suspended IN ACCESS EXCLUSIVE MODE;
			PERFORM pg_advisory_xact_lock(%d);
		END $$`, int64(binary.BigEndian.Uint64(sum[:8]))))
		return true
	})
	store.TestWaitForLockWaiter(t, r.db, "advisory")
	r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
	store.TestWaitForLockWaiter(t, r.db, "relation")
	must(t, r.db.MarkReady(ctx, "a"))
	r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
	unlock()
	waitFor(t, reading, "the lock")
	r.next(t, "a")
}

// wasStopped leaves the account as a pairing does that has stopped its client.
func wasStopped(t *testing.T, r *rig) {
	t.Helper()
	r.connect(t, "a")
	must(t, r.Stop("a"))
}

func TestFailedPairingLeavesARunningClient(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	r.PairingEnded("a", signal.PairState{State: signal.StateExpired})
	r.wantLive(t, "a", 1)
	r.noneConnected(t)
}

func TestNetworkLossReconnectsByItself(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	c := r.connect(t, "a")
	start := r.now()
	r.set(func(h *hooks) {
		h.connect = func(c *fakeClient) error {
			if r.now().Sub(start) < time.Hour {
				if _, connected, _ := r.status("a"); connected {
					t.Error("connected during the outage")
				}
				return errNoAnswer
			}
			return up(c)
		}
	})
	c.statuses <- signal.Status{Event: signal.Failed, Err: errNoAnswer}
	r.next(t, "a")
	r.mu.Lock()
	pauses := slices.Clone(r.pauses)
	r.mu.Unlock()
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second,
		80 * time.Second, 160 * time.Second, 5 * time.Minute, 5 * time.Minute}
	if len(pauses) < 12 || !slices.Equal(pauses[:len(want)], want) || slices.Max(pauses) != 5*time.Minute {
		t.Errorf("pauses = %v, want them to grow from 5 s to 5 min", pauses)
	}
	r.wantCode(t, "a", true, CodeNetwork)
	r.wantCounts(t, "a", 0, 0) // no logged_out event
	r.wantPassword(t, aci, "a")
	if b := r.boundTo(t, "a"); b.LoggedOutAt != nil {
		t.Error("the account counts as logged out")
	}
}

func TestPausesStartAgainAfterASteadyConnection(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	c := r.connect(t, "a")
	for _, up := range []time.Duration{time.Second, time.Second, time.Hour, time.Second} {
		r.pass(up)
		c.statuses <- signal.Status{Event: signal.Failed}
		c = r.next(t, "a")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if want := []time.Duration{5 * time.Second, 10 * time.Second, 5 * time.Second, 10 * time.Second}; !slices.Equal(r.pauses, want) {
		t.Errorf("pauses = %v, want %v", r.pauses, want)
	}
}

// failing leaves the account in a pause between two tries.
func (r *rig) failing(t *testing.T, account string) {
	t.Helper()
	r.mu.Lock()
	r.holdPauses = true
	r.mu.Unlock()
	r.set(func(h *hooks) { h.connect = func(*fakeClient) error { return errNoAnswer } })
	must(t, r.Connect(account))
	waitUntil(t, "the pause", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.pauses) == 1
	})
}

func TestConnectEndsAPause(t *testing.T) {
	for name, ask := range map[string]func(r *rig) error{
		"Connect": func(r *rig) error { return r.Connect("a") },
		"PairingEnded": func(r *rig) error {
			r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.linked(t, "a")
			r.failing(t, "a")
			r.set(func(h *hooks) { h.connect = up })
			must(t, ask(r))
			c := r.next(t, "a")

			// Asking a connected account leaves its next pause as it is.
			must(t, r.Connect("a"))
			c.statuses <- signal.Status{Event: signal.Failed}
			r.waitConnected(t, "a", false)
			time.Sleep(20 * time.Millisecond)
			r.noneConnected(t)
			send(t, r.tryAgain, time.Time{}, "another try")
			r.next(t, "a")
		})
	}
}

func (r *rig) wantRemembered(t *testing.T, want int) {
	t.Helper()
	r.Manager.mu.Lock()
	defer r.Manager.mu.Unlock()
	if got := len(r.accounts); got != want {
		t.Errorf("%d accounts are remembered, want %d", got, want)
	}
}

func TestOnlyLinkedAccountsAreRemembered(t *testing.T) {
	r := newRig(t)
	_ = r.Stop("1")
	r.Reconnect("2")
	_ = r.Connect("3")
	_ = r.Disconnect("4")
	_ = r.Logout("5")
	_ = r.Confirm("6")
	_ = r.Suspend("7", "")
	_ = r.Resume("7")
	_ = r.Rebind("8", "9")
	r.PairingEnded("10", signal.PairState{State: signal.StateFailed})
	r.wantRemembered(t, 0)

	for _, account := range []string{"a", "gone", "taken"} {
		r.linked(t, account)
		c := r.connect(t, account)
		c.statuses <- signal.Status{Event: signal.Failed} // to have an error
		r.next(t, account)
	}
	r.wantRemembered(t, 3)
	must(t, r.Rebind("a", "b"))
	r.next(t, "b")
	r.wantRemembered(t, 3)
	must(t, r.Stop("taken"))
	must(t, r.db.Unbind(context.Background(), "taken"))
	r.set(func(h *hooks) { h.control = goneExcept("b", "taken") })
	r.takeCalls()
	r.reapOnce(t)
	r.wantRemembered(t, 1)
}

// The library connects a lost websocket again by itself.
func TestLostConnectionKeepsItsClient(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	c := r.connect(t, "a")
	r.wantCode(t, "a", true, "")
	c.statuses <- signal.Status{Event: signal.Disconnected, Err: errNoAnswer}
	r.waitConnected(t, "a", false)
	waitUntil(t, "the error is noted", func() bool { _, _, last := r.status("a"); return last != nil })
	r.wantCode(t, "a", false, CodeNetwork)
	if got, ok := r.Get("a"); !ok || got != signal.Client(c) {
		t.Error("the client was given up")
	}
	c.statuses <- signal.Status{Event: signal.Connected}
	r.waitConnected(t, "a", true)
	r.noneConnected(t)
}

func TestClientThatFailedIsReplaced(t *testing.T) {
	for name, c := range map[string]struct {
		fail func(c *fakeClient)
		code string
	}{
		"failed":         {func(c *fakeClient) { c.statuses <- signal.Status{Event: signal.Failed, Err: errNoAnswer} }, CodeNetwork},
		"fatally failed": {func(c *fakeClient) { c.statuses <- signal.Status{Event: signal.FatallyFailed, Err: errNoAnswer} }, CodeProtocol},
		"ended":          {func(c *fakeClient) { close(c.statuses) }, CodeNetwork},
		"not stored": {func(c *fakeClient) {
			c.statuses <- signal.Status{Event: signal.NotStored, Err: errNoAnswer}
			close(c.statuses)
		}, CodeStorage},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.linked(t, "a")
			old := r.connect(t, "a")
			c.fail(old)
			r.next(t, "a")
			r.wantCode(t, "a", true, c.code)
			time.Sleep(20 * time.Millisecond)
			r.noneConnected(t) // one new client, not two
			if len(r.pauses) != 1 {
				t.Errorf("pauses = %v, want one", r.pauses)
			}
		})
	}
}

// Another process may still use the keys, and unfinished pairings are not removed.
func TestNothingBeforeRestoreAll(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.Manager.started = false
	wantErr(t, r.Connect("a"), ErrStarting)
	wantErr(t, r.Logout("a"), ErrStarting)
	r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
	r.set(func(h *hooks) {
		h.clean = func() error {
			wantErr(t, r.Connect("a"), ErrStarting)
			return errNoAnswer
		}
	})
	r.noneConnected(t)
	must(t, r.RestoreAll(context.Background()))
	r.next(t, "a")
	must(t, r.Connect("a"))
}

func TestReconnect(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.Reconnect("a") // nothing runs
	r.connect(t, "a")
	stopping, proceed := make(chan struct{}, 10), make(chan struct{})
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			stopping <- struct{}{}
			<-proceed
			return nil
		}
	})
	r.Reconnect("a")
	waitFor(t, stopping, "the client to be stopped")
	for range 5 {
		r.Reconnect("a")
	}
	close(proceed)
	r.next(t, "a")
	time.Sleep(20 * time.Millisecond)
	r.noneConnected(t)
	r.wantCode(t, "a", true, CodeStuck)
	if len(r.pauses) != 0 {
		t.Errorf("waited %v before the new connection", r.pauses)
	}
}

func TestLoggedOutEmitsOneEventAndKeepsBinding(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	aci := r.linked(t, "a")
	must(t, r.db.Confirm(ctx, "a"))
	c := r.connect(t, "a")
	c.statuses <- signal.Status{Event: signal.LoggedOut, Err: errNoAnswer}
	r.idle(t, "a")
	r.wantLive(t, "a", 0)
	e, _, err := r.db.Next(ctx, "a")
	must(t, err)
	if e == nil || e.Kind != "logged_out" || fmt.Sprint(e.Data["device_id"]) != "2" {
		t.Fatalf("event = %+v, want logged_out of device 2", e)
	}
	r.wantCounts(t, "a", 1, 0)
	r.wantPassword(t, aci, "")
	if b := r.boundTo(t, "a"); b == nil || b.LoggedOutAt == nil || b.ConfirmedAt == nil {
		t.Errorf("binding = %+v, want it logged out", b)
	}
	r.wantUnlinked(t)
	r.wantCode(t, "a", false, CodeLoggedOut)
	wantErr(t, r.Connect("a"), ErrLoggedOut)
	r.restart(t)
	must(t, r.RestoreAll(ctx))
	r.noneConnected(t)
	r.wantCode(t, "a", false, CodeLoggedOut)

	// Signal gives the same device id to the next link.
	r.pass(time.Minute)
	r.link(t, "a", aci, 2, "new")
	r.PairingEnded("a", signal.PairState{State: signal.StatePaired})
	c = r.next(t, "a")
	r.wantCode(t, "a", true, "")
	c.statuses <- signal.Status{Event: signal.LoggedOut}
	r.idle(t, "a")
	r.wantCounts(t, "a", 2, 0)
}

func TestLoggedOutIsRecordedWhole(t *testing.T) {
	for name, fail := range map[string]func(t *testing.T, r *rig) (repair func()){
		"the event is not stored": func(_ *testing.T, r *rig) func() {
			r.set(func(h *hooks) { h.accept = func(store.Event) bool { return false } })
			return func() { r.set(func(h *hooks) { h.accept = func(store.Event) bool { return true } }) }
		},
		"the keys are not deleted": func(t *testing.T, r *rig) func() {
			return r.failOn(t, "DELETE", "signalmeow_device")
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			aci := r.linked(t, "a")
			c := r.connect(t, "a")
			r.holdPauses = true
			r.set(func(h *hooks) {
				h.connect = func(c *fakeClient) error {
					c.statuses <- signal.Status{Event: signal.LoggedOut}
					return nil
				}
			})
			repair := fail(t, r)
			c.statuses <- signal.Status{Event: signal.LoggedOut}
			waitUntil(t, "it fails", func() bool { _, _, last := r.status("a"); return last != nil })
			r.wantPassword(t, aci, "a")
			if b := r.boundTo(t, "a"); b.LoggedOutAt != nil {
				t.Error("marked logged out")
			}
			repair()
			send(t, r.tryAgain, time.Time{}, "another try")
			r.idle(t, "a")
			r.wantCounts(t, "a", 1, 0)
			r.wantPassword(t, aci, "")
		})
	}
}

// Nothing but a new pairing helps a link without keys.
func TestLinkWithoutKeysIsLoggedOut(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	store.TestExec(t, r.db, `DELETE FROM signalmeow_device`)
	must(t, r.Connect("a"))
	r.idle(t, "a")
	r.wantCounts(t, "a", 1, 0)
	r.wantCode(t, "a", false, CodeLoggedOut)
}

func TestHealth(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	aci := r.linked(t, "a")
	r.connect(t, "a")
	h, err := r.Health(ctx, "a")
	if want := (Health{Connected: true, ACI: aci, Number: "+10000000000"}); err != nil || h != want {
		t.Errorf("health = %+v, %v, want %+v", h, err, want)
	}
	_, err = r.Health(ctx, "b")
	wantErr(t, err, ErrUnknownAccount)
}

func TestConfirm(t *testing.T) {
	r := newRig(t)
	wantErr(t, r.Confirm("a"), ErrUnknownAccount)
	r.wantCalls(t)
	r.linked(t, "a")
	if r.state(t, "a").Confirmed {
		t.Error("confirmed too early")
	}
	must(t, r.Confirm("a"))
	r.wantCalls(t, "wake a")
	if !r.state(t, "a").Confirmed {
		t.Error("not confirmed")
	}
}

func TestShutdown(t *testing.T) {
	r := newRig(t)
	accounts := []string{"a", "b", "c", "d"}
	for _, account := range accounts {
		r.linked(t, account)
		r.connect(t, account)
	}
	r.takeCalls()
	stopping, proceed := make(chan struct{}, 4), make(chan struct{})
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			stopping <- struct{}{}
			<-proceed
			return nil
		}
	})
	ended := inBackground(func() error { return r.Shutdown(context.Background()) })
	for range accounts { // at the same time
		waitFor(t, stopping, "a client to be stopped")
	}
	wantErr(t, r.Connect("a"), ErrShutdown)
	r.PairingEnded("b", signal.PairState{State: signal.StatePaired})
	r.wantCalls(t) // the sender goes last
	close(proceed)
	must(t, waitFor(t, ended, "the end"))
	r.wantCalls(t, "stop all")
	for _, account := range accounts {
		r.wantLive(t, account, 0)
	}
	r.noneConnected(t)
}

// A logout cut short between Signal and the database would leave dead keys.
func TestShutdownWaitsForOperations(t *testing.T) {
	r := newRig(t)
	aci := r.linked(t, "a")
	unlinking, proceed := make(chan struct{}), make(chan struct{})
	r.set(func(h *hooks) {
		h.unlink = func() error {
			close(unlinking)
			<-proceed
			return nil
		}
	})
	loggedOut := inBackground(func() error { return r.Logout("a") })
	waitFor(t, unlinking, "the unlink")
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	wantErr(t, r.Shutdown(ended), context.Canceled)
	r.takeCalls()

	shutDown := inBackground(func() error { return r.Shutdown(context.Background()) })
	select {
	case <-shutDown:
		t.Error("Shutdown did not wait")
	case <-time.After(20 * time.Millisecond):
	}
	r.wantCalls(t) // the sender goes last
	close(proceed)
	must(t, waitFor(t, loggedOut, "the logout"))
	must(t, waitFor(t, shutDown, "the end"))
	r.wantPassword(t, aci, "")
	r.wantCalls(t, "stop all")
	wantErr(t, r.Logout("a"), ErrShutdown)
}

func TestShutdownIsBounded(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	r.takeCalls()
	release := make(chan struct{})
	defer close(release)
	r.set(func(h *hooks) {
		h.stop = func(*fakeClient) error {
			<-release
			return nil
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	wantErr(t, r.Shutdown(ctx), context.Canceled)
	r.wantCalls(t, "stop all")
}

func TestLogTellsNoIDs(t *testing.T) {
	r := newRig(t)
	const account = "account-with-a-long-id"
	aci := r.linked(t, account)
	c := r.connect(t, account)
	broken := fmt.Errorf("account %s is broken", aci)
	c.statuses <- signal.Status{Event: signal.Disconnected, Err: broken}
	c.statuses <- signal.Status{Event: signal.FatallyFailed, Err: broken}
	c = r.next(t, account)
	r.set(func(h *hooks) { h.unlink = func() error { return broken } })
	if err := r.Logout(account); !errors.Is(err, broken) {
		t.Errorf("Logout = %v", err)
	}
	r.next(t, account)
	logs := r.logs.String()
	if !strings.Contains(logs, "is broken") || !strings.Contains(logs, "ong-id") {
		t.Errorf("the log does not tell what failed: %s", logs)
	}
	for _, id := range []string{account, aci.String(), "+10000000000"} {
		if strings.Contains(logs, id) {
			t.Errorf("the log has %q: %s", id, logs)
		}
	}
	h, err := r.Health(context.Background(), account)
	must(t, err)
	if strings.Contains(h.LastError.Message, "broken") {
		t.Errorf("a person is told %q", h.LastError.Message)
	}
}
