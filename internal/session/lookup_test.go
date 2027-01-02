package session

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	someNumber = "+10000000001"
	groupID    = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
)

// lookups are the three of them, with something each of them takes.
var lookups = map[string]func(ctx context.Context, m *Manager, account string) error{
	"resolve": func(ctx context.Context, m *Manager, account string) error {
		_, err := m.Resolve(ctx, account, someNumber)
		return err
	},
	"contact": func(ctx context.Context, m *Manager, account string) error {
		_, err := m.Contact(ctx, account, peerACI)
		return err
	},
	"group": func(ctx context.Context, m *Manager, account string) error {
		_, err := m.Group(ctx, account, groupID)
		return err
	},
}

// lookupsEnd makes this the end of every lookup of a client.
func (r *rig) lookupsEnd(with func(ctx context.Context) error) {
	r.set(func(h *hooks) {
		h.resolve = func(ctx context.Context, _ string) (signal.Resolved, error) { return signal.Resolved{}, with(ctx) }
		h.contact = func(ctx context.Context, _ uuid.UUID) (*signal.Contact, error) { return nil, with(ctx) }
		h.group = func(ctx context.Context, _ string, _ uint32) (*signal.Group, error) { return nil, with(ctx) }
	})
}

func TestLookups(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	r.linked(t, "a")
	r.connect(t, "a")
	contact := signal.Contact{ACI: uuid.MustParse(peerACI), Name: "n", Number: someNumber}
	group := signal.Group{ID: groupID, Revision: 7, Title: "t"}
	r.set(func(h *hooks) {
		h.resolve = func(_ context.Context, number string) (signal.Resolved, error) {
			return signal.Resolved{Chat: "chat of " + number, NotConfirmed: contact.ACI}, nil
		}
		h.contact = func(_ context.Context, aci uuid.UUID) (*signal.Contact, error) {
			if aci != contact.ACI {
				t.Errorf("asked for %v", aci)
			}
			return &contact, nil
		}
		h.group = func(_ context.Context, id string, _ uint32) (*signal.Group, error) {
			if id != groupID {
				t.Errorf("asked for %q", id)
			}
			return &group, nil
		}
	})
	resolved := signal.Resolved{Chat: "chat of " + someNumber, NotConfirmed: contact.ACI}
	if got, err := r.Resolve(ctx, "a", someNumber); err != nil || got != resolved {
		t.Errorf("Resolve = %+v, %v", got, err)
	}
	if got, err := r.Contact(ctx, "a", peerACI); err != nil || *got != contact {
		t.Errorf("Contact = %+v, %v", got, err)
	}
	if got, err := r.Group(ctx, "a", groupID); err != nil || !reflect.DeepEqual(*got, group) {
		t.Errorf("Group = %+v, %v", got, err)
	}
}

// Somebody has told of a newer revision than the client may have.
func TestGroupIsAskedForAtTheNotedRevision(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	store.TestExec(t, r.db, `INSERT INTO chats (account_id, chat, revision) VALUES ('a', '`+groupChat+`', 9)`)
	r.set(func(h *hooks) {
		h.group = func(_ context.Context, _ string, revision uint32) (*signal.Group, error) {
			return &signal.Group{Revision: revision}, nil
		}
	})
	if g, err := r.Group(context.Background(), "a", groupID); err != nil || g.Revision != 9 {
		t.Errorf("Group = %+v, %v, want revision 9", g, err)
	}
}

func TestLookupsNeedAConnection(t *testing.T) {
	r, ctx := newRig(t), context.Background()
	for _, account := range []string{"disconnected", "suspended", "logged-out", "not-ready"} {
		r.linked(t, account)
	}
	must(t, r.Suspend("suspended", ""))
	must(t, r.db.MarkLoggedOut(ctx, "logged-out"))
	store.TestExec(t, r.db, `UPDATE bindings SET ready_at = NULL WHERE account_id = 'not-ready'`)
	for name, lookup := range lookups {
		for account, want := range map[string]error{
			"never-seen": ErrUnknownAccount, "disconnected": ErrNotConnected, "suspended": ErrSuspended,
			"logged-out": ErrLoggedOut, "not-ready": ErrNotReady,
		} {
			if err := lookup(ctx, r.Manager, account); !errors.Is(err, want) {
				t.Errorf("%s of %s: %v, want %v", name, account, err, want)
			}
		}
	}
	c := r.connect(t, "disconnected")
	c.statuses <- signal.Status{Event: signal.Disconnected}
	r.waitConnected(t, "disconnected", false)
	r.takeCalls()
	for name, lookup := range lookups {
		if err := lookup(ctx, r.Manager, "disconnected"); !errors.Is(err, ErrNotConnected) {
			t.Errorf("%s while the client connects again: %v, want ErrNotConnected", name, err)
		}
	}
	r.wantCalls(t)
	r.started = false
	for name, lookup := range lookups {
		if err := lookup(ctx, r.Manager, "a"); !errors.Is(err, ErrStarting) {
			t.Errorf("%s: %v, want ErrStarting", name, err)
		}
	}
	r.started = true
}

func TestLookupErrors(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	secret := errors.New("secret " + someNumber)
	for _, c := range []struct{ err, want error }{
		{signal.ErrStopped, ErrNotConnected},
		{signal.ErrCutOff, ErrNotConnected},
		{&signal.RateLimited{RetryAfter: time.Minute}, signal.ErrRateLimited},
		{signal.ErrNotOnSignal, signal.ErrNotOnSignal},
		{fmt.Errorf("%w for x", signalmeow.ErrGroupMasterKeyNotFound), ErrUnknownGroup},
		{signalmeow.AuthorizationFailedError, ErrNotInGroup},
		{signalmeow.NotFoundError, ErrNotInGroup},
		{secret, ErrLookupFailed},
	} {
		r.lookupsEnd(func(context.Context) error { return c.err })
		for name, lookup := range lookups {
			if err := lookup(context.Background(), r.Manager, "a"); !errors.Is(err, c.want) {
				t.Errorf("%s with %v: %v, want %v", name, c.err, err, c.want)
			}
		}
	}
	r.lookupsEnd(func(context.Context) error { panic(secret) })
	for name, lookup := range lookups {
		if err := lookup(context.Background(), r.Manager, "a"); !errors.Is(err, ErrLookupFailed) {
			t.Errorf("%s with a panic: %v, want ErrLookupFailed", name, err)
		}
	}
	if logs := r.logs.String(); strings.Contains(logs, "secret") || !strings.Contains(logs, "lookup") {
		t.Errorf("log = %s, want that a lookup has failed and no more", logs)
	}
}

func TestLookupsRefuseWhatIsNone(t *testing.T) {
	r, ctx := newRig(t), context.Background() // the account does not matter
	code := func(err error) string {
		var bad *BadRequest
		if !errors.As(err, &bad) {
			return fmt.Sprint(err)
		}
		return bad.Code
	}
	for _, number := range []string{"", "10000000001", " 10000000001", "+1000 0000001", "+1000000000a", "secret"} {
		if _, err := r.Resolve(ctx, "a", number); !errors.Is(err, signal.ErrBadNumber) {
			t.Errorf("Resolve(%q): %v, want ErrBadNumber", number, err)
		}
	}
	for _, aci := range []string{"", "x", "PNI:" + peerACI, strings.ToUpper("aaaaaaaa-1111-4111-8111-111111111111"), uuid.Nil.String()} {
		if _, err := r.Contact(ctx, "a", aci); code(err) != "bad_aci" {
			t.Errorf("Contact(%q): %v, want bad_aci", aci, err)
		}
	}
	for _, id := range []string{"", "x", groupChat, "AAAA"} {
		if _, err := r.Group(ctx, "a", id); code(err) != "bad_group" {
			t.Errorf("Group(%q): %v, want bad_group", id, err)
		}
	}
}

// The library can wait for ever, whatever the context says.
func TestLookupsAreBounded(t *testing.T) {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	for name, lookup := range lookups {
		asked, never, ended := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		r.lookupsEnd(func(ctx context.Context) error {
			asked <- struct{}{}
			<-ctx.Done()
			ended <- struct{}{}
			<-never
			return nil
		})
		result := inBackground(func() error { return lookup(context.Background(), r.Manager, "a") })
		waitFor(t, asked, "the client to be asked")
		send(t, r.lookupOver, time.Time{}, "the end of the time")
		if err := waitFor(t, result, name); !errors.Is(err, ErrLookupTimeout) {
			t.Errorf("%s: %v, want ErrLookupTimeout", name, err)
		}
		waitFor(t, ended, "the end of the context")

		ctx, cancel := context.WithCancel(context.Background())
		result = inBackground(func() error { return lookup(ctx, r.Manager, "a") })
		waitFor(t, asked, "the client to be asked")
		cancel()
		if err := waitFor(t, result, name); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: %v, want context.Canceled", name, err)
		}
		close(never)
	}
	if lookupWithin >= 30*time.Second {
		t.Errorf("a lookup takes up to %v", lookupWithin)
	}
}
