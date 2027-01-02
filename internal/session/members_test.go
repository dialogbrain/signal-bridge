package session

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// adds makes this the end of AddMember of a client, after the change was sent if begun.
func (r *rig) adds(begun bool, m signal.Membership, err error) {
	r.set(func(h *hooks) {
		h.add = func(_ context.Context, _ string, _ signal.Newcomer, begin func() bool) (*signal.Addition, error) {
			if begun && !begin() {
				return nil, context.Canceled
			}
			if err != nil {
				return nil, err
			}
			return signal.NewAddition(m), nil
		}
	})
}

func membersRig(t *testing.T) *rig {
	r := newRig(t)
	r.linked(t, "a")
	r.connect(t, "a")
	r.takeCalls()
	return r
}

func (r *rig) wantMember(t *testing.T, want Member, wantErr error) {
	t.Helper()
	got, err := r.AddMember(context.Background(), "a", groupID, someNumber)
	if got != want || !errors.Is(err, wantErr) {
		t.Errorf("AddMember = %+v, %v, want %+v, %v", got, err, want, wantErr)
	}
}

// settled waits until nothing is done in the background any more.
func (r *rig) settled(t *testing.T) {
	t.Helper()
	waitUntil(t, "all is done", func() bool {
		r.Manager.mu.Lock()
		defer r.Manager.mu.Unlock()
		return r.operations == 0
	})
}

func TestAddMember(t *testing.T) {
	for want, is := range map[Member]signal.Membership{
		{Result: "added", Revision: 8}:   {Revision: 8},
		{Result: "invited", Revision: 8}: {Revision: 8, Invited: true},
	} {
		r := membersRig(t)
		r.adds(true, is, nil)
		r.wantMember(t, want, nil)
		r.settled(t)
		r.wantCalls(t, "add member", "tell the new one", "tell all")
		r.wantNoted(t, 8)
	}
	// Nothing is sent about somebody who is there.
	for want, is := range map[Member]signal.Membership{
		{Result: "already", Revision: 8}: {Revision: 8, Already: true},
		{Result: "invited", Revision: 8}: {Revision: 8, Already: true, Invited: true},
	} {
		r := membersRig(t)
		r.adds(false, is, nil)
		r.wantMember(t, want, nil)
		r.settled(t)
		r.wantCalls(t, "add member")
	}
}

func TestAddMemberTakesANumberOrAnACI(t *testing.T) {
	r, ctx := membersRig(t), context.Background()
	var got signal.Newcomer
	r.set(func(h *hooks) {
		h.add = func(_ context.Context, group string, who signal.Newcomer, _ func() bool) (*signal.Addition, error) {
			if group != groupID {
				t.Errorf("group %q", group)
			}
			got = who
			return signal.NewAddition(signal.Membership{Already: true}), nil
		}
	})
	for member, want := range map[string]signal.Newcomer{someNumber: {Number: someNumber}, peerACI: {ACI: uuid.MustParse(peerACI)}} {
		if _, err := r.AddMember(ctx, "a", groupID, member); err != nil || got != want {
			t.Errorf("%s: %+v, %v", member, got, err)
		}
	}
	r.takeCalls()
	for _, c := range []struct{ group, member, want string }{
		{groupID, "", "bad_member"}, {groupID, "PNI:" + peerACI, "bad_member"}, {groupID, "10000000001", "bad_member"},
		{groupID, uuid.Nil.String(), "bad_member"}, {"x", someNumber, "bad_group"}, {"", someNumber, "bad_group"},
	} {
		var bad *BadRequest
		if _, err := r.AddMember(ctx, "a", c.group, c.member); !errors.As(err, &bad) || bad.Code != c.want {
			t.Errorf("%q to %q: %v, want %s", c.member, c.group, err, c.want)
		}
	}
	if _, err := r.AddMember(ctx, "a", groupID, "+1000 0000001"); !errors.Is(err, signal.ErrBadNumber) {
		t.Errorf("error = %v, want ErrBadNumber", err)
	}
	if _, err := r.AddMember(ctx, "nobody", groupID, someNumber); !errors.Is(err, ErrUnknownAccount) {
		t.Errorf("error = %v, want ErrUnknownAccount", err)
	}
	r.wantCalls(t)
}

func TestAddMemberErrors(t *testing.T) {
	r := membersRig(t)
	secret := errors.New("secret " + someNumber)
	for _, c := range []struct {
		err, want error
		begun     bool
	}{
		{err: signal.ErrNotOnSignal, want: signal.ErrNotOnSignal},
		{err: &signal.RateLimited{}, want: signal.ErrRateLimited, begun: true},
		{err: fmt.Errorf("%w for x", signalmeow.ErrGroupMasterKeyNotFound), want: ErrUnknownGroup},
		{err: signalmeow.ErrNotAMember, want: ErrNotInGroup},
		{err: signalmeow.ErrMayNotAdd, want: ErrMayNotAdd, begun: true},
		{err: signalmeow.ErrGroupEnded, want: ErrGroupEnded, begun: true},
		{err: signalmeow.ErrGroupFull, want: ErrGroupFull, begun: true},
		{err: signalmeow.ErrMemberBanned, want: ErrBanned},
		{err: signalmeow.ErrAdditionRefused, want: ErrMemberRefused, begun: true},
		{err: signalmeow.ErrGroupBusy, want: ErrGroupBusy, begun: true},
		{err: signal.ErrCutOff, want: ErrNotConnected},
		{err: signal.ErrCutOff, want: ErrUnknownAddition, begun: true},
		{err: web.NewPanicError("a call", secret), want: ErrLookupFailed},
		{err: web.NewPanicError("a call", secret), want: ErrUnknownAddition, begun: true},
		{err: secret, want: ErrLookupFailed},
	} {
		r.adds(c.begun, signal.Membership{}, c.err)
		r.wantMember(t, Member{}, c.want)
	}
	for begun, want := range map[bool]error{false: ErrLookupFailed, true: ErrUnknownAddition} {
		r.set(func(h *hooks) {
			h.add = func(_ context.Context, _ string, _ signal.Newcomer, begin func() bool) (*signal.Addition, error) {
				if begun {
					begin()
				}
				panic(secret)
			}
		})
		r.wantMember(t, Member{}, want)
	}
	if logs := r.logs.String(); strings.Contains(logs, "secret") || strings.Contains(logs, groupID) {
		t.Errorf("log = %s", logs)
	}
}

// wantNoted checks the revision from which on the group is read before something is sent.
func (r *rig) wantNoted(t *testing.T, want uint32) {
	t.Helper()
	if c, err := r.notedChat(context.Background(), "a", groupChat); err != nil || c.Revision != want {
		t.Errorf("noted revision %d, %v, want %d", c.Revision, err, want)
	}
}

// The link of the account is another one meanwhile, and its members are not those of the group.
func TestTellingEndsWithTheSignalAccount(t *testing.T) {
	r := membersRig(t)
	r.adds(true, signal.Membership{Revision: 8}, nil)
	r.set(func(h *hooks) {
		h.tell = func(_ context.Context, _ *signal.Addition, newcomerOnly bool) error {
			if newcomerOnly {
				return errNoAnswer
			}
			return signal.ErrAnotherAccount
		}
	})
	r.wantMember(t, Member{Result: "added", Revision: 8, NotTold: true}, nil)
	r.settled(t)
	r.wantCalls(t, "add member", "tell the new one", "tell all")
}

// The answer was lost. Whether the member is there is found out before anybody is told so.
func TestAddMemberWithALostAnswer(t *testing.T) {
	doubtful := signal.Membership{Doubtful: true}
	r := membersRig(t)
	r.adds(true, doubtful, nil)
	r.set(func(h *hooks) {
		h.tell = func(_ context.Context, a *signal.Addition, _ bool) error {
			a.Settle(signal.Membership{Invited: true, Revision: 8})
			return nil
		}
	})
	r.wantMember(t, Member{Result: "invited", Revision: 8}, nil)
	r.settled(t)
	r.wantNoted(t, 8)

	// Signal does not answer, and later it turns out.
	r = membersRig(t)
	r.adds(true, doubtful, nil)
	tries := 0
	r.set(func(h *hooks) {
		h.tell = func(_ context.Context, a *signal.Addition, _ bool) error {
			if tries++; tries < 3 {
				return errNoAnswer
			}
			a.Settle(signal.Membership{Revision: 8})
			return nil
		}
	})
	r.wantMember(t, Member{}, ErrUnknownAddition)
	r.settled(t)
	r.wantCalls(t, "add member", "tell the new one", "tell all", "tell all")
	r.wantNoted(t, 8)
}

func TestTheNewMemberIsToldAgain(t *testing.T) {
	r := membersRig(t)
	r.adds(true, signal.Membership{Invited: true, Revision: 8}, nil)
	r.set(func(h *hooks) { h.tell = func(context.Context, *signal.Addition, bool) error { return errNoAnswer } })
	r.wantMember(t, Member{Result: "invited", Revision: 8, NotTold: true}, nil)
	r.settled(t)
	// At once too: the others need not wait for the new member.
	r.wantCalls(t, "add member", "tell the new one", "tell all", "tell all", "tell all", "tell all", "tell all")
	if !strings.Contains(r.logs.String(), "Not everybody") {
		t.Errorf("log = %s, want that somebody was not told", r.logs)
	}
}

func TestAddMemberTakesTooLong(t *testing.T) {
	for name, c := range map[string]struct {
		begins, known bool
		want          Member
		err           error
	}{
		"before anything was sent": {err: ErrLookupTimeout},
		"after it":                 {begins: true, err: ErrUnknownAddition},
		"while telling":            {begins: true, known: true, want: Member{Result: "added", Revision: 8, NotTold: true}},
	} {
		t.Run(name, func(t *testing.T) {
			r := membersRig(t)
			there, goOn := make(chan bool, 1), make(chan struct{})
			late := false
			r.set(func(h *hooks) {
				h.add = func(ctx context.Context, _ string, _ signal.Newcomer, begin func() bool) (*signal.Addition, error) {
					if c.begins {
						begin()
					}
					if !c.known {
						there <- true
						if c.begins {
							<-goOn
						} else {
							<-ctx.Done()
							late = begin()
							return nil, ctx.Err()
						}
					}
					return signal.NewAddition(signal.Membership{Revision: 8}), nil
				}
				h.tell = func(context.Context, *signal.Addition, bool) error {
					if c.known {
						select {
						case there <- true:
							<-goOn
						default:
						}
					}
					return nil
				}
			})
			go func() {
				<-there
				r.addOver <- time.Time{}
			}()
			r.wantMember(t, c.want, c.err)
			close(goOn)
			r.settled(t)
			if late {
				t.Error("the change was sent after the answer that nothing was done")
			}
			if c.begins {
				r.wantCalls(t, "add member", "tell the new one", "tell all") // it goes on
			}
		})
	}
}
