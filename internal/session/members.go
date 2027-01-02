package session

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const (
	// addWithin is how long the answer of AddMember may take: less than the 30 seconds after
	// which many HTTP clients give up.
	addWithin = 24 * time.Second
	// addAtMost is how long it may go on without its caller.
	addAtMost = 2 * time.Minute
	// newcomerWithin is how long the first try to tell the new member may take, and tellWithin
	// every later one, which is for the whole group.
	newcomerWithin = 20 * time.Second
	tellWithin     = 5 * time.Minute
)

// tellAgainAfter are the pauses before the members of a group who do not know of a new one yet
// are told again.
var tellAgainAfter = []time.Duration{5 * time.Second, 40 * time.Second, 3 * time.Minute, 11 * time.Minute}

// After each of these errors of AddMember, and all its others but ErrUnknownAddition, the group
// was not changed.
var (
	ErrGroupEnded    = signalmeow.ErrGroupEnded
	ErrMayNotAdd     = signalmeow.ErrMayNotAdd
	ErrBanned        = signalmeow.ErrMemberBanned
	ErrGroupFull     = signalmeow.ErrGroupFull
	ErrMemberRefused = signalmeow.ErrAdditionRefused
	ErrGroupBusy     = signalmeow.ErrGroupBusy
	// ErrUnknownAddition: the change was sent, and its answer was lost or is not there yet. The
	// same call again finds out.
	ErrUnknownAddition = errors.New("it is not known whether the member was added")
)

// What has become of a new member.
const (
	MemberAdded   = "added"
	MemberInvited = "invited"
	MemberAlready = "already"
)

// Member is the answer to AddMember.
type Member struct {
	Result   string `json:"result"`
	Revision uint32 `json:"revision"`
	// NotTold: the new member does not know of it yet. That is tried on for some minutes.
	NotTold bool `json:"not_told,omitempty"`
}

func memberOf(m signal.Membership) Member {
	switch {
	case m.Invited:
		return Member{Result: MemberInvited, Revision: m.Revision}
	case m.Already:
		return Member{Result: MemberAlready, Revision: m.Revision}
	}
	return Member{Result: MemberAdded, Revision: m.Revision}
}

// AddMember adds somebody to a group, by phone number or ACI, or invites them. Somebody who is
// there, or invited, stays so, and nothing is sent then. Its errors are a BadRequest,
// ErrUnknownGroup, ErrNotInGroup, those above, signal.ErrBadNumber, signal.ErrNotOnSignal, a
// *signal.RateLimited and those of lookUp.
//
// Once the change is sent it goes on without ctx, and the members are told in the background.
func (m *Manager) AddMember(ctx context.Context, accountID, group, member string) (Member, error) {
	if _, err := signal.ParseChat(signal.Chat{Group: types.GroupIdentifier(group)}.String()); err != nil {
		return Member{}, &BadRequest{"bad_group", "the group in the path must be the id of one, in base64"}
	}
	who := signal.Newcomer{Number: member}
	if !strings.HasPrefix(member, "+") {
		aci, ok := parseACI(member)
		if !ok {
			return Member{}, &BadRequest{"bad_member", "member must be a phone number with a plus, or an ACI"}
		}
		who = signal.Newcomer{ACI: aci}
	} else if !signal.IsNumber(member) {
		return Member{}, signal.ErrBadNumber
	}
	end, err := m.beginSend()
	if err != nil {
		return Member{}, err
	}
	const begun, over = 1, 2
	var stage atomic.Int32
	var known atomic.Pointer[Member] // the answer before the new member is told
	type outcome struct {
		member Member
		err    error
	}
	done := make(chan outcome, 1)
	adding, cancel := context.WithTimeout(context.Background(), addAtMost)
	go func() {
		defer end()
		defer cancel()
		a, err := m.add(adding, accountID, group, who, func() bool {
			return stage.CompareAndSwap(0, begun) || stage.Load() == begun
		})
		if err != nil {
			if stage.Load() == begun && leavesOpen(err) {
				err = ErrUnknownAddition
			} else if adding.Err() == nil || stage.Load() == begun {
				err = m.lookupError(accountID, err)
			}
			done <- outcome{err: err}
			return
		}
		is := a.Membership()
		if is.Already {
			done <- outcome{member: memberOf(is)}
			return
		} else if !is.Doubtful {
			m.noteMember(accountID, group, is)
			answer := memberOf(is)
			answer.NotTold = true
			known.Store(&answer)
		}
		err = m.tell(context.Background(), newcomerWithin, accountID, a, true)
		now := a.Membership()
		answer := outcome{member: memberOf(now)}
		if now.Doubtful {
			answer = outcome{err: ErrUnknownAddition}
		} else {
			answer.member.NotTold = err != nil
			if is.Doubtful {
				m.noteMember(accountID, group, now)
			}
		}
		m.Log.Info().Str("account", logid.Short(accountID)).Str("result", answer.member.Result).
			Bool("known", answer.err == nil).Bool("told", err == nil).Msg("A group has a new member")
		done <- answer
		m.tellOn(accountID, a)
		if settled := a.Membership(); now.Doubtful && !settled.Doubtful {
			m.noteMember(accountID, group, settled)
		}
	}()
	select {
	case o := <-done:
		return o.member, o.err
	case <-m.After(addWithin):
		err = ErrLookupTimeout
	case <-ctx.Done():
		err = ctx.Err()
	}
	if stage.CompareAndSwap(0, over) {
		cancel()
		return Member{}, err
	} else if ctx.Err() != nil {
		return Member{}, err
	} else if answer := known.Load(); answer != nil {
		return *answer, nil
	}
	return Member{}, ErrUnknownAddition
}

func (m *Manager) add(
	ctx context.Context, accountID, group string, who signal.Newcomer, begin func() bool,
) (a *signal.Addition, err error) {
	defer m.recovered(&err)
	c, err := m.clientToAsk(ctx, accountID)
	if err != nil {
		return nil, err
	}
	return c.AddMember(ctx, group, who, begin)
}

// leavesOpen says whether an error, after the change may have been sent, tells nothing of it.
func leavesOpen(err error) bool {
	var panicked *web.PanicError
	return errors.Is(err, signal.ErrCutOff) || errors.Is(err, errPanicked) || errors.As(err, &panicked)
}

// noteMember makes what is sent next go to the group with its new member, after a restart too.
func (m *Manager) noteMember(accountID, group string, is signal.Membership) {
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	chat := signal.Chat{Group: types.GroupIdentifier(group)}.String()
	if err := m.DB.NoteRevision(ctx, accountID, chat, is.Revision); err != nil {
		m.Log.Warn().Err(logid.Error(err)).Str("account", logid.Short(accountID)).Msg("The new revision of a group is not noted")
	}
}

// tell is one try to tell the members.
func (m *Manager) tell(ctx context.Context, within time.Duration, accountID string, a *signal.Addition, newcomerOnly bool) (err error) {
	defer m.recovered(&err)
	c, connected := m.connectedClient(accountID)
	if !connected {
		return ErrNotConnected
	}
	ctx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	return c.TellMembers(ctx, a, newcomerOnly)
}

// tellOn tells the members until all know of the new one, or it has tried often enough, or the
// process ends. Who is not told then learns of it with the next message in the group, but for
// somebody who was invited.
func (m *Manager) tellOn(accountID string, a *signal.Addition) {
	// The first time is at once: the others do not wait for the new member to be reached.
	for tries := 0; ; tries++ {
		err := m.tell(m.working, tellWithin, accountID, a, false)
		if err == nil || errors.Is(err, signal.ErrAnotherAccount) {
			return
		} else if tries == len(tellAgainAfter) {
			break
		}
		select {
		case <-m.After(tellAgainAfter[tries]):
		case <-m.working.Done():
			return
		}
	}
	if !a.Membership().Doubtful {
		m.Log.Warn().Str("account", logid.Short(accountID)).Msg("Not everybody in a group was told of its new member")
	}
}

// recovered makes a panic an error: it would end the process, for all accounts. It has to be
// deferred itself.
func (m *Manager) recovered(err *error) {
	if r := recover(); r != nil {
		m.Log.Error().Str("panic", fmt.Sprintf("%T", r)).Bytes("stack", debug.Stack()).Msg("Adding a member has panicked")
		*err = errPanicked
	}
}
