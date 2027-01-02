package signal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

var (
	// ErrNotOnSignal: nobody can be found on Signal by this phone number.
	ErrNotOnSignal = errors.New("the number is not on Signal")
	// ErrBadNumber: this is not a phone number in the international form, +1234567.
	ErrBadNumber = errors.New("not an international phone number")
	// ErrTooLarge: the file is larger than was said, or than files may be.
	ErrTooLarge = errors.New("the file is too large")
	// ErrNoHistory: the phone sends no history, now or later.
	ErrNoHistory = errors.New("the phone sends no history")
	// ErrNoArchive: Signal was asked on a connection that has lasted, and the phone has sent
	// no archive in its time.
	ErrNoArchive = errors.New("Signal has no archive of the phone")
	// ErrHistoryFailed: the phone has answered, but its archive could not be fetched or
	// read. Another try may do better.
	ErrHistoryFailed = errors.New("the history of the phone was not received")
	// ErrHistoryTooLarge is an ErrHistoryFailed that would come again at every other try.
	ErrHistoryTooLarge = fmt.Errorf("%w: it is too large", ErrHistoryFailed)
	// ErrHistoryRefused: Signal has refused to say whether there is an archive, and not
	// because it was asked too often. It may do so for ever.
	ErrHistoryRefused = errors.New("Signal refuses the request for the history")
	// ErrStopped: the client is stopping, or has stopped or ended, and the call was not
	// begun.
	ErrStopped = errors.New("the Signal client has stopped")
	// ErrCutOff is an ErrStopped, of a call that was running. A send may have reached
	// somebody.
	ErrCutOff = fmt.Errorf("%w while the call was running", ErrStopped)
	// ErrRefused: Signal does not take the message, and has taken it for nobody.
	ErrRefused = errors.New("Signal has refused the message")
	// ErrNotSent: something that has to come before the message has failed, and nobody
	// has got it.
	ErrNotSent = errors.New("the message was not given to Signal")
	// ErrOldGroup: Signal's server has no revision of the group that is as new as the
	// one asked for. Whoever told of that revision was wrong.
	ErrOldGroup = errors.New("Signal's server has an older revision of the group")
	// ErrRateLimited is what every RateLimited is.
	ErrRateLimited = errors.New("Signal wants fewer requests")
)

// IsNumber says whether text is a phone number in the international form: a plus and 7 to
// 15 digits.
func IsNumber(text string) bool { return e164.MatchString(text) }

// RateLimited is Signal's refusal of a request because there were too many.
type RateLimited struct {
	// RetryAfter is how long to wait, 0 when Signal has not told.
	RetryAfter time.Duration
	// Challenge: waiting may not be enough, because Signal wants a person to prove on
	// the phone to be one.
	Challenge bool
}

func (e *RateLimited) Error() string {
	return fmt.Sprintf("%v (retry after %v)", ErrRateLimited, e.RetryAfter)
}

func (e *RateLimited) Is(target error) bool { return target == ErrRateLimited }

// Client is the connection of one linked device to Signal. It is connected once
// and stopped once: to connect again, make another.
type Client interface {
	// Connect opens the connection and returns at once, without waiting for it to
	// be up, which the channel tells: it is called with the lock of the Signal
	// account held. ctx is the life of the connection, not of the call. It ends
	// after Stop, but when the client has to be stopped while Connect still runs, it
	// ends at once, and Stop is called if Connect then succeeds all the same.
	//
	// The client reconnects by itself after a Disconnected. The channel is closed
	// when the connection has ended for good. Nobody reads it once Stop was called,
	// which must not hang on that. After an error nothing runs, and Stop is not
	// called.
	Connect(ctx context.Context) (<-chan Status, error)
	// PrepareStop tells that Stop follows, and returns at once. From now on calls are
	// refused, and an event the handler refuses is no failure any more: the context
	// of the handler ends after PrepareStop, so that running sends can still finish.
	PrepareStop()
	// Stop ends the connection. When it returns nil, no goroutine uses the keys of
	// the device any more, and the other methods fail from then on. That includes the
	// library's goroutine that decrypts and handles messages, which the library's own
	// stop does not wait for, and running sends and other calls.
	//
	// Stop is bounded: when that takes more than about 10 seconds it returns an
	// error. The client may then still be running, no other is started for the
	// device, and Stop is called again until it returns nil. The context of the event
	// handler has ended by then, so the handler returns soon, answering false.
	Stop() error

	// Send sends to the chat of a reference: see Chat. It fails when Signal has taken
	// the message for nobody. A message to the account itself, or to a group without
	// other members, has nobody to reach: its Outcome is zero.
	//
	// ErrStopped (but not ErrCutOff), ErrRefused, ErrNotSent, a RateLimited and
	// signalmeow.ErrUnregisteredUser, which for a group means everybody in it, say that
	// nobody has got the message. After any other error somebody may have.
	Send(ctx context.Context, chat string, c *signalpb.Content) (Outcome, error)
	// Group returns a group, by its bare id, at minRevision or later, or fails with
	// ErrOldGroup. A Send that follows goes to the members returned here.
	Group(ctx context.Context, gid string, minRevision uint32) (*Group, error)
	// AddMember adds somebody to a group by its bare id, or invites them when they cannot be
	// added without being asked, and nobody who is there already. begin is called before the
	// change is sent to Signal, and nothing is sent when it answers false.
	//
	// An error means that the group was not changed: ErrNotOnSignal, a RateLimited, or one of the
	// library's, such as signalmeow.ErrMayNotAdd. But ErrCutOff after begin leaves that open. So
	// does an Addition that is Doubtful. TellMembers follows unless it is Already.
	AddMember(ctx context.Context, gid string, who Newcomer, begin func() bool) (*Addition, error)
	// TellMembers tells the new member of the group, and unless newcomerOnly the others, whether
	// the new one was reached or not. After an error it can be called again for who is left, on
	// another client too, but fails with ErrAnotherAccount when that is of another Signal
	// account. For a Doubtful Addition it finds out first whether it was made, or fails with
	// signalmeow.ErrNotAdded.
	TellMembers(ctx context.Context, a *Addition, newcomerOnly bool) error
	Contact(ctx context.Context, aci uuid.UUID) (*Contact, error)
	// Resolve finds the chat of a phone number. It fails with ErrBadNumber,
	// ErrNotOnSignal or a RateLimited.
	Resolve(ctx context.Context, e164 string) (Resolved, error)
	// Upload takes a file of at most size bytes, or fails with ErrTooLarge. The whole
	// file is in memory meanwhile.
	Upload(ctx context.Context, r io.Reader, size int64) (*signalpb.AttachmentPointer, error)
	// WaitHistory returns once the history the phone has offered is stored, or with
	// ErrNoHistory. After any other error it can be called again, on another client too:
	// after an ErrStopped, which it also is when the client has ended by itself meanwhile,
	// an ErrHistoryFailed or ErrHistoryRefused, or one of the database or of the way to
	// Signal, which all say nothing of whether the phone has sent it.
	//
	// ErrNoArchive says that it has not. That takes the time within, and then a minute in
	// which there is a connection.
	//
	// answered is called when the phone has sent an archive, right before that is fetched. An
	// error of it ends the call. After an ErrHistoryTooLarge another call is of no use.
	WaitHistory(ctx context.Context, within time.Duration, answered func(ctx context.Context) error) error
	// GiveUpHistory makes every WaitHistory from now on end with ErrNoHistory.
	GiveUpHistory(ctx context.Context) error
	// LearnContacts takes from an archive what is not known yet of people and groups.
	LearnContacts(ctx context.Context, list []*backuppb.Recipient) error
}

// Factory makes the client of a device, not connected yet. handler gets every
// event, one at a time, in Signal's order. Signal is told that an event arrived
// only when it answers true. When it answers false the client ends, with the
// status NotStored: so it answers true to what is not worth storing.
type Factory func(accountID string, dev *signalstore.Device, handler func(events.SignalEvent) bool) (Client, error)

// LostEnvelope is something Signal has sent on which the handler of events, or the library, has
// panicked in each of several tries, or the process has died. The client goes on without it, so
// that it does not stop its account for good, or the process.
type LostEnvelope struct {
	// ID tells it from the account's other envelopes.
	ID string
	// SentAt is the time its sender has given.
	SentAt time.Time
}

// Status is a change of a client's connection.
type Status struct {
	Event StatusEvent
	// Err is the reason, if there is one. It is for the log only.
	Err error
}

// StatusEvent is what has happened to a connection.
type StatusEvent int

const (
	// Connected: messages can be sent and are received.
	Connected StatusEvent = iota + 1
	// Disconnected: the client is connecting again by itself.
	Disconnected
	// LoggedOut: Signal no longer accepts the device.
	LoggedOut
	// Failed: the client may not recover by itself.
	Failed
	// FatallyFailed: the client has given up.
	FatallyFailed
	// NotStored: an event, or keys, could not be stored, and the client has ended
	// before Signal was told of anything that came after. Another client gets it all
	// again.
	NotStored
)

// Outcome says how many recipients of a message Signal has taken it for, and
// how many it was not sent to.
type Outcome struct{ Delivered, Missed int }

// Group is a group as it is on Signal's server.
type Group struct {
	ID       string
	Revision uint32
	Title    string
	Members  []uuid.UUID
	Admins   []uuid.UUID // those of the members who are
	// Timer is after how many seconds a message disappears, 0 for never.
	Timer uint32
	// AdminsOnly: nobody else may write.
	AdminsOnly bool
	// Ended: an admin has ended the group for good, and nobody may write.
	Ended bool
}

// Resolved is whom a phone number belongs to now.
type Resolved struct {
	// Chat is by ACI only when Signal has confirmed it for the number, else by PNI.
	Chat string
	// NotConfirmed is the ACI of somebody who was linked with the number here, if Signal was
	// asked about them and has not confirmed it.
	NotConfirmed uuid.UUID
}

// Newcomer is somebody to add to a group: whoever has the number now, or else the ACI.
type Newcomer struct {
	Number string
	ACI    uuid.UUID
}

// ErrAnotherAccount: the addition was made by another Signal account than the client's.
var ErrAnotherAccount = errors.New("the addition is of another Signal account")

// Membership is whether somebody is in a group, or invited to it.
type Membership struct {
	Invited  bool // they have to accept
	Already  bool // and were so before
	Doubtful bool // the answer was lost: the rest is not known
	Revision uint32
}

// Addition is somebody who was added to a group, or was there already.
type Addition struct {
	mu  sync.Mutex // a TellMembers that was cut off can still be running
	now Membership
	lib *signalmeow.GroupAddition
	by  uuid.UUID // the Signal account that has added them
}

// NewAddition returns one that only a Client of a test can tell of.
func NewAddition(m Membership) *Addition { return &Addition{now: m} }

// Membership is what is known now. TellMembers can change it when it is Doubtful.
func (a *Addition) Membership() Membership {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.now
}

// Settle ends the doubt.
func (a *Addition) Settle(m Membership) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.now = m
}

func membershipOf(a *signalmeow.GroupAddition) Membership {
	return Membership{Invited: a.Invited, Already: a.Already, Doubtful: a.Doubtful, Revision: a.Revision}
}

// Contact is what is known of a person. What is not known is empty.
type Contact struct {
	ACI    uuid.UUID
	Name   string
	Number string
}
