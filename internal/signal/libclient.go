package signal

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/spool"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	// clientStopWithin is how long one call of Stop may take.
	clientStopWithin = 10 * time.Second
	// sendGrace is how long a stop lets running sends finish. One that is cut may
	// have reached some of a group and not the others.
	sendGrace = 3 * time.Second
	// answerGrace is how long a stop then waits for calls to tell their result.
	answerGrace = 2 * time.Second
	// refusalSettles is how soon after a refused sign-in the library ends the
	// connection, if it was the device's own.
	refusalSettles = 5 * time.Second
	// endSettles is how long the library may take from closing its connection
	// because of a lost link to saying so.
	endSettles = 30 * time.Second

	keysTimeout = 10 * time.Second
	letGoWithin = 5 * time.Second
)

// closedForRate is the code with which Signal's contact discovery ends a
// connection of somebody who has asked too often.
const closedForRate = websocket.StatusCode(4008)

// toNobodyInGroup begins the library's error when each member was tried alone. It has
// the error of one of them, and an "unregistered" only if that is so for all.
const toNobodyInGroup = "failed to send to any group members:"

var (
	e164 = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)
	// sendAnswer finds the status of Signal's answer to a send, which the library tells
	// in the text of its error only. The errors it wraps once more do not match: they
	// are about one of the members of a group, and it does not say what became of the
	// others.
	sendAnswer = regexp.MustCompile(`^(?:rate limited by server \((?:multi-recipient )?send returned|` +
		`unexpected status code(?: while sending:)?) (\d{3})(?:, retry after (\d+)s)?`)
	// keysAnswer finds Signal's answer to the request for somebody's keys, which comes
	// before the first message to them. After an answer to a message the library wraps
	// this error, so that it does not match.
	keysAnswer = regexp.MustCompile(`^error decoding response body: unexpected response status (\d{3})`)

	// lookupRefused is the library's error when Signal refuses, because of too many
	// requests, what has to come before a lookup.
	lookupRefused = regexp.MustCompile(`^failed to fetch contact discovery auth: failed to decode response: ` +
		`unexpected response status 429$`)

	errStillStopping = errors.New("the Signal library still uses the keys")
	errNobodyReached = errors.New("Signal has taken the message for nobody")
	errSignInRefused = errors.New("Signal refuses connections without a sign-in")
	errEventRefused  = errors.New("an event was not stored")
)

// libClient is the Client over the Signal library.
//
// # How Stop knows that nothing uses the keys any more
//
// The library starts goroutines that use the keys and that nobody can wait for:
// the one that decrypts and handles incoming messages, and those it starts in
// passing, to answer or send a retry request, to check the pre-keys, to sync the
// storage, to upload pre-keys after a change of number. Its own StopReceiveLoops
// waits for none of them.
//
// So Stop does not count goroutines, it takes the keys away from them. They live
// in the database, and this client reaches them only through its
// store.DeviceKeys. Once that is closed, every read or write that begins fails,
// and Close returns when none is running. What a goroutine still has in memory
// it can no longer store.
//
// That is safe in the middle of a step, too. Decrypting runs in one transaction,
// from reading the session to storing it together with the plaintext: it is
// committed as a whole before Close returns, or not at all, and then Signal,
// which gets no confirmation, sends the message again. When encrypting, the
// library stores the session in one statement before it gives out the
// ciphertext: cut before it nothing was sent, cut after it a message number is
// left out, which the protocol allows.
//
// # How nothing Signal has sent gets lost
//
// The library confirms an event when its handler returns, and in some cases also
// if that has refused it, or if the library itself could not store something and
// has only logged it. So the first refused event, and every failure of the
// database, ends the client's life in the same moment, before the library knows
// of it: then it can confirm nothing any more, and gets no further event either.
// The status is NotStored, and Signal sends everything that was not confirmed
// again to the next client, in order.
//
// An envelope something panics on every time, or that ends the process, would keep that going
// for ever: see envelope.
type libClient struct {
	lib     *signalmeow.Client
	db      *store.DB
	keys    *store.DeviceKeys
	aci     uuid.UUID // the library changes its Device when it likes
	handler func(events.SignalEvent) bool
	ownLog  zerolog.Logger
	log     zerolog.Logger                       // for the library
	after   func(time.Duration) <-chan time.Time // replaced by tests
	// lookup is the library's, replaced by tests.
	lookup func(ctx context.Context, people []signalmeow.ACIAccessKey, numbers ...uint64) (signalmeow.ContactDiscoveryResponse, error)

	// life is the context of everything the library does. When end has returned, all
	// contexts made from it have ended too, whoever was the first to call it.
	life context.Context
	end  context.CancelFunc
	lost chan error // why life was ended by giveUp

	handling  sync.Mutex // one event at a time
	loggedOut chan error // the library has found out that the link is gone

	current    atomic.Pointer[LostEnvelope] // the envelope that is being handled
	recordLost func(ctx context.Context, e LostEnvelope) bool

	// suspects has an element while an envelope is worked on during which the process has died
	// before, of any client.
	suspects chan struct{}

	// imports has an element for each archive that is being stored, of any client.
	imports chan struct{}
	spool   *spool.Dir
	// Replaced by tests.
	archiveLimits signalmeow.TransferLimits
	archiveStalls time.Duration
	onImport      func(keys *store.DeviceKeys)
	// importKeys, guarded by mu, are those of a running import of this one.
	importKeys *store.DeviceKeys
	live       liveness
	// keyUsed: the one-time key of the history is gone, and must not be stored again.
	keyUsed atomic.Bool

	// Set by Connect. The library's own fields can become nil at any time.
	authed, unauthed *web.SignalWebsocket
	grpc             *web.GRPCClient

	// mu guards stopping and every Add on calls and sends.
	mu       sync.Mutex
	stopping bool
	calls    sync.WaitGroup // all running calls of the methods
	sends    sync.WaitGroup // those of them that send a message

	stopAsked, stopped chan struct{}
	shutDownOnce       sync.Once
}

// NewFactory returns the Factory of the clients that talk to Signal.
//
// lost records a LostEnvelope for the receiver of the events, in one try, and says
// whether it is stored. The archives of histories go through the files of the spool.
func NewFactory(
	db *store.DB, files *spool.Dir, lost func(ctx context.Context, accountID string, e LostEnvelope) bool, log zerolog.Logger,
) Factory {
	imports, suspects := make(chan struct{}, maxImports), make(chan struct{}, 1)
	return func(accountID string, dev *signalstore.Device, handler func(events.SignalEvent) bool) (Client, error) {
		ctx, cancel := context.WithTimeout(context.Background(), keysTimeout)
		defer cancel()
		// The same device again, on a handle that can be taken away from the library.
		keys, err := db.OpenDevice(ctx, dev.ACI)
		if err != nil {
			return nil, err
		}
		c := &libClient{
			db: db, keys: keys, aci: keys.Device.ACI, handler: handler, after: time.After,
			imports: imports, suspects: suspects, spool: files, archiveLimits: signalmeow.DefaultTransferLimits,
			archiveStalls: cdnStallsAfter,
			ownLog:        log.With().Str("account", logid.Short(accountID)).Logger(),
			lost:          make(chan error, 1), loggedOut: make(chan error, 1),
			recordLost: func(ctx context.Context, e LostEnvelope) bool { return lost(ctx, accountID, e) },
			stopAsked:  make(chan struct{}), stopped: make(chan struct{}),
		}
		c.log = libraryLog(c.ownLog)
		c.life, c.end = context.WithCancel(c.log.WithContext(context.Background()))
		keys.OnFailure = c.giveUp
		keys.Device.DeviceStore = deviceStore{keys.Device.DeviceStore, c}
		c.lib = signalmeow.NewClient(keys.Device, c.log, c.handle)
		c.lookup = c.lib.LookupPhoneOf
		c.lib.SyncContactsOnConnect = true
		c.lib.HandleEnvelope = c.envelope
		c.lib.OnPanic = func(err *web.PanicError, ended bool) {
			logPanic(c.ownLog, err)
			if ended {
				c.giveUp(err)
			}
		}
		return c, nil
	}
}

func (c *libClient) Connect(ctx context.Context) (<-chan Status, error) {
	// Without the key of the storage the library asks the phone for it, and syncs
	// when it comes.
	syncStorage := c.keys.Device.MasterKey != nil
	context.AfterFunc(ctx, c.end)
	raw, err := c.lib.StartReceiveLoops(c.life)
	c.authed, c.unauthed, c.grpc = c.lib.AuthedWS, c.lib.UnauthedWS, c.lib.GRPC
	if err != nil {
		for c.Stop() != nil { // nothing may run after an error
		}
		return nil, err
	}
	statuses := make(chan Status)
	go c.follow(raw, statuses, syncStorage)
	return statuses, nil
}

// follow passes the library's statuses on. It always takes them at once, however
// slowly they are read here: the library waits for that.
func (c *libClient) follow(raw <-chan signalmeow.SignalConnectionStatus, statuses chan<- Status, syncStorage bool) {
	defer close(statuses)
	defer c.live.set(false)
	var (
		waiting []Status
		ended   bool // no more statuses come
		// refused is a sign-in that was refused, until it is known whose it was. The
		// library reports the connection without a sign-in in the same way, but goes on
		// after it; after the device's own it closes the channel. Only the device's own
		// means that the link is gone.
		refused *Status
		settled <-chan time.Time
	)
	life := c.life.Done()
	last := func(s Status) {
		waiting, ended, refused, settled = append(waiting, s), true, nil, nil
	}
	for !ended || len(waiting) > 0 || raw != nil {
		var next chan<- Status
		var first Status
		if len(waiting) > 0 {
			next, first = statuses, waiting[0]
		}
		select {
		case <-c.stopAsked:
			return
		case <-life:
			life, raw = nil, nil
			select {
			case err := <-c.lost:
				if !ended {
					last(Status{Event: NotStored, Err: err})
				}
			default:
				return
			}
		case next <- first:
			waiting = waiting[1:]
		case s, open := <-raw:
			switch {
			case c.life.Err() != nil: // it only tells of the end
			case !open:
				c.live.set(false)
				raw = nil
				if refused != nil {
					last(*refused)
				} else if !ended {
					settled = c.after(endSettles)
				}
			case ended:
			default:
				if refused != nil {
					waiting = append(waiting, Status{Event: Failed, Err: errSignInRefused})
					refused, settled = nil, nil
				}
				status := statusOf(s)
				c.live.set(status.Event == Connected)
				if status.Event == LoggedOut {
					refused, settled = &status, c.after(refusalSettles)
					break
				}
				if status.Event == Connected && syncStorage {
					syncStorage = false
					c.lib.QueueStorageSync(c.life)
				}
				waiting = append(waiting, status)
			}
		case err := <-c.loggedOut:
			last(Status{Event: LoggedOut, Err: err})
		case <-settled:
			settled = nil
			if refused != nil {
				waiting = append(waiting, Status{Event: Failed, Err: errSignInRefused})
				refused = nil
			} else {
				ended = true
			}
		}
	}
}

func statusOf(s signalmeow.SignalConnectionStatus) Status {
	event := FatallyFailed
	switch s.Event {
	case signalmeow.SignalConnectionEventConnected:
		event = Connected
	case signalmeow.SignalConnectionEventDisconnected, signalmeow.SignalConnectionCleanShutdown:
		event = Disconnected // the library connects again after both
	case signalmeow.SignalConnectionEventLoggedOut:
		event = LoggedOut
	case signalmeow.SignalConnectionEventError:
		event = Failed
	}
	return Status{Event: event, Err: s.Err}
}

// giveUp ends the client's life because something could not be stored. When it has
// returned, the library can confirm nothing any more.
func (c *libClient) giveUp(err error) {
	select {
	case c.lost <- err:
	default:
	}
	c.end()
}

func (c *libClient) isStopping() bool {
	select {
	case <-c.stopAsked:
		return true
	default:
		return false
	}
}

// handle takes the library's events, which come from several goroutines.
func (c *libClient) handle(e events.SignalEvent) bool {
	if e, ok := e.(*events.LoggedOut); ok {
		select {
		case c.loggedOut <- e.Error:
		default:
		}
		return true
	}
	c.handling.Lock()
	defer c.handling.Unlock()
	if c.life.Err() == nil {
		accepted, panicked := c.ask(e)
		if accepted {
			return true
		}
		if lost := c.envelopeOfEvent(e); panicked && lost != nil {
			c.countPanic(*lost)
		}
		c.refuse(errEventRefused)
	}
	return false
}

// ask gives the event to the handler. A panic there would end the process, and end
// it again when the event comes back: it counts as a refusal.
func (c *libClient) ask(e events.SignalEvent) (accepted, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			c.ownLog.Error().Str("event", fmt.Sprintf("%T", e)).Str("panic", fmt.Sprintf("%T", r)).
				Bytes("stack", debug.Stack()).Msg("The handler of events has panicked")
			accepted, panicked = false, true
		}
	}()
	return c.handler(e), false
}

func (c *libClient) PrepareStop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.stopping {
		c.stopping = true
		close(c.stopAsked)
	}
}

func (c *libClient) Stop() error {
	c.PrepareStop()
	c.shutDownOnce.Do(func() { go c.shutDown() })
	select {
	case <-c.stopped:
		return nil
	case <-c.after(clientStopWithin):
		return errStillStopping
	}
}

// shutDown ends everything, however long it takes.
func (c *libClient) shutDown() {
	c.wait(&c.sends, sendGrace)
	c.end()
	var closing sync.WaitGroup
	closing.Go(func() { _ = c.authed.Close() })
	closing.Go(func() { _ = c.unauthed.Close() })
	closing.Go(func() { _ = c.grpc.Close() })
	c.keys.Close()
	c.mu.Lock()
	importKeys := c.importKeys // none is opened any more
	c.mu.Unlock()
	if importKeys != nil {
		importKeys.Close()
	}
	closing.Wait()
	// A call that still runs has no keys, no connection and no context any more. It
	// is not waited for beyond the grace.
	c.wait(&c.calls, answerGrace)
	close(c.stopped)
}

func (c *libClient) wait(running *sync.WaitGroup, atMost time.Duration) {
	over := make(chan struct{})
	go func() {
		running.Wait()
		close(over)
	}()
	select {
	case <-over:
	case <-c.after(atMost):
	}
}

// begin counts a call, unless the client is stopping or has ended by itself.
func (c *libClient) begin(groups ...*sync.WaitGroup) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping || c.life.Err() != nil {
		return false
	}
	for _, g := range groups {
		g.Add(1)
	}
	return true
}

// call runs one use of the library: with its context ended by Stop, a panic made
// an error, and counted in kinds until it is over.
func call[T any](
	ctx context.Context, c *libClient, do func(ctx context.Context) (T, error), kinds ...*sync.WaitGroup,
) (result T, err error) {
	kinds = append(kinds, &c.calls)
	if !c.begin(kinds...) {
		return result, ErrStopped
	}
	ctx, cancel := context.WithCancel(c.log.WithContext(ctx))
	unlink := context.AfterFunc(c.life, cancel)
	type outcome struct {
		result T
		err    error
	}
	over := make(chan outcome, 1)
	go func() {
		var o outcome
		func() {
			defer recovered(&o.err)
			o.result, o.err = do(ctx)
		}()
		if failure := (*web.PanicError)(nil); errors.As(o.err, &failure) {
			logPanic(c.ownLog, failure)
		}
		unlink()
		cancel()
		over <- o
		for _, kind := range kinds {
			kind.Done()
		}
	}()
	select {
	case o := <-over:
		return o.result, o.err
	case <-c.stopped:
	}
	select {
	case o := <-over:
		return o.result, o.err
	default:
		return result, ErrCutOff
	}
}

func (c *libClient) Send(ctx context.Context, chat string, content *signalpb.Content) (Outcome, error) {
	to, err := ParseChat(chat)
	if err != nil {
		return Outcome{}, err
	}
	return call(ctx, c, func(ctx context.Context) (Outcome, error) {
		var watch retryWatch
		ctx = watch.logger(c.ownLog).WithContext(ctx)
		var o Outcome
		var err error
		if to.Group != "" {
			o, err = groupOutcome(c.lib.SendGroupMessage(ctx, to.Group, content))
		} else {
			o, err = privateOutcome(c.lib.SendMessage(ctx, to.User, content), to.User.UUID == c.aci)
		}
		if err != nil && watch.unclear() {
			err = afterRetry(err)
		}
		return o, err
	}, &c.sends)
}

// afterRetry makes an error one after which somebody may have the message, whatever
// the last try has ended with.
func afterRetry(err error) error {
	for _, ended := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, ended) {
			return fmt.Errorf("%w after another try: %v", ended, err)
		}
	}
	return fmt.Errorf("after another try: %v", err)
}

func privateOutcome(result signalmeow.SendMessageResult, toSelf bool) (Outcome, error) {
	switch {
	case !result.WasSuccessful:
		return Outcome{}, sendError(cmp.Or(result.Error, errNobodyReached), false)
	case toSelf:
		return Outcome{}, nil
	}
	return Outcome{Delivered: 1}, nil
}

func groupOutcome(result *signalmeow.GroupMessageSendResult, err error) (Outcome, error) {
	if err != nil {
		return Outcome{}, sendError(err, true)
	}
	o := Outcome{Delivered: len(result.SuccessfullySentTo), Missed: len(result.FailedToSendTo)}
	if o.Delivered == 0 && o.Missed > 0 {
		return Outcome{}, sendError(cmp.Or(result.FailureError(), errNobodyReached), true)
	}
	return o, nil // nobody at all: the group has no other member
}

// sendError tells what says that nobody has got the message from what leaves that
// open.
func sendError(err error, group bool) error {
	text := err.Error()
	switch {
	case group && errors.Is(err, signalmeow.ErrUnregisteredUser) && !strings.HasPrefix(text, toNobodyInGroup):
		// Signal has refused the message because somebody has other devices now, and that
		// one is gone. The library knows it now, and leaves them out the next time.
		return fmt.Errorf("%w: %v", ErrNotSent, err)
	case !group && strings.HasPrefix(text, "error sending request:"): // the one for the keys
		return fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	if answer := keysAnswer.FindStringSubmatch(text); answer != nil && !group {
		switch answer[1] {
		case "413", "429":
			return &RateLimited{}
		case "428":
			return &RateLimited{Challenge: true}
		}
		return fmt.Errorf("%w: %v", ErrNotSent, err)
	}
	answer := sendAnswer.FindStringSubmatch(text)
	switch {
	case answer != nil && answer[1] == "428":
		seconds, _ := strconv.ParseInt(answer[2], 10, 32)
		return &RateLimited{RetryAfter: time.Duration(seconds) * time.Second, Challenge: true}
	case answer != nil && answer[1] == "429":
		return &RateLimited{}
	case answer != nil && answer[1][0] == '4':
		// Also 413, which the library takes for a rate limit: Signal's server answers so
		// when the message is too large.
		return fmt.Errorf("%w: %v", ErrRefused, err)
	case errors.Is(err, signalmeow.ErrRateLimited):
		return errors.New(text) // no longer one that says it was refused
	}
	return err
}

func (c *libClient) Group(ctx context.Context, gid string, minRevision uint32) (*Group, error) {
	id, err := parseGroupID(gid)
	if err != nil {
		return nil, err
	}
	return call(ctx, c, func(ctx context.Context) (*Group, error) {
		group, _, err := c.lib.RetrieveGroupByID(ctx, id, minRevision)
		if err != nil {
			return nil, err
		}
		return groupOf(group, minRevision)
	})
}

func groupOf(group *signalmeow.Group, minRevision uint32) (*Group, error) {
	if group.Revision < minRevision {
		return nil, ErrOldGroup
	}
	g := &Group{
		ID: string(group.GroupIdentifier), Revision: group.Revision, Title: group.Title,
		Timer: group.DisappearingMessagesDuration, AdminsOnly: group.AnnouncementsOnly, Ended: group.Terminated,
	}
	for _, m := range group.Members {
		g.Members = append(g.Members, m.ACI)
		if m.Role == signalmeow.GroupMember_ADMINISTRATOR {
			g.Admins = append(g.Admins, m.ACI)
		}
	}
	return g, nil
}

func (c *libClient) AddMember(ctx context.Context, gid string, who Newcomer, begin func() bool) (*Addition, error) {
	id, err := parseGroupID(gid)
	if err != nil {
		return nil, err
	}
	var digits uint64
	if who.Number != "" {
		if digits, err = strconv.ParseUint(strings.TrimPrefix(who.Number, "+"), 10, 64); err != nil || !IsNumber(who.Number) {
			return nil, ErrBadNumber
		}
	}
	return call(ctx, c, func(ctx context.Context) (*Addition, error) {
		group, err := c.lib.FetchGroup(ctx, id)
		if err != nil {
			return nil, groupError(err)
		} else if !slices.ContainsFunc(group.Members, func(m *signalmeow.GroupMember) bool { return m.ACI == c.aci }) {
			return nil, signalmeow.ErrNotAMember // nobody is looked up for that
		}
		ids, err := c.idsOf(ctx, group, who, digits)
		if err != nil {
			return nil, err
		}
		added, err := c.lib.AddGroupMember(ctx, group, ids, begin)
		if err != nil {
			return nil, groupError(err)
		}
		return &Addition{lib: added, now: membershipOf(added), by: c.aci}, nil
	}, &c.sends)
}

// idsOf returns all the ids by which somebody can be in a group, the one to add them by first.
func (c *libClient) idsOf(ctx context.Context, group *signalmeow.Group, who Newcomer, digits uint64) ([]libsignalgo.ServiceID, error) {
	o := owner{aci: who.ACI}
	if who.Number != "" {
		// The members are named too: one of them can have the number without anybody here
		// knowing, and would be invited once more by its PNI.
		var members []signalmeow.ACIAccessKey
		for _, m := range group.Members {
			if m.ACI == c.aci || m.ProfileKey.IsEmpty() {
				continue
			}
			access, err := m.ProfileKey.DeriveAccessKey()
			if err != nil {
				return nil, fmt.Errorf("derive an access key: %w", err)
			}
			members = append(members, signalmeow.ACIAccessKey{ACI: m.ACI, AccessKey: *access})
		}
		var err error
		if o, err = c.ownerOf(ctx, who.Number, digits, members); err != nil {
			return nil, err
		}
	} else {
		var err error
		if o.pni, err = c.knownPNI(ctx, group, who.ACI); err != nil {
			return nil, err
		}
	}
	var ids []libsignalgo.ServiceID
	if o.aci != uuid.Nil {
		ids = append(ids, libsignalgo.NewACIServiceID(o.aci))
	}
	if o.pni != uuid.Nil {
		ids = append(ids, libsignalgo.NewPNIServiceID(o.pni))
	}
	return ids, nil
}

// knownPNI returns the PNI of somebody if it matters, which is when the group has invited or banned
// it, and it is certain. The one that is stored can have passed to somebody else, with its number.
func (c *libClient) knownPNI(ctx context.Context, group *signalmeow.Group, aci uuid.UUID) (uuid.UUID, error) {
	stored, err := c.db.Person(ctx, c.aci, aci, uuid.Nil)
	if err != nil || stored.PNI == uuid.Nil || !IsNumber(stored.Number) {
		return uuid.Nil, err
	}
	pni := libsignalgo.NewPNIServiceID(stored.PNI)
	if !slices.ContainsFunc(group.PendingMembers, func(p *signalmeow.PendingMember) bool { return p.ServiceID == pni }) &&
		!slices.ContainsFunc(group.BannedMembers, func(b *signalmeow.BannedMember) bool { return b.ServiceID == pni }) {
		return uuid.Nil, nil
	}
	digits, err := strconv.ParseUint(stored.Number[1:], 10, 64)
	if err != nil {
		return uuid.Nil, nil
	}
	now, err := c.ownerOf(ctx, stored.Number, digits, nil)
	if errors.Is(err, ErrNotOnSignal) || err == nil && now.aci != aci {
		return uuid.Nil, nil
	}
	return now.pni, err
}

func groupError(err error) error {
	switch {
	case errors.Is(err, signalmeow.RateLimitError):
		return &RateLimited{}
	case errors.Is(err, signalmeow.ErrNoSuchAccount):
		return ErrNotOnSignal
	}
	return err
}

func (c *libClient) TellMembers(ctx context.Context, a *Addition, newcomerOnly bool) error {
	if a.by != c.aci {
		return ErrAnotherAccount
	}
	_, err := call(ctx, c, func(ctx context.Context) (struct{}, error) {
		a.mu.Lock()
		defer a.mu.Unlock()
		err := c.lib.TellGroupAddition(ctx, a.lib, newcomerOnly)
		a.now = membershipOf(a.lib)
		return struct{}{}, err
	}, &c.sends)
	return err
}

func (c *libClient) Contact(ctx context.Context, aci uuid.UUID) (*Contact, error) {
	return call(ctx, c, func(ctx context.Context) (*Contact, error) {
		r, err := c.lib.ContactByACI(ctx, aci)
		if err != nil {
			return nil, err
		}
		return &Contact{
			ACI: aci, Number: r.E164, Name: cmp.Or(r.ContactName, r.Nickname, r.Profile.Name, r.E164),
		}, nil
	})
}

func (c *libClient) Resolve(ctx context.Context, number string) (Resolved, error) {
	if !IsNumber(number) {
		return Resolved{}, ErrBadNumber
	}
	digits, err := strconv.ParseUint(number[1:], 10, 64)
	if err != nil {
		return Resolved{}, ErrBadNumber
	}
	return call(ctx, c, func(ctx context.Context) (Resolved, error) { return c.resolve(ctx, number, digits) })
}

// resolve finds the chat of a number.
func (c *libClient) resolve(ctx context.Context, number string, digits uint64) (Resolved, error) {
	o, err := c.ownerOf(ctx, number, digits, nil)
	if err != nil {
		return Resolved{}, err
	}
	return Resolved{Chat: userChat(o.aci, o.pni).String(), NotConfirmed: o.notConfirmed}, nil
}

// owner is who has a number now. aci is uuid.Nil when Signal has not confirmed any.
type owner struct{ aci, pni, notConfirmed uuid.UUID }

// ownerOf asks Signal whose the number is now. Signal always tells the PNI of a number, but the
// ACI only to whoever names it together with the access key of its owner. So everybody the
// number is linked with here is named, and nobody is taken for the owner without an answer: the
// number may have passed to somebody else, and its PNI with it.
//
// others are named too, without any link with the number.
func (c *libClient) ownerOf(ctx context.Context, number string, digits uint64, others []signalmeow.ACIAccessKey) (owner, error) {
	if own, err := c.keys.IsOwnNumber(ctx, number); err != nil {
		return owner{}, err
	} else if own {
		return owner{aci: c.aci}, nil
	}
	before, err := c.keys.Links(ctx, number)
	if err != nil {
		return owner{}, err
	}
	asked, err := c.withAccessKeys(ctx, before.WithNumber...)
	if err != nil {
		return owner{}, err
	}
	named := slices.Clone(asked)
	for _, other := range others {
		if !slices.Contains(named, other) {
			named = append(named, other)
		}
	}
	entry, err := c.askWhose(ctx, digits, named)
	if err != nil {
		return owner{}, err
	}
	linked, own, err := c.keys.PersonWithPNI(ctx, entry.PNI)
	if err != nil {
		return owner{}, err
	}
	switch {
	case own:
		entry.ACI = linked // by another form of its number
	case entry.ACI == uuid.Nil && linked != uuid.Nil && !slices.Contains(before.WithNumber, linked):
		// Somebody is linked with the PNI only, which was not known before. Asking again costs
		// another lookup, but happens once: what comes of it is stored.
		people, err := c.withAccessKeys(ctx, linked)
		if err != nil {
			return owner{}, err
		}
		if len(people) > 0 {
			if entry, err = c.askWhose(ctx, digits, people); err != nil {
				return owner{}, err
			}
			asked = append(asked, people...)
		}
	}
	// The library needs the number to send to somebody known by it alone.
	if err := c.keys.SetNumber(ctx, before, entry.ACI, entry.PNI, number); err != nil {
		return owner{}, err
	}
	found := owner{aci: entry.ACI, pni: entry.PNI}
	if entry.ACI == uuid.Nil && len(asked) > 0 {
		found.notConfirmed = asked[0].ACI
		if slices.ContainsFunc(asked, func(p signalmeow.ACIAccessKey) bool { return p.ACI == linked }) {
			found.notConfirmed = linked
		}
	}
	return found, nil
}

// withAccessKeys leaves out those whose profile key is not known: Signal cannot be asked about them.
func (c *libClient) withAccessKeys(ctx context.Context, acis ...uuid.UUID) ([]signalmeow.ACIAccessKey, error) {
	var people []signalmeow.ACIAccessKey
	for _, aci := range acis {
		key, err := c.keys.Device.RecipientStore.LoadProfileKey(ctx, aci)
		if err != nil {
			return nil, fmt.Errorf("read a profile key: %w", err)
		} else if key.IsEmpty() {
			continue
		}
		access, err := key.DeriveAccessKey()
		if err != nil {
			return nil, fmt.Errorf("derive an access key: %w", err)
		}
		people = append(people, signalmeow.ACIAccessKey{ACI: aci, AccessKey: *access})
	}
	return people, nil
}

// askWhose asks Signal for the PNI of a number, and for its ACI if that is one of the people's.
func (c *libClient) askWhose(
	ctx context.Context, digits uint64, people []signalmeow.ACIAccessKey,
) (signalmeow.CDSResponseEntry, error) {
	found, err := c.lookup(ctx, people, digits)
	if err != nil {
		return signalmeow.CDSResponseEntry{}, lookupError(err)
	}
	entry := found[digits]
	if entry.PNI == uuid.Nil { // there is no ACI without one
		return entry, ErrNotOnSignal
	}
	return entry, nil
}

func lookupError(err error) error {
	var limited signalmeow.ContactDiscoveryRateLimitError
	if errors.As(err, &limited) {
		return &RateLimited{RetryAfter: limited.RetryAfter}
	}
	// The library looks for this only while it connects.
	var closed websocket.CloseError
	if errors.As(err, &closed) && closed.Code == closedForRate {
		var reason struct {
			RetryAfter int64 `json:"retry_after"`
		}
		_ = json.Unmarshal([]byte(closed.Reason), &reason)
		return &RateLimited{RetryAfter: time.Duration(reason.RetryAfter) * time.Second}
	}
	if lookupRefused.MatchString(err.Error()) {
		return &RateLimited{}
	}
	return err
}

func (c *libClient) Upload(ctx context.Context, r io.Reader, size int64) (*signalpb.AttachmentPointer, error) {
	if size > math.MaxUint32 {
		return nil, ErrTooLarge
	}
	// With room for the padding, so that the library needs one copy less.
	content := make([]byte, size+1, encryptedSize(size))
	n, err := io.ReadFull(r, content)
	if err == nil {
		return nil, ErrTooLarge
	} else if err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, fmt.Errorf("read the file: %w", err)
	}
	content = content[:n]
	return call(ctx, c, func(ctx context.Context) (*signalpb.AttachmentPointer, error) {
		return c.lib.UploadAttachment(ctx, content)
	})
}
