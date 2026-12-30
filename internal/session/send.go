package session

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	// sendWithin is how long a send may take, the wait for its turn included. Then it
	// is unknown what became of it. One with files has filesWithin.
	sendWithin = time.Minute
	// startWithin is how long it may wait for its turn. One that began later would
	// likely be cut in the middle: not sent, for certain, is the better answer. Only one
	// behind a message with files waits on: see queuedWithin.
	startWithin = 45 * time.Second
	// queuedWithin is how long one may wait whose turn does not come because of files
	// that are sent before it. Its caller is told after startWithin that it goes on.
	queuedWithin = 5 * time.Minute
	// lateWithin is how much longer one that has begun may go on after its caller was
	// told that it is unknown. Its answer, if there is one, still settles it.
	lateWithin = 2 * time.Minute
	// askAgainAfter is how long a revision of a group that Signal's server did not have
	// is not asked for again.
	askAgainAfter = time.Minute
)

var (
	// ErrStorage: the bridge's database, or its disk, has failed, and nothing was sent.
	ErrStorage = errors.New("the bridge's storage has failed")
	// ErrTimestampReused: something else was sent to the chat with this timestamp.
	ErrTimestampReused = store.ErrTimestampReused
	// ErrUnknownSend: nothing is known of such a send.
	ErrUnknownSend = store.ErrNoSend
)

// SendResult is what became of something sent. State is one of those of the store,
// Error one of the words of this package, or "".
type SendResult struct {
	State string `json:"state"`
	// MessageRef is "" for what makes no message: a deletion, a reaction.
	MessageRef string `json:"message_ref"`
	Timestamp  int64  `json:"timestamp"`
	Delivered  int    `json:"delivered"`
	Missed     int    `json:"missed"`
	Error      string `json:"error"`
	// RetryAfter is in seconds.
	RetryAfter int `json:"retry_after,omitempty"`
}

func resultOf(r store.SendResult, aci uuid.UUID, kind string, timestamp int64) SendResult {
	result := SendResult{
		State: r.State, Timestamp: timestamp, Delivered: r.Delivered, Missed: r.Missed, Error: r.Error, RetryAfter: r.RetryAfter,
	}
	if kind == KindMessage || kind == KindEdit {
		result.MessageRef = signal.MessageRef(libsignalgo.NewACIServiceID(aci), uint64(timestamp))
	}
	return result
}

// SendContent sends a message, an edit, a deletion or a reaction, and returns what
// became of it. A request that was made before is not sent again, but answered with
// what is known, unless nobody has got it: see SendRequest.ResendUnknown too.
//
// Once begun it goes on without ctx, whose end only ends the wait: see Sent. That is so
// too after the answer that it is in progress, when files before it take their time.
//
// An error means that nothing was sent by this call: a BadRequest, ErrNoSources,
// ErrTimestampReused, ErrUnknownAccount, ErrStarting, ErrShutdown or ErrStorage.
func (m *Manager) SendContent(ctx context.Context, accountID string, req SendRequest) (SendResult, error) {
	msg, err := req.check(m.Now())
	if err == nil {
		err = m.checkFiles(req.Files)
	}
	if err != nil {
		return SendResult{}, err
	}
	end, err := m.beginSend()
	if err != nil {
		return SendResult{}, err
	}
	place := m.sends.enter(accountID, req.Chat, len(req.Files) > 0)
	return detached(ctx, func() (SendResult, error) {
		r, rest, err := m.send(accountID, msg, place)
		over := func() {
			place.leave()
			end()
		}
		if rest == nil {
			over()
			return r, err
		}
		go func() {
			defer over()
			rest()
		}()
		return r, nil
	})
}

// detached runs do to its end, and returns what it does unless ctx ends first.
func detached(ctx context.Context, do func() (SendResult, error)) (SendResult, error) {
	type answer struct {
		result SendResult
		err    error
	}
	done := make(chan answer, 1)
	go func() {
		r, err := do()
		done <- answer{r, err}
	}()
	select {
	case a := <-done:
		return a.result, a.err
	case <-ctx.Done():
		return SendResult{}, ctx.Err()
	}
}

// beginSend counts a send among the operations, which Shutdown waits for. It takes
// no operation lock: whatever stops the client waits for the sends that run.
func (m *Manager) beginSend() (end func(), err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrShutdown
	} else if !m.started {
		return nil, ErrStarting
	}
	m.operations++
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.operationEnded()
	}, nil
}

// send sends a message, in its turn. When files before it take their time, rest is what
// is still to be done after the caller has the answer that it is in progress.
func (m *Manager) send(accountID string, msg *outgoing, place *place) (answer SendResult, rest func(), err error) {
	b, err := m.linked(accountID)
	if err != nil {
		return SendResult{}, nil, err
	}
	if (msg.Kind == KindEdit || msg.Kind == KindDelete) && msg.targetAuthor != b.ACI {
		return SendResult{}, nil, &BadRequest{"not_own_message", "only messages of the account itself can be edited or deleted"}
	}
	key := store.SendKey{AccountID: accountID, Chat: msg.Chat, Kind: msg.Kind, TS: msg.Timestamp}
	attempt := uuid.New()
	earlier, doubtful, err := m.recordBegin(key, attempt, msg)
	if err != nil {
		return SendResult{}, nil, err
	} else if earlier != nil {
		return resultOf(*earlier, b.ACI, msg.Kind, msg.Timestamp), nil, nil
	}

	log := m.Log.With().Str("account", logid.Short(accountID)).Str("kind", msg.Kind).Logger()
	settle := func(r store.SendResult) store.SendResult {
		if doubtful && r.State == store.SendFailed {
			r.State = store.SendUnknown // somebody may have it from the attempt before
		}
		r = m.recordEnd(key, attempt, r)
		logSend(log, r)
		return r
	}
	within := sendWithin
	if len(msg.Files) > 0 {
		within = filesWithin
	}
	late := func(r store.SendResult) {
		if r.State != store.SendUnknown { // which it is already
			r = settle(r)
		}
		m.countSends(r.State, 1)
	}
	// Of one that goes on late is told.
	end := func(r store.SendResult, goesOn bool) store.SendResult {
		r = settle(r)
		if !goesOn {
			m.countSends(r.State, 1)
		}
		return r
	}
	now := func(ctx context.Context, begin func() bool) (signal.Outcome, error) {
		return m.sendNow(ctx, accountID, b.ACI, msg, begin)
	}
	r, goesOn := m.try(within, func(ctx context.Context, begin func() bool) (signal.Outcome, error) {
		select {
		case <-place.turn:
			return now(ctx, begin)
		case <-m.After(startWithin):
			if place.behindFiles() {
				return signal.Outcome{}, errBehindFiles
			}
			return signal.Outcome{}, errNoTurn
		case <-ctx.Done():
			return signal.Outcome{}, ctx.Err()
		}
	}, late)
	if r.State == store.SendRunning {
		return resultOf(r, b.ACI, msg.Kind, msg.Timestamp), func() {
			r, goesOn := store.SendResult{State: store.SendFailed, Error: SendTimeout}, false
			select {
			case <-place.turn:
				r, goesOn = m.try(within, now, late)
			case <-m.After(queuedWithin - startWithin):
			case <-m.working.Done():
				r.Error = SendInterrupted
			}
			place.leave()
			end(r, goesOn)
		}, nil
	}
	place.leave()
	return resultOf(end(r, goesOn), b.ACI, msg.Kind, msg.Timestamp), nil, nil
}

// linked returns the account's binding, ErrUnknownAccount or an ErrStorage.
func (m *Manager) linked(accountID string) (*store.Binding, error) {
	b, err := m.binding(context.Background(), accountID)
	if err != nil && !errors.Is(err, ErrUnknownAccount) {
		err = fmt.Errorf("%w: %w", ErrStorage, err)
	}
	return b, err
}

// recordBegin is store.DB.BeginSend.
func (m *Manager) recordBegin(
	key store.SendKey, attempt uuid.UUID, msg *outgoing,
) (earlier *store.SendResult, doubtful bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	earlier, doubtful, err = m.DB.BeginSend(ctx, key, attempt, msg.hash(), msg.ResendUnknown)
	if err == nil || errors.Is(err, ErrTimestampReused) {
		return earlier, doubtful, err
	}
	// It may be recorded all the same, and would look as if it was being sent.
	r := store.SendResult{State: store.SendFailed, Error: SendStorage}
	if msg.ResendUnknown {
		r.State = store.SendUnknown
	}
	go m.recordEnd(key, attempt, r)
	return nil, false, fmt.Errorf("%w: %w", ErrStorage, err)
}

// recordEnd records what became of an attempt, and returns what is known of the send
// then. If the database fails it goes on trying in the background, for as long as the
// process works.
func (m *Manager) recordEnd(key store.SendKey, attempt uuid.UUID, r store.SendResult) store.SendResult {
	write := func() (store.SendResult, error) {
		ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
		defer cancel()
		known, err := m.DB.FinishSend(ctx, key, attempt, r)
		if err != nil {
			m.Log.Error().Err(logid.Error(err)).Str("account", logid.Short(key.AccountID)).
				Msg("What became of a send is not recorded, trying on")
		}
		return known, err
	}
	known, err := write()
	if err == nil {
		return known
	}
	go func() {
		for failures := 0; ; failures++ {
			select {
			case <-m.After(pause(failures)):
			case <-m.over:
				return
			}
			if _, err := write(); err == nil {
				return
			}
		}
	}()
	return r
}

func logSend(log zerolog.Logger, r store.SendResult) {
	event := log.Info()
	if r.State != store.SendSent {
		event = log.Warn()
	}
	event.Str("state", r.State).Str("code", r.Error).Int("delivered", r.Delivered).Int("missed", r.Missed).Msg("Send ended")
}

// sendNow sends a message whose turn has come.
func (m *Manager) sendNow(
	ctx context.Context, accountID string, self uuid.UUID, msg *outgoing, begin func() bool,
) (signal.Outcome, error) {
	c, connected := m.connectedClient(accountID)
	if !connected {
		return signal.Outcome{}, ErrNotConnected
	}
	// Reactions and deletions are not writing: Signal's clients take them from
	// everybody.
	writes := msg.Kind == KindMessage || msg.Kind == KindEdit
	timer, err := m.prepareChat(ctx, c, accountID, self, msg.chat, writes)
	if err != nil {
		return signal.Outcome{}, err
	}
	var files []*signalpb.AttachmentPointer
	if len(msg.Files) > 0 {
		if files, err = m.attach(ctx, c, msg.Files); err != nil {
			return signal.Outcome{}, err
		}
		// That may have taken minutes.
		if timer, err = m.prepareChat(ctx, c, accountID, self, msg.chat, writes); err != nil {
			return signal.Outcome{}, err
		}
	}
	content, err := msg.content(ctx, c, timer, files)
	if err != nil {
		return signal.Outcome{}, err
	}
	// The library would keep it until the connection is back.
	if now, connected := m.connectedClient(accountID); !connected || now != c {
		return signal.Outcome{}, ErrNotConnected
	}
	if !begin() {
		return signal.Outcome{}, ctx.Err()
	}
	return c.Send(ctx, msg.Chat, content)
}

// connectedClient is Get for a client that can send now.
func (m *Manager) connectedClient(accountID string) (signal.Client, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := m.accounts[accountID]; a != nil && a.run != nil && a.run.client != nil && a.run.connected {
		return a.run.client, true
	}
	return nil, false
}

// prepareChat returns the expiration timer of a chat. Of a group it first makes the
// library read the newest revision anybody has told of, so that everybody who is in
// it gets the message, and fails when the account may not send, or not write, there.
func (m *Manager) prepareChat(
	ctx context.Context, c signal.Client, accountID string, self uuid.UUID, chat signal.Chat, writes bool,
) (timer, error) {
	noted, err := m.notedChat(ctx, accountID, chat.String())
	if err != nil {
		return timer{}, fmt.Errorf("%w: %w", ErrStorage, err)
	}
	if chat.Group == "" {
		return timer{noted.Timer, noted.TimerVersion}, nil
	}
	group, err := m.readGroup(ctx, c, chatOf{accountID, chat.String()}, string(chat.Group), noted)
	switch {
	case err != nil:
		return timer{}, fmt.Errorf("read the group: %w", err)
	case !slices.Contains(group.Members, self):
		return timer{}, ErrNotInGroup
	case group.Ended:
		return timer{}, errGroupEnded
	case writes && group.AdminsOnly && !slices.Contains(group.Admins, self):
		return timer{}, errAdminsOnly
	}
	return timer{seconds: group.Timer}, nil
}

// noSuchRevision is the lowest revision Signal's server did not have when it was asked.
type noSuchRevision struct {
	revision uint32
	asked    time.Time
}

// readGroup reads a group at the noted revision, or at the server's if that is older.
// Members can tell of any revision they like: one the server does not have must neither
// close the group to the account nor make each of its sends ask the server.
func (m *Manager) readGroup(ctx context.Context, c signal.Client, key chatOf, id string, noted store.Chat) (*signal.Group, error) {
	if m.isMissing(key, noted.Revision) {
		return c.Group(ctx, id, 0)
	}
	group, err := c.Group(ctx, id, noted.Revision)
	if !errors.Is(err, signal.ErrOldGroup) {
		return group, err
	}
	// The server was asked just now, and what the client has is the newest there is.
	if group, err = c.Group(ctx, id, 0); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	lowered, err := m.DB.LowerRevision(ctx, key.accountID, key.chat, noted, group.Revision)
	if err != nil {
		m.Log.Warn().Err(logid.Error(err)).Str("account", logid.Short(key.accountID)).
			Msg("A revision the group does not have stays noted")
	} else if !lowered {
		return group, nil // something was noted meanwhile: the next send asks the server again
	}
	m.mu.Lock()
	m.missing[key] = noSuchRevision{noted.Revision, m.Now()}
	m.mu.Unlock()
	return group, nil
}

// isMissing says whether the server did not have such a revision within the last
// minute. It forgets what is older.
func (m *Manager) isMissing(key chatOf, revision uint32) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.missing, func(_ chatOf, r noSuchRevision) bool { return m.Now().Sub(r.asked) >= askAgainAfter })
	r, known := m.missing[key]
	return known && revision >= r.revision
}

func (m *Manager) notedChat(ctx context.Context, accountID, chat string) (store.Chat, error) {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	return m.DB.Chat(ctx, accountID, chat)
}

// Sent returns what is known of a send of the last 8 days, or ErrUnknownSend. The
// other errors are those of SendContent.
func (m *Manager) Sent(ctx context.Context, accountID, chat, kind string, timestamp int64) (SendResult, error) {
	if _, err := checkChat(chat); err != nil {
		return SendResult{}, err
	}
	if !slices.Contains([]string{KindMessage, KindEdit, KindDelete, KindReaction}, kind) {
		return SendResult{}, &BadRequest{"bad_kind", "kind must be message, edit, delete or reaction"}
	}
	end, err := m.beginSend() // before the start is over the states are not true yet
	if err != nil {
		return SendResult{}, err
	}
	defer end()
	b, err := m.linked(accountID)
	if err != nil {
		return SendResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	r, err := m.DB.Send(ctx, store.SendKey{AccountID: accountID, Chat: chat, Kind: kind, TS: timestamp})
	if errors.Is(err, ErrUnknownSend) {
		return SendResult{}, err
	} else if err != nil {
		return SendResult{}, fmt.Errorf("%w: %w", ErrStorage, err)
	}
	return resultOf(*r, b.ACI, kind, timestamp), nil
}

// interruptSends makes unknown what was being sent when the process before ended. It
// tries until it can: nothing may be sent before.
func (m *Manager) interruptSends(ctx context.Context) error {
	for failures := 0; ; failures++ {
		attempt, cancel := context.WithTimeout(ctx, databaseTimeout)
		n, err := m.DB.InterruptSends(attempt, SendInterrupted)
		cancel()
		if err == nil {
			if n > 0 {
				m.countSends(store.SendUnknown, uint64(n))
				m.Log.Warn().Int64("sends", n).Msg("Sends were interrupted by the end of the process before")
			}
			return nil
		}
		m.Log.Error().Err(logid.Error(err)).Msg("The interrupted sends are not settled, trying again")
		select {
		case <-m.After(pause(failures)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
