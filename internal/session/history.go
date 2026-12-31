package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const (
	// maxHistoryTries is how often an archive that cannot be fetched or read is tried, and
	// then how often it is tried to make its events. A try the process has died in counts.
	maxHistoryTries = 5
	// maxBuilds is how many archives are made events of at once, for all accounts.
	maxBuilds = 2
	// historyWithin is how long the phone has for its archive, from the pairing on. Once it
	// has sent one, only the tries to receive that are limited.
	historyWithin = time.Hour
	// historyItems is how many items of an archive are worked on in one transaction.
	historyItems = 200
	// historyStepWithin is how long one of these, or something as small, may take.
	historyStepWithin = time.Minute
	// dropWithin is how long the archive of an account that loses its link may take to be
	// removed. What was removed by then is, and the next try goes on.
	dropWithin = 20 * time.Second
)

var (
	// ErrUnknownBatch: the account has no such history, or it is not ready yet.
	ErrUnknownBatch = store.ErrNoBatch
	// ErrBatchDone: all of its events were acknowledged.
	ErrBatchDone = store.ErrBatchDone
	// ErrBatchExpired: nobody has asked for it for 14 days.
	ErrBatchExpired = store.ErrBatchExpired
)

// followHistory runs beside a client: it receives the history the phone has offered, if
// it has, and makes events of it, or goes on with that. It ends when that is done, or
// with ctx, before the client's keys may be used by another.
func (m *Manager) followHistory(ctx context.Context, log zerolog.Logger, accountID string, c signal.Client, offered bool) {
	receiving := &historyTries{Manager: m, accountID: accountID, step: store.ReceivingHistory}
	receive := func() (time.Duration, error) {
		if !offered {
			return 0, m.DB.NoHistory(ctx, accountID) // the key is gone, and nothing has come
		}
		return m.receiveHistory(ctx, log, receiving, c)
	}
	if !m.untilDone(ctx, log, receive) {
		return
	}
	building := &historyTries{Manager: m, accountID: accountID, step: store.BuildingHistory}
	m.untilDone(ctx, log, func() (time.Duration, error) { return m.tryBuild(ctx, log, building, c) })
}

// historyTries counts the tries of one step for as long as a client lasts. Each is counted
// before it begins: the archive can be one that ends the process.
type historyTries struct {
	*Manager
	accountID string
	step      store.HistoryStep
	// begun: a try is noted that has not ended.
	begun bool
	// hopeless is why there is no use in another try.
	hopeless error
}

// ready has to come before every try. It says whether there may be another one, and waits when
// the process has died in the last. That can have been for something else that ends it again
// as soon as it starts, and must not cost the history: so the next try begins later.
func (h *historyTries) ready(ctx context.Context) (more bool, err error) {
	if h.begun { // the end of the last one could not be noted
		return true, h.undo()
	}
	tries, died, err := h.DB.HistoryTries(ctx, h.accountID, h.step)
	if err != nil || !died {
		return tries < maxHistoryTries, err
	} else if tries >= maxHistoryTries {
		return false, nil
	}
	select {
	case <-h.After(historyPause(tries)):
	case <-ctx.Done():
		return false, ctx.Err()
	}
	_, err = h.DB.HistoryTryFailed(ctx, h.accountID, h.step)
	return true, err
}

func (h *historyTries) begin(ctx context.Context) error {
	h.begun = true // also when only the answer of the database is lost
	return h.DB.BeginHistoryTry(ctx, h.accountID, h.step)
}

// undo ends a try that says nothing of the archive. It does so too when the client is stopping.
func (h *historyTries) undo() error {
	if !h.begun {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), databaseTimeout)
	defer cancel()
	err := h.DB.UndoHistoryTry(ctx, h.accountID, h.step)
	h.begun = err != nil
	return err
}

// failed ends a try that has failed, and returns how many have.
func (h *historyTries) failed(ctx context.Context) (tries int, err error) {
	tries, err = h.DB.HistoryTryFailed(ctx, h.accountID, h.step)
	if err == nil {
		h.begun = false
	}
	return tries, err
}

// untilDone repeats a step until it succeeds, or answers false when ctx or the client has
// ended. A step can ask for a longer pause than usual.
func (m *Manager) untilDone(ctx context.Context, log zerolog.Logger, step func() (time.Duration, error)) bool {
	for failures := 0; ; failures++ {
		longer, err := step()
		switch {
		case err == nil:
			return true
		case ctx.Err() != nil || errors.Is(err, signal.ErrStopped):
			return false
		}
		log.Warn().Err(logid.Error(err)).Msg("The history is not there yet, trying again")
		select {
		case <-m.After(max(longer, pause(failures))):
		case <-ctx.Done():
			return false
		}
	}
}

// receiveHistory waits until the library has stored the archive of the phone, or it is
// certain that none will come.
func (m *Manager) receiveHistory(ctx context.Context, log zerolog.Logger, h *historyTries, c signal.Client) (longer time.Duration, err error) {
	accountID := h.accountID
	if h.hopeless != nil {
		return 0, m.giveUpHistory(ctx, log, accountID, c, h.hopeless)
	} else if more, err := h.ready(ctx); err != nil {
		return 0, err
	} else if !more {
		return 0, m.giveUpHistory(ctx, log, accountID, c, errTooManyTries)
	}
	began, answered, err := m.DB.AwaitHistory(ctx, accountID, m.Now())
	if err != nil {
		return 0, err
	}
	left := max(0, began.Add(historyWithin).Sub(m.Now()))
	if answered {
		left = 0 // Signal has it, and gives it at once
	}
	err = c.WaitHistory(ctx, left, func(ctx context.Context) error {
		answered = true
		return h.begin(ctx)
	})
	switch {
	case err == nil:
		h.begun = false
		return 0, nil
	case errors.Is(err, signal.ErrNoHistory):
		return 0, m.DB.NoHistory(ctx, accountID)
	case ctx.Err() != nil || errors.Is(err, signal.ErrStopped):
		return 0, errors.Join(err, h.undo())
	case errors.Is(err, signal.ErrHistoryTooLarge): // and will be the next time
		h.hopeless = err
		return 0, m.giveUpHistory(ctx, log, accountID, c, err)
	case errors.Is(err, signal.ErrNoArchive) && !answered:
		log.Info().Msg("The phone has sent no history in its time")
		if err := c.GiveUpHistory(ctx); err != nil {
			return 0, err
		}
		return 0, m.DB.NoHistory(ctx, accountID)
	case errors.Is(err, signal.ErrNoArchive), errors.Is(err, signal.ErrHistoryFailed),
		errors.Is(err, signal.ErrHistoryRefused) && left == 0:
	default: // which says nothing of the history, however often it comes
		return 0, errors.Join(err, h.undo())
	}
	tries, countErr := h.failed(ctx)
	if countErr != nil {
		return 0, countErr
	} else if tries < maxHistoryTries {
		return historyPause(tries), err
	}
	return 0, m.giveUpHistory(ctx, log, accountID, c, err)
}

var errTooManyTries = errors.New("the process has died each time the history was tried")

// giveUpHistory ends the wait for a history that cannot be received.
func (m *Manager) giveUpHistory(ctx context.Context, log zerolog.Logger, accountID string, c signal.Client, why error) error {
	if err := c.GiveUpHistory(ctx); err != nil {
		return err
	}
	m.historyUnreadable(log, accountID, why)
	return m.DB.NoHistory(ctx, accountID)
}

func (m *Manager) historyUnreadable(log zerolog.Logger, accountID string, err error) {
	log.Error().Err(logid.Error(err)).Msg("The history cannot be read, it is given up")
	m.setError(accountID, CodeHistory)
}

// historyPause is the wait after a number of failed tries of an archive: 75 seconds, 5, 20
// and 80 minutes, so that an outage of Signal's file server does not cost the history.
func historyPause(tries int) time.Duration { return 75 * time.Second << (2 * (tries - 1)) }

// tryBuild is buildHistory, and gives the history up when that has failed too often. An
// outage of the database is no such failure, and is waited out.
func (m *Manager) tryBuild(ctx context.Context, log zerolog.Logger, h *historyTries, c signal.Client) (longer time.Duration, err error) {
	accountID := h.accountID
	if more, err := h.ready(ctx); err != nil {
		return 0, err
	} else if !more {
		return 0, m.giveUpBuild(ctx, log, accountID, errTooManyTries)
	}
	err = func() (err error) {
		defer func() { // a panic would end the process, for all accounts
			if r := recover(); r != nil {
				err = fmt.Errorf("the history has panicked: %T", r)
			}
		}()
		return m.buildHistory(ctx, log, h, c)
	}()
	if err == nil {
		h.begun = false
		return 0, nil
	} else if ctx.Err() != nil || errors.Is(err, signal.ErrStopped) || store.IsOutage(err) {
		return 0, errors.Join(err, h.undo())
	}
	tries, countErr := h.failed(ctx)
	if countErr != nil {
		return 0, countErr
	} else if tries < maxHistoryTries {
		return historyPause(tries), err
	}
	return 0, m.giveUpBuild(ctx, log, accountID, err)
}

func (m *Manager) giveUpBuild(ctx context.Context, log zerolog.Logger, accountID string, why error) error {
	if err := m.DB.DropBuild(ctx, accountID); err != nil {
		return err
	}
	m.historyUnreadable(log, accountID, why)
	m.sweepSoon()
	return nil
}

// buildHistory makes events of an archive that has arrived, if there is one, from where
// it has stopped before.
func (m *Manager) buildHistory(ctx context.Context, log zerolog.Logger, h *historyTries, c signal.Client) error {
	accountID := h.accountID
	select {
	case m.builds <- struct{}{}:
		defer func() { <-m.builds }()
	case <-ctx.Done():
		return ctx.Err()
	}
	b, err := m.DB.OpenHistoryBuild(ctx, accountID)
	if err != nil || b == nil {
		return err
	}
	if err := h.begin(ctx); err != nil {
		return err
	}
	self, err := m.DB.Self(ctx, accountID)
	if err != nil {
		return err
	}
	chats, err := b.Chats(ctx)
	if err != nil {
		return err
	}
	log.Info().Int64("batch", b.BatchID).Int("chats", len(chats)).Int64("events", b.Total).Msg("Building the history")
	reader := signal.NewHistoryReader(self, b.Recipient, m.HistoryRef, m.Now())
	if !b.Begun() {
		if err := m.learn(ctx, accountID, c, b, reader, chats); err != nil {
			return err
		}
	}
	for _, chat := range chats {
		for more := true; more; {
			if more, err = m.buildStep(ctx, b, reader, chat); err != nil {
				return err
			}
		}
	}
	err = b.Finish(ctx, store.Event{
		AccountID: accountID, Kind: "history_available", DedupKey: fmt.Sprintf("history_available:%d", b.BatchID), TS: m.Now(),
		Data: map[string]any{"batch_id": b.BatchID, "total": b.Total},
	})
	if err != nil {
		return err
	}
	m.Sender.Wake(accountID)
	log.Info().Int64("batch", b.BatchID).Int64("events", b.Total).Any("skipped", b.Skipped).Msg("The history is ready")
	return nil
}

// learn takes from the archive what is not known yet of people, of groups and of the timers
// of the chats. It can be repeated.
func (m *Manager) learn(
	ctx context.Context, accountID string, c signal.Client, b *store.HistoryBuild, reader *signal.HistoryReader, chats []*store.ArchiveChat,
) error {
	for last := int64(-1); ; {
		list, next, err := b.Recipients(ctx, last, m.historyPage)
		if err != nil {
			return err
		} else if len(list) == 0 {
			break
		}
		if err := c.LearnContacts(ctx, list); err != nil {
			return err
		}
		last = next
	}
	for _, chat := range chats {
		timer, version := signal.ArchivedTimer(chat.Chat)
		if timer == 0 && version == 0 {
			continue
		}
		info, ok, err := reader.Chat(ctx, chat.GetRecipientId())
		if err != nil {
			return err
		} else if ok {
			if err := m.DB.NoteArchivedTimer(ctx, accountID, info.Chat, timer, version); err != nil {
				return err
			}
		}
	}
	return nil
}

// buildStep makes the events of the next items of a chat, and says whether there were any.
func (m *Manager) buildStep(ctx context.Context, b *store.HistoryBuild, reader *signal.HistoryReader, chat *store.ArchiveChat) (more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, historyStepWithin)
	defer cancel()
	info, ok, err := reader.Chat(ctx, chat.GetRecipientId())
	if err != nil {
		return false, err
	} else if !ok {
		return false, b.SkipChat(ctx, chat, store.SkippedNoChat)
	}
	items, err := b.Items(ctx, chat, m.historyPage)
	if err != nil || len(items) == 0 {
		return false, err
	}
	events, skipped, err := reader.Events(ctx, chat.GetRecipientId(), items)
	if err != nil {
		return false, err
	}
	return true, b.Store(ctx, chat, items, info, events, skipped)
}

// sweepSoon removes in the background what nobody needs any more of the histories.
// Whatever is left when the process ends, the reaper of the next one removes.
func (m *Manager) sweepSoon() {
	end, err := m.beginSend()
	if err != nil {
		return
	}
	go func() {
		defer end()
		m.sweepHistory(m.working)
	}()
}

func (m *Manager) sweepHistory(ctx context.Context) {
	m.sweeping.Lock()
	defer m.sweeping.Unlock()
	if err := m.DB.SweepHistory(ctx); err != nil && ctx.Err() == nil {
		m.Log.Error().Err(logid.Error(err)).Msg("Old history is not removed")
	}
}

// HistoryBatch is one history of an account, as far as its receiver is concerned. Status
// is one of those of the store.
type HistoryBatch struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
	// Total is how many events there are, and Acked how many of them were acknowledged.
	Total int64 `json:"total"`
	Acked int64 `json:"acked"`
	// Skipped counts what no event was made of, by reason.
	Skipped map[string]int64 `json:"skipped"`
}

// HistoryEvent is an event of a history. Event, TS and Data are those of the same event
// if it was new.
type HistoryEvent struct {
	ID     int64           `json:"id"`
	Event  string          `json:"event"`
	TS     string          `json:"ts"`
	Source string          `json:"source"`
	Data   json.RawMessage `json:"data"`
}

// HistoryPage is some of the events of a batch, in order.
type HistoryPage struct {
	Events []HistoryEvent `json:"events"`
	// NextAfter is the id to ask with for the next page, nil when this is the last.
	NextAfter *int64 `json:"next_after"`
}

// HistoryChat is a chat of a batch. Count is of its messages, Oldest and Newest are times
// in Unix milliseconds.
type HistoryChat struct {
	Chat string `json:"chat"`
	// Name is empty when the phone knows none.
	Name string `json:"name"`
	// Kind is person, group or self.
	Kind   string `json:"kind"`
	Count  int64  `json:"count"`
	Oldest int64  `json:"oldest"`
	Newest int64  `json:"newest"`
}

// HistoryBatches returns the account's histories that are ready, or have been. The errors
// are ErrUnknownAccount, ErrStarting, ErrShutdown and ErrStorage.
func (m *Manager) HistoryBatches(ctx context.Context, accountID string) ([]HistoryBatch, error) {
	return ofHistory(ctx, m, accountID, func(ctx context.Context) ([]HistoryBatch, error) {
		stored, err := m.DB.HistoryBatches(ctx, accountID)
		list := make([]HistoryBatch, len(stored))
		for i, b := range stored {
			list[i] = HistoryBatch(b)
		}
		return list, err
	})
}

// HistoryEvents returns the events of a batch after the id after, at most limit. Besides
// the errors of HistoryBatches there are ErrUnknownBatch, ErrBatchDone and
// ErrBatchExpired.
func (m *Manager) HistoryEvents(ctx context.Context, accountID string, batchID, after int64, limit int) (HistoryPage, error) {
	return ofHistory(ctx, m, accountID, func(ctx context.Context) (HistoryPage, error) {
		stored, more, err := m.DB.HistoryPage(ctx, accountID, batchID, after, limit)
		page := HistoryPage{Events: make([]HistoryEvent, len(stored))}
		for i, e := range stored {
			page.Events[i] = HistoryEvent{ID: e.ID, Event: e.Kind, TS: deliver.FormatTime(e.TS), Source: signal.HistorySource, Data: e.Data}
		}
		if more {
			page.NextAfter = &stored[len(stored)-1].ID
		}
		return page, err
	})
}

// HistoryChats returns the chats of a batch, the one with the newest message first. The
// errors are those of HistoryEvents.
func (m *Manager) HistoryChats(ctx context.Context, accountID string, batchID int64) ([]HistoryChat, error) {
	return ofHistory(ctx, m, accountID, func(ctx context.Context) ([]HistoryChat, error) {
		stored, err := m.DB.HistoryChats(ctx, accountID, batchID)
		list := make([]HistoryChat, len(stored))
		for i, c := range stored {
			list[i] = HistoryChat(c)
		}
		return list, err
	})
}

// AckHistory records that the receiver has stored the events of a batch up to an id, and
// deletes them. After the last one the batch is done, and what the library keeps of the
// archive is deleted too. It can be repeated. The errors are those of HistoryEvents, but
// for ErrBatchDone.
func (m *Manager) AckHistory(ctx context.Context, accountID string, batchID, through int64) (HistoryBatch, error) {
	return ofHistory(ctx, m, accountID, func(ctx context.Context) (HistoryBatch, error) {
		b, err := m.DB.AckHistory(ctx, accountID, batchID, through)
		if err == nil && b.Status == store.HistoryDone {
			m.Log.Info().Str("account", logid.Short(accountID)).Int64("batch", batchID).Msg("The history is done")
			m.sweepSoon()
		}
		return HistoryBatch(b), err
	})
}

func ofHistory[T any](ctx context.Context, m *Manager, accountID string, do func(ctx context.Context) (T, error)) (result T, err error) {
	end, err := m.beginSend()
	if err != nil {
		return result, err
	}
	defer end()
	if _, err := m.linked(accountID); err != nil {
		return result, err
	}
	limited, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	result, err = do(limited)
	for _, known := range []error{nil, ErrUnknownBatch, ErrBatchDone, ErrBatchExpired} {
		if errors.Is(err, known) {
			return result, err
		}
	}
	if ctx.Err() != nil {
		return result, ctx.Err() // the caller has gone
	}
	return result, fmt.Errorf("%w: %w", ErrStorage, err)
}
