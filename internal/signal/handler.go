package signal

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// handlerDatabaseWithin is how long the handler waits for the database each time,
// besides what the Intake waits.
const handlerDatabaseWithin = 10 * time.Second

// Every event of the library is in one of these two lists, by the name %T gives it.
var (
	convertedEvents = map[string]bool{
		"*events.ChatEvent": true, "*events.DecryptionError": true, "*events.Receipt": true, "*events.ReadSelf": true,
		"*events.ACIFound": true, "*events.IdentityChange": true,
	}
	// ignoredEvents say nothing the receiver is told of. LoggedOut never gets here:
	// the client makes it a status.
	ignoredEvents = map[string]bool{
		"*events.QueueEmpty": true, "*events.PrimaryDeviceSeen": true, "*events.ContactList": true,
		"*events.ViewOnceOpen": true, "*events.ProfileKeyChanged": true, "*events.Call": true, "*events.DeleteForMe": true,
		"*events.MessageRequestResponse": true, "*events.LoggedOut": true,
	}
)

// Intake stores an event. Only a true answer means that it is stored.
type Intake interface {
	Accept(ctx context.Context, e store.Event) bool
}

// Poster sends an event at once, and forgets it if that fails.
type Poster interface {
	PostNow(ctx context.Context, e store.Event)
}

// Handler takes the events of all clients. Its Handle is what session.Deps wants.
type Handler struct {
	db     *store.DB
	intake Intake
	poster Poster
	ref    func(*signalpb.AttachmentPointer) string
	log    zerolog.Logger
	now    func() time.Time // replaced by tests

	// unknown counts the events of types that are in neither list.
	unknown atomic.Int64
}

// NewHandler returns a Handler. ref is the one of Convert.
func NewHandler(
	db *store.DB, intake Intake, poster Poster, ref func(*signalpb.AttachmentPointer) string, log zerolog.Logger,
) *Handler {
	return &Handler{db: db, intake: intake, poster: poster, ref: ref, log: log, now: time.Now}
}

// Handle stores an event of an account's client, and says whether Signal may be told
// that it has arrived. False ends the client, and the event comes again, without
// limit: so it is only for what may go better then. Whatever was stored already is
// not stored twice, because of its dedup key.
//
// A panic here ends the client too. The library sends QueueEmpty, IdentityChange,
// ProfileKeyChanged and the ContactList of a storage sync outside of any envelope,
// where nothing limits how often that happens: they are to stay simple.
func (h *Handler) Handle(ctx context.Context, accountID string, evt events.SignalEvent) bool {
	log := h.log.With().Str("account", logid.Short(accountID)).Logger()
	name := fmt.Sprintf("%T", evt)
	if ignoredEvents[name] {
		return true
	}
	if !convertedEvents[name] {
		log.Warn().Str("type", name).Int64("count", h.unknown.Add(1)).Msg("Event of an unknown type, going on without it")
		return true
	}
	list, err := h.convert(ctx, accountID, evt)
	chat, isChat := evt.(*events.ChatEvent)
	if isChat && chat != nil {
		if _, typing := chat.Event.(*signalpb.TypingMessage); typing {
			for _, e := range list {
				go h.poster.PostNow(ctx, e)
			}
			return true // it is worth nothing later
		}
	}
	if err != nil {
		if ctx.Err() == nil {
			log.Warn().Err(logid.Error(err)).Str("type", name).Msg("Event not handled")
		}
		return false
	}
	for _, e := range list {
		if !h.intake.Accept(ctx, e) {
			return false
		}
	}
	// After the outbox: see the lock order of store.DB.Rebind.
	if isChat && chat != nil {
		if err := h.note(ctx, accountID, chat, list); err != nil {
			if ctx.Err() == nil {
				log.Warn().Err(logid.Error(err)).Msg("State of a chat not stored")
			}
			return false
		}
	}
	return true
}

// convert is Convert, and adds what the database and the clock know.
func (h *Handler) convert(ctx context.Context, accountID string, evt events.SignalEvent) ([]store.Event, error) {
	ctx, cancel := context.WithTimeout(ctx, handlerDatabaseWithin)
	defer cancel()
	account, err := h.db.Self(ctx, accountID)
	if err != nil {
		return nil, err
	}
	self := Identity{ACI: account.ACI, PNI: account.PNI}
	list := Convert(self, evt, h.ref)
	if change, ok := evt.(*events.IdentityChange); ok && change != nil && !change.ServiceID.IsEmpty() {
		list = append(list, safetyNumberChanged(self, change.ServiceID, h.now()))
	}
	for i := range list {
		list[i].AccountID = accountID
		if list[i].TS.IsZero() {
			list[i].TS = h.now()
		}
		if err := h.completeAuthor(ctx, self, list[i].Data); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// completeAuthor adds the ids and the number the library has stored of the person an
// event is about, if it is about one.
func (h *Handler) completeAuthor(ctx context.Context, self Identity, data map[string]any) error {
	aciText, _ := data["author_aci"].(string)
	pniText, _ := data["author_pni"].(string)
	aci, pni := aciOf(aciText, nil), aciOf(pniText, nil)
	if aci == uuid.Nil && pni == uuid.Nil {
		return nil
	}
	person, err := h.db.Person(ctx, self.ACI, aci, pni)
	if err != nil {
		return err
	}
	if aci == uuid.Nil {
		data["author_aci"] = idText(person.ACI)
	}
	if pni == uuid.Nil {
		data["author_pni"] = idText(person.PNI)
	}
	data["author_number"] = person.Number
	return nil
}

// note records what the event tells of its chat. Only messages tell its expiration
// timer: clients leave it out of reactions and the like, which must not switch it
// off, and what an unsupported message is we do not know.
func (h *Handler) note(ctx context.Context, accountID string, e *events.ChatEvent, list []store.Event) error {
	chat := libraryChat(e.Info.ChatID)
	if chat == (Chat{}) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, handlerDatabaseWithin)
	defer cancel()
	for _, stored := range list {
		m, ok := e.Event.(*signalpb.DataMessage)
		if ok && stored.Kind == kindMessage && stored.Data["kind"] != "unsupported" {
			return h.db.Note(ctx, accountID, chat.String(), e.Info.GroupRevision, m.GetExpireTimer(), m.GetExpireTimerVersion())
		}
	}
	if chat.Group == "" {
		return nil
	}
	return h.db.NoteRevision(ctx, accountID, chat.String(), e.Info.GroupRevision)
}
