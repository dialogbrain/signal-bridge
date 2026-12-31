package signal

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"go.mau.fi/util/ptr"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// maxImports is how many archives are fetched and stored at once, for all clients. Each
// takes two of their database connections for as long as that lasts.
const maxImports = 2

// importWithin is how long the fetching and storing of an archive may take. How large it may be
// is in signalmeow.DefaultTransferLimits.
const importWithin = 2 * time.Hour

// lastAsk is for how long there has to be a connection, once the time of the phone is over,
// to say that Signal has nothing. It answers at once when it has.
const lastAsk = time.Minute

var (
	errNoUpload        = errors.New("the user has chosen to send no history")
	errTransferRefused = errors.New("the phone has not sent the history")

	// archiveAnswer is the whole text of the library's error for an answer of Signal that
	// is none about the archive. It has no type.
	archiveAnswer = regexp.MustCompile(`^unexpected status code (\d{3})$`)
)

func (c *libClient) WaitHistory(ctx context.Context, within time.Duration, answered func(ctx context.Context) error) error {
	_, err := call(ctx, c, func(ctx context.Context) (struct{}, error) {
		archive, err := c.awaitArchive(ctx, within)
		if err != nil {
			err = requestError(err)
		} else {
			err = transferError(archive.Error)
		}
		if err == nil {
			err = c.importInTurn(ctx, archive, answered)
		}
		switch {
		case err == nil:
		case c.life.Err() != nil: // which can also be why it has failed
			err = fmt.Errorf("%w: %v", ErrCutOff, err)
		case errors.Is(err, signalmeow.ErrNoEphemeralBackupKey):
			err = ErrNoHistory
		case errors.Is(err, errNoUpload):
			if err = c.forgetHistory(ctx); err == nil {
				err = ErrNoHistory
			}
		}
		return struct{}{}, err
	})
	return err
}

// awaitArchive waits for the phone's answer. Without a connection the library keeps the
// request, so the time that passes then says nothing.
func (c *libClient) awaitArchive(ctx context.Context, within time.Duration) (*signalmeow.TransferArchiveMetadata, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		archive *signalmeow.TransferArchiveMetadata
		err     error
	}
	answer := make(chan outcome, 1)
	go func() {
		var o outcome
		defer func() { answer <- o }()
		defer recovered(&o.err)
		o.archive, o.err = c.lib.WaitForTransfer(ctx)
	}()
	var hourOver <-chan time.Time
	if within > 0 {
		hourOver = c.after(within)
	}
	for {
		connected, changed := c.live.state()
		var lastOver <-chan time.Time
		if hourOver == nil && connected {
			lastOver = c.after(lastAsk)
		}
		select {
		case o := <-answer:
			return o.archive, o.err
		case <-hourOver:
			hourOver = nil
		case <-lastOver:
			select {
			case o := <-answer: // just in time
				return o.archive, o.err
			default:
				return nil, ErrNoArchive
			}
		case <-changed: // the last minute begins anew
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// liveness tells whether there is a connection, and when that changes. The zero value has
// none.
type liveness struct {
	mu        sync.Mutex
	connected bool
	changed   chan struct{} // closed at the next change
}

func (l *liveness) set(connected bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.connected == connected {
		return
	}
	l.connected = connected
	if l.changed != nil {
		close(l.changed)
		l.changed = nil
	}
}

func (l *liveness) state() (connected bool, changed <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.changed == nil {
		l.changed = make(chan struct{})
	}
	return l.connected, l.changed
}

// importInTurn is importHistory once there are not too many others. answered is called only then,
// because it counts a try.
func (c *libClient) importInTurn(
	ctx context.Context, archive *signalmeow.TransferArchiveMetadata, answered func(ctx context.Context) error,
) error {
	select {
	case c.imports <- struct{}{}:
		defer func() { <-c.imports }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := answered(ctx); err != nil {
		return err
	}
	return c.importHistory(ctx, archive)
}

// importHistory has the library fetch the archive and store it, beside the connected
// client and not on its Device: the library holds a lock of the Device for the whole
// import, without which it neither sends a message nor takes one from somebody it has not
// looked up yet. The other Device is made of the same rows and has no connection. What
// the two could get into each other's way with is in store.HistoryImport and deviceStore.
func (c *libClient) importHistory(ctx context.Context, archive *signalmeow.TransferArchiveMetadata) error {
	keys, err := c.openImport(ctx)
	if err != nil {
		return err
	}
	defer c.closeImport(keys)
	importing, cancel := context.WithTimeout(ctx, importWithin)
	defer cancel()
	keys.ImportHistory(importing, func() { c.keyUsed.Store(true) })
	if c.onImport != nil {
		c.onImport(keys)
	}
	lib := signalmeow.NewClient(keys.Device, c.log, func(events.SignalEvent) bool { return true })
	lib.TempFile, lib.TransferLimits = c.spool.File, c.archiveLimits
	fetch := &transfer{left: c.archiveLimits.File, stall: c.archiveStalls, timer: time.AfterFunc(c.archiveStalls, cancel)}
	defer fetch.timer.Stop()
	err = func() (err error) {
		defer recovered(&err)
		return lib.FetchAndProcessTransfer(context.WithValue(importing, transferKey{}, fetch), archive)
	}()
	// After a panic a transaction may still be open, which only the end of its context ends.
	cancel()
	if err != nil && c.keyUsed.Load() {
		// It has failed at the very end.
		failed, undoErr := keys.UndoForgetHistoryKey(ctx)
		if failed || undoErr != nil {
			c.keyUsed.Store(false)
		} else {
			err = nil
		}
	}
	switch {
	case err == nil:
		c.keys.Device.EphemeralBackupKey = nil
		return nil
	case ctx.Err() != nil || keys.Failed():
		return err // which says nothing of the archive
	case errors.Is(err, signalmeow.ErrTransferTooLarge), errors.Is(err, ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrHistoryTooLarge, err)
	}
	return fmt.Errorf("%w: %w", ErrHistoryFailed, err)
}

// openImport opens the keys for an import. A stop closes them.
func (c *libClient) openImport(ctx context.Context) (*store.DeviceKeys, error) {
	keys, err := c.db.OpenDevice(ctx, c.aci)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		go keys.Close()
		return nil, ErrStopped
	}
	c.importKeys = keys
	return keys, nil
}

func (c *libClient) closeImport(keys *store.DeviceKeys) {
	keys.Close()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.importKeys = nil
}

func (c *libClient) GiveUpHistory(ctx context.Context) error {
	_, err := call(ctx, c, func(ctx context.Context) (struct{}, error) { return struct{}{}, c.forgetHistory(ctx) })
	return err
}

// forgetHistory removes the one-time key, without which there is nothing to wait for.
func (c *libClient) forgetHistory(ctx context.Context) error {
	c.keyUsed.Store(true)
	if err := c.keys.ForgetHistoryKey(ctx); err != nil {
		c.keyUsed.Store(false)
		return err
	}
	c.keys.Device.EphemeralBackupKey = nil
	return nil
}

// deviceStore keeps the one-time key from coming back: the library stores the whole
// device whenever something of it changes, from a copy that may be older than the end of an
// import. The key is removed in the library's transaction, if there is one.
type deviceStore struct {
	signalstore.DeviceStore
	c *libClient
}

func (s deviceStore) PutDevice(ctx context.Context, device *signalstore.DeviceData) error {
	if err := s.DeviceStore.PutDevice(ctx, device); err != nil || !s.c.keyUsed.Load() {
		return err
	}
	return s.c.keys.ForgetHistoryKey(ctx)
}

// requestError marks a refusal of the request for the archive that may last. If the library
// words its error in another way one day, nothing is marked, and it is asked for ever.
func requestError(err error) error {
	answer := archiveAnswer.FindStringSubmatch(err.Error())
	if answer == nil || answer[1][0] != '4' || answer[1] == "429" {
		return err
	}
	return fmt.Errorf("%w: %w", ErrHistoryRefused, err)
}

// transferError is what the phone's answer means when it has sent no history.
func transferError(answer string) error {
	switch answer {
	case "":
		return nil
	case signalmeow.TransferErrorContinueWithoutUpload:
		return errNoUpload
	}
	return fmt.Errorf("%w: %w", ErrHistoryFailed, errTransferRefused)
}

// LearnContacts goes through the stores of the connected client, one person at a time: so
// it waits for nothing long, nobody waits long for it, and the client's own memory of who
// is blocked stays true.
func (c *libClient) LearnContacts(ctx context.Context, list []*backuppb.Recipient) error {
	_, err := call(ctx, c, func(ctx context.Context) (struct{}, error) {
		for _, r := range list {
			err := c.learn(ctx, r)
			if errors.Is(err, store.ErrBadValue) {
				c.ownLog.Warn().Err(logid.Error(err)).Msg("Somebody in the archive cannot be stored, going on without")
			} else if err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

func (c *libClient) learn(ctx context.Context, r *backuppb.Recipient) error {
	if m := groupOfArchive(r.GetGroup()); m.Group != "" {
		key := r.GetGroup().GetMasterKey()
		return c.keys.Device.GroupStore.StoreMasterKey(ctx, m.Group, types.SerializedGroupMasterKey(base64.StdEncoding.EncodeToString(key)))
	}
	contact := r.GetContact()
	aci, pni := aciOf("", contact.GetAci()), aciOf("", contact.GetPni())
	if aci == uuid.Nil && pni == uuid.Nil || aci == c.aci {
		return nil
	}
	_, err := c.keys.Device.RecipientStore.LoadAndUpdateRecipient(ctx, aci, pni, func(known *types.Recipient) (bool, error) {
		return complete(known, contact), nil
	})
	return err
}

// complete adds to what is known of somebody what an archive has. What is known already is
// newer, so none of it is changed. Whether they are blocked is taken only for somebody
// nothing is known of.
func complete(known *types.Recipient, from *backuppb.Contact) (changed bool) {
	stranger := known.E164 == "" && known.ContactName == "" && known.Nickname == "" && known.Profile.Name == "" &&
		known.Profile.Key.IsEmpty() && known.Whitelisted == nil
	if stranger && from.GetBlocked() && !known.Blocked {
		known.Blocked, changed = true, true
	}
	if known.E164 == "" && from.GetE164() != 0 {
		known.E164, changed = fmt.Sprintf("+%d", from.GetE164()), true
	}
	if key := from.GetProfileKey(); known.Profile.Key.IsEmpty() && len(key) == libsignalgo.ProfileKeyLength {
		known.Profile.Key, changed = libsignalgo.ProfileKey(key), true
	}
	name := strings.TrimSpace(from.GetProfileGivenName() + " " + from.GetProfileFamilyName())
	if name = strings.ReplaceAll(name, "\x00", "\ufffd"); known.Profile.Name == "" && name != "" {
		known.Profile.Name, changed = name, true
	}
	if known.Whitelisted == nil && from.GetProfileSharing() {
		known.Whitelisted, changed = ptr.Ptr(true), true
	}
	return changed
}
