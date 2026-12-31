// Command signal-bridge links Signal accounts and lets another program read and
// send their messages over HTTP.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	ossignal "os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/api"
	"github.com/dialogbrain/signal-bridge/internal/control"
	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/source"
	"github.com/dialogbrain/signal-bridge/internal/spool"
	"github.com/dialogbrain/signal-bridge/internal/store"
	"github.com/dialogbrain/signal-bridge/internal/version"
)

// How long a stop takes at most, with store.CloseWithin and store.ReleaseWithin.
// The README names the sum.
const (
	// accountsWithin is enough for a logout that has begun, which takes a minute.
	accountsWithin = 65 * time.Second
	// requestsWithin is for the requests that are left when the accounts have stopped.
	requestsWithin = time.Second

	// lossWithin replaces accountsWithin when the process lock is lost: then another
	// process can have it. Whatever still runs after that is ended with the process.
	lossWithin = 25 * time.Second
	// takeOverAfter is how long a process that gets the lock waits before it touches
	// any keys, unless the one before has left the mark of a clean release. By then
	// the other has ended, even if it had only just lost the lock:
	//
	//	10 s to notice (store.NoticeWithin)
	//	25 s to stop (lossWithin)
	//	 2 s to close the database (store.CloseWithin)
	//
	// are 37 s. TestTimes ties these together.
	takeOverAfter = 40 * time.Second
)

var errLockLost = errors.New("the process lock is lost, another process may be working on the database")

type config struct {
	DatabaseURL string
	// DatabaseConnections is the most connections that are opened to it, 0 for the default.
	DatabaseConnections int
	Token               string
	// EventsURL gets the events, with EventsSecret in a header.
	EventsURL    string
	EventsSecret string
	// ControlURL is asked which accounts still exist, with ControlToken.
	ControlURL   string
	ControlToken string
	Listen       string
	// DeviceName is what the phone's list of linked devices shows.
	DeviceName string

	// MediaRefKey is that of signal.MediaRefs.
	MediaRefKey string
	// MediaSpoolDir is for files on their way, "" for the system's directory for that.
	MediaSpoolDir string
	// MediaSourceHosts are those files to be sent can be fetched from: see source.New.
	MediaSourceHosts string
	// The largest file that is received and sent, in bytes.
	MaxInboundMedia, MaxOutboundMedia int64
}

// defaultMaxMedia is what Signal's own apps send at most.
const defaultMaxMedia = 100 << 20

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		Listen:     cmp.Or(getenv("LISTEN"), ":8096"),
		DeviceName: cmp.Or(getenv("DEVICE_NAME"), "signal-bridge"),

		MediaSpoolDir:    getenv("MEDIA_SPOOL_DIR"),
		MediaSourceHosts: getenv("MEDIA_SOURCE_HOSTS"),
		MaxInboundMedia:  defaultMaxMedia,
		MaxOutboundMedia: defaultMaxMedia,
	}
	for name, value := range map[string]*string{
		"DATABASE_URL":  &cfg.DatabaseURL,
		"BRIDGE_TOKEN":  &cfg.Token,
		"EVENTS_URL":    &cfg.EventsURL,
		"EVENTS_SECRET": &cfg.EventsSecret,
		"CONTROL_URL":   &cfg.ControlURL,
		"CONTROL_TOKEN": &cfg.ControlToken,
		"MEDIA_REF_KEY": &cfg.MediaRefKey,
	} {
		if *value = getenv(name); *value == "" {
			return cfg, errors.New(name + " is not set")
		}
	}
	for name, value := range map[string]*int64{
		"MAX_INBOUND_MEDIA_BYTES": &cfg.MaxInboundMedia, "MAX_OUTBOUND_MEDIA_BYTES": &cfg.MaxOutboundMedia,
	} {
		text := getenv(name)
		if text == "" {
			continue
		}
		// Signal has 32 bits for the size of a file.
		n, err := strconv.ParseUint(text, 10, 32)
		if err != nil || n == 0 {
			return cfg, errors.New(name + " is not a number of bytes from 1 to 4294967295")
		}
		*value = int64(n)
	}
	if text := getenv("DATABASE_MAX_CONNECTIONS"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < store.MinConnections || n > 1000 {
			return cfg, fmt.Errorf("DATABASE_MAX_CONNECTIONS is not a number from %d to 1000", store.MinConnections)
		}
		cfg.DatabaseConnections = n
	}
	return cfg, nil
}

// bridge is everything that works in the background.
type bridge struct {
	db      *store.DB
	pairer  *signal.Pairer
	manager *session.Manager
	// alone: no process before this one can still be using the keys. Set by work.
	alone bool
	// locked: this process has got the process lock.
	locked atomic.Bool
	// lockLost is closed when the process lock is lost.
	lockLost chan struct{}
}

// Health says how the process is, without a word about any account.
func (b *bridge) Health(ctx context.Context) api.ProcessHealth {
	h := api.ProcessHealth{Database: b.db.Ping(ctx) == nil, ProcessLock: api.LockWaiting, Restored: b.manager.Restored()}
	if b.locked.Load() {
		h.ProcessLock = api.LockHeld
	}
	select {
	case <-b.lockLost:
		h.ProcessLock = api.LockLost
	default:
	}
	return h
}

// media is what files pass through on their way in and out.
type media struct {
	refs    *signal.MediaRefs
	spool   *spool.Dir
	sources *source.Sources
}

func newMedia(cfg config) (m media, err error) {
	if m.refs, err = signal.NewMediaRefs(cfg.MediaRefKey); err != nil {
		return m, fmt.Errorf("MEDIA_REF_KEY: %w", err)
	}
	if m.spool, err = spool.Open(cfg.MediaSpoolDir); err != nil {
		return m, fmt.Errorf("MEDIA_SPOOL_DIR: %w", err)
	}
	if m.sources, err = source.New(cfg.MediaSourceHosts, cfg.MaxOutboundMedia); err != nil {
		return m, fmt.Errorf("MEDIA_SOURCE_HOSTS: %w", err)
	}
	return m, nil
}

func newBridge(db *store.DB, cfg config, files media, log zerolog.Logger) *bridge {
	b := &bridge{db: db, lockLost: make(chan struct{})}
	server := control.New(cfg.ControlURL, cfg.ControlToken)
	sender := deliver.New(db, server, cfg.EventsURL, cfg.EventsSecret, log)
	intake := deliver.NewIntake(db, sender.Wake, log)
	lost := func(ctx context.Context, accountID string, e signal.LostEnvelope) bool {
		// Not through the intake, which tries for a minute.
		event := e.Event()
		event.AccountID = accountID
		if _, err := db.Append(ctx, event); err != nil {
			log.Warn().Err(logid.Error(err)).Str("account", logid.Short(accountID)).Msg("The loss of an envelope is not recorded")
			return false
		}
		sender.Wake(accountID)
		return true
	}
	b.manager = session.New(session.Deps{
		DB:              db,
		Sender:          sender,
		Intake:          intake,
		Control:         server,
		Factory:         signal.NewFactory(db, files.spool, lost, log),
		Handle:          signal.NewHandler(db, intake, sender, files.refs.Ref, log).Handle,
		PairState:       func(accountID string) signal.PairState { return b.pairer.State(accountID) },
		CleanIncomplete: func(ctx context.Context) error { return b.pairer.CleanIncomplete(ctx) },
		CancelPairing:   func(accountID string) { b.pairer.Cancel(accountID) },
		StopPairings:    func(ctx context.Context) error { return b.pairer.Shutdown(ctx) },
		Unlink:          signal.Unlink,
		Media:           signal.NewMedia(files.refs, files.spool, cfg.MaxInboundMedia),
		Sources:         files.sources,
		Spool:           files.spool,
		HistoryRef:      files.refs.HistoryRef,
		Log:             log,
	})
	b.pairer = signal.NewPairer(db, server, b.manager, cfg.DeviceName, b.manager.PairingEnded, log)
	return b
}

// newServer limits how long a request may take to arrive. A route that takes in more
// than a small body can lift that with http.ResponseController.SetReadDeadline.
func newServer(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second}
}

// run works until asked ends, and then stops everything in order. It also ends, with
// an error, when it can no longer be sure to be the only process on the database.
// takeOver is how long it waits when the one before it has not ended in order.
func run(asked context.Context, cfg config, takeOver time.Duration, log zerolog.Logger) error {
	files, err := newMedia(cfg)
	if err != nil {
		return err
	}
	db, err := store.OpenWith(asked, cfg.DatabaseURL, cmp.Or(cfg.DatabaseConnections, store.DefaultConnections))
	if err != nil {
		return err
	}
	defer db.Close()
	b := newBridge(db, cfg, files, log)
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Info().Str("address", ln.Addr().String()).Msg("Listening")
	ctx, end := context.WithCancelCause(asked)
	defer end(nil)
	server := newServer(api.New(api.Deps{
		Token: cfg.Token, Pairings: b.pairer, Accounts: b.manager, Lookups: b.manager, Sends: b.manager, Media: b.manager,
		History: b.manager, Process: b, Metrics: b.manager, LibraryVersion: version.Library(), Log: log,
	}))
	go func() { end(fmt.Errorf("serve: %w", server.Serve(ln))) }()

	var lock *store.ProcessLock // set when working has ended
	var working sync.WaitGroup
	over := make(chan struct{})
	defer close(over)
	watch := func(lock *store.ProcessLock) {
		select {
		case <-lock.Lost():
			close(b.lockLost)
			end(errLockLost)
		case <-over:
		}
	}
	working.Go(func() { lock = b.work(ctx, watch, db, takeOver, log) })

	<-ctx.Done()
	failed := context.Cause(ctx)
	if failed == context.Cause(asked) {
		failed = nil
	}
	log.Info().Msg("Stopping")
	_ = ln.Close()
	stopping, cancel := stopLimit(b.lockLost, b.pairer.CancelAll, accountsWithin, lossWithin)
	defer cancel()
	err = b.manager.Shutdown(stopping)
	if err == nil {
		err = wait(stopping, &working)
	}
	if err != nil {
		// What still runs ends with the process, and the lock only then.
		return errors.Join(failed, err)
	}
	endRequests(server, requestsWithin)
	if lock != nil {
		b.release(lock, log)
	}
	return failed
}

// stopLimit limits a stop to normal, or to loss from the moment the process lock is
// lost, which can also be while everything is stopping already.
func stopLimit(lost <-chan struct{}, onLoss func(), normal, loss time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), normal)
	go func() {
		select {
		case <-lost:
		case <-ctx.Done():
			return
		}
		onLoss()
		select {
		case <-time.After(loss):
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func wait(ctx context.Context, working *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		working.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("end the work on the accounts: %w", ctx.Err())
	}
}

// release gives the lock up once everything has stopped.
func (b *bridge) release(lock *store.ProcessLock, log zerolog.Logger) {
	if !b.alone {
		lock.Release() // the one before may still run, for all we know
		return
	}
	if err := lock.ReleaseClean(); err != nil {
		log.Warn().Err(logid.Error(err)).Msg("The next process has to wait before it starts")
	}
}

// work waits until this is the only process on the database, and then takes care
// of the accounts until ctx ends, which watch sees to when the lock is lost. It
// returns the lock, nil if it never had it.
func (b *bridge) work(
	ctx context.Context, watch func(*store.ProcessLock), db *store.DB, takeOver time.Duration, log zerolog.Logger,
) *store.ProcessLock {
	lock, err := db.LockProcess(ctx, func(err error) {
		if err != nil {
			log.Warn().Err(logid.Error(err)).Msg("The process lock cannot be asked for, trying on")
			return
		}
		log.Info().Msg("Another process works on the database, waiting until it has ended")
	})
	if err != nil {
		return nil // ctx has ended
	}
	b.locked.Store(true)
	go watch(lock) // which ends ctx when it is lost
	if lock.Unclean {
		log.Warn().Msg("The process before has not ended in order and may still be stopping, waiting for that")
		select {
		case <-time.After(takeOver):
		case <-ctx.Done():
			return lock
		}
	}
	b.alone = true
	log.Info().Msg("Started")
	var working sync.WaitGroup
	defer working.Wait()
	working.Go(func() {
		if err := b.manager.RestoreAll(ctx); err != nil && ctx.Err() == nil {
			log.Error().Err(logid.Error(err)).Msg("Not all accounts are restored")
		}
	})
	working.Go(func() { b.manager.RunReaper(ctx) })
	<-ctx.Done()
	return lock
}

// endRequests lets the running requests finish, and then cuts them.
func endRequests(server *http.Server, within time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	if server.Shutdown(ctx) != nil {
		_ = server.Close()
	}
}

func main() {
	log := zerolog.New(os.Stderr).Level(zerolog.InfoLevel).With().Timestamp().Logger()
	ctx, stop := ossignal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := loadConfig(os.Getenv)
	if err == nil {
		err = run(ctx, cfg, takeOverAfter, log)
	}
	if err != nil {
		log.Fatal().Err(logid.Error(err)).Msg("Stopped")
	}
}
