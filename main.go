// Command signal-bridge links Signal accounts and lets another program read and
// send their messages over HTTP.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	ossignal "os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"

	"github.com/dialogbrain/signal-bridge/internal/control"
	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// How long a stop takes at most, with store.CloseWithin and store.ReleaseWithin.
// The README names the sum.
const (
	// accountsWithin is enough for a logout that has begun, which takes a minute.
	accountsWithin = 65 * time.Second
	// requestsWithin is for the requests that are left when the accounts have stopped.
	requestsWithin = time.Second
)

var errLockLost = errors.New("the process lock is lost, another process may be working on the database")

type config struct {
	DatabaseURL string
	Token       string
	// EventsURL gets the events, with EventsSecret in a header.
	EventsURL    string
	EventsSecret string
	// ControlURL is asked which accounts still exist, with ControlToken.
	ControlURL   string
	ControlToken string
	Listen       string
	// DeviceName is what the phone's list of linked devices shows.
	DeviceName string
}

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		Listen:     cmp.Or(getenv("LISTEN"), ":8096"),
		DeviceName: cmp.Or(getenv("DEVICE_NAME"), "signal-bridge"),
	}
	for name, value := range map[string]*string{
		"DATABASE_URL":  &cfg.DatabaseURL,
		"BRIDGE_TOKEN":  &cfg.Token,
		"EVENTS_URL":    &cfg.EventsURL,
		"EVENTS_SECRET": &cfg.EventsSecret,
		"CONTROL_URL":   &cfg.ControlURL,
		"CONTROL_TOKEN": &cfg.ControlToken,
	} {
		if *value = getenv(name); *value == "" {
			return cfg, errors.New(name + " is not set")
		}
	}
	return cfg, nil
}

func routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	return mux
}

// bridge is everything that works in the background.
type bridge struct {
	pairer  *signal.Pairer
	manager *session.Manager
}

func newBridge(db *store.DB, cfg config, log zerolog.Logger) *bridge {
	b := &bridge{}
	server := control.New(cfg.ControlURL, cfg.ControlToken)
	sender := deliver.New(db, server, cfg.EventsURL, cfg.EventsSecret, log)
	intake := deliver.NewIntake(db, sender.Wake, log)
	b.manager = session.New(session.Deps{
		DB:              db,
		Sender:          sender,
		Intake:          intake,
		Control:         server,
		Factory:         signal.NewFactory(db, log),
		Handle:          refuseData,
		PairState:       func(accountID string) signal.PairState { return b.pairer.State(accountID) },
		CleanIncomplete: func(ctx context.Context) error { return b.pairer.CleanIncomplete(ctx) },
		Unlink:          signal.Unlink,
		Log:             log,
	})
	b.pairer = signal.NewPairer(db, server, b.manager, cfg.DeviceName, b.manager.PairingEnded, log)
	return b
}

// refuseData stands in until events are converted and stored: it confirms none
// that carries data, so Signal keeps them all. Each of them ends its client, which
// is connected again after ever longer pauses.
func refuseData(_ context.Context, _ string, e events.SignalEvent) bool {
	switch e.(type) {
	case *events.QueueEmpty, *events.PrimaryDeviceSeen:
		return true
	}
	return false
}

// run works until asked ends, and then stops everything in order. It also ends, with
// an error, when it can no longer be sure to be the only process on the database.
func run(asked context.Context, cfg config, log zerolog.Logger) error {
	db, err := store.Open(asked, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	b := newBridge(db, cfg, log)
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Info().Str("address", ln.Addr().String()).Msg("Listening")
	ctx, end := context.WithCancelCause(asked)
	defer end(nil)
	server := &http.Server{Handler: routes(), ReadHeaderTimeout: 10 * time.Second}
	go func() { end(fmt.Errorf("serve: %w", server.Serve(ln))) }()

	var lock *store.ProcessLock // set when working has ended
	var working sync.WaitGroup
	working.Go(func() { lock = b.work(ctx, end, db, log) })

	<-ctx.Done()
	failed := context.Cause(ctx)
	if failed == context.Cause(asked) {
		failed = nil
	}
	log.Info().Msg("Stopping")
	_ = ln.Close()
	stopping, cancel := context.WithTimeout(context.Background(), accountsWithin)
	defer cancel()
	if err := b.manager.Shutdown(stopping); err != nil {
		// What still runs ends with the process, and the lock only then.
		return errors.Join(failed, err)
	}
	working.Wait()
	endRequests(server, requestsWithin)
	if lock != nil {
		lock.Release()
	}
	return failed
}

// work waits until this is the only process on the database, and then takes care
// of the accounts until ctx ends. It returns the lock, nil if it never had it.
func (b *bridge) work(ctx context.Context, end context.CancelCauseFunc, db *store.DB, log zerolog.Logger) *store.ProcessLock {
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
	log.Info().Msg("Started")
	var working sync.WaitGroup
	defer working.Wait()
	working.Go(func() {
		if err := b.manager.RestoreAll(ctx); err != nil && ctx.Err() == nil {
			log.Error().Err(logid.Error(err)).Msg("Not all accounts are restored")
		}
	})
	working.Go(func() { b.manager.RunReaper(ctx) })
	select {
	case <-lock.Lost():
		end(errLockLost)
	case <-ctx.Done():
	}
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
		err = run(ctx, cfg, log)
	}
	if err != nil {
		log.Fatal().Err(logid.Error(err)).Msg("Stopped")
	}
}
