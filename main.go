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

// How long a stop takes at most. The README names the sum.
const (
	// requestsWithin: a request that takes longer goes on while the accounts stop.
	requestsWithin = 4 * time.Second
	// accountsWithin is enough for a logout that has begun, which takes a minute.
	accountsWithin = 65 * time.Second
)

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

// serve answers on ln until ctx ends, then lets the running requests finish.
func serve(ctx context.Context, ln net.Listener, handler http.Handler) error {
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(ln) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	stopping, cancel := context.WithTimeout(context.Background(), requestsWithin)
	defer cancel()
	return server.Shutdown(stopping)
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
	intake := deliver.NewIntake(db, sender.Wake, func(accountID string) { b.manager.Reconnect(accountID) }, log)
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
// that carries data, so Signal keeps them all.
func refuseData(_ context.Context, _ string, e events.SignalEvent) bool {
	switch e.(type) {
	case *events.QueueEmpty, *events.PrimaryDeviceSeen:
		return true
	}
	return false
}

// run works until ctx ends, and then stops everything in order.
func run(ctx context.Context, cfg config, log zerolog.Logger) error {
	db, err := store.Open(ctx, cfg.DatabaseURL)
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

	background, stop := context.WithCancel(ctx)
	defer stop()
	var working sync.WaitGroup
	working.Go(func() {
		if err := b.manager.RestoreAll(background); err != nil && background.Err() == nil {
			log.Error().Err(logid.Error(err)).Msg("Not all accounts are restored")
		}
	})
	working.Go(func() { b.manager.RunReaper(background) })

	served := serve(ctx, ln, routes())
	stop()
	log.Info().Msg("Stopping")
	stopping, cancel := context.WithTimeout(context.Background(), accountsWithin)
	defer cancel()
	if err := b.manager.Shutdown(stopping); err != nil {
		return errors.Join(served, err) // what still runs ends with the process
	}
	working.Wait()
	return served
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
