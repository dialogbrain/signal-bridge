// Command signal-bridge links Signal accounts and lets another program read and
// send their messages over HTTP.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

type config struct {
	DatabaseURL string
	Token       string
	Listen      string
	// DeviceName is what the phone's list of linked devices shows.
	DeviceName string
}

func loadConfig(getenv func(string) string) (config, error) {
	cfg := config{
		DatabaseURL: getenv("DATABASE_URL"),
		Token:       getenv("BRIDGE_TOKEN"),
		Listen:      getenv("LISTEN"),
		DeviceName:  getenv("DEVICE_NAME"),
	}
	if cfg.DatabaseURL == "" {
		return cfg, errors.New("DATABASE_URL is not set")
	}
	if cfg.Token == "" {
		return cfg, errors.New("BRIDGE_TOKEN is not set")
	}
	if cfg.Listen == "" {
		cfg.Listen = ":8096"
	}
	if cfg.DeviceName == "" {
		cfg.DeviceName = "signal-bridge"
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
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}

func run(ctx context.Context, log zerolog.Logger) error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	db, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	log.Info().Str("address", ln.Addr().String()).Msg("Listening")
	return serve(ctx, ln, routes())
}

func main() {
	log := zerolog.New(os.Stderr).Level(zerolog.InfoLevel).With().Timestamp().Logger()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, log); err != nil {
		log.Fatal().Err(err).Msg("Stopped")
	}
}
