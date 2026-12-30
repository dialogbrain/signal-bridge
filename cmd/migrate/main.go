// Command migrate creates the bridge's schema and tables in the database named
// by DATABASE_URL, or brings them up to date. It may be run any number of times.
package main

import (
	"context"
	"errors"
	"os"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

func run(ctx context.Context) error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is not set")
	}
	db, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	return db.Migrate(ctx)
}

func main() {
	log := zerolog.New(os.Stderr).With().Timestamp().Logger()
	if err := run(context.Background()); err != nil {
		log.Fatal().Err(err).Msg("Migration failed")
	}
	log.Info().Msg("Database is up to date")
}
