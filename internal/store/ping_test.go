package store

import (
	"context"
	"testing"
	"time"
)

func TestPing(t *testing.T) {
	d := TestDB(t)
	if err := d.Ping(context.Background()); err != nil {
		t.Errorf("Ping = %v", err)
	}
	// Every connection is taken: the caller's time counts, not that of the others.
	d.db.RawDB.SetMaxOpenConns(1)
	conn, err := d.db.RawDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if d.Ping(ctx) == nil {
		t.Error("Ping has succeeded without a connection")
	}
	_ = conn.Close()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d.Ping(context.Background()) == nil {
		t.Error("Ping has succeeded on a closed database")
	}
}
