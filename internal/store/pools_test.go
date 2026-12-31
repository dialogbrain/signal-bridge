package store

import (
	"context"
	"slices"
	"testing"
)

func TestDivide(t *testing.T) {
	for connections, want := range map[int]poolSizes{
		DefaultConnections: {queries: 30, locks: 20, clients: 20},
		40:                 {queries: 16, locks: 10, clients: 10},
		MinConnections:     {queries: 10, locks: 5, clients: 5},
	} {
		got, err := divide(connections)
		if err != nil || got != want {
			t.Errorf("divide(%d) = %+v, %v, want %+v", connections, got, err, want)
		}
		if sum := got.queries + got.locks + got.clients + maxHistoryConns + 1; sum != connections {
			t.Errorf("divide(%d) opens %d", connections, sum)
		}
	}
	if _, err := divide(MinConnections - 1); err == nil {
		t.Error("too few connections were taken")
	}
}

func TestOpenWithFewConnections(t *testing.T) {
	_, dsn := TestDBAddress(t)
	d, err := OpenWith(context.Background(), dsn, MinConnections)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	got := []int{d.db.RawDB.Stats().MaxOpenConnections, d.locks.Stats().MaxOpenConnections,
		int(d.clients.Config().MaxConns), d.history.db.RawDB.Stats().MaxOpenConnections}
	if want := []int{10, 5, 5, maxHistoryConns}; !slices.Equal(got, want) {
		t.Errorf("the pools have %v connections, want %v", got, want)
	}
}
