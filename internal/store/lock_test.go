package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

// waitForLockWaiter returns once some session of the test database waits for a
// lock of this type: "advisory" (LockACI, Append), "relation" (a table) or
// "transactionid" (a row another transaction has written).
func waitForLockWaiter(t *testing.T, d *DB, lockType string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting bool
		err := d.db.QueryRow(context.Background(), `
			SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			  WHERE NOT l.granted AND l.locktype = $1 AND a.datname = current_database())`,
			lockType).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("nothing waits for a %s lock", lockType)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// mustLock takes the lock within a few seconds.
func mustLock(t *testing.T, d *DB, aci uuid.UUID) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	unlock, err := d.LockACI(ctx, aci)
	if err != nil {
		t.Fatalf("LockACI: %v", err)
	}
	return unlock
}

func TestLockACISerialises(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	unlock := mustLock(t, d, aci)

	second := make(chan error, 1)
	go func() {
		unlock, err := d.LockACI(context.Background(), aci)
		if err == nil {
			unlock()
		}
		second <- err
	}()
	waitForLockWaiter(t, d, "advisory")
	select {
	case err := <-second:
		t.Fatalf("second LockACI returned while the first holds the lock: %v", err)
	default:
	}

	unlock()
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second LockACI: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("second LockACI did not return after unlock")
	}
}

func TestLockACIOfAnotherACIDoesNotWait(t *testing.T) {
	d := TestDB(t)
	defer mustLock(t, d, uuid.New())()
	mustLock(t, d, uuid.New())()
}

func TestLockACIStopsWaitingWithItsContext(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	unlock := mustLock(t, d, aci)

	ctx, cancel := context.WithCancel(context.Background())
	waited := make(chan error, 1)
	go func() {
		_, err := d.LockACI(ctx, aci)
		waited <- err
	}()
	waitForLockWaiter(t, d, "advisory")
	cancel()
	select {
	case err := <-waited:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("LockACI = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("LockACI still waits after its context was cancelled")
	}

	// The waiter that gave up must not get, and keep, the lock later.
	unlock()
	mustLock(t, d, aci)()
}

func TestUnlockAfterCancelAndTwice(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	ctx, cancel := context.WithCancel(context.Background())
	unlock, err := d.LockACI(ctx, aci)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	unlock()

	next := mustLock(t, d, aci)
	defer next()
	unlock() // again: must not release the next holder's lock
	short, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	if _, err := d.LockACI(short, aci); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("LockACI = %v, want context.DeadlineExceeded: the lock is held", err)
	}
}

func TestLockReleasedWhenItsConnectionDies(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	unlock := mustLock(t, d, aci)

	got := queryStrings(t, d, `
		SELECT pg_terminate_backend(pid, 5000)::text FROM pg_locks
		 WHERE locktype = 'advisory' AND granted
		   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`)
	if len(got) != 1 || got[0] != "true" {
		t.Fatalf("terminate the holder = %v", got)
	}
	mustLock(t, d, aci)()
	unlock() // on a dead connection: must neither panic nor hang
	mustLock(t, d, aci)()
}

// Locks are held for minutes; they must not use up the queries' connections.
func TestLocksHaveTheirOwnPool(t *testing.T) {
	d := TestDB(t)
	if got := d.db.RawDB.Stats().MaxOpenConnections; got != 30 {
		t.Errorf("main pool max = %d, want 30", got)
	}
	for range 20 {
		defer mustLock(t, d, uuid.New())()
	}
	short, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	if _, err := d.LockACI(short, uuid.New()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("21st LockACI = %v, want context.DeadlineExceeded", err)
	}
	if inUse := d.db.RawDB.Stats().InUse; inUse != 0 {
		t.Errorf("locks use %d connections of the main pool", inUse)
	}
}
