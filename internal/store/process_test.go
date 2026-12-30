package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

const holder = `SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted
	AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`

type lockResult struct {
	lock *ProcessLock
	err  error
}

// locking takes the lock in the background. waiting gets a value when it has to wait.
func locking(ctx context.Context, d *DB) (taken <-chan lockResult, waiting <-chan error) {
	result, wait := make(chan lockResult, 1), make(chan error, 10)
	go func() {
		l, err := d.LockProcess(ctx, func(err error) { wait <- err })
		result <- lockResult{l, err}
	}()
	return result, wait
}

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(20 * time.Second):
		t.Fatalf("waited in vain for %s", what)
		panic("unreachable")
	}
}

func TestOneProcess(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	first, err := d.LockProcess(ctx, func(error) { t.Error("the first waits") })
	must(t, err)
	taken, waiting := locking(ctx, d)
	if err := receive(t, waiting, "the second to wait"); err != nil {
		t.Errorf("waits because of %v", err)
	}
	select {
	case <-taken:
		t.Fatal("both have the lock")
	case <-first.Lost():
		t.Fatal("the first has lost it")
	case <-time.After(50 * time.Millisecond):
	}
	first.Release()
	second := receive(t, taken, "the lock")
	must(t, second.err)
	if len(waiting) != 0 {
		t.Error("told more than once that it waits")
	}
	second.lock.Release()
}

func TestWaitingForTheLockEndsWithTheContext(t *testing.T) {
	d := TestDB(t)
	first, err := d.LockProcess(context.Background(), nil)
	must(t, err)
	defer first.Release()
	ctx, cancel := context.WithCancel(context.Background())
	taken, waiting := locking(ctx, d)
	receive(t, waiting, "the second to wait")
	cancel()
	if r := receive(t, taken, "the end"); !errors.Is(r.err, context.Canceled) {
		t.Errorf("error = %v, want that of the context", r.err)
	}
}

func TestLostProcessLock(t *testing.T) {
	d := TestDB(t)
	l, err := d.LockProcess(context.Background(), nil)
	must(t, err)
	TestExec(t, d, `SELECT pg_terminate_backend(pid) FROM (`+holder+`) holders`)
	receive(t, l.Lost(), "the loss to be seen")
	l.Release()
}

func TestHealthyLockIsKept(t *testing.T) {
	d := TestDB(t)
	d.checkEvery = 5 * time.Millisecond
	l, err := d.LockProcess(context.Background(), nil)
	must(t, err)
	select {
	case <-l.Lost():
		t.Error("lost by asking for it")
	case <-time.After(200 * time.Millisecond):
	}
	if n := TestCount(t, d, `SELECT count(*) FROM (`+holder+`) holders`); n != 1 {
		t.Errorf("%d holders, want 1", n)
	}
	l.Release()
}

func TestCleanRelease(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	lock := func(want bool) *ProcessLock {
		t.Helper()
		l, err := d.LockProcess(ctx, nil)
		must(t, err)
		if l.Unclean != want {
			t.Errorf("unclean = %v, want %v", l.Unclean, want)
		}
		return l
	}
	lock(false).Release() // an empty database: nobody has used any keys
	must(t, d.Bind(ctx, Binding{AccountID: "a", ACI: uuid.New(), DeviceID: 2}))
	must(t, lock(true).ReleaseClean())
	l := lock(false)
	l.Release() // the mark of the one before does not count for this one
	l = lock(true)
	TestExec(t, d, `SELECT pg_terminate_backend(pid) FROM (`+holder+`) holders`)
	receive(t, l.Lost(), "the loss")
	if l.ReleaseClean() == nil {
		t.Error("a mark without the lock")
	}
	lock(true).Release()
}
