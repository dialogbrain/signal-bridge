package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	lockTryEvery    = time.Second
	lockCheckEvery  = 5 * time.Second
	lockCheckWithin = 5 * time.Second
	// NoticeWithin is how long a process may take to notice that it has lost the
	// lock.
	NoticeWithin = lockCheckEvery + lockCheckWithin
	// ReleaseWithin is how long ProcessLock.Release may take.
	ReleaseWithin = time.Second
)

// lockKeepAlive makes the server give the lock of a machine that has vanished
// free after 2 minutes, not after its usual 2 hours. It is longer than a process
// that has lost its connection needs to notice and to stop.
var lockKeepAlive = map[string]string{
	"tcp_keepalives_idle": "60", "tcp_keepalives_interval": "10", "tcp_keepalives_count": "6",
}

var errLockTaken = errors.New("another process has the lock")

// ProcessLock says that this is the only process that works on the database. It
// is held by a connection of its own, and is gone when that ends.
type ProcessLock struct {
	conn *pgx.Conn
	lost chan struct{}
	done chan struct{}

	watching context.Context
	end      context.CancelFunc
	every    time.Duration // lockCheckEvery, but in tests

	// Unclean: the process that had the lock before has not said that it was done,
	// and may still be using the keys.
	Unclean bool
}

// LockProcess takes the lock, waiting for it as long as ctx lasts. waiting,
// unless nil, is called once if it is not free at once: with nil when another
// process has it, else with what went wrong.
func (d *DB) LockProcess(ctx context.Context, waiting func(err error)) (*ProcessLock, error) {
	for told := false; ; told = true {
		l, err := d.tryLockProcess(ctx)
		if err == nil {
			go l.watch()
			return l, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !told && waiting != nil {
			if errors.Is(err, errLockTaken) {
				err = nil
			}
			waiting(err)
		}
		select {
		case <-time.After(lockTryEvery):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (d *DB) tryLockProcess(ctx context.Context) (*ProcessLock, error) {
	limited, cancel := context.WithTimeout(ctx, lockCheckWithin)
	defer cancel()
	conn, err := pgx.ConnectConfig(limited, d.process)
	if err != nil {
		return nil, fmt.Errorf("connect for the process lock: %w", err)
	}
	unclean, err := takeProcessLock(limited, conn)
	if err != nil {
		closeWithin(conn, ReleaseWithin)
		return nil, err
	}
	l := &ProcessLock{
		conn: conn, every: d.checkEvery, Unclean: unclean, lost: make(chan struct{}), done: make(chan struct{}),
	}
	l.watching, l.end = context.WithCancel(context.Background())
	return l, nil
}

// takeProcessLock takes the lock on conn, and the mark of the one before away:
// from now on it is this process that has to leave one.
func takeProcessLock(ctx context.Context, conn *pgx.Conn) (unclean bool, err error) {
	var taken bool
	err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey("signal_bridge process")).Scan(&taken)
	if err != nil {
		return false, err
	} else if !taken {
		return false, errLockTaken
	}
	// Without a binding nobody has used any keys.
	err = conn.QueryRow(ctx, `
		WITH mark AS (DELETE FROM clean_release RETURNING 1)
		SELECT NOT EXISTS (SELECT 1 FROM mark) AND EXISTS (SELECT 1 FROM bindings)`).Scan(&unclean)
	if err != nil {
		return false, fmt.Errorf("look for the mark of a clean release: %w", err)
	}
	return unclean, nil
}

func (l *ProcessLock) watch() {
	defer close(l.done)
	for l.held(l.watching) {
	}
	if l.watching.Err() == nil {
		close(l.lost)
	}
}

// held returns false as soon as the connection breaks, and true after a while
// if the server still answers on it.
func (l *ProcessLock) held(ctx context.Context) bool {
	quiet, cancel := context.WithTimeout(ctx, l.every)
	defer cancel()
	if _, err := l.conn.WaitForNotification(quiet); err != nil && quiet.Err() == nil {
		return false
	}
	check, cancelCheck := context.WithTimeout(ctx, lockCheckWithin)
	defer cancelCheck()
	_, err := l.conn.Exec(check, `SELECT 1`)
	return err == nil
}

// Lost is closed when the connection has ended without a Release: another
// process can have the lock now.
func (l *ProcessLock) Lost() <-chan struct{} { return l.lost }

// Release gives the lock up without a word about what may still run.
func (l *ProcessLock) Release() {
	l.end()
	<-l.done
	closeWithin(l.conn, ReleaseWithin)
}

// ReleaseClean gives the lock up and leaves the mark that nothing of this process
// uses the keys any more, so that the next one need not wait. It is written
// while the lock is held, or not at all.
func (l *ProcessLock) ReleaseClean() error {
	l.end()
	<-l.done
	ctx, cancel := context.WithTimeout(context.Background(), ReleaseWithin)
	defer cancel()
	// Nothing is in work any more, also where that could not be noted.
	_, err := l.conn.Exec(ctx, `
		WITH none AS (UPDATE envelopes_in_work SET envelope = NULL WHERE envelope IS NOT NULL),
		     no_try AS (UPDATE history_batches SET trying = false, tries = greatest(tries - 1, 0) WHERE trying)
		INSERT INTO clean_release DEFAULT VALUES ON CONFLICT DO NOTHING`)
	_ = l.conn.Close(ctx)
	if err != nil {
		return fmt.Errorf("mark the release as clean: %w", err)
	}
	return nil
}

func closeWithin(conn *pgx.Conn, limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	_ = conn.Close(ctx)
}
