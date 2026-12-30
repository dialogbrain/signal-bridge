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
	end  context.CancelFunc
	done chan struct{}
}

// LockProcess takes the lock, waiting for it as long as ctx lasts. waiting,
// unless nil, is called once if it is not free at once: with nil when another
// process has it, else with what went wrong.
func (d *DB) LockProcess(ctx context.Context, waiting func(err error)) (*ProcessLock, error) {
	for told := false; ; told = true {
		conn, err := d.tryLockProcess(ctx)
		if err == nil {
			return watchProcessLock(conn), nil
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

func (d *DB) tryLockProcess(ctx context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, lockCheckWithin)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, d.process)
	if err != nil {
		return nil, fmt.Errorf("connect for the process lock: %w", err)
	}
	var taken bool
	err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey("signal_bridge process")).Scan(&taken)
	if err == nil && !taken {
		err = errLockTaken
	}
	if err != nil {
		closeWithin(conn, ReleaseWithin)
		return nil, err
	}
	return conn, nil
}

func watchProcessLock(conn *pgx.Conn) *ProcessLock {
	ctx, end := context.WithCancel(context.Background())
	l := &ProcessLock{conn: conn, lost: make(chan struct{}), end: end, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		for l.held(ctx) {
		}
		if ctx.Err() == nil {
			close(l.lost)
		}
	}()
	return l
}

// held returns false as soon as the connection breaks, and true after 5 seconds
// if the server still answers on it.
func (l *ProcessLock) held(ctx context.Context) bool {
	quiet, cancel := context.WithTimeout(ctx, lockCheckEvery)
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

// Release gives the lock up. Call it when nothing uses the keys any more.
func (l *ProcessLock) Release() {
	l.end()
	<-l.done
	closeWithin(l.conn, ReleaseWithin)
}

func closeWithin(conn *pgx.Conn, limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	_ = conn.Close(ctx)
}
