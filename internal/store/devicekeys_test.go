package store

import (
	"context"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

const testGroup = types.GroupIdentifier("group")

func openTestDevice(t *testing.T, d *DB) *DeviceKeys {
	t.Helper()
	keys, err := libsignalgo.GenerateIdentityKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	device := &signalstore.DeviceData{
		ACI: uuid.New(), ACIIdentityKeyPair: keys, PNI: uuid.New(), PNIIdentityKeyPair: keys, DeviceID: 2,
	}
	must(t, d.Signal().PutDevice(context.Background(), device))
	k, err := d.OpenDevice(context.Background(), device.ACI)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func closing(k *DeviceKeys) <-chan struct{} {
	closed := make(chan struct{})
	go func() {
		k.Close()
		close(closed)
	}()
	return closed
}

func wantOpen(t *testing.T, closed <-chan struct{}) {
	t.Helper()
	select {
	case <-closed:
		t.Fatal("Close has returned while the keys were in use")
	case <-time.After(50 * time.Millisecond):
	}
}

func wantClosed(t *testing.T, closed <-chan struct{}) {
	t.Helper()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close does not return")
	}
}

func groups(t *testing.T, d *DB) int {
	t.Helper()
	return TestCount(t, d, `SELECT count(*) FROM signalmeow_groups`)
}

func TestOpenDeviceWithoutKeys(t *testing.T) {
	d := TestDB(t)
	if _, err := d.OpenDevice(context.Background(), uuid.New()); !errors.Is(err, ErrNoDevice) {
		t.Errorf("error = %v, want ErrNoDevice", err)
	}
}

func TestClosedKeysRefuseEverything(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	k := openTestDevice(t, d)
	must(t, k.Device.GroupStore.StoreMasterKey(ctx, testGroup, "before"))
	k.Close()
	k.Close() // may be repeated
	if k.Device.GroupStore.StoreMasterKey(ctx, "other", "after") == nil {
		t.Error("a statement was accepted")
	}
	if k.Device.DoDecryptionTxn(ctx, func(context.Context) error { return nil }) == nil {
		t.Error("a transaction was accepted")
	}
	if n := groups(t, d); n != 1 {
		t.Errorf("%d rows, want 1", n)
	}
}

// Between its statements a transaction uses no store, but it is not over.
func TestCloseWaitsForATransaction(t *testing.T) {
	for name, c := range map[string]struct {
		cut  bool
		rows int
	}{
		"committed":   {false, 1},
		"rolled back": {true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			k := openTestDevice(t, d)
			ctx, cut := context.WithCancel(context.Background())
			defer cut()
			written, proceed, ended := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				ended <- k.Device.DoDecryptionTxn(ctx, func(ctx context.Context) error {
					err := k.Device.GroupStore.StoreMasterKey(ctx, testGroup, "key")
					close(written)
					<-proceed
					return err
				})
			}()
			<-written
			closed := closing(k)
			wantOpen(t, closed)
			if c.cut {
				cut()
			} else {
				close(proceed)
			}
			wantClosed(t, closed)
			if n := groups(t, d); n != c.rows {
				t.Errorf("%d rows, want %d", n, c.rows)
			}
			if c.cut {
				close(proceed)
			}
			if err := <-ended; (err != nil) != c.cut {
				t.Errorf("the transaction ended with %v", err)
			}
		})
	}
}

// The server goes on with a statement whose caller has given up.
func TestCloseWaitsForAStatementThatWasCut(t *testing.T) {
	d := TestDB(t)
	k := openTestDevice(t, d)
	unlock := TestLockTable(t, d, "signalmeow_groups")
	ctx, cut := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- k.Device.GroupStore.StoreMasterKey(ctx, testGroup, "key") }()
	TestWaitForLockWaiter(t, d, "relation")
	cut()
	closed := closing(k)
	wantOpen(t, closed)
	unlock()
	wantClosed(t, closed)
	<-ended
	if n := groups(t, d); n != 1 {
		t.Errorf("%d rows, want 1: the statement had been sent", n)
	}
}

// reported makes k count its failures, and returns how many there were.
func reported(k *DeviceKeys) func() int {
	var n atomic.Int32
	k.OnFailure = func(context.Context, error, bool) { n.Add(1) }
	return func() int { return int(n.Load()) }
}

func TestFailuresAreReportedBeforeTheyAreReturned(t *testing.T) {
	const fail = `CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'made to fail'; END $$`
	storeKey := func(ctx context.Context, k *DeviceKeys) error {
		return k.Device.GroupStore.StoreMasterKey(ctx, testGroup, "key")
	}
	for name, c := range map[string]struct {
		breaks func(t *testing.T, d *DB)
		use    func(ctx context.Context, k *DeviceKeys) error
	}{
		"statement": {func(t *testing.T, d *DB) {
			TestExec(t, d, fail)
			TestExec(t, d, `CREATE TRIGGER fail BEFORE INSERT ON signalmeow_groups FOR EACH ROW EXECUTE FUNCTION fail()`)
		}, storeKey},
		"commit": {func(t *testing.T, d *DB) {
			TestExec(t, d, fail)
			TestExec(t, d, `CREATE CONSTRAINT TRIGGER fail AFTER INSERT ON signalmeow_groups
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail()`)
		}, func(ctx context.Context, k *DeviceKeys) error {
			return k.Device.DoDecryptionTxn(ctx, func(ctx context.Context) error {
				if err := storeKey(ctx, k); err != nil {
					panic(err) // too early
				}
				return nil
			})
		}},
		"query": {func(t *testing.T, d *DB) {
			TestExec(t, d, `ALTER TABLE signalmeow_event_buffer RENAME TO gone`)
		}, func(ctx context.Context, k *DeviceKeys) error {
			_, err := k.Device.EventBuffer.GetBufferedEvent(ctx, [32]byte{})
			return err
		}},
		"query, after the first row": {func(t *testing.T, d *DB) {
			TestExec(t, d, `CREATE FUNCTION fail_later(n int) RETURNS int LANGUAGE plpgsql
				AS $$ BEGIN IF n = 3 THEN RAISE EXCEPTION 'made to fail'; END IF; RETURN n; END $$`)
		}, func(ctx context.Context, k *DeviceKeys) error {
			var n int
			return k.db.QueryRowContext(ctx, `SELECT fail_later(n) FROM generate_series(1, 3) n`).Scan(&n)
		}},
		"statement whose connection breaks": {func(t *testing.T, d *DB) {
			unlock := TestLockTable(t, d, "signalmeow_groups")
			go func() {
				defer unlock()
				TestWaitForLockWaiter(t, d, "relation")
				TestExec(t, d, `SELECT pg_terminate_backend(pid) FROM pg_locks WHERE NOT granted
					AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`)
			}()
		}, storeKey},
		"connection": {func(_ *testing.T, d *DB) { d.clients.Close() }, storeKey},
		"begin": {func(_ *testing.T, d *DB) { d.clients.Close() }, func(ctx context.Context, k *DeviceKeys) error {
			return k.Device.DoDecryptionTxn(ctx, func(context.Context) error { return nil })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			k := openTestDevice(t, d)
			defer k.Close()
			failures := reported(k)
			c.breaks(t, d)
			if err := c.use(context.Background(), k); err == nil {
				t.Fatal("no error")
			}
			if failures() == 0 {
				t.Error("not reported by the time the error was returned")
			}
		})
	}
}

func TestWhatPointsAtTheEvent(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	k := openTestDevice(t, d)
	defer k.Close()
	for code, want := range map[string]bool{
		"XX000": true, "0A000": true, "P0001": true, // an error in what was asked
		"08006": false, "25006": false, "28000": false, "40001": false, "40P01": false, "53100": false,
		"53200": false, "54000": false, "55P03": false, "57014": false, "57P03": false, "58030": false,
		"3D000": false, "3F000": false, "42P01": false, "42703": false, // our own deployment
	} {
		var reported, about bool
		k.OnFailure = func(_ context.Context, _ error, aboutTheEvent bool) { reported, about = true, aboutTheEvent }
		_, err := k.db.ExecContext(ctx, `DO $$ BEGIN RAISE EXCEPTION 'made to fail' USING ERRCODE = '`+code+`'; END $$`)
		if err == nil || !reported || about != want || errors.Is(err, ErrBadValue) {
			t.Errorf("%s: %v, reported %v, about the event %v, want %v", code, err, reported, about, want)
		}
	}
}

// There is no answer of Postgres then, as for a value pgx cannot send.
func TestCutConnectionIsReported(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	k := openTestDevice(t, d)
	defer k.Close()
	failures := reported(k)
	conn, err := k.db.Conn(ctx)
	must(t, err)
	defer conn.Close()
	var socket net.Conn
	must(t, conn.Raw(func(c any) error {
		socket = c.(*keysConn).Conn.Conn().PgConn().Conn()
		return nil
	}))
	unlock := TestLockTable(t, d, "signalmeow_groups")
	defer unlock()
	ended := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, `DELETE FROM signalmeow_groups`)
		ended <- err
	}()
	TestWaitForLockWaiter(t, d, "relation")
	_ = socket.Close()
	if err := receive(t, ended, "the statement to end"); err == nil {
		t.Error("no error")
	}
	if failures() == 0 {
		t.Error("not reported")
	}
}

// What is about the values, or about the caller, is not the database's failure:
// it would be the same on every other try, and most values come from strangers.
func TestWhatIsNoFailure(t *testing.T) {
	ctx, group := context.Background(), types.GroupIdentifier("group")
	recipient := func(r types.Recipient) func(k *DeviceKeys) error {
		r.ACI = uuid.New()
		return func(k *DeviceKeys) error { return k.Device.RecipientStore.StoreRecipient(ctx, &r) }
	}
	pni := uuid.New()
	for name, use := range map[string]func(k *DeviceKeys) error{
		"number pgx cannot encode": func(k *DeviceKeys) error {
			_, err := k.Device.ACIPreKeyStore.LoadSignedPreKey(ctx, 1<<31)
			return err
		},
		"time pgx cannot encode": func(k *DeviceKeys) error {
			return k.Device.EventBuffer.PutBufferedEvent(ctx, [32]byte{}, nil, math.MaxUint64)
		},
		"in a transaction": func(k *DeviceKeys) error {
			return k.Device.DoDecryptionTxn(ctx, func(ctx context.Context) error {
				return k.Device.EventBuffer.PutBufferedEvent(ctx, [32]byte{}, nil, math.MaxUint64)
			})
		},
		// Postgres answers the COMMIT with a rollback then.
		"in a transaction that goes on": func(k *DeviceKeys) error {
			return k.Device.DoDecryptionTxn(ctx, func(ctx context.Context) error {
				_ = k.Device.RecipientStore.StoreRecipient(ctx, &types.Recipient{ACI: uuid.New(), ContactName: "a\x00"})
				_ = k.Device.GroupStore.StoreMasterKey(ctx, group, "key")
				return nil
			})
		},
		"text with NUL":          recipient(types.Recipient{ContactName: "a\x00"}),
		"text that is not UTF-8": recipient(types.Recipient{E164: "\xff\xfe"}),
		"second row with a PNI": func(k *DeviceKeys) error {
			if err := recipient(types.Recipient{PNI: pni})(k); err != nil {
				return nil // which fails the test
			}
			return recipient(types.Recipient{PNI: pni})(k)
		},
		"row that names a missing one": func(k *DeviceKeys) error {
			return k.Device.BackupStore.AddBackupChat(ctx, &backuppb.Chat{Id: 1, RecipientId: 99})
		},
		"caller that has given up": func(k *DeviceKeys) error {
			ended, end := context.WithCancel(ctx)
			end()
			return k.Device.GroupStore.StoreMasterKey(ended, group, "key")
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			k := openTestDevice(t, d)
			defer k.Close()
			failures := reported(k)
			if err := use(k); err == nil {
				t.Error("no error")
			} else if bad := name != "caller that has given up" && name != "in a transaction that goes on"; errors.Is(err, ErrBadValue) != bad {
				t.Errorf("error = %v, want it to be ErrBadValue: %v", err, bad)
			}
			if n := failures(); n != 0 {
				t.Errorf("%d failures reported, want none", n)
			}
			must(t, k.Device.GroupStore.StoreMasterKey(ctx, group, "key")) // it goes on
		})
	}
	t.Run("no rows", func(t *testing.T) {
		k := openTestDevice(t, TestDB(t))
		defer k.Close()
		failures := reported(k)
		stranger, err := libsignalgo.NewACIServiceID(uuid.New()).Address(1)
		must(t, err)
		if session, err := k.Device.ACISessionStore.LoadSession(ctx, stranger); err != nil || session != nil || failures() != 0 {
			t.Errorf("no rows: %v, %v, %d failures", session, err, failures())
		}
	})
}
