package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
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
