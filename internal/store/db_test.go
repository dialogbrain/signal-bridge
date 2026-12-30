package store

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

var ourTables = []string{
	"signalmeow_device",
	"bindings", "outbox", "suspended", "history_batches", "history_events", "history_chats", "sends", "chats",
}

// queryStrings returns the first column of every row.
func queryStrings(t *testing.T, d *DB, query string, args ...any) []string {
	t.Helper()
	rows, err := d.db.Query(context.Background(), query, args...)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

const tablesOutsideOurSchema = `
	SELECT table_schema || '.' || table_name FROM information_schema.tables
	 WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'signal_bridge')
	 ORDER BY 1`

func TestMigrateTwice(t *testing.T) {
	d := TestDB(t) // migrated once
	if err := d.Migrate(context.Background()); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
}

func TestEverythingInOurSchema(t *testing.T) {
	d := TestDB(t)
	got := queryStrings(t, d,
		`SELECT table_name FROM information_schema.tables WHERE table_schema = 'signal_bridge'`)
	for _, table := range ourTables {
		if !slices.Contains(got, table) {
			t.Errorf("table %s is not in schema signal_bridge (there: %v)", table, got)
		}
	}
	if outside := queryStrings(t, d, tablesOutsideOurSchema); len(outside) != 0 {
		t.Errorf("tables outside signal_bridge: %v", outside)
	}
}

func TestNullableColumns(t *testing.T) {
	d := TestDB(t)
	got := queryStrings(t, d, `
		SELECT table_name || '.' || column_name FROM information_schema.columns
		 WHERE table_schema = 'signal_bridge' AND is_nullable = 'YES'
		   AND table_name IN ('bindings', 'outbox')
		 ORDER BY 1`)
	want := []string{
		"bindings.confirmed_at", "bindings.logged_out_at", "bindings.ready_at",
		"outbox.delivered_at", "outbox.last_error", "outbox.park_reason", "outbox.parked_at",
		"outbox.payload",
	}
	if !slices.Equal(got, want) {
		t.Errorf("nullable columns = %v, want %v", got, want)
	}
}

// The bridge's role owns its schema and nothing else.
func TestMigrateWithoutCreateOnDatabase(t *testing.T) {
	ctx := context.Background()
	adminDSN := testDatabase(t)
	roleDSN := testRole(t, adminDSN)

	d, err := Open(ctx, roleDSN)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	for range 2 {
		if err := d.Migrate(ctx); err != nil {
			t.Fatalf("Migrate as the restricted role: %v", err)
		}
	}
}

// The database library looks its version table up by name in every schema, so
// another installation of the Signal library next to ours must not confuse it.
func TestMigrateBesideAnotherSignalInstallation(t *testing.T) {
	ctx := context.Background()
	dsn := testDatabase(t)
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, `
		CREATE TABLE public.signalmeow_version (version INTEGER, compat INTEGER);
		INSERT INTO public.signalmeow_version VALUES (3, 3)`); err != nil {
		t.Fatal(err)
	}

	d, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if err := d.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	got := queryStrings(t, d, `SELECT version::text FROM public.signalmeow_version`)
	if !slices.Equal(got, []string{"3"}) {
		t.Errorf("the other installation's version = %v, want [3]", got)
	}
}

func testDevice(t *testing.T) *signalstore.DeviceData {
	t.Helper()
	aci, err := libsignalgo.GenerateIdentityKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	pni, err := libsignalgo.GenerateIdentityKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	return &signalstore.DeviceData{
		ACI: uuid.New(), PNI: uuid.New(), DeviceID: 2,
		ACIIdentityKeyPair: aci, PNIIdentityKeyPair: pni,
		ACIRegistrationID: 1, PNIRegistrationID: 2,
	}
}

func TestTxnCoversOurTablesAndTheLibrarys(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	dev := testDevice(t)
	write := func(ctx context.Context) error {
		if err := d.Signal().PutDevice(ctx, dev); err != nil {
			return err
		}
		_, err := d.db.Exec(ctx,
			`INSERT INTO bindings (account_id, aci, device_id) VALUES ('a', $1, $2)`,
			dev.ACI, dev.DeviceID)
		return err
	}
	stored := func() (device bool, bindings int) {
		got, err := d.Signal().DeviceByACI(ctx, dev.ACI)
		if err != nil {
			t.Fatalf("DeviceByACI: %v", err)
		}
		if err := d.db.QueryRow(ctx, `SELECT count(*) FROM bindings`).Scan(&bindings); err != nil {
			t.Fatal(err)
		}
		return got != nil, bindings
	}

	boom := errors.New("boom")
	err := d.Txn(ctx, func(ctx context.Context) error {
		if err := write(ctx); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Txn = %v, want the error of the function", err)
	}
	if device, bindings := stored(); device || bindings != 0 {
		t.Fatalf("after a failed Txn: device stored = %v, bindings = %d, want nothing", device, bindings)
	}

	if err := d.Txn(ctx, write); err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if device, bindings := stored(); !device || bindings != 1 {
		t.Fatalf("after Txn: device stored = %v, bindings = %d, want both", device, bindings)
	}
}

func TestOpenFailsWhenTheDatabaseIsUnreachable(t *testing.T) {
	d, err := Open(context.Background(), "postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=2")
	if err == nil {
		_ = d.Close()
		t.Fatal("Open succeeded without a database")
	}
}
