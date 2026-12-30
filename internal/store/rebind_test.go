package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func mustExec(t *testing.T, ctx context.Context, d *DB, query string, args ...any) {
	t.Helper()
	if _, err := d.db.Exec(ctx, query, args...); err != nil {
		t.Fatalf("exec: %v", err)
	}
}

// addData gives account one row in every table that names an account.
func addData(t *testing.T, ctx context.Context, d *DB, account, key string) {
	t.Helper()
	mustExec(t, ctx, d, `INSERT INTO outbox (account_id, dedup_key, payload) VALUES ($1, $2, '{}')`, account, key)
	mustExec(t, ctx, d, `
		WITH b AS (INSERT INTO history_batches (account_id, status) VALUES ($1, $2) RETURNING batch_id)
		INSERT INTO history_events (batch_id, payload) SELECT batch_id, '{}' FROM b`, account, key)
	mustExec(t, ctx, d, `INSERT INTO sends (account_id, chat, kind, ts, content, attempt, state)
		VALUES ($1, $2, 'message', 1, '', gen_random_uuid(), 'sent')`, account, key)
	mustExec(t, ctx, d, `INSERT INTO chats (account_id, chat) VALUES ($1, $2)`, account, key)
}

// snapshot is every row that names an account, as "table account key".
func snapshot(t *testing.T, d *DB) []string {
	t.Helper()
	return queryStrings(t, d, `
		SELECT 'bindings ' || account_id || ' ' || aci || ' ' || coalesce(confirmed_at::text, '-') FROM bindings
		UNION ALL SELECT 'outbox ' || account_id || ' ' || dedup_key FROM outbox
		UNION ALL SELECT 'history ' || account_id || ' ' || status FROM history_batches
		UNION ALL SELECT 'sends ' || account_id || ' ' || chat FROM sends
		UNION ALL SELECT 'chats ' || account_id || ' ' || chat FROM chats
		ORDER BY 1`)
}

func TestRebindMovesEverything(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	aci := uuid.New()
	mustBind(t, d, "from", aci)
	if err := d.MarkReady(ctx, "from"); err != nil {
		t.Fatal(err)
	}
	before := mustByAccount(t, d, "from")
	// The old row's events were written before and between the new one's.
	addData(t, ctx, d, "to", "k1")
	addData(t, ctx, d, "from", "k2")
	mustExec(t, ctx, d, `INSERT INTO outbox (account_id, dedup_key, payload) VALUES ('to', 'k3', '{}')`)
	mustExec(t, ctx, d, `INSERT INTO outbox (account_id, dedup_key, payload) VALUES ('from', 'k4', '{}')`)
	addData(t, ctx, d, "bystander", "k5")
	ids := func() []string {
		return queryStrings(t, d, `SELECT id::text || ' ' || dedup_key FROM outbox ORDER BY id`)
	}
	idsBefore := ids()

	if err := d.Rebind(ctx, "from", "to"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}

	b := mustByAccount(t, d, "to")
	if b.ACI != aci || b.DeviceID != before.DeviceID || !b.PairedAt.Equal(before.PairedAt) ||
		b.ReadyAt == nil || !b.ReadyAt.Equal(*before.ReadyAt) || b.ConfirmedAt == nil || before.MovedFrom != "" || b.MovedFrom != "from" {
		t.Errorf("binding of to = %+v, want the one of from, confirmed (was %+v)", b, before)
	}
	got := queryStrings(t, d, `
		SELECT 'outbox ' || account_id || ' ' || dedup_key FROM outbox
		UNION ALL SELECT 'history ' || account_id || ' ' || status
		  FROM history_batches JOIN history_events USING (batch_id)
		UNION ALL SELECT 'sends ' || account_id || ' ' || chat FROM sends
		UNION ALL SELECT 'chats ' || account_id || ' ' || chat FROM chats
		UNION ALL SELECT 'bindings ' || account_id FROM bindings
		ORDER BY 1`)
	want := []string{
		"bindings to",
		"chats bystander k5", "chats to k1", "chats to k2",
		"history bystander k5", "history to k1", "history to k2",
		"outbox bystander k5", "outbox to k1", "outbox to k2", "outbox to k3", "outbox to k4",
		"sends bystander k5", "sends to k1", "sends to k2",
	}
	if !slices.Equal(got, want) {
		t.Errorf("rows = %v\nwant %v", got, want)
	}
	if after := ids(); !slices.Equal(after, idsBefore) {
		t.Errorf("outbox ids = %v, were %v", after, idsBefore)
	}
}

func TestRebindKeepsOneRowPerEvent(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	// state is delivered (no payload), pending or parked.
	add := func(account, key, state string) {
		mustExec(t, ctx, d, `
			INSERT INTO outbox (account_id, dedup_key, last_error, payload, delivered_at, parked_at)
			VALUES ($1, $2, $1 || ' ' || $3::text,
			        CASE WHEN $3::text <> 'delivered' THEN '{}'::jsonb END,
			        CASE WHEN $3::text = 'delivered' THEN now() END,
			        CASE WHEN $3::text = 'parked' THEN now() END)`, account, key, state)
	}
	cases := []struct{ key, from, to, want string }{
		{"a", "delivered", "pending", "from delivered"},
		{"b", "pending", "delivered", "to delivered"},
		{"c", "delivered", "delivered", "to delivered"},
		{"d", "pending", "pending", "to pending"},
		{"e", "pending", "parked", "from pending"},
		{"f", "parked", "pending", "to pending"},
		{"g", "delivered", "parked", "from delivered"},
	}
	var want []string
	for _, c := range cases {
		add("to", c.key, c.to)
		add("from", c.key, c.from)
		want = append(want, "to "+c.key+": "+c.want)
	}

	if err := d.Rebind(ctx, "from", "to"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	got := queryStrings(t, d,
		`SELECT account_id || ' ' || dedup_key || ': ' || last_error FROM outbox ORDER BY dedup_key`)
	if !slices.Equal(got, want) {
		t.Errorf("outbox = %v\nwant %v", got, want)
	}
}

func TestRebindSendsConflict(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	add := func(account string, ts int, state string) {
		mustExec(t, ctx, d, `
			INSERT INTO sends (account_id, chat, kind, ts, content, attempt, state, error)
			VALUES ($1, 'c', 'message', $2, '', gen_random_uuid(), $3, $1)`,
			account, ts, state)
	}
	add("to", 1, "failed")
	add("from", 1, "sent")
	add("to", 2, "sent")
	add("from", 2, "unknown")
	add("to", 3, "unknown")
	add("from", 3, "failed")
	add("to", 4, "failed")
	add("from", 4, "unknown")

	if err := d.Rebind(ctx, "from", "to"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	got := queryStrings(t, d,
		`SELECT account_id || ' ' || ts || ' ' || state || ' of ' || error FROM sends ORDER BY ts`)
	want := []string{"to 1 sent of from", "to 2 sent of to", "to 3 unknown of to", "to 4 unknown of from"}
	if !slices.Equal(got, want) {
		t.Errorf("sends = %v, want %v", got, want)
	}
}

func TestRebindChatsConflict(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	add := func(account, chat string, revision, timer, version int) {
		mustExec(t, ctx, d, `
			INSERT INTO chats (account_id, chat, revision, expire_timer, expire_version)
			VALUES ($1, $2, $3, $4, $5)`, account, chat, revision, timer, version)
	}
	// Each side is ahead in one of the two.
	add("to", "x", 5, 100, 1)
	add("from", "x", 3, 200, 2)
	add("to", "y", 3, 100, 2)
	add("from", "y", 5, 200, 1)

	if err := d.Rebind(ctx, "from", "to"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	got := queryStrings(t, d, `
		SELECT concat_ws(' ', account_id, chat, revision, expire_timer, expire_version)
		  FROM chats ORDER BY chat`)
	want := []string{"to x 5 200 2", "to y 5 100 2"}
	if !slices.Equal(got, want) {
		t.Errorf("chats = %v, want %v", got, want)
	}
}

func TestRebindOntoSameAccountOnlyConfirms(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "a", uuid.New())
	if err := d.MarkReady(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	addData(t, ctx, d, "a", "k")

	if err := d.Rebind(ctx, "a", "a"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	if mustByAccount(t, d, "a").ConfirmedAt == nil {
		t.Error("not confirmed")
	}
	if got := len(snapshot(t, d)); got != 5 {
		t.Errorf("rows = %d, want the binding and 4 others", got)
	}
}

// refused runs Rebind and checks that it failed with want and changed nothing.
func refused(t *testing.T, d *DB, from, to string, want error) {
	t.Helper()
	before := snapshot(t, d)
	if err := d.Rebind(context.Background(), from, to); !errors.Is(err, want) {
		t.Errorf("Rebind(%s, %s) = %v, want %v", from, to, err, want)
	}
	if after := snapshot(t, d); !slices.Equal(after, before) {
		t.Errorf("Rebind(%s, %s) changed rows: %v\nwere %v", from, to, after, before)
	}
}

func TestRebindOntoLiveLinkRefused(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	mustBind(t, d, "to", uuid.New())
	if err := d.MarkReady(ctx, "to"); err != nil {
		t.Fatal(err)
	}
	addData(t, ctx, d, "from", "k1")
	addData(t, ctx, d, "to", "k2")
	refused(t, d, "from", "to", ErrTargetLive)
}

func TestRebindOntoAnotherACIRefused(t *testing.T) {
	ctx := context.Background()
	for name, marks := range map[string]func(d *DB) []func(context.Context, string) error{
		"never ready": func(*DB) []func(context.Context, string) error { return nil },
		"logged out": func(d *DB) []func(context.Context, string) error {
			return []func(context.Context, string) error{d.MarkReady, d.MarkLoggedOut}
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			mustBind(t, d, "from", uuid.New())
			mustBind(t, d, "to", uuid.New())
			for _, mark := range marks(d) {
				if err := mark(ctx, "to"); err != nil {
					t.Fatal(err)
				}
			}
			addData(t, ctx, d, "from", "k1")
			addData(t, ctx, d, "to", "k2")
			refused(t, d, "from", "to", ErrOtherAccount)
		})
	}
}

func TestRebindWithoutBindingRefused(t *testing.T) {
	d := TestDB(t)
	addData(t, context.Background(), d, "from", "k")
	refused(t, d, "from", "to", ErrNoBinding)
	refused(t, d, "from", "from", ErrNoBinding)
}

func TestRebindSuspendedRefused(t *testing.T) {
	for _, suspended := range []string{"from", "to"} {
		t.Run(suspended, func(t *testing.T) {
			ctx := context.Background()
			d := TestDB(t)
			mustBind(t, d, "from", uuid.New())
			addData(t, ctx, d, "from", "k")
			mustExec(t, ctx, d, `INSERT INTO suspended (account_id) VALUES ($1)`, suspended)
			refused(t, d, "from", "to", ErrSuspended)
			refused(t, d, suspended, suspended, ErrSuspended)
		})
	}
}

func TestRebindFailsWhole(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	addData(t, ctx, d, "from", "k")
	// chats is the last table Rebind writes.
	mustExec(t, ctx, d, `
		CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
		  $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$;
		CREATE TRIGGER refuse BEFORE UPDATE ON chats FOR EACH ROW EXECUTE FUNCTION refuse()`)

	before := snapshot(t, d)
	if err := d.Rebind(ctx, "from", "to"); err == nil {
		t.Fatal("Rebind succeeded")
	}
	if after := snapshot(t, d); !slices.Equal(after, before) {
		t.Errorf("rows changed: %v\nwere %v", after, before)
	}
}

// Both accounts hold the same waiting event: the earlier row stays, or the
// event would be delivered after one that came later.
func TestRebindKeepsTheEarlierWaitingRow(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	mustExec(t, ctx, d, `
		INSERT INTO outbox (id, account_id, dedup_key, payload)
		VALUES (5, 'from', 'x', '{}'), (6, 'from', 'y', '{}'), (7, 'to', 'x', '{}')`)

	if err := d.Rebind(ctx, "from", "to"); err != nil {
		t.Fatalf("Rebind: %v", err)
	}
	got := queryStrings(t, d,
		`SELECT id || ' ' || account_id || ' ' || dedup_key FROM outbox ORDER BY id`)
	if want := []string{"5 to x", "6 to y"}; !slices.Equal(got, want) {
		t.Errorf("outbox = %v, want %v", got, want)
	}
}

// A writer that does not end must not hold Rebind, and behind it the writes of
// every account, for ever.
func TestRebindGivesUpWaitingForALock(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "from", uuid.New())
	addData(t, ctx, d, "from", "k")
	before := snapshot(t, d)

	written, commit := make(chan struct{}), make(chan struct{})
	writer := make(chan error, 1)
	go func() {
		writer <- d.Txn(ctx, func(ctx context.Context) error {
			_, err := d.db.Exec(ctx, `INSERT INTO chats (account_id, chat) VALUES ('other', 'c')`)
			close(written)
			<-commit
			return err
		})
	}()
	<-written
	defer func() {
		close(commit)
		if err := <-writer; err != nil {
			t.Errorf("writer: %v", err)
		}
	}()

	bounded, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	start := time.Now()
	err := d.Rebind(bounded, "from", "to")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" { // lock_not_available
		t.Fatalf("Rebind = %v, want a lock timeout", err)
	}
	if waited := time.Since(start); waited < 4*time.Second || waited > 15*time.Second {
		t.Errorf("waited %v, want about 5s", waited)
	}
	after := snapshot(t, d)
	if !slices.Equal(after, before) {
		t.Errorf("rows changed: %v\nwere %v", after, before)
	}
}

// A transaction that is writing for `from` when Rebind starts must not leave
// its rows behind.
func TestRebindWaitsForRunningWriters(t *testing.T) {
	ctx := context.Background()
	for name, insert := range map[string]string{
		"outbox": `INSERT INTO outbox (account_id, dedup_key) VALUES ('from', 'late')`,
		"sends": `INSERT INTO sends (account_id, chat, kind, ts, content, attempt, state)
			VALUES ('from', 'late', 'message', 1, '', gen_random_uuid(), 'sent')`,
		"chats": `INSERT INTO chats (account_id, chat) VALUES ('from', 'late')`,
		"history_batches": `INSERT INTO history_batches (account_id, status)
			VALUES ('from', 'late')`,
	} {
		t.Run(name, func(t *testing.T) {
			d := TestDB(t)
			mustBind(t, d, "from", uuid.New())

			written, commit := make(chan struct{}), make(chan struct{})
			writer := make(chan error, 1)
			go func() {
				writer <- d.Txn(ctx, func(ctx context.Context) error {
					_, err := d.db.Exec(ctx, insert)
					close(written)
					<-commit
					return err
				})
			}()
			<-written
			rebound := make(chan error, 1)
			go func() { rebound <- d.Rebind(ctx, "from", "to") }()
			TestWaitForLockWaiter(t, d, "relation")
			close(commit)

			if err := <-writer; err != nil {
				t.Fatalf("writer: %v", err)
			}
			if err := <-rebound; err != nil {
				t.Fatalf("Rebind: %v", err)
			}
			got := queryStrings(t, d, `
				SELECT account_id FROM outbox UNION ALL SELECT account_id FROM sends
				UNION ALL SELECT account_id FROM chats
				UNION ALL SELECT account_id FROM history_batches`)
			if !slices.Equal(got, []string{"to"}) {
				t.Errorf("accounts of the late row = %v, want [to]", got)
			}
		})
	}
}
