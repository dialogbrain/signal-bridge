package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestLinkStates(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := d.Bind(ctx, Binding{AccountID: id, ACI: uuid.New(), DeviceID: 2}); err != nil {
			t.Fatal(err)
		}
	}
	TestExec(t, d, `UPDATE bindings SET ready_at = now() WHERE account_id <> 'd'`)
	TestExec(t, d, `UPDATE bindings SET logged_out_at = now() WHERE account_id = 'b'`)
	for _, id := range []string{"c", "without a link"} {
		if err := d.Suspend(ctx, id, ""); err != nil {
			t.Fatal(err)
		}
	}
	got, err := d.LinkStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(got, func(a, b LinkState) int { return strings.Compare(a.AccountID, b.AccountID) })
	want := []LinkState{
		{AccountID: "a", Ready: true}, {AccountID: "b", Ready: true, LoggedOut: true},
		{AccountID: "c", Ready: true, Suspended: true}, {AccountID: "d"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("states = %+v, want %+v", got, want)
	}
}

func TestBacklog(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	want := func(oldest time.Duration, parked int64) {
		t.Helper()
		got, gotParked, err := d.Backlog(ctx)
		if err != nil || got < oldest || got > oldest+time.Minute || gotParked != parked {
			t.Errorf("backlog = %v, %d parked, %v, want %v and %d", got, gotParked, err, oldest, parked)
		}
	}
	add := func(account, key string, age time.Duration) int64 {
		t.Helper()
		id, err := d.Append(ctx, Event{AccountID: account, DedupKey: key, Kind: "message"})
		if err != nil {
			t.Fatal(err)
		}
		TestExec(t, d, `UPDATE outbox SET created_at = now() - make_interval(secs => $2) WHERE id = $1`, id, age.Seconds())
		return id
	}
	for _, id := range []string{"a", "suspended", "unconfirmed"} {
		if err := d.Bind(ctx, Binding{AccountID: id, ACI: uuid.New(), DeviceID: 2}); err != nil {
			t.Fatal(err)
		}
	}
	TestExec(t, d, `UPDATE bindings SET confirmed_at = now() WHERE account_id <> 'unconfirmed'`)
	TestExec(t, d, `INSERT INTO suspended (account_id) VALUES ('suspended'), ('moving')`)
	want(0, 0)

	// These wait on purpose, or no longer.
	add("unconfirmed", "1", 90*time.Hour)
	add("moving", "1", 90*time.Hour)
	want(0, 0)
	if err := d.Park(ctx, add("a", "parked", 80*time.Hour), ""); err != nil {
		t.Fatal(err)
	}
	if err := d.Done(ctx, add("a", "done", 80*time.Hour)); err != nil {
		t.Fatal(err)
	}
	want(0, 1)

	add("a", "1", 1*time.Hour)
	add("a", "2", 0)
	want(1*time.Hour, 1)
	add("suspended", "1", 2*time.Hour) // is delivered all the same
	want(2*time.Hour, 1)
	add("without a link", "1", 3*time.Hour) // so is this, if the account exists
	want(3*time.Hour, 1)
}

// Every scrape asks this, and the table keeps what was delivered for a day.
func TestBacklogUsesTheIndexes(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	TestExec(t, d, `INSERT INTO outbox (account_id, dedup_key, delivered_at) SELECT 'a' || n % 50, n, now() FROM generate_series(1, 20000) n`)
	TestExec(t, d, `INSERT INTO outbox (account_id, dedup_key) SELECT 'a' || n % 50, 'w' || n FROM generate_series(1, 5000) n`)
	TestExec(t, d, `INSERT INTO outbox (account_id, dedup_key, parked_at) SELECT 'a' || n % 50, 'p' || n, now() FROM generate_series(1, 50) n`)
	TestExec(t, d, `ANALYZE outbox`)
	rows, err := d.db.Query(ctx, `EXPLAIN `+backlogQuery)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	if strings.Contains(plan.String(), "Seq Scan on outbox") || !strings.Contains(plan.String(), "outbox_waiting_idx") ||
		!strings.Contains(plan.String(), "outbox_parked_idx") {
		t.Errorf("the plan reads the whole outbox:\n%s", plan.String())
	}
}
