package store

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCountPanic(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	aci := uuid.New()
	want := func(aci uuid.UUID, id string, panics int) {
		t.Helper()
		if f, err := d.BeginEnvelope(ctx, aci, id); err != nil || f != (EnvelopeFailures{Panics: panics}) {
			t.Errorf("failures of %s = %+v, %v, want %d panics", id, f, err, panics)
		}
	}
	for _, id := range []string{"1", "1", "2"} {
		must(t, d.CountPanic(ctx, aci, id))
	}
	want(aci, "1", 2)
	want(aci, "2", 1)
	want(uuid.New(), "1", 0)
	must(t, d.ForgetEnvelope(ctx, aci, "1"))
	want(aci, "1", 0)
	must(t, d.CountPanic(ctx, aci, "1"))
	TestExec(t, d, `UPDATE envelope_failures SET last_at = now() - interval '61 days' WHERE envelope = '1'`)
	must(t, d.CountPanic(ctx, aci, "2")) // and forgets the old ones
	want(aci, "1", 0)
	want(aci, "2", 2)
}

func TestCountCrashes(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	a, b, c := uuid.New(), uuid.New(), uuid.New()
	begin := func(aci uuid.UUID, id string, crashes int) {
		t.Helper()
		if f, err := d.BeginEnvelope(ctx, aci, id); err != nil || f != (EnvelopeFailures{Crashes: crashes}) {
			t.Errorf("failures of %s = %+v, %v, want %d crashes", id, f, err, crashes)
		}
	}
	died := func(want int64) {
		t.Helper()
		if n, err := d.CountCrashes(ctx); err != nil || n != want {
			t.Errorf("%d counted, %v, want %d", n, err, want)
		}
	}
	died(0)
	begin(a, "1", 0)
	begin(a, "2", 0) // in place of the first
	begin(b, "1", 0)
	begin(c, "1", 0)
	must(t, d.EndEnvelope(ctx, c, "1"))
	must(t, d.EndEnvelope(ctx, b, "another"))
	died(2)
	died(0) // once only
	begin(a, "1", 0)
	begin(a, "2", 1)
	died(1)
	begin(a, "2", 2)
	begin(b, "1", 1)
	begin(c, "1", 0)
}

// A process that ends in order has died of nothing, also when it could not note the end of
// the work.
func TestCleanReleaseLeavesNothingInWork(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	l, err := d.LockProcess(ctx, nil)
	must(t, err)
	_, err = d.BeginEnvelope(ctx, uuid.New(), "1")
	must(t, err)
	_, _, err = d.AwaitHistory(ctx, "a", time.Now())
	must(t, err)
	must(t, d.BeginHistoryTry(ctx, "a", ReceivingHistory))
	must(t, l.ReleaseClean())
	if tries, open, err := d.HistoryTries(ctx, "a", ReceivingHistory); err != nil || tries != 0 || open {
		t.Errorf("%d tries, open %v, %v, want none", tries, open, err)
	}
	if n, err := d.CountCrashes(ctx); err != nil || n != 0 {
		t.Errorf("%d counted, %v, want none", n, err)
	}
	if n := TestCount(t, d, `SELECT count(*) FROM clean_release`); n != 1 {
		t.Error("the release is not marked as clean")
	}
}
