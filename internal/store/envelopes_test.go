package store

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

func TestCountEnvelope(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	aci := uuid.New()
	count := func(aci uuid.UUID, id string, want int) {
		t.Helper()
		if n, err := d.CountEnvelope(ctx, aci, id); err != nil || n != want {
			t.Errorf("count = %d, %v, want %d", n, err, want)
		}
	}
	count(aci, "1", 1)
	count(aci, "1", 2)
	count(aci, "2", 1)
	count(uuid.New(), "1", 1)
	must(t, d.ForgetEnvelope(ctx, aci, "1"))
	count(aci, "1", 1)
	TestExec(t, d, `UPDATE envelope_failures SET last_at = now() - interval '61 days' WHERE envelope = '1'`)
	count(aci, "2", 2) // and forgets the old ones
	if n := TestCount(t, d, `SELECT count(*) FROM envelope_failures`); n != 1 {
		t.Errorf("%d rows, want 1", n)
	}
}
