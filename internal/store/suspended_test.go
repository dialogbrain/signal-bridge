package store

import (
	"context"
	"testing"
)

func TestSuspended(t *testing.T) {
	d := TestDB(t)
	mustExec(t, context.Background(), d, `INSERT INTO suspended (account_id) VALUES ('a')`)
	for account, want := range map[string]bool{"a": true, "b": false} {
		if got, err := d.Suspended(context.Background(), account); err != nil || got != want {
			t.Errorf("Suspended(%s) = %v, %v, want %v", account, got, err, want)
		}
	}
}

func TestSuspendAndUnsuspend(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	row := func(reason string) int {
		return TestCount(t, d, `SELECT count(*) FROM suspended WHERE account_id = 'a' AND reason = $1
			AND suspended_at < now() - interval '1 hour'`, reason)
	}
	must(t, d.Suspend(ctx, "a", "first"))
	mustExec(t, ctx, d, `UPDATE suspended SET suspended_at = now() - interval '1 day'`)
	must(t, d.Suspend(ctx, "a", "second"))
	if row("second") != 1 {
		t.Error("a second Suspend does not change the reason only")
	}
	must(t, d.Unsuspend(ctx, "a"))
	must(t, d.Unsuspend(ctx, "a"))
	if suspended, err := d.Suspended(ctx, "a"); err != nil || suspended {
		t.Errorf("Suspended = %v, %v, want false", suspended, err)
	}
}

// A suspension that comes while keys are written waits for that, and so does its caller.
func TestHoldSuspensions(t *testing.T) {
	d, ctx := TestDB(t), context.Background()
	must(t, d.Suspend(ctx, "b", ""))
	suspended := make(chan error, 1)
	err := d.Txn(ctx, func(ctx context.Context) error {
		must(t, d.HoldSuspensions(ctx))
		if is, err := d.Suspended(ctx, "b"); err != nil || !is {
			t.Errorf("suspended = %v, %v", is, err)
		}
		go func() { suspended <- d.Suspend(context.Background(), "a", "") }()
		TestWaitForLockWaiter(t, d, "relation")
		if is, err := d.Suspended(ctx, "a"); err != nil || is {
			t.Errorf("suspended = %v, %v, want not yet", is, err)
		}
		return nil
	})
	must(t, err)
	must(t, <-suspended)
}
