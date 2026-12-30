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
