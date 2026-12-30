package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

// mustBind binds account to aci and fails the test when that is refused.
func mustBind(t *testing.T, d *DB, account string, aci uuid.UUID) {
	t.Helper()
	if err := d.Bind(context.Background(), Binding{AccountID: account, ACI: aci, DeviceID: 2}); err != nil {
		t.Fatalf("Bind %s: %v", account, err)
	}
}

func mustByAccount(t *testing.T, d *DB, account string) Binding {
	t.Helper()
	b, err := d.ByAccount(context.Background(), account)
	if err != nil {
		t.Fatalf("ByAccount %s: %v", account, err)
	}
	return *b
}

func TestBind(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	mustBind(t, d, "a", aci)

	b := mustByAccount(t, d, "a")
	if b.AccountID != "a" || b.ACI != aci || b.DeviceID != 2 {
		t.Errorf("binding = %+v", b)
	}
	if since := time.Since(b.PairedAt); since < -time.Minute || since > time.Minute {
		t.Errorf("paired at %v, want now", b.PairedAt)
	}
	if b.ReadyAt != nil || b.ConfirmedAt != nil || b.LoggedOutAt != nil {
		t.Errorf("a new binding is not ready, confirmed or logged out: %+v", b)
	}
	byACI, err := d.ByACI(context.Background(), aci)
	if err != nil || byACI.AccountID != "a" {
		t.Errorf("ByACI = %+v, %v", byACI, err)
	}
}

func TestBindKeepsAGivenPairingTime(t *testing.T) {
	d := TestDB(t)
	paired := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC)
	if err := d.Bind(context.Background(), Binding{AccountID: "a", ACI: uuid.New(), DeviceID: 2, PairedAt: paired}); err != nil {
		t.Fatal(err)
	}
	if got := mustByAccount(t, d, "a").PairedAt; !got.Equal(paired) {
		t.Errorf("paired at %v, want %v", got, paired)
	}
}

func TestBindTakenACI(t *testing.T) {
	d := TestDB(t)
	aci := uuid.New()
	mustBind(t, d, "a", aci)
	before := mustByAccount(t, d, "a")

	err := d.Bind(context.Background(), Binding{AccountID: "b", ACI: aci, DeviceID: 3})
	if !errors.Is(err, ErrACITaken) {
		t.Fatalf("Bind = %v, want ErrACITaken", err)
	}
	if after := mustByAccount(t, d, "a"); after != before {
		t.Errorf("first binding changed: %+v, was %+v", after, before)
	}
	if _, err := d.ByAccount(context.Background(), "b"); !errors.Is(err, ErrNoBinding) {
		t.Errorf("ByAccount b = %v, want ErrNoBinding", err)
	}
}

func TestBindSameAccountAgain(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	aci := uuid.New()
	old := time.Now().Add(-time.Hour)
	if err := d.Bind(ctx, Binding{AccountID: "a", ACI: aci, DeviceID: 2, PairedAt: old}); err != nil {
		t.Fatal(err)
	}
	for _, mark := range []func(context.Context, string) error{d.MarkReady, d.Confirm, d.MarkLoggedOut} {
		if err := mark(ctx, "a"); err != nil {
			t.Fatal(err)
		}
	}
	confirmed := *mustByAccount(t, d, "a").ConfirmedAt

	if err := d.Bind(ctx, Binding{AccountID: "a", ACI: aci, DeviceID: 3}); err != nil {
		t.Fatalf("Bind again: %v", err)
	}
	b := mustByAccount(t, d, "a")
	if b.DeviceID != 3 || !b.PairedAt.After(old.Add(time.Minute)) {
		t.Errorf("device id and pairing time are not updated: %+v", b)
	}
	if b.LoggedOutAt != nil || b.ReadyAt != nil {
		t.Errorf("logged out and ready marks are not cleared: %+v", b)
	}
	if b.ConfirmedAt == nil || !b.ConfirmedAt.Equal(confirmed) {
		t.Errorf("confirmed at %v, want it kept at %v", b.ConfirmedAt, confirmed)
	}
}

func TestBindAccountOfAnotherACIRefused(t *testing.T) {
	d := TestDB(t)
	mustBind(t, d, "a", uuid.New())
	mustBind(t, d, "b", uuid.New())
	before := mustByAccount(t, d, "a")

	// Both a free ACI and one that another account holds.
	for _, aci := range []uuid.UUID{uuid.New(), mustByAccount(t, d, "b").ACI} {
		err := d.Bind(context.Background(), Binding{AccountID: "a", ACI: aci, DeviceID: 9})
		if !errors.Is(err, ErrOtherAccount) {
			t.Fatalf("Bind = %v, want ErrOtherAccount", err)
		}
		if after := mustByAccount(t, d, "a"); after != before {
			t.Errorf("binding changed: %+v, was %+v", after, before)
		}
	}
}

func TestMarksKeepTheirFirstTime(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "a", uuid.New())
	marks := []func(context.Context, string) error{d.MarkReady, d.Confirm, d.MarkLoggedOut}
	for _, mark := range marks {
		if err := mark(ctx, "a"); err != nil {
			t.Fatal(err)
		}
	}
	first := mustByAccount(t, d, "a")
	if first.ReadyAt == nil || first.ConfirmedAt == nil || first.LoggedOutAt == nil {
		t.Fatalf("marks not set: %+v", first)
	}
	for _, mark := range marks {
		if err := mark(ctx, "a"); err != nil {
			t.Fatalf("second time: %v", err)
		}
	}
	again := mustByAccount(t, d, "a")
	if !again.ReadyAt.Equal(*first.ReadyAt) || !again.ConfirmedAt.Equal(*first.ConfirmedAt) ||
		!again.LoggedOutAt.Equal(*first.LoggedOutAt) {
		t.Errorf("times moved: %+v, was %+v", again, first)
	}
}

func TestNoBinding(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	if _, err := d.ByAccount(ctx, "a"); !errors.Is(err, ErrNoBinding) {
		t.Errorf("ByAccount = %v, want ErrNoBinding", err)
	}
	if _, err := d.ByACI(ctx, uuid.New()); !errors.Is(err, ErrNoBinding) {
		t.Errorf("ByACI = %v, want ErrNoBinding", err)
	}
	for name, mark := range map[string]func(context.Context, string) error{
		"MarkReady": d.MarkReady, "Confirm": d.Confirm, "MarkLoggedOut": d.MarkLoggedOut,
	} {
		if err := mark(ctx, "a"); !errors.Is(err, ErrNoBinding) {
			t.Errorf("%s = %v, want ErrNoBinding", name, err)
		}
	}
	if err := d.Unbind(ctx, "a"); err != nil {
		t.Errorf("Unbind of nothing = %v, want nil", err)
	}
}

func TestListAndUnbind(t *testing.T) {
	ctx := context.Background()
	d := TestDB(t)
	mustBind(t, d, "b", uuid.New())
	mustBind(t, d, "a", uuid.New())
	accounts := func() (out string) {
		list, err := d.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range list {
			out += b.AccountID
		}
		return out
	}
	if got := accounts(); got != "ab" {
		t.Errorf("List = %q, want ab", got)
	}
	if err := d.Unbind(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := accounts(); got != "b" {
		t.Errorf("List after Unbind = %q, want b", got)
	}
}
