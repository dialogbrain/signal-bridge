package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestSelfAndPerson(t *testing.T) {
	ctx, d := context.Background(), TestDB(t)
	device := testDevice(t)
	must(t, d.Signal().PutDevice(ctx, device))
	if _, err := d.Self(ctx, "a"); !errors.Is(err, ErrNoBinding) {
		t.Errorf("Self without a link: %v, want ErrNoBinding", err)
	}
	mustBind(t, d, "a", device.ACI)
	if got, err := d.Self(ctx, "a"); err != nil || got != (Person{ACI: device.ACI, PNI: device.PNI, Number: device.Number}) {
		t.Errorf("Self = %+v, %v", got, err)
	}

	both := Person{ACI: uuid.New(), PNI: uuid.New(), Number: "+10000000001"}
	onlyPNI := Person{PNI: uuid.New(), Number: "+10000000002"}
	onlyACI := Person{ACI: uuid.New()}
	keys, err := d.Signal().DeviceByACI(ctx, device.ACI)
	must(t, err)
	for _, p := range []Person{both, onlyPNI, onlyACI} {
		_, err := keys.RecipientStore.UpdateRecipientE164(ctx, p.ACI, p.PNI, p.Number)
		must(t, err)
	}
	stranger := uuid.New()
	before := TestCount(t, d, `SELECT count(*) FROM signalmeow_recipients`)
	for name, c := range map[string]struct {
		aci, pni, account uuid.UUID
		want              Person
	}{
		"by ACI":             {aci: both.ACI, want: both},
		"by PNI":             {pni: both.PNI, want: both},
		"by both":            {aci: both.ACI, pni: both.PNI, want: both},
		"without an ACI":     {pni: onlyPNI.PNI, want: onlyPNI},
		"without the rest":   {aci: onlyACI.ACI, want: onlyACI},
		"nobody":             {},
		"a stranger":         {aci: stranger},
		"of another account": {aci: both.ACI, account: stranger},
	} {
		account := device.ACI
		if c.account != uuid.Nil {
			account = c.account
		}
		if got, err := d.Person(ctx, account, c.aci, c.pni); err != nil || got != c.want {
			t.Errorf("%s: %+v, %v, want %+v", name, got, err, c.want)
		}
	}
	if n := TestCount(t, d, `SELECT count(*) FROM signalmeow_recipients`); n != before {
		t.Errorf("%d people stored, want %d: a look changes nothing", n, before)
	}
	must(t, d.Close())
	if _, err := d.Person(ctx, device.ACI, both.ACI, uuid.Nil); err == nil {
		t.Error("no error without a database")
	}
}
