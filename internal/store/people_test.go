package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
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

// A PNI stays with its number, and so gets another owner when the number does. The library must
// not take the two for one person.
func TestPNIPassesToAnotherACI(t *testing.T) {
	type person struct {
		pni          uuid.UUID
		number, name string
	}
	pni, older := uuid.New(), uuid.New()
	for name, before := range map[string]*person{
		"a stranger": nil, "somebody known": {name: "owner"}, "with an older PNI": {pni: older, number: "+10000000002", name: "owner"},
	} {
		t.Run(name, func(t *testing.T) {
			// Which of the two rows is read first must not matter.
			for _, formerFirst := range []bool{true, false} {
				ctx, d := context.Background(), TestDB(t)
				device := testDevice(t)
				must(t, d.Signal().PutDevice(ctx, device))
				keys, err := d.Signal().DeviceByACI(ctx, device.ACI)
				must(t, err)
				people := keys.RecipientStore
				former, owner := uuid.New(), uuid.New()
				put := func(aci uuid.UUID, p person) {
					r := types.Recipient{ACI: aci, PNI: p.pni, E164: p.number, ContactName: p.name}
					r.Profile.Key = libsignalgo.ProfileKey(append(aci[:], aci[:]...))
					must(t, people.StoreRecipient(ctx, &r))
				}
				if formerFirst {
					put(former, person{pni, "+10000000001", "former"})
				}
				if before != nil {
					put(owner, *before)
				}
				if !formerFirst {
					put(former, person{pni, "+10000000001", "former"})
				}
				got, err := people.LoadAndUpdateRecipient(ctx, owner, pni, func(r *types.Recipient) (bool, error) {
					if r.ACI != owner || r.PNI != pni {
						t.Errorf("updated %v with the PNI %v, want the owner", r.ACI, r.PNI)
					}
					return false, nil
				})
				if err != nil || got.ACI != owner || got.PNI != pni {
					t.Errorf("the owner = %+v, %v", got, err)
				}
				want := person{pni: pni}
				if before != nil {
					want.number, want.name = before.number, before.name
				}
				for aci, want := range map[uuid.UUID]person{owner: want, former: {uuid.Nil, "+10000000001", "former"}} {
					r, err := people.LoadAndUpdateRecipient(ctx, aci, uuid.Nil, nil)
					must(t, err)
					if got := (person{r.PNI, r.E164, r.ContactName}); got != want {
						t.Errorf("stored %+v, want %+v", got, want)
					}
					if hasKey := !r.Profile.Key.IsEmpty(); hasKey != (want.name != "") || hasKey && r.Profile.Key[0] != aci[0] {
						t.Errorf("%q has the profile key of somebody else", want.name)
					}
				}
			}
		})
	}
}

// A row without an ACI is the same person, as ever.
func TestPNIRowJoinsItsACI(t *testing.T) {
	ctx, d := context.Background(), TestDB(t)
	device := testDevice(t)
	must(t, d.Signal().PutDevice(ctx, device))
	keys, err := d.Signal().DeviceByACI(ctx, device.ACI)
	must(t, err)
	aci, pni := uuid.New(), uuid.New()
	must(t, keys.RecipientStore.StoreRecipient(ctx, &types.Recipient{PNI: pni, E164: "+10000000001", ContactName: "name"}))
	must(t, keys.RecipientStore.StoreRecipient(ctx, &types.Recipient{ACI: aci}))
	got, err := keys.RecipientStore.LoadAndUpdateRecipient(ctx, aci, pni, nil)
	if err != nil || got.ACI != aci || got.PNI != pni || got.E164 != "+10000000001" || got.ContactName != "name" {
		t.Errorf("joined = %+v, %v", got, err)
	}
	if n := TestCount(t, d, `SELECT count(*) FROM signalmeow_recipients`); n != 1 {
		t.Errorf("%d rows, want 1", n)
	}
}
