package signal

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

const (
	askedNumber, askedDigits = "+10000000001", uint64(10000000001)
	otherNumber              = "+10000000002"
)

// directory plays Signal's contact discovery for one number: it always tells the PNI, and the
// ACI to whoever sends it together with the access key of its owner.
type directory struct {
	pni   uuid.UUID
	owner signalmeow.ACIAccessKey
	// asked has the people of every question.
	asked [][]uuid.UUID
	// fail, if set, is asked for an error of the question with this index.
	fail func(question int) error
	// meanwhile, if set, is called once while a question is on its way.
	meanwhile func()
}

func (d *directory) lookup(
	_ context.Context, people []signalmeow.ACIAccessKey, numbers ...uint64,
) (signalmeow.ContactDiscoveryResponse, error) {
	var ids []uuid.UUID
	entry := signalmeow.CDSResponseEntry{PNI: d.pni}
	for _, person := range people {
		ids = append(ids, person.ACI)
		if person == d.owner {
			entry.ACI = person.ACI
		}
	}
	d.asked = append(d.asked, ids)
	if meanwhile := d.meanwhile; meanwhile != nil {
		d.meanwhile = nil
		meanwhile()
	}
	if d.fail != nil {
		if err := d.fail(len(d.asked) - 1); err != nil {
			return nil, err
		}
	}
	if len(numbers) != 1 || numbers[0] != askedDigits || d.pni == uuid.Nil {
		return signalmeow.ContactDiscoveryResponse{}, nil
	}
	return signalmeow.ContactDiscoveryResponse{askedDigits: entry}, nil
}

type resolveRig struct {
	*clientRig
	*directory
	client *libClient
}

func newResolveRig(t *testing.T) *resolveRig {
	t.Helper()
	r := newClientRig(t)
	rig := &resolveRig{clientRig: r, directory: &directory{pni: uuid.New()}, client: r.client(t)}
	rig.client.lookup = rig.directory.lookup
	t.Cleanup(func() {
		stop(t, rig.client)
		for _, private := range []string{"0000000001", "0000000002", rig.pni.String(), rig.owner.ACI.String(), "Name of"} {
			if strings.Contains(r.logs.String(), private) {
				t.Errorf("the log has %q: %s", private, r.logs)
			}
		}
	})
	return rig
}

func (r *resolveRig) people() signalstore.RecipientStore { return r.device.RecipientStore }

// knows stores somebody, and returns them with their access key.
func (r *resolveRig) knows(t *testing.T, name, number string, pni uuid.UUID, withKey bool) signalmeow.ACIAccessKey {
	t.Helper()
	p := types.Recipient{ACI: uuid.New(), PNI: pni, E164: number, ContactName: "Name of " + name}
	key := libsignalgo.ProfileKey{1}
	copy(key[1:], p.ACI[:])
	if withKey {
		p.Profile.Key = key
	}
	must(t, r.people().StoreRecipient(context.Background(), &p))
	access, err := key.DeriveAccessKey()
	must(t, err)
	return signalmeow.ACIAccessKey{ACI: p.ACI, AccessKey: *access}
}

func (r *resolveRig) want(t *testing.T, want Resolved, asked ...[]uuid.UUID) {
	t.Helper()
	r.asked = nil
	got, err := r.client.Resolve(context.Background(), askedNumber)
	if err != nil || got != want {
		t.Errorf("Resolve = %+v, %v, want %+v", got, err, want)
	}
	if !reflect.DeepEqual(r.asked, asked) {
		t.Errorf("asked about %v, want %v", r.asked, asked)
	}
}

// wantStored checks what is stored of somebody, by ACI or else by PNI.
func (r *resolveRig) wantStored(t *testing.T, aci, pni uuid.UUID, number, name string) {
	t.Helper()
	by := pni
	if aci != uuid.Nil {
		by = uuid.Nil
	}
	got, err := r.people().LoadAndUpdateRecipient(context.Background(), aci, by, nil)
	must(t, err)
	if got.ACI != aci || got.PNI != pni || got.E164 != number || got.ContactName != name {
		t.Errorf("stored: ACI %v, PNI %v, %q, %q, want %v, %v, %q, %q", got.ACI, got.PNI, got.E164, got.ContactName, aci, pni, number, name)
	}
}

func byACI(aci uuid.UUID) Resolved { return Resolved{Chat: "signal:u:" + aci.String()} }
func byPNI(pni uuid.UUID) Resolved { return Resolved{Chat: "signal:u:PNI:" + pni.String()} }

func notConfirmed(pni, aci uuid.UUID) Resolved {
	r := byPNI(pni)
	r.NotConfirmed = aci
	return r
}

func TestResolveConfirmed(t *testing.T) {
	r := newResolveRig(t)
	r.owner = r.knows(t, "owner", askedNumber, uuid.Nil, true)
	r.want(t, byACI(r.owner.ACI), []uuid.UUID{r.owner.ACI})
	r.wantStored(t, r.owner.ACI, r.pni, askedNumber, "Name of owner")
}

// The number belongs to somebody else now, and its PNI with it.
func TestResolveNumberHasPassedOn(t *testing.T) {
	r, ctx := newResolveRig(t), context.Background()
	former := r.knows(t, "former", askedNumber, r.pni, true)
	r.owner = signalmeow.ACIAccessKey{ACI: uuid.New()}
	r.want(t, notConfirmed(r.pni, former.ACI), []uuid.UUID{former.ACI})
	// Sending to the PNI needs the number, and the name of the former owner is not theirs.
	r.wantStored(t, uuid.Nil, r.pni, askedNumber, "")
	r.wantStored(t, former.ACI, uuid.Nil, askedNumber, "Name of former")
	r.want(t, notConfirmed(r.pni, former.ACI), []uuid.UUID{former.ACI})

	// The new owner answers, and proves that the PNI is theirs.
	_, err := r.people().LoadAndUpdateRecipient(ctx, r.owner.ACI, r.pni, nil)
	must(t, err)
	r.wantStored(t, r.owner.ACI, r.pni, askedNumber, "")
	r.wantStored(t, former.ACI, uuid.Nil, askedNumber, "Name of former")
}

// The access key that is stored can be an old one of the right person.
func TestResolveConfirmedLater(t *testing.T) {
	r := newResolveRig(t)
	person := r.knows(t, "person", askedNumber, r.pni, true)
	r.owner = signalmeow.ACIAccessKey{ACI: person.ACI}
	r.want(t, notConfirmed(r.pni, person.ACI), []uuid.UUID{person.ACI})
	r.owner = person
	r.want(t, byACI(person.ACI), []uuid.UUID{person.ACI})
	r.wantStored(t, person.ACI, r.pni, askedNumber, "Name of person")
}

// Who is linked with the PNI only is known after the first answer.
func TestResolveLinkedByPNIOnly(t *testing.T) {
	for name, number := range map[string]string{"no number": "", "another number": otherNumber} {
		t.Run(name, func(t *testing.T) {
			r := newResolveRig(t)
			r.owner = r.knows(t, "owner", number, r.pni, true)
			r.want(t, byACI(r.owner.ACI), nil, []uuid.UUID{r.owner.ACI})
			r.wantStored(t, r.owner.ACI, r.pni, askedNumber, "Name of owner")
			r.want(t, byACI(r.owner.ACI), []uuid.UUID{r.owner.ACI}) // the number is stored now
		})
	}
	t.Run("not confirmed", func(t *testing.T) {
		r := newResolveRig(t)
		former := r.knows(t, "former", otherNumber, r.pni, true)
		r.want(t, notConfirmed(r.pni, former.ACI), nil, []uuid.UUID{former.ACI})
		r.wantStored(t, former.ACI, uuid.Nil, otherNumber, "Name of former")
		r.wantStored(t, uuid.Nil, r.pni, askedNumber, "")
		r.want(t, byPNI(r.pni), nil) // nobody is linked any more
	})
}

func TestResolveSecondQuestionFails(t *testing.T) {
	r := newResolveRig(t)
	person := r.knows(t, "person", otherNumber, r.pni, true)
	r.fail = func(question int) error {
		if question == 1 {
			return signalmeow.ContactDiscoveryRateLimitError{RetryAfter: time.Minute}
		}
		return nil
	}
	var limited *RateLimited
	if got, err := r.client.Resolve(context.Background(), askedNumber); !errors.As(err, &limited) || limited.RetryAfter != time.Minute || got != (Resolved{}) {
		t.Errorf("Resolve = %+v, %v, want a rate limit", got, err)
	}
	r.wantStored(t, person.ACI, r.pni, otherNumber, "Name of person")
}

// Without a profile key Signal cannot be asked, and nothing it has not said is told.
func TestResolveWithoutProfileKey(t *testing.T) {
	r := newResolveRig(t)
	person := r.knows(t, "person", askedNumber, r.pni, false)
	r.want(t, byPNI(r.pni), nil)
	r.wantStored(t, person.ACI, uuid.Nil, askedNumber, "Name of person")
	r.wantStored(t, uuid.Nil, r.pni, askedNumber, "")
}

func TestResolveTwoHaveHadTheNumber(t *testing.T) {
	r := newResolveRig(t)
	former := r.knows(t, "former", askedNumber, r.pni, true)
	r.owner = r.knows(t, "owner", askedNumber, uuid.New(), true) // with the PNI of an older number
	both := []uuid.UUID{former.ACI, r.owner.ACI}
	if former.ACI.String() > r.owner.ACI.String() {
		both = []uuid.UUID{r.owner.ACI, former.ACI}
	}
	r.want(t, byACI(r.owner.ACI), both)
	r.wantStored(t, r.owner.ACI, r.pni, askedNumber, "Name of owner")
	r.wantStored(t, former.ACI, uuid.Nil, "", "Name of former") // it is certain that it is not theirs
	r.want(t, byACI(r.owner.ACI), []uuid.UUID{r.owner.ACI})
}

func TestResolveNeitherIsConfirmed(t *testing.T) {
	r := newResolveRig(t)
	one, linked := r.knows(t, "one", askedNumber, uuid.Nil, true), r.knows(t, "linked", askedNumber, r.pni, true)
	both := []uuid.UUID{one.ACI, linked.ACI}
	if one.ACI.String() > linked.ACI.String() {
		both = []uuid.UUID{linked.ACI, one.ACI}
	}
	r.want(t, notConfirmed(r.pni, linked.ACI), both)
	r.wantStored(t, one.ACI, uuid.Nil, askedNumber, "Name of one")
	r.wantStored(t, linked.ACI, uuid.Nil, askedNumber, "Name of linked")
}

// While Signal is asked, the new owner proves that the PNI is theirs.
func TestResolveProofArrivesMeanwhile(t *testing.T) {
	prove := func(t *testing.T, r *resolveRig, aci uuid.UUID) func() {
		return func() {
			_, err := r.people().LoadAndUpdateRecipient(context.Background(), aci, r.pni, nil)
			must(t, err)
		}
	}
	t.Run("without a key", func(t *testing.T) {
		r := newResolveRig(t)
		former := r.knows(t, "former", askedNumber, uuid.Nil, true)
		owner := r.knows(t, "owner", "", uuid.Nil, false)
		r.meanwhile = prove(t, r, owner.ACI)
		r.want(t, notConfirmed(r.pni, former.ACI), []uuid.UUID{former.ACI})
		r.wantStored(t, owner.ACI, r.pni, askedNumber, "Name of owner")
		r.wantStored(t, former.ACI, uuid.Nil, askedNumber, "Name of former")
	})
	t.Run("with a key", func(t *testing.T) {
		r := newResolveRig(t)
		former := r.knows(t, "former", askedNumber, uuid.Nil, true)
		r.owner = r.knows(t, "owner", "", uuid.Nil, true)
		r.meanwhile = prove(t, r, r.owner.ACI)
		r.want(t, byACI(r.owner.ACI), []uuid.UUID{former.ACI}, []uuid.UUID{r.owner.ACI})
		r.wantStored(t, r.owner.ACI, r.pni, askedNumber, "Name of owner")
		r.wantStored(t, former.ACI, uuid.Nil, "", "Name of former")
	})
	t.Run("of somebody else than is confirmed", func(t *testing.T) {
		r := newResolveRig(t)
		r.owner = r.knows(t, "owner", askedNumber, uuid.Nil, true)
		other := r.knows(t, "other", "", uuid.Nil, true)
		r.meanwhile = prove(t, r, other.ACI)
		r.want(t, byACI(r.owner.ACI), []uuid.UUID{r.owner.ACI})
		r.wantStored(t, other.ACI, r.pni, "", "Name of other")
		r.wantStored(t, r.owner.ACI, uuid.Nil, askedNumber, "Name of owner")
	})
}

func TestResolveStranger(t *testing.T) {
	r := newResolveRig(t)
	r.want(t, byPNI(r.pni), nil)
	r.wantStored(t, uuid.Nil, r.pni, askedNumber, "")
	r.want(t, byPNI(r.pni), nil)
}

func TestResolveNotOnSignal(t *testing.T) {
	r := newResolveRig(t)
	pni := r.pni
	person := r.knows(t, "person", askedNumber, pni, true)
	r.pni = uuid.Nil
	if got, err := r.client.Resolve(context.Background(), askedNumber); !errors.Is(err, ErrNotOnSignal) || got != (Resolved{}) {
		t.Errorf("Resolve = %+v, %v, want ErrNotOnSignal", got, err)
	}
	if len(r.asked) != 1 {
		t.Errorf("asked %d times, want once", len(r.asked))
	}
	r.wantStored(t, person.ACI, pni, askedNumber, "Name of person")
	r.pni = pni // for the look at the log
}

// The account knows itself: Signal is not asked, and may not find it either.
func TestResolveOwnNumber(t *testing.T) {
	r := newResolveRig(t)
	r.pni = uuid.Nil
	if got, err := r.client.Resolve(context.Background(), r.device.Number); err != nil || got != byACI(r.device.ACI) {
		t.Errorf("Resolve = %+v, %v, want the account itself", got, err)
	}
	if len(r.asked) != 0 {
		t.Errorf("asked %d times, want that nobody is asked", len(r.asked))
	}
	r.wantStored(t, r.device.ACI, r.device.PNI, r.device.Number, "")
	r.pni = uuid.New() // for the look at the log
}

// Two numbers can have one PNI, when a country has changed the form of its numbers. Nothing can
// be sent to the account's own.
func TestResolveOwnPNI(t *testing.T) {
	r := newResolveRig(t)
	r.pni = r.device.PNI
	r.want(t, byACI(r.device.ACI), nil)
}

// The ordinary case: somebody has written, and their message has brought their profile key.
func TestResolveWhoeverHasWritten(t *testing.T) {
	r := newClientRig(t)
	_, err := r.device.RecipientStore.UpdateRecipientE164(context.Background(), r.peer.ACI, uuid.Nil, askedNumber)
	must(t, err)
	key := libsignalgo.ProfileKey{1, 2, 3}
	access, err := key.DeriveAccessKey()
	must(t, err)
	d := &directory{pni: r.peer.PNI, owner: signalmeow.ACIAccessKey{ACI: r.peer.ACI, AccessKey: *access}}
	c, conn, _ := r.connect(t)
	c.lookup = d.lookup
	ask := func(want Resolved) {
		t.Helper()
		if got, err := c.Resolve(context.Background(), askedNumber); err != nil || got != want {
			t.Errorf("Resolve = %+v, %v, want %+v", got, err, want)
		}
	}
	ask(byPNI(r.peer.PNI)) // only in the address book so far

	message := text("hello")
	message.GetDataMessage().ProfileKey = key[:]
	conn.deliver(encrypt(t, r.peer, r.device, message))
	waitFor(t, r.server.confirmed, "the confirmation")
	ask(byACI(r.peer.ACI))
}

func TestLookupRequest(t *testing.T) {
	a, b := uuid.MustParse(peerACI), uuid.MustParse(thirdACI)
	request := signalmeow.NewContactDiscoveryRequest([]signalmeow.ACIAccessKey{
		{ACI: a, AccessKey: libsignalgo.AccessKey{1, 15: 2}}, {ACI: b, AccessKey: libsignalgo.AccessKey{3, 15: 4}},
	}, 1, 0x0102030405060708)
	pairs := string(a[:]) + "\x01" + strings.Repeat("\x00", 14) + "\x02" + string(b[:]) + "\x03" + strings.Repeat("\x00", 14) + "\x04"
	if got := string(request.AciUakPairs); got != pairs {
		t.Errorf("pairs = %x, want %x", got, pairs)
	}
	if got := string(request.NewE164S); got != "\x00\x00\x00\x00\x00\x00\x00\x01\x01\x02\x03\x04\x05\x06\x07\x08" {
		t.Errorf("numbers = %x", got)
	}
	if request := signalmeow.NewContactDiscoveryRequest(nil, 1); request.AciUakPairs != nil || request.PrevE164S != nil || request.Token != nil {
		t.Errorf("request = %v, want the number only", request)
	}
}
