package signal

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// groupServer plays Signal's storage of one group. What stands for the credential of a person
// is their ACI.
type groupServer struct {
	t      *testing.T
	params libsignalgo.GroupSecretParams
	key    types.SerializedGroupMasterKey

	mu    sync.Mutex
	group signalmeow.Group
	// hasKey has those whose profile key the account knows.
	hasKey map[uuid.UUID]bool
	// keyFails is what asking for a credential ends with.
	keyFails error
	patches  int
	// before is called before a change is made, with its number, and after when it was: an error
	// is the answer.
	before, after func(patch int) error
	fetchFails    error
}

func (s *groupServer) fetch(context.Context, types.GroupIdentifier) (*signalmeow.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fetchFails != nil {
		return nil, s.fetchFails
	}
	g := s.group
	g.Members, g.PendingMembers = slices.Clone(g.Members), slices.Clone(g.PendingMembers)
	return &g, nil
}

func (s *groupServer) presentation(_ context.Context, aci uuid.UUID, _ libsignalgo.GroupSecretParams) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.keyFails != nil {
		return nil, s.keyFails
	} else if !s.hasKey[aci] {
		return nil, signalmeow.ErrNoCredential
	}
	return aci[:], nil
}

func (s *groupServer) patch(
	_ context.Context, actions *signalpb.GroupChange_Actions, key types.SerializedGroupMasterKey,
) (*signalpb.GroupChangeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.patches++
	if s.before != nil {
		if err := s.before(s.patches); err != nil {
			return nil, err
		}
	}
	if key != s.key {
		s.t.Errorf("master key %q", key)
	}
	if actions.Version != s.group.Revision+1 {
		return nil, signalmeow.ContactManifestMismatchError
	}
	if len(actions.AddMembers)+len(actions.AddMembersPendingProfileKey) != 1 {
		s.t.Errorf("actions = %v, want one person", actions)
	}
	s.group.Revision++
	for _, add := range actions.AddMembers {
		if add.Added.Role != signalpb.Member_DEFAULT {
			s.t.Errorf("added as %v", add.Added.Role)
		}
		s.group.Members = append(s.group.Members, &signalmeow.GroupMember{ACI: uuid.UUID(add.Added.Presentation), Role: signalmeow.GroupMember_DEFAULT})
	}
	for _, invite := range actions.AddMembersPendingProfileKey {
		who, err := s.params.DecryptServiceID(libsignalgo.UUIDCiphertext(invite.Added.Member.UserId))
		must(s.t, err)
		s.group.PendingMembers = append(s.group.PendingMembers, &signalmeow.PendingMember{ServiceID: who})
	}
	if s.after != nil {
		if err := s.after(s.patches); err != nil {
			return nil, err
		}
	}
	return &signalpb.GroupChangeResponse{GroupChange: &signalpb.GroupChange{Actions: []byte("signed")}}, nil
}

type memberRig struct {
	*clientRig
	*directory
	storage *groupServer
	client  *libClient
	gid     string
	// The statuses of the answers about an account and to a message, unless 0.
	accountStatus, messageStatus, keysStatus atomic.Uint32
	bodies                                   atomic.Pointer[func(request, []byte)]
}

func (r *memberRig) setBodies(f func(request, []byte)) { r.bodies.Store(&f) }

// newMemberRig has a group at revision 7 with the account as an admin, and nobody else. connected
// says whether the client needs Signal's other server.
func newMemberRig(t *testing.T, connected bool) *memberRig {
	t.Helper()
	r := &memberRig{clientRig: newClientRig(t), directory: &directory{pni: uuid.New()}}
	r.clientRig.server.answer = func(q request) (uint32, string) {
		if q.verb == http.MethodHead && strings.HasPrefix(q.path, "/v1/accounts/account/") {
			return cmp.Or(r.accountStatus.Load(), 200), ""
		} else if status := r.messageStatus.Load(); status != 0 && strings.HasPrefix(q.path, "/v1/messages/") {
			return status, "{}"
		} else if status := r.keysStatus.Load(); status != 0 && strings.HasPrefix(q.path, "/v2/keys/") {
			return status, "{}"
		}
		return answer(q)
	}
	r.clientRig.server.bodies = func(q request, body []byte) {
		if f := r.bodies.Load(); f != nil {
			(*f)(q, body)
		}
	}
	if connected {
		introduce(t, r.device, r.peer)
		r.client, _, _ = r.connect(t)
	} else {
		r.client = r.clientRig.client(t)
		t.Cleanup(func() { stop(t, r.client) })
	}
	r.client.lookup = r.directory.lookup
	master := libsignalgo.GroupMasterKey{1, 2, 3}
	params, err := master.SecretParams()
	must(t, err)
	id, err := master.GroupIdentifier()
	must(t, err)
	r.gid = id.String()
	key := types.SerializedGroupMasterKey(base64.StdEncoding.EncodeToString(master[:]))
	r.storage = &groupServer{t: t, params: params, key: key, hasKey: map[uuid.UUID]bool{}, group: signalmeow.Group{
		GroupMasterKey: key, GroupIdentifier: types.GroupIdentifier(r.gid), Revision: 7,
		AccessControl: &signalmeow.GroupAccessControl{Members: signalmeow.AccessControl_ADMINISTRATOR},
		Members:       []*signalmeow.GroupMember{{ACI: r.device.ACI, Role: signalmeow.GroupMember_ADMINISTRATOR}},
	}}
	r.client.lib.GroupServer = signalmeow.GroupServer{Fetch: r.storage.fetch, Presentation: r.storage.presentation, Patch: r.storage.patch}
	return r
}

func always() bool { return true }

func (r *memberRig) add(who Newcomer) (Membership, *Addition, error) {
	a, err := r.client.AddMember(context.Background(), r.gid, who, always)
	if err != nil {
		return Membership{}, nil, err
	}
	return a.Membership(), a, nil
}

func (r *memberRig) want(t *testing.T, who Newcomer, want Membership, patches int) {
	t.Helper()
	r.storage.patches = 0
	got, _, err := r.add(who)
	if err != nil || got != want || r.storage.patches != patches {
		t.Errorf("AddMember = %+v, %v after %d changes, want %+v after %d", got, err, r.storage.patches, want, patches)
	}
}

func (r *memberRig) wantError(t *testing.T, who Newcomer, want error, patches int) {
	t.Helper()
	r.storage.patches = 0
	before := r.ids()
	if got, _, err := r.add(who); !errors.Is(err, want) || r.storage.patches != patches {
		t.Errorf("AddMember = %+v, %v after %d changes, want %v after %d", got, err, r.storage.patches, want, patches)
	}
	if now := r.ids(); !slices.Equal(now, before) {
		t.Errorf("the group has %v, want %v", now, before)
	}
}

// ids are everybody in the group, and then who is invited.
func (r *memberRig) ids() []string {
	var ids []string
	for _, m := range r.storage.group.Members {
		ids = append(ids, m.ACI.String())
	}
	for _, p := range r.storage.group.PendingMembers {
		ids = append(ids, "invited "+p.ServiceID.String())
	}
	return ids
}

func (r *memberRig) wantIDs(t *testing.T, want ...string) {
	t.Helper()
	if got := r.ids(); !slices.Equal(got, append([]string{r.device.ACI.String()}, want...)) {
		t.Errorf("the group has %v, want the account and %v", got, want)
	}
}

// known stores somebody with the number, as the owner of it.
func (r *memberRig) known(t *testing.T) uuid.UUID {
	t.Helper()
	p := types.Recipient{ACI: uuid.New(), E164: askedNumber}
	p.Profile.Key = libsignalgo.ProfileKey{9}
	must(t, r.device.RecipientStore.StoreRecipient(context.Background(), &p))
	access, err := p.Profile.Key.DeriveAccessKey()
	must(t, err)
	r.owner = signalmeow.ACIAccessKey{ACI: p.ACI, AccessKey: *access}
	r.storage.hasKey[p.ACI] = true
	return p.ACI
}

var byNumber = Newcomer{Number: askedNumber}

func TestAddMemberByNumber(t *testing.T) {
	r := newMemberRig(t, false)
	aci := r.known(t)
	r.want(t, byNumber, Membership{Revision: 8}, 1)
	r.wantIDs(t, aci.String())
	// A repeat is safe, by either of the two.
	r.want(t, byNumber, Membership{Already: true, Revision: 8}, 0)
	r.want(t, Newcomer{ACI: aci}, Membership{Already: true, Revision: 8}, 0)
	r.wantIDs(t, aci.String())
}

func TestInviteByPNI(t *testing.T) {
	r := newMemberRig(t, false)
	r.want(t, byNumber, Membership{Invited: true, Revision: 8}, 1)
	r.wantIDs(t, "invited PNI:"+r.pni.String())
	r.want(t, byNumber, Membership{Invited: true, Already: true, Revision: 8}, 0)

	// Their ACI is known meanwhile. They are invited all the same.
	aci := r.known(t)
	r.want(t, byNumber, Membership{Invited: true, Already: true, Revision: 8}, 0)
	r.want(t, Newcomer{ACI: aci}, Membership{Invited: true, Already: true, Revision: 8}, 0)
	r.wantIDs(t, "invited PNI:"+r.pni.String())
}

// The number has passed to somebody else: the former owner is not added.
func TestAddMemberNumberHasPassedOn(t *testing.T) {
	r := newMemberRig(t, false)
	r.known(t)
	r.owner = signalmeow.ACIAccessKey{}
	r.want(t, byNumber, Membership{Invited: true, Revision: 8}, 1)
	r.wantIDs(t, "invited PNI:"+r.pni.String())
}

// Nobody here knows that a member has the number, but Signal tells when it is asked about them.
func TestAddMemberWhoIsThereUnderAnUnknownNumber(t *testing.T) {
	r := newMemberRig(t, false)
	key := libsignalgo.ProfileKey{5}
	access, err := key.DeriveAccessKey()
	must(t, err)
	member := &signalmeow.GroupMember{ACI: uuid.New(), Role: signalmeow.GroupMember_DEFAULT, ProfileKey: key}
	r.owner = signalmeow.ACIAccessKey{ACI: member.ACI, AccessKey: *access}
	r.storage.group.Members = append(r.storage.group.Members, member)
	r.want(t, byNumber, Membership{Already: true, Revision: 7}, 0)
	r.wantIDs(t, member.ACI.String())
}

func TestAddMemberWhoIsTheAccount(t *testing.T) {
	r := newMemberRig(t, false)
	r.want(t, Newcomer{Number: r.device.Number}, Membership{Already: true, Revision: 7}, 0)
	r.want(t, Newcomer{ACI: r.device.ACI}, Membership{Already: true, Revision: 7}, 0)
}

func TestAddMemberIsNotPossible(t *testing.T) {
	banned := uuid.New()
	for name, c := range map[string]struct {
		change func(s *groupServer)
		who    Newcomer
		want   error
		tries  int
	}{
		"not a member": {change: func(s *groupServer) { s.group.Members[0].ACI = uuid.New() }, want: signalmeow.ErrNotAMember},
		"no admin":     {change: func(s *groupServer) { s.group.Members[0].Role = signalmeow.GroupMember_DEFAULT }, want: signalmeow.ErrMayNotAdd},
		"ended":        {change: func(s *groupServer) { s.group.Terminated = true }, want: signalmeow.ErrGroupEnded},
		"banned": {change: func(s *groupServer) {
			s.group.BannedMembers = []*signalmeow.BannedMember{{ServiceID: libsignalgo.NewACIServiceID(banned)}}
		}, who: Newcomer{ACI: banned}, want: signalmeow.ErrMemberBanned},
		"unknown group":  {change: func(s *groupServer) { s.fetchFails = signalmeow.ErrGroupMasterKeyNotFound }, want: signalmeow.ErrGroupMasterKeyNotFound},
		"rate limit":     {change: func(s *groupServer) { s.fetchFails = signalmeow.RateLimitError }, want: ErrRateLimited},
		"no credential":  {change: func(s *groupServer) { s.keyFails = errNoAnswer }, who: Newcomer{ACI: uuid.New()}, want: errNoAnswer},
		"refused":        {change: func(s *groupServer) { s.before = refusing(signalmeow.GroupPatchNotAcceptedError) }, want: signalmeow.ErrAdditionRefused, tries: 1},
		"not allowed":    {change: func(s *groupServer) { s.before = refusing(signalmeow.AuthorizationFailedError) }, want: signalmeow.ErrMayNotAdd, tries: 1},
		"limited change": {change: func(s *groupServer) { s.before = refusing(signalmeow.RateLimitError) }, want: ErrRateLimited, tries: 1},
		"full": {change: func(s *groupServer) {
			for range 999 {
				s.group.Members = append(s.group.Members, &signalmeow.GroupMember{ACI: uuid.New()})
			}
			s.before = refusing(signalmeow.GroupPatchNotAcceptedError)
		}, want: signalmeow.ErrGroupFull, tries: 1},
		"others are always faster": {change: func(s *groupServer) { s.before = refusing(signalmeow.ConflictError) }, want: signalmeow.ErrGroupBusy, tries: 5},
	} {
		t.Run(name, func(t *testing.T) {
			r := newMemberRig(t, false)
			c.change(r.storage)
			who := c.who
			if who == (Newcomer{}) {
				who = byNumber
			}
			r.wantError(t, who, c.want, c.tries)
		})
	}
	t.Run("not on Signal", func(t *testing.T) {
		r := newMemberRig(t, false)
		r.pni = uuid.Nil
		r.wantError(t, byNumber, ErrNotOnSignal, 0)
	})
	t.Run("a member may add", func(t *testing.T) {
		r := newMemberRig(t, false)
		r.storage.group.Members[0].Role = signalmeow.GroupMember_DEFAULT
		r.storage.group.AccessControl.Members = signalmeow.AccessControl_MEMBER
		r.want(t, byNumber, Membership{Invited: true, Revision: 8}, 1)
	})
	t.Run("too late", func(t *testing.T) {
		r := newMemberRig(t, false)
		if a, err := r.client.AddMember(context.Background(), r.gid, byNumber, func() bool { return false }); a != nil || err == nil || r.storage.patches != 0 {
			t.Errorf("AddMember = %v, %v after %d changes, want none", a, err, r.storage.patches)
		}
	})
}

func refusing(err error) func(int) error { return func(int) error { return err } }

func TestAddMemberWhileOthersChangeTheGroup(t *testing.T) {
	r := newMemberRig(t, false)
	aci := r.known(t)
	r.storage.before = func(patch int) error {
		if patch == 1 {
			r.storage.group.Revision = 8
		}
		return nil
	}
	r.want(t, byNumber, Membership{Revision: 9}, 2)
	r.wantIDs(t, aci.String())

	// Somebody else has added them.
	r = newMemberRig(t, false)
	aci = r.known(t)
	r.storage.before = func(int) error {
		r.storage.group.Revision = 8
		r.storage.group.Members = append(r.storage.group.Members, &signalmeow.GroupMember{ACI: aci})
		return nil
	}
	r.want(t, byNumber, Membership{Already: true, Revision: 8}, 1)
	r.wantIDs(t, aci.String())
}

// Somebody whose profile key is not known is invited by ACI, if there is such an account.
func TestInviteByACI(t *testing.T) {
	r := newMemberRig(t, true)
	aci := uuid.New()
	r.want(t, Newcomer{ACI: aci}, Membership{Invited: true, Revision: 8}, 1)
	r.wantIDs(t, "invited "+aci.String())

	for status, want := range map[uint32]error{404: ErrNotOnSignal, 429: ErrRateLimited} {
		r.accountStatus.Store(status)
		r.wantError(t, Newcomer{ACI: uuid.New()}, want, 0)
	}
}

// A PNI that is stored with an ACI can have passed to somebody else, with its number. Only Signal
// knows, and only if it can be asked.
func TestAStoredPNIIsOnlyAHint(t *testing.T) {
	invited := func(s *groupServer, pni uuid.UUID) {
		s.group.PendingMembers = []*signalmeow.PendingMember{{ServiceID: libsignalgo.NewPNIServiceID(pni)}}
	}
	banned := func(s *groupServer, pni uuid.UUID) {
		s.group.BannedMembers = []*signalmeow.BannedMember{{ServiceID: libsignalgo.NewPNIServiceID(pni)}}
	}
	for name, there := range map[string]func(*groupServer, uuid.UUID){"invited": invited, "banned": banned} {
		for who, number := range map[string]string{"no number": "", "the number has passed on": askedNumber} {
			t.Run(name+", "+who, func(t *testing.T) {
				r := newMemberRig(t, false)
				former := types.Recipient{ACI: uuid.New(), PNI: r.pni, E164: number}
				former.Profile.Key = libsignalgo.ProfileKey{9}
				must(t, r.device.RecipientStore.StoreRecipient(context.Background(), &former))
				r.storage.hasKey[former.ACI] = true
				there(r.storage, r.pni)
				r.want(t, Newcomer{ACI: former.ACI}, Membership{Revision: 8}, 1)
			})
		}
		t.Run(name+", not on Signal by number", func(t *testing.T) {
			r := newMemberRig(t, false)
			aci, pni := r.known(t), r.pni
			must(t, r.client.keys.SetNumber(context.Background(), store.Links{}, aci, pni, askedNumber))
			there(r.storage, pni)
			r.pni = uuid.Nil // the person hides it
			r.want(t, Newcomer{ACI: aci}, Membership{Revision: 8}, 1)
			r.pni = pni
		})
	}
	t.Run("banned, and it is theirs", func(t *testing.T) {
		r := newMemberRig(t, false)
		aci := r.known(t)
		must(t, r.client.keys.SetNumber(context.Background(), store.Links{}, aci, r.pni, askedNumber))
		banned(r.storage, r.pni)
		r.wantError(t, Newcomer{ACI: aci}, signalmeow.ErrMemberBanned, 0)
	})
	t.Run("nobody is asked about without need", func(t *testing.T) {
		r := newMemberRig(t, false)
		aci := r.known(t)
		must(t, r.client.keys.SetNumber(context.Background(), store.Links{}, aci, r.pni, askedNumber))
		r.want(t, Newcomer{ACI: aci}, Membership{Revision: 8}, 1)
		if len(r.asked) != 0 {
			t.Errorf("asked %d times, want that nobody is asked", len(r.asked))
		}
	})
}

func TestNobodyIsNamedTwiceInALookup(t *testing.T) {
	r := newMemberRig(t, false)
	aci := r.known(t)
	r.storage.group.Members = append(r.storage.group.Members, &signalmeow.GroupMember{ACI: aci, ProfileKey: libsignalgo.ProfileKey{9}})
	r.want(t, byNumber, Membership{Already: true, Revision: 7}, 0)
	if len(r.asked) != 1 || !slices.Equal(r.asked[0], []uuid.UUID{aci}) {
		t.Errorf("asked about %v, want the one person once", r.asked)
	}
}

func TestPanicWhileTheGroupIsChanged(t *testing.T) {
	r := newMemberRig(t, false)
	aci := r.known(t)
	r.storage.after = func(int) error { panic("secret") }
	got, _, err := r.add(byNumber)
	if err != nil || !got.Doubtful {
		t.Errorf("AddMember = %+v, %v, want a doubt", got, err)
	}
	r.wantIDs(t, aci.String())
	if logs := r.logs.String(); strings.Contains(logs, "secret") || !strings.Contains(logs, "anic") {
		t.Errorf("log = %s, want that there was a panic and no more", logs)
	}
}

// Another Signal account can be linked to the same account of the caller meanwhile.
func TestMembersAreToldByTheSameAccountOnly(t *testing.T) {
	r := newMemberRig(t, true)
	r.storage.hasKey[r.peer.ACI] = true
	_, a, err := r.add(Newcomer{ACI: r.peer.ACI})
	must(t, err)
	own := r.client.aci
	r.client.aci = uuid.New()
	if err := r.client.TellMembers(context.Background(), a, false); !errors.Is(err, ErrAnotherAccount) {
		t.Errorf("error = %v, want ErrAnotherAccount", err)
	}
	r.client.aci = own
	must(t, r.client.TellMembers(context.Background(), a, false))
}

// heard is what somebody was sent.
type heard struct {
	timestamp uint64
	message   *signalpb.DataMessage
}

// hear decrypts what the device sends to the peer.
func (r *memberRig) hear(t *testing.T, body []byte) heard {
	t.Helper()
	var sent signalmeow.MyMessages
	must(t, json.Unmarshal(body, &sent))
	raw, err := base64.StdEncoding.DecodeString(sent.Messages[0].Content)
	must(t, err)
	plain := decrypt(t, r.device, r.peer, sent.Messages[0].Type, raw)
	var content signalpb.Content
	must(t, proto.Unmarshal(plain[:strings.LastIndexByte(string(plain), 0x80)], &content))
	return heard{sent.Timestamp, content.GetDataMessage()}
}

func decrypt(t *testing.T, from, to *signalstore.Device, kind int, raw []byte) []byte {
	t.Helper()
	ctx := context.Background()
	if kind == int(signalpb.Envelope_PREKEY_MESSAGE) {
		m, err := libsignalgo.DeserializePreKeyMessage(raw)
		must(t, err)
		plain, err := libsignalgo.DecryptPreKey(
			ctx, m, address(t, from), address(t, to), to.ACISessionStore, to.ACIIdentityStore, to.ACIPreKeyStore, to.ACIPreKeyStore, to.ACIPreKeyStore)
		must(t, err)
		return plain
	}
	m, err := libsignalgo.DeserializeMessage(raw)
	must(t, err)
	plain, err := libsignalgo.Decrypt(ctx, m, address(t, from), address(t, to), to.ACISessionStore, to.ACIIdentityStore)
	must(t, err)
	return plain
}

// The new member gets the key of the group and the signed change, and the same message again
// when it did not arrive.
func TestTheNewMemberIsTold(t *testing.T) {
	r := newMemberRig(t, true)
	bodies := make(chan []byte, 10)
	r.setBodies(func(q request, body []byte) {
		if q.path == "/v1/messages/"+r.peer.ACI.String() {
			bodies <- body
		}
	})
	r.storage.hasKey[r.peer.ACI] = true
	_, a, err := r.add(Newcomer{ACI: r.peer.ACI})
	must(t, err)
	r.messageStatus.Store(429)
	if err := r.client.TellMembers(context.Background(), a, true); err == nil {
		t.Error("no error, though the new member was not told")
	}
	r.messageStatus.Store(0)
	must(t, r.client.TellMembers(context.Background(), a, true))
	must(t, r.client.TellMembers(context.Background(), a, false)) // nobody is left
	first, second := r.hear(t, waitFor(t, bodies, "the first try")), r.hear(t, waitFor(t, bodies, "the second"))
	if len(bodies) != 0 {
		t.Error("the new member was told once more")
	}
	change, err := proto.Marshal(&signalpb.GroupChange{Actions: []byte("signed")})
	must(t, err)
	group := second.message.GetGroupV2()
	if group.GetRevision() != 8 || string(group.GetGroupChange()) != string(change) ||
		base64.StdEncoding.EncodeToString(group.GetMasterKey()) != string(r.storage.key) {
		t.Errorf("told %v", group)
	}
	if first.timestamp != second.timestamp || second.message.GetTimestamp() != second.timestamp {
		t.Errorf("timestamps %d and %d, want the same", first.timestamp, second.timestamp)
	}
}

func TestTheOtherMembersAreTold(t *testing.T) {
	r := newMemberRig(t, true)
	told := make(chan string, 10)
	r.setBodies(func(q request, _ []byte) {
		if to, ok := strings.CutPrefix(q.path, "/v1/messages/"); ok {
			told <- to
		}
	})
	r.storage.group.Members = append(r.storage.group.Members, &signalmeow.GroupMember{ACI: r.peer.ACI, Role: signalmeow.GroupMember_DEFAULT})
	newcomer := uuid.New() // who cannot be reached, as if they had left Signal: that must not stop the rest
	r.storage.hasKey[newcomer] = true
	_, a, err := r.add(Newcomer{ACI: newcomer})
	must(t, err)
	r.messageStatus.Store(429)
	if err := r.client.TellMembers(context.Background(), a, false); err == nil {
		t.Error("no error, though a member was not told")
	}
	r.messageStatus.Store(0)
	must(t, r.client.TellMembers(context.Background(), a, false))
	for range 2 {
		if to := waitFor(t, told, "a message"); to != r.peer.ACI.String() {
			t.Errorf("told %s, want the member", to)
		}
	}
}

// Nobody waits for the new member to be reached, and nobody is told twice.
func TestTheOthersAreToldWithoutTheNewMember(t *testing.T) {
	r := newMemberRig(t, true)
	newcomer := uuid.New()
	var asked, told atomic.Int32
	r.setBodies(func(q request, _ []byte) {
		switch {
		case strings.HasPrefix(q.path, "/v2/keys/"+newcomer.String()):
			asked.Add(1)
		case q.path == "/v1/messages/"+r.peer.ACI.String():
			told.Add(1)
		}
	})
	r.keysStatus.Store(429)
	r.storage.group.Members = append(r.storage.group.Members, &signalmeow.GroupMember{ACI: r.peer.ACI, Role: signalmeow.GroupMember_DEFAULT})
	r.storage.hasKey[newcomer] = true
	_, a, err := r.add(Newcomer{ACI: newcomer})
	must(t, err)
	for try := range 3 {
		if err := r.client.TellMembers(context.Background(), a, false); err == nil {
			t.Error("no error, though the new member was not told")
		}
		if told.Load() != 1 || asked.Load() != int32(try+1) {
			t.Errorf("after try %d: %d messages to the other member and %d tries for the new one", try+1, told.Load(), asked.Load())
		}
	}
	r.keysStatus.Store(0) // 404 from now on: they have left Signal
	must(t, r.client.TellMembers(context.Background(), a, false))
	if told.Load() != 1 {
		t.Errorf("%d messages to the other member, want 1", told.Load())
	}
}

func TestTheAnswerToAnAdditionIsLost(t *testing.T) {
	for made, want := range map[bool]Membership{true: {Revision: 8}, false: {Doubtful: true, Revision: 7}} {
		t.Run(fmt.Sprint(made), func(t *testing.T) {
			r := newMemberRig(t, true)
			r.storage.hasKey[r.peer.ACI] = true
			lost := refusing(&signalmeow.PostedError{Err: errNoAnswer})
			if made {
				r.storage.after = lost
			} else {
				r.storage.before = lost
			}
			got, a, err := r.add(Newcomer{ACI: r.peer.ACI})
			if err != nil || !got.Doubtful || r.storage.patches != 1 {
				t.Fatalf("AddMember = %+v, %v after %d changes, want a doubt", got, err, r.storage.patches)
			}
			r.storage.fetchFails = errNoAnswer
			if err := r.client.TellMembers(context.Background(), a, true); !errors.Is(err, errNoAnswer) || !a.Membership().Doubtful {
				t.Errorf("TellMembers = %v, %+v, want that it is still not known", err, a.Membership())
			}
			r.storage.fetchFails = nil
			err = r.client.TellMembers(context.Background(), a, true)
			if got := a.Membership(); got != want || made != (err == nil) || !made && !errors.Is(err, signalmeow.ErrNotAdded) {
				t.Errorf("TellMembers = %v, %+v, want %+v", err, got, want)
			}
		})
	}
}

func TestAnswersToAGroupChange(t *testing.T) {
	good, err := proto.Marshal(&signalpb.GroupChangeResponse{GroupChange: &signalpb.GroupChange{Actions: []byte("a")}})
	must(t, err)
	for _, c := range []struct {
		status int
		body   string
		want   error
		posted bool
	}{
		{status: 200, body: string(good)},
		{status: 200, body: "\xff", posted: true},
		{status: 400, want: signalmeow.GroupPatchNotAcceptedError},
		{status: 201, posted: true},
		{status: 202, posted: true},
		{status: 204, posted: true},
		{status: 302},
		{status: 401},
		{status: 408, posted: true},
		{status: 403, want: signalmeow.AuthorizationFailedError},
		{status: 409, want: signalmeow.ContactManifestMismatchError},
		{status: 423, want: signalmeow.ErrGroupEnded},
		{status: 429, want: signalmeow.RateLimitError},
		{status: 500, posted: true},
		{status: 503, posted: true},
	} {
		got, err := signalmeow.ReadGroupChangeResponse(&http.Response{
			StatusCode: c.status, Body: io.NopCloser(strings.NewReader(c.body)), ContentLength: int64(len(c.body)),
		})
		if c.body == string(good) {
			if err != nil || string(got.GetGroupChange().GetActions()) != "a" {
				t.Errorf("%v, %v, want the change", got, err)
			}
			continue
		}
		var posted *signalmeow.PostedError
		if err == nil || errors.As(err, &posted) != c.posted || c.want != nil && !errors.Is(err, c.want) {
			t.Errorf("%d: %v, want %v, and that it may be made: %v", c.status, err, c.want, c.posted)
		}
	}
}
