package signal

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

func TestOutcomes(t *testing.T) {
	limited := signalmeow.ErrRateLimited
	group := func(delivered, missed int) *signalmeow.GroupMessageSendResult {
		return &signalmeow.GroupMessageSendResult{
			SuccessfullySentTo: make([]signalmeow.SuccessfulSendResult, delivered),
			FailedToSendTo:     slices.Repeat([]signalmeow.FailedSendResult{{Error: errNoAnswer}}, missed),
		}
	}
	private := func(ok bool, err error) signalmeow.SendMessageResult {
		return signalmeow.SendMessageResult{WasSuccessful: ok, FailedSendResult: signalmeow.FailedSendResult{Error: err}}
	}
	for name, c := range map[string]struct {
		outcome func() (Outcome, error)
		want    Outcome
		err     error
	}{
		"private":            {func() (Outcome, error) { return privateOutcome(private(true, nil), false) }, Outcome{1, 0}, nil},
		"to myself":          {func() (Outcome, error) { return privateOutcome(private(true, nil), true) }, Outcome{}, nil},
		"private failed":     {func() (Outcome, error) { return privateOutcome(private(false, errNoAnswer), false) }, Outcome{}, errNoAnswer},
		"to myself, failed":  {func() (Outcome, error) { return privateOutcome(private(false, nil), true) }, Outcome{}, errNobodyReached},
		"private limited":    {func() (Outcome, error) { return privateOutcome(private(false, limited), false) }, Outcome{}, ErrRateLimited},
		"group":              {func() (Outcome, error) { return groupOutcome(group(3, 2), nil) }, Outcome{3, 2}, nil},
		"group of me alone":  {func() (Outcome, error) { return groupOutcome(group(0, 0), nil) }, Outcome{}, nil},
		"nobody in a group":  {func() (Outcome, error) { return groupOutcome(group(0, 2), nil) }, Outcome{}, errNoAnswer},
		"group send failed":  {func() (Outcome, error) { return groupOutcome(nil, errNoAnswer) }, Outcome{}, errNoAnswer},
		"group send limited": {func() (Outcome, error) { return groupOutcome(nil, limited) }, Outcome{}, ErrRateLimited},
	} {
		if got, err := c.outcome(); got != c.want || !errors.Is(err, c.err) || (err == nil) != (c.err == nil) {
			t.Errorf("%s: %+v, %v, want %+v, %v", name, got, err, c.want, c.err)
		}
	}
}

func TestContactName(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	defer stop(t, c)
	for _, p := range []struct {
		types.Recipient
		want string
	}{
		{types.Recipient{ContactName: "contact", Nickname: "nick", Profile: types.Profile{Name: "profile"}, E164: "+10000000001"}, "contact"},
		{types.Recipient{Nickname: "nick", Profile: types.Profile{Name: "profile"}, E164: "+10000000002"}, "nick"},
		{types.Recipient{Profile: types.Profile{Name: "profile"}, E164: "+10000000003"}, "profile"},
		{types.Recipient{E164: "+10000000004"}, "+10000000004"},
		{types.Recipient{}, ""},
	} {
		p.ACI = uuid.New()
		must(t, r.device.RecipientStore.StoreRecipient(context.Background(), &p.Recipient))
		got, err := c.Contact(context.Background(), p.ACI)
		if err != nil || *got != (Contact{ACI: p.ACI, Name: p.want, Number: p.E164}) {
			t.Errorf("Contact = %+v, %v, want the name %q", got, err, p.want)
		}
	}
}

func TestResolveRefusesWhatIsNoNumber(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	stop(t, c) // so that nothing could be asked
	for _, number := range []string{"", "+", "10000000000", "+0000000000", "+123456", "+1234567890123456", "+1 000 000 00 00", "+1000000000a"} {
		if _, err := c.Resolve(context.Background(), number); !errors.Is(err, ErrBadNumber) {
			t.Errorf("Resolve(%q): %v, want ErrBadNumber", number, err)
		}
	}
	if _, err := c.Resolve(context.Background(), "+10000000000"); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want that a number is asked about", err)
	}
}

func TestLookupRateLimit(t *testing.T) {
	for name, c := range map[string]struct {
		err  error
		want time.Duration
	}{
		"while connecting": {signalmeow.ContactDiscoveryRateLimitError{RetryAfter: time.Minute}, time.Minute},
		"later":            {websocket.CloseError{Code: closedForRate, Reason: `{"retry_after":90}`}, 90 * time.Second},
		"without a time":   {websocket.CloseError{Code: closedForRate}, 0},
	} {
		var limited *RateLimited
		if err := lookupError(c.err); !errors.As(err, &limited) || limited.RetryAfter != c.want || !errors.Is(err, ErrRateLimited) {
			t.Errorf("%s: %v, want to retry after %v", name, err, c.want)
		}
	}
	if err := lookupError(websocket.CloseError{Code: 1011}); errors.Is(err, ErrRateLimited) {
		t.Errorf("error = %v, want no rate limit", err)
	}
}

func TestUploadLimit(t *testing.T) {
	r := newClientRig(t)
	c := r.client(t)
	stop(t, c)
	file := strings.NewReader("0123456789")
	if _, err := c.Upload(context.Background(), file, 4); !errors.Is(err, ErrTooLarge) {
		t.Errorf("error = %v, want ErrTooLarge", err)
	}
	if file.Len() != 5 {
		t.Errorf("%d bytes left, want 5: no more than one over the size is read", file.Len())
	}
	if _, err := c.Upload(context.Background(), strings.NewReader(""), math.MaxUint32+1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("error = %v, want ErrTooLarge", err)
	}
	if _, err := c.Upload(context.Background(), strings.NewReader("0123"), 4); !errors.Is(err, ErrStopped) {
		t.Errorf("error = %v, want that the file is accepted", err)
	}
}

func TestGroupOf(t *testing.T) {
	member := uuid.New()
	g := &signalmeow.Group{
		GroupIdentifier: testGroupID, Revision: 5, Title: "title", Members: []*signalmeow.GroupMember{{ACI: member}},
	}
	for _, revision := range []uint32{0, 5} {
		got, err := groupOf(g, revision)
		if err != nil || got.ID != testGroupID || got.Revision != 5 || got.Title != "title" || !slices.Equal(got.Members, []uuid.UUID{member}) {
			t.Errorf("at %d: %+v, %v", revision, got, err)
		}
	}
	if _, err := groupOf(g, 6); !errors.Is(err, errOldGroup) {
		t.Errorf("error = %v, want errOldGroup", err)
	}
}
