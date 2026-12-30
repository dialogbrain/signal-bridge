package signal

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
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
	limited := fmt.Errorf("%w (send returned 429)", signalmeow.ErrRateLimited)
	groupLimited := fmt.Errorf("%w (multi-recipient send returned 429)", signalmeow.ErrRateLimited)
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
		"group send limited": {func() (Outcome, error) { return groupOutcome(nil, groupLimited) }, Outcome{}, ErrRateLimited},
	} {
		if got, err := c.outcome(); got != c.want || !errors.Is(err, c.err) || (err == nil) != (c.err == nil) {
			t.Errorf("%s: %+v, %v, want %+v, %v", name, got, err, c.want, c.err)
		}
	}
}

// What is not certain must not look like a refusal: the caller would send it again.
func TestSendErrors(t *testing.T) {
	limited, gone := signalmeow.ErrRateLimited, signalmeow.ErrUnregisteredUser
	for name, c := range map[string]struct {
		err     error
		certain error // nil when somebody may have got it
		want    RateLimited
	}{
		"rate limit":            {fmt.Errorf("%w (send returned 429)", limited), ErrRateLimited, RateLimited{}},
		"too large":             {fmt.Errorf("%w (send returned 413)", limited), ErrRefused, RateLimited{}},
		"rate limit of a group": {fmt.Errorf("%w (multi-recipient send returned 429)", limited), ErrRateLimited, RateLimited{}},
		"challenge": {
			fmt.Errorf("%w (send returned 428, retry after 86400s)", limited), ErrRateLimited,
			RateLimited{RetryAfter: 24 * time.Hour, Challenge: true},
		},
		"challenge of a group": {
			fmt.Errorf("%w (multi-recipient send returned 428)", limited), ErrRateLimited, RateLimited{Challenge: true},
		},
		"refused":                     {errors.New("unexpected status code while sending: 403"), ErrRefused, RateLimited{}},
		"refused of a group":          {errors.New("unexpected status code 422 in multi-recipient send"), ErrRefused, RateLimited{}},
		"server error":                {errors.New("unexpected status code while sending: 508"), nil, RateLimited{}},
		"no answer":                   {errors.New("retried 3 times, giving up"), nil, RateLimited{}},
		"unregistered":                {fmt.Errorf("%w (send returned 404)", gone), gone, RateLimited{}},
		"a member of a group is gone": {fmt.Errorf("%w (404 while querying keys)", gone), ErrNotSent, RateLimited{}},
		"all unregistered":            {fmt.Errorf("failed to send to any group members: %w", fmt.Errorf("%w (cached)", gone)), gone, RateLimited{}},
		"keys refused":                {errors.New("error decoding response body: unexpected response status 500"), ErrNotSent, RateLimited{}},
		"keys limited":                {errors.New("error decoding response body: unexpected response status 429"), ErrRateLimited, RateLimited{}},
		"keys not asked for":          {errors.New("error sending request: connection is not open"), ErrNotSent, RateLimited{}},
		"keys after an answer": {
			errors.New("failed to fetch and process prekey for missing device: error decoding response body: unexpected response status 429"),
			nil, RateLimited{},
		},
		"one of a group is limited": {
			fmt.Errorf("failed to send to any group members: %w", fmt.Errorf("%w (send returned 429)", limited)), nil, RateLimited{},
		},
		"one of a group is refused": {
			fmt.Errorf("failed to send to any group members: %w", errors.New("unexpected status code while sending: 403")), nil, RateLimited{},
		},
	} {
		err := sendError(c.err, strings.Contains(name, "group") || strings.Contains(name, "all "))
		for _, is := range []error{ErrRateLimited, limited, ErrRefused, ErrNotSent, gone, ErrStopped} {
			if want := is == c.certain; errors.Is(err, is) != want {
				t.Errorf("%s: %v is %v: %v, want %v", name, err, is, !want, want)
			}
		}
		var got *RateLimited
		if errors.As(err, &got) && *got != c.want {
			t.Errorf("%s: %+v, want %+v", name, *got, c.want)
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
	for _, number := range []string{"", "+", "10000000000", "+0000000000", "+123456", "+1234567890123456", "+1 000 000 00 00", "+1000000000a", "+10000000000\n", "+１0000000000"} {
		if _, err := c.Resolve(context.Background(), number); !errors.Is(err, ErrBadNumber) {
			t.Errorf("Resolve(%q): %v, want ErrBadNumber", number, err)
		}
		if IsNumber(number) {
			t.Errorf("%q is a number", number)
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

// Signal can also refuse the request that comes before the lookup.
func TestLookupIsRefusedBeforeItBegins(t *testing.T) {
	for status, limited := range map[uint32]bool{429: true, 500: false} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			r := newClientRig(t)
			r.server.answer = func(q request) (uint32, string) {
				if q.path == "/v2/directory/auth" {
					return status, ""
				}
				return answer(q)
			}
			c, _, _ := r.connect(t)
			if _, err := c.Resolve(context.Background(), "+10000000000"); err == nil || errors.Is(err, ErrRateLimited) != limited {
				t.Errorf("error = %v, want a rate limit: %v", err, limited)
			}
			if strings.Contains(r.logs.String(), "10000000000") {
				t.Errorf("the log has the number: %s", r.logs)
			}
		})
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
	member, admin := uuid.New(), uuid.New()
	g := &signalmeow.Group{
		GroupIdentifier: testGroupID, Revision: 5, Title: "title",
		Members:                      []*signalmeow.GroupMember{{ACI: member}, {ACI: admin, Role: signalmeow.GroupMember_ADMINISTRATOR}},
		DisappearingMessagesDuration: 60, AnnouncementsOnly: true, Terminated: true,
	}
	want := &Group{
		ID: testGroupID, Revision: 5, Title: "title", Members: []uuid.UUID{member, admin}, Admins: []uuid.UUID{admin},
		Timer: 60, AdminsOnly: true, Ended: true,
	}
	for _, revision := range []uint32{0, 5} {
		got, err := groupOf(g, revision)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("at %d: %+v, %v", revision, got, err)
		}
	}
	if _, err := groupOf(g, 6); !errors.Is(err, ErrOldGroup) {
		t.Errorf("error = %v, want ErrOldGroup", err)
	}
}
