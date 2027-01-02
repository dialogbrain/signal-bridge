package api

import (
	"fmt"
	"strings"
	"testing"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const membersPath = "/accounts/a/groups/ab%2Fc+d=/members"

func TestAddMember(t *testing.T) {
	r := newRig()
	body := `{"member":"+10000000001"}`
	for answer, member := range map[string]session.Member{
		`{"result":"added","revision":8}`:                   {Result: session.MemberAdded, Revision: 8},
		`{"result":"invited","revision":8,"not_told":true}`: {Result: session.MemberInvited, Revision: 8, NotTold: true},
	} {
		r.known.member = member
		r.wantAnswer(t, "POST", membersPath, body, answer, "add member", "a", "ab/c+d=", "+10000000001")
	}
	wantError(t, r.ask("POST", membersPath, `{"members":["x"]}`), 400, "bad_json")
	wantError(t, r.ask("POST", membersPath, ""), 400, "bad_json")
	wantError(t, r.ask("POST", "/accounts/%00/groups/x/members", body), 400, "bad_account")
}

func TestAddMemberRefusals(t *testing.T) {
	r := newRig()
	for _, c := range []struct {
		err    error
		status int
		code   string
	}{
		{&session.BadRequest{Code: "bad_member", Message: "no"}, 400, "bad_member"},
		{signal.ErrBadNumber, 400, "bad_number"},
		{signal.ErrNotOnSignal, 404, "not_on_signal"},
		{session.ErrUnknownGroup, 404, "unknown_group"},
		{session.ErrNotInGroup, 403, "not_in_group"},
		{session.ErrMayNotAdd, 403, "admins_only"},
		{session.ErrGroupEnded, 409, "group_ended"},
		{session.ErrGroupFull, 409, "group_full"},
		{session.ErrBanned, 409, "banned"},
		{session.ErrMemberRefused, 502, "refused"},
		{session.ErrGroupBusy, 503, "busy"},
		{session.ErrUnknownAddition, 502, "unknown"},
		{session.ErrNotConnected, 409, "not_connected"},
		{session.ErrLookupTimeout, 504, "timeout"},
	} {
		r.known.err = fmt.Errorf("+10000000001: %w", c.err)
		w := r.ask("POST", membersPath, `{"member":"+10000000001"}`)
		wantError(t, w, c.status, c.code)
		if strings.Contains(w.Body.String(), "10000000001") {
			t.Errorf("answer = %s, which has the text of the error", w.Body)
		}
	}
	if logs := r.logs.String(); strings.Contains(logs, "0000001") || strings.Contains(logs, "ab/c") {
		t.Errorf("log = %s", logs)
	}
}
