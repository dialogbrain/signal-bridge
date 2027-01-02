// This file is not part of the release: see third_party/README.md.

package signalmeow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// UpdateGroup is not used to add somebody: it does not recognize a conflict, tells nobody that it
// has invited somebody instead of adding them, and does not say which of its errors leave open
// what has become of the change.

// After each of these errors it is certain that the group was not changed.
var (
	ErrNotAMember      = errors.New("the account is not a member of the group")
	ErrGroupEnded      = errors.New("the group was ended")
	ErrMayNotAdd       = errors.New("the account may not add members to the group")
	ErrMemberBanned    = errors.New("the person is banned from the group")
	ErrGroupFull       = errors.New("the group is full")
	ErrAdditionRefused = errors.New("Signal has refused the new member")
	ErrGroupBusy       = errors.New("others have changed the group each time")
	ErrNoSuchAccount   = errors.New("nobody on Signal has this id")
)

// ErrNotAdded: a change whose answer was lost is not in the group.
var ErrNotAdded = errors.New("the new member is not in the group")

// ErrNoCredential: a person cannot be added at once, because the account does not know their
// profile key, or not the one they have now. They can be invited.
var ErrNoCredential = errors.New("no profile key credential")

// PostedError is one after which it is not known whether a change of a group was made.
type PostedError struct{ Err error }

func (e *PostedError) Error() string { return "the group may have been changed: " + e.Err.Error() }
func (e *PostedError) Unwrap() error { return e.Err }

const (
	// groupSizeLimit is how many people Signal lets into a group, the invited ones too. It is
	// only used to say why Signal has refused one more.
	groupSizeLimit = 1000
	// groupConflicts is how often a change is made anew because somebody else was faster.
	groupConflicts = 5
)

// GroupServer is what Signal's servers are asked to add a member. What is nil is the real thing.
type GroupServer struct {
	// Fetch returns a group as it is now.
	Fetch func(ctx context.Context, gid types.GroupIdentifier) (*Group, error)
	// Presentation returns what shows the server that the account knows somebody's profile key,
	// or fails with ErrNoCredential.
	Presentation func(ctx context.Context, aci uuid.UUID, group libsignalgo.GroupSecretParams) ([]byte, error)
	Patch        func(ctx context.Context, actions *signalpb.GroupChange_Actions, key types.SerializedGroupMasterKey) (*signalpb.GroupChangeResponse, error)
}

// FetchGroup returns a group as it is now on the server.
func (cli *Client) FetchGroup(ctx context.Context, gid types.GroupIdentifier) (*Group, error) {
	if cli.GroupServer.Fetch != nil {
		return cli.GroupServer.Fetch(ctx, gid)
	}
	return cli.fetchGroupByID(ctx, gid)
}

func (cli *Client) patchGroupMembers(
	ctx context.Context, actions *signalpb.GroupChange_Actions, key types.SerializedGroupMasterKey,
) (answer *signalpb.GroupChangeResponse, err error) {
	defer func() {
		if value := recover(); value != nil {
			panicked := web.NewPanicError("change of a group", value)
			cli.panicked(panicked, false)
			answer, err = nil, &PostedError{panicked}
		}
	}()
	if cli.GroupServer.Patch != nil {
		return cli.GroupServer.Patch(ctx, actions, key)
	}
	return cli.patchGroup(ctx, actions, key, nil)
}

func (cli *Client) memberPresentation(ctx context.Context, aci uuid.UUID, group libsignalgo.GroupSecretParams) ([]byte, error) {
	if cli.GroupServer.Presentation != nil {
		return cli.GroupServer.Presentation(ctx, aci, group)
	}
	credential, err := cli.FetchExpiringProfileKeyCredentialById(ctx, aci)
	if errors.Is(err, errProfileKeyNotFound) || errors.Is(err, ErrProfileUnauthorized) || errors.Is(err, ErrProfileNotFound) {
		return nil, fmt.Errorf("%w: %w", ErrNoCredential, err)
	} else if err != nil {
		return nil, err
	}
	presentation, err := group.CreateExpiringProfileKeyCredentialPresentation(prodServerPublicParams, *credential)
	if err != nil {
		return nil, err
	}
	return *presentation, nil
}

// CheckMayAdd says why the account cannot add anybody to the group, if that is so.
func (cli *Client) CheckMayAdd(group *Group) error {
	self := group.findMemberOrEmpty(cli.Store.ACI)
	switch {
	case self.ACI == uuid.Nil:
		return ErrNotAMember
	case group.Terminated:
		return ErrGroupEnded
	case self.Role == GroupMember_ADMINISTRATOR, group.AccessControl == nil,
		group.AccessControl.Members == AccessControl_MEMBER, group.AccessControl.Members == AccessControl_ANY:
		return nil
	}
	return ErrMayNotAdd
}

// GroupAddition is somebody who is in a group or invited to it.
type GroupAddition struct {
	// Invited: they have to accept.
	Invited bool
	// Already: they were so before, and nothing was changed.
	Already bool
	// Doubtful: the answer to the change was lost. TellGroupAddition finds out.
	Doubtful bool
	Revision uint32

	// ids are those the person can have in the group; the first was added.
	ids       []libsignalgo.ServiceID
	gid       types.GroupIdentifier
	key       types.SerializedGroupMasterKey
	change    []byte
	timestamp uint64
	content   *signalpb.Content

	newcomerTold, othersAsked bool
	others                    []libsignalgo.ServiceID // who is still to be told
}

// find looks the person up in the group, and says whether they are there.
func (a *GroupAddition) find(group *Group) bool {
	a.Revision = group.Revision
	a.Invited = false
	for _, member := range group.Members {
		if slices.Contains(a.ids, member.UserServiceID()) {
			return true
		}
	}
	for _, pending := range group.PendingMembers {
		if slices.Contains(a.ids, pending.ServiceID) {
			a.Invited = true
			return true
		}
	}
	return false
}

// AddGroupMember adds somebody to a group that was just fetched, or invites them if their profile
// key is not known, and nobody who is there already. ids are all the ids the person can have
// there, first the one to add.
//
// begin is called before each time the change is sent to the server, and nothing is sent if it is
// false. An error means that the group was not changed. If that is not known, the addition is
// Doubtful. Unless it is Already, TellGroupAddition has to be called.
func (cli *Client) AddGroupMember(
	ctx context.Context, group *Group, ids []libsignalgo.ServiceID, begin func() bool,
) (*GroupAddition, error) {
	a := &GroupAddition{ids: ids, gid: group.GroupIdentifier, key: group.GroupMasterKey, timestamp: currentMessageTimestamp()}
	for conflicts := 0; ; {
		if group.findMemberOrEmpty(cli.Store.ACI).ACI == uuid.Nil {
			return nil, ErrNotAMember
		} else if a.find(group) {
			a.Already = true
			return a, nil
		} else if err := cli.CheckMayAdd(group); err != nil {
			return nil, err
		} else if slices.ContainsFunc(group.BannedMembers, func(b *BannedMember) bool { return slices.Contains(ids, b.ServiceID) }) {
			return nil, ErrMemberBanned
		}
		actions, err := cli.addition(ctx, group, ids[0])
		if err != nil {
			return nil, err
		}
		if !begin() {
			return nil, context.Canceled
		}
		answer, err := cli.patchGroupMembers(ctx, actions, group.GroupMasterKey)
		cli.GroupCache.Delete(a.gid) // whatever was made of it
		var posted *PostedError
		switch {
		case err == nil && answer.GetGroupChange() != nil:
			if a.change, err = proto.Marshal(answer.GetGroupChange()); err != nil {
				a.change = nil // the others fetch the group then
			}
			a.Revision, a.Invited = actions.Version, len(actions.AddMembers) == 0
			return a, nil
		case err == nil, errors.As(err, &posted):
			a.Doubtful = true
			return a, nil
		case errors.Is(err, ConflictError), errors.Is(err, ContactManifestMismatchError):
			// patchGroup calls every conflict the latter.
			if conflicts++; conflicts == groupConflicts {
				return nil, ErrGroupBusy
			}
		case errors.Is(err, GroupPatchNotAcceptedError):
			if len(group.Members)+len(group.PendingMembers) >= groupSizeLimit {
				return nil, ErrGroupFull
			}
			return nil, ErrAdditionRefused
		case errors.Is(err, AuthorizationFailedError):
			return nil, ErrMayNotAdd
		default:
			return nil, err
		}
		if group, err = cli.FetchGroup(ctx, a.gid); err != nil {
			return nil, err
		}
	}
}

// addition is the change that adds somebody, or invites them.
func (cli *Client) addition(ctx context.Context, group *Group, who libsignalgo.ServiceID) (*signalpb.GroupChange_Actions, error) {
	params, err := libsignalgo.DeriveGroupSecretParamsFromMasterKey(masterKeyToBytes(group.GroupMasterKey))
	if err != nil {
		return nil, err
	}
	actions := &signalpb.GroupChange_Actions{Version: group.Revision + 1}
	if who.Type == libsignalgo.ServiceIDTypeACI {
		presentation, err := cli.memberPresentation(ctx, who.UUID, params)
		if err == nil {
			actions.AddMembers = []*signalpb.GroupChange_Actions_AddMemberAction{{
				Added: &signalpb.Member{Presentation: presentation, Role: signalpb.Member_DEFAULT},
			}}
			return actions, nil
		} else if !errors.Is(err, ErrNoCredential) {
			return nil, fmt.Errorf("failed to get the credential of the new member: %w", err)
		}
		if err = cli.checkAccountExists(ctx, who); err != nil {
			return nil, err
		}
	}
	pending, err := cli.encryptPendingMember(ctx, &PendingMember{
		ServiceID: who, Role: GroupMember_DEFAULT, AddedByUserID: cli.Store.ACI,
	}, &params)
	if err != nil {
		return nil, err
	}
	actions.AddMembersPendingProfileKey = []*signalpb.GroupChange_Actions_AddMemberPendingProfileKeyAction{{Added: pending}}
	return actions, nil
}

// checkAccountExists is for an invitation: Signal takes one of an id nobody has.
func (cli *Client) checkAccountExists(ctx context.Context, who libsignalgo.ServiceID) error {
	resp, err := cli.UnauthedWS.SendRequest(ctx, http.MethodHead, "/v1/accounts/account/"+who.String(), nil, nil)
	if err != nil {
		return fmt.Errorf("failed to ask for an account: %w", err)
	}
	switch status := resp.GetStatus(); status {
	case http.StatusOK:
		return nil
	case http.StatusNotFound:
		return ErrNoSuchAccount
	case http.StatusTooManyRequests:
		return RateLimitError
	default:
		return fmt.Errorf("unexpected status code %d for an account", status)
	}
}

// TellGroupAddition sends the change to the new member, who knows nothing of the group before,
// and unless newcomerOnly to the other members and the account's own devices, whether the new one
// was reached or not. After an error it can be called again, and goes on with who is left. It
// always sends the same message, which a phone takes once.
//
// Of a Doubtful addition it first finds out whether it was made, or fails with ErrNotAdded.
func (cli *Client) TellGroupAddition(ctx context.Context, a *GroupAddition, newcomerOnly bool) error {
	if a.Doubtful {
		group, err := cli.FetchGroup(ctx, a.gid)
		if err != nil {
			return err
		} else if !a.find(group) {
			return ErrNotAdded
		}
		a.Doubtful = false
	}
	rawID, err := a.gid.Bytes()
	if err != nil {
		return err
	}
	if a.content == nil {
		key := masterKeyToBytes(a.key)
		a.content = WrapDataMessage(&signalpb.DataMessage{
			Timestamp: &a.timestamp,
			GroupV2:   &signalpb.GroupContextV2{Revision: &a.Revision, GroupChange: a.change, MasterKey: key[:]},
		})
	}
	var notTold error
	if !a.newcomerTold {
		cli.addSendCache(a.ids[0], a.gid, a.timestamp, a.content)
		_, err = cli.sendContent(ctx, a.ids[0], a.timestamp, a.content, 0, true, &rawID, nil)
		if err != nil && !errors.Is(err, ErrUnregisteredUser) {
			notTold = fmt.Errorf("failed to tell the new member: %w", err)
		} else {
			a.newcomerTold = true
		}
	}
	if newcomerOnly {
		return notTold
	}
	return errors.Join(notTold, cli.tellOtherMembers(ctx, a, &rawID))
}

func (cli *Client) tellOtherMembers(ctx context.Context, a *GroupAddition, rawID *libsignalgo.GroupIdentifier) error {
	var result *GroupMessageSendResult
	var err error
	if !a.othersAsked {
		group, err := cli.FetchGroup(ctx, a.gid)
		if err != nil {
			return err
		}
		for _, id := range group.getMemberServiceIDs() {
			if id != cli.Store.ACIServiceID() && !slices.Contains(a.ids, id) {
				a.others = append(a.others, id)
			}
		}
		a.othersAsked = true
		if len(a.others) == 0 {
			cli.sendGroupSyncCopy(ctx, a.content, a.timestamp, &GroupMessageSendResult{}, rawID)
			return nil
		}
		var endorsements SendEndorsementCache
		if _, cached, ok := cli.GroupCache.Get(a.gid); ok && cached != nil {
			endorsements = *cached
		}
		result, err = cli.sendToGroupWithSenderKey(ctx, rawID, a.others, endorsements, a.content, a.timestamp, 0)
		if err != nil {
			return fmt.Errorf("failed to tell the members: %w", err)
		}
	} else if len(a.others) == 0 {
		return nil
	} else if result, err = cli.sendToGroup(ctx, a.others, a.content, a.timestamp, nil, rawID); err != nil {
		return fmt.Errorf("failed to tell the members: %w", err)
	}
	a.others = nil
	for _, failed := range result.FailedToSendTo {
		if !errors.Is(failed.Error, ErrUnregisteredUser) {
			a.others = append(a.others, failed.Recipient)
			err = failed.Error
		}
	}
	if len(a.others) > 0 {
		return fmt.Errorf("failed to tell %d members: %w", len(a.others), err)
	}
	return nil
}
