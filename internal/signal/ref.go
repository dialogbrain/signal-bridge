package signal

import (
	"errors"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
)

// ErrBadChat: this is not the reference of a chat.
var ErrBadChat = errors.New("not a chat reference")

const (
	userPrefix    = "signal:u:"
	groupPrefix   = "signal:g:"
	messagePrefix = "signal:"
	pniPrefix     = "PNI:"
)

// Chat is a private chat or a group. Its text form is its reference:
// signal:u:<aci>, signal:u:PNI:<uuid> for somebody known by phone number only,
// or signal:g:<group id>.
type Chat struct {
	// User is empty for a group.
	User libsignalgo.ServiceID
	// Group is empty for a private chat.
	Group types.GroupIdentifier
}

// String returns "" for no chat at all.
func (c Chat) String() string {
	if c == (Chat{}) {
		return ""
	}
	if c.Group != "" {
		return groupPrefix + string(c.Group)
	}
	return userPrefix + c.User.String()
}

// userChat is the chat with a person: by ACI if it is known, else by PNI.
func userChat(aci, pni uuid.UUID) Chat {
	if aci == uuid.Nil {
		return Chat{User: libsignalgo.NewPNIServiceID(pni)}
	}
	return Chat{User: libsignalgo.NewACIServiceID(aci)}
}

// ParseChat reads a reference, in exactly the form String writes it, or fails
// with ErrBadChat.
func ParseChat(ref string) (Chat, error) {
	if id, ok := strings.CutPrefix(ref, groupPrefix); ok {
		group, err := parseGroupID(id)
		return Chat{Group: group}, err
	}
	id, ok := strings.CutPrefix(ref, userPrefix)
	if !ok {
		return Chat{}, ErrBadChat
	}
	id, isPNI := strings.CutPrefix(id, pniPrefix)
	parsed, err := uuid.Parse(id)
	// Parse takes other ways to write a UUID too.
	if err != nil || parsed.String() != id || parsed == uuid.Nil {
		return Chat{}, ErrBadChat
	}
	if isPNI {
		return Chat{User: libsignalgo.NewPNIServiceID(parsed)}, nil
	}
	return Chat{User: libsignalgo.NewACIServiceID(parsed)}, nil
}

func parseGroupID(id string) (types.GroupIdentifier, error) {
	group := types.GroupIdentifier(id)
	raw, err := group.Bytes()
	if err != nil || raw.String() != id {
		return "", ErrBadChat
	}
	return group, nil
}

// libraryChat reads what the library calls a chat: the id of a person or of a group.
// It returns the zero Chat for anything else.
func libraryChat(id string) Chat {
	if user, err := libsignalgo.ServiceIDFromString(id); err == nil {
		if user.IsEmpty() {
			return Chat{}
		}
		return Chat{User: user}
	}
	group, _ := parseGroupID(id)
	return Chat{Group: group}
}

// MessageRef is the reference of a message, signal:<author aci>:<ms>, or
// signal:PNI:<uuid>:<ms> when only the PNI of its author is known. It is "" for an
// unknown author.
func MessageRef(author libsignalgo.ServiceID, ms uint64) string {
	if author.IsEmpty() {
		return ""
	}
	return messagePrefix + author.String() + ":" + strconv.FormatUint(ms, 10)
}
