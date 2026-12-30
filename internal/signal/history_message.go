package signal

import (
	"context"
	"math"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"
)

// archivedMessage is an item of an archive as the message it once was, with as much as
// our events tell.
type archivedMessage struct {
	*signalpb.DataMessage
	reactions []*backuppb.Reaction
	// deleted: its author, or an admin, has deleted it for everybody.
	deleted bool
	// plainHashes are the hashes of the decrypted files, where the archive has these.
	plainHashes map[*signalpb.AttachmentPointer][]byte
}

// message returns nil for what is no message.
func (h *HistoryReader) message(ctx context.Context, item *backuppb.ChatItem) (*archivedMessage, error) {
	m := &archivedMessage{
		DataMessage: &signalpb.DataMessage{ExpireTimer: proto.Uint32(archivedSeconds(item.GetExpiresInMs()))},
		plainHashes: make(map[*signalpb.AttachmentPointer][]byte),
	}
	switch content := item.Item.(type) {
	case *backuppb.ChatItem_StandardMessage:
		from := content.StandardMessage
		m.reactions = from.GetReactions()
		m.Body, m.BodyRanges = proto.String(from.GetText().GetBody()), archivedMentions(from.GetText())
		if from.GetLongText() != nil {
			long := m.file(from.GetLongText(), false)
			long.ContentType = proto.String(LongTextType)
			m.Attachments = append(m.Attachments, long)
		}
		for _, a := range from.GetAttachments() {
			voice := a.GetFlag() == backuppb.MessageAttachment_VOICE_MESSAGE
			m.Attachments = append(m.Attachments, m.file(a.GetPointer(), voice))
		}
		if q := from.GetQuote(); q != nil {
			author, err := h.member(ctx, q.GetAuthorId())
			if err != nil {
				return nil, err
			}
			m.Quote = &signalpb.DataMessage_Quote{
				Id: proto.Uint64(q.GetTargetSentTimestamp()), Text: proto.String(q.GetText().GetBody()), AuthorAciBinary: author.ACI[:],
			}
		}
	case *backuppb.ChatItem_ContactMessage:
		m.reactions = content.ContactMessage.GetReactions()
		m.Contact = []*signalpb.DataMessage_Contact{archivedContact(content.ContactMessage.GetContact())}
	case *backuppb.ChatItem_StickerMessage:
		m.reactions = content.StickerMessage.GetReactions()
		m.Sticker = &signalpb.DataMessage_Sticker{Data: m.file(content.StickerMessage.GetSticker().GetData(), false)}
	case *backuppb.ChatItem_ViewOnceMessage:
		m.reactions = content.ViewOnceMessage.GetReactions()
		m.IsViewOnce = proto.Bool(true)
	case *backuppb.ChatItem_RemoteDeletedMessage, *backuppb.ChatItem_AdminDeletedMessage:
		m.deleted = true
	// Of these only the kind is told, as when they are new.
	case *backuppb.ChatItem_Poll:
		m.reactions = content.Poll.GetReactions()
		m.PollCreate = &signalpb.DataMessage_PollCreate{}
	case *backuppb.ChatItem_PaymentNotification:
		m.Payment = &signalpb.DataMessage_Payment{}
	case *backuppb.ChatItem_GiftBadge:
		m.GiftBadge = &signalpb.DataMessage_GiftBadge{}
	default: // a change of the group, a call, or an answer to a story
		return nil, nil
	}
	return m, nil
}

// file is a file of the archive as a message has it. It can be fetched only if it is
// still where files on their way are: the archive's own place for files is not ours.
func (m *archivedMessage) file(from *backuppb.FilePointer, voice bool) *signalpb.AttachmentPointer {
	place := from.GetLocatorInfo()
	p := &signalpb.AttachmentPointer{
		ContentType: proto.String(from.GetContentType()), FileName: proto.String(from.GetFileName()),
		Width: proto.Uint32(from.GetWidth()), Height: proto.Uint32(from.GetHeight()), Size: proto.Uint32(place.GetSize()),
	}
	if voice {
		p.Flags = proto.Uint32(uint32(signalpb.AttachmentPointer_VOICE_MESSAGE))
	}
	if key := place.GetTransitCdnKey(); key != "" {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnKey{CdnKey: key}
		p.CdnNumber, p.Key, p.Digest = place.TransitCdnNumber, place.GetKey(), place.GetEncryptedDigest()
		if hash := place.GetPlaintextHash(); hash != nil {
			m.plainHashes[p] = hash
		}
	}
	return p
}

func archivedMentions(text *backuppb.Text) (list []*signalpb.BodyRange) {
	for _, r := range text.GetBodyRanges() {
		if aci := r.GetMentionAci(); aci != nil {
			list = append(list, &signalpb.BodyRange{
				Start: proto.Uint32(r.GetStart()), Length: proto.Uint32(r.GetLength()),
				AssociatedValue: &signalpb.BodyRange_MentionAciBinary{MentionAciBinary: aci},
			})
		}
	}
	return list
}

func archivedContact(from *backuppb.ContactAttachment) *signalpb.DataMessage_Contact {
	n := from.GetName()
	c := &signalpb.DataMessage_Contact{
		Organization: proto.String(from.GetOrganization()),
		Name: &signalpb.DataMessage_Contact_Name{
			Prefix: proto.String(n.GetPrefix()), GivenName: proto.String(n.GetGivenName()), MiddleName: proto.String(n.GetMiddleName()),
			FamilyName: proto.String(n.GetFamilyName()), Suffix: proto.String(n.GetSuffix()), Nickname: proto.String(n.GetNickname()),
		},
	}
	for _, number := range from.GetNumber() {
		c.Number = append(c.Number, &signalpb.DataMessage_Contact_Phone{Value: proto.String(number.GetValue())})
	}
	for _, email := range from.GetEmail() {
		c.Email = append(c.Email, &signalpb.DataMessage_Contact_Email{Value: proto.String(email.GetValue())})
	}
	return c
}

func archivedSeconds(ms uint64) uint32 { return uint32(min(ms/1000, math.MaxUint32)) }

// ArchivedTimer returns after how many seconds the messages of a chat disappear, 0 for
// never, and the version of that.
func ArchivedTimer(chat *backuppb.Chat) (timer, version uint32) {
	return archivedSeconds(chat.GetExpirationTimerMs()), chat.GetExpireTimerVersion()
}
