package signal

import (
	"cmp"
	"strings"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
)

// maxContacts is how many contacts of a message are told, and how many numbers and
// mail addresses of each. The sender can put in any number of them.
const maxContacts = 20

// contacts are the contact cards of a message, with the numbers and the addresses as
// the sender has written them. cut tells that there were more.
func contacts(cards []*signalpb.DataMessage_Contact) (list []any, cut bool) {
	cards, cut = firstOf(cards)
	for _, card := range cards {
		numbers, more := values(card.GetNumber())
		emails, evenMore := values(card.GetEmail())
		cut = cut || more || evenMore
		list = append(list, map[string]any{"name": contactName(card), "numbers": numbers, "emails": emails})
	}
	return list, cut
}

func firstOf[T any](all []T) (first []T, cut bool) {
	return all[:min(len(all), maxContacts)], len(all) > maxContacts
}

func values[T interface{ GetValue() string }](all []T) (list []any, cut bool) {
	all, cut = firstOf(all)
	list = []any{}
	for _, v := range all {
		list = append(list, v.GetValue())
	}
	return list, cut
}

func contactName(card *signalpb.DataMessage_Contact) string {
	n := card.GetName()
	parts := []string{n.GetPrefix(), n.GetGivenName(), n.GetMiddleName(), n.GetFamilyName(), n.GetSuffix()}
	full := strings.Join(strings.Fields(strings.Join(parts, " ")), " ")
	return cmp.Or(full, strings.TrimSpace(n.GetNickname()), card.GetOrganization())
}
