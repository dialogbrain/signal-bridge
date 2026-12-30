package logid

import "testing"

func TestShort(t *testing.T) {
	for id, want := range map[string]string{
		"":               "",
		"123456":         "123456",
		"1234567":        "234567",
		"account-987654": "987654",
		"xéééééé":        "éééééé",
	} {
		if got := Short(id); got != want {
			t.Errorf("Short(%q) = %q, want %q", id, got, want)
		}
	}
}
