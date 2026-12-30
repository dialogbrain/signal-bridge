package logid

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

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

func TestError(t *testing.T) {
	for text, want := range map[string]string{
		"account 0f2f9d3f-c9e7-4fa0-86b4-d5a7c62071cf has no PNI":                        "account 2071cf has no PNI",
		"PNI:0F2F9D3F-C9E7-4FA0-86B4-D5A7C62071CF, 0f2f9d3f-c9e7-4fa0-86b4-d5a7c6abcdef": "PNI:2071CF, abcdef",
		"status 500": "status 500",
	} {
		if got := Error(errors.New(text)); got.Error() != want {
			t.Errorf("Error(%q) = %q, want %q", text, got, want)
		}
	}
	if Error(nil) != nil {
		t.Error("no error became one")
	}
}

func TestTypes(t *testing.T) {
	inner := errors.New("secret")
	for want, err := range map[string]error{
		"":                                      nil,
		"*errors.errorString":                   inner,
		"*fmt.wrapError > *errors.errorString":  fmt.Errorf("a: %w", inner),
		"*fmt.wrapErrors > *errors.errorString": fmt.Errorf("%w: %w", os.ErrClosed, inner),
		"*errors.joinError > *fs.PathError > *errors.errorString": errors.Join(inner, &os.PathError{Op: "secret", Err: inner}),
	} {
		if got := Types(err); got != want {
			t.Errorf("Types(%v) = %q, want %q", err, got, want)
		}
	}
}
