package signal

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestUnlink(t *testing.T) {
	creds := Creds{ACI: uuid.New(), DeviceID: 3, Password: "secret-password"}
	client := web.SignalHTTPClient
	defer func() { web.SignalHTTPClient = client }()
	for status, done := range map[int]bool{
		200: true, 204: true, 401: true, 403: true, 404: true,
		302: false, 400: false, 429: false, 500: false, 503: false,
	} {
		web.SignalHTTPClient = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodDelete || r.URL.String() != "https://chat.signal.org/v1/devices/3" {
				t.Errorf("sent %s %s", r.Method, r.URL)
			}
			if user, password, _ := r.BasicAuth(); user != creds.ACI.String()+".3" || password != creds.Password {
				t.Errorf("credentials = %q, %q", user, password)
			}
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
		})}
		if err := Unlink(context.Background(), creds); (err == nil) != done {
			t.Errorf("%d: error = %v, want done = %v", status, err, done)
		}
	}
	web.SignalHTTPClient = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})}
	if err := Unlink(context.Background(), creds); err == nil || strings.Contains(err.Error(), creds.Password) {
		t.Errorf("without an answer: error = %v", err)
	}
}
