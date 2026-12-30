package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

// fakeMedia has one file.
type fakeMedia struct {
	called  []string
	content []byte
	err     error
	closed  chan struct{}
	// wait is how long it takes to fetch the file.
	wait time.Duration
}

type closing struct {
	io.Reader
	closed chan struct{}
}

func (c closing) Close() error {
	c.closed <- struct{}{}
	return nil
}

func (f *fakeMedia) OpenMedia(ctx context.Context, id, ref string) (*signal.MediaFile, error) {
	f.called = []string{id, ref}
	select {
	case <-time.After(f.wait):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if f.err != nil {
		return nil, f.err
	}
	return &signal.MediaFile{
		ReadCloser: closing{bytes.NewReader(f.content), f.closed}, ContentType: "image/png", Size: int64(len(f.content)),
	}, nil
}

func waitClosed(t *testing.T, r *rig) {
	t.Helper()
	select {
	case <-r.media.closed:
	case <-time.After(20 * time.Second):
		t.Fatal("the file is not closed")
	}
}

func TestMediaIsServed(t *testing.T) {
	r := newRig()
	r.media.content = bytes.Repeat([]byte("0123456789"), 10000)
	w := r.ask("GET", "/accounts/a%2Fb/media/some-ref", "")
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), r.media.content) {
		t.Errorf("answer = %d with %d bytes", w.Code, w.Body.Len())
	}
	want := http.Header{"Content-Type": {"image/png"}, "Content-Length": {"100000"}, "X-Content-Type-Options": {"nosniff"}}
	if !reflect.DeepEqual(w.Header(), want) {
		t.Errorf("header = %v, want %v", w.Header(), want)
	}
	if !reflect.DeepEqual(r.media.called, []string{"a/b", "some-ref"}) {
		t.Errorf("called with %q", r.media.called)
	}
	waitClosed(t, r)
	wantError(t, r.do("GET", "/accounts/a/media/some-ref", "", ""), 401, "unauthorized")
}

func TestMediaErrors(t *testing.T) {
	r := newRig()
	for err, want := range map[error]struct {
		status int
		code   string
	}{
		signal.ErrBadMediaRef:     {400, "bad_ref"},
		session.ErrUnknownAccount: {404, "unknown_account"},
		signal.ErrMediaExpired:    {410, "expired"},
		signal.ErrTooLarge:        {413, "too_large"},
		signal.ErrMediaDamaged:    {422, "damaged"},
		signal.ErrCDN:             {502, "cdn"},
		signal.ErrMediaBusy:       {503, "busy"},
		session.ErrStorage:        {503, "storage"},
		errors.New("no space"):    {500, "internal"},
	} {
		r.media.err = fmt.Errorf("secret: %w", err)
		w := r.ask("GET", "/accounts/a/media/some-ref", "")
		wantError(t, w, want.status, want.code)
		if strings.Contains(w.Body.String(), "secret") {
			t.Errorf("answer = %s, which has the text of the error", w.Body)
		}
	}
}

func TestSendMedia(t *testing.T) {
	r := newRig()
	const body = `{"chat":"c","timestamp":5,"text":"hi","mentions":[{"aci":"x","start":1,"length":2}],` +
		`"quote":{"author":"x","timestamp":1,"text":"?"},"resend_unknown":true,"files":[` +
		`{"url":"https://h/a?secret","filename":"a.png","mime":"image/png","voice":true,"width":1,"height":2},{"url":"https://h/b"}]}`
	if w := r.ask("POST", "/accounts/a/send-media", body); w.Code != 200 {
		t.Errorf("answer = %d %s", w.Code, w.Body)
	}
	want := []any{"a", session.SendRequest{
		Kind: "message", Chat: "c", Timestamp: 5, Text: "hi", ResendUnknown: true,
		Mentions: []session.Mention{{ACI: "x", Start: 1, Length: 2}},
		Quote:    &session.Quote{Target: session.Target{Author: "x", Timestamp: 1}, Text: "?"},
		Files: []session.File{
			{URL: "https://h/a?secret", Filename: "a.png", Mime: "image/png", Voice: true, Width: 1, Height: 2}, {URL: "https://h/b"},
		},
	}}
	if !reflect.DeepEqual(r.sends.called, want) {
		t.Errorf("called with %+v\nwant %+v", r.sends.called, want)
	}
	r.sends.called = nil
	for _, none := range []string{`{}`, `{"files":[]}`} {
		wantError(t, r.ask("POST", "/accounts/a/send-media", none), 400, "bad_files")
	}
	wantError(t, r.ask("POST", "/accounts/a/send-media", `{"files":[{"width":-1}]}`), 400, "bad_json")
	wantError(t, r.ask("POST", "/accounts/a/send", `{"files":[{"url":"x"}]}`), 400, "bad_json")
	if r.sends.called != nil {
		t.Errorf("called with %+v", r.sends.called)
	}
	r.sends.err = session.ErrNoSources
	wantError(t, r.ask("POST", "/accounts/a/send-media", body), 403, "media_source_not_allowed")
}

// The path has the reference, and the body an address that is a key.
func TestPathNotLogged(t *testing.T) {
	r := newRig()
	r.ask("GET", "/accounts/some-account/media/some-ref", "")
	r.media.err = signal.ErrMediaExpired
	r.ask("GET", "/accounts/some-account/media/some-ref", "")
	r.do("GET", "/accounts/some-account/media/some-ref", "", "")
	r.ask("GET", "/accounts/some-account/media/some-ref/more", "")
	r.ask("POST", "/accounts/some-account/send-media", `{"files":[{"url":"https://some-host/some-path"}]}`)
	logs := r.logs.String()
	if strings.Contains(logs, "some-") {
		t.Errorf("the log tells too much: %s", logs)
	}
	for _, want := range []string{`"route":"GET /accounts/{id}/media/{ref}","status":200`, `"route":"POST /accounts/{id}/send-media","status":200`} {
		if !strings.Contains(logs, want) {
			t.Errorf("log = %s, want %s", logs, want)
		}
	}
}

// serve starts a server as the process does, with short limits, and asks it for the file.
func serve(t *testing.T, r *rig, stall time.Duration) (ask func(conn net.Conn) error, dial func() net.Conn) {
	t.Helper()
	r.Handler.(*server).stall = stall
	s := httptest.NewUnstartedServer(r)
	s.Config.ReadTimeout, s.Config.IdleTimeout = 50*time.Millisecond, time.Minute
	s.Start()
	t.Cleanup(func() {
		s.CloseClientConnections()
		s.Close()
	})
	return func(conn net.Conn) error {
			_, err := fmt.Fprintf(conn, "GET /accounts/a/media/r HTTP/1.1\r\nHost: h\r\nAuthorization: Bearer %s\r\n\r\n", token)
			return err
		}, func() net.Conn {
			conn, err := net.Dial("tcp", s.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			_ = conn.(*net.TCPConn).SetReadBuffer(64 << 10)
			return conn
		}
}

func TestSlowReaderIsNotCut(t *testing.T) {
	r := newRig()
	r.media.content = make([]byte, 16<<20)
	const stall = 250 * time.Millisecond
	ask, dial := serve(t, r, stall)
	conn := dial()
	began := time.Now()
	if err := ask(conn); err != nil {
		t.Fatal(err)
	}
	total, chunk := 0, make([]byte, 256<<10)
	for total < len(r.media.content) {
		n, err := conn.Read(chunk)
		if err != nil {
			t.Fatalf("cut after %d bytes: %v", total, err)
		}
		total += n
		time.Sleep(time.Duration(n) * 600 * time.Millisecond / time.Duration(len(r.media.content)))
	}
	if took := time.Since(began); took < 2*stall {
		t.Fatalf("took %v, which proves nothing", took)
	}
	waitClosed(t, r)
}

func TestStalledReaderIsCut(t *testing.T) {
	r := newRig()
	r.media.content = make([]byte, 16<<20)
	ask, dial := serve(t, r, 50*time.Millisecond)
	conn := dial()
	if err := ask(conn); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, r) // nothing is read meanwhile
	if n, err := io.Copy(io.Discard, conn); err == nil && n >= int64(len(r.media.content)) {
		t.Errorf("%d bytes have come all the same", n)
	}
}

// Fetching the file may take longer than reading a request, and the limit for writing it
// is not left for the next answer on the connection.
func TestNextRequestAfterAFile(t *testing.T) {
	r := newRig()
	r.media.content, r.media.wait = []byte("hello"), 100*time.Millisecond
	ask, dial := serve(t, r, 50*time.Millisecond)
	conn := dial()
	readTo := func(end string) {
		t.Helper()
		var got []byte
		for buf := make([]byte, 1000); !bytes.HasSuffix(got, []byte(end)); {
			n, err := conn.Read(buf)
			if err != nil {
				t.Fatalf("got %q, %v", got, err)
			}
			got = append(got, buf[:n]...)
		}
	}
	if err := ask(conn); err != nil {
		t.Fatal(err)
	}
	readTo("hello")
	waitClosed(t, r)
	time.Sleep(100 * time.Millisecond)
	if _, err := io.WriteString(conn, "GET /live HTTP/1.1\r\nHost: h\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	readTo(`{"ok":true}`)
}
