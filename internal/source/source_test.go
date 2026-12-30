package source

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func sources(t *testing.T, hosts string, limit int64) *Sources {
	t.Helper()
	s, err := New(hosts, limit)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHosts(t *testing.T) {
	s := sources(t, " files.example.com, https://b.example.com:8443,http://internal:9000/ ,[::1]:9443,", 1)
	for address, want := range map[string]bool{
		"https://files.example.com/a?signature=1":  true,
		"https://FILES.example.com:443/a":          true,
		"HTTPS://files.example.com":                true,
		"https://b.example.com:8443/a":             true,
		"http://internal:9000/a":                   true,
		"https://[::1]:9443/a":                     true,
		"http://files.example.com/a":               false, // not named with this scheme
		"https://internal:9000/a":                  false,
		"https://b.example.com/a":                  false,
		"https://files.example.com:8443/a":         false,
		"https://sub.files.example.com/a":          false,
		"https://files.example.com.example.org/a":  false,
		"https://files.example.com./a":             false,
		"https://files.example.com@example.org/a":  false,
		"https://example.org/files.example.com":    false,
		"https://user:pass@files.example.com/a":    false,
		"https://example.org#@files.example.com/a": false,
		"ftp://files.example.com/a":                false,
		"file:///etc/passwd":                       false,
		"https:files.example.com/a":                false,
		"//files.example.com/a":                    false,
		"files.example.com/a":                      false,
		"https://files.example.com/a\n":            false,
		"":                                         false,
	} {
		if got := s.Allows(address); got != want {
			t.Errorf("Allows(%q) = %v, want %v", address, got, want)
		}
	}
	if s.Empty() {
		t.Error("the list is empty")
	}
	for _, none := range []string{"", " , "} {
		if s := sources(t, none, 1); !s.Empty() || s.Allows("https:///a") || s.Allows("https://files.example.com/a") {
			t.Errorf("%q allows something", none)
		}
	}
	for _, bad := range []string{
		"*.example.com", "ftp://a", "https://", "a/path", "https://a?b", "user@a", "a:port", "a b", "a#b",
	} {
		if _, err := New("fine.example.com,"+bad, 1); err == nil || !strings.Contains(err.Error(), bad) {
			t.Errorf("%q: error = %v, want one that names it", bad, err)
		}
	}
}

func TestFetch(t *testing.T) {
	const limit = 100_000
	hang := make(chan struct{})
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("the redirect was followed")
	}))
	defer elsewhere.Close()
	mux := http.NewServeMux()
	send := func(w http.ResponseWriter, n int) { _, _ = w.Write(bytes.Repeat([]byte("a"), n)) }
	mux.HandleFunc("/file", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "" {
			t.Error("a compressed answer is asked for")
		}
		send(w, limit)
	})
	mux.HandleFunc("/said", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100001")
		send(w, limit+1)
	})
	mux.HandleFunc("/unsaid", func(w http.ResponseWriter, _ *http.Request) {
		for range 100 {
			send(w, limit)
			w.(http.Flusher).Flush()
		}
	})
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL, http.StatusFound)
	})
	mux.HandleFunc("/cut", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1000")
		send(w, 10)
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, _ *http.Request) {
		send(w, 10)
		w.(http.Flusher).Flush()
		<-hang
	})
	mux.HandleFunc("/partial", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusPartialContent) })
	server := httptest.NewTLSServer(mux)
	defer server.Close()
	defer close(hang)
	s := sources(t, server.URL, limit)
	s.client.Transport.(*http.Transport).TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig

	for path, c := range map[string]struct {
		err     error
		written int
	}{
		"/file":     {nil, limit},
		"/said":     {ErrTooLarge, 0},
		"/unsaid":   {ErrTooLarge, limit},
		"/redirect": {ErrRefused, 0},
		"/missing":  {ErrRefused, 0},
		"/partial":  {ErrRefused, 0},
		"/cut":      {ErrUnreachable, 10},
		"/slow":     {ErrUnreachable, 10},
	} {
		t.Run(path[1:], func(t *testing.T) {
			s.within = time.Minute
			if path == "/slow" {
				s.within = 200 * time.Millisecond
			}
			var got bytes.Buffer
			size, err := s.Fetch(context.Background(), server.URL+path+"?signature=secret", &got)
			if !errors.Is(err, c.err) || got.Len() != c.written || err == nil && size != int64(c.written) {
				t.Errorf("Fetch = %d, %v with %d bytes written, want %v with %d", size, err, got.Len(), c.err, c.written)
			}
			if err != nil && (strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), path)) {
				t.Errorf("error = %v, which has the address", err)
			}
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	if _, err := s.Fetch(ctx, server.URL+"/slow", new(bytes.Buffer)); !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
	if _, err := s.Fetch(context.Background(), server.URL+"/file", full{}); !errors.Is(err, errFull) || errors.Is(err, ErrUnreachable) {
		t.Errorf("error = %v, want that of the writer", err)
	}
}

var errFull = errors.New("no space")

type full struct{}

func (full) Write([]byte) (int, error) { return 0, errFull }

func TestNobodyAnswers(t *testing.T) {
	server := httptest.NewServer(nil)
	server.Close()
	_, err := sources(t, server.URL, 1).Fetch(context.Background(), server.URL+"/secret", new(bytes.Buffer))
	if !errors.Is(err, ErrUnreachable) || strings.Contains(err.Error(), "secret") {
		t.Errorf("error = %v, want ErrUnreachable without the address", err)
	}
}
