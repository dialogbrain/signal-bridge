package control

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestExists(t *testing.T) {
	for name, c := range map[string]struct {
		status        int
		body          string
		exists, known bool
	}{
		"exists":           {200, `{"exists":true}`, true, true},
		"gone":             {200, `{"exists":false,"more":1}`, false, true},
		"no field":         {200, `{}`, false, false},
		"null":             {200, `{"exists":null}`, false, false},
		"not a boolean":    {200, `{"exists":"false"}`, false, false},
		"another field":    {200, `{"Exists":false}`, false, false},
		"not an object":    {200, `false`, false, false},
		"bad JSON":         {200, `{"exists":false`, false, false},
		"a web page":       {200, `<html></html>`, false, false},
		"empty":            {200, ``, false, false},
		"too long":         {200, `{"exists":false,"x":"` + strings.Repeat("x", 5000) + `"}`, false, false},
		"another 2xx":      {203, `{"exists":false}`, false, false},
		"not found":        {404, `{"exists":false}`, false, false},
		"unauthorized":     {401, `{"exists":false}`, false, false},
		"server's failure": {500, `{"exists":false}`, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.EscapedPath() != "/base/accounts/a%2F1%3Fx" {
					t.Errorf("asked %s %s", r.Method, r.URL.EscapedPath())
				}
				if got := r.Header.Get("Authorization"); got != "Bearer the-token" {
					t.Errorf("Authorization = %q", got)
				}
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
			}))
			defer server.Close()
			exists, known := New(server.URL+"/base/", "the-token").Exists(context.Background(), "a/1?x")
			if exists != c.exists || known != c.known {
				t.Errorf("Exists = %v, %v, want %v, %v", exists, known, c.exists, c.known)
			}
		})
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			t.Error("the redirect was followed")
			_, _ = io.WriteString(w, `{"exists":false}`)
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer server.Close()
	if exists, known := New(server.URL, "t").Exists(context.Background(), "a"); exists || known {
		t.Errorf("Exists = %v, %v, want false, false", exists, known)
	}
}

func TestNoAnswerIsNotKnown(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	c := New(server.URL, "t")
	if c.http.Timeout != 10*time.Second {
		t.Errorf("timeout = %v, want 10s", c.http.Timeout)
	}
	c.http.Timeout = 50 * time.Millisecond
	if exists, known := c.Exists(context.Background(), "a"); exists || known {
		t.Errorf("slow server: Exists = %v, %v, want false, false", exists, known)
	}
	close(release)
	server.Close()
	if exists, known := c.Exists(context.Background(), "a"); exists || known {
		t.Errorf("no server: Exists = %v, %v, want false, false", exists, known)
	}
	if exists, known := New("://", "t").Exists(context.Background(), "a"); exists || known {
		t.Errorf("bad address: Exists = %v, %v, want false, false", exists, known)
	}
}
