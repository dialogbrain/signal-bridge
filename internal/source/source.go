// Package source fetches the files that are to be sent.
package source

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// fetchWithin is how long the fetching of one file may take.
const fetchWithin = time.Minute

// The errors of Fetch, but for that of its context and those of the writer.
var (
	// ErrUnreachable: the server has given no answer, or not all of it in time.
	ErrUnreachable = errors.New("the source of the file cannot be reached")
	// ErrRefused: the server has answered, but not with the file.
	ErrRefused = errors.New("the source of the file has refused it")
	// ErrTooLarge: the file is larger than the limit.
	ErrTooLarge = errors.New("the file to send is too large")
)

// Sources are the servers files may be fetched from.
type Sources struct {
	allowed map[string]bool // see origin
	limit   int64
	client  *http.Client
	within  time.Duration // replaced by tests
}

// New reads a list of hosts, host or host:port separated by commas. They are asked over
// https, but for one that is written as http://host. limit is that of a file, in bytes.
func New(hosts string, limit int64) (*Sources, error) {
	s := &Sources{allowed: map[string]bool{}, limit: limit, within: fetchWithin}
	for entry := range strings.SplitSeq(hosts, ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		address := entry
		if !strings.Contains(entry, "://") {
			address = "https://" + entry
		}
		u, err := url.Parse(address)
		if err != nil || origin(u) == "" || strings.Contains(u.Host, "*") || u.String() != u.Scheme+"://"+u.Host+u.Path ||
			strings.Trim(u.Path, "/") != "" {
			return nil, fmt.Errorf("%q is not a host, host:port or http://host", entry)
		}
		s.allowed[origin(u)] = true
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true // the limit is for what comes, as it comes
	s.client = &http.Client{
		Transport: transport,
		// The host it leads to may be any.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return s, nil
}

// origin is the scheme, host and port of an address, always written in the same way. It
// is "" if there is none, or anything but http and https.
func origin(u *url.URL) string {
	port := map[string]string{"https": "443", "http": "80"}[u.Scheme]
	if port == "" || u.Hostname() == "" || u.User != nil {
		return ""
	}
	return u.Scheme + "://" + net.JoinHostPort(strings.ToLower(u.Hostname()), cmp.Or(u.Port(), port))
}

// Empty says that there is no server at all.
func (s *Sources) Empty() bool { return len(s.allowed) == 0 }

// Allows says whether the address is on one of the servers.
func (s *Sources) Allows(address string) bool {
	u, err := url.Parse(address)
	return err == nil && s.allowed[origin(u)]
}

// Fetch writes the file at an address, which must be allowed, and returns its size. No
// error has the address in it: that is often a key to the file.
func (s *Sources) Fetch(ctx context.Context, address string, into io.Writer) (size int64, err error) {
	limited, cancel := context.WithTimeout(ctx, s.within)
	defer cancel()
	defer func() {
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
	}()
	req, err := http.NewRequestWithContext(limited, http.MethodGet, address, nil)
	if err != nil {
		return 0, ErrUnreachable
	}
	resp, err := s.client.Do(req)
	if err != nil {
		if u := (*url.Error)(nil); errors.As(err, &u) {
			err = u.Err
		}
		return 0, fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode != http.StatusOK:
		return 0, fmt.Errorf("%w: status %d", ErrRefused, resp.StatusCode)
	case resp.ContentLength > s.limit:
		return 0, ErrTooLarge
	}
	body := &body{from: resp.Body, left: s.limit}
	return io.Copy(into, body)
}

// body is that of an answer, up to a limit. Its errors are told from those of the writer.
type body struct {
	from io.Reader
	left int64
}

func (b *body) Read(p []byte) (int, error) {
	// One byte more than there may be tells whether it is all.
	n, err := b.from.Read(p[:min(int64(len(p)), b.left+1)])
	if b.left -= int64(n); b.left < 0 {
		return n - 1, ErrTooLarge
	}
	if err != nil && err != io.EOF {
		err = fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	return n, err
}
