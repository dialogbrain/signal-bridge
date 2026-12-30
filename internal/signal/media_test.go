package signal

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/spool"
)

// mediaRig is a Media in front of a server that plays Signal's CDN.
type mediaRig struct {
	*Media
	server *server
	dir    string
	// busy ends the wait for a slot.
	busy chan time.Time
}

func newMediaRig(t *testing.T, limit int64) *mediaRig {
	t.Helper()
	r := &mediaRig{server: newServer(t), dir: t.TempDir(), busy: make(chan time.Time)}
	dir, err := spool.Open(r.dir)
	must(t, err)
	r.Media = NewMedia(testRefs(t), dir, limit)
	r.after = func(d time.Duration) <-chan time.Time {
		if d != time.Minute {
			t.Errorf("waits %v for a slot, want a minute", d)
		}
		return r.busy
	}
	return r
}

func (r *mediaRig) get(ctx context.Context, p *signalpb.AttachmentPointer) (*MediaFile, error) {
	return r.Open(ctx, testSelf.ACI, r.refs.Ref(testSelf.ACI, p))
}

// wantNoSpool checks that no file of the spool is open, and none is left.
func (r *mediaRig) wantNoSpool(t *testing.T) {
	t.Helper()
	if n := openFiles(t, r.dir); n != 0 {
		t.Errorf("%d spool files are open", n)
	}
	if left, err := os.ReadDir(r.dir); err != nil || len(left) != 0 {
		t.Errorf("left in the spool: %v, %v", left, err)
	}
}

// openFiles counts the open files that are, or were, in the directory.
func openFiles(t *testing.T, dir string) (n int) {
	t.Helper()
	list, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip("this system does not tell which files are open")
	}
	for _, e := range list {
		if to, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil && strings.HasPrefix(to, dir) {
			n++
		}
	}
	return n
}

// encrypted is a file as a phone puts it on the CDN, padded to padded bytes.
func encrypted(plain []byte, padded int) (*signalpb.AttachmentPointer, []byte) {
	key := bytes.Repeat([]byte("F"), 64)
	pad := aes.BlockSize - padded%aes.BlockSize
	body := make([]byte, aes.BlockSize+padded+pad) // with an IV of zeros
	copy(body[aes.BlockSize:], plain)
	copy(body[aes.BlockSize+padded:], bytes.Repeat([]byte{byte(pad)}, pad))
	block, err := aes.NewCipher(key[:32])
	if err != nil {
		panic(err)
	}
	cipher.NewCBCEncrypter(block, body[:aes.BlockSize]).CryptBlocks(body[aes.BlockSize:], body[aes.BlockSize:])
	mac := hmac.New(sha256.New, key[32:])
	mac.Write(body)
	body = mac.Sum(body)
	digest := sha256.Sum256(body)
	return pointer(func(p *signalpb.AttachmentPointer) {
		p.Key, p.Digest, p.Size = key, digest[:], proto.Uint32(uint32(len(plain)))
	}), body
}

func answerWith(body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }
}

// No client is there: only the reference is needed.
func TestMediaIsFetched(t *testing.T) {
	r := newMediaRig(t, 1<<20)
	want := bytes.Repeat([]byte("0123456789"), 10000)
	p, body := encrypted(want, 105000)
	var asked string
	r.server.setCDN(func(w http.ResponseWriter, q *http.Request) {
		asked = q.Host + q.URL.Path
		answerWith(body)(w, q)
	})
	f, err := r.get(context.Background(), p)
	must(t, err)
	if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, want) {
		t.Errorf("read %d bytes, %v, want what was sent", len(got), err)
	}
	if f.Size != int64(len(want)) || f.ContentType != "image/jpeg" || asked != "cdn3.signal.org/attachments/the-CDN_key.1" {
		t.Errorf("size %d, type %s, asked for %s", f.Size, f.ContentType, asked)
	}
	if n := openFiles(t, r.dir); n != 1 {
		t.Errorf("%d spool files are open, want 1", n)
	}
	must(t, f.Close())
	r.wantNoSpool(t)

	if _, err := r.Open(context.Background(), testSelf.PNI, r.refs.Ref(testSelf.ACI, p)); !errors.Is(err, ErrBadMediaRef) {
		t.Errorf("for another account: %v, want ErrBadMediaRef", err)
	}
}

// What a browser could run is never served as what it is.
func TestServedTypes(t *testing.T) {
	const other = "application/octet-stream"
	for mime, want := range map[string]string{
		"image/jpeg": "image/jpeg", "IMAGE/PNG": "image/png", "audio/ogg; codecs=opus": "audio/ogg", "audio/aac": "audio/aac",
		"video/mp4": "video/mp4", "application/pdf": "application/pdf", "text/plain": "text/plain",
		"text/x-signal-plain": "text/x-signal-plain",
		"":                    other, "text/html": other, "image/svg+xml": other, "text/xml": other, "application/xhtml+xml": other,
		"text/javascript": other, "image/": other, "image/png\r\nX: y": other, "something": other,
	} {
		if got := servedType(mime); got != want {
			t.Errorf("servedType(%q) = %s, want %s", mime, got, want)
		}
	}
}

// Phones pad a file by up to 5 %, which must not count.
func TestLimitIsOfTheFileItself(t *testing.T) {
	const limit = 100_000
	r := newMediaRig(t, limit)
	p, body := encrypted(make([]byte, limit), limit+limit/20)
	r.server.setCDN(answerWith(body))
	f, err := r.get(context.Background(), p)
	must(t, err)
	must(t, f.Close())

	r.server.setCDN(func(http.ResponseWriter, *http.Request) { t.Error("a file that is said to be too large was asked for") })
	p.Size = proto.Uint32(limit + 1)
	if _, err := r.get(context.Background(), p); !errors.Is(err, ErrTooLarge) {
		t.Errorf("error = %v, want ErrTooLarge", err)
	}
	r.wantNoSpool(t)
}

// endless sends until nobody listens any more.
func endless(length string, sent *atomic.Int64) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if length != "" {
			w.Header().Set("Content-Length", length)
		}
		chunk := make([]byte, 64<<10)
		for {
			n, err := w.Write(chunk)
			sent.Add(int64(n))
			if err != nil {
				return
			}
		}
	}
}

// Its sender says 1 KB, and the server sends without end.
func TestDownloadOverLimitIsCut(t *testing.T) {
	for name, c := range map[string]struct {
		limit  int64
		length string // that the server names
		stored int64  // at most
	}{
		"no length":              {1 << 20, "", encryptedSize(1 << 20)},
		"a length over it":       {1 << 20, "1099511627776", 0},
		"said to be a small one": {100 << 20, "", encryptedSize(largeMedia)},
	} {
		t.Run(name, func(t *testing.T) {
			r := newMediaRig(t, c.limit)
			var sent atomic.Int64
			r.server.setCDN(endless(c.length, &sent))
			p, _ := encrypted(make([]byte, 1000), 1000)
			if _, err := r.get(context.Background(), p); !errors.Is(err, ErrTooLarge) {
				t.Errorf("error = %v, want ErrTooLarge", err)
			}
			r.wantNoSpool(t)

			f, err := os.Create(filepath.Join(t.TempDir(), "file"))
			must(t, err)
			defer f.Close()
			if err := download(context.Background(), p, nil, f, encryptedSize(min(c.limit, largeMedia)), time.Minute); !errors.Is(err, ErrTooLarge) {
				t.Errorf("error = %v, want ErrTooLarge", err)
			}
			info, err := f.Stat()
			must(t, err)
			if info.Size() != c.stored {
				t.Errorf("%d bytes are in the file, want %d: not one over the limit", info.Size(), c.stored)
			}
			t.Logf("limit %d for the encrypted file: %d stored, about %d sent by the server for each of 2 requests",
				encryptedSize(min(c.limit, largeMedia)), info.Size(), sent.Load()/2)
		})
	}
}

func TestMediaThatCannotBeHad(t *testing.T) {
	r := newMediaRig(t, 1<<20)
	r.stall = 200 * time.Millisecond
	p, body := encrypted(make([]byte, 5000), 5000)
	status := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = w.Write(body)
		}
	}
	other := func(change func(p *signalpb.AttachmentPointer)) *signalpb.AttachmentPointer {
		p := proto.Clone(p).(*signalpb.AttachmentPointer)
		change(p)
		return p
	}
	digestOf := func(body []byte) *signalpb.AttachmentPointer {
		return other(func(p *signalpb.AttachmentPointer) {
			digest := sha256.Sum256(body)
			p.Digest = digest[:]
		})
	}
	hang := make(chan struct{})
	defer close(hang)
	for name, c := range map[string]struct {
		pointer *signalpb.AttachmentPointer
		cdn     http.HandlerFunc
		want    error
	}{
		"not found": {p, status(404), ErrMediaExpired},
		"forbidden": {p, status(403), ErrMediaExpired},
		"bad":       {p, status(400), ErrCDN},
		"too many":  {p, status(429), ErrCDN},
		"failed":    {p, status(500), ErrCDN},
		"not all":   {p, status(206), ErrCDN},
		"nowhere":   {p, status(302), ErrCDN},
		"cut": {p, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			_, _ = w.Write(body[:100])
		}, ErrCDN},
		"no answer": {p, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, ErrCDN},
		"never answers": {p, func(_ http.ResponseWriter, q *http.Request) {
			select {
			case <-hang:
			case <-q.Context().Done():
			}
		}, ErrCDN},
		"stalls": {p, func(w http.ResponseWriter, q *http.Request) {
			_, _ = w.Write(body[:100])
			w.(http.Flusher).Flush()
			select {
			case <-hang:
			case <-q.Context().Done():
			}
		}, ErrCDN},
		"other bytes": {p, answerWith(append([]byte("x"), body[1:]...)), ErrMediaDamaged},
		"empty":       {p, answerWith(nil), ErrMediaDamaged},
		"wrong key":   {other(func(p *signalpb.AttachmentPointer) { p.Key = make([]byte, 64) }), answerWith(body), ErrMediaDamaged},
		"smaller than said": {
			other(func(p *signalpb.AttachmentPointer) { p.Size = proto.Uint32(6000) }), answerWith(body), ErrMediaDamaged,
		},
		"too short for a file": {digestOf(body[:10]), answerWith(body[:10]), ErrMediaDamaged},
		"nothing of a file":    {digestOf(nil), answerWith(nil), ErrMediaDamaged},
	} {
		t.Run(name, func(t *testing.T) {
			r.server.setCDN(c.cdn)
			_, err := r.get(context.Background(), c.pointer)
			if !errors.Is(err, c.want) {
				t.Errorf("error = %v, want %v", err, c.want)
			}
			if err != nil && strings.Contains(err.Error(), "the-CDN_key") {
				t.Errorf("error = %v, which has the place of the file", err)
			}
			r.wantNoSpool(t)
		})
	}

	r.stall = time.Minute
	asked := make(chan struct{})
	r.server.setCDN(func(_ http.ResponseWriter, q *http.Request) {
		close(asked)
		<-q.Context().Done()
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-asked
		cancel()
	}()
	if _, err := r.get(ctx, p); !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want that the caller has gone", err)
	}
	r.wantNoSpool(t)
}

// Slow is no failure as long as something comes.
func TestSlowDownload(t *testing.T) {
	r := newMediaRig(t, 1<<20)
	r.stall = 200 * time.Millisecond
	p, body := encrypted(make([]byte, 5000), 5000)
	r.server.setCDN(func(w http.ResponseWriter, _ *http.Request) {
		for part := range len(body)/500 + 1 {
			_, _ = w.Write(body[part*500 : min(len(body), part*500+500)])
			w.(http.Flusher).Flush()
			time.Sleep(30 * time.Millisecond)
		}
	})
	f, err := r.get(context.Background(), p)
	must(t, err)
	must(t, f.Close())
}

func TestDownloadsAtOnce(t *testing.T) {
	r := newMediaRig(t, 100<<20)
	small, body := encrypted(make([]byte, 5000), 5000)
	large := proto.Clone(small).(*signalpb.AttachmentPointer)
	large.Size = proto.Uint32(largeMedia + 1) // which turns out to be wrong
	asked, goOn := make(chan struct{}, 10), make(chan struct{})
	end := sync.OnceFunc(func() { close(goOn) })
	defer end()
	r.server.setCDN(func(w http.ResponseWriter, _ *http.Request) {
		asked <- struct{}{}
		<-goOn
		_, _ = w.Write(body)
	})
	type answer struct {
		file *MediaFile
		err  error
	}
	get := func(p *signalpb.AttachmentPointer) <-chan answer {
		a := make(chan answer, 1)
		go func() {
			f, err := r.get(context.Background(), p)
			a <- answer{f, err}
		}()
		return a
	}
	noneAsked := func() {
		t.Helper()
		select {
		case <-asked:
			t.Fatal("one more is fetched")
		case <-time.After(20 * time.Millisecond):
		}
	}
	first := get(large)
	waitFor(t, asked, "the large one")
	second := get(large)
	noneAsked()
	send(t, r.busy, time.Time{}, "the end of the wait")
	if a := waitFor(t, second, "the second large one"); !errors.Is(a.err, ErrMediaBusy) {
		t.Errorf("error = %v, want ErrMediaBusy", a.err)
	}
	var running []<-chan answer
	for range 3 { // which the large one that waited has not kept away
		running = append(running, get(small))
		waitFor(t, asked, "a small one")
	}
	fifth := get(small)
	noneAsked()
	send(t, r.busy, time.Time{}, "the end of the wait")
	if a := waitFor(t, fifth, "the fifth"); !errors.Is(a.err, ErrMediaBusy) {
		t.Errorf("error = %v, want ErrMediaBusy", a.err)
	}
	next := get(small)
	noneAsked()
	goOn <- struct{}{}
	goOn <- struct{}{}
	goOn <- struct{}{}
	goOn <- struct{}{}
	if a := waitFor(t, first, "the large one"); !errors.Is(a.err, ErrMediaDamaged) {
		t.Errorf("error = %v, want ErrMediaDamaged", a.err)
	}
	// A slot is taken until the file is closed: that bounds the disk too.
	waitFor(t, asked, "the next, in the place of the large one")
	after := get(small)
	noneAsked()
	for _, a := range running {
		f := waitFor(t, a, "a small one")
		must(t, f.err)
		must(t, f.file.Close())
		_ = f.file.Close() // gives back one slot all the same
	}
	waitFor(t, asked, "the last")
	end()
	for _, a := range []<-chan answer{next, after} {
		f := waitFor(t, a, "the last ones")
		must(t, f.err)
		must(t, f.file.Close())
	}
	r.wantNoSpool(t)
}
