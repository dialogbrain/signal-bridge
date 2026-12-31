package signal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"

	"github.com/dialogbrain/signal-bridge/internal/spool"
)

const (
	// maxMedia is how many files are fetched, or open, at once, and only one of them
	// can be larger than largeMedia.
	maxMedia   = 4
	largeMedia = 25 << 20
	// mediaSlotWithin is how long others wait for that.
	mediaSlotWithin = time.Minute
	// cdnStallsAfter is how long Signal's CDN may send nothing.
	cdnStallsAfter = time.Minute
)

// The errors of Media.Open, besides ErrBadMediaRef, ErrTooLarge and that of its context.
// Any other is of the bridge's own disk.
var (
	// ErrMediaExpired: Signal keeps files for some weeks only.
	ErrMediaExpired = errors.New("Signal no longer has the file")
	// ErrMediaDamaged: what Signal has is not what the sender has described.
	ErrMediaDamaged = errors.New("the file is not the one its sender has described")
	ErrCDN          = errors.New("Signal's file server has failed")
	ErrMediaBusy    = errors.New("too many files are being fetched")
)

// servedTypes are the types that are served as what they are. A browser runs nothing that
// is in them.
var servedTypes = map[string]bool{
	"image/jpeg": true, "image/png": true, "image/apng": true, "image/gif": true, "image/webp": true, "image/heic": true,
	"image/heif": true, "image/avif": true, "image/bmp": true, "image/tiff": true,
	"audio/aac": true, "audio/mp4": true, "audio/x-m4a": true, "audio/mpeg": true, "audio/ogg": true, "audio/opus": true,
	"audio/wav": true, "audio/x-wav": true, "audio/webm": true, "audio/flac": true, "audio/amr": true, "audio/3gpp": true,
	"video/mp4": true, "video/webm": true, "video/quicktime": true, "video/3gpp": true, "video/ogg": true,
	"application/pdf": true, "text/plain": true, LongTextType: true,
}

// servedType returns a type as it is served. Senders write anything there.
func servedType(contentType string) string {
	if name, _, err := mime.ParseMediaType(contentType); err == nil && servedTypes[name] {
		return name
	}
	return "application/octet-stream"
}

// Media fetches files that accounts have received. It needs no client: Signal's CDN asks
// nobody who they are.
type Media struct {
	refs  *MediaRefs
	spool *spool.Dir
	limit int64
	// slots and large have an element for each file, and each large one, that is open.
	slots, large chan struct{}
	// Replaced by tests.
	after func(time.Duration) <-chan time.Time
	stall time.Duration
}

// NewMedia returns a Media for files of up to limit bytes.
func NewMedia(refs *MediaRefs, spool *spool.Dir, limit int64) *Media {
	return &Media{
		refs: refs, spool: spool, limit: limit,
		slots: make(chan struct{}, maxMedia), large: make(chan struct{}, 1),
		after: time.After, stall: cdnStallsAfter,
	}
}

// MediaFile is a received file, decrypted. It has to be closed.
type MediaFile struct {
	io.ReadCloser
	// ContentType is one that is safe to serve.
	ContentType string
	Size        int64
}

// spooled is a file that gives its slot back.
type spooled struct {
	*os.File
	release func()
}

func (s spooled) Close() error {
	defer s.release()
	return s.File.Close()
}

// Open fetches the file of a reference that was made for the account.
func (m *Media) Open(ctx context.Context, aci uuid.UUID, ref string) (*MediaFile, error) {
	p, plainHash, err := m.refs.open(aci, ref)
	if err != nil {
		return nil, err
	}
	size := int64(p.GetSize())
	if size > m.limit {
		return nil, ErrTooLarge
	}
	release, err := m.slot(ctx, size > largeMedia)
	if err != nil {
		return nil, err
	}
	f, err := m.spool.File()
	if err != nil {
		release()
		return nil, err
	}
	file := spooled{f, release}
	limit := m.limit
	if size <= largeMedia {
		limit = min(limit, largeMedia) // it has the slot of a small one
	}
	if err := download(ctx, p, plainHash, f, encryptedSize(limit), m.stall); err != nil {
		_ = file.Close()
		return nil, err
	}
	return &MediaFile{ReadCloser: file, ContentType: servedType(p.GetContentType()), Size: size}, nil
}

// slot waits until one more file may be open. release can be called again.
func (m *Media) slot(ctx context.Context, large bool) (release func(), err error) {
	kinds := []chan struct{}{m.slots}
	if large {
		kinds = []chan struct{}{m.large, m.slots} // who waits for m.large keeps nobody away
	}
	var held []chan struct{}
	release = sync.OnceFunc(func() {
		for _, kind := range held {
			<-kind
		}
	})
	over := m.after(mediaSlotWithin)
	for _, kind := range kinds {
		select {
		case kind <- struct{}{}:
			held = append(held, kind)
			continue
		case <-over:
			err = ErrMediaBusy
		case <-ctx.Done():
			err = ctx.Err()
		}
		release()
		return nil, err
	}
	return release, nil
}

// encryptedSize is the most a file of a size has on the CDN: phones pad it by up to 5 %,
// or to 541 bytes, and the encryption adds 64.
func encryptedSize(size int64) int64 { return size + size/20 + 1024 }

// download writes a file, decrypted, to f, which must be empty. limit is for what comes
// from the CDN, whatever the sender and the CDN say it is, and nothing over it is
// written. It fails when nothing comes for the time of stall.
func download(
	ctx context.Context, p *signalpb.AttachmentPointer, plainHash []byte, f *os.File, limit int64, stall time.Duration,
) error {
	fetching, cancel := context.WithCancel(ctx)
	defer cancel()
	t := &transfer{left: limit, stall: stall, timer: time.AfterFunc(stall, cancel)}
	defer t.timer.Stop()
	err := func() (err error) {
		defer recovered(&err) // the library panics on some files
		_, err = signalmeow.DownloadAttachmentWithPointer(context.WithValue(fetching, transferKey{}, t), p, plainHash, f)
		return err
	}()
	if err == nil {
		_, err = f.Seek(0, io.SeekStart)
		return err
	} else if ctx.Err() != nil {
		return ctx.Err()
	}
	if u := (*url.Error)(nil); errors.As(err, &u) {
		err = u.Err // without the address, which has the place of the file
	}
	for _, known := range []error{ErrTooLarge, ErrMediaExpired, ErrCDN} {
		if errors.Is(err, known) {
			return err
		}
	}
	if errors.As(err, new(syscall.Errno)) { // those of the network are an ErrCDN
		return fmt.Errorf("spool a file: %w", err)
	}
	return fmt.Errorf("%w: %v", ErrMediaDamaged, err)
}

// transfer is a download, of a file or of an archive, as mediaTransport sees it.
type transfer struct {
	left  int64 // how many bytes may still come
	stall time.Duration
	timer *time.Timer // ends the download
}

type transferKey struct{}

// mediaTransport watches over the downloads of the library, which has no limit of its own
// for a file, reserves as much of the disk as the CDN tells it to, and has only a text for
// most statuses. Other requests pass as they are.
type mediaTransport struct{ http.RoundTripper }

func init() { web.SignalHTTPClient.Transport = mediaTransport{web.SignalHTTPClient.Transport} }

func (m mediaTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := m.RoundTripper.RoundTrip(r)
	t, ok := r.Context().Value(transferKey{}).(*transfer)
	if !ok {
		return resp, err
	} else if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCDN, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusForbidden:
		err = ErrMediaExpired
	case resp.StatusCode != http.StatusOK:
		err = fmt.Errorf("%w: status %d", ErrCDN, resp.StatusCode)
	case resp.ContentLength > t.left:
		err = ErrTooLarge
	}
	if err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	resp.ContentLength = -1 // so that nothing is reserved, which not every disk can do
	resp.Body = watchedBody{resp.Body, t}
	return resp, nil
}

type watchedBody struct {
	io.ReadCloser
	*transfer
}

func (b watchedBody) Read(p []byte) (int, error) {
	// One byte more than there may be tells whether it is all.
	n, err := b.ReadCloser.Read(p[:min(int64(len(p)), b.left+1)])
	if b.left -= int64(n); b.left < 0 {
		return n - 1, ErrTooLarge
	}
	switch err {
	case nil:
		b.timer.Reset(b.stall)
	case io.EOF:
		b.timer.Stop() // what follows is the decryption
	default:
		err = fmt.Errorf("%w: %v", ErrCDN, err)
	}
	return n, err
}
