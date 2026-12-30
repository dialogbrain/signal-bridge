package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strings"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/logid"
	"github.com/dialogbrain/signal-bridge/internal/signal"
)

const (
	maxFiles    = 10
	maxFilename = 255 // bytes
	maxMime     = 100

	// filesWithin is sendWithin for a message with files. The README names it.
	filesWithin = 4 * time.Minute
	// maxUploads is how many files of all accounts are fetched and uploaded at once. The
	// library has the whole of each in memory, up to three times.
	maxUploads = 2

	// voiceType is the only type the library's own bridge sends as a voice message.
	voiceType = "audio/aac"
)

var (
	// ErrNoSources: no server is named from which files may be fetched.
	ErrNoSources = errors.New("there is no server files may be fetched from")

	errUpload = errors.New("the file was not uploaded")
)

// File is one to send. What it is, is what the caller says.
type File struct {
	// URL is where it is fetched, on one of the Manager's Sources.
	URL      string `json:"url"`
	Filename string `json:"filename"`
	// Mime is found out from the content when it is empty.
	Mime string `json:"mime"`
	// Voice makes it a voice message. It has to be of the voiceType then.
	Voice bool `json:"voice"`
	// Width and Height are those of a picture, 0 when they are not known.
	Width  uint32 `json:"width"`
	Height uint32 `json:"height"`
}

// checkFiles returns a BadRequest, ErrNoSources or nil.
func (m *Manager) checkFiles(files []File) error {
	if len(files) == 0 {
		return nil
	} else if m.Sources.Empty() {
		return ErrNoSources
	} else if len(files) > maxFiles {
		return &BadRequest{"bad_files", "a message can have 10 files"}
	}
	for _, f := range files {
		if !m.Sources.Allows(f.URL) {
			return &BadRequest{"media_source_not_allowed", "the url of a file is not on one of the servers that are allowed"}
		} else if len(f.Filename) > maxFilename {
			return &BadRequest{"bad_files", "a filename is longer than 255 bytes"}
		} else if f.Voice && f.Mime != voiceType {
			return &BadRequest{"voice_format", "a voice message must be audio/aac, and say so in mime"}
		} else if f.Mime == "" {
			continue
		}
		kind, _, err := mime.ParseMediaType(f.Mime)
		if err != nil || !strings.Contains(kind, "/") || len(f.Mime) > maxMime || strings.TrimSpace(f.Mime) != f.Mime {
			return &BadRequest{"bad_files", "a mime is not a type like image/png"}
		} else if kind == signal.LongTextType {
			return &BadRequest{"bad_files", "this mime is only for the text of the message itself"}
		}
	}
	return nil
}

// attach fetches the files of a message, one after another, and uploads them. All its
// errors come before the message was given to the library.
func (m *Manager) attach(ctx context.Context, c signal.Client, files []File) ([]*signalpb.AttachmentPointer, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(m.working, cancel)()
	var uploaded []*signalpb.AttachmentPointer
	for _, f := range files {
		p, err := m.attachOne(ctx, c, f)
		if err != nil {
			return nil, err
		}
		uploaded = append(uploaded, p)
	}
	return uploaded, nil
}

func (m *Manager) attachOne(ctx context.Context, c signal.Client, f File) (*signalpb.AttachmentPointer, error) {
	// From the fetching on, so that no more files than these are in the spool.
	select {
	case m.uploads <- struct{}{}:
		defer func() { <-m.uploads }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	spooled, err := m.Spool.File()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStorage, err)
	}
	defer spooled.Close()
	size, err := m.Sources.Fetch(ctx, f.URL, spooled)
	if err != nil {
		return nil, fmt.Errorf("fetch the file: %w", err)
	}
	if f.Mime == "" {
		if f.Mime, err = typeOf(spooled); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStorage, err)
		}
	}
	p, err := c.Upload(ctx, io.NewSectionReader(spooled, 0, size), size)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	} else if err != nil {
		return nil, fmt.Errorf("%w: %w", errUpload, err)
	}
	p.ContentType, p.FileName = &f.Mime, &f.Filename
	if f.Voice {
		p.Flags = proto.Uint32(uint32(signalpb.AttachmentPointer_VOICE_MESSAGE))
	}
	if f.Width > 0 && f.Height > 0 {
		p.Width, p.Height = &f.Width, &f.Height
	}
	return p, nil
}

// typeOf finds out the type of a file, as the library's own bridge does.
func typeOf(f *os.File) (string, error) {
	begin := make([]byte, 512)
	n, err := f.ReadAt(begin, 0)
	if err != nil && err != io.EOF {
		return "", err
	}
	return http.DetectContentType(begin[:n]), nil
}

// OpenMedia fetches a file that the account has received, by the reference in the event.
// It needs the account's link to be known, but no connection. The errors are those of
// signal.Media, ErrUnknownAccount and ErrStorage.
func (m *Manager) OpenMedia(ctx context.Context, accountID, ref string) (*signal.MediaFile, error) {
	b, err := m.linked(accountID)
	if err != nil {
		return nil, err
	}
	f, err := m.Media.Open(ctx, b.ACI, ref)
	if err != nil && ctx.Err() == nil {
		m.Log.Warn().Err(logid.Error(err)).Str("account", logid.Short(accountID)).Msg("A received file is not served")
	}
	return f, err
}
