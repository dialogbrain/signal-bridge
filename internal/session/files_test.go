package session

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/signal"
	"github.com/dialogbrain/signal-bridge/internal/source"
	"github.com/dialogbrain/signal-bridge/internal/spool"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

const maxFileInTests = 1000

// filesRig is a sendRig with a server that has files: the body of each is its path.
type filesRig struct {
	*sendRig
	server *httptest.Server

	filesMu  sync.Mutex
	answer   http.HandlerFunc
	fetched  []string // the paths
	uploaded []string // the contents
}

func newFilesRig(t *testing.T) *filesRig {
	t.Helper()
	r := &filesRig{sendRig: newSendRig(t), answer: func(w http.ResponseWriter, q *http.Request) { _, _ = w.Write([]byte(q.URL.Path)) }}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		r.filesMu.Lock()
		r.fetched = append(r.fetched, q.URL.Path)
		answer := r.answer
		r.filesMu.Unlock()
		answer(w, q)
	}))
	t.Cleanup(func() {
		r.server.CloseClientConnections()
		r.server.Close()
	})
	r.allow(t, r.server.URL)
	var err error
	r.Spool, err = spool.Open(t.TempDir())
	must(t, err)
	r.set(func(h *hooks) {
		h.upload = func(_ context.Context, content []byte) (*signalpb.AttachmentPointer, error) {
			r.filesMu.Lock()
			defer r.filesMu.Unlock()
			r.uploaded = append(r.uploaded, string(content))
			return &signalpb.AttachmentPointer{Key: fmt.Append(nil, len(r.uploaded)), Size: proto.Uint32(uint32(len(content)))}, nil
		}
	})
	return r
}

func (r *filesRig) allow(t *testing.T, hosts string) {
	t.Helper()
	sources, err := source.New(hosts, maxFileInTests)
	must(t, err)
	r.Sources = sources
}

func (r *filesRig) answers(answer http.HandlerFunc) {
	r.filesMu.Lock()
	defer r.filesMu.Unlock()
	r.answer = answer
}

func (r *filesRig) wantFiles(t *testing.T, fetched, uploaded []string) {
	t.Helper()
	r.filesMu.Lock()
	defer r.filesMu.Unlock()
	if !slices.Equal(r.fetched, fetched) || !slices.Equal(r.uploaded, uploaded) {
		t.Errorf("fetched %q and uploaded %.50q, want %q and %.50q", r.fetched, r.uploaded, fetched, uploaded)
	}
}

// file is one of the server's.
func (r *filesRig) file(path string) File { return File{URL: r.server.URL + path, Mime: "image/png"} }

func (r *filesRig) sendFile(timestamp int64, files ...File) SendRequest {
	req := helloTo(peerChat, timestamp)
	req.Text, req.Files = "", files
	return req
}

func TestFilesAreSent(t *testing.T) {
	r := newFilesRig(t)
	photo, voice, other, unsaid := r.file("/photo"), r.file("/voice"), r.file("/other"), r.file("/unsaid")
	photo.Filename, photo.Width, photo.Height = "photo.png", 640, 480
	voice.Voice, voice.Mime = true, "audio/aac"
	other.Mime = "audio/ogg"
	unsaid.Mime = ""
	req := r.sendFile(sentAt, photo, voice, other, unsaid)
	req.Text = strings.Repeat("a", 3000)
	got := r.want(t, req, "sent", "")
	if got.MessageRef != fmt.Sprintf("signal:%s:%d", r.aci, sentAt) {
		t.Errorf("result = %+v", got)
	}
	m := r.contents(t, 1)[0].GetDataMessage()
	file := func(key string, size uint32, name, mime string) *signalpb.AttachmentPointer {
		return &signalpb.AttachmentPointer{Key: []byte(key), Size: &size, FileName: &name, ContentType: &mime}
	}
	voiceFlag := file("2", 6, "", "audio/aac")
	voiceFlag.Flags = proto.Uint32(uint32(signalpb.AttachmentPointer_VOICE_MESSAGE))
	sized := file("1", 6, "photo.png", "image/png")
	sized.Width, sized.Height = proto.Uint32(640), proto.Uint32(480)
	longText := file("5", 3000, "", signal.LongTextType)
	longText.FileName = nil
	want := &signalpb.DataMessage{Attachments: []*signalpb.AttachmentPointer{
		longText, sized, voiceFlag, file("3", 6, "", "audio/ogg"), file("4", 7, "", "text/plain; charset=utf-8"),
	}}
	if !proto.Equal(&signalpb.DataMessage{Attachments: m.Attachments}, want) || len(m.GetBody()) != inlineText {
		t.Errorf("sent %v\nwant %v", m.Attachments, want.Attachments)
	}
	r.wantFiles(t, []string{"/photo", "/voice", "/other", "/unsaid"}, []string{"/photo", "/voice", "/other", "/unsaid", req.Text})
}

// A repeat may name the file by another address, freshly signed.
func TestRepeatUploadsNothing(t *testing.T) {
	r := newFilesRig(t)
	first := r.sendFile(sentAt, r.file("/a?signature=1"))
	r.want(t, first, "sent", "")
	again := r.sendFile(sentAt, r.file("/a?signature=2"))
	r.want(t, again, "sent", "")
	r.contents(t, 1)
	r.wantFiles(t, []string{"/a"}, []string{"/a"})

	again.Files[0].Filename = "other"
	_, err := r.SendContent(context.Background(), "a", again)
	wantErr(t, err, ErrTimestampReused)
}

func TestBadFiles(t *testing.T) {
	r := newFilesRig(t)
	for name, c := range map[string]struct {
		change func(f *File)
		code   string
	}{
		"fine":           {func(*File) {}, ""},
		"longest name":   {func(f *File) { f.Filename = strings.Repeat("a", 255) }, ""},
		"too long":       {func(f *File) { f.Filename = strings.Repeat("a", 256) }, "bad_files"},
		"no type":        {func(f *File) { f.Mime = "png" }, "bad_files"},
		"strange type":   {func(f *File) { f.Mime = "image/png\n" }, "bad_files"},
		"long type":      {func(f *File) { f.Mime = "image/" + strings.Repeat("a", 100) }, "bad_files"},
		"voice":          {func(f *File) { f.Voice, f.Mime = true, "audio/aac" }, ""},
		"voice in ogg":   {func(f *File) { f.Voice, f.Mime = true, "audio/ogg" }, "voice_format"},
		"voice, no type": {func(f *File) { f.Voice, f.Mime = true, "" }, "voice_format"},
		"as a long text": {func(f *File) { f.Mime = "Text/X-Signal-Plain" }, "bad_files"},
		"other host":     {func(f *File) { f.URL = "https://example.org/a" }, "media_source_not_allowed"},
		"no address":     {func(f *File) { f.URL = "" }, "media_source_not_allowed"},
	} {
		t.Run(name, func(t *testing.T) {
			r.pass(time.Second)
			f := r.file("/a")
			c.change(&f)
			_, err := r.SendContent(context.Background(), "a", r.sendFile(r.now().UnixMilli(), r.file("/a"), f))
			if c.code == "" {
				must(t, err)
				return
			}
			wantBad(t, err, c.code)
			if _, err := r.Sent(context.Background(), "a", peerChat, KindMessage, r.now().UnixMilli()); !errors.Is(err, ErrUnknownSend) {
				t.Errorf("it was begun: %v", err)
			}
		})
	}
	r.pass(time.Second)
	ten := make([]File, 10)
	for i := range ten {
		ten[i] = r.file("/a")
	}
	r.want(t, r.sendFile(r.now().UnixMilli(), ten...), "sent", "")
	_, err := r.SendContent(context.Background(), "a", r.sendFile(r.now().UnixMilli(), append(ten, r.file("/a"))...))
	wantBad(t, err, "bad_files")

	r.allow(t, "")
	_, err = r.SendContent(context.Background(), "a", r.sendFile(sentAt, r.file("/a")))
	wantErr(t, err, ErrNoSources)
}

// Nothing has left, and the same request may do better.
func TestFileThatCannotBeSent(t *testing.T) {
	r := newFilesRig(t)
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("the redirect was followed") }))
	defer elsewhere.Close()
	fine := r.answer
	req := r.sendFile(sentAt, r.file("/a?signature=secret"))
	for _, c := range []struct {
		answer http.HandlerFunc
		code   string
	}{
		{func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, "source_unreachable"},
		{func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(403) }, "source_refused"},
		{func(w http.ResponseWriter, q *http.Request) { http.Redirect(w, q, elsewhere.URL, 302) }, "source_refused"},
		{func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(make([]byte, maxFileInTests+1)) }, "too_large"},
	} {
		r.answers(c.answer)
		r.want(t, req, "failed", c.code)
	}
	r.answers(fine)
	upload := r.hooks().upload
	for code, err := range map[string]error{
		"upload_failed": errNoAnswer, "not_connected": signal.ErrStopped, "interrupted": signal.ErrCutOff,
	} {
		r.set(func(h *hooks) {
			h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) { return nil, err }
		})
		r.want(t, req, "failed", code)
	}
	r.contents(t, 0)
	r.set(func(h *hooks) { h.upload = upload })
	r.want(t, req, "sent", "")
	logs := r.logs.String()
	for _, secret := range []string{"secret", "/a", "127.0.0.1", errNoAnswer.Error()} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log has %q: %s", secret, logs)
		}
	}
}

func TestSpoolThatCannotBeUsed(t *testing.T) {
	r := newFilesRig(t)
	dir := t.TempDir()
	var err error
	r.Spool, err = spool.Open(dir)
	must(t, err)
	must(t, os.Remove(dir))
	r.want(t, r.sendFile(sentAt, r.file("/a")), "failed", "storage")
}

// An account that cannot write there does not even fetch the file, and what has changed
// during a long upload is seen.
func TestChatIsReadBeforeAndAfterTheFiles(t *testing.T) {
	r := newFilesRig(t)
	req := r.sendFile(sentAt, r.file("/a"))
	req.Chat = groupChat
	r.groupIs(signal.Group{Members: []uuid.UUID{uuid.New()}})
	r.want(t, req, "failed", "not_in_group")
	r.wantFiles(t, nil, nil)

	r.groupIs(signal.Group{Members: []uuid.UUID{r.aci}, Timer: 60})
	r.answers(func(http.ResponseWriter, *http.Request) {
		r.groupIs(signal.Group{Members: []uuid.UUID{r.aci}, Timer: 90})
	})
	r.want(t, req, "sent", "")
	if m := r.contents(t, 1)[0].GetDataMessage(); m.GetExpireTimer() != 90 {
		t.Errorf("timer = %d, want the one of after the upload", m.GetExpireTimer())
	}
}

func TestTwoFilesAtOnce(t *testing.T) {
	r := newFilesRig(t)
	uploading, goOn := make(chan struct{}, 10), make(chan struct{})
	var running, most atomic.Int32
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) {
			most.Store(max(most.Load(), running.Add(1)))
			defer running.Add(-1)
			uploading <- struct{}{}
			<-goOn
			return &signalpb.AttachmentPointer{}, nil
		}
	})
	var answers []<-chan sendAnswer
	for i := range int64(4) {
		req := r.sendFile(sentAt, r.file("/a"))
		req.Chat = "signal:u:" + newID()
		req.Timestamp += i
		answers = append(answers, r.sending(req))
	}
	waitFor(t, uploading, "the first upload")
	waitFor(t, uploading, "the second")
	select {
	case <-uploading:
		t.Error("a third upload")
	case <-time.After(20 * time.Millisecond):
	}
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) { panic("a text needs none") }
	})
	r.want(t, helloTo(peerChat, sentAt), "sent", "") // texts do not wait
	close(goOn)
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) {
			return &signalpb.AttachmentPointer{}, nil
		}
	})
	for _, a := range answers {
		r.wantResult(t, waitFor(t, a, "the answer").SendResult, "sent", "")
	}
	if most.Load() != 2 {
		t.Errorf("%d uploads at once, want 2", most.Load())
	}
}

// uploading has a file on its way to peerChat, and two texts that wait behind it. release
// lets the file go.
func (r *filesRig) uploading(t *testing.T) (file <-chan sendAnswer, texts []<-chan sendAnswer, release func()) {
	t.Helper()
	uploading, goOn := make(chan struct{}), make(chan struct{})
	r.set(func(h *hooks) {
		h.upload = func(ctx context.Context, _ []byte) (*signalpb.AttachmentPointer, error) {
			close(uploading)
			select {
			case <-goOn:
				return &signalpb.AttachmentPointer{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	})
	file = r.sending(r.sendFile(sentAt, r.file("/a")))
	waitFor(t, uploading, "the upload")
	for i := range int64(2) {
		texts = append(texts, r.sending(helloTo(peerChat, sentAt+1+i)))
		r.waitQueued(t, 2+int(i))
	}
	return file, texts, func() { close(goOn) }
}

// A file and then a text: the text waits for as long as the file takes, but its caller
// does not.
func TestTextBehindAFileKeepsItsPlace(t *testing.T) {
	r := newFilesRig(t)
	file, texts, release := r.uploading(t)
	for range texts {
		send(t, r.turnOver, time.Time{}, "the wait for the turn")
	}
	for i, text := range texts {
		r.wantResult(t, waitFor(t, text, "the answer").SendResult, "in_progress", "")
		r.wantStored(t, helloTo(peerChat, sentAt+1+int64(i)), "in_progress", "")
	}
	r.want(t, helloTo(peerChat, sentAt+1), "in_progress", "") // a repeat changes nothing
	r.contents(t, 0)
	release()
	r.wantResult(t, waitFor(t, file, "the file").SendResult, "sent", "")
	r.waitQueued(t, 0)
	for i, c := range r.contents(t, 3) {
		if got := c.GetDataMessage().GetTimestamp(); got != uint64(sentAt)+uint64(i) {
			t.Errorf("sent %d in place %d", got, i)
		}
	}
	for i := range int64(2) {
		r.waitStored(t, helloTo(peerChat, sentAt+1+i), "sent", "")
	}
}

// So it does when it waits for the account: files to others take all of its places.
func TestTextWaitsForFilesToOthers(t *testing.T) {
	r := newFilesRig(t)
	goOn := make(chan struct{})
	r.set(func(h *hooks) {
		h.upload = func(context.Context, []byte) (*signalpb.AttachmentPointer, error) {
			<-goOn
			return &signalpb.AttachmentPointer{}, nil
		}
	})
	var files []<-chan sendAnswer
	r.takeCalls()
	for i := range maxSends {
		req := r.sendFile(sentAt, r.file("/a"))
		req.Chat = "signal:g:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{byte(i + 1)}, 32))
		files = append(files, r.sending(req))
		r.waitQueued(t, i+1)
	}
	// Each has its turn once it has asked for its group: from then on only the text waits
	// for one.
	waitUntil(t, "all files have their turn", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		asked := slices.DeleteFunc(slices.Clone(r.calls), func(call string) bool { return call != "group 0" })
		return len(asked) == maxSends
	})
	text := r.sending(helloTo(peerChat, sentAt))
	send(t, r.turnOver, time.Time{}, "the wait for the turn")
	r.wantResult(t, waitFor(t, text, "the answer").SendResult, "in_progress", "")
	close(goOn)
	for _, f := range files {
		r.wantResult(t, waitFor(t, f, "a file").SendResult, "sent", "")
	}
	r.waitStored(t, helloTo(peerChat, sentAt), "sent", "")
}

func TestTextBehindAFileForTooLong(t *testing.T) {
	r := newFilesRig(t)
	file, texts, release := r.uploading(t)
	for _, text := range texts {
		send(t, r.turnOver, time.Time{}, "the wait for the turn")
		waitFor(t, text, "the answer")
	}
	for range texts {
		send(t, r.queueOver, time.Time{}, "the 5 minutes")
	}
	r.waitQueued(t, 1)
	release()
	waitFor(t, file, "the file")
	r.contents(t, 1)
	for i := range int64(2) {
		r.waitStored(t, helloTo(peerChat, sentAt+1+i), "failed", "timeout")
	}
}

// Its caller has an answer long since, so the end of the process must settle it.
func TestShutdownSettlesATextBehindAFile(t *testing.T) {
	r := newFilesRig(t)
	_, texts, _ := r.uploading(t)
	for _, text := range texts {
		send(t, r.turnOver, time.Time{}, "the wait for the turn")
		waitFor(t, text, "the answer")
	}
	must(t, r.Shutdown(context.Background()))
	r.contents(t, 0)
	for i := range int64(2) {
		got, err := r.db.Send(context.Background(), store.SendKey{AccountID: "a", Chat: peerChat, Kind: KindMessage, TS: sentAt + 1 + i})
		must(t, err)
		if got.State != store.SendFailed {
			t.Errorf("state = %s, want failed", got.State)
		}
	}
}

// Fetching has more time than a text, and ends with it.
func TestTimeIsOverWhileFetching(t *testing.T) {
	r := newFilesRig(t)
	fetching, left := make(chan struct{}), make(chan struct{})
	fine := r.answer
	r.answers(func(_ http.ResponseWriter, q *http.Request) {
		close(fetching)
		<-q.Context().Done()
		close(left)
	})
	req := r.sendFile(sentAt, r.file("/a"))
	answer := r.sending(req)
	waitFor(t, fetching, "the fetch")
	send(t, r.filesOver, time.Time{}, "the limit of the send")
	r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "failed", "timeout")
	waitFor(t, left, "the end of the fetch")
	r.answers(fine)
	r.want(t, req, "sent", "")
	r.contents(t, 1)
}

// The end of the process does not wait for a file.
func TestShutdownEndsAFetch(t *testing.T) {
	r := newFilesRig(t)
	fetching := make(chan struct{})
	r.answers(func(_ http.ResponseWriter, q *http.Request) {
		close(fetching)
		<-q.Context().Done()
	})
	answer := r.sending(r.sendFile(sentAt, r.file("/a")))
	waitFor(t, fetching, "the fetch")
	must(t, r.Shutdown(context.Background()))
	r.wantResult(t, waitFor(t, answer, "the answer").SendResult, "failed", "interrupted")
}

// Which account the file is of is decided by its Signal account, connected or not.
func TestOpenMedia(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	refs, err := signal.NewMediaRefs("a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=")
	must(t, err)
	dir, err := spool.Open(t.TempDir())
	must(t, err)
	r.Media = signal.NewMedia(refs, dir, 10)
	aci := r.linked(t, "a")
	r.linked(t, "b")
	ref := refs.Ref(aci, &signalpb.AttachmentPointer{
		AttachmentIdentifier: &signalpb.AttachmentPointer_CdnId{CdnId: 1},
		Key:                  make([]byte, 64), Digest: make([]byte, 32), Size: proto.Uint32(11),
	})
	// ErrTooLarge comes right after the reference was accepted.
	open := func(account string, want error) {
		t.Helper()
		_, err := r.OpenMedia(ctx, account, ref)
		wantErr(t, err, want)
	}
	open("a", signal.ErrTooLarge)
	open("b", signal.ErrBadMediaRef)
	open("c", ErrUnknownAccount)
	must(t, r.db.Rebind(ctx, "a", "c"))
	open("c", signal.ErrTooLarge)
	open("a", ErrUnknownAccount)
	store.TestExec(t, r.db, `ALTER TABLE bindings RENAME TO away`)
	open("c", ErrStorage)
	store.TestExec(t, r.db, `ALTER TABLE away RENAME TO bindings`)
	if logs := r.logs.String(); strings.Contains(logs, ref) {
		t.Errorf("the log has the reference: %s", logs)
	}
	if _, err := r.OpenMedia(ctx, "c", "x"); !errors.Is(err, signal.ErrBadMediaRef) {
		t.Errorf("error = %v, want ErrBadMediaRef", err)
	}
}
