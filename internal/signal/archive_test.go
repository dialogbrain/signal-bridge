package signal

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/backuppb"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

// A phone can put any length into its archive. The memory of one that is not there would end
// the process, and no recover helps against that.
func TestArchiveWithAHugeChunk(t *testing.T) {
	r := newClientRig(t)
	var zipped bytes.Buffer
	w := gzip.NewWriter(&zipped)
	_, _ = w.Write(binary.AppendUvarint(nil, 1<<40))
	must(t, w.Close())
	r.withArchive(t, zipped.Bytes())
	r.await(t)
	c, conn, _ := r.connect(t)
	if err := waitHistory(c); !errors.Is(err, ErrHistoryFailed) {
		t.Errorf("WaitHistory = %v, want ErrHistoryFailed", err)
	}
	r.receive(t, conn, "hello")
}

// It is well signed, and shorter than what is always in one, or not of whole blocks.
func TestArchiveOfAStrangeSize(t *testing.T) {
	for name, size := range map[string]int{"nothing": 0, "half a block": 8, "a block and a half": 24} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			r.withEncrypted(t, make([]byte, size))
			r.await(t)
			c, conn, _ := r.connect(t)
			result := make(chan error, 1)
			go func() { result <- waitHistory(c) }()
			if err := waitFor(t, result, "the end of the import"); !errors.Is(err, ErrHistoryFailed) {
				t.Errorf("WaitHistory = %v, want ErrHistoryFailed", err)
			}
			r.receive(t, conn, "hello")
		})
	}
}

func TestLimitsOfAnArchive(t *testing.T) {
	frames := []*backuppb.Frame{recipientFrame(idPeer, testRecipients()[idPeer]), chatFrame(1, idPeer), itemFrame(1, idPeer, sentAt), itemFrame(1, idPeer, sentAt+1)}
	unlimited := signalmeow.DefaultTransferLimits
	for name, limit := range map[string]func(l *signalmeow.TransferLimits, size int64){
		"none":             func(*signalmeow.TransferLimits, int64) {},
		"just enough":      func(l *signalmeow.TransferLimits, size int64) { l.File, l.Frames = size, len(frames) },
		"the file":         func(l *signalmeow.TransferLimits, size int64) { l.File = size - 1 },
		"what is in it":    func(l *signalmeow.TransferLimits, _ int64) { l.Decompressed = 150 },
		"one chunk":        func(l *signalmeow.TransferLimits, _ int64) { l.Chunk = 40 },
		"number of frames": func(l *signalmeow.TransferLimits, _ int64) { l.Frames = len(frames) - 1 },
	} {
		for _, told := range []bool{true, false} { // whether the file server tells the size
			t.Run(name, func(t *testing.T) {
				r := newClientRig(t)
				r.withHistory(t, frames...)
				r.await(t)
				r.server.setCDN(func(w http.ResponseWriter, _ *http.Request) {
					if !told {
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
					}
					_, _ = w.Write(r.server.file)
				})
				c, _, _ := r.connect(t)
				c.archiveLimits = unlimited
				limit(&c.archiveLimits, int64(len(r.server.file)))
				err := waitHistory(c)
				if fits := name == "none" || name == "just enough"; fits && err != nil {
					t.Errorf("WaitHistory = %v", err)
				} else if !fits && (!errors.Is(err, ErrHistoryTooLarge) || !errors.Is(err, ErrHistoryFailed)) {
					t.Errorf("WaitHistory = %v, want ErrHistoryTooLarge", err)
				}
				if len(c.imports) != 0 {
					t.Error("the place of the import is not given back")
				}
			})
		}
	}
}

// Of a real, heavy user.
func TestLimitsLeaveRoom(t *testing.T) {
	const messages, bytesEach = 500_000, 600
	l := signalmeow.DefaultTransferLimits
	if l.Frames < 4*messages || l.Decompressed < 4*messages*bytesEach || l.File < messages*bytesEach {
		t.Errorf("limits = %+v", l)
	}
}

func TestStalledArchiveGivesItsPlaceBack(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t)
	r.await(t)
	over := make(chan struct{})
	defer close(over)
	r.server.setCDN(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(r.server.file[:10])
		w.(http.Flusher).Flush()
		<-over
	})
	c, conn, _ := r.connect(t)
	c.archiveStalls = 50 * time.Millisecond
	if err := waitHistory(c); !errors.Is(err, ErrHistoryFailed) || errors.Is(err, ErrHistoryTooLarge) {
		t.Errorf("WaitHistory = %v, want ErrHistoryFailed", err)
	}
	if len(c.imports) != 0 {
		t.Error("the place of the import is not given back")
	}
	r.receive(t, conn, "hello")
}

type panickingBackup struct{ *store.HistoryImport }

func (panickingBackup) AddBackupChat(context.Context, *backuppb.Chat) error { panic("in the archive") }

// Whatever the library panics on in an archive, its transaction ends, and the place is free.
func TestPanicInAnImport(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t, recipientFrame(idPeer, testRecipients()[idPeer]), chatFrame(1, idPeer))
	r.await(t)
	c, conn, _ := r.connect(t)
	c.onImport = func(keys *store.DeviceKeys) {
		keys.Device.BackupStore = panickingBackup{keys.Device.BackupStore.(*store.HistoryImport)}
	}
	result := make(chan error, 1)
	go func() { result <- waitHistory(c) }()
	if err := waitFor(t, result, "the end of the import"); !errors.Is(err, ErrHistoryFailed) {
		t.Errorf("WaitHistory = %v, want ErrHistoryFailed", err)
	}
	c.onImport = nil
	must(t, waitHistory(c))
	r.receive(t, conn, "hello")
}

// The archive is a file nobody has to remove.
func TestArchiveIsInTheSpool(t *testing.T) {
	r := newClientRig(t)
	r.withHistory(t)
	r.await(t)
	c, _, _ := r.connect(t)
	t.Setenv("TMPDIR", "/there/is/no/such/directory")
	must(t, waitHistory(c))
}

// Large items come in small pages, and none is left out.
func TestPagesOfLargeItems(t *testing.T) {
	r := newClientRig(t)
	long := string(bytes.Repeat([]byte("x"), 3<<20))
	frames := []*backuppb.Frame{recipientFrame(idPeer, testRecipients()[idPeer]), chatFrame(1, idPeer)}
	for i := range uint64(7) {
		f := itemFrame(1, idPeer, sentAt+i)
		f.GetChatItem().GetStandardMessage().Text.Body = long
		frames = append(frames, f)
	}
	r.withHistory(t, frames...)
	r.await(t)
	c, _, _ := r.connect(t)
	must(t, waitHistory(c))
	b, err := r.db.OpenHistoryBuild(t.Context(), "a")
	must(t, err)
	chats, err := b.Chats(t.Context())
	must(t, err)
	var pages []int
	for {
		items, err := b.Items(t.Context(), chats[0], 200)
		must(t, err)
		if len(items) == 0 {
			break
		}
		pages = append(pages, len(items))
		must(t, b.Store(t.Context(), chats[0], items, store.HistoryChat{}, nil, nil))
	}
	if !slices.Equal(pages, []int{3, 3, 1}) {
		t.Errorf("pages = %v, want 3, 3, 1", pages)
	}
}
