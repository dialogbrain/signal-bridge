package signal

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func testRefs(t *testing.T) *MediaRefs {
	t.Helper()
	refs, err := NewMediaRefs(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("k"), 32)))
	must(t, err)
	return refs
}

// pointer is one as a phone sends it.
func pointer(change func(*signalpb.AttachmentPointer)) *signalpb.AttachmentPointer {
	p := &signalpb.AttachmentPointer{
		AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: "the-CDN_key.1"},
		CdnNumber:            proto.Uint32(3), Key: bytes.Repeat([]byte("F"), 64), Digest: bytes.Repeat([]byte("D"), 32),
		Size: proto.Uint32(1000), ContentType: proto.String("image/jpeg"), FileName: proto.String("name.jpg"),
	}
	if change != nil {
		change(p)
	}
	return p
}

func cdnKey(key string) func(*signalpb.AttachmentPointer) {
	return func(p *signalpb.AttachmentPointer) {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnKey{CdnKey: key}
	}
}

func TestMediaRefKey(t *testing.T) {
	for _, bad := range []string{
		"", "secret", strings.Repeat("k", 32), base64.StdEncoding.EncodeToString(make([]byte, 31)),
		base64.StdEncoding.EncodeToString(make([]byte, 33)),
	} {
		if _, err := NewMediaRefs(bad); err == nil || !strings.Contains(err.Error(), "32 bytes") ||
			bad != "" && strings.Contains(err.Error(), bad) {
			t.Errorf("error = %v, want one that says what the key must be, without it", err)
		}
	}
}

func TestRef(t *testing.T) {
	refs := testRefs(t)
	byID := func(p *signalpb.AttachmentPointer) {
		p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnId{CdnId: 1<<64 - 1}
	}
	for name, change := range map[string]func(*signalpb.AttachmentPointer){
		"by key": nil,
		"by id":  byID,
		"no cdn number, no type": func(p *signalpb.AttachmentPointer) {
			p.CdnNumber, p.ContentType = nil, nil
		},
	} {
		p := pointer(change)
		before := proto.Clone(p)
		ref := refs.Ref(testSelf.ACI, p)
		if ref == "" || url.PathEscape(ref) != ref || len(ref) > 400 {
			t.Errorf("%s: ref = %q, want something short for a path", name, ref)
		}
		if again := refs.Ref(testSelf.ACI, p); again == ref {
			t.Errorf("%s: the same ref twice, so the nonce is not random", name)
		}
		want := proto.Clone(p).(*signalpb.AttachmentPointer)
		want.FileName = nil // not needed to fetch the file
		if got, _, err := refs.open(testSelf.ACI, ref); err != nil || !proto.Equal(got, want) {
			t.Errorf("%s: open = %v, %v, want %v", name, got, err, want)
		}
		if !proto.Equal(p, before) {
			t.Errorf("%s: the pointer was changed", name)
		}
	}
	long := refs.Ref(testSelf.ACI, pointer(func(p *signalpb.AttachmentPointer) {
		p.ContentType = proto.String(strings.Repeat("a", 1<<20))
	}))
	if p, _, err := refs.open(testSelf.ACI, long); err != nil || p.GetContentType() != "" || len(long) > 400 {
		t.Errorf("open = %v, %v, want no type instead of a long one", p, err)
	}
}

func TestRefOfAnotherAccountRefused(t *testing.T) {
	refs := testRefs(t)
	ref := refs.Ref(testSelf.ACI, pointer(nil))
	for _, aci := range []uuid.UUID{uuid.New(), testSelf.PNI, uuid.Nil} {
		if p, _, err := refs.open(aci, ref); !errors.Is(err, ErrBadMediaRef) || p != nil {
			t.Errorf("open = %v, %v, want ErrBadMediaRef", p, err)
		}
	}
}

// Signal sends a message again until it is confirmed: with another reference, it is
// still the same event.
func TestEventWithAnotherRefIsStoredOnce(t *testing.T) {
	r := newHandlerRig(t)
	refs, ctx := testRefs(t), context.Background()
	handler := NewHandler(r.db, deliver.NewIntake(r.db, func(string) {}, r.log), r, refs.Ref, r.log)
	message := said(data(&signalpb.DataMessage{Attachments: []*signalpb.AttachmentPointer{
		pointer(nil), pointer(func(p *signalpb.AttachmentPointer) { p.Key = nil }),
	}}))
	for range 2 {
		if !handler.Handle(ctx, "a", message) {
			t.Fatal("not stored")
		}
	}
	if n := store.TestCount(t, r.db, `SELECT count(*) FROM outbox`); n != 1 {
		t.Errorf("%d events are stored, want 1", n)
	}
	list := Convert(testSelf, message, func(p *signalpb.AttachmentPointer) string { return refs.Ref(testSelf.ACI, p) })
	files := list[0].Data["attachments"].([]any)
	fine, bad := files[0].(object), files[1].(object)
	if _, _, err := refs.open(testSelf.ACI, fine["ref"].(string)); err != nil || fine["available"] != true {
		t.Errorf("attachment = %v, %v, want one that can be fetched", fine, err)
	}
	if bad["ref"] != "" || bad["available"] != false {
		t.Errorf("attachment = %v, want one that is not available", bad)
	}
}

func TestTamperedRefRefused(t *testing.T) {
	refs := testRefs(t)
	ref := refs.Ref(testSelf.ACI, pointer(nil))
	bad := []string{"", "x", "AQ", ref[:len(ref)-1], ref + "A", ref + "=", ref + "\n", "A" + ref, strings.Repeat("A", 10000)}
	for i := range ref {
		other := byte('A')
		if ref[i] == other {
			other = 'B'
		}
		bad = append(bad, ref[:i]+string(other)+ref[i+1:])
	}
	for _, r := range bad {
		if p, _, err := refs.open(testSelf.ACI, r); !errors.Is(err, ErrBadMediaRef) || p != nil {
			t.Errorf("open(%.80q) = %v, %v, want ErrBadMediaRef", r, p, err)
		}
	}
	others, err := NewMediaRefs(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	must(t, err)
	if _, _, err := others.open(testSelf.ACI, ref); !errors.Is(err, ErrBadMediaRef) {
		t.Errorf("with another key: %v, want ErrBadMediaRef", err)
	}
}

func TestRefHidesTheKey(t *testing.T) {
	p := pointer(nil)
	raw, err := base64.RawURLEncoding.DecodeString(testRefs(t).Ref(testSelf.ACI, p))
	must(t, err)
	for name, secret := range map[string][]byte{
		"file key": p.Key[:8], "CDN key": []byte(p.GetCdnKey()), "digest": p.Digest[:8], "account": testSelf.ACI[:],
	} {
		if len(raw) < 100 || bytes.Contains(raw, secret) {
			t.Errorf("the ref of %d bytes shows the %s", len(raw), name)
		}
	}
}

func TestNoRefForWhatCannotBeFetched(t *testing.T) {
	refs := testRefs(t)
	for name, change := range map[string]func(*signalpb.AttachmentPointer){
		"no key":        func(p *signalpb.AttachmentPointer) { p.Key = nil },
		"short key":     func(p *signalpb.AttachmentPointer) { p.Key = p.Key[:63] },
		"no digest":     func(p *signalpb.AttachmentPointer) { p.Digest = nil },
		"long digest":   func(p *signalpb.AttachmentPointer) { p.Digest = make([]byte, 33) },
		"no size":       func(p *signalpb.AttachmentPointer) { p.Size = nil },
		"unknown CDN":   func(p *signalpb.AttachmentPointer) { p.CdnNumber = proto.Uint32(4) }, // the library panics
		"huge CDN":      func(p *signalpb.AttachmentPointer) { p.CdnNumber = proto.Uint32(1<<32 - 1) },
		"no place":      func(p *signalpb.AttachmentPointer) { p.AttachmentIdentifier = nil },
		"id 0":          func(p *signalpb.AttachmentPointer) { p.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnId{} },
		"no CDN key":    cdnKey(""),
		"other path":    cdnKey("../v1/accounts"),
		"a query":       cdnKey("a?b"),
		"escaped":       cdnKey("a%2e"),
		"not text":      cdnKey("a\xff\x00"),
		"long CDN key":  cdnKey(strings.Repeat("a", 257)),
		"nothing at it": func(p *signalpb.AttachmentPointer) { proto.Reset(p) },
	} {
		if ref := refs.Ref(testSelf.ACI, pointer(change)); ref != "" {
			t.Errorf("%s: ref = %q, want none", name, ref)
		}
	}
	if ref := refs.Ref(testSelf.ACI, nil); ref != "" {
		t.Errorf("nil: ref = %q, want none", ref)
	}
	if ref := refs.Ref(testSelf.ACI, pointer(cdnKey(strings.Repeat("a", 256)))); ref == "" {
		t.Error("no ref for the longest CDN key")
	}
}
