package signal

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
	"google.golang.org/protobuf/proto"
)

// ErrBadMediaRef: this is no reference of a file of this account.
var ErrBadMediaRef = errors.New("not a reference of a file of the account")

const (
	// mediaRefVersion is the first byte of every reference.
	mediaRefVersion = 1
	mediaKeySize    = 64 // of the two keys of a file
	mediaDigestSize = 32
	// maxMediaType is longer than any type that is served as what it is.
	maxMediaType = 100
)

// cdnPath is what the place of a file on the CDN may be. Senders choose it, and it goes
// into the path of a request.
var cdnPath = regexp.MustCompile(`^[A-Za-z0-9/_.~=+-]{1,256}$`)

// MediaRefs makes the references by which received files can be fetched later. A
// reference has everything that takes, the key of the file too, and so it is encrypted.
// It also has the Signal account that has received the file: another one cannot use it,
// and it stays good when the account gets another id.
type MediaRefs struct{ aead cipher.AEAD }

// NewMediaRefs takes the key of the references: 32 bytes in base64. With another key
// all that were made before are bad.
func NewMediaRefs(key string) (*MediaRefs, error) {
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("the key must be 32 bytes in base64")
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &MediaRefs{aead}, nil
}

// Ref returns a reference, for the path of a URL, of a file that the account has
// received, or "" when the file cannot be fetched. It is another one each time.
func (r *MediaRefs) Ref(aci uuid.UUID, p *signalpb.AttachmentPointer) string {
	if !fetchable(p) {
		return ""
	}
	needed := &signalpb.AttachmentPointer{
		AttachmentIdentifier: p.AttachmentIdentifier, CdnNumber: p.CdnNumber, Key: p.Key, Digest: p.Digest, Size: p.Size,
	}
	if len(p.GetContentType()) <= maxMediaType {
		needed.ContentType = p.ContentType
	}
	plain, err := proto.MarshalOptions{}.MarshalAppend(aci[:], needed)
	if err != nil {
		return ""
	}
	version := []byte{mediaRefVersion}
	return base64.RawURLEncoding.EncodeToString(r.aead.Seal(version, nil, plain, version))
}

// fetchable says whether the library can fetch and decrypt the file. It panics on some of
// the others.
func fetchable(p *signalpb.AttachmentPointer) bool {
	key := p.GetCdnKey()
	return (p.GetCdnId() != 0 || cdnPath.MatchString(key) && !strings.Contains(key, "..")) &&
		int(p.GetCdnNumber()) < len(web.CDNHosts) &&
		len(p.GetKey()) == mediaKeySize && len(p.GetDigest()) == mediaDigestSize && p.Size != nil
}

// open returns the pointer of a reference, or ErrBadMediaRef.
func (r *MediaRefs) open(aci uuid.UUID, ref string) (*signalpb.AttachmentPointer, error) {
	raw, err := base64.RawURLEncoding.Strict().DecodeString(ref)
	if err != nil || len(raw) == 0 || raw[0] != mediaRefVersion || strings.ContainsAny(ref, "\r\n") {
		return nil, ErrBadMediaRef
	}
	plain, err := r.aead.Open(nil, nil, raw[1:], raw[:1])
	if err != nil || len(plain) < len(aci) || uuid.UUID(plain[:len(aci)]) != aci {
		return nil, ErrBadMediaRef
	}
	p := &signalpb.AttachmentPointer{}
	if proto.Unmarshal(plain[len(aci):], p) != nil {
		return nil, ErrBadMediaRef
	}
	return p, nil
}
