package signal

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
)

const (
	testUUID    = "0b7c3c1e-5f0a-4c3e-9d57-0f3a8a2f6c11"
	testGroupID = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eH/8="
)

func TestChatReference(t *testing.T) {
	id := uuid.MustParse(testUUID)
	for ref, want := range map[string]Chat{
		"signal:u:" + testUUID:     {User: libsignalgo.NewACIServiceID(id)},
		"signal:u:PNI:" + testUUID: {User: libsignalgo.NewPNIServiceID(id)},
		"signal:g:" + testGroupID:  {Group: testGroupID},
	} {
		got, err := ParseChat(ref)
		if err != nil || got != want {
			t.Errorf("ParseChat(%q) = %+v, %v, want %+v", ref, got, err, want)
		}
		if s := want.String(); s != ref {
			t.Errorf("String = %q, want %q", s, ref)
		}
	}
}

func TestUserChat(t *testing.T) {
	aci, pni := uuid.New(), uuid.New()
	if got := userChat(aci, pni).String(); got != "signal:u:"+aci.String() {
		t.Errorf("chat = %s, want the one by ACI", got)
	}
	if got := userChat(uuid.Nil, pni).String(); got != "signal:u:PNI:"+pni.String() {
		t.Errorf("chat = %s, want the one by PNI", got)
	}
}

func TestMalformedChatReference(t *testing.T) {
	for _, ref := range []string{
		"", "signal:", "signal:u:", "signal:g:", "signal:u:PNI:", testUUID, "signal:x:" + testUUID,
		"Signal:u:" + testUUID, " signal:u:" + testUUID, "signal:u:" + testUUID + " ",
		"signal:u:" + strings.ToUpper(testUUID),
		"signal:u:{" + testUUID + "}",
		"signal:u:urn:uuid:" + testUUID,
		"signal:u:" + strings.ReplaceAll(testUUID, "-", ""),
		"signal:u:" + uuid.Nil.String(),
		"signal:u:pni:" + testUUID,
		"signal:u:PNI:PNI:" + testUUID,
		"signal:u:" + testGroupID,
		"signal:g:" + testUUID,
		"signal:g:" + strings.TrimSuffix(testGroupID, "="),
		"signal:g:" + strings.Replace(testGroupID, "/8=", "/9=", 1), // the same bytes, written otherwise
		"signal:g:" + strings.Replace(testGroupID, "/", "_", 1),
		"signal:g:" + testGroupID + "\n",
		"signal:g:AQID",
	} {
		if got, err := ParseChat(ref); !errors.Is(err, ErrBadChat) {
			t.Errorf("ParseChat(%q) = %+v, %v, want ErrBadChat", ref, got, err)
		}
	}
}
