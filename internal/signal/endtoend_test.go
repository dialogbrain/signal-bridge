package signal

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"

	"github.com/dialogbrain/signal-bridge/internal/deliver"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

// From the encrypted envelope, through the library and the outbox, to the post.
func TestEncryptedMessageReachesTheReceiver(t *testing.T) {
	r := newClientRig(t)
	must(t, r.db.Confirm(context.Background(), "a"))
	posts := make(chan string, 10)
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, q *http.Request) {
		body, _ := io.ReadAll(q.Body)
		posts <- q.Header.Get("X-Bridge-Secret") + " " + string(body)
	}))
	defer receiver.Close()
	log := zerolog.New(r.logs)
	sender := deliver.New(r.db, r, receiver.URL, "secret", log)
	sender.Start("a")
	defer sender.Stop("a")
	handler := NewHandler(r.db, deliver.NewIntake(r.db, sender.Wake, log), sender, testRefOf(r.device.ACI), log)
	r.store = func(e events.SignalEvent) bool { return handler.Handle(context.Background(), "a", e) }
	_, err := r.device.RecipientStore.UpdateRecipientE164(context.Background(), r.peer.ACI, r.peer.PNI, peerNumber)
	must(t, err)

	message := text("hello \uFFFC").GetDataMessage()
	message.ExpireTimer, message.ExpireTimerVersion = proto.Uint32(60), proto.Uint32(2)
	message.BodyRanges = []*signalpb.BodyRange{{
		Start: proto.Uint32(6), Length: proto.Uint32(1),
		AssociatedValue: &signalpb.BodyRange_MentionAci{MentionAci: r.device.ACI.String()},
	}}
	message.Attachments = []*signalpb.AttachmentPointer{file("1", "image/jpeg", &signalpb.AttachmentPointer{Size: proto.Uint32(1000)})}
	envelope := encrypt(t, r.peer, r.device, &signalpb.Content{Content: &signalpb.Content_DataMessage{DataMessage: message}})
	_, conn, _ := r.connect(t)
	conn.deliver(envelope)
	waitFor(t, r.server.confirmed, "the confirmation")

	id := store.TestCount(t, r.db, `SELECT max(id) FROM outbox`)
	peer, self := r.peer.ACI.String(), r.device.ACI.String()
	want := fmt.Sprintf(`secret {"id":%d,"account_id":"a","provider":"signal-bridge","event":"message",`+
		`"ts":"2025-01-01T00:00:00.000Z","source":"","data":{`+
		`"attachments":[{"available":true,"filename":"","height":0,"mime":"image/jpeg","ref":"ref-1","size":1000,"voice":false,"width":0}],`+
		`"author":"%[2]s","author_aci":"%[2]s","author_number":"+10000000001","author_pni":"%[3]s","chat":"signal:u:%[2]s",`+
		`"expire_timer":60,"from_me":false,"kind":"media","mentions":[{"aci":"%[4]s","length":1,"start":6}],`+
		`"message_ref":"signal:%[2]s:1735689600000","quote":null,"text":"hello `+"\uFFFC"+`","timestamp":1735689600000}}`,
		id, peer, r.peer.PNI, self)
	if got := waitFor(t, posts, "the post"); got != want {
		t.Errorf("posted %s\nwant   %s", got, want)
	}
	chat, err := r.db.Chat(context.Background(), "a", "signal:u:"+peer)
	if chat.Notes = 0; err != nil || chat != (store.Chat{Timer: 60, TimerVersion: 2}) {
		t.Errorf("chat = %+v, %v, want the timer of the message", chat, err)
	}

	// Signal sends it again when the confirmation was lost.
	conn.deliver(envelope)
	waitFor(t, r.server.confirmed, "the second confirmation")

	unreadable := urgent(r.fromPeer(t, "lost"))
	unreadable.Content, unreadable.ClientTimestamp = []byte("garbage"), proto.Uint64(1735689700000)
	conn.deliver(unreadable)
	waitFor(t, r.server.confirmed, "the confirmation of what cannot be read")
	var got struct {
		Data struct {
			Kind string
			Ref  string `json:"message_ref"`
		}
	}
	post := waitFor(t, posts, "the post about it")
	must(t, json.Unmarshal([]byte(post[len("secret "):]), &got))
	if got.Data.Kind != "undecryptable" || got.Data.Ref != "signal:"+peer+":1735689700000" {
		t.Errorf("posted %s, want that it cannot be read, and only that", post)
	}
}
