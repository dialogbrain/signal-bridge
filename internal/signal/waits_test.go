package signal

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// silent makes Signal not answer requests whose path begins so, and tells of each.
func (r *clientRig) silent(t *testing.T, prefix string) (asked chan string) {
	t.Helper()
	asked = make(chan string, 100)
	never := make(chan struct{})
	t.Cleanup(func() { close(never) })
	r.server.answer = func(q request) (uint32, string) {
		if strings.HasPrefix(q.path, prefix) {
			asked <- q.path
			<-never
		}
		return answerUploads(q)
	}
	return asked
}

// An answer that got lost: the wait for it ends with the call, and nothing of that stays.
func TestCallEndsWithItsContext(t *testing.T) {
	const form = "/v4/attachments/form/upload"
	for name, c := range map[string]struct {
		silent string
		call   func(ctx context.Context, r *clientRig, c *libClient) error
	}{
		"an upload": {form, func(ctx context.Context, _ *clientRig, c *libClient) error {
			_, err := c.Upload(ctx, bytes.NewReader([]byte("file")), 4)
			return err
		}},
		"a send": {"/v1/messages/", func(ctx context.Context, r *clientRig, c *libClient) error {
			_, err := c.Send(ctx, r.toPeer(), text("hello"))
			return err
		}},
		"a contact": {"/v1/profile/", func(ctx context.Context, r *clientRig, c *libClient) error {
			must(t, r.device.RecipientStore.StoreProfileKey(ctx, r.peer.ACI, [32]byte{1}))
			_, err := c.lib.RetrieveProfileByID(ctx, r.peer.ACI, 0)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newClientRig(t)
			introduce(t, r.device, r.peer)
			asked := r.silent(t, c.silent)
			client, _, _ := r.connect(t)
			ctx, cancel := context.WithCancel(context.Background())
			result := make(chan error, 1)
			go func() { result <- c.call(ctx, r, client) }()
			waitFor(t, asked, "the request")
			cancel()
			if err := waitFor(t, result, "the end of the call"); !errors.Is(err, context.Canceled) {
				t.Errorf("error = %v, want that it was cancelled", err)
			}
			over := make(chan struct{})
			go func() {
				client.calls.Wait()
				close(over)
			}()
			waitFor(t, over, "the end of the library's work")
		})
	}
}

// The library sends a delivery receipt before it takes the next message.
func TestLostAnswerDoesNotStopTheMessages(t *testing.T) {
	r := newClientRig(t)
	introduce(t, r.device, r.peer)
	asked := r.silent(t, "/v1/messages/")
	before := web.ResponseTimeout
	web.ResponseTimeout = 100 * time.Millisecond
	t.Cleanup(func() { web.ResponseTimeout = before })
	_, conn, _ := r.connect(t)
	r.receive(t, conn, "first")
	waitFor(t, asked, "the delivery receipt")
	r.receive(t, conn, "second")
}
