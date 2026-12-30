package signal

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
)

// ErrNotOnSignal: nobody can be found on Signal by this phone number.
var ErrNotOnSignal = errors.New("the number is not on Signal")

// Client is the connection of one linked device to Signal. It is connected once
// and stopped once: to connect again, make another.
type Client interface {
	// Connect opens the connection and returns without waiting for it to be up,
	// which the channel tells. ctx is the life of the connection, not of the call.
	//
	// The client reconnects by itself after a Disconnected. The channel is closed
	// when the connection has ended for good. Nobody reads it once Stop was called,
	// which must not hang on that. After an error nothing runs, and Stop is not
	// called.
	Connect(ctx context.Context) (<-chan Status, error)
	// Stop ends the connection. When it returns nil, nothing of the client uses the
	// keys of the device any more, running calls of the other methods included, and
	// those fail from then on. After an error the client may still be running, and
	// Stop is called again. It may not wait for the event handler to answer true.
	Stop() error

	Send(ctx context.Context, chat string, c *signalpb.Content) (Outcome, error)
	// Group returns a group at minRevision or later.
	Group(ctx context.Context, gid string, minRevision uint32) (*Group, error)
	Contact(ctx context.Context, aci uuid.UUID) (*Contact, error)
	// Resolve finds the chat of a phone number, or ErrNotOnSignal.
	Resolve(ctx context.Context, e164 string) (chat string, err error)
	Upload(ctx context.Context, r io.Reader, size int64) (*signalpb.AttachmentPointer, error)
	Download(ctx context.Context, p *signalpb.AttachmentPointer, f *os.File) error
	// WaitHistory returns once the history the phone has offered is received.
	WaitHistory(ctx context.Context) error
}

// Factory makes the client of a device, not connected yet. handler gets every
// event, one at a time; Signal may be told that an event arrived only when it
// answers true.
type Factory func(accountID string, dev *signalstore.Device, handler func(events.SignalEvent) bool) (Client, error)

// Status is a change of a client's connection.
type Status struct {
	Event StatusEvent
	// Err is the reason, if there is one. It is for the log only.
	Err error
}

// StatusEvent is what has happened to a connection.
type StatusEvent int

const (
	// Connected: messages can be sent and are received.
	Connected StatusEvent = iota + 1
	// Disconnected: the client is connecting again by itself.
	Disconnected
	// LoggedOut: Signal no longer accepts the device.
	LoggedOut
	// Failed: the client may not recover by itself.
	Failed
	// FatallyFailed: the client has given up.
	FatallyFailed
)

// Outcome says how many recipients of a message Signal has taken it for, and
// how many it was not sent to.
type Outcome struct{ Delivered, Missed int }

// Group is a group as it is on Signal's server.
type Group struct {
	ID       string
	Revision uint32
	Title    string
	Members  []uuid.UUID
}

// Contact is what is known of a person. What is not known is empty.
type Contact struct {
	ACI    uuid.UUID
	Name   string
	Number string
}
