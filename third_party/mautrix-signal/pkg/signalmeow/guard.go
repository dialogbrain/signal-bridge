// This file is not part of the release: see third_party/README.md.

package signalmeow

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/semaphore"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// Hooks are what the program around the library can set before it connects. All are optional.
type Hooks struct {
	// HandleEnvelope is called for each envelope in place of handling it, before anything in it
	// is looked at. Usually it calls handle, once. The envelope is confirmed only if it returns
	// nil. It can recover a panic of handle, and should then end the context it has given to it.
	HandleEnvelope func(ctx context.Context, envelope *signalpb.Envelope, handle func(context.Context) error) error
	// OnPanic is told of every other panic in a goroutine of the library. ended says that the
	// connection does not go on without that goroutine: end the context of StartReceiveLoops
	// then.
	OnPanic func(err *web.PanicError, ended bool)
	// TempFile makes the file a transfer archive is kept in. Whoever sets it sees to it that the
	// file is removed.
	TempFile func() (*os.File, error)
	// TransferLimits are for the transfer archive.
	TransferLimits TransferLimits
	// GroupServer is for tests.
	GroupServer GroupServer
}

// TransferLimits are how large a transfer archive may be. 0 means the default.
type TransferLimits struct {
	// File is for the archive as it is downloaded, Decompressed for what is in it, in bytes.
	File, Decompressed int64
	// Chunk is how many bytes one frame may have, and Frames how many of them there may be.
	Chunk  uint64
	Frames int
}

// DefaultTransferLimits leave much room: half a million messages take about 300 MB
// decompressed.
var DefaultTransferLimits = TransferLimits{File: 1 << 30, Decompressed: 2 << 30, Chunk: 4 << 20, Frames: 3_000_000}

func (l TransferLimits) orDefault() TransferLimits {
	if l.File <= 0 {
		l.File = DefaultTransferLimits.File
	}
	if l.Decompressed <= 0 {
		l.Decompressed = DefaultTransferLimits.Decompressed
	}
	if l.Chunk == 0 {
		l.Chunk = DefaultTransferLimits.Chunk
	}
	if l.Frames <= 0 {
		l.Frames = DefaultTransferLimits.Frames
	}
	return l
}

// ErrTransferTooLarge: the transfer archive is over one of the TransferLimits.
var ErrTransferTooLarge = errors.New("transfer archive is too large")

const (
	// contactSyncTimeout is how long the list of contacts may take to be downloaded: the
	// messages after it wait meanwhile.
	contactSyncTimeout = 2 * time.Minute
	// maxSyncedContacts is how many contacts such a list may have, and maxContactSyncSize how
	// many bytes. It has pictures too.
	maxSyncedContacts  = 100_000
	maxContactSyncSize = 64 << 20
	// shortContactSyncSize is up to where it need not wait for others.
	shortContactSyncSize = 4 << 20
	// storageSyncTimeout is how long a sync with the storage service may take.
	storageSyncTimeout = 10 * time.Minute
	// maxStorageManifestSize and maxStorageSize are for the list of the records there, and
	// for the new ones of one sync, in bytes.
	maxStorageManifestSize = 4 << 20
	maxStorageSize         = 64 << 20
)

// contactSyncs lets one long list of contacts at a time into memory, for all clients.
var contactSyncs = semaphore.NewWeighted(1)

func (cli *Client) panicked(err *web.PanicError, ended bool) {
	if cli.OnPanic != nil {
		cli.OnPanic(err, ended)
	} else {
		cli.Log.Err(err).Bytes(zerolog.ErrorStackFieldName, err.Stack).Msg("Panic in a goroutine")
	}
}

// recoverPanic has to be deferred itself.
func (cli *Client) recoverPanic(where string, ended bool) {
	if value := recover(); value != nil {
		cli.panicked(web.NewPanicError(where, value), ended)
	}
}

// inBackground does work on which no message depends. After a panic the work is over, with
// whatever transaction it has open, and the connection goes on.
func (cli *Client) inBackground(ctx context.Context, where string, work func(context.Context)) {
	defer cli.recoverPanic(where, false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work(ctx)
}

var errPreKeyCheck = errors.New("the pre-key check has panicked")

// checkPreKeys is CheckAndUploadNewPreKeys, where a panic is an error: it is tried again.
func (cli *Client) checkPreKeys(ctx context.Context, pks store.PreKeyStore) (err error) {
	err = errPreKeyCheck
	cli.inBackground(ctx, "pre-key check", func(ctx context.Context) { err = cli.CheckAndUploadNewPreKeys(ctx, pks) })
	return err
}

func (cli *Client) watchWebsocket(ws *web.SignalWebsocket, name string) {
	ws.OnPanic = func(err *web.PanicError, ended bool) {
		err.Where = name + " " + err.Where
		cli.panicked(err, ended)
	}
}

// recoverProvisioning has to be deferred itself. It makes a panic the result of the
// provisioning.
func recoverProvisioning(c chan<- ProvisioningResponse) {
	if value := recover(); value != nil {
		// There is room for it: there are at most two others before the last one.
		c <- ProvisioningResponse{State: StateProvisioningError, Err: web.NewPanicError("provisioning", value)}
	}
}
