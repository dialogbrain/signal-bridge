// Package signal links Signal accounts, through the library signalmeow.
package signal

import (
	"context"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	signalstore "go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
)

// Creds are what a linked device signs in to Signal with.
type Creds struct {
	ACI      uuid.UUID
	DeviceID int
	Password string
}

func credsOf(d *signalstore.DeviceData) Creds {
	return Creds{ACI: d.ACI, DeviceID: d.DeviceID, Password: d.Password}
}

// Unlink removes the device from its Signal account, with the device's own
// credentials, so that no running client is needed. A device Signal no longer
// accepts counts as removed.
func Unlink(ctx context.Context, creds Creds) error {
	device := signalstore.DeviceData{ACI: creds.ACI, DeviceID: creds.DeviceID, Password: creds.Password}
	username, password := device.BasicAuthCreds()
	resp, err := web.SendHTTPRequest(ctx, web.APIHostname, http.MethodDelete,
		fmt.Sprintf("/v1/devices/%d", creds.DeviceID),
		&web.HTTPReqOpt{Username: &username, Password: &password})
	if err != nil {
		return fmt.Errorf("unlink the device: %w", err)
	}
	web.CloseBody(resp)
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusUnauthorized,
		resp.StatusCode == http.StatusForbidden,
		resp.StatusCode == http.StatusNotFound:
		return nil
	}
	return fmt.Errorf("unlink the device: status %d", resp.StatusCode)
}
