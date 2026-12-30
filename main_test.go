package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
)

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestConfigNamesTheMissingVariable(t *testing.T) {
	full := map[string]string{"DATABASE_URL": "postgres://db", "BRIDGE_TOKEN": "t"}
	for name := range full {
		values := map[string]string{}
		for k, v := range full {
			if k != name {
				values[k] = v
			}
		}
		_, err := loadConfig(env(values))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: error = %v, want one naming it", name, err)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	values := map[string]string{"DATABASE_URL": "postgres://db", "BRIDGE_TOKEN": "t"}
	cfg, err := loadConfig(env(values))
	if err != nil || cfg.Listen != ":8096" || cfg.DeviceName != "signal-bridge" {
		t.Fatalf("config = %+v, err = %v, want :8096 and signal-bridge", cfg, err)
	}
	values["LISTEN"], values["DEVICE_NAME"] = "127.0.0.1:9000", "My bridge"
	cfg, err = loadConfig(env(values))
	if err != nil || cfg.Listen != "127.0.0.1:9000" || cfg.DeviceName != "My bridge" {
		t.Fatalf("config = %+v, err = %v, want the values given", cfg, err)
	}
}

func TestServeAnswersLiveAndStops(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, routes()) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/live")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"ok":true}` {
		t.Errorf("GET /live = %d %q", resp.StatusCode, body)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve after cancel = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not stop")
	}
}

// The build files name the libsignal release themselves (it keys their caches);
// it must be the one the Go bindings were generated for.
func TestBuildFilesPinTheLibsignalOfTheBindings(t *testing.T) {
	for file, line := range map[string]string{
		"Dockerfile":                 "ARG LIBSIGNAL_VERSION=" + libsignalgo.Version,
		".github/workflows/test.yml": "LIBSIGNAL_VERSION: " + libsignalgo.Version,
	} {
		content, err := os.ReadFile(file)
		if err != nil {
			t.Error(err)
			continue
		}
		if !strings.Contains(string(content), line+"\n") {
			t.Errorf("%s does not contain the line %q", file, line)
		}
	}
}
