package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"

	"github.com/dialogbrain/signal-bridge/internal/store"
)

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func requiredEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL": "postgres://db", "BRIDGE_TOKEN": "t",
		"EVENTS_URL": "http://events", "EVENTS_SECRET": "s", "CONTROL_URL": "http://control", "CONTROL_TOKEN": "c",
	}
}

func TestConfigNamesTheMissingVariable(t *testing.T) {
	for name := range requiredEnv() {
		values := requiredEnv()
		delete(values, name)
		_, err := loadConfig(env(values))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("without %s: error = %v, want one naming it", name, err)
		}
	}
}

func TestConfig(t *testing.T) {
	values := requiredEnv()
	want := config{
		DatabaseURL: "postgres://db", Token: "t", EventsURL: "http://events", EventsSecret: "s",
		ControlURL: "http://control", ControlToken: "c", Listen: ":8096", DeviceName: "signal-bridge",
	}
	if cfg, err := loadConfig(env(values)); err != nil || cfg != want {
		t.Errorf("config = %+v, %v, want %+v", cfg, err, want)
	}
	values["LISTEN"], values["DEVICE_NAME"] = "127.0.0.1:9000", "My bridge"
	want.Listen, want.DeviceName = "127.0.0.1:9000", "My bridge"
	if cfg, err := loadConfig(env(values)); err != nil || cfg != want {
		t.Errorf("config = %+v, %v, want %+v", cfg, err, want)
	}
}

func TestRefuseData(t *testing.T) {
	for _, c := range []struct {
		event events.SignalEvent
		want  bool
	}{
		{&events.QueueEmpty{}, true},
		{&events.PrimaryDeviceSeen{}, true},
		{&events.ChatEvent{}, false},
		{&events.Receipt{}, false},
		{&events.DecryptionError{}, false},
		{&events.ContactList{}, false},
		{&events.ReadSelf{}, false},
	} {
		if got := refuseData(context.Background(), "a", c.event); got != c.want {
			t.Errorf("refuseData(%T) = %v, want %v", c.event, got, c.want)
		}
	}
}

// Everything is wired: it starts on an empty database, answers, and
// stops.
func TestRun(t *testing.T) {
	_, address := store.TestDBAddress(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logs, lines := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, config{
			DatabaseURL: address, Listen: "127.0.0.1:0", EventsURL: "http://127.0.0.1:1", ControlURL: "http://127.0.0.1:1",
		}, zerolog.New(lines))
		lines.Close()
	}()
	var line struct{ Address string }
	decoder := json.NewDecoder(logs)
	if err := decoder.Decode(&line); err != nil || line.Address == "" {
		t.Fatalf("first line of the log: %+v, %v, want the address", line, err)
	}
	go func() { _, _ = io.Copy(io.Discard, logs) }()
	resp, err := http.Get("http://" + line.Address + "/live")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET /live = %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run = %v, want nil", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("run did not stop")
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
