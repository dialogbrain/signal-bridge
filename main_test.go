package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-signal/pkg/libsignalgo"

	"github.com/dialogbrain/signal-bridge/internal/api"
	"github.com/dialogbrain/signal-bridge/internal/store"
)

func env(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func requiredEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL": "postgres://db", "BRIDGE_TOKEN": "t",
		"EVENTS_URL": "http://events", "EVENTS_SECRET": "s", "CONTROL_URL": "http://control", "CONTROL_TOKEN": "c",
		"MEDIA_REF_KEY": testRefKey,
	}
}

const testRefKey = "a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s="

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
		MediaRefKey: testRefKey, MaxInboundMedia: 104857600, MaxOutboundMedia: 104857600,
	}
	if cfg, err := loadConfig(env(values)); err != nil || cfg != want {
		t.Errorf("config = %+v, %v, want %+v", cfg, err, want)
	}
	values["LISTEN"], values["DEVICE_NAME"] = "127.0.0.1:9000", "My bridge"
	want.Listen, want.DeviceName = "127.0.0.1:9000", "My bridge"
	values["MEDIA_SPOOL_DIR"], values["MEDIA_SOURCE_HOSTS"] = "/spool", "a,b"
	want.MediaSpoolDir, want.MediaSourceHosts = "/spool", "a,b"
	values["MAX_INBOUND_MEDIA_BYTES"], values["MAX_OUTBOUND_MEDIA_BYTES"] = "1", "4294967295"
	want.MaxInboundMedia, want.MaxOutboundMedia = 1, 4294967295
	if cfg, err := loadConfig(env(values)); err != nil || cfg != want {
		t.Errorf("config = %+v, %v, want %+v", cfg, err, want)
	}
	for _, name := range []string{"MAX_INBOUND_MEDIA_BYTES", "MAX_OUTBOUND_MEDIA_BYTES"} {
		for _, bad := range []string{"0", "-1", "100MB", "4294967296"} {
			values := requiredEnv()
			values[name] = bad
			if _, err := loadConfig(env(values)); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("%s=%s: error = %v, want one naming it", name, bad, err)
			}
		}
	}
}

// The process does not start with what it could not work with later.
func TestMediaThatCannotWork(t *testing.T) {
	for name, change := range map[string]func(cfg *config){
		"MEDIA_REF_KEY":      func(cfg *config) { cfg.MediaRefKey = "my-secret" },
		"MEDIA_SPOOL_DIR":    func(cfg *config) { cfg.MediaSpoolDir = "/dev/null/spool" },
		"MEDIA_SOURCE_HOSTS": func(cfg *config) { cfg.MediaSourceHosts = "*.example.com" },
	} {
		cfg := config{DatabaseURL: "postgres://127.0.0.1:1/none", MediaRefKey: testRefKey, MediaSpoolDir: t.TempDir()}
		change(&cfg)
		err := run(context.Background(), cfg, 0, zerolog.Nop())
		if err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "my-secret") {
			t.Errorf("error = %v, want one naming %s", err, name)
		}
	}
}

// instance is one process of the bridge, on a database that may be shared.
type instance struct {
	stop    context.CancelFunc
	done    chan error
	address string
	mu      sync.Mutex
	log     strings.Builder
}

func (i *instance) Write(p []byte) (int, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.log.Write(p)
}

func start(t *testing.T, database string) *instance {
	t.Helper()
	return startWith(t, database, time.Hour) // which nobody waits for
}

func startWith(t *testing.T, database string, takeOver time.Duration) *instance {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	stop := func() { cancel(errors.New("terminated")) } // as signal.NotifyContext does
	i := &instance{stop: stop, done: make(chan error, 1)}
	go func() {
		i.done <- run(ctx, config{
			DatabaseURL: database, Token: "t", Listen: "127.0.0.1:0", EventsURL: "http://127.0.0.1:1", ControlURL: "http://127.0.0.1:1",
			MediaRefKey: testRefKey, MediaSourceHosts: "files.example.com",
		}, takeOver, zerolog.New(i))
	}()
	t.Cleanup(stop)
	line := i.waitLog(t, "Listening")
	var fields struct{ Address string }
	if err := json.Unmarshal([]byte(line), &fields); err != nil {
		t.Fatal(err)
	}
	i.address = fields.Address
	return i
}

func waitUntil(t *testing.T, what string, is func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited in vain until %s", what)
		}
	}
}

// waitLog waits for a line of the log and returns it.
func (i *instance) waitLog(t *testing.T, message string) (line string) {
	t.Helper()
	waitUntil(t, "the log says "+message, func() bool {
		i.mu.Lock()
		defer i.mu.Unlock()
		for l := range strings.Lines(i.log.String()) {
			if strings.Contains(l, message) {
				line = l
				return true
			}
		}
		return false
	})
	return line
}

func (i *instance) wantLive(t *testing.T) {
	t.Helper()
	resp, err := http.Get("http://" + i.address + "/live")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || string(body) != `{"ok":true}` {
		t.Errorf("GET /live = %d %q", resp.StatusCode, body)
	}
}

// ask returns the body of an answer.
func (i *instance) ask(t *testing.T, token, method, path, body string) string {
	t.Helper()
	req, err := http.NewRequest(method, "http://"+i.address+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	return string(answer)
}

func (i *instance) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-i.done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("the process did not end")
		return nil
	}
}

func TestRunStopsWhenAsked(t *testing.T) {
	_, database := store.TestDBAddress(t)
	i := start(t, database)
	i.waitLog(t, "Started")
	i.wantLive(t)
	i.stop()
	if err := i.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
}

// The real manager is behind the routes, and only for those who have the token.
func TestRequestsReachTheManager(t *testing.T) {
	db, database := store.TestDBAddress(t)
	i := start(t, database)
	i.waitLog(t, "Started")
	ask := func(token string) string {
		return i.ask(t, token, "POST", "/accounts/a/typing", `{"chat":"signal:u:11111111-1111-4111-8111-111111111111"}`)
	}
	if body := ask("other"); !strings.Contains(body, `"unauthorized"`) {
		t.Errorf("answer = %s, want unauthorized", body)
	}
	waitUntil(t, "requests are accepted", func() bool { return !strings.Contains(ask("t"), `"starting"`) })
	if body := ask("t"); !strings.Contains(body, `"unknown_account"`) {
		t.Errorf("answer = %s, want unknown_account", body)
	}

	ctx := context.Background()
	if err := db.Bind(ctx, store.Binding{AccountID: "b", ACI: uuid.New(), DeviceID: 2}); err != nil {
		t.Fatal(err)
	}
	if body := i.ask(t, "t", "GET", "/accounts/b/media/some-ref", ""); !strings.Contains(body, `"bad_ref"`) {
		t.Errorf("answer = %s, want bad_ref", body)
	}
	file := fmt.Sprintf(`{"chat":"signal:u:11111111-1111-4111-8111-111111111111","timestamp":%d,"files":[{"url":"%%s"}]}`,
		time.Now().UnixMilli())
	for url, code := range map[string]string{
		"https://example.org/some-path": "media_source_not_allowed", "https://files.example.com/some-path": "not_connected",
	} {
		if body := i.ask(t, "t", "POST", "/accounts/b/send-media", fmt.Sprintf(file, url)); !strings.Contains(body, `"`+code+`"`) {
			t.Errorf("answer = %s, want %s", body, code)
		}
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if strings.Contains(i.log.String(), "some-") {
		t.Errorf("the log tells too much: %s", i.log.String())
	}
}

// What was wired to the routes for the accounts, the pairings, the lookups and the process.
func TestRoutesOfTheAccounts(t *testing.T) {
	db, database := store.TestDBAddress(t)
	i := start(t, database)
	i.waitLog(t, "Started")
	ctx := context.Background()
	if err := errors.Join(
		db.Bind(ctx, store.Binding{AccountID: "b", ACI: uuid.New(), DeviceID: 2}), db.Suspend(ctx, "b", ""),
	); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "requests are accepted", func() bool {
		return !strings.Contains(i.ask(t, "t", "GET", "/accounts/b/state", ""), `"starting"`)
	})
	for _, c := range [][4]string{
		{"GET", "/accounts/b/state", "", `{"suspended":true,"connected":false,"confirmed":false,`},
		{"GET", "/accounts/b/health", "", `{"connected":false,"aci":"`},
		{"POST", "/accounts/b/pair", "", `"suspended"`},
		{"GET", "/accounts/b/pair", "", `{"state":"failed","code":"suspended"}`},
		{"GET", "/accounts/b/resolve?number=+10000000001", "", `"suspended"`},
		{"POST", "/accounts/b/confirm", "", `{"ok":true}`},
		{"POST", "/accounts/b/rebind", `{"to":"c"}`, `"not_ready"`},
		{"GET", "/accounts/a/state", "", `"unknown_account"`},
		{"POST", "/accounts/a/logout", "", `{"ok":true}`},
	} {
		if body := i.ask(t, "t", c[0], c[1], c[2]); !strings.Contains(body, c[3]) {
			t.Errorf("%s %s = %s, want %s", c[0], c[1], body, c[3])
		}
	}
	if body := i.ask(t, "t", "GET", "/health", ""); !strings.HasPrefix(body, `{"ok":true,"database":true,"process_lock":"held","library_version":"`) {
		t.Errorf("GET /health = %s", body)
	}

	second := start(t, database)
	second.waitLog(t, "Another process")
	for path, want := range map[string]string{
		"/health":           `{"ok":false,"database":true,"process_lock":"waiting",`,
		"/accounts/b/state": `"starting"`, "/accounts/b/health": `"starting"`, "/accounts/b/pair": `"starting"`,
	} {
		if body := second.ask(t, "t", "GET", path, ""); !strings.Contains(body, want) {
			t.Errorf("GET %s of a process that waits = %s, want %s", path, body, want)
		}
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if strings.Contains(i.log.String(), "0000001") {
		t.Errorf("the log has the number: %s", i.log.String())
	}
}

func TestHealthOfTheProcess(t *testing.T) {
	db := store.TestDB(t)
	b := &bridge{db: db, lockLost: make(chan struct{})}
	want := func(want api.ProcessHealth) {
		t.Helper()
		if got := b.Health(context.Background()); got != want {
			t.Errorf("health = %+v, want %+v", got, want)
		}
	}
	want(api.ProcessHealth{Database: true, ProcessLock: "waiting"})
	b.locked.Store(true)
	want(api.ProcessHealth{Database: true, ProcessLock: "held"})
	close(b.lockLost)
	want(api.ProcessHealth{Database: true, ProcessLock: "lost"})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	want(api.ProcessHealth{ProcessLock: "lost"})
}

// The account has no keys: an instance that takes care of it finds it logged
// out, without asking Signal.
func TestSecondInstanceWaitsForTheFirst(t *testing.T) {
	db, database := store.TestDBAddress(t)
	first := start(t, database)
	first.waitLog(t, "Started")
	touched := bound(t, db)
	second := start(t, database)
	second.waitLog(t, "Another process")
	second.wantLive(t)
	time.Sleep(50 * time.Millisecond)
	if touched() {
		t.Fatal("the second has not waited")
	}
	first.stop()
	if err := first.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	waitUntil(t, "the second takes care of the account", touched)
	second.stop()
	if err := second.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
}

func TestWaitingInstanceStopsWhenAsked(t *testing.T) {
	_, database := store.TestDBAddress(t)
	start(t, database).waitLog(t, "Started")
	second := start(t, database)
	second.waitLog(t, "Another process")
	second.stop()
	if err := second.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
}

func TestInstanceEndsWithItsLock(t *testing.T) {
	db, database := store.TestDBAddress(t)
	i := start(t, database)
	i.waitLog(t, "Started")
	store.TestExec(t, db, killHolder)
	if err := i.wait(t); !errors.Is(err, errLockLost) {
		t.Errorf("run = %v, want errLockLost", err)
	}
}

// A request that never ends is cut, and is no reason to call the stop a failure.
func TestSlowRequestDoesNotHoldUpTheEnd(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	asked := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(asked)
		<-r.Context().Done()
	})}
	go func() { _ = server.Serve(ln) }()
	answered := make(chan struct{})
	go func() {
		_, _ = http.Get("http://" + ln.Addr().String())
		close(answered)
	}()
	<-asked
	endRequests(server, 10*time.Millisecond)
	select {
	case <-answered:
	case <-time.After(20 * time.Second):
		t.Fatal("the request goes on")
	}
}

// bound gives the bridge something to take care of: see
// TestSecondInstanceWaitsForTheFirst.
func bound(t *testing.T, db *store.DB) (touched func() bool) {
	t.Helper()
	ctx := context.Background()
	if err := errors.Join(
		db.Bind(ctx, store.Binding{AccountID: "a", ACI: uuid.New(), DeviceID: 2}), db.MarkReady(ctx, "a"),
	); err != nil {
		t.Fatal(err)
	}
	return func() bool {
		b, err := db.ByAccount(ctx, "a")
		return err == nil && b.LoggedOutAt != nil
	}
}

const killHolder = `SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND granted
	AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`

// The one before has lost its lock, and may still be stopping its clients.
func TestTakingOverWithoutACleanRelease(t *testing.T) {
	db, database := store.TestDBAddress(t)
	first := start(t, database)
	first.waitLog(t, "Started")
	touched := bound(t, db)
	store.TestExec(t, db, killHolder)
	if err := first.wait(t); !errors.Is(err, errLockLost) {
		t.Errorf("run = %v, want errLockLost", err)
	}

	second := startWith(t, database, time.Hour)
	second.waitLog(t, "may still be stopping")
	second.wantLive(t)
	time.Sleep(50 * time.Millisecond)
	if touched() {
		t.Fatal("it has not waited")
	}
	second.stop() // which ends the wait, but does not make it unnecessary
	if err := second.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}

	third := startWith(t, database, time.Hour)
	third.waitLog(t, "may still be stopping")
	store.TestExec(t, db, killHolder) // and so does the loss of the lock
	if err := third.wait(t); !errors.Is(err, errLockLost) {
		t.Errorf("run = %v, want errLockLost", err)
	}
	if touched() {
		t.Fatal("it has not waited")
	}

	fourth := startWith(t, database, 50*time.Millisecond)
	fourth.waitLog(t, "may still be stopping")
	waitUntil(t, "the account is taken care of", touched)
	fourth.stop()
	if err := fourth.wait(t); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	start(t, database).waitLog(t, "Started") // no wait after a clean end
}

// The next process does not wait longer because this one was already stopping.
func TestLossOfTheLockShortensAStop(t *testing.T) {
	lost, told := make(chan struct{}), make(chan struct{})
	ctx, cancel := stopLimit(lost, func() { close(told) }, time.Hour, 20*time.Millisecond)
	defer cancel()
	select {
	case <-ctx.Done():
		t.Fatal("ended without a loss")
	case <-time.After(50 * time.Millisecond):
	}
	close(lost)
	select {
	case <-ctx.Done():
	case <-time.After(20 * time.Second):
		t.Fatal("the stop goes on")
	}
	<-told
}

// Somebody who sends a body byte by byte does not keep a connection for ever.
func TestReadingARequestHasALimit(t *testing.T) {
	if s := newServer(http.NotFoundHandler()); s.ReadTimeout != 30*time.Second || s.ReadHeaderTimeout != 10*time.Second {
		t.Errorf("limits = %v and %v for the header, want 30 s and 10 s", s.ReadTimeout, s.ReadHeaderTimeout)
	}
}

// Whoever changes one of these has to look at the others, and at the README.
func TestTimes(t *testing.T) {
	stop := accountsWithin + requestsWithin + store.ReleaseWithin + store.CloseWithin
	if stop != 69*time.Second {
		t.Errorf("a stop may take %v; the README names 70 seconds", stop)
	}
	// From the moment a process may have lost its lock until it has ended.
	loss := store.NoticeWithin + lossWithin + store.CloseWithin
	if store.NoticeWithin != 10*time.Second || lossWithin != 25*time.Second || store.CloseWithin != 2*time.Second {
		t.Errorf("a loss is noticed within %v, the stop takes %v and %v", store.NoticeWithin, lossWithin, store.CloseWithin)
	}
	if takeOverAfter != 40*time.Second || takeOverAfter <= loss {
		t.Errorf("the next process waits %v, want 40 s, and more than %v", takeOverAfter, loss)
	}
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, said := range []string{"70 seconds", "40 seconds"} {
		if !strings.Contains(string(readme), said) {
			t.Errorf("the README does not name %s", said)
		}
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
