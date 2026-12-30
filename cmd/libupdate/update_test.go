package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func wantErr(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error", what)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestNewest(t *testing.T) {
	for list, want := range map[string]string{
		"v0.8.6 v0.2612.0 v0.2611.0":           "v0.2612.0",
		"v0.2612.0 v0.2612.1":                  "v0.2612.1",
		"v0.2612.9 v0.2612.10":                 "v0.2612.10",
		"v0.9912.0 v1.0.0":                     "v1.0.0",
		"v0.2612.0 v0.2701.0-rc.1 v0.2701.0+x": "v0.2612.0",
		"v0.2612.0 v26.12 0.2701.0 v0.2701 v0.02701.0 v0.2701.0;x v0.99999999999999999999.0": "v0.2612.0",
	} {
		if got, err := newest(strings.Fields(list)); err != nil || got != want {
			t.Errorf("newest of %s = %q, %v, want %s", list, got, err, want)
		}
	}
	_, err := newest([]string{"v26.12", "latest"})
	wantErr(t, "no release", err)
}

func TestRequired(t *testing.T) {
	const block = "module x\n\nrequire (\n\texample.com/a v1.0.0\n\tgo.mau.fi/mautrix-signal v0.2612.0\n)\n"
	for name, mod := range map[string]string{
		"block": block, "line": "module x\n\nrequire go.mau.fi/mautrix-signal v0.2612.0\n",
	} {
		if got, err := required(mod); err != nil || got != "v0.2612.0" {
			t.Errorf("%s: %q, %v, want v0.2612.0", name, got, err)
		}
	}
	for name, mod := range map[string]string{
		"none": "module x\n", "no release": strings.Replace(block, "v0.2612.0", "v0.0.0-20261216133301-1082e163983e", 1),
		"replaced":          block + "\nreplace go.mau.fi/mautrix-signal => ../fork\n",
		"replaced in block": block + "\nreplace (\n\tgo.mau.fi/mautrix-signal v0.2612.0 => example.com/fork v1.0.0\n)\n",
	} {
		_, err := required(mod)
		wantErr(t, name, err)
	}
	if _, err := required(readFile(t, "../../go.mod")); err != nil {
		t.Errorf("the go.mod of the repository: %v", err)
	}
}

// library makes the two files of the library that tell of libsignal.
func library(t *testing.T, constant, function string) (dir string) {
	t.Helper()
	dir = t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "pkg/libsignalgo/signalversion"), 0o755); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{
		"pkg/libsignalgo/signalversion/version.go": "package signalversion\n\nconst Version = \"" + constant + "\"\n",
		"pkg/libsignalgo/version.go":               "package libsignalgo\n\nfunc init() {\n\tC.signal_ffi_version_" + function + "()\n}\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestLibsignalOf(t *testing.T) {
	if got, err := libsignalOf(library(t, "v0.110.12", "0_110_12")); err != nil || got != "v0.110.12" {
		t.Errorf("libsignal = %q, %v, want v0.110.12", got, err)
	}
	for name, dir := range map[string]string{
		"they differ":    library(t, "v0.110.12", "0_110_1"),
		"a commit":       library(t, "v0.110.12-3-gabcdef0", "0_110_12-3-gabcdef0"),
		"something else": library(t, "v0.110.12;x", "0_110_12"),
		"no files":       t.TempDir(),
	} {
		_, err := libsignalOf(dir)
		wantErr(t, name, err)
	}
}

// The library in use still tells it in the way this program reads it.
func TestLibsignalOfTheRealLibrary(t *testing.T) {
	dir, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", libraryPath).Output()
	if err != nil {
		t.Fatal(err)
	}
	got, err := libsignalOf(strings.TrimSpace(string(dir)))
	if err != nil || !strings.Contains(readFile(t, "../../Dockerfile"), "\nARG LIBSIGNAL_VERSION="+got+"\n") {
		t.Errorf("libsignal = %q, %v, want the one of the Dockerfile", got, err)
	}
}

// On the real files: whoever changes them so that they are no longer found learns it here.
func TestRewrite(t *testing.T) {
	dockerfile, library := readFile(t, "../../Dockerfile"), readFile(t, "../../internal/version/library.go")
	newDockerfile, err := setLibsignal(dockerfile, "v0.999.1")
	if err != nil {
		t.Fatal(err)
	}
	newLibrary, err := setLibrary(library, "v0.9912.3", time.Date(2100, 1, 1, 0, 30, 0, 0, time.FixedZone("", 3600)))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		before, after string
		lines         []string
	}{
		{dockerfile, newDockerfile, []string{"ARG LIBSIGNAL_VERSION=v0.999.1"}},
		{library, newLibrary, []string{"\tlibraryVersion  = \"v0.9912.3\"", "\tlibraryReleased = \"2099-12-31\""}},
	} {
		before, after := strings.Split(c.before, "\n"), strings.Split(c.after, "\n")
		if len(before) != len(after) {
			t.Fatalf("%d lines became %d", len(before), len(after))
		}
		var changed []string
		for i := range after {
			if before[i] != after[i] {
				changed = append(changed, after[i])
			}
		}
		if strings.Join(changed, "\n") != strings.Join(c.lines, "\n") {
			t.Errorf("changed lines = %q, want %q", changed, c.lines)
		}
	}

	_, err = setLibsignal("FROM x\n", "v0.999.1")
	wantErr(t, "a Dockerfile without the line", err)
	_, err = setLibsignal(dockerfile+dockerfile, "v0.999.1")
	wantErr(t, "a Dockerfile with two", err)
	_, err = setLibrary("package version\n", "v0.9912.3", time.Now())
	wantErr(t, "a file without the constants", err)
	_, err = setLibrary(library, "v0.9912.3", time.Time{})
	wantErr(t, "a release without a time", err)
}

// repository is a small copy of the files that are changed, in the working directory.
func repository(t *testing.T) {
	t.Helper()
	files := map[string]string{"go.mod": readFile(t, "../../go.mod"), "Dockerfile": readFile(t, "../../Dockerfile"),
		"internal/version/library.go": readFile(t, "../../internal/version/library.go")}
	t.Chdir(t.TempDir())
	if err := os.MkdirAll("internal/version", 0o755); err != nil {
		t.Fatal(err)
	}
	for path, content := range files {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCheck(t *testing.T) {
	repository(t)
	list := func(versions string) goCommand {
		return func(args ...string) (string, error) {
			if got := strings.Join(args, " "); got != "list -m -versions "+libraryPath {
				t.Errorf("go %s", got)
			}
			return libraryPath + " " + versions + "\n", nil
		}
	}
	current, err := required(readFile(t, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := check(list("v0.1.0 " + current)); err != nil || got != "" {
		t.Errorf("check = %q, %v, want nothing", got, err)
	}
	if got, err := check(list("v0.1.0")); err != nil || got != "" {
		t.Errorf("check = %q, %v, want nothing for an older one", got, err)
	}
	const want = "version=v0.9912.0\nbranch=update/mautrix-signal-v0.9912.0\n"
	if got, err := check(list(current + " v0.9912.0")); err != nil || got != want {
		t.Errorf("check = %q, %v, want %q", got, err, want)
	}
	_, err = check(list(""))
	wantErr(t, "no versions", err)
	_, err = check(func(...string) (string, error) { return "", errors.New("no network") })
	wantErr(t, "go has failed", err)
}

func TestRaise(t *testing.T) {
	repository(t)
	dir := library(t, "v0.999.1", "0_999_1")
	answer := `{"Path":"` + libraryPath + `","Version":"v0.9912.0","Time":"2099-12-05T10:00:00Z","Dir":"` + dir + `"}`
	var called []string
	run := func(args ...string) (string, error) {
		called = append(called, strings.Join(args, " "))
		if args[0] == "list" {
			return answer, nil
		}
		return "", nil
	}
	got, err := raise(run, "v0.9912.0")
	if err != nil || got != "v0.999.1" {
		t.Errorf("raise = %q, %v, want v0.999.1", got, err)
	}
	if want := "get " + libraryPath + "@v0.9912.0|mod tidy|list -m -json " + libraryPath; strings.Join(called, "|") != want {
		t.Errorf("called go %q, want %s", called, want)
	}
	if !strings.Contains(readFile(t, "Dockerfile"), "\nARG LIBSIGNAL_VERSION=v0.999.1\n") {
		t.Error("the Dockerfile is not changed")
	}
	if file := readFile(t, "internal/version/library.go"); !strings.Contains(file, `"v0.9912.0"`) || !strings.Contains(file, `"2099-12-05"`) {
		t.Errorf("library.go = %s", file)
	}

	for name, other := range map[string]string{
		"another version": strings.Replace(answer, "v0.9912.0", "v0.9911.0", 1), "no JSON": "x",
		"no time": strings.Replace(answer, "Time", "x", 1), "no source": strings.Replace(answer, "Dir", "x", 1),
	} {
		answer = other
		_, err := raise(run, "v0.9912.0")
		wantErr(t, name, err)
	}
	called = nil
	for _, version := range []string{"", "latest", "v0.9912.0 -x", "v0.9912.0\nx", "-x"} {
		_, err := raise(run, version)
		wantErr(t, version, err)
	}
	if called != nil {
		t.Errorf("called go %q for what is no version", called)
	}
}

func TestText(t *testing.T) {
	const url = "https://example.com/run/1"
	good, err := text("v0.9912.0", "v0.999.1", "success", url)
	if err != nil {
		t.Fatal(err)
	}
	title, body, _ := strings.Cut(good, "\n\n")
	if title != "Update mautrix-signal to v0.9912.0" || !strings.Contains(body, "v0.999.1") || !strings.Contains(body, url) ||
		!strings.Contains(body, "have passed") {
		t.Errorf("text = %s", good)
	}
	for _, result := range []string{"failure", "cancelled", "skipped", ""} {
		bad, err := text("v0.9912.0", "v0.999.1", result, url)
		if err != nil || !strings.HasPrefix(bad, "[failing] Update mautrix-signal to v0.9912.0\n\n") ||
			!strings.Contains(bad, "have NOT passed") || strings.Contains(bad, "have passed") || !strings.Contains(bad, url) {
			t.Errorf("text after %q = %s, %v", result, bad, err)
		}
	}
	_, err = text("v0.9912.0`x`", "v0.999.1", "success", url)
	wantErr(t, "no version", err)
	_, err = text("v0.9912.0", "x", "success", url)
	wantErr(t, "no version of libsignal", err)
}

// In a run script the shell would execute what an expression puts there. And the token a
// workflow has cannot push a change to a workflow, so none may name a version that has to be
// raised.
func TestWorkflows(t *testing.T) {
	files, err := filepath.Glob("../../.github/workflows/*.yml")
	if err != nil || len(files) != 2 {
		t.Fatalf("workflows = %q, %v, want 2", files, err)
	}
	version := regexp.MustCompile(`v0\.\d+\.\d+`)
	for _, file := range files {
		inRun, indent := false, 0
		for i, line := range strings.Split(readFile(t, file), "\n") {
			depth := len(line) - len(strings.TrimLeft(line, " -"))
			if inRun && strings.TrimSpace(line) != "" && depth <= indent {
				inRun = false
			}
			if strings.HasPrefix(strings.TrimLeft(line, " -"), "run:") {
				inRun, indent = true, depth
			}
			if inRun && strings.Contains(line, "${{") {
				t.Errorf("%s:%d: an expression in a script: %s", file, i+1, line)
			}
			if version.MatchString(line) {
				t.Errorf("%s:%d: a version: %s", file, i+1, line)
			}
		}
	}
}
