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
	const (
		block   = "module x\n\nrequire (\n\texample.com/a v1.0.0\n\tgo.mau.fi/mautrix-signal v0.2612.0\n)\n"
		carried = "\nreplace go.mau.fi/mautrix-signal => ./third_party/mautrix-signal\n"
	)
	for name, mod := range map[string]string{
		"block": block + carried, "line": "module x\n\nrequire go.mau.fi/mautrix-signal v0.2612.0\n" + carried,
	} {
		if got, err := required(mod); err != nil || got != "v0.2612.0" {
			t.Errorf("%s: %q, %v, want v0.2612.0", name, got, err)
		}
	}
	for name, mod := range map[string]string{
		"none": "module x\n" + carried, "no release": strings.Replace(block, "v0.2612.0", "v0.0.0-20261216133301-1082e163983e", 1) + carried,
		"not carried":       block,
		"replaced":          block + "\nreplace go.mau.fi/mautrix-signal => ../fork\n",
		"replaced twice":    block + carried + carried,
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

// released makes a release of the library in a module cache, and the go command that downloads
// it. change can spoil what that tells.
func released(t *testing.T, version string) (dir string, download goCommand, change func(old, new string)) {
	t.Helper()
	dir = library(t, "v0.999.1", "0_999_1")
	for path, content := range map[string]string{
		"go.mod": "module " + libraryPath + "\n", "LICENSE": "license\n", "LICENSE.exceptions": "more\n", "README.md": "not carried\n",
		"pkg/signalmeow/a.go": "package signalmeow\n\nconst a = 1\n\nconst c = 3\n", "pkg/signalmeow/b.go": "package signalmeow\n\nconst b = 1\n",
	} {
		put(t, filepath.Join(dir, path), content)
	}
	info := filepath.Join(t.TempDir(), "info")
	put(t, info, `{"Version":"`+version+`","Time":"2099-12-05T10:00:00Z"}`)
	answer := `{"Path":"` + libraryPath + `","Version":"` + version + `","Info":"` + info + `","Dir":"` + dir + `"}`
	return dir, func(args ...string) (string, error) {
		if got := strings.Join(args, " "); got != "mod download -json "+libraryPath+"@"+version {
			t.Errorf("go %s", got)
		}
		return answer, nil
	}, func(old, new string) { answer = strings.Replace(answer, old, new, 1) }
}

func put(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestRaise(t *testing.T) {
	repository(t)
	before, download, _ := released(t, "v0.9911.0")
	// Two changes and a file of our own, made to an earlier release.
	put(t, "go.mod", strings.Replace(readFile(t, "go.mod"), "mautrix-signal v0.", "mautrix-signal v0.9911.0 // v0.", 1))
	if err := carry(moduleRelease{Version: "v0.9911.0", Dir: before}); err != nil {
		t.Fatal(err)
	}
	put(t, carriedPath+"/pkg/signalmeow/a.go", "package signalmeow\n\nconst a = 1\n\nconst c = 4\n")
	put(t, carriedPath+"/pkg/signalmeow/b.go", "package signalmeow\n\nconst b = 2\n")
	put(t, carriedPath+"/pkg/signalmeow/own.go", "package signalmeow\n")
	put(t, patchesPath+"/old.patch", "of no use\n")
	if err := writePatches(download); err != nil {
		t.Fatal(err)
	}
	if list, err := filesIn(patchesPath, "."); err != nil || strings.Join(list, " ") != "signalmeow-a.go.patch signalmeow-b.go.patch signalmeow-own.go.patch" {
		t.Fatalf("patches = %q, %v", list, err)
	}

	var called []string
	run := func(args ...string) (string, error) {
		called = append(called, strings.Join(args, " "))
		return "", nil
	}
	dir, download, change := released(t, "v0.9912.0")
	put(t, filepath.Join(dir, "pkg/signalmeow/a.go"), "package signalmeow\n\n// New.\n\nconst a = 1\n\nconst c = 3\n")
	put(t, filepath.Join(dir, "pkg/signalmeow/b.go"), "package signalmeow\n\nconst b = 7\n")
	put(t, carriedPath+"/pkg/signalmeow/gone.go", "package signalmeow\n")
	got, err := raise(run, download, "v0.9912.0")
	if err != nil || got != "libsignal=v0.999.1\nrejected=signalmeow-b.go.patch\n" {
		t.Errorf("raise = %q, %v", got, err)
	}
	if want := "mod edit -require=" + libraryPath + "@v0.9912.0|mod tidy"; strings.Join(called, "|") != want {
		t.Errorf("called go %q, want %s", called, want)
	}
	if !strings.Contains(readFile(t, "Dockerfile"), "\nARG LIBSIGNAL_VERSION=v0.999.1\n") {
		t.Error("the Dockerfile is not changed")
	}
	if file := readFile(t, "internal/version/library.go"); !strings.Contains(file, `"v0.9912.0"`) || !strings.Contains(file, `"2099-12-05"`) {
		t.Errorf("library.go = %s", file)
	}
	for path, want := range map[string]string{
		"pkg/signalmeow/a.go": "// New.\n\nconst a = 1\n\nconst c = 4\n", "pkg/signalmeow/b.go": "const b = 7\n",
		"pkg/signalmeow/own.go": "package signalmeow\n", "LICENSE": "license\n",
	} {
		if got := readFile(t, filepath.Join(carriedPath, path)); !strings.HasSuffix(got, want) {
			t.Errorf("%s = %q, want %q", path, got, want)
		}
	}
	for _, path := range []string{"README.md", "pkg/signalmeow/gone.go"} {
		if _, err := os.Stat(filepath.Join(carriedPath, path)); err == nil {
			t.Errorf("%s is carried", path)
		}
	}
	if sums, err := sumsOf(dir, "v0.9912.0"); err != nil || readFile(t, sumsPath) != sums || !strings.HasPrefix(sums, libraryPath+" v0.9912.0\n") {
		t.Errorf("sums = %s, %v", readFile(t, sumsPath), err)
	}

	for name, old := range map[string]string{"another version": "v0.9912.0", "no JSON": "{", "no time": "Info", "no source": "Dir"} {
		_, download, change = released(t, "v0.9912.0")
		change(old, "x")
		_, err := raise(run, download, "v0.9912.0")
		wantErr(t, name, err)
	}
	called = nil
	for _, version := range []string{"", "latest", "v0.9912.0 -x", "v0.9912.0\nx", "-x"} {
		_, err := raise(run, run, version)
		wantErr(t, version, err)
	}
	if called != nil {
		t.Errorf("called go %q for what is no version", called)
	}
}

// What is carried is the release, byte for byte, with our patches: none was changed by hand
// without its patch, and no patch is missing.
func TestPatchesMakeTheCarriedLibrary(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	mod, sums := readFile(t, "../../go.mod"), readFile(t, filepath.Join(root, sumsPath))
	files, err := filesIn(filepath.Join(root, carriedPath), ".")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := copyFiles(filepath.Join(root, carriedPath), dir, files); err != nil {
		t.Fatal(err)
	}
	patches, err := filepath.Glob(filepath.Join(root, patchesPath, "*"))
	if err != nil || len(patches) == 0 {
		t.Fatalf("patches = %q, %v", patches, err)
	}
	for _, patch := range patches {
		if err := applyPatch(dir, patch, "--reverse"); err != nil {
			t.Errorf("%s is not in the carried library: %v", filepath.Base(patch), err)
		}
	}
	version, err := required(mod)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := sumsOf(dir, version); err != nil || got != sums {
		t.Errorf("without our patches the carried library is not the release %s of %s: run go run ./cmd/libupdate patches (%v)", version, sumsPath, err)
	}
	if all, err := filesIn(dir, carriedParts...); err != nil || len(all) != strings.Count(sums, "\n")-1 || len(files) < len(all) {
		t.Errorf("%d files, %v, want those of %s and nothing else", len(all), err, sumsPath)
	}
	if carried, err := filesIn(filepath.Join(root, carriedPath), carriedParts...); err != nil || len(carried) != len(files) {
		t.Errorf("%d files are carried, %d of them parts of the release or ours", len(files), len(carried))
	}
}

func TestText(t *testing.T) {
	const url = "https://example.com/run/1"
	good, err := text("v0.9912.0", "v0.999.1", "success", url, "")
	if err != nil {
		t.Fatal(err)
	}
	title, body, _ := strings.Cut(good, "\n\n")
	if title != "Update mautrix-signal to v0.9912.0" || !strings.Contains(body, "v0.999.1") || !strings.Contains(body, url) ||
		!strings.Contains(body, "have passed") {
		t.Errorf("text = %s", good)
	}
	for _, result := range []string{"failure", "cancelled", "skipped", ""} {
		bad, err := text("v0.9912.0", "v0.999.1", result, url, "")
		if err != nil || !strings.HasPrefix(bad, "[failing] Update mautrix-signal to v0.9912.0\n\n") ||
			!strings.Contains(bad, "have NOT passed") || strings.Contains(bad, "have passed") || !strings.Contains(bad, url) {
			t.Errorf("text after %q = %s, %v", result, bad, err)
		}
	}
	rejected, err := text("v0.9912.0", "v0.999.1", "success", url, "a.go.patch b.go.patch")
	if err != nil || !strings.HasPrefix(rejected, "[failing] ") || !strings.Contains(rejected, "do NOT apply") ||
		!strings.Contains(rejected, "- `a.go.patch`\n- `b.go.patch`\n") {
		t.Errorf("text = %s, %v", rejected, err)
	}
	if strings.Contains(good, "apply") {
		t.Errorf("text = %s", good)
	}
	_, err = text("v0.9912.0", "v0.999.1", "success", url, "a.patch x`y")
	wantErr(t, "no patch", err)
	_, err = text("v0.9912.0`x`", "v0.999.1", "success", url, "")
	wantErr(t, "no version", err)
	_, err = text("v0.9912.0", "x", "success", url, "")
	wantErr(t, "no version of libsignal", err)
}

// In a run script the shell would execute what an expression puts there. And the token a
// workflow has cannot push a change to a workflow, so none may name a version that has to be
// raised.
func TestWorkflows(t *testing.T) {
	files, err := filepath.Glob("../../.github/workflows/*.yml")
	if err != nil || len(files) != 3 {
		t.Fatalf("workflows = %q, %v, want 3", files, err)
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
