// Command libupdate raises mautrix-signal, the Signal library, to its newest release, and
// libsignal to the version that release is built for. The files of the library are in the
// repository, with changes of our own, which it makes in the new ones too: see
// third_party/README.md. The workflow library-update runs it, in the directory of the
// repository:
//
//	libupdate check             is there a newer release?
//	libupdate raise <version>   change the files, and tell the libsignal, and which of our
//	                            changes do not apply any more
//	libupdate text <version> <libsignal> <result> <url> <rejected>
//	                            the pull request: title, empty line, body
//
// And whoever has changed the files of the library runs
//
//	libupdate patches           write our changes down anew
//
// It uses nothing but the standard library, so that it can be built without libsignal.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	libraryPath    = "go.mau.fi/mautrix-signal"
	dockerfilePath = "Dockerfile"
	versionPath    = "internal/version/library.go"
)

// release is the only form of a version that is let into a file, a command or an answer.
var release = regexp.MustCompile(`^v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$`)

func numbers(version string) ([]int, error) {
	parts := release.FindStringSubmatch(version)
	if parts == nil {
		return nil, fmt.Errorf("%.100q is not the version of a release", version)
	}
	var out []int
	for _, part := range parts[1:] {
		n, err := strconv.Atoi(part)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// newest returns the highest version that is a release. Others are passed over.
func newest(versions []string) (string, error) {
	var highest []int
	found := ""
	for _, version := range versions {
		if n, err := numbers(version); err == nil && (found == "" || slices.Compare(n, highest) > 0) {
			found, highest = version, n
		}
	}
	if found == "" {
		return "", errors.New("the library has no release")
	}
	return found, nil
}

var (
	requireLine = regexp.MustCompile(`(?m)^(?:require)?[ \t]+` + regexp.QuoteMeta(libraryPath) + `[ \t]+(\S+)[ \t]*(?://.*)?$`)
	replaceLine = regexp.MustCompile(`(?m)^(?:replace)?[ \t]+` + regexp.QuoteMeta(libraryPath) + `[ \t]+(?:\S+[ \t]+)?=>[ \t]*(.*)$`)
)

// required returns the version of the library in a go.mod.
func required(mod string) (string, error) {
	if replaced := replaceLine.FindAllStringSubmatch(mod, -1); len(replaced) != 1 || replaced[0][1] != "./"+carriedPath {
		return "", errors.New("go.mod does not take the library from " + carriedPath)
	}
	lines := requireLine.FindAllStringSubmatch(mod, -1)
	if len(lines) != 1 {
		return "", fmt.Errorf("go.mod requires the library %d times", len(lines))
	}
	_, err := numbers(lines[0][1])
	return lines[0][1], err
}

var (
	bindingsVersion  = regexp.MustCompile(`(?m)^const Version = "([^"]*)"$`)
	bindingsFunction = regexp.MustCompile(`(?m)^\tC\.signal_ffi_version_(\w+)\(\)$`)
)

// libsignalOf returns the version of libsignal that the library in dir is built for. The
// library's update script writes it into two files, which have to agree.
func libsignalOf(dir string) (string, error) {
	version, err := onlyMatch(filepath.Join(dir, "pkg/libsignalgo/signalversion/version.go"), bindingsVersion)
	if err != nil {
		return "", err
	}
	if _, err := numbers(version); err != nil {
		return "", fmt.Errorf("libsignal: %w", err)
	}
	function, err := onlyMatch(filepath.Join(dir, "pkg/libsignalgo/version.go"), bindingsFunction)
	if err != nil {
		return "", err
	}
	if other := "v" + strings.ReplaceAll(function, "_", "."); other != version {
		return "", fmt.Errorf("the library names two versions of libsignal: %s and %.100q", version, other)
	}
	return version, nil
}

func onlyMatch(path string, pattern *regexp.Regexp) (string, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("look for the version of libsignal: %w", err)
	}
	found := pattern.FindAllSubmatch(content, -1)
	if len(found) != 1 {
		return "", fmt.Errorf("%s names a version of libsignal %d times", filepath.Base(path), len(found))
	}
	return string(found[0][1]), nil
}

var (
	dockerfileLine = regexp.MustCompile(`(?m)^(ARG LIBSIGNAL_VERSION=)\S*$`)
	versionLine    = regexp.MustCompile(`(?m)^(\tlibraryVersion += )"[^"]*"$`)
	releasedLine   = regexp.MustCompile(`(?m)^(\tlibraryReleased += )"[^"]*"$`)
)

// setLibsignal changes the version in the Dockerfile.
func setLibsignal(dockerfile, libsignal string) (string, error) {
	return replaceOnce(dockerfile, dockerfileLine, libsignal)
}

// setLibrary changes the version of the library and the day of its release in the Go file
// that has both.
func setLibrary(file, version string, released time.Time) (string, error) {
	if released.IsZero() {
		return "", errors.New("the time of the release is not known")
	}
	file, err := replaceOnce(file, versionLine, strconv.Quote(version))
	if err != nil {
		return "", err
	}
	return replaceOnce(file, releasedLine, strconv.Quote(released.UTC().Format(time.DateOnly)))
}

// replaceOnce puts value behind the first group of the only match.
func replaceOnce(text string, line *regexp.Regexp, value string) (string, error) {
	if n := len(line.FindAllString(text, -1)); n != 1 {
		return "", fmt.Errorf("the line %s is there %d times", line, n)
	}
	return line.ReplaceAllString(text, "${1}"+value), nil
}

// goCommand runs the go command and returns what it prints.
type goCommand func(args ...string) (string, error)

// runGo runs it in the repository. outside runs it where no go.mod replaces the library.
func runGo(args ...string) (string, error) { return runGoIn("", args...) }

func outside(args ...string) (string, error) {
	dir, err := os.MkdirTemp("", "libupdate-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)
	return runGoIn(dir, args...)
}

func runGoIn(dir string, args ...string) (string, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, os.Stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("go %s: %w", args[0], err)
	}
	return out.String(), nil
}

// check returns the newest release and the branch for it, as outputs of a workflow's step, or
// nothing if go.mod has it already.
func check(run goCommand) (string, error) {
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		return "", err
	}
	current, err := required(string(mod))
	if err != nil {
		return "", err
	}
	list, err := run("list", "-m", "-versions", libraryPath)
	if err != nil {
		return "", err
	}
	found, err := newest(strings.Fields(list))
	if err != nil {
		return "", err
	}
	if higher, err := newest([]string{current, found}); err != nil || higher == current {
		return "", err
	}
	return fmt.Sprintf("version=%s\nbranch=update/mautrix-signal-%s\n", found, found), nil
}

// raise changes go.mod, go.sum, the carried library, the Dockerfile and the version file. It
// returns the version of libsignal and the patches that do not apply, as outputs of a workflow's
// step. The files are left without the changes of those.
func raise(run, outside goCommand, version string) (string, error) {
	if _, err := numbers(version); err != nil {
		return "", err
	}
	r, err := fetch(outside, version)
	if err != nil {
		return "", err
	}
	libsignal, err := libsignalOf(r.Dir)
	if err != nil {
		return "", err
	}
	if err := carry(r); err != nil {
		return "", err
	}
	rejected, err := applyPatches()
	if err != nil {
		return "", err
	}
	if _, err := run("mod", "edit", "-require="+libraryPath+"@"+version); err != nil {
		return "", err
	}
	if _, err := run("mod", "tidy"); err != nil {
		return "", err
	}
	err = errors.Join(
		rewrite(dockerfilePath, func(text string) (string, error) { return setLibsignal(text, libsignal) }),
		rewrite(versionPath, func(text string) (string, error) { return setLibrary(text, version, r.time) }),
	)
	return fmt.Sprintf("libsignal=%s\nrejected=%s\n", libsignal, strings.Join(rejected, " ")), err
}

func rewrite(path string, change func(text string) (string, error)) error {
	before, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	after, err := change(string(before))
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return os.WriteFile(path, []byte(after), 0o644)
}

// text is the title of the pull request, an empty line and its body. result is that of the
// workflow's job that has built and tested the change, and url that of the run. rejected are
// the patches that do not apply, with spaces between them.
func text(version, libsignal, result, url, rejected string) (string, error) {
	for _, v := range []string{version, libsignal} {
		if _, err := numbers(v); err != nil {
			return "", err
		}
	}
	mark, tested := "", "The build and the tests have passed: "
	if result != "success" || rejected != "" {
		mark, tested = "[failing] ", "**The build or the tests have NOT passed:** "
	}
	var changes strings.Builder
	for i, name := range strings.Fields(rejected) {
		if !patchName.MatchString(name) {
			return "", fmt.Errorf("%.100q is not the name of a patch", name)
		}
		if i == 0 {
			changes.WriteString(`
**These changes of our own do NOT apply to this release, and are not in it:**

`)
		}
		fmt.Fprintf(&changes, "- `%s`\n", name)
	}
	if rejected != "" {
		changes.WriteString("\nMake them by hand in `" + carriedPath + "`, and then run `go run ./cmd/libupdate patches`. `third_party/README.md` says what each is for.\n")
	}
	return fmt.Sprintf(`%sUpdate mautrix-signal to %s

mautrix-signal %s, with libsignal %s, which it is built for.

%s%s
%s
What is new: https://github.com/mautrix/signal/blob/%s/CHANGELOG.md

- The image was not built.
- GitHub starts no workflow for a pull request that a workflow has opened. After a change to this branch, close and reopen the pull request to test it again.
`, mark, version, version, libsignal, tested, url, changes.String(), version), nil
}

func run(args []string) (out string, err error) {
	switch {
	case len(args) == 1 && args[0] == "check":
		return check(outside)
	case len(args) == 2 && args[0] == "raise":
		return raise(runGo, outside, args[1])
	case len(args) == 1 && args[0] == "patches":
		return "", writePatches(outside)
	case len(args) == 6 && args[0] == "text":
		return text(args[1], args[2], args[3], args[4], args[5])
	}
	return "", errors.New("usage: libupdate check | raise <version> | patches | text <version> <libsignal> <result> <url> <rejected>")
}

func main() {
	out, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "libupdate:", err)
		os.Exit(1)
	}
	fmt.Print(out)
}
