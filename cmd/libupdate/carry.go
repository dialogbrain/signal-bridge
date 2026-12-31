package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The library is carried in the repository, with changes of our own: see third_party/README.md.
const (
	carriedPath = "third_party/mautrix-signal"
	patchesPath = "third_party/patches"
	// sumsPath has the version of the release the carried files are of, and the hash each of
	// them has there.
	sumsPath = "third_party/release.sum"
)

// carriedParts is what is carried of a release.
var carriedParts = []string{"go.mod", "LICENSE", "LICENSE.exceptions", "pkg/libsignalgo", "pkg/signalmeow"}

// moduleRelease is a release of the library in the module cache.
type moduleRelease struct {
	Version string
	Dir     string // its files
	time    time.Time
}

// fetch downloads a release. The go command checks it against the checksum database.
func fetch(run goCommand, version string) (r moduleRelease, err error) {
	answer, err := run("mod", "download", "-json", libraryPath+"@"+version)
	if err != nil {
		return r, err
	}
	var module struct {
		moduleRelease
		Info string
	}
	if err := json.Unmarshal([]byte(answer), &module); err != nil {
		return r, fmt.Errorf("read what go mod download tells: %w", err)
	}
	if module.Version != version || module.Dir == "" {
		return r, fmt.Errorf("go has downloaded %.100q, want %s with its source", module.Version, version)
	}
	info, err := os.ReadFile(module.Info)
	if err != nil {
		return r, err
	}
	var released struct{ Time time.Time }
	if err := json.Unmarshal(info, &released); err != nil {
		return r, fmt.Errorf("read the time of the release: %w", err)
	}
	r, r.time = module.moduleRelease, released.Time
	return r, nil
}

// filesIn returns the files under the parts of a directory, in order.
func filesIn(dir string, parts ...string) (files []string, err error) {
	for _, part := range parts {
		err := filepath.WalkDir(filepath.Join(dir, part), func(path string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return err
			}
			name, err := filepath.Rel(dir, path)
			files = append(files, filepath.ToSlash(name))
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(files)
	return files, nil
}

func copyFiles(from, to string, files []string) error {
	for _, name := range files {
		content, err := os.ReadFile(filepath.Join(from, name))
		if err != nil {
			return err
		}
		path := filepath.Join(to, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, content, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// sumsOf is the content of the sumsPath for these files.
func sumsOf(dir, version string) (string, error) {
	files, err := filesIn(dir, carriedParts...)
	if err != nil {
		return "", err
	}
	text := libraryPath + " " + version + "\n"
	for _, name := range files {
		content, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return "", err
		}
		text += fmt.Sprintf("%x  %s\n", sha256.Sum256(content), name)
	}
	return text, nil
}

// carry puts the files of a release in the place of those that are carried, without our
// changes.
func carry(r moduleRelease) error {
	files, err := filesIn(r.Dir, carriedParts...)
	if err != nil {
		return err
	}
	sums, err := sumsOf(r.Dir, r.Version)
	if err != nil {
		return err
	}
	if err := os.RemoveAll(carriedPath); err != nil {
		return err
	}
	if err := copyFiles(r.Dir, carriedPath, files); err != nil {
		return err
	}
	return os.WriteFile(sumsPath, []byte(sums), 0o644)
}

// git runs git without what the user has configured. It fails with what git says.
func git(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	var out, failed bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &failed
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("git %s: %w: %s", args[0], err, strings.TrimSpace(failed.String()))
	}
	return out.String(), nil
}

// patchName is the only form of the name of a patch.
var patchName = regexp.MustCompile(`^[A-Za-z0-9_.-]+\.patch$`)

// applyPatches makes our changes in the files of a release. A patch that does not apply is left
// out as a whole, told on the standard error, and returned.
func applyPatches() (rejected []string, err error) {
	entries, err := os.ReadDir(patchesPath)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !patchName.MatchString(e.Name()) {
			return nil, fmt.Errorf("%s has %.100q, which is no patch", patchesPath, e.Name())
		}
		patch, err := filepath.Abs(filepath.Join(patchesPath, e.Name()))
		if err != nil {
			return nil, err
		}
		if err := applyPatch(carriedPath, patch); err != nil {
			fmt.Fprintf(os.Stderr, "libupdate: OUR CHANGE DOES NOT APPLY: %s: %v\n", e.Name(), err)
			rejected = append(rejected, e.Name())
		}
	}
	return rejected, nil
}

// applyPatch changes the files in dir. It does so in a directory outside of any repository,
// where git takes the paths of a patch as they are.
func applyPatch(dir, patch string, options ...string) error {
	work, err := os.MkdirTemp("", "libupdate-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	files, err := filesIn(dir, carriedParts...)
	if err != nil {
		return err
	}
	if err := copyFiles(dir, work, files); err != nil {
		return err
	}
	if _, err := git(work, append([]string{"apply", "--whitespace=nowarn", patch}, options...)...); err != nil {
		return err
	}
	changed, err := filesIn(work, carriedParts...)
	if err != nil {
		return err
	}
	for _, name := range files {
		if !slices.Contains(changed, name) {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	return copyFiles(work, dir, changed)
}

// writePatches writes our changes anew: what differs between the release go.mod requires and
// the files that are carried, one patch for each file.
func writePatches(run goCommand) error {
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		return err
	}
	version, err := required(string(mod))
	if err != nil {
		return err
	}
	r, err := fetch(run, version)
	if err != nil {
		return err
	}
	patches, err := diff(r.Dir, carriedPath)
	if err != nil {
		return err
	}
	if err := os.RemoveAll(patchesPath); err != nil {
		return err
	}
	if err := os.MkdirAll(patchesPath, 0o755); err != nil {
		return err
	}
	for name, patch := range patches {
		if err := os.WriteFile(filepath.Join(patchesPath, name), []byte(patch), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// diff returns a patch for each file in which the directories differ, by its name.
func diff(before, after string) (patches map[string]string, err error) {
	work, err := os.MkdirTemp("", "libupdate-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(work)
	names := make(map[string]bool)
	for side, dir := range map[string]string{"a": before, "b": after} {
		files, err := filesIn(dir, carriedParts...)
		if err != nil {
			return nil, err
		}
		if err := copyFiles(dir, filepath.Join(work, side), files); err != nil {
			return nil, err
		}
		for _, name := range files {
			names[name] = true
		}
	}
	patches = make(map[string]string)
	for name := range names {
		paths := []string{"a/" + name, "b/" + name}
		for i, path := range paths {
			if _, err := os.Stat(filepath.Join(work, path)); errors.Is(err, fs.ErrNotExist) {
				paths[i] = os.DevNull
			}
		}
		patch, err := git(work, append([]string{"diff", "--no-index", "--no-prefix", "--no-color", "--no-ext-diff", "--"}, paths...)...)
		if patch == "" {
			if err != nil {
				return nil, err
			}
			continue // they are the same
		}
		patches[strings.ReplaceAll(strings.TrimPrefix(name, "pkg/"), "/", "-")+".patch"] = patch
	}
	return patches, nil
}
