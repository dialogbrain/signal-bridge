// Package version tells which version of the Signal library the bridge was built with.
package version

import "runtime/debug"

const (
	libraryPath = "go.mau.fi/mautrix-signal"
	// carriedPath is where go.mod takes the library from. A directory has no version of its
	// own: it is a copy of the release that go.mod requires, which a test of cmd/libupdate
	// makes sure of.
	carriedPath = "./third_party/mautrix-signal"
)

// Library is the version of the Signal library, "unknown" when the build does not tell.
func Library() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		return libraryOf(info)
	}
	return "unknown"
}

func libraryOf(info *debug.BuildInfo) string {
	for _, m := range info.Deps {
		if m.Path != libraryPath {
			continue
		}
		if m.Replace != nil && m.Replace.Path != carriedPath {
			m = m.Replace
		}
		if m.Version != "" {
			return m.Version
		}
	}
	return "unknown"
}
