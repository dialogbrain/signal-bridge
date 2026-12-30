// Package version tells which version of the Signal library the bridge was built with.
package version

import "runtime/debug"

const libraryPath = "go.mau.fi/mautrix-signal"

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
		if m.Replace != nil {
			m = m.Replace
		}
		if m.Version != "" {
			return m.Version
		}
	}
	return "unknown"
}
