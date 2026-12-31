package version

import (
	"runtime/debug"
	"testing"
)

func TestLibraryOf(t *testing.T) {
	other := &debug.Module{Path: "example.com/other", Version: "v9.9.9"}
	for want, m := range map[string]*debug.Module{
		"v0.1.0":  {Path: libraryPath, Version: "v0.1.0"},
		"v0.2.0":  {Path: libraryPath, Version: "v0.1.0", Replace: &debug.Module{Path: "example.com/fork", Version: "v0.2.0"}},
		"v0.3.0":  {Path: libraryPath, Version: "v0.3.0", Replace: &debug.Module{Path: "./third_party/mautrix-signal"}},
		"unknown": {Path: libraryPath, Version: "v0.1.0", Replace: &debug.Module{Path: "../fork"}},
	} {
		if got := libraryOf(&debug.BuildInfo{Deps: []*debug.Module{other, m}}); got != want {
			t.Errorf("version = %q, want %q", got, want)
		}
	}
	if got := libraryOf(&debug.BuildInfo{}); got != "unknown" {
		t.Errorf("version = %q without the library, want unknown", got)
	}
}
