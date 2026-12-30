package version

import (
	"math"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLibraryAge(t *testing.T) {
	released, err := time.Parse(time.DateOnly, libraryReleased)
	if err != nil {
		t.Fatal(err)
	}
	for after, want := range map[time.Duration]float64{
		0: 0, 23 * time.Hour: 0, 46 * 24 * time.Hour: 46, 47*24*time.Hour - time.Second: 46, 400 * 24 * time.Hour: 400,
	} {
		if got := LibraryAge(libraryVersion, released.Add(after)); got != want {
			t.Errorf("age after %v = %v days, want %v", after, got, want)
		}
	}
	// An alert on the age has to ring for these.
	for _, version := range []string{"unknown", "", "v0.0.1"} {
		if got := LibraryAge(version, released); !math.IsInf(got, 1) {
			t.Errorf("age of %q = %v, want +Inf", version, got)
		}
	}
}

// Whoever raises the library by hand has to look up the day of its release too.
func TestLibraryVersionIsThatOfGoMod(t *testing.T) {
	mod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mod), "\t"+libraryPath+" "+libraryVersion+"\n") {
		t.Errorf("go.mod does not have %s %s: change libraryVersion and libraryReleased together with it", libraryPath, libraryVersion)
	}
}
