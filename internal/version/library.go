package version

import (
	"math"
	"time"
)

// The version of the Signal library in go.mod, and the day it was released.
// cmd/libupdate changes them together with go.mod.
const (
	libraryVersion  = "v0.2612.0"
	libraryReleased = "2026-12-16"
)

// LibraryAge returns how many days ago this version of the library was released, +Inf if
// that is not known: an alert on a library that is too old must ring then.
//
// It is not the age of the build, because a fresh build of an old library is still old.
func LibraryAge(version string, now time.Time) float64 {
	released, err := time.Parse(time.DateOnly, libraryReleased)
	if err != nil || version != libraryVersion {
		return math.Inf(1)
	}
	return math.Floor(now.Sub(released).Hours() / 24)
}
