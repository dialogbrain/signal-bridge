// Package logid shortens ids for the log.
package logid

import (
	"errors"
	"regexp"
)

const kept = 6

var uuids = regexp.MustCompile(`(?i)[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}`)

// Short returns the last 6 characters of an id.
func Short(id string) string {
	if r := []rune(id); len(r) > kept {
		return string(r[len(r)-kept:])
	}
	return id
}

// Error returns err with every UUID in its text shortened like Short does. Use it
// for each error of a library that goes into the log.
func Error(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(Text(err.Error()))
}

// Text returns text with every UUID in it shortened like Short does.
func Text(text string) string {
	return uuids.ReplaceAllStringFunc(text, Short)
}
