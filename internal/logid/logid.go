// Package logid shortens ids for the log.
package logid

const kept = 6

// Short returns the last 6 characters of an id.
func Short(id string) string {
	if r := []rune(id); len(r) > kept {
		return string(r[len(r)-kept:])
	}
	return id
}
