package signal

import (
	"encoding/json"
	"io"
	"regexp"
	"sync/atomic"

	"github.com/rs/zerolog"
)

// The library sends a message again by itself when Signal answers with an error of
// its own, or the connection is lost before the answer. It returns only how the last
// try has ended. So after "refused" somebody may still have the message, from the try
// before. Only the library's log tells of that: a retryWatch reads the log of one send.
type retryWatch struct{ found atomic.Bool }

var (
	// aboutRetries is every line that may be about another try.
	aboutRetries = regexp.MustCompile(`(?i)\b(retr(y|ies|ied|ying)|try|trying|again|recursively|resend(ing)?)\b`)
	// clearRetries are the lines of the library about another try after which nobody has
	// got the message from the one before. A line nobody has named is not among them.
	clearRetries = map[string]bool{
		// Before anything was sent.
		"Got session not found error from libsignal, trying to refetch prekeys":                     true,
		"Got session not found error for group send from libsignal, resetting session and retrying": true,
		// Only keys were sent.
		"Failed to send sender key distribution message due to device changes, will retry": true,
		// Signal has refused the message for the devices it was made for.
		"Multi-recipient send failed due to outdated device list, refreshing and retrying": true,
	}
)

// secondTry is the line after another try has failed. response_status is why there was
// one.
const secondTry = "2nd try sendMessage error"

// logger returns the logger for the library that writes to out, watched.
func (w *retryWatch) logger(out zerolog.Logger) zerolog.Logger {
	return libraryLog(out).Output(watchedLog{libraryLogWriter{out}, w})
}

// unclear says whether an earlier try may have arrived.
func (w *retryWatch) unclear() bool { return w.found.Load() }

type watchedLog struct {
	io.Writer
	watch *retryWatch
}

func (l watchedLog) Write(line []byte) (int, error) {
	var fields struct {
		Message string `json:"message"`
		Status  int    `json:"response_status"`
	}
	// What cannot be read may be anything.
	if err := json.Unmarshal(line, &fields); err != nil || isUnclear(fields.Message, fields.Status) {
		l.watch.found.Store(true)
	}
	return l.Writer.Write(line)
}

func isUnclear(message string, status int) bool {
	if message == secondTry {
		// These were refusals: without a sign-in, and for the devices.
		return status != 401 && status != 409 && status != 410
	}
	return aboutRetries.MatchString(message) && !clearRetries[message]
}
