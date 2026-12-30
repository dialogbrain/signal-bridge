package signal

import (
	"bytes"
	"encoding/json"
	"regexp"

	"github.com/rs/zerolog"

	"github.com/dialogbrain/signal-bridge/internal/logid"
)

// keptFields are the fields of the library's log lines that are certain to hold
// no name, number, id or part of a message. All others are left out.
var keptFields = []string{
	"action", "backoff", "component", "duration", "duration_seconds", "error", "error_count", "handler",
	"loop", "response_status", "retry_count", "status_code", "verb", "websocket_type",
}

// cdnAddress is where a file is, or may be put.
var cdnAddress = regexp.MustCompile(`(//cdn\d*\.signal\.org/)[^\s"]+`)

// hidden is what is taken out of the texts that are kept.
var hidden = []struct {
	pattern *regexp.Regexp
	replace func(string) string
}{
	{regexp.MustCompile(`//[^/@\s]*@`), func(string) string { return "//" }}, // who signs in at an address
	{cdnAddress, func(s string) string { return cdnAddress.FindStringSubmatch(s)[1] }},
	{regexp.MustCompile(`\?[^\s"]+`), func(string) string { return "?" }},         // it can be signed
	{regexp.MustCompile(`[A-Za-z0-9+/]{43}=`), logid.Short},                       // a group id, or a key
	{regexp.MustCompile(`[0-9A-Fa-f]{32,}`), logid.Short},                         // a hash, or an id without dashes
	{regexp.MustCompile(`\+\d{7,}`), func(string) string { return "(a number)" }}, // a phone number
}

// libraryLog is the logger the Signal library gets. What the library writes goes
// to log, from level info on, without what must not be in a log.
func libraryLog(log zerolog.Logger) zerolog.Logger {
	return zerolog.New(libraryLogWriter{log}).Level(zerolog.InfoLevel)
}

type libraryLogWriter struct{ log zerolog.Logger }

// Write gets one line of the library as JSON.
func (w libraryLogWriter) Write(line []byte) (int, error) {
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.UseNumber()
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		w.log.Warn().Msg("A line of the Signal library's log could not be read")
		return len(line), nil
	}
	name, _ := fields[zerolog.LevelFieldName].(string)
	level, err := zerolog.ParseLevel(name)
	if err != nil || level < zerolog.InfoLevel || level > zerolog.PanicLevel {
		return len(line), nil
	}
	event := w.log.WithLevel(level)
	for _, field := range keptFields {
		switch value := fields[field].(type) {
		case string:
			event.Str(field, clean(value))
		case json.Number:
			event.RawJSON(field, []byte(value))
		}
	}
	message, _ := fields[zerolog.MessageFieldName].(string)
	event.Msg(clean(message))
	return len(line), nil
}

func clean(text string) string {
	for _, h := range hidden {
		text = h.pattern.ReplaceAllStringFunc(text, h.replace)
	}
	return logid.Text(text)
}
