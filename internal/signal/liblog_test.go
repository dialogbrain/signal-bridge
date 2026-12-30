package signal

import (
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestLibraryLog(t *testing.T) {
	for name, c := range map[string]struct {
		write func(log zerolog.Logger)
		want  string
	}{
		"debug":    {func(log zerolog.Logger) { log.Debug().Msg("Decrypted message") }, ""},
		"trace":    {func(log zerolog.Logger) { log.Trace().Any("raw_data", "hi").Msg("Raw event data") }, ""},
		"no level": {func(log zerolog.Logger) { log.Log().Msg("hi") }, ""},
		"fields": {
			func(log zerolog.Logger) {
				log.Warn().Str("action", "send content").Str("text", "secret").Str("e164", "+10000000000").
					Any("contact", map[string]string{"error": "secret"}).Strs("error_count", []string{"secret"}).
					Int("retry_count", 4).Msg("Too many")
			},
			`{"level":"warn","action":"send content","retry_count":4,"message":"Too many"}`,
		},
		"ids": {
			func(log zerolog.Logger) {
				log.Error().Err(errors.New("no key for " + testUUID + " in " + testGroupID)).Msg("Lost PNI:" + testUUID)
			},
			`{"level":"error","error":"no key for 2f6c11 in 0eH/8=","message":"Lost PNI:2f6c11"}`,
		},
		"numbers": {
			func(log zerolog.Logger) {
				log.Info().AnErr("error", errors.New("+1000000 and +100000")).Msg("Called +10000000000 at 1735689600000")
			},
			`{"level":"info","error":"(a number) and +100000","message":"Called (a number) at 1735689600000"}`,
		},
		"hex": {
			func(log zerolog.Logger) {
				log.Error().Err(errors.New("hash 0123456789abcdef0123456789ABCDEF, code 0123456789abcdef0123456789abcde")).Msg("Failed")
			},
			`{"level":"error","error":"hash ABCDEF, code 0123456789abcdef0123456789abcde","message":"Failed"}`,
		},
		"address": {
			func(log zerolog.Logger) {
				log.Error().Err(errors.New(`Get "https://` + testUUID + `.2:***@example.org/v1/": refused`)).Msg("Failed")
			},
			`{"level":"error","error":"Get \"https://example.org/v1/\": refused","message":"Failed"}`,
		},
		"place of a file": {
			func(log zerolog.Logger) {
				log.Error().Err(errors.New(`Put "https://cdn3.signal.org/attachments/secret": reset`)).
					Msg(`Put "https://example.org/v1?signature=secret": reset`)
			},
			`{"level":"error","error":"Put \"https://cdn3.signal.org/\": reset","message":"Put \"https://example.org/v1?\": reset"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logs logBuffer
			c.write(libraryLog(zerolog.New(&logs)))
			if got := strings.TrimSuffix(logs.String(), "\n"); got != c.want {
				t.Errorf("log = %s\nwant  %s", got, c.want)
			}
		})
	}
}

func TestLibraryLogUnreadableLine(t *testing.T) {
	var logs logBuffer
	log := zerolog.New(&logs)
	if n, err := (libraryLogWriter{log}).Write([]byte("secret")); n != 6 || err != nil {
		t.Errorf("Write = %d, %v", n, err)
	}
	if s := logs.String(); s == "" || strings.Contains(s, "secret") {
		t.Errorf("log = %s, want a line that does not repeat it", s)
	}
}
