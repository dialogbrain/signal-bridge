package api

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
	"github.com/dialogbrain/signal-bridge/internal/version"
)

// Metrics knows the numbers over all accounts. A *session.Manager does.
type Metrics interface {
	Metrics(ctx context.Context) session.Metrics
}

// metricsWithin is how long the database may take: less than the 10 seconds after which
// Prometheus gives up.
const metricsWithin = 5 * time.Second

// serveMetrics answers in the text format of Prometheus.
func (s *server) serveMetrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), metricsWithin)
	defer cancel()
	m := s.Metrics.Metrics(ctx)
	var out metricsText
	up := 0.0
	if m.Database {
		up = 1
	}
	out.metric("signal_bridge_database_up", "gauge",
		"Whether the database has answered in time: 1 or 0. When it is 0, what only it knows is left out.", up)
	out.head("signal_bridge_accounts", "gauge", "Linked accounts by the state of their connection to Signal.")
	for _, state := range session.AccountStates {
		if n, known := m.Accounts[state]; known {
			out.sample("signal_bridge_accounts", state, float64(n))
		}
	}
	if m.Outbox != nil {
		out.metric("signal_bridge_outbox_oldest_seconds", "gauge",
			"Age of the oldest event that waits to be delivered and may be, 0 if there is none.", m.Outbox.Oldest.Seconds())
		out.metric("signal_bridge_outbox_parked", "gauge", "Events set aside, which are not delivered.", float64(m.Outbox.Parked))
	}
	out.head("signal_bridge_sends_total", "counter", "Sends since the start of the process, by what became of them in the end.")
	for _, state := range session.SendStates {
		out.sample("signal_bridge_sends_total", state, float64(m.Sends[state]))
	}
	out.metric("signal_bridge_library_age_days", "gauge",
		"Days since the release of the Signal library, +Inf if that is not known.", version.LibraryAge(s.LibraryVersion, time.Now()))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(out.String()))
}

// metricsText is a text in the format of Prometheus. A help must have no backslash and no
// line break.
type metricsText struct{ strings.Builder }

func (t *metricsText) head(name, kind, help string) {
	fmt.Fprintf(t, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

// metric adds one without labels.
func (t *metricsText) metric(name, kind, help string, value float64) {
	t.head(name, kind, help)
	fmt.Fprintf(t, "%s %s\n", name, number(value))
}

func (t *metricsText) sample(name, state string, value float64) {
	fmt.Fprintf(t, "%s{state=\"%s\"} %s\n", name, escapeLabel(state), number(value))
}

func number(value float64) string { return strconv.FormatFloat(value, 'f', -1, 64) }

var labelEscapes = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func escapeLabel(value string) string { return labelEscapes.Replace(value) }
