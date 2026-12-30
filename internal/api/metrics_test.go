package api

import (
	"strings"
	"testing"
	"time"

	"github.com/dialogbrain/signal-bridge/internal/session"
)

const allMetrics = `# HELP signal_bridge_database_up Whether the database has answered in time: 1 or 0. When it is 0, what only it knows is left out.
# TYPE signal_bridge_database_up gauge
signal_bridge_database_up 1
# HELP signal_bridge_accounts Linked accounts by the state of their connection to Signal.
# TYPE signal_bridge_accounts gauge
signal_bridge_accounts{state="connected"} 7
signal_bridge_accounts{state="disconnected"} 2
signal_bridge_accounts{state="off"} 0
signal_bridge_accounts{state="suspended"} 1
signal_bridge_accounts{state="logged_out"} 0
signal_bridge_accounts{state="not_ready"} 0
# HELP signal_bridge_outbox_oldest_seconds Age of the oldest event that waits to be delivered and may be, 0 if there is none.
# TYPE signal_bridge_outbox_oldest_seconds gauge
signal_bridge_outbox_oldest_seconds 1.5
# HELP signal_bridge_outbox_parked Events set aside, which are not delivered.
# TYPE signal_bridge_outbox_parked gauge
signal_bridge_outbox_parked 3
# HELP signal_bridge_sends_total Sends since the start of the process, by what became of them in the end.
# TYPE signal_bridge_sends_total counter
signal_bridge_sends_total{state="sent"} 12000000
signal_bridge_sends_total{state="failed"} 1
signal_bridge_sends_total{state="unknown"} 0
signal_bridge_sends_total{state="in_progress"} 0
# HELP signal_bridge_library_age_days Days since the release of the Signal library, +Inf if that is not known.
# TYPE signal_bridge_library_age_days gauge
signal_bridge_library_age_days +Inf
`

func TestMetrics(t *testing.T) {
	r := newRig()
	r.known.metrics = session.Metrics{
		Database: true,
		Accounts: map[string]int{"connected": 7, "disconnected": 2, "off": 0, "suspended": 1, "logged_out": 0, "not_ready": 0},
		Outbox:   &session.OutboxMetrics{Oldest: 1500 * time.Millisecond, Parked: 3},
		Sends:    map[string]uint64{"sent": 12000000, "failed": 1, "unknown": 0, "in_progress": 0},
	}
	w := r.ask("GET", "/metrics", "")
	if w.Code != 200 || w.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" || w.Body.String() != allMetrics {
		t.Errorf("answer = %d %v %s\nwant %s", w.Code, w.Header(), w.Body, allMetrics)
	}
	if r.known.limit <= 0 || r.known.limit > 5*time.Second {
		t.Errorf("the numbers are waited for %v", r.known.limit)
	}
}

func TestMetricsWithoutTheDatabase(t *testing.T) {
	r := newRig()
	r.known.metrics = session.Metrics{Accounts: map[string]int{"connected": 7}, Sends: map[string]uint64{"sent": 1}}
	w := r.ask("GET", "/metrics", "")
	body := w.Body.String()
	for _, want := range []string{
		"\nsignal_bridge_database_up 0\n", "\nsignal_bridge_accounts{state=\"connected\"} 7\n",
		"\nsignal_bridge_sends_total{state=\"sent\"} 1\n", "\nsignal_bridge_library_age_days ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("answer = %d %s, want %q in it", w.Code, body, want)
		}
	}
	for _, unknown := range []string{"suspended", "outbox"} {
		if strings.Contains(body, unknown) {
			t.Errorf("answer = %s, which tells of %s", body, unknown)
		}
	}
}

func TestLabelsAreEscaped(t *testing.T) {
	if got, want := escapeLabel("a\\b\"c\nd"), `a\\b\"c\nd`; got != want {
		t.Errorf("label = %s, want %s", got, want)
	}
}
