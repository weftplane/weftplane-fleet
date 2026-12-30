package fleetctl

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/weftplane/weftplane-fleet/internal/placement"
)

// Abort causes exposed on fleet_aborts_total{cause}: manual is the
// fleet-abort annotation path, regression is the tracker's auto-abort.
const (
	AbortCauseManual     = "manual"
	AbortCauseRegression = "regression"
)

// placementFailedCompose is the fallback reason for compose failures other
// than the named render-budget overflow.
const placementFailedCompose = "ComposeFailed"

const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

// Metrics is the fleet controller's Prometheus text-format surface (§9.3).
// It lives on the ops listener: /metrics is scrapeable without the sa/core
// pin, unlike the internal API.
type Metrics struct {
	mu              sync.Mutex
	preflightDenied uint64
	aborts          map[string]uint64
	placementFailed map[string]uint64
	fleets          map[string]fleetMetric
}

type fleetMetric struct {
	wave     int
	ready    int
	targeted int
	lags     map[string]uint64
	policy   map[string]int
}

func NewMetrics() *Metrics {
	return &Metrics{
		aborts: map[string]uint64{
			AbortCauseManual:     0,
			AbortCauseRegression: 0,
		},
		placementFailed: map[string]uint64{
			placement.FailureRenderBudgetExceeded: 0,
			placementFailedCompose:                0,
		},
		fleets: map[string]fleetMetric{},
	}
}

// PreflightDenied counts one distinct denial block (per cluster, a changed
// reason re-arms): retries of the same block do not inflate the counter.
func (m *Metrics) PreflightDenied() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.preflightDenied++
}

func (m *Metrics) Abort(cause string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.aborts[cause]++
}

func (m *Metrics) PlacementFailed(reason string) {
	if reason == "" {
		reason = placementFailedCompose
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.placementFailed[reason]++
}

// ObserveFleet replaces the fleet's gauges (wave progress, per-cluster lag and
// defense-probe policy enforcement presence).
func (m *Metrics) ObserveFleet(fleet string, wave, ready, targeted int, lags map[string]uint64, policy map[string]int) {
	cp := make(map[string]uint64, len(lags))
	for k, v := range lags {
		cp[k] = v
	}
	pc := make(map[string]int, len(policy))
	for k, v := range policy {
		pc[k] = v
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fleets[fleet] = fleetMetric{wave: wave, ready: ready, targeted: targeted, lags: cp, policy: pc}
}

func (m *Metrics) RemoveFleet(fleet string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.fleets, fleet)
}

// ServeHTTP exposes the registry in Prometheus text exposition format.
func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", metricsContentType)
	_, _ = w.Write([]byte(m.Render()))
}

// Render builds the full textual exposition deterministically.
func (m *Metrics) Render() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder

	writeHeader(&b, "fleet_rollout_wave_progress", "gauge",
		"Clusters Ready (state=ready) and targeted (state=targeted) in the fleet's current rollout wave.")
	fleets := sortedKeys(m.fleets)
	for _, fleet := range fleets {
		fm := m.fleets[fleet]
		fmt.Fprintf(&b, "fleet_rollout_wave_progress{fleet=%s,wave=%s,state=\"ready\"} %d\n", promQuote(fleet), promQuote(strconv.Itoa(fm.wave)), fm.ready)
		fmt.Fprintf(&b, "fleet_rollout_wave_progress{fleet=%s,wave=%s,state=\"targeted\"} %d\n", promQuote(fleet), promQuote(strconv.Itoa(fm.wave)), fm.targeted)
	}

	writeHeader(&b, "fleet_revision_lag", "gauge",
		"Hub-assigned (shipped) revision minus the cluster's last acked revision.")
	for _, fleet := range fleets {
		fm := m.fleets[fleet]
		for _, cluster := range sortedKeys(fm.lags) {
			fmt.Fprintf(&b, "fleet_revision_lag{fleet=%s,cluster=%s} %d\n", promQuote(fleet), promQuote(cluster), fm.lags[cluster])
		}
	}

	writeHeader(&b, "fleet_policy_enforced", "gauge",
		"Per-cluster policy enforcement presence from the defense probe (1 = PolicyEnforced True, 0 = False/Unknown; absent when the probe is disabled).")
	for _, fleet := range fleets {
		fm := m.fleets[fleet]
		for _, cluster := range sortedKeys(fm.policy) {
			fmt.Fprintf(&b, "fleet_policy_enforced{fleet=%s,cluster=%s} %d\n", promQuote(fleet), promQuote(cluster), fm.policy[cluster])
		}
	}

	writeHeader(&b, "fleet_preflight_denied_total", "counter",
		"Pre-flight denial episodes on new-payload shipments (a changed block reason re-arms).")
	fmt.Fprintf(&b, "fleet_preflight_denied_total %d\n", m.preflightDenied)

	writeHeader(&b, "fleet_aborts_total", "counter",
		"Rollout aborts by cause (manual or regression).")
	for _, cause := range sortedKeys(m.aborts) {
		fmt.Fprintf(&b, "fleet_aborts_total{cause=%s} %d\n", promQuote(cause), m.aborts[cause])
	}

	writeHeader(&b, "fleet_placement_failed_total", "counter",
		"Placement/composition failures by reason.")
	for _, reason := range sortedKeys(m.placementFailed) {
		fmt.Fprintf(&b, "fleet_placement_failed_total{reason=%s} %d\n", promQuote(reason), m.placementFailed[reason])
	}
	return b.String()
}

func writeHeader(b *strings.Builder, name, typ, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

var promLabelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// promQuote renders a Prometheus label value; only backslash, double quote
// and newline are escapable in the text format.
func promQuote(s string) string {
	return `"` + promLabelEscaper.Replace(s) + `"`
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
