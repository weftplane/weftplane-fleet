package fleetctl

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsExposition(t *testing.T) {
	m := NewMetrics()
	out := m.Render()
	for _, want := range []string{
		"# TYPE fleet_rollout_wave_progress gauge",
		"# TYPE fleet_revision_lag gauge",
		"# TYPE fleet_preflight_denied_total counter",
		"fleet_preflight_denied_total 0",
		`fleet_aborts_total{cause="manual"} 0`,
		`fleet_aborts_total{cause="regression"} 0`,
		`fleet_placement_failed_total{reason="RenderBudgetExceeded"} 0`,
		`fleet_placement_failed_total{reason="ComposeFailed"} 0`,
		"# TYPE fleet_policy_enforced gauge",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics exposition missing %q:\n%s", want, out)
		}
	}

	rec := httptest.NewRecorder()
	m.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != metricsContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, metricsContentType)
	}
	bad := httptest.NewRecorder()
	m.ServeHTTP(bad, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if bad.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics = %d, want 405", bad.Code)
	}
}

func TestMetricsWaveProgressAndRevisionLag(t *testing.T) {
	rolling := map[string]any{"type": "rolling", "steps": []any{map[string]any{"targetPercent": 50}}}
	e := newTestEnv(t, fleetBody(1, nil, rolling, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	out := e.ctl.Metrics().Render()
	if !strings.Contains(out, `fleet_rollout_wave_progress{fleet="ai-agents/sample-fleet",wave="1",state="targeted"} 1`) {
		t.Fatalf("wave 1 targeted missing:\n%s", out)
	}
	if !strings.Contains(out, `fleet_rollout_wave_progress{fleet="ai-agents/sample-fleet",wave="1",state="ready"} 0`) {
		t.Fatalf("wave 1 ready should be 0 before acks:\n%s", out)
	}
	if !strings.Contains(out, `fleet_revision_lag{fleet="ai-agents/sample-fleet",cluster="alpha"} 1`) {
		t.Fatalf("alpha lag = 1 (rev 1 unacked) missing:\n%s", out)
	}
	if !strings.Contains(out, `fleet_revision_lag{fleet="ai-agents/sample-fleet",cluster="beta"} 0`) {
		t.Fatalf("beta lag = 0 missing:\n%s", out)
	}

	report := readyReport(1, cond("Ready", "True"), cond("Verified", "True"))
	if err := e.ctl.Sink("alpha", report); err != nil {
		t.Fatal(err)
	}
	if out = e.ctl.Metrics().Render(); !strings.Contains(out, `fleet_revision_lag{fleet="ai-agents/sample-fleet",cluster="alpha"} 0`) {
		t.Fatalf("alpha lag after ack should be 0:\n%s", out)
	}
	// Second sustained-Ready report advances the pointer to wave 2 and ships beta.
	if err := e.ctl.Sink("alpha", report); err != nil {
		t.Fatal(err)
	}
	out = e.ctl.Metrics().Render()
	if !strings.Contains(out, `fleet_rollout_wave_progress{fleet="ai-agents/sample-fleet",wave="2",state="targeted"} 1`) {
		t.Fatalf("wave 2 targeted missing after advance:\n%s", out)
	}
	if !strings.Contains(out, `fleet_revision_lag{fleet="ai-agents/sample-fleet",cluster="beta"} 1`) {
		t.Fatalf("beta lag = 1 missing after wave 2 ship:\n%s", out)
	}

	beta := readyReport(1, cond("Ready", "True"), cond("Verified", "True"))
	if err := e.ctl.Sink("beta", beta); err != nil {
		t.Fatal(err)
	}
	if err := e.ctl.Sink("beta", beta); err != nil {
		t.Fatal(err)
	}
	out = e.ctl.Metrics().Render()
	if !strings.Contains(out, `fleet_rollout_wave_progress{fleet="ai-agents/sample-fleet",wave="2",state="ready"} 1`) {
		t.Fatalf("final wave ready missing after completion:\n%s", out)
	}
	if !strings.Contains(out, `fleet_revision_lag{fleet="ai-agents/sample-fleet",cluster="beta"} 0`) {
		t.Fatalf("beta lag after ack should be 0:\n%s", out)
	}
}

type preflightFunc func(cluster string, revision uint64) (string, error)

func (f preflightFunc) Allow(_ context.Context, cluster string, rev uint64, _ []byte, _ string) (string, error) {
	return f(cluster, rev)
}

func TestMetricsPreflightDeniedCountsEpisodes(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	e.ctl.opts.Preflight = preflightFunc(func(string, uint64) (string, error) {
		return "", errors.New("policy says no")
	})
	for i := 0; i < 3; i++ {
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
	}
	if out := e.ctl.Metrics().Render(); !strings.Contains(out, "fleet_preflight_denied_total 2\n") {
		t.Fatalf("denied episodes = want 2 (one per cluster, retries deduped):\n%s", out)
	}
	// A changed reason re-arms the episode count for that cluster.
	e.ctl.opts.Preflight = preflightFunc(func(string, uint64) (string, error) {
		return "", errors.New("different policy reason")
	})
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if out := e.ctl.Metrics().Render(); !strings.Contains(out, "fleet_preflight_denied_total 4\n") {
		t.Fatalf("changed reason should count again (2->4):\n%s", out)
	}
}

func TestMetricsPlacementFailedRenderBudget(t *testing.T) {
	pad := make([]byte, 2<<20)
	if _, err := rand.Read(pad); err != nil {
		t.Fatal(err)
	}
	overrides := []any{map[string]any{
		"clusterName": "alpha",
		"values":      map[string]any{"pad": map[string]any{"value": base64.StdEncoding.EncodeToString(pad)}},
	}}
	e := newTestEnv(t, fleetBody(1, nil, nil, overrides, nil))
	err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet")
	if err == nil {
		t.Fatal("oversized composition must fail")
	}
	out := e.ctl.Metrics().Render()
	if !strings.Contains(out, `fleet_placement_failed_total{reason="RenderBudgetExceeded"} 1`) {
		t.Fatalf("RenderBudgetExceeded placement failure missing:\n%s", out)
	}
	_, _, notes := e.snapshot()
	found := false
	for _, n := range notes {
		if strings.Contains(n, "RenderBudgetExceeded") {
			found = true
		}
	}
	if !found {
		t.Fatalf("placement failure not evented: %v", notes)
	}
}

func TestMetricsPolicyEnforcedGauge(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if out := e.ctl.Metrics().Render(); strings.Contains(out, "fleet_policy_enforced{") {
		t.Fatalf("policy gauge emitted without a probe report:\n%s", out)
	}
	if err := e.ctl.Sink("alpha", readyReport(1, cond(CondPolicyEnforced, "True"))); err != nil {
		t.Fatal(err)
	}
	out := e.ctl.Metrics().Render()
	if !strings.Contains(out, `fleet_policy_enforced{fleet="ai-agents/sample-fleet",cluster="alpha"} 1`) {
		t.Fatalf("policy enforced gauge = 1 missing:\n%s", out)
	}
	if strings.Contains(out, `fleet_policy_enforced{fleet="ai-agents/sample-fleet",cluster="beta"}`) {
		t.Fatalf("policy gauge emitted for a cluster with no probe report:\n%s", out)
	}
	if err := e.ctl.Sink("alpha", readyReport(1, cond(CondPolicyEnforced, "False"))); err != nil {
		t.Fatal(err)
	}
	if out = e.ctl.Metrics().Render(); !strings.Contains(out, `fleet_policy_enforced{fleet="ai-agents/sample-fleet",cluster="alpha"} 0`) {
		t.Fatalf("policy enforced gauge = 0 missing:\n%s", out)
	}
}

func TestMetricsAbortCauses(t *testing.T) {
	ctx := context.Background()

	t.Run("manual", func(t *testing.T) {
		e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		e.setFleet(fleetBody(1, map[string]string{abortAnnot: "1"}, nil, nil, nil))
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		out := e.ctl.Metrics().Render()
		if !strings.Contains(out, `fleet_aborts_total{cause="manual"} 1`) {
			t.Fatalf("manual abort count missing:\n%s", out)
		}
		if !strings.Contains(out, `fleet_aborts_total{cause="regression"} 0`) {
			t.Fatalf("regression abort count should stay 0:\n%s", out)
		}
	})

	t.Run("regression", func(t *testing.T) {
		e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		if err := e.ctl.Sink("alpha", readyReport(1, cond("SyncFailed", "True"))); err != nil {
			t.Fatal(err)
		}
		out := e.ctl.Metrics().Render()
		if !strings.Contains(out, `fleet_aborts_total{cause="regression"} 1`) {
			t.Fatalf("regression abort count missing:\n%s", out)
		}
		if !strings.Contains(out, `fleet_aborts_total{cause="manual"} 0`) {
			t.Fatalf("manual abort count should stay 0:\n%s", out)
		}
	})
}
