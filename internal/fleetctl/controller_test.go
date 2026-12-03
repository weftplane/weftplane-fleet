package fleetctl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/placement"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

const (
	testNS     = "ai-agents"
	revAnnot   = "agents.weftplane.io/fleet-revision"
	abortAnnot = "agents.weftplane.io/fleet-abort"
)

var (
	digestA = "sha256:" + strings.Repeat("a", 64)
	digestB = "sha256:" + strings.Repeat("b", 64)
	digestC = "sha256:" + strings.Repeat("c", 64)
)

// preflightStub counts Allow calls; atomic — the Run loop calls from its
// goroutine.
type preflightStub struct{ calls atomic.Int64 }

func (p *preflightStub) Allow(context.Context, string, uint64, []byte, string) (string, error) {
	p.calls.Add(1)
	return "decision-stub", nil
}

type testEnv struct {
	ts  *httptest.Server
	reg *placement.Registry
	ctl *Controller
	pf  *preflightStub

	watchEnd chan struct{}

	mu           sync.Mutex
	curFleet     map[string]any // the served fleet object; status writes persist into it
	release      string
	fleetGone    bool
	statuses     []agentfleet.AgentFleetStatus
	statusWrites int
	eventNotes   []string
}

func (e *testEnv) setFleetGone(gone bool) { e.mu.Lock(); e.fleetGone = gone; e.mu.Unlock() }

func (e *testEnv) setFleet(s string) {
	e.mu.Lock()
	var m map[string]any
	_ = json.Unmarshal([]byte(s), &m)
	e.curFleet = m
	e.mu.Unlock()
}

func (e *testEnv) setRelease(s string) { e.mu.Lock(); e.release = s; e.mu.Unlock() }

func (e *testEnv) fleetJSON() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, _ := json.Marshal(e.curFleet)
	return string(b)
}

func (e *testEnv) releaseJSON() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.release
}

func (e *testEnv) snapshot() (n int, sts []agentfleet.AgentFleetStatus, notes []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statusWrites, e.statuses, e.eventNotes
}

func fleetBody(gen int64, annotations map[string]string, strategy map[string]any, overrides []any, status map[string]any) string {
	meta := map[string]any{"name": "sample-fleet", "namespace": testNS, "uid": "u-1", "resourceVersion": "7", "generation": gen}
	if annotations != nil {
		meta["annotations"] = annotations
	}
	pl := map[string]any{"clusterSelector": map[string]any{"matchLabels": map[string]any{"pool": "west"}}}
	if strategy != nil {
		pl["strategy"] = strategy
	}
	if overrides != nil {
		pl["overrides"] = overrides
	}
	body := map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentFleet",
		"metadata":   meta,
		"spec":       map[string]any{"releaseRef": map[string]any{"name": "sample-release"}, "placement": pl},
	}
	if status != nil {
		body["status"] = status
	}
	b, _ := json.Marshal(body)
	return string(b)
}

func releaseBody(digest string) string {
	b, _ := json.Marshal(map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentRelease",
		"metadata":   map[string]any{"name": "sample-release", "namespace": testNS},
		"spec": map[string]any{
			"artifact":      map[string]any{"digest": digest},
			"definitionRef": map[string]any{"name": "sample-def"},
			"runtime":       map[string]any{"adapter": "kagent"},
			"values":        map[string]any{"image": map[string]any{"value": "ghcr.io/example/agent:1"}},
		},
	})
	return string(b)
}

var defBody = func() string {
	b, _ := json.Marshal(map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentDefinition",
		"metadata":   map[string]any{"name": "sample-def", "namespace": testNS},
		"spec":       map[string]any{},
	})
	return string(b)
}()

func newTestEnv(t *testing.T, fleet string, resync ...time.Duration) *testEnv {
	t.Helper()
	rs := time.Duration(0)
	if len(resync) > 0 {
		rs = resync[0]
	}
	e := &testEnv{pf: &preflightStub{}, watchEnd: make(chan struct{}), release: releaseBody(digestA)}
	e.setFleet(fleet)
	mux := http.NewServeMux()
	base := "/apis/agents.weftplane.io/v1alpha1/namespaces/" + testNS

	writeJSON := func(w http.ResponseWriter, s string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, s)
	}

	mux.HandleFunc(base+"/agentfleets/sample-fleet", func(w http.ResponseWriter, _ *http.Request) {
		e.mu.Lock()
		gone := e.fleetGone
		e.mu.Unlock()
		if gone {
			w.WriteHeader(404)
			return
		}
		writeJSON(w, e.fleetJSON())
	})
	mux.HandleFunc(base+"/agentfleets/sample-fleet/status", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var f agentfleet.AgentFleet
		_ = json.Unmarshal(b, &f)
		e.mu.Lock()
		e.statusWrites++
		e.statuses = append(e.statuses, f.Status)
		// Persist like an apiserver: the subresource write lands on the object.
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		if st, ok := m["status"]; ok {
			e.curFleet["status"] = st
		}
		e.mu.Unlock()
		writeJSON(w, string(b))
	})
	mux.HandleFunc(base+"/agentfleets", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, "{\"type\":\"ADDED\",\"object\":%s}\n", e.fleetJSON())
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-e.watchEnd:
			}
			return
		}
		writeJSON(w, fmt.Sprintf(`{"apiVersion":"agents.weftplane.io/v1alpha1","kind":"AgentFleetList","metadata":{"resourceVersion":"1"},"items":[%s]}`, e.fleetJSON()))
	})
	mux.HandleFunc(base+"/agentreleases/sample-release", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, e.releaseJSON())
	})
	mux.HandleFunc(base+"/agentdefinitions/sample-def", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, defBody)
	})
	mux.HandleFunc("/apis/events.k8s.io/v1/namespaces/"+testNS+"/events", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		md, _ := m["metadata"].(map[string]any)
		if md == nil || md["generateName"] == "" {
			// Mirror the apiserver: a create on a collection without name
			// identity is a 422, never a silent no-op.
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","code":422,"message":"events.events.k8s.io \"\" is invalid: metadata.name: Required value: name or generateName is required"}`))
			return
		}
		e.mu.Lock()
		e.eventNotes = append(e.eventNotes, fmt.Sprint(m["note"]))
		e.mu.Unlock()
		w.WriteHeader(201)
	})

	e.ts = httptest.NewServer(mux)
	t.Cleanup(e.ts.Close)
	cfg := &rest.Config{Host: e.ts.URL}

	cs, err := agentfleet.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewReleaseReader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	eventer, err := NewEventer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.reg = placement.NewRegistry()
	e.reg.Resync([]placement.Entry{
		{Name: "alpha", Labels: map[string]string{"pool": "west"}, Status: placement.StatusConnected},
		{Name: "beta", Labels: map[string]string{"pool": "west"}, Status: placement.StatusConnected},
		{Name: "gamma", Labels: map[string]string{"pool": "east"}, Status: placement.StatusConnected},
	})
	e.ctl = New(Options{
		Fleets:    cs,
		Namespace: testNS,
		Registry:  e.reg,
		Reader:    reader,
		Preflight: e.pf,
		Events:    eventer,
		Resync:    rs,
	})
	return e
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func readyReport(rev uint64, conds ...*controlstreamv1.ConditionSnapshot) *controlstreamv1.StatusReport {
	return &controlstreamv1.StatusReport{AppliedFleetRevision: rev, AgentVersion: "test", Conditions: conds}
}

func cond(typ, status string) *controlstreamv1.ConditionSnapshot {
	return &controlstreamv1.ConditionSnapshot{Type: typ, Status: status}
}

func TestReconcileShipsComposedPayload(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil,
		[]any{map[string]any{"clusterName": "alpha", "values": map[string]any{"logLevel": map[string]any{"value": "debug"}}}}, nil))
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 2 {
		t.Fatalf("preflight calls = %d, want 2 (alpha+beta)", got)
	}
	rev, manifest, digestSet, sigRef, err := e.ctl.Store().Current("alpha")
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 || digestSet == "" || sigRef != "" {
		t.Fatalf("alpha current = rev %d digestSet %q sigRef %q", rev, digestSet, sigRef)
	}
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(set) != 2 {
		t.Fatalf("set size = %d, want 2 (release+definition)", len(set))
	}
	var sawRelease bool
	for _, cr := range set {
		g, k := cr.GVK()
		if ann := cr["metadata"].(map[string]any)["annotations"].(map[string]any)[revAnnot]; ann != "1" {
			t.Fatalf("%s/%s stamp = %v, want 1", g, k, ann)
		}
		if g == "agents.weftplane.io" && k == "AgentRelease" {
			sawRelease = true
			spec := cr["spec"].(map[string]any)
			vals := spec["values"].(map[string]any)
			if vals["image"].(map[string]any)["value"] != "ghcr.io/example/agent:1" {
				t.Fatalf("image values not passed through: %v", vals)
			}
			if vals["logLevel"].(map[string]any)["value"] != "debug" {
				t.Fatalf("override not merged: %v", vals)
			}
			if spec["artifact"].(map[string]any)["digest"] != digestA {
				t.Fatalf("pinned digest lost: %v", spec["artifact"])
			}
		}
	}
	if !sawRelease {
		t.Fatal("AgentRelease missing from composed set")
	}
	if _, _, _, _, err := e.ctl.Store().Current("gamma"); err == nil {
		t.Fatal("gamma has no matching selector but got desired state")
	}
	n, sts, _ := e.snapshot()
	if n != 1 {
		t.Fatalf("status writes = %d, want 1", n)
	}
	st := sts[0]
	if st.ObservedGeneration != 1 || len(st.PerCluster) != 2 {
		t.Fatalf("status = %+v", st)
	}
	if st.PerCluster[0].Cluster != "alpha" || st.PerCluster[0].Revision != 1 {
		t.Fatalf("alpha perCluster = %+v", st.PerCluster[0])
	}
	if st.PerCluster[1].Cluster != "beta" || st.PerCluster[1].Revision != 1 {
		t.Fatalf("beta perCluster = %+v", st.PerCluster[1])
	}
	if st.Conditions[0].Type != CondPlaced || st.Conditions[0].Status != "False" || st.Conditions[0].Reason != "PendingAck" {
		t.Fatalf("Placed condition = %+v", st.Conditions[0])
	}
}

func TestReconcileSkipsUnchangedStatusAndReship(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 2 {
		t.Fatalf("preflight calls = %d, want 2 (no re-ship)", got)
	}
	n, _, _ := e.snapshot()
	if n != 1 {
		t.Fatalf("status writes = %d, want 1 (second skipped as unchanged)", n)
	}
}

func TestSourceDigestChangeReships(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 4 {
		t.Fatalf("preflight calls = %d, want 4 (re-ship after digest change)", got)
	}
	rev, manifest, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 2 {
		t.Fatalf("alpha rev = %d err %v, want 2", rev, err)
	}
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, cr := range set {
		if g, k := cr.GVK(); g == "agents.weftplane.io" && k == "AgentRelease" {
			if got := cr["spec"].(map[string]any)["artifact"].(map[string]any)["digest"]; got != digestB {
				t.Fatalf("re-shipped digest = %v, want %s", got, digestB)
			}
		}
	}
}

func TestSinkAdvancesWave(t *testing.T) {
	rolling := map[string]any{"type": "rolling", "steps": []any{map[string]any{"targetPercent": 50}}}
	e := newTestEnv(t, fleetBody(1, nil, rolling, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 1 {
		t.Fatalf("preflight calls after wave0 = %d, want 1", got)
	}
	report := readyReport(1, cond("Ready", "True"), cond("Verified", "True"))
	if err := e.ctl.Sink("alpha", report); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := e.ctl.Store().Current("beta"); err == nil {
		t.Fatal("beta shipped before the gate")
	}
	if err := e.ctl.Sink("alpha", report); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("beta")
	if err != nil || rev != 1 {
		t.Fatalf("beta rev = %d err %v, want 1 after sustained-Ready advance", rev, err)
	}
	_, sts, _ := e.snapshot()
	last := sts[len(sts)-1]
	if last.PerCluster[1].Revision != 1 {
		t.Fatalf("beta perCluster = %+v", last.PerCluster[1])
	}
}

func TestSinkRevisionMismatchNeitherAdvancesNorAborts(t *testing.T) {
	rolling := map[string]any{"type": "rolling", "steps": []any{map[string]any{"targetPercent": 50}}}
	e := newTestEnv(t, fleetBody(1, nil, rolling, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	// Reports for the wrong revision are FAIL-CLOSED not-Ready but must not
	// false-abort: the tracker drops them as stale.
	stale := readyReport(0, cond("Ready", "True"), cond("Verified", "True"))
	for i := 0; i < 3; i++ {
		if err := e.ctl.Sink("alpha", stale); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, _, err := e.ctl.Store().Current("beta"); err == nil {
		t.Fatal("beta shipped on revision-mismatched reports")
	}
	_, sts, _ := e.snapshot()
	last := sts[len(sts)-1]
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			t.Fatal("rollout aborted on stale reports")
		}
	}
}

func TestSinkAutoAbortReverts(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 2 {
		t.Fatalf("pre-abort alpha rev = %d err %v, want 2", rev, err)
	}
	if err := e.ctl.Sink("alpha", readyReport(2, cond("SyncFailed", "True"))); err != nil {
		t.Fatal(err)
	}
	rev, manifest, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 3 {
		t.Fatalf("post-abort alpha rev = %d err %v, want 3 (revert as new revision)", rev, err)
	}
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, cr := range set {
		if g, k := cr.GVK(); g == "agents.weftplane.io" && k == "AgentRelease" {
			if got := cr["spec"].(map[string]any)["artifact"].(map[string]any)["digest"]; got != digestA {
				t.Fatalf("reverted digest = %v, want the pre-change %s", got, digestA)
			}
		}
	}
	_, _, notes := e.snapshot()
	if len(notes) == 0 || !strings.Contains(notes[0], "generation 1") {
		t.Fatalf("abort event notes = %v, want generation 1 in the note", notes)
	}
	// Halted: further reports change nothing.
	if err := e.ctl.Sink("alpha", readyReport(3, cond("Ready", "True"), cond("Verified", "True"))); err != nil {
		t.Fatal(err)
	}
	rev2, _, _, _, _ := e.ctl.Store().Current("alpha")
	if rev2 != 3 {
		t.Fatalf("halted rollout shipped again: rev %d", rev2)
	}
}

// Sink-level: a post-apply report with NO Ready
// snapshots (operators reconcile async) must gate — not abort — the rollout.
// The violation-fed path rides the same Sink→Observe entry, so a
// violation-only report is equally non-aborting; an explicit True→False on
// the current revision still aborts end-to-end.
func TestSinkAbsentConditionsDoNotAbort(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 2 {
		t.Fatalf("pre-gate alpha rev = %d err %v, want 2", rev, err)
	}
	// Post-apply shape: applied revision + Verified attestation, no Ready
	// snapshots (nothing reconciled yet).
	if err := e.ctl.Sink("alpha", readyReport(2, cond("Verified", "True"))); err != nil {
		t.Fatal(err)
	}
	// Violation-only report: same gate entry, same non-abort.
	viol := readyReport(2, cond("Violation", "True"))
	if err := e.ctl.Sink("alpha", viol); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 2 {
		t.Fatalf("absent/violation reports aborted the rollout: rev %d", rev)
	}
	// The gate is live, not dead: Ready True then an explicit False on the
	// current revision still auto-aborts (revert revision 3).
	if err := e.ctl.Sink("alpha", readyReport(2, cond("Ready", "True"))); err != nil {
		t.Fatal(err)
	}
	if err := e.ctl.Sink("alpha", readyReport(2, cond("Ready", "False"))); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 3 {
		t.Fatalf("explicit True→False on the current revision did not abort: rev %d", rev)
	}
}

func TestAbortAnnotationHaltsAndCarriesToNextGeneration(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setFleet(fleetBody(1, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 1 {
		t.Fatalf("alpha rev = %d err %v, want 1 (abort without rollback does not revert)", rev, err)
	}
	_, sts, notes := e.snapshot()
	last := sts[len(sts)-1]
	var aborted *string
	for i := range last.Conditions {
		if last.Conditions[i].Type == CondRolloutAborted {
			s := string(last.Conditions[i].Status)
			aborted = &s
		}
	}
	if aborted == nil || *aborted != "True" {
		t.Fatalf("RolloutAborted = %v, want True", aborted)
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "generation 1") {
		t.Fatalf("abort event notes = %v", notes)
	}

	// Generation 2: the stale annotation must not re-fire, and the rollout
	// resumes with carried counters (alpha rev 2, beta rev 2).
	e.setFleet(fleetBody(2, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, _ = e.ctl.Store().Current("alpha")
	if rev != 2 {
		t.Fatalf("gen-2 alpha rev = %d, want 2", rev)
	}
	_, sts, _ = e.snapshot()
	last = sts[len(sts)-1]
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			t.Fatal("stale abort annotation re-fired on generation 2")
		}
	}
}

func TestRestoreCarryoverFromStatus(t *testing.T) {
	status := map[string]any{
		"observedGeneration": 1,
		"perCluster":         []any{map[string]any{"cluster": "alpha", "revision": 5}},
	}
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, status))
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 6 {
		t.Fatalf("alpha rev = %d err %v, want 6 (restored 5 + 1)", rev, err)
	}
	_, sts, _ := e.snapshot()
	last := sts[len(sts)-1]
	if last.PerCluster[0].Revision != 6 {
		t.Fatalf("alpha perCluster = %+v, want 6", last.PerCluster[0])
	}
}

func TestMapReportFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		rev     uint64
		shipped uint64
		conds   []*controlstreamv1.ConditionSnapshot
		ready   bool
		applied bool
	}{
		{"match+ready", 1, 1, []*controlstreamv1.ConditionSnapshot{cond("Ready", "True")}, true, true},
		{"mismatch is not ready", 0, 1, []*controlstreamv1.ConditionSnapshot{cond("Ready", "True")}, false, false},
		{"explicit false", 1, 1, []*controlstreamv1.ConditionSnapshot{cond("Ready", "False")}, false, true},
		{"absent ready", 1, 1, nil, false, true},
		{"unknown condition type only", 1, 1, []*controlstreamv1.ConditionSnapshot{cond("Something", "True")}, false, true},
		{"one false among true", 1, 1, []*controlstreamv1.ConditionSnapshot{cond("Ready", "True"), cond("Ready", "False")}, false, true},
		{"nothing shipped", 0, 0, []*controlstreamv1.ConditionSnapshot{cond("Ready", "True")}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := MapReport(readyReport(tc.rev, tc.conds...), tc.shipped)
			if o.Ready != tc.ready || o.Applied != tc.applied {
				t.Fatalf("ready=%v applied=%v, want ready=%v applied=%v", o.Ready, o.Applied, tc.ready, tc.applied)
			}
		})
	}
	o := MapReport(readyReport(1, cond("SyncFailed", "True")), 1)
	if !o.SyncFailed {
		t.Fatal("SyncFailed not mapped")
	}
	o = MapReport(readyReport(1, cond("Verified", "True")), 1)
	if !o.Verified {
		t.Fatal("Verified not mapped")
	}
}

func TestParseAbort(t *testing.T) {
	cases := []struct {
		in       string
		gen      int64
		rollback bool
		ok       bool
	}{
		{"", 0, false, false},
		{"3", 3, false, true},
		{"3:rollback", 3, true, true},
		{"abc", 0, false, false},
		{"-1", 0, false, false},
		{"0", 0, false, true},
	}
	for _, tc := range cases {
		gen, rb, ok := parseAbort(tc.in)
		if ok != tc.ok || gen != tc.gen || rb != tc.rollback {
			t.Fatalf("parseAbort(%q) = %d,%v,%v want %d,%v,%v", tc.in, gen, rb, ok, tc.gen, tc.rollback, tc.ok)
		}
	}
}

func TestPreflightBlockedSurfacesCleanReason(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	e.ctl.opts.Preflight = nil // DenyAll default (D-fleet-04 fail closed)
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 0 {
		t.Fatalf("preflight calls = %d, want 0 (DenyAll)", got)
	}
	_, sts, notes := e.snapshot()
	if len(sts) == 0 {
		t.Fatal("no status written")
	}
	last := sts[len(sts)-1]
	var placedCond *metav1.Condition
	for i := range last.Conditions {
		if last.Conditions[i].Type == CondPlaced {
			placedCond = &last.Conditions[i]
		}
		if !reasonShape.MatchString(last.Conditions[i].Reason) {
			t.Fatalf("condition reason %q violates the CRD pattern", last.Conditions[i].Reason)
		}
	}
	if placedCond == nil || placedCond.Reason != ReasonPreflightBlocked || !strings.Contains(placedCond.Message, "D-fleet-04") {
		t.Fatalf("Placed = %+v, want Reason PreflightBlocked with D-fleet-04 detail in Message", placedCond)
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "D-fleet-04") {
		t.Fatalf("preflight block not evented: %v", notes)
	}
}

func TestDigestChangeAfterAbortStartsFreshRollout(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if err := e.ctl.Sink("alpha", readyReport(2, cond("SyncFailed", "True"))); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, _ := e.ctl.Store().Current("alpha")
	if rev != 3 {
		t.Fatalf("post-abort rev = %d, want 3", rev)
	}
	// The new desired state is a fresh rollout: it ships and clears the
	// abort state (no shipping while the status says Aborted).
	e.setRelease(releaseBody(digestC))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 6 {
		t.Fatalf("preflight calls = %d, want 6 (fresh rollout shipped)", got)
	}
	rev, _, _, _, _ = e.ctl.Store().Current("alpha")
	if rev != 4 {
		t.Fatalf("fresh-rollout rev = %d, want 4 (counters carried)", rev)
	}
	_, sts, _ := e.snapshot()
	last := sts[len(sts)-1]
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			t.Fatal("RolloutAborted still True after the fresh rollout")
		}
	}
}

func TestAbortBeforeFirstShipHonored(t *testing.T) {
	// The abort races the first ship: wave0 is attempted under DenyAll
	// (nothing publishes, shipped stays empty), then the annotation arrives.
	// The next reconcile must HONOR the halt — the len(shipped)==0 path
	// never clears it and never ships into it.
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	e.ctl.opts.Preflight = nil // DenyAll (D-fleet-04): the blocked first ship
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := e.ctl.Store().Current("alpha"); err == nil {
		t.Fatal("DenyAll ship published")
	}
	e.setFleet(fleetBody(1, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	_, sts, notes := e.snapshot()
	last := sts[len(sts)-1]
	var aborted bool
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			aborted = true
		}
	}
	if !aborted {
		t.Fatal("RolloutAborted not True after a pre-ship abort")
	}
	var abortNote bool
	for _, n := range notes {
		if strings.Contains(n, "manual abort generation 1") {
			abortNote = true
		}
	}
	if !abortNote {
		t.Fatalf("abort event notes = %v", notes)
	}

	// Preflight now allows: the halt must still hold — no wave0 publication.
	allow := &preflightStub{}
	e.ctl.opts.Preflight = allow
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := allow.calls.Load(); got != 0 {
		t.Fatalf("preflight calls = %d, want 0 (halt must block the first ship)", got)
	}
	if _, _, _, _, err := e.ctl.Store().Current("alpha"); err == nil {
		t.Fatal("wave0 shipped despite a pre-ship abort")
	}

	// A digest change with nothing shipped is still the first-ship path: the
	// halt is sticky until a generation bump (the only escape).
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := allow.calls.Load(); got != 0 {
		t.Fatalf("preflight calls = %d, want 0 (digest change must not clear a pre-ship halt)", got)
	}

	// Generation 2: a fresh tracker — the rollout ships with carried counters.
	e.setFleet(fleetBody(2, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 1 {
		t.Fatalf("gen-2 alpha rev = %d err %v, want 1", rev, err)
	}
}

func TestAbortAnnotationHonoredOnFreshRun(t *testing.T) {
	// Restart/failover shape: the annotation is already on the object when
	// the controller first creates the run. There is no prior run for
	// Reconcile's abort pass, so ensureRun must honor the halt before the
	// first ship — the fresh run must not ship wave0 into an annotated abort.
	e := newTestEnv(t, fleetBody(1, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 0 {
		t.Fatalf("preflight calls = %d, want 0 (fresh run must not ship into an annotated abort)", got)
	}
	if _, _, _, _, err := e.ctl.Store().Current("alpha"); err == nil {
		t.Fatal("wave0 shipped into an annotated abort")
	}
	_, sts, notes := e.snapshot()
	last := sts[len(sts)-1]
	var aborted bool
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			aborted = true
		}
	}
	if !aborted {
		t.Fatal("RolloutAborted not True on the fresh run")
	}
	var abortNote bool
	for _, n := range notes {
		if strings.Contains(n, "manual abort generation 1") {
			abortNote = true
		}
	}
	if !abortNote {
		t.Fatalf("abort event notes = %v", notes)
	}

	// Generation bump: the escape — the fresh rollout ships.
	e.setFleet(fleetBody(2, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 1 {
		t.Fatalf("gen-2 alpha rev = %d err %v, want 1", rev, err)
	}
}

// A :rollback abort on a run that shipped nothing must never republish.
// Tracker.Restore seeds counters only — shipped history stays empty — so
// Abort's affected set (built from Current, which requires shipped
// history) is empty and the revert loop has no clusters to iterate. This
// pin holds that boundary: if Restore ever starts fabricating shipped
// history or affected is broadened to counters, the halt would turn into
// a republish of the current payload under a burned revision.
func TestRollbackRevertSkipsUnshippedClusters(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 2 {
		t.Fatalf("preflight calls = %d, want 2 (gen-1 wave0)", got)
	}

	// Generation 2 with a rollback abort for the NEW generation: the fresh
	// run has restored counters but no shipped history, so Abort's affected
	// set is empty — revert never runs — and the halt and event stand.
	e.setFleet(fleetBody(2, map[string]string{abortAnnot: "2:rollback"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 2 {
		t.Fatalf("preflight calls = %d, want 2 (halted fresh run must not ship)", got)
	}
	for _, cluster := range []string{"alpha", "beta"} {
		rev, _, _, _, err := e.ctl.Store().Current(cluster)
		if err != nil || rev != 1 {
			t.Fatalf("%s rev = %d err %v, want 1 (no revert republish)", cluster, rev, err)
		}
	}
	_, sts, notes := e.snapshot()
	last := sts[len(sts)-1]
	var aborted bool
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			aborted = true
		}
	}
	if !aborted {
		t.Fatal("RolloutAborted not True after the gen-2 rollback abort")
	}
	var abortNote bool
	for _, n := range notes {
		if strings.Contains(n, "manual abort generation 2") {
			abortNote = true
		}
	}
	if !abortNote {
		t.Fatalf("abort event notes = %v", notes)
	}

	// The escape stays live: with nothing shipped, a digest change is still
	// the sticky first-ship path — only the generation bump ships.
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 2 {
		t.Fatalf("preflight calls = %d, want 2 (digest change must not clear a pre-ship halt)", got)
	}
	// setFleet replaces the object, so the gen-3 body carries the status a
	// real apiserver would have kept: the gen-1 per-cluster counters.
	e.setFleet(fleetBody(3, map[string]string{abortAnnot: "2:rollback"}, nil, nil, map[string]any{
		"perCluster": []any{
			map[string]any{"cluster": "alpha", "revision": 1},
			map[string]any{"cluster": "beta", "revision": 1},
		},
	}))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, _ := e.ctl.Store().Current("alpha")
	if rev != 2 {
		t.Fatalf("gen-3 alpha rev = %d, want 2", rev)
	}
}

func TestStaleSyncFailedDoesNotAbort(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	// A report for the superseded revision is dropped by the tracker's
	// revision guard even with SyncFailed=True — no abort on stale input.
	if err := e.ctl.Sink("alpha", readyReport(1, cond("SyncFailed", "True"))); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, _ := e.ctl.Store().Current("alpha")
	if rev != 2 {
		t.Fatalf("alpha rev = %d, want 2 (stale report must not revert)", rev)
	}
	_, sts, _ := e.snapshot()
	last := sts[len(sts)-1]
	for _, c := range last.Conditions {
		if c.Type == CondRolloutAborted && c.Status == "True" {
			t.Fatal("stale SyncFailed report caused an abort")
		}
	}
}

func TestRunWatchLoopAndResyncPickup(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil), 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- e.ctl.Run(ctx) }()

	waitFor(t, 2*time.Second, "initial list ship", func() bool { return e.pf.calls.Load() >= 2 })

	e.setRelease(releaseBody(digestB))
	waitFor(t, 2*time.Second, "resync digest pickup", func() bool { return e.pf.calls.Load() >= 4 })

	// End the watch stream: the loop must re-list and keep reconciling.
	close(e.watchEnd)
	e.setRelease(releaseBody(digestC))
	waitFor(t, 2*time.Second, "post-close relist reship", func() bool { return e.pf.calls.Load() >= 6 })

	cancel()
	select {
	case err := <-runErr:
		if err != nil && err != context.Canceled {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit on cancel")
	}
}

func TestStartFreshRolloutCarriesRestoredCounters(t *testing.T) {
	rolling := map[string]any{"type": "rolling", "steps": []any{map[string]any{"targetPercent": 50}}}
	// beta arrives with a restored revision it has not shipped this run —
	// the fresh rollout after an abort must not re-consume it (revision monotonicity).
	e := newTestEnv(t, fleetBody(1, nil, rolling, nil,
		map[string]any{"perCluster": []any{map[string]any{"cluster": "beta", "revision": 1}}}))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 1 {
		t.Fatalf("alpha rev = %d, want 1 (wave 0 only)", rev)
	}
	// A second shipment gives the abort a prior payload to revert to.
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 2 {
		t.Fatalf("alpha rev = %d, want 2 (digest re-ship)", rev)
	}
	if err := e.ctl.Sink("alpha", readyReport(2, cond("SyncFailed", "True"))); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 3 {
		t.Fatalf("post-abort alpha rev = %d, want 3 (revert)", rev)
	}
	e.setRelease(releaseBody(digestC))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 4 {
		t.Fatalf("fresh-rollout alpha rev = %d, want 4", rev)
	}
	// Advance past wave 0: beta's Assign must resume from its restored 1.
	if err := e.ctl.Sink("alpha", readyReport(4, cond("Ready", "True"), cond("Verified", "True"))); err != nil {
		t.Fatal(err)
	}
	if err := e.ctl.Sink("alpha", readyReport(4, cond("Ready", "True"), cond("Verified", "True"))); err != nil {
		t.Fatal(err)
	}
	rev, _, _, _, err := e.ctl.Store().Current("beta")
	if err != nil || rev != 2 {
		t.Fatalf("beta rev = %d err %v, want 2 (restored counter carried, not reused)", rev, err)
	}
}

func TestNoteConditionsSanitizesAllFields(t *testing.T) {
	run := &fleetRun{conds: map[string][]metav1.Condition{}}
	long := strings.Repeat("A", 2000) // matches reasonShape but exceeds the 1024 bound
	longType := strings.Repeat("T", 400)
	report := &controlstreamv1.StatusReport{Conditions: []*controlstreamv1.ConditionSnapshot{
		{Type: "bad type!", Status: "True", Reason: "Ready", Message: "m"},
		{Type: longType, Status: "True", Reason: "R", Message: "m"},
		{Type: "Ready", Status: "MAYBE", Reason: "R", Message: "m"},
		{Type: "Ready", Status: "True", Reason: long, Message: "m"},
		{Type: "Ready", Status: "True", Reason: "not valid!", Message: "m"},
		{Type: "Ready", Status: "True", Reason: "Fine", Message: strings.Repeat("m", 40000)},
	}}
	run.noteConditions("alpha", report)
	cs := run.conds["alpha"]
	if len(cs) != 4 {
		t.Fatalf("conditions = %d, want 4 (invalid types dropped)", len(cs))
	}
	for _, c := range cs {
		if !typeShape.MatchString(c.Type) || len(c.Type) > maxConditionType {
			t.Errorf("condition type %q fails the CRD shape", c.Type)
		}
		switch c.Status {
		case "True", "False", "Unknown":
		default:
			t.Errorf("condition status %q outside the enum", c.Status)
		}
		if !reasonShape.MatchString(c.Reason) || len(c.Reason) > maxConditionReason {
			t.Errorf("condition reason %q fails the CRD shape", c.Reason)
		}
		if len(c.Message) > 4096 {
			t.Errorf("condition message length %d exceeds the bound", len(c.Message))
		}
	}
	var sawUnknown, sawLongReason, sawBadReason, sawBound bool
	for _, c := range cs {
		if c.Status == "Unknown" && strings.Contains(c.Message, "MAYBE") {
			sawUnknown = true
		}
		if c.Reason == "AgentReported" && strings.Contains(c.Message, long) {
			sawLongReason = true
		}
		if c.Reason == "AgentReported" && strings.Contains(c.Message, "not valid!") {
			sawBadReason = true
		}
		if c.Reason == "Fine" && len(c.Message) == 4096 && strings.HasSuffix(c.Message, "...") {
			sawBound = true
		}
	}
	if !sawUnknown || !sawLongReason || !sawBadReason || !sawBound {
		t.Fatalf("sanitize lost information: unknown=%v longReason=%v badReason=%v bound=%v", sawUnknown, sawLongReason, sawBadReason, sawBound)
	}
}

// The CRD sets no maxItems on perCluster.conditions — the hub caps the
// count so an unbounded agent report cannot 422-loop the status write. The
// truncation is loud: a synthesized condition names the dropped count.
// Literals are hard-coded on purpose: a cap test that survives a cap
// mutation is not a pin.
func TestNoteConditionsCapsCount(t *testing.T) {
	run := &fleetRun{conds: map[string][]metav1.Condition{}}
	var conds []*controlstreamv1.ConditionSnapshot
	for i := 0; i < 74; i++ {
		conds = append(conds, &controlstreamv1.ConditionSnapshot{
			Type: fmt.Sprintf("Ready%02d", i), Status: "True", Reason: "Fine", Message: "m",
		})
	}
	run.noteConditions("alpha", &controlstreamv1.StatusReport{Conditions: conds})
	cs := run.conds["alpha"]
	if len(cs) != 64 {
		t.Fatalf("conditions = %d, want 64", len(cs))
	}
	last := cs[63]
	if last.Type != "ConditionsTruncated" || last.Reason != "AgentConditionsCapped" {
		t.Fatalf("truncation marker = %+v", last)
	}
	if !strings.Contains(last.Message, "11 of 74") || !strings.Contains(last.Message, "cap 64") {
		t.Fatalf("marker message %q does not name the dropped count and cap", last.Message)
	}
	// The kept prefix is untouched and the marker replaces only the overflow.
	if cs[0].Type != "Ready00" || cs[62].Type != "Ready62" {
		t.Fatalf("kept prefix disturbed: first=%q last-kept=%q", cs[0].Type, cs[62].Type)
	}
}

func TestFleetDeletedDropsRunButReferent404DoesNot(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	// A second shipment gives the abort a prior payload to revert to.
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	// A missing source referent must warn, not drop the live run: auto-abort
	// stays armed for its clusters. Same generation, release name the mux
	// does not serve → the re-Fetch 404s.
	var ghost map[string]any
	_ = json.Unmarshal([]byte(fleetBody(1, nil, nil, nil, nil)), &ghost)
	ghost["spec"].(map[string]any)["releaseRef"].(map[string]any)["name"] = "ghost-release"
	gb, _ := json.Marshal(ghost)
	e.setFleet(string(gb))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
		t.Fatal("referent 404 should surface as an error (warned, not swallowed)")
	}
	if err := e.ctl.Sink("alpha", readyReport(2, cond("SyncFailed", "True"))); err != nil {
		t.Fatal(err)
	}
	if rev, _, _, _, _ := e.ctl.Store().Current("alpha"); rev != 3 {
		t.Fatalf("alpha rev = %d, want 3: the run survived the referent 404 and auto-aborted", rev)
	}
	// A deleted fleet does drop the run — silently (nil error, like a no-op).
	e.setFleetGone(true)
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatalf("fleet deletion must drop the run without error, got %v", err)
	}
	e.ctl.mu.Lock()
	_, ok := e.ctl.runs[testNS+"/sample-fleet"]
	e.ctl.mu.Unlock()
	if ok {
		t.Fatal("run not dropped after fleet deletion")
	}
}
