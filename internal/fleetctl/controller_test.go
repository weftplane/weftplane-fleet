package fleetctl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strconv"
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

const (
	testWorkspaceA = "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa"
	testWorkspaceB = "bbbbbbbb-bbbb-7bbb-8bbb-bbbbbbbbbbbb"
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

	mu             sync.Mutex
	curFleet       map[string]any // the served fleet object; status writes persist into it
	releases       map[string]string
	releaseReadLog []string
	releaseFail    int
	releaseFailOne int
	fleetGone      bool
	fleetPatches   int
	statuses       []agentfleet.AgentFleetStatus
	statusWrites   int
	eventNotes     []string
}

func (e *testEnv) setFleetGone(gone bool) { e.mu.Lock(); e.fleetGone = gone; e.mu.Unlock() }

func (e *testEnv) setFleet(s string) {
	e.mu.Lock()
	var m map[string]any
	_ = json.Unmarshal([]byte(s), &m)
	e.curFleet = m
	e.mu.Unlock()
}

func (e *testEnv) setFleetAnnotation(k, v string) {
	e.mu.Lock()
	md, _ := e.curFleet["metadata"].(map[string]any)
	anns, _ := md["annotations"].(map[string]any)
	if anns == nil {
		anns = map[string]any{}
		md["annotations"] = anns
	}
	anns[k] = v
	e.mu.Unlock()
}

func releaseKey(ns, name string) string { return ns + "/" + name }

func releaseIdentity(s string) (ns, name string) {
	ns, name = testNS, "sample-release"
	var m map[string]any
	if json.Unmarshal([]byte(s), &m) == nil {
		if md, ok := m["metadata"].(map[string]any); ok {
			if v, _ := md["namespace"].(string); v != "" {
				ns = v
			}
			if v, _ := md["name"].(string); v != "" {
				name = v
			}
		}
	}
	return ns, name
}

func (e *testEnv) setRelease(s string) {
	ns, name := releaseIdentity(s)
	e.mu.Lock()
	e.releases[releaseKey(ns, name)] = s
	e.mu.Unlock()
}

func (e *testEnv) setReleaseIn(ns, s string) {
	_, name := releaseIdentity(s)
	e.mu.Lock()
	e.releases[releaseKey(ns, name)] = s
	e.mu.Unlock()
}

func (e *testEnv) setReleaseFail(code int) {
	e.mu.Lock()
	e.releaseFail = code
	e.mu.Unlock()
}

func (e *testEnv) failNextRelease(code int) {
	e.mu.Lock()
	e.releaseFailOne = code
	e.mu.Unlock()
}

func (e *testEnv) patches() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fleetPatches
}

func (e *testEnv) fleetAnnotations() map[string]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	md, _ := e.curFleet["metadata"].(map[string]any)
	raw, _ := md["annotations"].(map[string]any)
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

func (e *testEnv) fleetJSON() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	b, _ := json.Marshal(e.curFleet)
	return string(b)
}

func (e *testEnv) releaseJSON(ns, name string) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.releases[releaseKey(ns, name)]
	return s, ok
}

func (e *testEnv) releaseReads() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.releaseReadLog...)
}

func (e *testEnv) snapshot() (n int, sts []agentfleet.AgentFleetStatus, notes []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statusWrites, e.statuses, e.eventNotes
}

func fleetBody(gen int64, annotations map[string]string, strategy map[string]any, overrides []any, status map[string]any) string {
	return fleetBodyIn(testNS, gen, annotations, strategy, overrides, status)
}

func fleetBodyIn(ns string, gen int64, annotations map[string]string, strategy map[string]any, overrides []any, status map[string]any) string {
	meta := map[string]any{"name": "sample-fleet", "namespace": ns, "uid": "u-1", "resourceVersion": "7", "generation": gen}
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

func fleetBodyReleaseRef(gen int64, releaseRef string, annotations map[string]string) string {
	var m map[string]any
	_ = json.Unmarshal([]byte(fleetBody(gen, annotations, nil, nil, nil)), &m)
	m["spec"].(map[string]any)["releaseRef"].(map[string]any)["name"] = releaseRef
	b, _ := json.Marshal(m)
	return string(b)
}

func releaseBody(digest string) string { return releaseBodyAnnotated(digest, nil) }

func releaseBodyAnnotated(digest string, annotations map[string]string) string {
	return releaseBodyIn(testNS, digest, annotations)
}

func releaseBodyIn(ns, digest string, annotations map[string]string) string {
	return releaseBodyCustom(ns, digest, annotations, "sample-def", map[string]any{
		"image": map[string]any{"value": "ghcr.io/example/agent:1"},
	})
}

func releaseBodyCustom(ns, digest string, annotations map[string]string, defName string, values map[string]any) string {
	md := map[string]any{"name": "sample-release", "namespace": ns}
	if annotations != nil {
		md["annotations"] = annotations
	}
	b, _ := json.Marshal(map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentRelease",
		"metadata":   md,
		"spec": map[string]any{
			"artifact":      map[string]any{"digest": digest},
			"definitionRef": map[string]any{"name": defName},
			"runtime":       map[string]any{"adapter": "kagent"},
			"values":        values,
		},
	})
	return string(b)
}

func defBodyForName(ns, name string) string {
	b, _ := json.Marshal(map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentDefinition",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec":       map[string]any{},
	})
	return string(b)
}

func newTestEnv(t *testing.T, fleet string, resync ...time.Duration) *testEnv {
	t.Helper()
	return newTestEnvIn(t, testNS, fleet, resync...)
}

func newTestEnvIn(t *testing.T, fleetNS, fleet string, resync ...time.Duration) *testEnv {
	t.Helper()
	rs := time.Duration(0)
	if len(resync) > 0 {
		rs = resync[0]
	}
	e := &testEnv{
		pf:       &preflightStub{},
		watchEnd: make(chan struct{}),
		releases: map[string]string{releaseKey(testNS, "sample-release"): releaseBody(digestA)},
	}
	e.setFleet(fleet)
	mux := http.NewServeMux()

	writeJSON := func(w http.ResponseWriter, s string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, s)
	}

	handleFleetObject := func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || mediaType != "application/merge-patch+json" {
				http.Error(w, fmt.Sprintf("PATCH Content-Type = %q, want application/merge-patch+json", r.Header.Get("Content-Type")), http.StatusUnsupportedMediaType)
				return
			}
			b, _ := io.ReadAll(r.Body)
			var patch map[string]any
			if err := json.Unmarshal(b, &patch); err != nil {
				http.Error(w, "decode merge patch: "+err.Error(), http.StatusBadRequest)
				return
			}
			if len(patch) != 1 {
				http.Error(w, fmt.Sprintf("merge patch has extra fields: %v", patch), http.StatusUnprocessableEntity)
				return
			}
			pmd, ok := patch["metadata"].(map[string]any)
			if !ok || len(pmd) != 1 {
				http.Error(w, fmt.Sprintf("merge patch must contain only metadata.annotations: %v", patch), http.StatusUnprocessableEntity)
				return
			}
			panns, ok := pmd["annotations"].(map[string]any)
			if !ok {
				http.Error(w, fmt.Sprintf("merge patch metadata must contain only annotations: %v", patch), http.StatusUnprocessableEntity)
				return
			}
			for k, v := range panns {
				if k != WorkspaceAnnotation {
					http.Error(w, fmt.Sprintf("unexpected annotation %q in merge patch", k), http.StatusUnprocessableEntity)
					return
				}
				switch v.(type) {
				case nil, string:
				default:
					http.Error(w, fmt.Sprintf("annotation %q must be a string or null", k), http.StatusUnprocessableEntity)
					return
				}
			}
			e.mu.Lock()
			if e.fleetGone {
				e.mu.Unlock()
				w.WriteHeader(404)
				return
			}
			e.fleetPatches++
			md, _ := e.curFleet["metadata"].(map[string]any)
			if md == nil {
				md = map[string]any{}
				e.curFleet["metadata"] = md
			}
			anns, _ := md["annotations"].(map[string]any)
			if anns == nil {
				anns = map[string]any{}
			}
			for k, v := range panns {
				if v == nil {
					delete(anns, k)
				} else {
					anns[k] = v
				}
			}
			if len(anns) > 0 {
				md["annotations"] = anns
			} else {
				delete(md, "annotations")
			}
			rv := 7
			if s, ok := md["resourceVersion"].(string); ok {
				if n, err := strconv.Atoi(s); err == nil {
					rv = n
				}
			}
			md["resourceVersion"] = strconv.Itoa(rv + 1)
			out, _ := json.Marshal(e.curFleet)
			e.mu.Unlock()
			writeJSON(w, string(out))
			return
		}
		e.mu.Lock()
		gone := e.fleetGone
		e.mu.Unlock()
		if gone {
			w.WriteHeader(404)
			return
		}
		writeJSON(w, e.fleetJSON())
	}

	mux.HandleFunc("/apis/agents.weftplane.io/v1alpha1/namespaces/", func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/apis/agents.weftplane.io/v1alpha1/namespaces/"
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, prefix), "/")
		if len(parts) < 2 {
			http.NotFound(w, r)
			return
		}
		ns, resource := parts[0], parts[1]
		name, sub := "", ""
		if len(parts) > 2 {
			name = parts[2]
		}
		if len(parts) > 3 {
			sub = parts[3]
		}
		switch resource {
		case "agentfleets":
			if ns != fleetNS {
				http.NotFound(w, r)
				return
			}
			switch {
			case name == "sample-fleet" && sub == "status":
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
			case name == "sample-fleet" && sub == "":
				handleFleetObject(w, r)
			case name == "" && sub == "":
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
			default:
				http.NotFound(w, r)
			}
		case "agentreleases":
			if name == "" || sub != "" {
				http.NotFound(w, r)
				return
			}
			e.mu.Lock()
			e.releaseReadLog = append(e.releaseReadLog, releaseKey(ns, name))
			fail := e.releaseFailOne
			e.releaseFailOne = 0
			if fail == 0 {
				fail = e.releaseFail
			}
			e.mu.Unlock()
			if fail != 0 {
				w.WriteHeader(fail)
				return
			}
			s, ok := e.releaseJSON(ns, name)
			if !ok {
				http.NotFound(w, r)
				return
			}
			writeJSON(w, s)
		case "agentdefinitions":
			if name != "" && sub == "" {
				writeJSON(w, defBodyForName(ns, name))
				return
			}
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("/apis/events.k8s.io/v1/namespaces/", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/events") {
			http.NotFound(w, r)
			return
		}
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
		Namespace: fleetNS,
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
	e.ctl.mu.Lock()
	run := e.ctl.runs[testNS+"/sample-fleet"]
	var fp, last string
	if run != nil {
		fp, last = run.sourceFingerprint, run.lastShippedFingerprint
	}
	e.ctl.mu.Unlock()
	if run == nil || fp == "" || fp != last {
		t.Fatalf("fingerprint = %q, last shipped = %q, want equal non-empty", fp, last)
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

func manifestAgentRelease(t *testing.T, manifest []byte) render.CR {
	t.Helper()
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, cr := range set {
		if g, k := cr.GVK(); g == "agents.weftplane.io" && k == "AgentRelease" {
			return cr
		}
	}
	t.Fatal("AgentRelease missing from manifest")
	return nil
}

func TestSameGenerationSourceValuesChangeReships(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil,
		[]any{map[string]any{"clusterName": "alpha", "values": map[string]any{"logLevel": map[string]any{"value": "debug"}}}}, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	rev, manifest, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 1 {
		t.Fatalf("alpha rev = %d err %v, want 1", rev, err)
	}
	vals := manifestAgentRelease(t, manifest)["spec"].(map[string]any)["values"].(map[string]any)
	if got := vals["image"].(map[string]any)["value"]; got != "ghcr.io/example/agent:1" {
		t.Fatalf("initial image = %v, want :1", got)
	}
	e.setRelease(releaseBodyCustom(testNS, digestA, nil, "sample-def", map[string]any{
		"image": map[string]any{"value": "ghcr.io/example/agent:2"},
	}))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.pf.calls.Load(); got != 4 {
		t.Fatalf("preflight calls = %d, want 4 (reship after values change)", got)
	}
	rev, manifest, _, _, err = e.ctl.Store().Current("alpha")
	if err != nil || rev != 2 {
		t.Fatalf("alpha rev = %d err %v, want 2", rev, err)
	}
	vals = manifestAgentRelease(t, manifest)["spec"].(map[string]any)["values"].(map[string]any)
	if got := vals["image"].(map[string]any)["value"]; got != "ghcr.io/example/agent:2" {
		t.Fatalf("re-shipped image = %v, want :2 (stale target values?)", got)
	}
	if got := vals["logLevel"].(map[string]any)["value"]; got != "debug" {
		t.Fatalf("override lost after values refresh: %v", vals)
	}
}

func TestSameGenerationReleaseNamespaceRetargetReships(t *testing.T) {
	const (
		fleetNS = "weftplane-system"
		nsA     = "wp-demo-proj-aaaaaaaa"
		nsB     = "wp-demo-proj-bbbbbbbb"
	)
	e := newTestEnvIn(t, fleetNS, fleetBodyIn(fleetNS, 1, map[string]string{
		ReleaseNamespaceAnnotation: nsA,
	}, nil,
		[]any{map[string]any{"clusterName": "alpha", "values": map[string]any{"logLevel": map[string]any{"value": "debug"}}}}, nil))
	e.setReleaseIn(nsA, releaseBodyCustom(nsA, digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}, "def-a", map[string]any{
		"image": map[string]any{"value": "ghcr.io/example/agent:a"},
	}))
	e.setReleaseIn(nsB, releaseBodyCustom(nsB, digestA, map[string]string{WorkspaceAnnotation: testWorkspaceB}, "def-b", map[string]any{
		"image":  map[string]any{"value": "ghcr.io/example/agent:b"},
		"region": map[string]any{"value": "eu"},
	}))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, fleetNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceA {
		t.Fatalf("workspace annotation = %q, want %q", got, testWorkspaceA)
	}
	rev, manifest, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil || rev != 1 {
		t.Fatalf("alpha rev = %d err %v, want 1", rev, err)
	}
	if got := manifestAgentRelease(t, manifest)["metadata"].(map[string]any)["namespace"]; got != nsA {
		t.Fatalf("initial release namespace = %v, want %s", got, nsA)
	}

	e.setFleetAnnotation(ReleaseNamespaceAnnotation, nsB)
	if err := e.ctl.Reconcile(ctx, fleetNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceB {
		t.Fatalf("workspace annotation = %q, want %q after retarget", got, testWorkspaceB)
	}
	if got := e.pf.calls.Load(); got != 4 {
		t.Fatalf("preflight calls = %d, want 4 (reship after namespace retarget)", got)
	}
	rev, manifest, _, _, err = e.ctl.Store().Current("alpha")
	if err != nil || rev != 2 {
		t.Fatalf("alpha rev = %d err %v, want 2", rev, err)
	}
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var sawDef bool
	for _, cr := range set {
		md := cr["metadata"].(map[string]any)
		if got := md["namespace"]; got != nsB {
			t.Fatalf("%v/%v namespace = %v, want %s", md["name"], cr["kind"], got, nsB)
		}
		if g, k := cr.GVK(); g == "agents.weftplane.io" && k == "AgentDefinition" {
			sawDef = true
			if md["name"] != "def-b" {
				t.Fatalf("referent definition = %v, want def-b", md["name"])
			}
		}
	}
	if !sawDef {
		t.Fatal("AgentDefinition missing after retarget")
	}
	relCR := manifestAgentRelease(t, manifest)
	spec := relCR["spec"].(map[string]any)
	if got := spec["artifact"].(map[string]any)["digest"]; got != digestA {
		t.Fatalf("digest = %v, want same source digest %s", got, digestA)
	}
	vals := spec["values"].(map[string]any)
	if got := vals["image"].(map[string]any)["value"]; got != "ghcr.io/example/agent:b" {
		t.Fatalf("re-shipped image = %v, want :b (stale target or old namespace values?)", got)
	}
	if got := vals["region"].(map[string]any)["value"]; got != "eu" {
		t.Fatalf("new source value missing: %v", vals)
	}
	if got := vals["logLevel"].(map[string]any)["value"]; got != "debug" {
		t.Fatalf("override lost after retarget: %v", vals)
	}
	e.ctl.mu.Lock()
	run := e.ctl.runs[fleetNS+"/sample-fleet"]
	var psrcNS string
	if run != nil {
		psrcNS = run.psrc.Namespace
	}
	e.ctl.mu.Unlock()
	if psrcNS != nsB {
		t.Fatalf("placement source namespace = %q, want %s", psrcNS, nsB)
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

func TestReconcileMirrorsWorkspaceAnnotationFromRelease(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, map[string]string{
		abortAnnot:         "1",
		"example.com/keep": "v",
	}, nil, nil, nil))
	e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	anns := e.fleetAnnotations()
	if anns[WorkspaceAnnotation] != testWorkspaceA {
		t.Fatalf("workspace annotation = %q, want %q", anns[WorkspaceAnnotation], testWorkspaceA)
	}
	if anns[abortAnnot] != "1" || anns["example.com/keep"] != "v" {
		t.Fatalf("merge patch clobbered unrelated annotations: %v", anns)
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("patches = %d, want 1", got)
	}
}

func TestReconcileUpdatesWorkspaceAnnotationWhenMarkerChanges(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
	ctx := context.Background()
	e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceA {
		t.Fatalf("workspace annotation = %q, want %q", got, testWorkspaceA)
	}
	e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceB}))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceB {
		t.Fatalf("workspace annotation = %q, want %q after marker change", got, testWorkspaceB)
	}
	if got := e.patches(); got != 2 {
		t.Fatalf("patches = %d, want 2", got)
	}
}

func TestReconcileRemovesWorkspaceAnnotationWhenMarkerAbsentOrInvalid(t *testing.T) {
	cases := []struct {
		name        string
		annotations map[string]string
	}{
		{name: "unmarked", annotations: nil},
		{name: "invalid", annotations: map[string]string{WorkspaceAnnotation: "not-a-uuid"}},
		{name: "uppercase", annotations: map[string]string{WorkspaceAnnotation: strings.ToUpper(testWorkspaceA)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, fleetBody(1, map[string]string{
				WorkspaceAnnotation: testWorkspaceA,
				abortAnnot:          "1",
				"example.com/keep":  "v",
			}, nil, nil, nil))
			e.setRelease(releaseBodyAnnotated(digestA, tc.annotations))
			if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
				t.Fatal(err)
			}
			anns := e.fleetAnnotations()
			if _, ok := anns[WorkspaceAnnotation]; ok {
				t.Fatalf("workspace annotation survived: %v", anns)
			}
			if anns[abortAnnot] != "1" || anns["example.com/keep"] != "v" {
				t.Fatalf("removal patch clobbered unrelated annotations: %v", anns)
			}
			if got := e.patches(); got != 1 {
				t.Fatalf("patches = %d, want 1", got)
			}
		})
	}
}

func TestReconcileSkipsWorkspaceRemovalWhenAnnotationAbsent(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, map[string]string{"example.com/keep": "v"}, nil, nil, nil))
	e.setRelease(releaseBody(digestA))
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if got := e.patches(); got != 0 {
		t.Fatalf("patches = %d, want 0", got)
	}
	if anns := e.fleetAnnotations(); anns[WorkspaceAnnotation] != "" || anns["example.com/keep"] != "v" {
		t.Fatalf("unexpected annotations: %v", anns)
	}
}

func TestReconcileSkipsWorkspacePatchWhenMatching(t *testing.T) {
	t.Run("propagated then stable", func(t *testing.T) {
		e := newTestEnv(t, fleetBody(1, nil, nil, nil, nil))
		e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
		ctx := context.Background()
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		if got := e.patches(); got != 1 {
			t.Fatalf("patches after initial sync = %d, want 1", got)
		}
		for i := 0; i < 2; i++ {
			if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
				t.Fatal(err)
			}
		}
		if got := e.patches(); got != 1 {
			t.Fatalf("patches after matching reconciles = %d, want 1", got)
		}
	})
	t.Run("already matching", func(t *testing.T) {
		e := newTestEnv(t, fleetBody(1, map[string]string{WorkspaceAnnotation: testWorkspaceA}, nil, nil, nil))
		e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
		ctx := context.Background()
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
			t.Fatal(err)
		}
		if got := e.patches(); got != 0 {
			t.Fatalf("patches = %d, want 0", got)
		}
		if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceA {
			t.Fatalf("workspace annotation = %q, want %q", got, testWorkspaceA)
		}
	})
}

func TestReconcileLeavesWorkspaceAnnotationOnReleaseReadFailure(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, map[string]string{WorkspaceAnnotation: testWorkspaceA}, nil, nil, nil))
	e.failNextRelease(http.StatusInternalServerError)
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatalf("transient marker read failure should not fail reconcile when Fetch succeeds: %v", err)
	}
	if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceA {
		t.Fatalf("workspace annotation = %q, want %q after non-NotFound release read failure", got, testWorkspaceA)
	}
	if got := e.patches(); got != 0 {
		t.Fatalf("patches = %d, want 0", got)
	}
}

func TestReconcileRemovesWorkspaceAnnotationOnReleaseNotFound(t *testing.T) {
	e := newTestEnv(t, fleetBody(1, map[string]string{
		WorkspaceAnnotation: testWorkspaceA,
		abortAnnot:          "1",
		"example.com/keep":  "v",
	}, nil, nil, nil))
	e.setReleaseFail(http.StatusNotFound)
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
		t.Fatal("missing source release should surface as reconcile error from Fetch")
	}
	anns := e.fleetAnnotations()
	if _, ok := anns[WorkspaceAnnotation]; ok {
		t.Fatalf("stale workspace annotation survived NotFound: %v", anns)
	}
	if anns[abortAnnot] != "1" || anns["example.com/keep"] != "v" {
		t.Fatalf("removal patch clobbered unrelated annotations: %v", anns)
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("patches = %d, want 1", got)
	}
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
		t.Fatal("missing source release should still surface as reconcile error")
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("second reconcile patched again after removal: %d", got)
	}
}

func TestReconcileRemovesWorkspaceAnnotationForEmptyReleaseRef(t *testing.T) {
	e := newTestEnv(t, fleetBodyReleaseRef(1, "", map[string]string{
		WorkspaceAnnotation: testWorkspaceA,
		abortAnnot:          "1",
		"example.com/keep":  "v",
	}))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
		t.Fatal("empty releaseRef should surface as reconcile error from Fetch")
	}
	anns := e.fleetAnnotations()
	if _, ok := anns[WorkspaceAnnotation]; ok {
		t.Fatalf("stale workspace annotation survived empty releaseRef: %v", anns)
	}
	if anns[abortAnnot] != "1" || anns["example.com/keep"] != "v" {
		t.Fatalf("removal patch clobbered unrelated annotations: %v", anns)
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("patches = %d, want 1", got)
	}
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
		t.Fatal("empty releaseRef should still surface as reconcile error")
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("second reconcile patched again after removal: %d", got)
	}
}

func TestReconcileResolvesSourceReleaseInProjectNamespace(t *testing.T) {
	const (
		fleetNS  = "weftplane-system"
		sourceNS = "wp-demo-proj-1a2b3c4d"
	)
	e := newTestEnvIn(t, fleetNS, fleetBodyIn(fleetNS, 1, map[string]string{
		ReleaseNamespaceAnnotation: sourceNS,
	}, nil, nil, nil))
	e.setReleaseIn(sourceNS, releaseBodyIn(sourceNS, digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
	// A same-named release in the AgentFleet namespace must never be used.
	e.setReleaseIn(fleetNS, releaseBodyIn(fleetNS, digestB, map[string]string{WorkspaceAnnotation: testWorkspaceB}))

	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, fleetNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	anns := e.fleetAnnotations()
	if anns[WorkspaceAnnotation] != testWorkspaceA {
		t.Fatalf("workspace annotation = %q, want %q from %s", anns[WorkspaceAnnotation], testWorkspaceA, sourceNS)
	}
	if anns[ReleaseNamespaceAnnotation] != sourceNS {
		t.Fatalf("release-namespace annotation = %q, want %q", anns[ReleaseNamespaceAnnotation], sourceNS)
	}
	if got := e.patches(); got != 1 {
		t.Fatalf("patches = %d, want 1", got)
	}
	var sourceReads, fleetReads int
	for _, key := range e.releaseReads() {
		switch key {
		case releaseKey(sourceNS, "sample-release"):
			sourceReads++
		case releaseKey(fleetNS, "sample-release"):
			fleetReads++
		}
	}
	if sourceReads == 0 {
		t.Fatal("source release was never read from the annotated project namespace")
	}
	if fleetReads != 0 {
		t.Fatalf("same-named decoy release in %s was read %d time(s)", fleetNS, fleetReads)
	}

	rev, manifest, _, _, err := e.ctl.Store().Current("alpha")
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 {
		t.Fatalf("alpha rev = %d, want 1", rev)
	}
	set, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var sawRelease, sawDef bool
	for _, cr := range set {
		md := cr["metadata"].(map[string]any)
		if ns, _ := md["namespace"].(string); ns != sourceNS {
			t.Fatalf("rendered CR %v/%v namespace = %q, want source %q", md["name"], cr["kind"], ns, sourceNS)
		}
		g, k := cr.GVK()
		if g != "agents.weftplane.io" {
			continue
		}
		switch k {
		case "AgentRelease":
			sawRelease = true
			if md["name"] != "sample-release" {
				t.Fatalf("release name = %v, want sample-release", md["name"])
			}
			spec := cr["spec"].(map[string]any)
			if spec["artifact"].(map[string]any)["digest"] != digestA {
				t.Fatalf("pinned digest = %v, want source digest %s (decoy in fleet namespace used?)", spec["artifact"].(map[string]any)["digest"], digestA)
			}
		case "AgentDefinition":
			sawDef = true
		}
	}
	if !sawRelease || !sawDef {
		t.Fatalf("composed set missing source CRs: release=%v definition=%v", sawRelease, sawDef)
	}

	e.ctl.mu.Lock()
	run := e.ctl.runs[fleetNS+"/sample-fleet"]
	var srcNS, srcName, runNS string
	if run != nil {
		srcNS, srcName, runNS = run.psrc.Namespace, run.psrc.Name, run.ns
	}
	e.ctl.mu.Unlock()
	if run == nil {
		t.Fatal("run missing after reconcile")
	}
	if srcNS != sourceNS || srcName != "sample-release" {
		t.Fatalf("placement source = %s/%s, want %s/sample-release", srcNS, srcName, sourceNS)
	}
	if runNS != fleetNS {
		t.Fatalf("run namespace = %q, want AgentFleet namespace %q", runNS, fleetNS)
	}
	if n, _, _ := e.snapshot(); n != 1 {
		t.Fatalf("status writes = %d, want 1", n)
	}
}

func TestReconcileReleaseNamespaceDefaultsToFleetNamespace(t *testing.T) {
	cases := []struct {
		name        string
		annotations map[string]string
	}{
		{name: "absent", annotations: nil},
		{name: "explicitly empty", annotations: map[string]string{ReleaseNamespaceAnnotation: ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, fleetBody(1, tc.annotations, nil, nil, nil))
			e.setRelease(releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceA}))
			if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
				t.Fatal(err)
			}
			if got := e.fleetAnnotations()[WorkspaceAnnotation]; got != testWorkspaceA {
				t.Fatalf("workspace annotation = %q, want %q", got, testWorkspaceA)
			}
			e.ctl.mu.Lock()
			run := e.ctl.runs[testNS+"/sample-fleet"]
			srcNS := ""
			if run != nil {
				srcNS = run.psrc.Namespace
			}
			e.ctl.mu.Unlock()
			if srcNS != testNS {
				t.Fatalf("placement source namespace = %q, want AgentFleet namespace %q", srcNS, testNS)
			}
		})
	}
}

func TestReconcileInvalidReleaseNamespaceFailsClosed(t *testing.T) {
	cases := []struct {
		name  string
		value string
	}{
		{name: "underscore and uppercase", value: "Bad_NS"},
		{name: "too long", value: strings.Repeat("a", 64)},
		{name: "whitespace", value: " "},
		{name: "slash", value: "a/b"},
		{name: "leading dash", value: "-leading"},
		{name: "trailing dash", value: "trailing-"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, fleetBody(1, map[string]string{
				WorkspaceAnnotation:        testWorkspaceA,
				ReleaseNamespaceAnnotation: tc.value,
				abortAnnot:                 "1",
				"example.com/keep":         "v",
			}, nil, nil, nil))
			// A valid decoy in the AgentFleet namespace: a silent fallback
			// would reconcile successfully and overwrite the marker.
			e.setReleaseIn(testNS, releaseBodyAnnotated(digestA, map[string]string{WorkspaceAnnotation: testWorkspaceB}))
			ctx := context.Background()
			err := e.ctl.Reconcile(ctx, testNS, "sample-fleet")
			if err == nil {
				t.Fatal("invalid release-namespace annotation must fail closed")
			}
			if !strings.Contains(err.Error(), ReleaseNamespaceAnnotation) {
				t.Fatalf("error %q does not name %s", err, ReleaseNamespaceAnnotation)
			}
			anns := e.fleetAnnotations()
			if _, ok := anns[WorkspaceAnnotation]; ok {
				t.Fatalf("stale workspace annotation survived invalid release namespace: %v", anns)
			}
			if anns[ReleaseNamespaceAnnotation] != tc.value {
				t.Fatalf("release-namespace annotation changed to %q", anns[ReleaseNamespaceAnnotation])
			}
			if anns[abortAnnot] != "1" || anns["example.com/keep"] != "v" {
				t.Fatalf("removal patch clobbered unrelated annotations: %v", anns)
			}
			if got := e.patches(); got != 1 {
				t.Fatalf("patches = %d, want 1", got)
			}
			if reads := e.releaseReads(); len(reads) != 0 {
				t.Fatalf("invalid annotation must fail before source lookup, read %v", reads)
			}
			if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err == nil {
				t.Fatal("invalid release-namespace annotation must keep failing")
			}
			if got := e.patches(); got != 1 {
				t.Fatalf("second reconcile patched again after removal: %d", got)
			}
			if reads := e.releaseReads(); len(reads) != 0 {
				t.Fatalf("second invalid reconcile performed source lookup %v", reads)
			}
		})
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
