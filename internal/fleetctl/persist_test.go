package fleetctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/weftplane/weftplane-fleet/internal/placement"
)

// fakeCM is an in-memory ConfigMap with resourceVersion CAS semantics that
// ENFORCES the update contract the way the apiserver does (update.go checkName):
// an update body whose metadata.name/namespace is missing or mismatched with
// the URL path is rejected — a nameless body is a real-apiserver 400, not a
// silent no-op. This contract check is why the nameless-update-body
// bug could not hide here again.
type fakeCM struct {
	mu    sync.Mutex
	data  map[string]string
	rv    int
	gone  bool // get returns NotFound
	fail1 int  // remaining forced update conflicts
}

func (f *fakeCM) get(_ context.Context, _, _ string) (string, map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gone {
		return "", nil, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "state")
	}
	out := map[string]string{}
	for k, v := range f.data {
		out[k] = v
	}
	return string(rune('0' + f.rv)), out, nil
}

func (f *fakeCM) put(_ context.Context, ns, name string, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var decoded struct {
		Metadata struct {
			Name            string `json:"name"`
			Namespace       string `json:"namespace"`
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Data map[string]string `json:"data"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		return fmt.Errorf("unparseable update body: %w", err)
	}
	if decoded.Metadata.Name == "" {
		return errors.New("checkName: update body carries no metadata.name (apiserver would 400)")
	}
	if decoded.Metadata.Name != name {
		return fmt.Errorf("checkName: body name %q != URL name %q", decoded.Metadata.Name, name)
	}
	if decoded.Metadata.Namespace != "" && decoded.Metadata.Namespace != ns {
		return fmt.Errorf("checkName: body namespace %q != URL namespace %q", decoded.Metadata.Namespace, ns)
	}
	if f.fail1 > 0 {
		f.fail1--
		return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "state", errors.New("conflict"))
	}
	if string(rune('0'+f.rv)) != decoded.Metadata.ResourceVersion {
		return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "state", errors.New("stale rv"))
	}
	if f.data == nil {
		f.data = map[string]string{}
	}
	for k, v := range decoded.Data {
		f.data[k] = v
	}
	f.rv++
	return nil
}

func newFakePersist() (*Persistence, *fakeCM) {
	f := &fakeCM{}
	p := &Persistence{api: f, ns: "wp", name: "fleet-state", store: map[string]persistedEntry{}, runs: map[string]persistedRun{}}
	return p, f
}

// TestUpdateBodyCarriesObjectIdentity is the live contract: the body fleet
// PUTs must name the object, or a real apiserver 400s every save and the
// durability is inert. It runs the REAL rest client against a
// test server enforcing the same checkName rule.
func TestUpdateBodyCarriesObjectIdentity(t *testing.T) {
	var sawName, sawNS, sawRV string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			// The save's pre-read: serve a minimal existing object.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"0","name":"fleet-state","namespace":"wp"},"data":{}}`))
			return
		case http.MethodPut:
		default:
			http.Error(w, "expected GET or PUT", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Metadata struct {
				Name            string `json:"name"`
				Namespace       string `json:"namespace"`
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if body.Metadata.Name == "" || body.Metadata.Name != "fleet-state" || body.Metadata.Namespace != "wp" {
			// apiserver checkName shape: a nameless/mismatched update is a 400.
			http.Error(w, "ConfigMap \"fleet-state\" is invalid: metadata.name: Invalid value", http.StatusUnprocessableEntity)
			return
		}
		sawName, sawNS, sawRV = body.Metadata.Name, body.Metadata.Namespace, body.Metadata.ResourceVersion
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1","name":"fleet-state"},"data":{}}`))
	}))
	defer srv.Close()

	p, err := NewPersistence(&rest.Config{Host: srv.URL}, "wp", "fleet-state")
	if err != nil {
		t.Fatal(err)
	}
	p.SaveRegistry([]placement.Entry{{Name: "t2", Status: placement.StatusConnected}})
	if sawName != "fleet-state" || sawNS != "wp" {
		t.Fatalf("update body did not carry object identity (apiserver would 400): name=%q ns=%q rv=%q", sawName, sawNS, sawRV)
	}
	if sawRV == "" {
		t.Fatal("update body did not carry resourceVersion (conflict detection dead)")
	}
}

func TestPersistenceRoundTrip(t *testing.T) {
	p, _ := newFakePersist()
	p.SaveRegistry([]placement.Entry{{Name: "t2", Labels: map[string]string{"env": "dev"}, Status: placement.StatusConnected}})
	p.SaveStoreEntry("t2", entry{revision: 7, manifest: []byte(`{"kind":"AgentRelease"}`), digestSet: "sha256:abc"})
	p.SaveRun("ns/f1", map[string]uint64{"t2": 7}, map[string][]metav1.Condition{"t2": {{Type: "Synced", Status: metav1.ConditionTrue, Reason: "Applied"}}})

	// A fresh Persistence over the same CM: the restart shape.
	fresh := &Persistence{api: p.api, ns: "wp", name: "fleet-state", store: map[string]persistedEntry{}, runs: map[string]persistedRun{}}
	if err := fresh.Load(context.Background(), placement.NewRegistry(), NewStore()); err != nil {
		t.Fatal(err)
	}
	if snap, ok := fresh.RunSnapshot("ns/f1"); !ok || snap.Acked["t2"] != 7 || len(snap.Conds["t2"]) != 1 {
		t.Fatalf("run snapshot did not round-trip: %+v", snap)
	}
}

func TestPersistenceLoadPopulatesStoreAndRegistry(t *testing.T) {
	p, _ := newFakePersist()
	p.SaveRegistry([]placement.Entry{{Name: "t2", Status: placement.StatusConnected}})
	p.SaveStoreEntry("t2", entry{revision: 3, manifest: []byte("m"), digestSet: "d"})

	// A fresh Persistence over the same CM: the restart shape.
	fresh := &Persistence{api: p.api, ns: "wp", name: "fleet-state", store: map[string]persistedEntry{}, runs: map[string]persistedRun{}}
	reg := placement.NewRegistry()
	st := NewStore()
	if err := fresh.Load(context.Background(), reg, st); err != nil {
		t.Fatal(err)
	}
	if snap := reg.Snapshot(); len(snap) != 1 || snap[0].Name != "t2" {
		t.Fatalf("registry not reloaded: %+v", snap)
	}
	if _, _, _, _, err := st.Current("t2"); err != nil {
		t.Fatalf("store not reloaded: %v", err)
	}
}

// Poisoned or malformed rows in a tampered CM must not boot into targets:
// skip + warn, never crash.
func TestPersistenceLoadRejectsInvalidRegistryRows(t *testing.T) {
	p, _ := newFakePersist()
	p.SaveRegistry([]placement.Entry{
		{Name: "good", Status: placement.StatusConnected},
		{Name: "", Status: placement.StatusConnected},
		{Name: "bad-status", Status: "hax"},
	})
	fresh := &Persistence{api: p.api, ns: "wp", name: "fleet-state", store: map[string]persistedEntry{}, runs: map[string]persistedRun{}}
	reg := placement.NewRegistry()
	if err := fresh.Load(context.Background(), reg, NewStore()); err != nil {
		t.Fatal(err)
	}
	snap := reg.Snapshot()
	if len(snap) != 1 || snap[0].Name != "good" {
		t.Fatalf("invalid rows must be skipped: %+v", snap)
	}
}

func TestPersistenceCorruptBootsEmpty(t *testing.T) {
	p, f := newFakePersist()
	f.data = map[string]string{"registry": "{not json", "store": "]]]", "runs": "{{{"}
	reg := placement.NewRegistry()
	st := NewStore()
	if err := p.Load(context.Background(), reg, st); err != nil {
		t.Fatalf("corrupt state must boot empty and continue: %v", err)
	}
	if len(reg.Snapshot()) != 0 {
		t.Fatal("corrupt registry must not populate the projection")
	}
}

func TestPersistenceMissingCMContinues(t *testing.T) {
	p, f := newFakePersist()
	f.gone = true
	reg := placement.NewRegistry()
	if err := p.Load(context.Background(), reg, NewStore()); err != nil {
		t.Fatalf("missing CM must boot empty: %v", err)
	}
	// Saves degrade loudly but never fail the caller.
	p.SaveRegistry([]placement.Entry{{Name: "t2", Status: placement.StatusConnected}})
	p.SaveStoreEntry("t2", entry{revision: 1, manifest: []byte("m")})
}

func TestPersistenceRetriesConflict(t *testing.T) {
	p, f := newFakePersist()
	f.fail1 = 2
	p.SaveRegistry([]placement.Entry{{Name: "t2", Status: placement.StatusConnected}})
	if _, data, err := f.get(context.Background(), "wp", "fleet-state"); err != nil || data["registry"] == "" {
		t.Fatalf("conflict retries must land the write: rv-err=%v data=%v", err, data)
	}
}

func TestPersistenceSizeGuardSkipsOversized(t *testing.T) {
	p, f := newFakePersist()
	p.SaveStoreEntry("small", entry{revision: 1, manifest: []byte("m")})
	p.SaveStoreEntry("big", entry{revision: 2, manifest: make([]byte, maxStateBytes+16)})
	if _, data, err := f.get(context.Background(), "wp", "fleet-state"); err != nil {
		t.Fatal(err)
	} else {
		store := data["store"]
		if !strings.Contains(store, `"small"`) {
			t.Fatal("small entry must persist")
		}
		if strings.Contains(store, `"big"`) {
			t.Fatal("oversized entry must be skipped")
		}
	}
}
