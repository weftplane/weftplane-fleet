package fleetctl

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"k8s.io/client-go/rest"
)

// TestEventBodyCarriesObjectIdentity pins the events.k8s.io create contract:
// the posted body must carry metadata.generateName (the apiserver rejects a
// nameless create on a collection with a 422), and Warn surfaces that
// rejection as an error. If the body regresses to nameless, the fake's
// rejection turns Warn into an error and this test fails — the same
// mutation-check shape the state-CM HIGH-1 fold used.
func TestEventBodyCarriesObjectIdentity(t *testing.T) {
	var mu sync.Mutex
	var got map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("/apis/events.k8s.io/v1/namespaces/"+testNS+"/events", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		md, _ := m["metadata"].(map[string]any)
		if md == nil || md["generateName"] == "" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","code":422,"message":"events.events.k8s.io \"\" is invalid: metadata.name: Required value: name or generateName is required"}`))
			return
		}
		mu.Lock()
		got = m
		mu.Unlock()
		w.WriteHeader(201)
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ev, err := NewEventer(&rest.Config{Host: ts.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := ev.Warn(context.Background(), testNS, "sample-fleet", "RolloutAborted", "generation 5 halted"); err != nil {
		t.Fatalf("Warn with a nameless-body rejection fake: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got == nil {
		t.Fatal("no event body captured")
	}
	md, _ := got["metadata"].(map[string]any)
	if md == nil {
		t.Fatal("body has no metadata")
	}
	if gn, _ := md["generateName"].(string); gn != "sample-fleet-" {
		t.Fatalf("metadata.generateName = %q, want %q", gn, "sample-fleet-")
	}
	if ns, _ := md["namespace"].(string); ns != testNS {
		t.Fatalf("metadata.namespace = %q, want %q", ns, testNS)
	}
	if got["reason"] != "RolloutAborted" {
		t.Fatalf("reason = %v, want RolloutAborted", got["reason"])
	}
	if got["regarding"] == nil {
		t.Fatal("body has no regarding")
	}
}

// TestEventGenerateNameBounded pins the pathological-name guard: a fleet
// name at the 253-char DNS limit still produces a generateName prefix that
// leaves room for the server's 5-char suffix, and regarding keeps the
// UNTRUNCATED name (the event must still reference the real fleet).
func TestEventGenerateNameBounded(t *testing.T) {
	var mu sync.Mutex
	var got map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("/apis/events.k8s.io/v1/namespaces/"+testNS+"/events", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		mu.Lock()
		got = m
		mu.Unlock()
		w.WriteHeader(201)
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ev, err := NewEventer(&rest.Config{Host: ts.URL})
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("f", 253)
	if err := ev.Warn(context.Background(), testNS, long, "RolloutAborted", "n"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	md, _ := got["metadata"].(map[string]any)
	gn, _ := md["generateName"].(string)
	if len(gn) != maxEventGenerateName+1 { // prefix + the "-" separator
		t.Fatalf("generateName len = %d, want %d", len(gn), maxEventGenerateName+1)
	}
	if !strings.HasSuffix(gn, "-") {
		t.Fatalf("generateName = %q, want trailing separator", gn)
	}
	rg := got["regarding"].(map[string]any)
	if rg["name"] != long {
		t.Fatalf("regarding.name truncated: len = %d, want %d", len(rg["name"].(string)), 253)
	}
}
