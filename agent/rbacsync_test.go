package agent

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type fakeRBACSyncClient struct {
	mu         sync.Mutex
	namespaces []corev1.Namespace
	bindings   map[string]*rbacv1.RoleBinding
	createErrs map[string]error
	listErr    error
	listCalls  int
}

func newFakeRBACSyncClient(namespaces ...corev1.Namespace) *fakeRBACSyncClient {
	return &fakeRBACSyncClient{bindings: map[string]*rbacv1.RoleBinding{}, createErrs: map[string]error{}, namespaces: namespaces}
}

func (f *fakeRBACSyncClient) ListNamespaces(context.Context) ([]corev1.Namespace, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]corev1.Namespace(nil), f.namespaces...), nil
}

func (f *fakeRBACSyncClient) GetRoleBinding(_ context.Context, namespace, name string) (*rbacv1.RoleBinding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rb, ok := f.bindings[namespace+"/"+name]; ok {
		return rb.DeepCopy(), nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, name)
}

func (f *fakeRBACSyncClient) CreateRoleBinding(_ context.Context, namespace string, rb *rbacv1.RoleBinding) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.createErrs[namespace]; err != nil {
		return err
	}
	key := namespace + "/" + rb.Name
	if _, exists := f.bindings[key]; exists {
		return apierrors.NewAlreadyExists(schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, rb.Name)
	}
	f.bindings[key] = rb.DeepCopy()
	return nil
}

func testRBACSyncConfig() RBACSyncConfig {
	return RBACSyncConfig{NamespacePrefix: "wp-", AgentNamespace: "weftplane-agent", AgentName: "weftplane-agent"}
}

func TestSyncOnceCreatesOnlyManagedNamespaces(t *testing.T) {
	terminating := metav1.Now()
	client := newFakeRBACSyncClient(
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-a"}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-b"}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-gone", DeletionTimestamp: &terminating}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "weftplane-agent"}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
	)
	cfg := testRBACSyncConfig()
	created, err := SyncOnce(context.Background(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if created != 2 {
		t.Fatalf("created = %d, want 2 (wp-a, wp-b)", created)
	}
	for _, ns := range []string{"wp-a", "wp-b"} {
		rb, ok := client.bindings[ns+"/"+cfg.AgentName]
		if !ok {
			t.Fatalf("missing binding in %s", ns)
		}
		if rb.RoleRef.Kind != "ClusterRole" || rb.RoleRef.Name != cfg.AgentName || rb.RoleRef.APIGroup != rbacv1.GroupName {
			t.Fatalf("%s roleRef = %+v", ns, rb.RoleRef)
		}
		if len(rb.Subjects) != 1 || rb.Subjects[0] != (rbacv1.Subject{Kind: "ServiceAccount", Name: cfg.AgentName, Namespace: cfg.AgentNamespace}) {
			t.Fatalf("%s subjects = %+v", ns, rb.Subjects)
		}
	}
	for _, ns := range []string{"wp-gone", "kube-system", "weftplane-agent", "default"} {
		if _, ok := client.bindings[ns+"/"+cfg.AgentName]; ok {
			t.Fatalf("binding created in excluded namespace %s", ns)
		}
	}

	// Second pass is idempotent: existing matching bindings are left alone.
	created, err = SyncOnce(context.Background(), client, cfg)
	if err != nil || created != 0 {
		t.Fatalf("second pass created=%d err=%v, want 0/nil", created, err)
	}
	if len(client.bindings) != 2 {
		t.Fatalf("bindings = %d, want 2", len(client.bindings))
	}
}

func TestSyncOnceReportsMismatchedBinding(t *testing.T) {
	client := newFakeRBACSyncClient(corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-a"}})
	cfg := testRBACSyncConfig()
	client.bindings["wp-a/"+cfg.AgentName] = &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: cfg.AgentName, Namespace: "wp-a"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
	}
	created, err := SyncOnce(context.Background(), client, cfg)
	if err == nil || !strings.Contains(err.Error(), "different roleRef") {
		t.Fatalf("err = %v, want roleRef mismatch", err)
	}
	if created != 0 {
		t.Fatalf("created = %d, want 0", created)
	}
	if got := client.bindings["wp-a/"+cfg.AgentName].RoleRef.Name; got != "cluster-admin" {
		t.Fatalf("existing binding mutated: roleRef %q", got)
	}
}

func TestSyncOnceContinuesAfterCreateError(t *testing.T) {
	client := newFakeRBACSyncClient(
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-a"}},
		corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-b"}},
	)
	client.createErrs["wp-b"] = errors.New("forbidden")
	created, err := SyncOnce(context.Background(), client, testRBACSyncConfig())
	if err == nil || !strings.Contains(err.Error(), "wp-b") || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("err = %v, want wp-b forbidden", err)
	}
	if created != 1 {
		t.Fatalf("created = %d, want 1 (wp-a still reconciled)", created)
	}
}

func TestSyncOnceConfigValidation(t *testing.T) {
	if _, err := SyncOnce(context.Background(), newFakeRBACSyncClient(), RBACSyncConfig{}); err == nil {
		t.Fatal("empty agent namespace/name must error")
	}
}

func TestRunRBACSyncLoopsAndRetries(t *testing.T) {
	client := newFakeRBACSyncClient(corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "wp-a"}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runRBACSync(ctx, client, testRBACSyncConfig(), 5*time.Millisecond) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		client.mu.Lock()
		calls := client.listCalls
		client.mu.Unlock()
		if calls >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("rbac sync loop did not run repeated passes")
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("loop err = %v, want context.Canceled", err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if _, ok := client.bindings["wp-a/weftplane-agent"]; !ok {
		t.Fatal("binding not created by loop")
	}
}
