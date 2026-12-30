package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// RBACSyncConfig configures the namespace-creation hook companion (§7.3):
// the agent SA never writes RoleBindings (S-fleet-2.2); a separate SA
// reconciles the fixed binding into every managed wp-* namespace, including
// ones created after install.
type RBACSyncConfig struct {
	NamespacePrefix string // managed namespace prefix, default wp-
	AgentNamespace  string // release namespace holding the agent ServiceAccount
	AgentName       string // agent SA + RoleBinding + ClusterRole name
}

func (c RBACSyncConfig) validate() error {
	if c.AgentNamespace == "" || c.AgentName == "" {
		return errors.New("rbacsync: agent namespace and agent name are required")
	}
	return nil
}

func (c RBACSyncConfig) managed(ns string) bool {
	prefix := c.NamespacePrefix
	if prefix == "" {
		prefix = "wp-"
	}
	return len(ns) >= len(prefix) && ns[:len(prefix)] == prefix
}

// DesiredRoleBinding is the fixed binding the hook reconciles: it may only
// reference the agent ClusterRole, bound to the agent SA in its own namespace.
func DesiredRoleBinding(cfg RBACSyncConfig, namespace string) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.AgentName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "weftplane-agent-rbac-sync",
			},
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      cfg.AgentName,
			Namespace: cfg.AgentNamespace,
		}},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     cfg.AgentName,
		},
	}
}

func roleBindingMatches(existing, want *rbacv1.RoleBinding) bool {
	if existing.RoleRef != want.RoleRef || len(existing.Subjects) != len(want.Subjects) {
		return false
	}
	for i := range want.Subjects {
		if existing.Subjects[i] != want.Subjects[i] {
			return false
		}
	}
	return true
}

// RBACSyncClient is the narrow API surface the hook uses. It is deliberately
// read-one/create-only: no updates, no deletes, no list of bindings.
type RBACSyncClient interface {
	ListNamespaces(ctx context.Context) ([]corev1.Namespace, error)
	GetRoleBinding(ctx context.Context, namespace, name string) (*rbacv1.RoleBinding, error)
	CreateRoleBinding(ctx context.Context, namespace string, rb *rbacv1.RoleBinding) error
}

// kubeRBACSyncClient adapts a typed clientset to RBACSyncClient.
type kubeRBACSyncClient struct{ typed kubernetes.Interface }

func (k kubeRBACSyncClient) ListNamespaces(ctx context.Context) ([]corev1.Namespace, error) {
	list, err := k.typed.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (k kubeRBACSyncClient) GetRoleBinding(ctx context.Context, namespace, name string) (*rbacv1.RoleBinding, error) {
	return k.typed.RbacV1().RoleBindings(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (k kubeRBACSyncClient) CreateRoleBinding(ctx context.Context, namespace string, rb *rbacv1.RoleBinding) error {
	_, err := k.typed.RbacV1().RoleBindings(namespace).Create(ctx, rb, metav1.CreateOptions{})
	return err
}

// SyncOnce reconciles the fixed binding into every managed wp-* namespace,
// skipping the agent's own namespace (covered by the chart's own-ns
// RoleBinding) and terminating namespaces. Idempotent: matching bindings are
// left alone, a mismatched one is reported (roleRef is immutable — the
// operator must resolve it), and AlreadyExists is treated as success.
func SyncOnce(ctx context.Context, client RBACSyncClient, cfg RBACSyncConfig) (created int, err error) {
	if cerr := cfg.validate(); cerr != nil {
		return 0, cerr
	}
	namespaces, err := client.ListNamespaces(ctx)
	if err != nil {
		return 0, fmt.Errorf("rbacsync: list namespaces: %w", err)
	}
	var errs []error
	for i := range namespaces {
		ns := namespaces[i].Name
		if ns == cfg.AgentNamespace || !cfg.managed(ns) || namespaces[i].DeletionTimestamp != nil {
			continue
		}
		want := DesiredRoleBinding(cfg, ns)
		existing, gerr := client.GetRoleBinding(ctx, ns, want.Name)
		switch {
		case gerr == nil:
			if !roleBindingMatches(existing, want) {
				errs = append(errs, fmt.Errorf("rbacsync: rolebinding %s/%s exists with a different roleRef or subjects", ns, want.Name))
			}
			continue
		case !apierrors.IsNotFound(gerr):
			errs = append(errs, fmt.Errorf("rbacsync: get rolebinding %s/%s: %w", ns, want.Name, gerr))
			continue
		}
		if cerr := client.CreateRoleBinding(ctx, ns, want); cerr != nil {
			if apierrors.IsAlreadyExists(cerr) {
				continue
			}
			errs = append(errs, fmt.Errorf("rbacsync: create rolebinding %s/%s: %w", ns, want.Name, cerr))
			continue
		}
		created++
		slog.Info("rolebinding created", "namespace", ns, "name", want.Name)
	}
	return created, errors.Join(errs...)
}

// RunRBACSync runs SyncOnce immediately and then every interval until ctx is
// done. Per-pass errors are logged and retried; the loop never exits on them.
func RunRBACSync(ctx context.Context, typed kubernetes.Interface, cfg RBACSyncConfig, interval time.Duration) error {
	return runRBACSync(ctx, kubeRBACSyncClient{typed: typed}, cfg, interval)
}

func runRBACSync(ctx context.Context, client RBACSyncClient, cfg RBACSyncConfig, interval time.Duration) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := SyncOnce(ctx, client, cfg); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Error("rbac sync pass failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
