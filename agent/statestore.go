package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// MemStore is an in-memory StateStore for tests.
type MemStore struct {
	mu sync.Mutex
	st *State
}

func NewMemStore() *MemStore { return &MemStore{} }

func (m *MemStore) Load(_ context.Context) (*State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.st, nil
}

func (m *MemStore) Save(_ context.Context, s *State) error {
	cp := *s
	m.mu.Lock()
	m.st = &cp
	m.mu.Unlock()
	return nil
}

const stateKey = "state.json"

// ConfigMapStore persists State as JSON in a ConfigMap in the agent's own
// namespace (§3.4.4: ≤ 256 KiB; the state is the crash-recovery source).
type ConfigMapStore struct {
	Client    typedClient
	Namespace string
	Name      string
}

// typedClient is the minimal kube surface the store needs — kept as an
// interface so tests can substitute.
type typedClient interface {
	GetConfigMap(ctx context.Context, ns, name string) (*corev1.ConfigMap, error)
	Apply(ctx context.Context, cm *corev1.ConfigMap) error
}

func (c *ConfigMapStore) Load(ctx context.Context) (*State, error) {
	cm, err := c.Client.GetConfigMap(ctx, c.Namespace, c.Name)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw, ok := cm.Data[stateKey]
	if !ok {
		return nil, nil
	}
	var st State
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, fmt.Errorf("agent state unmarshal: %w", err)
	}
	return &st, nil
}

func (c *ConfigMapStore) Save(ctx context.Context, s *State) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if len(raw) > 256<<10 {
		return fmt.Errorf("agent state %d bytes exceeds the 256 KiB ConfigMap bound (§3.4.4)", len(raw))
	}
	cm := &corev1.ConfigMap{}
	cm.Name = c.Name
	cm.Namespace = c.Namespace
	cm.Data = map[string]string{stateKey: string(raw)}
	return c.Client.Apply(ctx, cm)
}
