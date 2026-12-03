package agentfleet

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
)

// Interface is the structured client for the AgentFleet kind (S4 ruling A:
// client-go typed client, no controller-runtime).
type Interface interface {
	AgentFleets(namespace string) AgentFleetInterface
}

// AgentFleetInterface is the verb set the wave loop needs (§7.2): read +
// status writes. Create/Delete are intentionally absent — placement inputs
// are Core-routed (S-op-2.6).
type AgentFleetInterface interface {
	Get(ctx context.Context, name string, opts metav1.GetOptions) (*AgentFleet, error)
	List(ctx context.Context, opts metav1.ListOptions) (*AgentFleetList, error)
	Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
	Update(ctx context.Context, agentFleet *AgentFleet, opts metav1.UpdateOptions) (*AgentFleet, error)
	UpdateStatus(ctx context.Context, agentFleet *AgentFleet, opts metav1.UpdateOptions) (*AgentFleet, error)
	Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*AgentFleet, error)
}

// Clientset serves the group. It is cheap to construct and safe for
// concurrent use.
type Clientset struct {
	agentFleets rest.Interface
}

// NewForConfig builds a client from a kubeconfig/in-cluster rest.Config.
func NewForConfig(c *rest.Config) (*Clientset, error) {
	config := rest.CopyConfig(c)
	config.GroupVersion = &GroupVersion
	config.APIPath = "/apis"
	config.ContentType = runtime.ContentTypeJSON
	config.NegotiatedSerializer = Codecs.WithoutConversion()
	restClient, err := rest.RESTClientFor(config)
	if err != nil {
		return nil, err
	}
	return &Clientset{agentFleets: restClient}, nil
}

// WatchConfig derives a watch-only config: identical transport settings but
// no client timeout — a rest.Config.Timeout applies to the whole http.Client
// and would kill an open watch stream every interval (INFO-A ruling). Pair
// with NewForConfig and use the resulting clientset only for Watch.
func WatchConfig(c *rest.Config) *rest.Config {
	w := rest.CopyConfig(c)
	w.Timeout = 0
	return w
}

// NewForRest builds a clientset over a caller-supplied RESTClient (tests,
// leader-scoped clients).
func NewForRest(r rest.Interface) *Clientset {
	return &Clientset{agentFleets: r}
}

func (c *Clientset) AgentFleets(namespace string) AgentFleetInterface {
	return &agentFleets{client: c.agentFleets, ns: namespace}
}

// agentFleets binds one namespace; empty ns lists cluster-wide.
type agentFleets struct {
	client rest.Interface
	ns     string
}

func (a *agentFleets) Get(ctx context.Context, name string, opts metav1.GetOptions) (*AgentFleet, error) {
	result := &AgentFleet{}
	err := a.client.Get().
		Namespace(a.ns).
		Resource("agentfleets").
		Name(name).
		VersionedParams(&opts, ParameterCodec).
		Do(ctx).
		Into(result)
	return result, err
}

func (a *agentFleets) List(ctx context.Context, opts metav1.ListOptions) (*AgentFleetList, error) {
	result := &AgentFleetList{}
	err := a.client.Get().
		Namespace(a.ns).
		Resource("agentfleets").
		VersionedParams(&opts, ParameterCodec).
		Do(ctx).
		Into(result)
	return result, err
}

func (a *agentFleets) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	return a.client.Get().
		Namespace(a.ns).
		Resource("agentfleets").
		VersionedParams(&opts, ParameterCodec).
		Watch(ctx)
}

func (a *agentFleets) Update(ctx context.Context, agentFleet *AgentFleet, opts metav1.UpdateOptions) (*AgentFleet, error) {
	result := &AgentFleet{}
	err := a.client.Put().
		Namespace(a.ns).
		Resource("agentfleets").
		Name(agentFleet.Name).
		VersionedParams(&opts, ParameterCodec).
		Body(agentFleet).
		Do(ctx).
		Into(result)
	return result, err
}

func (a *agentFleets) UpdateStatus(ctx context.Context, agentFleet *AgentFleet, opts metav1.UpdateOptions) (*AgentFleet, error) {
	result := &AgentFleet{}
	err := a.client.Put().
		Namespace(a.ns).
		Resource("agentfleets").
		Name(agentFleet.Name).
		VersionedParams(&opts, ParameterCodec).
		SubResource("status").
		Body(agentFleet).
		Do(ctx).
		Into(result)
	return result, err
}

func (a *agentFleets) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*AgentFleet, error) {
	result := &AgentFleet{}
	err := a.client.Patch(pt).
		Namespace(a.ns).
		Resource("agentfleets").
		Name(name).
		VersionedParams(&opts, ParameterCodec).
		SubResource(subresources...).
		Body(data).
		Do(ctx).
		Into(result)
	return result, err
}

// GVK is the fully-qualified kind, for callers that need it in unstructured
// form (e.g. SSA field ownership checks).
func GVK() schema.GroupVersionKind {
	return GroupVersion.WithKind("AgentFleet")
}
