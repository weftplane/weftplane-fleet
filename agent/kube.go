package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/weftplane/weftplane-fleet/internal/render"
)

// FieldManager is the agent's SSA identity (§3.4.3).
const FieldManager = "weftplane-agent"

// KubeClients bundles the client-go surfaces the agent uses. Built from
// in-cluster config or the KUBECONFIG rules (clientcmd).
type KubeClients struct {
	Dynamic dynamic.Interface
	Mapper  meta.RESTMapper
	Typed   kubernetes.Interface
}

func NewKubeClients(kubeconfig string) (*KubeClients, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	// Bound discovery + every request: a cold DeferredDiscoveryRESTMapper
	// fires discovery calls with no other timeout, and a black-holed apiserver
	// would otherwise stall the collect path past the 5s emit budget. The
	// agent never watches on this clientset, so a client timeout is safe here.
	cfg.Timeout = 10 * time.Second
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, err
	}
	typed, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &KubeClients{
		Dynamic: dyn,
		Mapper:  restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(disc)),
		Typed:   typed,
	}, nil
}

// KubeApplier is the production Applier: SSA with field manager
// weftplane-agent, pruning objects the previous revision applied that the new
// one removes (§3.4.3). prev carries the prior applied keys (State.AppliedSet).
type KubeApplier struct {
	Clients *KubeClients
	Prev    []string
}

func (k *KubeApplier) ApplySet(ctx context.Context, crs []render.CR, revision uint64) ([]string, error) {
	var applied []string
	for _, cr := range crs {
		// Never strip the fleet-revision annotation: ensure it is present at
		// the delivered revision (Fleet is the writer; the agent maintains it,
		// §5.6 writer/reader contract).
		if err := cr.StampRevision(revision); err != nil {
			return nil, err
		}
		gvr, ns, name, err := k.locate(cr)
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(map[string]any(cr))
		if err != nil {
			return nil, err
		}
		nsable := k.Clients.Dynamic.Resource(gvr)
		var ri dynamic.ResourceInterface = nsable
		if ns != "" {
			ri = nsable.Namespace(ns)
		}
		if _, err := ri.Patch(ctx, name, types.ApplyPatchType, data, metav1.PatchOptions{
			FieldManager: FieldManager,
			Force:        boolPtr(true),
		}); err != nil {
			return applied, fmt.Errorf("ssa apply %s: %w", cr.Key(), err)
		}
		applied = append(applied, cr.Key())
	}
	k.prune(ctx, applied)
	return applied, nil
}

// prune deletes previously applied objects absent from the new revision —
// full-object deletion, never annotation-stripping (§7.4).
func (k *KubeApplier) prune(ctx context.Context, applied []string) {
	keep := map[string]bool{}
	for _, a := range applied {
		keep[a] = true
	}
	for _, prev := range k.Prev {
		if keep[prev] {
			continue
		}
		group, kind, ns, name := parseKey(prev)
		gvr, err := k.Clients.Mapper.RESTMapping(schema.GroupKind{Group: group, Kind: kind})
		if err != nil {
			continue
		}
		nsable := k.Clients.Dynamic.Resource(gvr.Resource)
		var ri dynamic.ResourceInterface = nsable
		if ns != "" {
			ri = nsable.Namespace(ns)
		}
		if err := ri.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			continue
		}
	}
}

// locate resolves a CR to its GVR + namespace + name via the RESTMapper.
func (k *KubeApplier) locate(cr render.CR) (schema.GroupVersionResource, string, string, error) {
	group, kind := cr.GVK()
	meta_, _ := cr["metadata"].(map[string]any)
	ns, _ := meta_["namespace"].(string)
	name, _ := meta_["name"].(string)
	mapping, err := k.Clients.Mapper.RESTMapping(schema.GroupKind{Group: group, Kind: kind})
	if err != nil {
		return schema.GroupVersionResource{}, ns, name, fmt.Errorf("no mapping for %s: %w", cr.Key(), err)
	}
	return mapping.Resource, ns, name, nil
}

// parseKey splits "group/kind/namespace/name".
func parseKey(key string) (group, kind, ns, name string) {
	parts := strings.SplitN(key, "/", 4)
	if len(parts) == 4 {
		return parts[0], parts[1], parts[2], parts[3]
	}
	return "", "", "", key
}

// KubeConfigMapStore is the typedClient for ConfigMapStore.
type KubeConfigMapStore struct{ Typed kubernetes.Interface }

func (k *KubeConfigMapStore) GetConfigMap(ctx context.Context, ns, name string) (*corev1.ConfigMap, error) {
	return k.Typed.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
}

func (k *KubeConfigMapStore) Apply(ctx context.Context, cm *corev1.ConfigMap) error {
	// Apply-patch requires a fully-typed object: a decoded ConfigMap carries
	// no TypeMeta, and the server rejects the patch as "invalid object type".
	cm = cm.DeepCopy()
	cm.TypeMeta = metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"}
	data, err := json.Marshal(cm)
	if err != nil {
		return err
	}
	_, err = k.Typed.CoreV1().ConfigMaps(cm.Namespace).Patch(ctx, cm.Name, types.ApplyPatchType, data, metav1.PatchOptions{
		FieldManager: FieldManager,
		Force:        boolPtr(true),
	})
	return err
}

// KubeLogStreamer implements LogStreamer over pods/log — the caller
// has already enforced the wp-* scope; chunks carry byte offsets for
// Last-Event-ID replay (§5.7.4).
type KubeLogStreamer struct {
	Typed     kubernetes.Interface
	ChunkSize int
}

func (k *KubeLogStreamer) Stream(ctx context.Context, namespace, pod, since string, tailLines int64, send func(uint64, []byte, bool) error) error {
	opts := &corev1.PodLogOptions{TailLines: &tailLines}
	if since != "" {
		if t, err := time.Parse(time.RFC3339, since); err == nil {
			opts.SinceTime = &metav1.Time{Time: t}
		}
	}
	req := k.Typed.CoreV1().Pods(namespace).GetLogs(pod, opts)
	rc, err := req.Stream(ctx)
	if err != nil {
		return err
	}
	defer rc.Close()
	size := int64(k.ChunkSize)
	if size <= 0 {
		size = 64 << 10
	}
	var offset uint64
	buf := make([]byte, size)
	for {
		n, err := rc.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			offset += uint64(n)
			if err := send(offset, chunk, true); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func boolPtr(b bool) *bool { return &b }
