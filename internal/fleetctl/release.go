package fleetctl

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// digestShape guards the pinned-artifact rule (§5.1 rule 1) at the read
// boundary: the CRD CEL validates it at write time; the reader re-checks
// because the projection feeds the digest-set that agents verify against.
var digestShape = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

// ReleaseReader fetches the source release and its referents as canonical
// CR maps. It reads with the fleet SA's §7.2 verb set (get on agentreleases,
// agentdefinitions, agentskills, agentprompts) — never secrets.
type ReleaseReader struct {
	client rest.Interface
}

func NewReleaseReader(c *rest.Config) (*ReleaseReader, error) {
	config := rest.CopyConfig(c)
	gv := agentfleet.GroupVersion
	config.GroupVersion = &gv
	config.APIPath = "/apis"
	config.ContentType = runtime.ContentTypeJSON
	config.NegotiatedSerializer = agentfleet.Codecs.WithoutConversion()
	client, err := rest.RESTClientFor(config)
	if err != nil {
		return nil, err
	}
	return &ReleaseReader{client: client}, nil
}

// Projection is the placement.Source input distilled from the source
// release: the pinned digest, the runtime adapter, and the raw values map
// (Compose's deep merge preserves the ValueSource shape — secretKeyRef
// survives verbatim).
type Projection struct {
	Digest  string
	Adapter string
	Values  map[string]any
}

// Fetch returns (srcSet, projection, error). The srcSet carries the
// AgentRelease plus its referents (definition, its skills/prompts) — the
// set the agent SSA-applies, digest-set-verified.
func (r *ReleaseReader) Fetch(ctx context.Context, ns, name string) (render.Set, Projection, error) {
	rel, err := r.get(ctx, ns, "agentreleases", name)
	if err != nil {
		return nil, Projection{}, fmt.Errorf("source release %s/%s: %w", ns, name, err)
	}
	spec, _ := rel["spec"].(map[string]any)
	artifact, _ := spec["artifact"].(map[string]any)
	digest, _ := artifact["digest"].(string)
	if !digestShape.MatchString(digest) {
		return nil, Projection{}, fmt.Errorf("source release %s/%s: spec.artifact.digest is not a sha256 digest", ns, name)
	}
	set := render.Set{rel}

	proj := Projection{Digest: digest}
	if defRef, _ := spec["definitionRef"].(map[string]any); defRef != nil {
		defName, _ := defRef["name"].(string)
		def, err := r.get(ctx, ns, "agentdefinitions", defName)
		if err != nil {
			return nil, Projection{}, fmt.Errorf("referent definition %q: %w", defName, err)
		}
		set = append(set, def)
		for _, item := range pinnedRefs(def["skills"]) {
			cr, err := r.get(ctx, ns, "agentskills", item)
			if err != nil {
				return nil, Projection{}, fmt.Errorf("referent skill %q: %w", item, err)
			}
			set = append(set, cr)
		}
		for _, item := range pinnedRefs(def["prompts"]) {
			cr, err := r.get(ctx, ns, "agentprompts", item)
			if err != nil {
				return nil, Projection{}, fmt.Errorf("referent prompt %q: %w", item, err)
			}
			set = append(set, cr)
		}
	}
	if rt, ok := spec["runtime"].(map[string]any); ok {
		proj.Adapter, _ = rt["adapter"].(string)
	}
	proj.Values = rawMap(spec["values"])
	set.Sort()
	return set, proj, nil
}

// WorkspaceMarker reads the Core-owned workspace marker from the source
// AgentRelease metadata without fetching its referents. present reports
// whether the annotation key exists; callers validate its UUID shape.
func (r *ReleaseReader) WorkspaceMarker(ctx context.Context, ns, name string) (value string, present bool, err error) {
	if name == "" {
		return "", false, nil
	}
	rel, err := r.get(ctx, ns, "agentreleases", name)
	if err != nil {
		return "", false, err
	}
	md, _ := rel["metadata"].(map[string]any)
	anns, _ := md["annotations"].(map[string]any)
	raw, ok := anns[WorkspaceAnnotation]
	if !ok {
		return "", false, nil
	}
	value, _ = raw.(string)
	return value, true, nil
}

func (r *ReleaseReader) get(ctx context.Context, ns, resource, name string) (render.CR, error) {
	if name == "" {
		return nil, fmt.Errorf("empty %s name", resource)
	}
	raw, err := r.client.Get().
		Namespace(ns).
		Resource(resource).
		Name(name).
		VersionedParams(&metav1.GetOptions{}, agentfleet.ParameterCodec).
		Do(ctx).
		Raw()
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("decode %s/%s/%s: %w", ns, resource, name, err)
	}
	return m, nil
}

// pinnedRefs extracts the names of a PinnedRef list (§4.1: {ref: {name,
// digest}}) from an unstructured CR section.
func pinnedRefs(section any) []string {
	items, _ := section.([]any)
	var out []string
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		ref, _ := m["ref"].(map[string]any)
		n, _ := ref["name"].(string)
		if n != "" {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func rawMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	if m == nil {
		return map[string]any{}
	}
	return m
}
