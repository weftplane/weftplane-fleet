// Package render produces the deterministic per-cluster CR set: canonical
// YAML (sorted keys, no timestamps), the canonical digest-set
// (design-operator §5.5), and the gzipped manifest_set bytes carried by
// DesiredState. Rendering is a pure function: same inputs ⇒ byte-identical
// output.
package render

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"go.yaml.in/yaml/v3"
)

// CR is one Kubernetes object in unstructured (JSON-map) form.
type CR map[string]any

// FleetRevisionAnnotation is written by the agent's SSA on every apply and
// never stripped (§5.6 writer/reader contract with the workload Operator).
const FleetRevisionAnnotation = "agents.weftplane.io/fleet-revision"

// GVK extracts group and kind from apiVersion/kind.
func (c CR) GVK() (group, kind string) {
	av, _ := c["apiVersion"].(string)
	k, _ := c["kind"].(string)
	for i := len(av) - 1; i >= 0; i-- {
		if av[i] == '/' {
			return av[:i], k
		}
	}
	return "", k // core group
}

// Key returns group/kind/namespace/name — the digest-set sort and identity key.
func (c CR) Key() string {
	group, kind := c.GVK()
	ns, _ := c["metadata"].(map[string]any)["namespace"].(string)
	name, _ := c["metadata"].(map[string]any)["name"].(string)
	return group + "/" + kind + "/" + ns + "/" + name
}

// CanonicalYAML returns the sorted-key YAML serialization of c.
// yaml.v3 emits map keys in sorted order, so the bytes are deterministic for
// identical input maps.
func (c CR) CanonicalYAML() ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(map[string]any(c)); err != nil {
		return nil, fmt.Errorf("canonical yaml: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Set is a collection of CRs; canonical order is by GVK+name.
type Set []CR

// Sort orders s in place by group/kind/namespace/name.
func (s Set) Sort() {
	sort.Slice(s, func(i, j int) bool { return s[i].Key() < s[j].Key() })
}

// StampRevision sets the fleet-revision annotation on c.
func (c CR) StampRevision(revision uint64) error {
	meta, ok := c["metadata"].(map[string]any)
	if !ok {
		return fmt.Errorf("CR %v has no metadata object", c.Key())
	}
	ann, ok := meta["annotations"].(map[string]any)
	if !ok {
		ann = map[string]any{}
		meta["annotations"] = ann
	}
	ann[FleetRevisionAnnotation] = fmt.Sprintf("%d", revision)
	return nil
}

// Manifest renders the canonical YAML stream of s (sorted by GVK+name,
// documents separated by ---) and gzips it — the DesiredState.manifest_set
// bytes.
func Manifest(s Set) ([]byte, error) {
	cp := make(Set, len(s))
	copy(cp, s)
	cp.Sort()

	var yamlBuf bytes.Buffer
	for i, cr := range cp {
		if i > 0 {
			yamlBuf.WriteString("---\n")
		}
		b, err := cr.CanonicalYAML()
		if err != nil {
			return nil, err
		}
		yamlBuf.Write(b)
	}
	return gzipBytes(yamlBuf.Bytes())
}

// DigestSet returns the canonical digest-set of s (design-operator §5.5):
// SHA-256 over the canonical serialization of each CR, sorted by GVK+name,
// joined. Entry form: <group>/<kind>/<namespace>/<name>:<hex>, newline-joined.
// This is what is signed and what the ack confirms.
func DigestSet(s Set) (string, error) {
	type entry struct {
		key  string
		dgst string
	}
	entries := make([]entry, 0, len(s))
	for _, cr := range s {
		b, err := cr.CanonicalYAML()
		if err != nil {
			return "", err
		}
		sum := sha256.Sum256(b)
		entries = append(entries, entry{key: cr.Key(), dgst: hex.EncodeToString(sum[:])})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
	var buf bytes.Buffer
	for i, e := range entries {
		if i > 0 {
			buf.WriteByte('\n')
		}
		buf.WriteString(e.key)
		buf.WriteByte(':')
		buf.WriteString(e.dgst)
	}
	return buf.String(), nil
}
