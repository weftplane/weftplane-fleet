package render

import (
	"bytes"
	"fmt"
	"io"

	"go.yaml.in/yaml/v3"
)

// ParseManifest reverses Manifest: gunzip, split the YAML stream, decode
// each document into a CR. Used by the agent before verification and apply
// (F-fleet-3 step 3).
func ParseManifest(manifest []byte) (Set, error) {
	yamlBytes, err := Gunzip(manifest)
	if err != nil {
		return nil, fmt.Errorf("manifest gunzip: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(yamlBytes))
	var set Set
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("manifest yaml: %w", err)
		}
		if doc == nil {
			continue
		}
		set = append(set, CR(doc))
	}
	if len(set) == 0 {
		return nil, fmt.Errorf("manifest contains no documents")
	}
	return set, nil
}
