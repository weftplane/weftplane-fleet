package fleetctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
)

// Eventer records warning Events on the AgentFleet (§3.3: aborts and
// unverified wave advances are evented; the generation rides in the note).
type Eventer struct {
	client rest.Interface
}

// maxEventGenerateName bounds the generateName prefix so the server's
// 5-char suffix keeps the final object name within the 253-char DNS limit
// (247 + the "-" separator + 5 = 253).
const maxEventGenerateName = 247

func NewEventer(c *rest.Config) (*Eventer, error) {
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
	return &Eventer{client: client}, nil
}

// Warn posts one events.k8s.io/v1 Event regarding the named AgentFleet.
// The body MUST carry metadata.generateName: the apiserver rejects a create
// on a collection whose object has no name identity (a nameless body is a
// 422, not a silent no-op). Reasons are CamelCase and invalid in names, so
// the generateName prefix is the fleet name; the server appends a unique
// suffix per event, so the prefix is bounded to keep the final name within
// the 253-char DNS limit.
func (e *Eventer) Warn(ctx context.Context, ns, fleetName, reason, note string) error {
	prefix := fleetName
	if len(prefix) > maxEventGenerateName {
		prefix = prefix[:maxEventGenerateName]
	}
	body, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"generateName": prefix + "-",
			"namespace":    ns,
		},
		"eventTime":           time.Now().UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
		"type":                "Warning",
		"reason":              reason,
		"note":                note,
		"reportingController": "weftplane-fleet",
		"regarding": map[string]any{
			"apiVersion": agentfleet.GroupVersion.String(),
			"kind":       "AgentFleet",
			"name":       fleetName,
			"namespace":  ns,
		},
	})
	if err != nil {
		return err
	}
	_, err = e.client.Post().
		AbsPath("/apis/events.k8s.io/v1", "namespaces", ns, "events").
		VersionedParams(&metav1.CreateOptions{}, agentfleet.ParameterCodec).
		Body(bytes.NewReader(body)).
		Do(ctx).
		Raw()
	if err != nil {
		return fmt.Errorf("event %s on %s/%s: %w", reason, ns, fleetName, err)
	}
	return nil
}

// event is the nil-safe warn used by the controller paths. Notes are
// truncated to the events API bound (untrusted strings flow in via reasons,
// annotations, and error text).
func (c *Controller) event(ctx context.Context, run *fleetRun, reason, note string) {
	if c.opts.Events == nil {
		return
	}
	if err := c.opts.Events.Warn(ctx, run.ns, run.name, reason, truncate(note, maxEventNote)); err != nil {
		// An event loss must never gate the rollout; the status write and
		// slog carry the same facts.
		slog.Warn("event post failed", "fleet", run.ns+"/"+run.name, "reason", reason, "err", err)
	}
}
