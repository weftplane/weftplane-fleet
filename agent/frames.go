package agent

import (
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"google.golang.org/protobuf/types/known/structpb"
)

// structFromMap wraps a plain map as the Struct envelope field of a frame.
func structFromMap(env map[string]any) *structpb.Struct {
	s, err := structpb.NewStruct(env)
	if err != nil {
		// Envelope fields are built here and are always protojson-safe; a
		// failure would be a programming error, so degrade to a minimal
		// valid envelope rather than drop the frame.
		s, _ = structpb.NewStruct(map[string]any{"specversion": "1.0", "type": envelope.TypeAgentHeartbeat})
	}
	return s
}

// structToMap unwraps the envelope Struct for the S1.3 intake checks.
func structToMap(s interface{ AsMap() map[string]any }) map[string]any {
	if s == nil {
		return map[string]any{}
	}
	return s.AsMap()
}
