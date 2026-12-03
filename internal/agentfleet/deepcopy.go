package agentfleet

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Hand-written deep copies (no controller-gen in this repo). Field-for-value
// types copy; only pointers/maps/slices recurse.

func deepCopyConditions(in []metav1.Condition) []metav1.Condition {
	if in == nil {
		return nil
	}
	out := make([]metav1.Condition, len(in))
	copy(out, in)
	return out
}

func (in *SecretKeyRef) DeepCopyInto(out *SecretKeyRef) { *out = *in }

func (in *ValueSource) DeepCopyInto(out *ValueSource) {
	*out = *in
	if in.SecretKeyRef != nil {
		skr := new(SecretKeyRef)
		in.SecretKeyRef.DeepCopyInto(skr)
		out.SecretKeyRef = skr
	}
}

func (in *ClusterOverride) DeepCopyInto(out *ClusterOverride) {
	*out = *in
	if in.Values != nil {
		out.Values = make(map[string]ValueSource, len(in.Values))
		for k, v := range in.Values {
			var vs ValueSource
			v.DeepCopyInto(&vs)
			out.Values[k] = vs
		}
	}
}

func (in *RolloutStep) DeepCopyInto(out *RolloutStep) { *out = *in }

func (in *RolloutStrategy) DeepCopyInto(out *RolloutStrategy) {
	*out = *in
	if in.Steps != nil {
		out.Steps = make([]RolloutStep, len(in.Steps))
		for i := range in.Steps {
			in.Steps[i].DeepCopyInto(&out.Steps[i])
		}
	}
}

func (in *Placement) DeepCopyInto(out *Placement) {
	*out = *in
	if in.ClusterSelector != nil {
		cs := new(metav1.LabelSelector)
		in.ClusterSelector.DeepCopyInto(cs)
		out.ClusterSelector = cs
	}
	if in.Overrides != nil {
		out.Overrides = make([]ClusterOverride, len(in.Overrides))
		for i := range in.Overrides {
			in.Overrides[i].DeepCopyInto(&out.Overrides[i])
		}
	}
	if in.Strategy != nil {
		rs := new(RolloutStrategy)
		in.Strategy.DeepCopyInto(rs)
		out.Strategy = rs
	}
}

func (in *AgentFleetSpec) DeepCopyInto(out *AgentFleetSpec) {
	*out = *in
	in.Placement.DeepCopyInto(&out.Placement)
}

func (in *PerClusterStatus) DeepCopyInto(out *PerClusterStatus) {
	*out = *in
	out.Conditions = deepCopyConditions(in.Conditions)
}

func (in *AgentFleetStatus) DeepCopyInto(out *AgentFleetStatus) {
	*out = *in
	out.StatusCommon.Conditions = deepCopyConditions(in.StatusCommon.Conditions)
	if in.PerCluster != nil {
		out.PerCluster = make([]PerClusterStatus, len(in.PerCluster))
		for i := range in.PerCluster {
			in.PerCluster[i].DeepCopyInto(&out.PerCluster[i])
		}
	}
}

func (in *AgentFleet) DeepCopyInto(out *AgentFleet) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

func (in *AgentFleet) DeepCopy() *AgentFleet {
	out := new(AgentFleet)
	in.DeepCopyInto(out)
	return out
}

func (in *AgentFleet) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}

func (in *AgentFleetList) DeepCopyInto(out *AgentFleetList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]AgentFleet, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *AgentFleetList) DeepCopy() *AgentFleetList {
	out := new(AgentFleetList)
	in.DeepCopyInto(out)
	return out
}

func (in *AgentFleetList) DeepCopyObject() runtime.Object {
	return in.DeepCopy()
}
