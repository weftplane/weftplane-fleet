// Package agentfleet holds the hand-written AgentFleet API types (group
// agents.weftplane.io, v1alpha1) and their typed client. The schema is owned
// by weftplane-operator (design-operator §4.7); the CRD YAML is vendored
// byte-identical into charts/fleet/crds. No codegen, no controller-runtime —
// the fleet controller is the sole writer of .status (S4 ruling A).
package agentfleet

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SecretKeyRef targets a key of a Secret in the same namespace.
type SecretKeyRef struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// ValueSource is plain data or a secret reference — never a literal secret
// (D10): exactly one of the two sources must be set.
type ValueSource struct {
	Value        string        `json:"value,omitempty"`
	SecretKeyRef *SecretKeyRef `json:"secretKeyRef,omitempty"`
}

// LocalObjectRef names an object in the same namespace.
type LocalObjectRef struct {
	Name string `json:"name"`
}

// ClusterOverride patches values for one cluster (§4.7).
type ClusterOverride struct {
	ClusterName string                 `json:"clusterName"`
	Values      map[string]ValueSource `json:"values,omitempty"`
}

// RolloutStep is one strategy step (§4.7).
type RolloutStep struct {
	TargetPercent int32  `json:"targetPercent"`
	PauseDuration string `json:"pauseDuration,omitempty"`
}

// RolloutStrategy selects the placement rollout shape (§4.7).
type RolloutStrategy struct {
	Type  string        `json:"type,omitempty"`
	Steps []RolloutStep `json:"steps,omitempty"`
}

// Placement is the multi-cluster placement spec (§4.7).
type Placement struct {
	ClusterSelector *metav1.LabelSelector `json:"clusterSelector,omitempty"`
	Overrides       []ClusterOverride     `json:"overrides,omitempty"`
	Strategy        *RolloutStrategy      `json:"strategy,omitempty"`
}

// AgentFleetSpec is the placement spec (§4.7).
type AgentFleetSpec struct {
	ReleaseRef LocalObjectRef `json:"releaseRef"`
	Placement  Placement      `json:"placement"`
}

// StatusCommon is the observedGeneration + conditions preamble shared by
// statuses (§4.0).
type StatusCommon struct {
	ObservedGeneration int64              `json:"observedGeneration"`
	DecisionID         string             `json:"decisionId,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// PerClusterStatus records per-cluster placement state (§4.7).
type PerClusterStatus struct {
	Cluster    string             `json:"cluster"`
	Revision   int64              `json:"revision"`
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AgentFleetStatus is written by Fleet (C7) (§4.7).
type AgentFleetStatus struct {
	StatusCommon `json:",inline"`
	PerCluster   []PerClusterStatus `json:"perCluster,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,path=agentfleets,singular=agentfleet

// AgentFleet is schema only: placement logic, rollout, and status are Fleet's
// (C7). The Operator merely honors the final per-cluster manifests Fleet
// produces (§4.7, §3.5).
type AgentFleet struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   AgentFleetSpec   `json:"spec"`
	Status AgentFleetStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// AgentFleetList contains a list of AgentFleet.
type AgentFleetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentFleet `json:"items"`
}
