package agentfleet

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
)

const GroupName = "agents.weftplane.io"

var GroupVersion = schema.GroupVersion{Group: GroupName, Version: "v1alpha1"}

var (
	Scheme             = runtime.NewScheme()
	Codecs             = serializer.NewCodecFactory(Scheme)
	ParameterCodec     = runtime.NewParameterCodec(Scheme)
	localSchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)
	AddToScheme        = localSchemeBuilder.AddToScheme
)

func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &AgentFleet{}, &AgentFleetList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

// The package scheme backs the package codecs — unlike generated clientsets
// there is no aggregate scheme to defer to, so populate it eagerly.
func init() {
	if err := localSchemeBuilder.AddToScheme(Scheme); err != nil {
		panic(err)
	}
}
