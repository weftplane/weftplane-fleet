// Package server serves the Fleet internal API on 9443 (design-fleet §5.9):
// ClusterRegistry (projection sync), DesiredState (delivery pull),
// StatusIngest (status fan-in).
// Caller identity is pinned to sa/core in-process (RequireCoreCaller, over
// the RequireAndVerifyClientCert listener); the NetworkPolicy remains
// defense-in-depth. Nothing else dials Fleet.
package server

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	fleetv1 "github.com/weftplane/weftplane-fleet/internal/fleetinternalv1"
	"github.com/weftplane/weftplane-fleet/internal/fleetinternalv1/fleetinternalv1connect"
	"github.com/weftplane/weftplane-fleet/internal/placement"
)

// ClusterRegistryServer wires Core lifecycle events into the placement
// projection. A revoke removes the cluster from placement and pauses its
// rollouts (§5.9).
type ClusterRegistryServer struct {
	Registry *placement.Registry
	// AfterUpdate, when set, persists the post-update projection (the state
	// ConfigMap). Persistence failures are logged by the hook, never failed
	// over the wire — the in-memory projection is already applied.
	AfterUpdate func()
}

func (s *ClusterRegistryServer) Update(_ context.Context, req *connect.Request[fleetv1.ClusterUpdate]) (*connect.Response[fleetv1.ClusterUpdateResponse], error) {
	u := req.Msg
	if u.Op == placement.OpResync && u.Cluster == "" {
		// Full dump form: single-entry resync is handled per-cluster below;
		// a whole-projection replace arrives as one Update per cluster
		// followed by an explicit Resync call per D-fleet-01.
		return &connect.Response[fleetv1.ClusterUpdateResponse]{Msg: &fleetv1.ClusterUpdateResponse{}}, nil
	}
	if err := s.Registry.Update(u.Op, u.Cluster, u.Labels, u.Status); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if s.AfterUpdate != nil {
		s.AfterUpdate()
	}
	return &connect.Response[fleetv1.ClusterUpdateResponse]{Msg: &fleetv1.ClusterUpdateResponse{}}, nil
}

// DesiredStateSource produces the deterministic per-cluster payload for
// delivery pull. Implemented by the controller from placement.Compose +
// the rollout tracker; GetCurrent must return identical bytes until the
// source generation changes (§5.9).
type DesiredStateSource interface {
	Current(cluster string) (revision uint64, manifest []byte, digestSet, signatureRef string, err error)
}

// DesiredStateServer is the delivery-pull endpoint (AMEND-fleet-2).
type DesiredStateServer struct{ Source DesiredStateSource }

func (s *DesiredStateServer) GetCurrent(_ context.Context, req *connect.Request[fleetv1.GetCurrentRequest]) (*connect.Response[fleetv1.GetCurrentResponse], error) {
	rev, manifest, digestSet, sigRef, err := s.Source.Current(req.Msg.Cluster)
	if err != nil {
		return nil, connect.NewError(connect.CodeNotFound, err)
	}
	return &connect.Response[fleetv1.GetCurrentResponse]{Msg: &fleetv1.GetCurrentResponse{
		Revision:     rev,
		ManifestSet:  manifest,
		DigestSet:    digestSet,
		SignatureRef: sigRef,
	}}, nil
}

// StatusSink consumes one relayed agent report; the controller writes
// AgentFleet.status.perCluster as sole writer. The cluster
// match is re-checked here: report.cluster must equal the relayed cert
// identity.
type StatusSink func(cluster string, report *controlstreamv1.StatusReport) error

// StatusIngestServer is the fan-in endpoint (AMEND-fleet-4).
type StatusIngestServer struct {
	Sink StatusSink
}

func (s *StatusIngestServer) Report(_ context.Context, req *connect.Request[fleetv1.StatusReportRequest]) (*connect.Response[fleetv1.StatusReportResponse], error) {
	r := req.Msg
	// Empty identity or payload is a malformed relay, never a silent 200
	// — the fan-in must not swallow it uncounted.
	if r.Cluster == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("cluster identity is required"))
	}
	if r.Report == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("report is required"))
	}
	if r.Report.AgentVersion == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("report agent_version is required"))
	}
	// The cert identity (r.Cluster) is authoritative; a relayed frame
	// claiming another cluster is refused (§5.9).
	if err := s.Sink(r.Cluster, r.Report); err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return &connect.Response[fleetv1.StatusReportResponse]{Msg: &fleetv1.StatusReportResponse{}}, nil
}

var (
	_ clusterRegistryHandler = (*ClusterRegistryServer)(nil)
	_ desiredStateHandler    = (*DesiredStateServer)(nil)
	_ statusIngestHandler    = (*StatusIngestServer)(nil)
)

// handler interfaces mirror the generated ones so the wire-up cannot drift.
type (
	clusterRegistryHandler = fleetinternalv1connect.ClusterRegistryHandler
	desiredStateHandler    = fleetinternalv1connect.DesiredStateHandler
	statusIngestHandler    = fleetinternalv1connect.StatusIngestHandler
)
