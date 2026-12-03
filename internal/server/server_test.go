package server

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	fleetv1 "github.com/weftplane/weftplane-fleet/internal/fleetinternalv1"
)

func TestStatusIngestRejectsMalformedRelays(t *testing.T) {
	cases := []struct {
		name string
		req  *connect.Request[fleetv1.StatusReportRequest]
		want connect.Code
	}{
		{
			name: "empty cluster identity",
			req:  connect.NewRequest(&fleetv1.StatusReportRequest{Report: &controlstreamv1.StatusReport{AgentVersion: "v1"}}),
			want: connect.CodeInvalidArgument,
		},
		{
			name: "nil report",
			req:  connect.NewRequest(&fleetv1.StatusReportRequest{Cluster: "c1"}),
			want: connect.CodeInvalidArgument,
		},
		{
			name: "empty agent version",
			req:  connect.NewRequest(&fleetv1.StatusReportRequest{Cluster: "c1", Report: &controlstreamv1.StatusReport{}}),
			want: connect.CodeInvalidArgument,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sunk := false
			s := &StatusIngestServer{Sink: func(string, *controlstreamv1.StatusReport) error { sunk = true; return nil }}
			_, err := s.Report(context.Background(), tc.req)
			if err == nil {
				t.Fatal("malformed relay accepted")
			}
			var cerr *connect.Error
			if !errors.As(err, &cerr) || cerr.Code() != tc.want {
				t.Fatalf("code = %v, want %v", err, tc.want)
			}
			if sunk {
				t.Fatal("sink invoked for a malformed relay")
			}
		})
	}
}

func TestStatusIngestFansInToSink(t *testing.T) {
	var got struct {
		cluster string
		report  *controlstreamv1.StatusReport
	}
	s := &StatusIngestServer{Sink: func(c string, r *controlstreamv1.StatusReport) error {
		got.cluster, got.report = c, r
		return nil
	}}
	if _, err := s.Report(context.Background(), connect.NewRequest(&fleetv1.StatusReportRequest{
		Cluster: "c1",
		Report:  &controlstreamv1.StatusReport{AgentVersion: "v1", AppliedFleetRevision: 7},
	})); err != nil {
		t.Fatal(err)
	}
	if got.cluster != "c1" || got.report.AppliedFleetRevision != 7 {
		t.Fatalf("sink got %+v / %+v", got.cluster, got.report)
	}
}

func TestStatusIngestSinkErrorIsFailedPrecondition(t *testing.T) {
	s := &StatusIngestServer{Sink: func(string, *controlstreamv1.StatusReport) error {
		return errors.New("status write conflict")
	}}
	_, err := s.Report(context.Background(), connect.NewRequest(&fleetv1.StatusReportRequest{
		Cluster: "c1", Report: &controlstreamv1.StatusReport{AgentVersion: "v1"},
	}))
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v, want %v", err, connect.CodeFailedPrecondition)
	}
}
