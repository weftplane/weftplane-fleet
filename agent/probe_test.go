package agent

import (
	"context"
	"errors"
	"testing"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type fakeWebhookGetter struct {
	vwc *admissionv1.ValidatingWebhookConfiguration
	err error
}

func (f fakeWebhookGetter) Get(context.Context, string, metav1.GetOptions) (*admissionv1.ValidatingWebhookConfiguration, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.vwc, nil
}

func TestDefenseProbe(t *testing.T) {
	ctx := context.Background()
	found := &admissionv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:        DefenseProbeWebhookName,
			Annotations: map[string]string{DefenseProbeOwnerAnnotation: DefenseProbeOwner},
		},
	}
	cases := []struct {
		name       string
		probe      *DefenseProbe
		wantStatus string
		wantReason string
	}{
		{"present", &DefenseProbe{Getter: fakeWebhookGetter{vwc: found}}, "True", "PolicyEnforcementPresent"},
		{"absent", &DefenseProbe{Getter: fakeWebhookGetter{err: apierrors.NewNotFound(schema.GroupResource{Group: "admissionregistration.k8s.io", Resource: "validatingwebhookconfigurations"}, DefenseProbeWebhookName)}}, "False", "PolicyEnforcementAbsent"},
		{"wrong owner", &DefenseProbe{Getter: fakeWebhookGetter{vwc: &admissionv1.ValidatingWebhookConfiguration{ObjectMeta: metav1.ObjectMeta{Name: DefenseProbeWebhookName, Annotations: map[string]string{DefenseProbeOwnerAnnotation: "other"}}}}}, "False", "PolicyOwnerMismatch"},
		{"read error", &DefenseProbe{Getter: fakeWebhookGetter{err: errors.New("api down")}}, "Unknown", "PolicyProbeFailed"},
		{"no client", &DefenseProbe{}, "Unknown", "PolicyProbeFailed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snap := tc.probe.Probe(ctx)
			if snap.GetType() != "PolicyEnforced" || snap.GetStatus() != tc.wantStatus || snap.GetReason() != tc.wantReason {
				t.Fatalf("probe = %+v, want PolicyEnforced %s/%s", snap, tc.wantStatus, tc.wantReason)
			}
		})
	}
}

func TestSendStatusDefenseProbeAndCapabilitiesHealthy(t *testing.T) {
	ctx := context.Background()
	present := &DefenseProbe{Getter: fakeWebhookGetter{vwc: &admissionv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: DefenseProbeWebhookName, Annotations: map[string]string{DefenseProbeOwnerAnnotation: DefenseProbeOwner}},
	}}}

	s := &Streamer{cfg: Config{AgentVersion: "test", Capabilities: []string{"log-proxy", "defense-probe", "policy-snapshot"}}, state: &State{}, applier: &recordingApplier{}}
	s.SetDefenseProbe(present)
	conn := &recordingConn{}
	if err := s.sendStatus(ctx, conn); err != nil {
		t.Fatal(err)
	}
	st := conn.frames[0].GetStatus()
	conds := st.GetConditions()
	if len(conds) != 1 || conds[0].GetType() != "PolicyEnforced" || conds[0].GetStatus() != "True" {
		t.Fatalf("conditions at rev 0 = %+v, want PolicyEnforced True from probe", conds)
	}
	if got := st.GetCapabilitiesHealthy(); len(got) != 1 || got[0] != "defense-probe" {
		t.Fatalf("capabilities_healthy = %v, want [defense-probe] (no log streamer, policy-snapshot unimplemented)", got)
	}

	// Applied revision: Verified + probe, both relayed.
	s.setApplied(7, nil)
	conn2 := &recordingConn{}
	if err := s.sendStatus(ctx, conn2); err != nil {
		t.Fatal(err)
	}
	conds = conn2.frames[0].GetStatus().GetConditions()
	if len(conds) != 2 || conds[0].GetType() != "Verified" || conds[1].GetType() != "PolicyEnforced" {
		t.Fatalf("conditions at rev 7 = %+v", conds)
	}

	// A failed probe read reports Unknown and is not healthy.
	failing := &DefenseProbe{Getter: fakeWebhookGetter{err: errors.New("api down")}}
	s.SetDefenseProbe(failing)
	conn3 := &recordingConn{}
	if err := s.sendStatus(ctx, conn3); err != nil {
		t.Fatal(err)
	}
	st3 := conn3.frames[0].GetStatus()
	if got := st3.GetConditions(); len(got) != 2 || got[1].GetStatus() != "Unknown" || got[1].GetReason() != "PolicyProbeFailed" {
		t.Fatalf("conditions on failed probe = %+v", got)
	}
	if got := st3.GetCapabilitiesHealthy(); len(got) != 0 {
		t.Fatalf("capabilities_healthy on failed probe = %v, want empty", got)
	}

	// Disabled probe: no PolicyEnforced condition and no healthy defense-probe.
	plain := &Streamer{cfg: Config{AgentVersion: "test", Capabilities: []string{"defense-probe"}}, state: &State{}, applier: &recordingApplier{}}
	conn4 := &recordingConn{}
	if err := plain.sendStatus(ctx, conn4); err != nil {
		t.Fatal(err)
	}
	st4 := conn4.frames[0].GetStatus()
	if st4.GetConditions() != nil || len(st4.GetCapabilitiesHealthy()) != 0 {
		t.Fatalf("disabled probe status = %+v, want no conditions/capabilities", st4)
	}
}

func TestParseCapabilities(t *testing.T) {
	got := ParseCapabilities(" log-proxy, defense-probe,,log-proxy , policy-snapshot ")
	want := []string{"log-proxy", "defense-probe", "policy-snapshot"}
	if len(got) != len(want) {
		t.Fatalf("ParseCapabilities = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ParseCapabilities = %v, want %v", got, want)
		}
	}
	if got := ParseCapabilities(""); len(got) != 0 {
		t.Fatalf("empty ParseCapabilities = %v", got)
	}
}
