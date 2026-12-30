// weftplane-agent: the egress-only workload-cluster connector (design-fleet
// §3.4). Zero inbound ports; `probe` is an exec subcommand (no HTTP
// listener, §3.4.6).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/weftplane/weftplane-fleet/agent"
)

func main() {
	fs := flag.NewFlagSet("weftplane-agent", flag.ContinueOnError)
	hubEndpoint := fs.String("hub-endpoint", "", "hub endpoint host:9443 (required)")
	clusterName := fs.String("cluster-name", "", "cluster identity (required; must equal the bootstrap token's cluster)")
	tokenPath := fs.String("bootstrap-token-path", "/var/run/weftplane/bootstrap/token", "mounted one-time bootstrap token (kubelet resolves the Secret)")
	caPath := fs.String("ca-path", "/etc/weftplane-agent/ca.crt", "pinned platform CA bundle")
	issuedCAPath := fs.String("issued-ca-path", "/var/run/weftplane/agent/ca.crt", "refreshed CA bundle persisted from renewal (preferred over the pinned bundle)")
	certPath := fs.String("cert-path", "/var/run/weftplane/agent/tls.crt", "issued client cert (post-registration)")
	keyPath := fs.String("key-path", "/var/run/weftplane/agent/tls.key", "issued client key")
	stateNS := fs.String("state-namespace", "weftplane-agent", "agent's own namespace")
	stateCM := fs.String("state-configmap", "weftplane-agent-state", "durable-state ConfigMap")
	kubeconfig := fs.String("kubeconfig", "", "kubeconfig path (default: in-cluster)")
	version := fs.String("version", "0.0.1-dev", "agent version")
	prefix := fs.String("managed-namespace-prefix", "wp-", "managed namespace prefix (S3.15)")
	capabilities := fs.String("capabilities", "log-proxy", "comma-separated declared capability set (log-proxy, defense-probe, policy-snapshot)")
	defenseProbe := fs.Bool("defense-probe", false, "report policy enforcement presence (ValidatingWebhookConfiguration weftplane-gate-policy.weftplane.io) in status (§5.8)")
	rbacSyncAgentName := fs.String("rbac-sync-agent-name", "", "rbac-sync: agent ServiceAccount/ClusterRole/RoleBinding name (required)")
	rbacSyncAgentNamespace := fs.String("rbac-sync-agent-namespace", "", "rbac-sync: namespace holding the agent ServiceAccount (required)")
	rbacSyncInterval := fs.Duration("rbac-sync-interval", 30*time.Second, "rbac-sync: reconcile period for wp-* RoleBinding creation")
	// Trust root: pinned cosign public keys, repeatable
	// for the {current,next} rotation overlap. Volume-mounted 0400, never
	// hub-delivered. Unset = observe mode (R3 enforce-when-pinned).
	var signerPaths pathList
	fs.Var(&signerPaths, "signer-path", "pinned cosign public key path (repeatable: primary + secondary)")
	strictSignatures := fs.Bool("strict-signatures", false, "strict-always: refuse deliveries when no trust root is pinned (default: observe mode)")
	// Exec probe subcommand (§3.4.6): state machine name on stdout, exit 0.
	// CertExpired and Dormant are reported verbatim (S-fleet-3.1). Parsed
	// before the main flag set: Go's flag parsing stops at the first
	// positional, so "probe" after the flags would leave the defaults live.
	if len(os.Args) > 1 && os.Args[1] == "probe" {
		if err := fs.Parse(os.Args[2:]); err != nil {
			os.Exit(2)
		}
		fmt.Println(probeState(*kubeconfig, *stateNS, *stateCM))
		return
	}
	// Namespace-creation hook companion (§7.3): reconciles the fixed agent
	// RoleBinding into every wp-* namespace, including ones created after
	// install. Runs under its own SA — the agent SA never writes RoleBindings.
	if len(os.Args) > 1 && os.Args[1] == "rbac-sync" {
		if err := fs.Parse(os.Args[2:]); err != nil {
			os.Exit(2)
		}
		if *rbacSyncAgentName == "" || *rbacSyncAgentNamespace == "" {
			slog.Error("rbac-sync requires -rbac-sync-agent-name and -rbac-sync-agent-namespace")
			os.Exit(2)
		}
		kube, err := agent.NewKubeClients(*kubeconfig)
		if err != nil {
			slog.Error("kube clients", "err", err)
			os.Exit(1)
		}
		cfg := agent.RBACSyncConfig{
			NamespacePrefix: *prefix,
			AgentNamespace:  *rbacSyncAgentNamespace,
			AgentName:       *rbacSyncAgentName,
		}
		if err := agent.RunRBACSync(context.Background(), kube.Typed, cfg, *rbacSyncInterval); err != nil {
			slog.Error("rbac sync", "err", err)
			os.Exit(1)
		}
		return
	}
	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2) // unknown/malformed flag: fail closed, never silent defaults
	}

	if *hubEndpoint == "" {
		slog.Error("hub-endpoint is required")
		os.Exit(2)
	}
	if *clusterName == "" {
		slog.Error("cluster-name is required")
		os.Exit(2)
	}
	caps := agent.ParseCapabilities(*capabilities)
	if *defenseProbe && !slices.Contains(caps, "defense-probe") {
		caps = append(caps, "defense-probe")
	}
	cfg := agent.Config{
		HubEndpoint:            *hubEndpoint,
		ClusterName:            *clusterName,
		BootstrapTokenPath:     *tokenPath,
		CAPath:                 *caPath,
		CertPath:               *certPath,
		KeyPath:                *keyPath,
		IssuedCAPath:           *issuedCAPath,
		Capabilities:           caps,
		ManagedNamespacePrefix: *prefix,
		StateNamespace:         *stateNS,
		StateConfigMap:         *stateCM,
		SignerPaths:            signerPaths,
		AgentVersion:           *version,
	}
	kube, err := agent.NewKubeClients(*kubeconfig)
	if err != nil {
		slog.Error("kube clients", "err", err)
		os.Exit(1)
	}
	store := &agent.ConfigMapStore{
		Client:    &agent.KubeConfigMapStore{Typed: kube.Typed},
		Namespace: cfg.StateNamespace,
		Name:      cfg.StateConfigMap,
	}

	ctx := context.Background()
	// Bootstrap only without a persisted credential (§3.4.1): the one-time
	// token burns at first issuance, so a restart that re-presented it would
	// crash-loop. A persisted cert/key is reused; dial reloads per attempt.
	if !agent.CredentialReady(cfg) {
		resp, err := agent.NewBootstrapper(cfg, *clusterName).Bootstrap(ctx)
		if err != nil {
			slog.Error("bootstrap", "err", err)
			os.Exit(1)
		}
		if err := agent.PersistIssued(cfg, resp.ClientCertPem, resp.ClientKeyPem, resp.CaBundle); err != nil {
			slog.Error("persist credential", "err", err)
			os.Exit(1)
		}
		exp, _ := agent.CertExpiry([]byte(resp.ClientCertPem))
		if err := store.Save(ctx, &agent.State{CertRef: "issued:" + fmt.Sprint(len(resp.ClientCertPem)), CertExpiresAt: exp}); err != nil {
			slog.Error("persist state", "err", err)
			os.Exit(1)
		}
	}
	dialer := agent.DialHub(cfg)
	verifier, err := agent.NewDigestVerifierMode(cfg.SignerPaths, *strictSignatures)
	if err != nil {
		slog.Error("trust root", "err", err)
		os.Exit(1)
	}
	streamer, err := agent.NewStreamer(cfg, *clusterName, store, &agent.KubeApplier{Clients: kube}, verifier, &agent.KubeLogStreamer{Typed: kube.Typed}, dialer.Dial)
	if err != nil {
		slog.Error("streamer", "err", err)
		os.Exit(1)
	}
	streamer.SetDeviationProbe(dialer.Deviation)
	if *defenseProbe {
		streamer.SetDefenseProbe(&agent.DefenseProbe{Getter: kube.Typed.AdmissionregistrationV1().ValidatingWebhookConfigurations()})
	}
	if err := streamer.Run(context.Background()); err != nil {
		slog.Error("control stream", "err", err)
		os.Exit(1)
	}
}

// pathList accumulates repeatable -signer-path flags (primary + secondary).
type pathList []string

func (p *pathList) String() string { return strings.Join(*p, ",") }
func (p *pathList) Set(v string) error {
	*p = append(*p, v)
	return nil
}

// probeState reports the persisted machine state without any listener.
// Derivation lives in agent.StateName (tested there); a client error is
// "unknown", a missing/unloadable state is "bootstrapping" — every path
// still exits 0 (telemetry-only, see the chart probe comment).
func probeState(kubeconfig, ns, name string) string {
	kube, err := agent.NewKubeClients(kubeconfig)
	if err != nil {
		return "unknown"
	}
	st, err := (&agent.ConfigMapStore{Client: &agent.KubeConfigMapStore{Typed: kube.Typed}, Namespace: ns, Name: name}).Load(context.Background())
	if err != nil {
		return "bootstrapping"
	}
	return agent.StateName(st)
}
