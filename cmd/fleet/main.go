// weftplane-fleet controller: serves the internal API (§5.9), health
// endpoints, and the AgentFleet wave loop (§3.3).
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
	"github.com/weftplane/weftplane-fleet/internal/fleetctl"
	"github.com/weftplane/weftplane-fleet/internal/fleetinternalv1/fleetinternalv1connect"
	"github.com/weftplane/weftplane-fleet/internal/placement"
	"github.com/weftplane/weftplane-fleet/internal/server"
)

// defaultFleetNamespace matches Core's fleetNamespaceOrDefault and the
// umbrella install namespace. The chart passes its release namespace
// explicitly unless fleetNamespace overrides it.
const defaultFleetNamespace = "weftplane-system"

func fleetNamespaceFlag(fs *flag.FlagSet) *string {
	return fs.String("fleet-namespace", defaultFleetNamespace, "AgentFleet watch scope (default: "+defaultFleetNamespace+"; the fleet chart passes its release namespace)")
}

func main() {
	opsPort := flag.Int("ops-port", 8081, "ops port: /healthz /readyz /metrics")
	apiPort := flag.Int("api-port", 9443, "internal API port (§5.9)")
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig path (default: in-cluster)")
	fleetNS := fleetNamespaceFlag(flag.CommandLine)
	stateCM := flag.String("state-configmap", "weftplane-fleet-state", "state ConfigMap name (chart-rendered; empty disables persistence)")
	resync := flag.Duration("resync", 30*time.Second, "fleet resync period: the bound on source-digest change pickup (§3.3)")
	flag.Parse()

	slog.Info("weftplane-fleet starting", "ops", *opsPort, "api", *apiPort)

	cfg, err := kubeConfig(*kubeconfig)
	if err != nil {
		slog.Error("kube config", "err", err)
		os.Exit(1)
	}
	reg := placement.NewRegistry()

	var persist *fleetctl.Persistence
	if *stateCM != "" {
		if persist, err = fleetctl.NewPersistence(cfg, *fleetNS, *stateCM); err != nil {
			slog.Error("state persistence client", "err", err)
			os.Exit(1)
		}
	}

	fleets, err := agentfleet.NewForConfig(cfg)
	if err != nil {
		slog.Error("agentfleet client", "err", err)
		os.Exit(1)
	}
	// Watch-only clientset: no client timeout, so an open watch stream is not
	// killed every 30s (INFO-A). Everything else stays bounded.
	watchFleets, err := agentfleet.NewForConfig(agentfleet.WatchConfig(cfg))
	if err != nil {
		slog.Error("agentfleet watch client", "err", err)
		os.Exit(1)
	}
	reader, err := fleetctl.NewReleaseReader(cfg)
	if err != nil {
		slog.Error("release reader", "err", err)
		os.Exit(1)
	}
	eventer, err := fleetctl.NewEventer(cfg)
	if err != nil {
		slog.Error("eventer", "err", err)
		os.Exit(1)
	}
	ctl := fleetctl.New(fleetctl.Options{
		Fleets:      fleets,
		WatchFleets: watchFleets,
		Namespace:   *fleetNS,
		Registry:    reg,
		Reader:      reader,
		Events:      eventer,
		Persist:     persist,
		Resync:      *resync,
		Preflight:   preflightFromEnv(os.Getenv),
		Signer:      signerFromEnv(os.Getenv),
	})

	// Reload persisted state BEFORE the wave loop starts: the registry rows
	// must exist for the first reconcile or it silently skips (finding A).
	if persist != nil {
		if err := persist.Load(context.Background(), reg, ctl.Store()); err != nil {
			slog.Error("state persistence load failed; continuing empty (re-ship/re-seed recovers)", "err", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		if err := ctl.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("fleet controller exited", "err", err)
			os.Exit(1)
		}
	}()

	mux := http.NewServeMux()
	var regPersist func()
	if persist != nil {
		regPersist = func() { persist.SaveRegistry(reg.Snapshot()) }
	}
	mux.Handle(fleetinternalv1connect.NewClusterRegistryHandler(&server.ClusterRegistryServer{Registry: reg, AfterUpdate: regPersist}))
	mux.Handle(fleetinternalv1connect.NewDesiredStateHandler(&server.DesiredStateServer{Source: ctl.Store()}))
	mux.Handle(fleetinternalv1connect.NewStatusIngestHandler(&server.StatusIngestServer{Sink: ctl.Sink}))

	tlsCfg, err := internalTLSFromEnv(os.Getenv)
	if err != nil {
		slog.Error("internal TLS", "err", err)
		os.Exit(1)
	}
	// Under TLS, HTTP/2 negotiates via ALPN; the h2c wrapper is plaintext-only.
	// The sa/core caller pin wraps the Connect handlers before any business
	// logic; on a plaintext listener no caller can present a verified chain,
	// so the API refuses everything (fail-closed).
	var apiHandler http.Handler = server.RequireCoreCaller(mux)
	if tlsCfg == nil {
		apiHandler = h2c.NewHandler(apiHandler, &http2.Server{})
	}
	apiSrv := &http.Server{Addr: fmt.Sprintf(":%d", *apiPort), Handler: apiHandler, TLSConfig: tlsCfg}
	go func() {
		if tlsCfg == nil {
			// Laptop/dev only: in-cluster the env loader hard-failed already.
			// The caller pin is in-process (server.RequireCoreCaller), so a
			// plaintext listener refuses every caller — fail-closed.
			slog.Warn("internal API serving plaintext (dev, outside a cluster): set FLEET_API_TLS_CERT/KEY to serve TLS (the API refuses all callers without it)")
			if err := apiSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("api server", "err", err)
				os.Exit(1)
			}
			return
		}
		if err := apiSrv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			slog.Error("api server", "err", err)
			os.Exit(1)
		}
	}()

	opsSrv := &http.Server{Addr: fmt.Sprintf(":%d", *opsPort), Handler: opsHandler(ctl.Metrics())}
	go func() {
		if err := opsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("ops server", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	cancel()
	_ = apiSrv.Shutdown(context.Background())
	_ = opsSrv.Shutdown(context.Background())
}

// opsHandler is the unauthenticated ops listener: health, readiness and the
// Prometheus metrics surface (separate from the sa/core-pinned internal API).
func opsHandler(metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.Handle("/metrics", metrics)
	return mux
}

func kubeConfig(path string) (*rest.Config, error) {
	var cfg *rest.Config
	var err error
	if path != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	// Bound every client call: a hung hub degrades the controller to slow,
	// never a permanent stall (MED-2).
	cfg.Timeout = 30 * time.Second
	return cfg, nil
}

// devAllow is the dev escape hatch for the e2e test window:
// every ship is allowed without a gate decision. Core's preflight proxy
// is the production fix — this must not appear in any production values.
type devAllow struct{}

func (devAllow) Allow(_ context.Context, _ string, _ uint64, _ []byte, _ string) (string, error) {
	return "decision-dev-allow", nil
}

// preflightFromEnv implements the dev escape hatch: the
// EXACT value FLEET_DEV_PREFLIGHT_ALLOW=1 swaps the fail-closed default
// for the loud dev allow; absent or any other value stays nil (DenyAll).
func preflightFromEnv(getenv func(string) string) fleetctl.PreFlight {
	if getenv("FLEET_DEV_PREFLIGHT_ALLOW") == "1" {
		slog.Warn("PREFLIGHT DISABLED — dev-only allow; production MUST NOT set this")
		return devAllow{}
	}
	slog.Warn("preflight not wired: shipping is deny-all until the D-fleet-04 gate lands")
	return nil
}

// signerFromEnv loads the fleet signing key per docs/signature-ref-contract.md: a
// volume-mounted file path (FLEET_SIGNING_KEY_PATH), never a body and
// never argv (§7.7). Unset or unloadable keys DISABLE signing — ships
// carry an empty signature_ref and pinned agents refuse them (§3), which
// is loud, never fatal.
func signerFromEnv(getenv func(string) string) *fleetctl.Signer {
	path := getenv("FLEET_SIGNING_KEY_PATH")
	if path == "" {
		slog.Warn("signing disabled: FLEET_SIGNING_KEY_PATH unset — ships carry an empty signature_ref (docs/signature-ref-contract.md §3)")
		return nil
	}
	s, err := fleetctl.NewSigner(path)
	if err != nil {
		slog.Error("signing disabled: loading the signing key failed — ships carry an empty signature_ref", "err", err)
		return nil
	}
	return s
}

// internalTLSFromEnv builds the §5.9 internal listener config from file-path
// envs, mirroring core's loadFleet channel posture: all unset → nil outside
// a cluster (plaintext dev), a hard error in-cluster — the sa/core channel
// never serves plaintext — a partial cert/key pair is an error, and a
// client CA is REQUIRED with the keypair: the in-process sa/core pin
// (server.RequireCoreCaller) refuses every caller without a verified chain,
// so a NoClientCert listener could only serve guaranteed 401s.
func internalTLSFromEnv(getenv func(string) string) (*tls.Config, error) {
	certPath, keyPath, caPath := getenv("FLEET_API_TLS_CERT"), getenv("FLEET_API_TLS_KEY"), getenv("FLEET_API_CLIENT_CA")
	if certPath == "" && keyPath == "" && caPath == "" {
		if getenv("KUBERNETES_SERVICE_HOST") != "" {
			return nil, errors.New("internal API TLS material is required in-cluster (FLEET_API_TLS_CERT/KEY + FLEET_API_CLIENT_CA): the sa/core channel would serve plaintext")
		}
		return nil, nil
	}
	if (certPath == "") != (keyPath == "") {
		return nil, errors.New("FLEET_API_TLS_CERT and FLEET_API_TLS_KEY must be set together")
	}
	if certPath == "" {
		return nil, errors.New("FLEET_API_CLIENT_CA requires FLEET_API_TLS_CERT and FLEET_API_TLS_KEY: the client CA upgrades a TLS listener, it is not a server certificate")
	}
	if caPath == "" {
		return nil, errors.New("FLEET_API_CLIENT_CA is required with FLEET_API_TLS_CERT/KEY: the sa/core caller pin refuses every caller on a listener that verifies no client certificates")
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("fleet api TLS keypair: %w", err)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	// caPath is non-empty here by construction: the guard above rejects a
	// keypair without a client CA (the sa/core pin would 401 every caller on
	// a NoClientCert listener).
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("fleet api client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("fleet api client CA carries no PEM certificates")
	}
	cfg.ClientCAs = pool
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	return cfg, nil
}
