package server

// The internal API caller pin (§5.9): "mTLS with the caller pinned to
// sa/core" is encoded, not assumed — CA-bundle verification alone accepts
// any certificate the client CA signed, and the dev CA signs only sa/core,
// so dev masks the gap. The NetworkPolicy remains defense-in-depth.

import (
	"crypto/tls"
	"log/slog"
	"net/http"
)

// CoreCallerIdentity is the only principal allowed to dial the internal API.
const CoreCallerIdentity = "sa/core"

const callerRefusal = `{"type":"client-identity-required","title":"Verified sa/core client certificate required","status":401}`

// callerIdentity extracts the verified peer principal from the FIRST
// verified chain's leaf — the first URI SAN if the cert carries one, else
// the CN — matched byte-exactly downstream: no trimming, case-folding, or
// fallback chain (a cert presenting both a non-allowlisted URI SAN and an
// allowlisted CN is the URI SAN principal, full stop). ok is false without
// a verified chain or an extractable principal.
func callerIdentity(cs *tls.ConnectionState) (string, bool) {
	if cs == nil || len(cs.VerifiedChains) == 0 {
		return "", false
	}
	cert := cs.VerifiedChains[0][0]
	if len(cert.URIs) > 0 {
		return cert.URIs[0].String(), true
	}
	if cn := cert.Subject.CommonName; cn != "" {
		return cn, true
	}
	return "", false
}

// RequireCoreCaller wraps internal API handlers: the verified peer
// certificate must carry the sa/core principal, checked before any business
// logic. Wire it over a RequireAndVerifyClientCert listener — VerifiedChains
// is the proof of verification, so a non-verifying or plaintext listener
// rejects everything (fail closed). Refusals are identical and generic for
// every mismatch shape; the logged principal is the peer identity, not cert
// material, so a misconfigured CA is observable.
func RequireCoreCaller(next http.Handler) http.Handler {
	refuse := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(callerRefusal))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := callerIdentity(r.TLS)
		if !ok {
			slog.Warn("internal api: refused caller without a verified client certificate")
			refuse(w)
			return
		}
		if principal != CoreCallerIdentity {
			slog.Warn("internal api: caller not pinned", "principal", principal)
			refuse(w)
			return
		}
		next.ServeHTTP(w, r)
	})
}
