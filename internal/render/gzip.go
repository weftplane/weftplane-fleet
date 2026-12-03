package render

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
)

// gzipBytes compresses b with a fixed header so repeated renders of the same
// set produce identical manifest_set bytes (GetCurrent determinism, §5.9).
func gzipBytes(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return nil, err
	}
	// ModTime zero and no name: deterministic output (Go sets OS byte from
	// runtime.GOOS, fixed per build host class — compression level and input
	// fully determine the deflate stream).
	if _, err := zw.Write(b); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// MaxManifestBytes is the absolute per-cluster decompressed budget
// (§3.2 rule 4): Gunzip refuses larger sets — a gzip bomb
// must fail closed, not OOM the agent.
const MaxManifestBytes = 4 << 20

// ErrManifestBudget is returned by Gunzip when the decompressed set
// exceeds MaxManifestBytes.
var ErrManifestBudget = errors.New("manifest exceeds the 4 MiB decompressed budget")

// Gunzip reverses gzipBytes (agent-side manifest_set reassembly).
func Gunzip(b []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	// Read one byte past the budget so an oversized set is detected, not
	// silently truncated.
	out, err := io.ReadAll(io.LimitReader(zr, MaxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > MaxManifestBytes {
		return nil, ErrManifestBudget
	}
	return out, nil
}
