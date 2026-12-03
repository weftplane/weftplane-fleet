package render

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"errors"
	"testing"
)

func mustGzip(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// §3.2 rule 4: Gunzip refuses a set decompressing past the
// 4 MiB budget — a gzip bomb cannot exhaust agent memory — and accepts a
// set at exactly the budget.
func TestGunzipBudget(t *testing.T) {
	bomb := make([]byte, MaxManifestBytes+1)
	if _, err := rand.Read(bomb); err != nil {
		t.Fatal(err)
	}
	if _, err := Gunzip(mustGzip(t, bomb)); !errors.Is(err, ErrManifestBudget) {
		t.Fatalf("err = %v, want ErrManifestBudget", err)
	}
	if _, err := Gunzip(mustGzip(t, bomb[:MaxManifestBytes])); err != nil {
		t.Fatalf("at-budget gunzip failed: %v", err)
	}
}
