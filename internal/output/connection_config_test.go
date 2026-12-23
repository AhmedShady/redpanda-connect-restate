package output

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTLSFileLimits(t *testing.T) {
	directory := t.TempDir()
	const secret = "private-path-not-for-logs"
	oversized := filepath.Join(directory, secret)
	if err := os.WriteFile(oversized, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(oversized, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{oversized, directory, os.DevNull} {
		cfg := testConfig()
		cfg.Endpoint = "https://127.0.0.1"
		cfg.TLSCAFile = path
		if err := ValidateConfig(cfg); err == nil || !strings.Contains(err.Error(), "tls_ca_file") || strings.Contains(err.Error(), secret) {
			t.Fatalf("invalid TLS file was accepted or exposed in error %v", err)
		}
	}
}

func TestClientCertificateRotation(t *testing.T) {
	cfg := testConfig()
	cfg.Endpoint = "https://127.0.0.1"
	dir := t.TempDir()
	cfg.TLSCertFile = filepath.Join(dir, "client.pem")
	cfg.TLSKeyFile = filepath.Join(dir, "client.key")
	write := func(path, kind string, der []byte) {
		t.Helper()
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	issue := func(serial int64) []byte {
		t.Helper()
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{SerialNumber: big.NewInt(serial)}
		der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
		if err != nil {
			t.Fatal(err)
		}
		write(cfg.TLSCertFile, "CERTIFICATE", der)
		keyDER, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return keyDER
	}
	write(cfg.TLSKeyFile, "PRIVATE KEY", issue(1))
	client, err := cfg.ingestConfig()
	if err != nil {
		t.Fatal(err)
	}
	req := &tls.CertificateRequestInfo{Version: tls.VersionTLS13, SignatureSchemes: []tls.SignatureScheme{tls.Ed25519}}
	get := client.TLS.GetClientCertificate
	first, err := get(req)
	if err != nil {
		t.Fatal(err)
	}
	key := issue(2)
	if _, err := get(req); err == nil || strings.Contains(err.Error(), dir) {
		t.Fatalf("mixed key pair not rejected safely: %v", err)
	}
	write(cfg.TLSKeyFile, "PRIVATE KEY", key)
	second, err := get(req)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first.Certificate[0], second.Certificate[0]) {
		t.Fatal("new handshake reused old certificate")
	}
}
