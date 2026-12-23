package transport

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func TestAuthenticationConfig(t *testing.T) {
	for _, cfg := range []Config{{Endpoint: "http://127.0.0.1", TokenEnv: "TOKEN"}, {Endpoint: "https://example.com", TokenEnv: "TOKEN", TokenFile: "other"}, {Endpoint: "https://example.com", TLS: &tls.Config{InsecureSkipVerify: true}}} {
		if err := cfg.Validate(); err == nil {
			t.Error("accepted invalid authentication config")
		}
	}
}

func TestTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	cfg := Config{Endpoint: "https://example.com", TokenFile: path}
	if _, err := cfg.Token(); !ingest.IsTransient(err) {
		t.Fatal("expected temporary error during rotation")
	}
	for _, token := range []string{"first", "second"} {
		if err := os.WriteFile(path, []byte(token+"\r\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := cfg.Token(); err != nil || got != token {
			t.Fatal("token reload failed")
		}
	}
	for _, bad := range []string{"", "secret\r\nother", "secret with spaces", strings.Repeat("a", 8193)} {
		if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := cfg.Token(); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("invalid token not safely rejected")
		} else if len(bad) < 8192 && !ingest.IsTransient(err) {
			t.Fatal("partial token file should be retryable during rotation")
		}
	}
	t.Setenv("CONNECT_TEST_TOKEN", "")
	if _, err := (Config{TokenEnv: "CONNECT_TEST_TOKEN"}).Token(); err == nil || ingest.IsTransient(err) {
		t.Fatal("missing environment credential should fail immediately")
	}
}
