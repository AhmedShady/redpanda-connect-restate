package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/AhmedShady/redpanda-connect-restate/internal/output"
)

func runDiagnostic(t *testing.T, command, pipeline string) (int, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pipeline.yaml")
	if err := os.WriteFile(path, []byte(pipeline), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{command, path}, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestManifestMatchesConfig(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "plugin.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Fields []struct {
			Name    string
			Default any
		}
	}
	if err := yaml.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	encoded := mustJSON(t, output.DefaultConfig())
	var defaults map[string]any
	if err := json.Unmarshal(encoded, &defaults); err != nil {
		t.Fatal(err)
	}
	for _, f := range manifest.Fields {
		value, ok := defaults[f.Name]
		if !ok {
			t.Errorf("unknown or duplicate field %q", f.Name)
		}
		if f.Default == nil {
			if value != "" {
				t.Errorf("required field %q defaults to %v", f.Name, value)
			}
		} else if !bytes.Equal(mustJSON(t, value), mustJSON(t, f.Default)) {
			t.Errorf("%s defaults to %v in plugin.yaml and %v in lint", f.Name, f.Default, value)
		}
		delete(defaults, f.Name)
	}
	if len(defaults) != 0 {
		t.Errorf("fields missing from plugin.yaml: %v", defaults)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLintExamples(t *testing.T) {
	t.Setenv("CHECKPOINT_DIR", "checkpoint")
	t.Setenv("TIGERBEETLE_CLUSTER_ID", "0")
	t.Setenv("TIGERBEETLE_ADDRESS", "127.0.0.1:3000")
	t.Setenv("TIGERBEETLE_BATCH_SIZE", "")
	t.Setenv("FEED_NAMESPACE", "test-feed")
	t.Setenv("RESTATE_ENDPOINT", "http://127.0.0.1:8080")
	t.Setenv("RESTATE_TRANSPORT", "grpc")
	t.Setenv("RESTATE_CONCURRENCY", "")
	t.Setenv("RESTATE_GRPC_STREAMS", "")
	t.Setenv("KAFKA_BROKER", "127.0.0.1:9092")
	t.Setenv("KAFKA_TOPIC", "updates")
	t.Setenv("KAFKA_CONSUMER_GROUP", "test")
	t.Setenv("QUEUE_URL", "http://127.0.0.1:9324/orders")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("SQS_ENDPOINT", "")
	t.Setenv("SQS_WAIT_TIME_SECONDS", "")
	t.Setenv("SQS_MESSAGE_TIMEOUT", "")
	base := filepath.Join("..", "..", "examples")
	examples, err := filepath.Glob(filepath.Join(base, "*", "*.yaml"))
	if err != nil || len(examples) == 0 {
		t.Fatalf("no pipeline examples found: %v", err)
	}
	for _, file := range examples {
		t.Run(file, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(t.Context(), []string{"lint", file}, &stdout, &stderr); code != 0 {
				t.Fatalf("example lint failed (%d): %s", code, &stderr)
			}
			want := "output.retry.output.restate"
			if filepath.Base(filepath.Dir(file)) == "quickstart" {
				want = "output.restate"
			}
			if !strings.HasPrefix(stdout.String(), want+":") {
				t.Fatalf("expected output path %q, got %q", want, stdout.String())
			}
		})
	}

	var stdout, stderr bytes.Buffer
	example := filepath.Join(base, "tigerbeetle", "debit-account.yaml")
	t.Setenv("RESTATE_GRPC_STREAMS", "2")
	if code := run(t.Context(), []string{"lint", example}, &stdout, &stderr); code != 1 ||
		!strings.Contains(stderr.String(), "grpc_streams cannot exceed send concurrency") {
		t.Fatalf("expected concurrency validation (%d): %s", code, &stderr)
	}
}

func genericPipeline(transport, endpoint string) string {
	return fmt.Sprintf(`output:
  restate:
    transport: %q
    endpoint: %q
    service: Ledger
    handler: apply
    namespace: test-feed
    key: '${! json("account") }'
    idempotency_key: '${TEST_FIELD:${! @event_id }}'
`, transport, endpoint)
}

func TestLintBloblangAndInvalidFields(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	const secret = "never-print-this-value"
	t.Setenv("TEST_SECRET", secret)
	valid := genericPipeline("http", "http://127.0.0.1:8080")
	if code, _, stderr := runDiagnostic(t, "lint", valid); code != 0 {
		t.Fatalf("Bloblang selector or default environment expression rejected: %s", stderr)
	}
	dateNamespace := strings.Replace(valid, "namespace: test-feed", "namespace: 2026-12-19", 1)
	if code, _, stderr := runDiagnostic(t, "lint", dateNamespace); code != 0 {
		t.Fatalf("expected date to be preserved as a string namespace: %s", stderr)
	}
	for _, tc := range []struct {
		name     string
		pipeline string
		want     string
	}{
		{"obsolete source", valid + "    source: tigerbeetle_cdc\n", "unknown Restate field"},
		{"obsolete concurrency", valid + "    account_concurrency: 2\n", "unknown Restate field"},
		{"unsafe ordering", valid + "    ordering: per_key\n    max_in_flight: 2\n", "unordered"},
		{"malformed DNS name", genericPipeline("http", "https://restate..local"), "valid DNS name"},
		{"endpoint userinfo", genericPipeline("http", "https://user:${TEST_SECRET}@restate.local"), "without credentials"},
		{"plaintext remote", genericPipeline("http", "http://restate.local"), "restricted to loopback"},
		{"invalid port", genericPipeline("http", "https://restate.local:99999"), "invalid endpoint port"},
		{"TLS files on HTTP", valid + "    tls_ca_file: ${TEST_SECRET}\n", "TLS files require https"},
		{"unpaired client key", genericPipeline("grpc", "https://restate.local") + "    tls_key_file: ${TEST_SECRET}\n", "configure tls_cert_file and tls_key_file together"},
		{"wrong field type", valid + "    grpc_streams: ${TEST_SECRET}\n", "grpc_streams has an invalid type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runDiagnostic(t, "lint", tc.pipeline)
			if code != 1 || !strings.Contains(stderr, tc.want) || strings.Contains(stdout+stderr, secret) {
				t.Fatalf("unexpected lint result (%d): stdout %q, stderr %q", code, stdout, stderr)
			}
		})
	}
}

func TestLintOutputResourcesAndAliases(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	config := `output:
  resource: ledger
output_resources:
  - label: ledger
    broker:
      outputs:
        - restate: &destination
            transport: http
            endpoint: http://127.0.0.1:8080
            service: Ledger
            handler: apply
            namespace: first-feed
            idempotency_key: '${! @event_id }'
        - restate:
            <<: *destination
            namespace: second-feed
`
	code, stdout, stderr := runDiagnostic(t, "lint", config)
	if code != 0 || strings.Count(stdout, "Restate output configuration valid") != 2 {
		t.Fatalf("unexpected lint result (%d): stdout %q, stderr %q", code, stdout, stderr)
	}
	code, _, stderr = runDiagnostic(t, "lint", "output: &parent\n  retry:\n    output: *parent\n")
	if code != 1 || !strings.Contains(stderr, "recursive output alias") {
		t.Fatalf("expected recursive alias rejection (%d): %s", code, stderr)
	}

	const repeated = `output_resources:
  - &leaf
    restate:
      transport: http
      endpoint: http://127.0.0.1:8080
      service: Ledger
      handler: apply
      namespace: test-feed
      idempotency_key: '${! @event_id }'
  - &branch
    fallback: [*leaf, *leaf]
output:
  broker:
    outputs: [*branch, *branch]
`
	code, stdout, stderr = runDiagnostic(t, "lint", repeated)
	if code != 0 || strings.Count(stdout, "Restate output configuration valid") != 7 {
		t.Fatalf("repeated references should keep each reachable output path (%d): stdout %q, stderr %q", code, stdout, stderr)
	}
	cycle := "output: &parent\n  broker:\n    outputs:\n      - &branch\n        fallback: [*parent, *parent]\n      - *branch\n"
	code, _, stderr = runDiagnostic(t, "lint", cycle)
	if code != 1 || !strings.Contains(stderr, "recursive output alias") {
		t.Fatalf("expected nested recursive alias rejection (%d): %s", code, stderr)
	}
	code, _, stderr = runDiagnostic(t, "lint", "&pipeline\n<<: *pipeline\noutput: {drop: {}}\n")
	if code != 1 || !strings.Contains(stderr, "invalid pipeline YAML") {
		t.Fatalf("expected recursive YAML merge rejection (%d): %s", code, stderr)
	}
}

func TestLintBoundsAliasExpansion(t *testing.T) {
	var pipeline strings.Builder
	pipeline.WriteString("output_resources:\n  - &level0\n    drop: {}\n")
	for i := 1; i <= 20; i++ {
		fmt.Fprintf(&pipeline, "  - &level%d\n    broker:\n      outputs: [*level%d, *level%d]\n", i, i-1, i-1)
	}
	code, stdout, stderr := runDiagnostic(t, "lint", pipeline.String())
	if code != 1 || stdout != "" || !strings.Contains(stderr, "output visits after resolving aliases") {
		t.Fatalf("expected alias expansion limit (%d): stdout %q, stderr %q", code, stdout, stderr)
	}
}

func TestDiagnosticsPlaintextEndpointGuidance(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	for _, command := range []string{"lint", "check"} {
		for _, endpoint := range []string{"http://localhost:8080", "http://restate:8080"} {
			t.Run(command+"/"+endpoint, func(t *testing.T) {
				code, stdout, stderr := runDiagnostic(t, command, genericPipeline("grpc", endpoint))
				if code != 1 || stdout != "" || !strings.Contains(stderr, "output.restate:") ||
					!strings.Contains(stderr, "http://127.0.0.1:8080 or http://[::1]:8080") ||
					!strings.Contains(stderr, "HTTPS for other hosts") || strings.Contains(stderr, endpoint) {
					t.Fatalf("unexpected %s result (%d): stdout %q, stderr %q", command, code, stdout, stderr)
				}
			})
		}
	}
}

func TestCheckUsesReadOnlyIngressHealth(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	const token = "test-secret-bearer"
	t.Setenv("TEST_RESTATE_TOKEN", token)
	for _, transport := range []string{"http", "grpc"} {
		t.Run(transport, func(t *testing.T) {
			requests := make(chan int, 2)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/restate/health" || r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("check must make only an authenticated GET to the health endpoint")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				requests <- r.ProtoMajor
				fmt.Fprintln(w, token)
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			defer server.Close()

			caPath := filepath.Join(t.TempDir(), "ca.pem")
			ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
			if err := os.WriteFile(caPath, ca, 0o600); err != nil {
				t.Fatal(err)
			}
			pipeline := genericPipeline(transport, server.URL) + fmt.Sprintf("    token_env: TEST_RESTATE_TOKEN\n    tls_ca_file: %q\n", caPath)
			code, stdout, stderr := runDiagnostic(t, "check", pipeline)
			if code != 0 || !strings.Contains(stdout, "TCP connected") || !strings.Contains(stdout, "TLS server certificate verified") ||
				!strings.Contains(stdout, "Ingress health returned HTTP 200") || strings.Contains(stdout+stderr, token) {
				t.Fatalf("unexpected health result (%d): stdout %q, stderr %q", code, stdout, stderr)
			}
			if proto := <-requests; transport == "grpc" && proto != 2 {
				t.Fatalf("gRPC check used HTTP/%d", proto)
			}

			// A private CA is required and a failed handshake must not send the token.
			code, stdout, stderr = runDiagnostic(t, "check", genericPipeline(transport, server.URL)+"    token_env: TEST_RESTATE_TOKEN\n")
			if code != 1 || !strings.Contains(stderr, "TLS handshake failed") || strings.Contains(stdout+stderr, token) || len(requests) != 0 {
				t.Fatalf("probe trusted an unknown CA or exposed credentials (%d): stdout %q, stderr %q", code, stdout, stderr)
			}
		})
	}
}

func TestCheckDoesNotFollowRedirect(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/restate/health" {
			t.Error("check followed a redirect")
		}
		http.Redirect(w, r, "/Ledger/apply/send", http.StatusFound)
	}))
	defer server.Close()
	code, _, stderr := runDiagnostic(t, "check", genericPipeline("http", server.URL))
	if code != 1 || !strings.Contains(stderr, "ingress health returned HTTP 302") {
		t.Fatalf("unexpected health result (%d): %s", code, stderr)
	}
}

func TestCheckRejectsIngressWithoutHTTP2(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := runDiagnostic(t, "check", genericPipeline("grpc", server.URL)+fmt.Sprintf("    tls_ca_file: %q\n", caPath))
	if code != 1 || !strings.Contains(stderr, "HTTP/2") {
		t.Fatalf("unexpected health result (%d): %s", code, stderr)
	}
}

func TestLintProcessorErrors(t *testing.T) {
	t.Setenv("TEST_FIELD", "")
	pipeline := "pipeline:\n  processors:\n    - mapping: 'root = this'\n" + genericPipeline("http", "http://127.0.0.1:8080")
	for _, fromBody := range []bool{true, false} {
		input := pipeline
		if fromBody {
			input = strings.Replace(input, "@event_id", `json("event_id")`, 1)
		}
		code, _, stderr := runDiagnostic(t, "lint", input)
		if code != 0 || strings.Contains(stderr, "processor errors") != fromBody {
			t.Errorf("fromBody=%v code=%d stderr=%q", fromBody, code, stderr)
		}
	}
}
