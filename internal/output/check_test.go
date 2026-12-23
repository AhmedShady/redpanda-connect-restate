package output

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckReportsRejectedOrRequiredClientCertificates(t *testing.T) {
	const secret = "private-certificate-policy"
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		for _, transport := range []string{"http", "grpc"} {
			t.Run(fmt.Sprintf("%s/%s", tls.VersionName(version), transport), func(t *testing.T) {
				server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					t.Error("server accepted a request without an approved client certificate")
					w.WriteHeader(http.StatusOK)
				}))
				server.EnableHTTP2 = true
				server.Config.ErrorLog = log.New(io.Discard, "", 0)
				server.TLS = &tls.Config{
					MinVersion: version, MaxVersion: version, ClientAuth: tls.RequireAnyClientCert,
					VerifyPeerCertificate: func(_ [][]byte, _ [][]*x509.Certificate) error {
						return errors.New(secret)
					},
				}
				server.StartTLS()
				defer server.Close()

				key, err := x509.MarshalPKCS8PrivateKey(server.TLS.Certificates[0].PrivateKey)
				if err != nil {
					t.Fatal(err)
				}
				directory := t.TempDir()
				certPath := filepath.Join(directory, secret+".pem")
				keyPath := filepath.Join(directory, secret+".key")
				if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600); err != nil {
					t.Fatal(err)
				}
				cfg := testConfig()
				cfg.Endpoint, cfg.Transport, cfg.TLSCAFile = server.URL, transport, certPath
				var report strings.Builder
				capture := func(message string) { fmt.Fprintln(&report, message) }
				err = CheckConnection(t.Context(), cfg, capture)
				if err == nil || (!strings.Contains(err.Error(), "requires a client certificate") &&
					!strings.Contains(err.Error(), "failed after the TLS server requested a client certificate")) || strings.Contains(err.Error()+report.String(), secret) {
					t.Fatalf("unexpected diagnostic for missing certificate: %v, %s", err, report.String())
				}
				cfg.TLSCertFile, cfg.TLSKeyFile = certPath, keyPath
				report.Reset()
				err = CheckConnection(t.Context(), cfg, capture)
				if err == nil || (!strings.Contains(err.Error(), "rejected the client certificate") &&
					!strings.Contains(err.Error(), "failed after the TLS server requested a client certificate")) || strings.Contains(err.Error()+report.String(), secret) {
					t.Fatalf("unexpected diagnostic for rejected certificate: %v, %s", err, report.String())
				}
				if version == tls.VersionTLS13 && !strings.Contains(report.String(), "TLS server certificate verified") {
					t.Fatalf("expected TLS 1.3 peer rejection after server verification: %s", report.String())
				}
			})
		}
	}
}
