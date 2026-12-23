package output

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strings"

	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

var hostnameLabel = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)

func (c Config) ingestConfig() (transport.Config, error) {
	client := transport.Config{Endpoint: c.Endpoint, TokenEnv: c.TokenEnv, TokenFile: c.TokenFile, GRPCAdmission: c.GRPCAdmission}
	if err := client.Validate(); err != nil {
		return client, err
	}
	endpoint, _ := url.Parse(client.Endpoint)
	if !validEndpointHost(endpoint) {
		return client, errors.New("endpoint must contain a valid DNS name or IP address")
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return client, errors.New("configure tls_cert_file and tls_key_file together")
	}
	if endpoint.Scheme == "http" {
		if c.TLSCAFile != "" || c.TLSCertFile != "" {
			return client, errors.New("TLS files require https")
		}
		return client, nil
	}

	client.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	if c.TLSCAFile != "" {
		ca, err := readTLSPEM(c.TLSCAFile)
		if err != nil {
			return client, errors.New("cannot read tls_ca_file")
		}
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			roots = x509.NewCertPool()
		}
		if !roots.AppendCertsFromPEM(ca) {
			return client, errors.New("tls_ca_file must contain PEM certificates")
		}
		client.TLS.RootCAs = roots
	}
	if c.TLSCertFile != "" {
		// Validate at startup, then reload only when a new TLS handshake
		// requests a certificate. An incomplete rotation must fail closed.
		certPath, keyPath := c.TLSCertFile, c.TLSKeyFile
		if _, err := clientCertificate(certPath, keyPath); err != nil {
			return client, err
		}
		client.TLS.GetClientCertificate = func(request *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := clientCertificate(certPath, keyPath)
			if err != nil {
				return nil, err
			}
			if err := request.SupportsCertificate(cert); err != nil {
				return nil, errors.New("server does not accept the configured client certificate")
			}
			return cert, nil
		}
	}
	return client, nil
}

func clientCertificate(certPath, keyPath string) (*tls.Certificate, error) {
	certPEM, err := readTLSPEM(certPath)
	if err != nil {
		return nil, errors.New("cannot read tls_cert_file")
	}
	keyPEM, err := readTLSPEM(keyPath)
	if err != nil {
		return nil, errors.New("cannot read tls_key_file")
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, errors.New("cannot load PEM certificate and private key from tls_cert_file and tls_key_file")
	}
	return &cert, nil
}

func readTLSPEM(path string) ([]byte, error) {
	const limit = 4 << 20
	invalid := errors.New("TLS file must be a regular file no larger than 4 MiB")
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, invalid
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, invalid
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, invalid
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || len(data) > limit {
		return nil, invalid
	}
	return data, nil
}

func validEndpointHost(endpoint *url.URL) bool {
	host := endpoint.Hostname()
	bracketed := strings.HasPrefix(endpoint.Host, "[")
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Is6() == bracketed
	}
	domain := strings.TrimSuffix(host, ".")
	if bracketed || len(domain) > 253 {
		return false
	}
	for label := range strings.SplitSeq(domain, ".") {
		if !hostnameLabel.MatchString(label) {
			return false
		}
	}
	return true
}
