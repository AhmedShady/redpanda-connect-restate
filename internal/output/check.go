package output

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"sync/atomic"
	"time"
)

// ValidateConfig checks the configuration and TLS files without connecting to Restate.
func ValidateConfig(cfg Config) error {
	_, err := prepareConfig(cfg)
	return err
}

// CheckConnection probes the ingress health endpoint without invoking a handler.
func CheckConnection(ctx context.Context, cfg Config, report func(string)) error {
	o, err := prepareConfig(cfg)
	if err != nil {
		return err
	}
	token, err := o.client.Token()
	if err != nil {
		return err
	}
	if cfg.TokenEnv != "" || cfg.TokenFile != "" {
		report("Bearer token loaded")
	}

	endpoint, _ := url.Parse(o.client.Endpoint)
	endpoint.Path = "/restate/health"
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	protocols.SetHTTP1(cfg.Transport == "http")
	protocols.SetUnencryptedHTTP2(cfg.Transport == "grpc")
	dialer := net.Dialer{Timeout: 30 * time.Second}
	var clientCertRequested, clientCertSelected, clientCertFailed atomic.Bool
	tlsConfig := o.client.TLS
	if tlsConfig != nil {
		tlsConfig = tlsConfig.Clone()
		getCert := tlsConfig.GetClientCertificate
		tlsConfig.GetClientCertificate = func(request *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			clientCertRequested.Store(true)
			if getCert == nil {
				return new(tls.Certificate), nil
			}
			cert, err := getCert(request)
			clientCertFailed.Store(err != nil)
			clientCertSelected.Store(cert != nil && len(cert.Certificate) > 0)
			return cert, err
		}
	}
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		TLSClientConfig:        tlsConfig,
		Protocols:              protocols,
		MaxResponseHeaderBytes: 64 << 10,
	}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	var dnsOK, tcpOK, tlsOK atomic.Bool
	trace := &httptrace.ClientTrace{
		DNSDone: func(info httptrace.DNSDoneInfo) { dnsOK.Store(info.Err == nil) },
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				tcpOK.Store(true)
			}
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) { tlsOK.Store(err == nil) },
	}
	req, _ := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, endpoint.String(), nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	// RoundTrip keeps the check on the configured origin, including when ingress redirects.
	res, err := transport.RoundTrip(req)
	if _, ipErr := netip.ParseAddr(endpoint.Hostname()); ipErr == nil {
		report("DNS skipped for literal IP")
	} else if dnsOK.Load() {
		report("DNS resolved")
	} else {
		return errors.New("DNS lookup failed")
	}
	if !tcpOK.Load() {
		return errors.New("TCP connection failed")
	}
	report("TCP connected")
	if endpoint.Scheme == "https" {
		if tlsOK.Load() {
			report("TLS server certificate verified")
		}
		var verification *tls.CertificateVerificationError
		if errors.As(err, &verification) {
			return errors.New("TLS handshake failed during server certificate verification")
		}
		// A TLS 1.3 server can reject the client certificate after the client
		// reports a completed handshake. Check the health request error too.
		if clientCertFailed.Load() {
			return errors.New("TLS could not use the configured client certificate")
		}
		if err := clientCertificateFailure(err, clientCertRequested.Load(), clientCertSelected.Load()); err != nil {
			return err
		}
		if !tlsOK.Load() {
			if cfg.Transport == "grpc" {
				return errors.New("TLS handshake failed (gRPC requires HTTP/2 negotiation)")
			}
			return errors.New("TLS handshake failed")
		}
	}
	if err != nil {
		if cfg.Transport == "grpc" {
			return errors.New("HTTP/2 ingress health request failed")
		}
		return errors.New("HTTP ingress health request failed")
	}
	defer res.Body.Close()
	if cfg.Transport == "grpc" && res.ProtoMajor != 2 {
		return errors.New("gRPC requires HTTP/2 on the ingress")
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("ingress health returned HTTP %d", res.StatusCode)
	}
	report(fmt.Sprintf("Ingress health returned HTTP 200 over HTTP/%d.%d", res.ProtoMajor, res.ProtoMinor))
	return nil
}

func clientCertificateFailure(err error, requested, selected bool) error {
	// crypto/tls exposes TCP peer alerts through net.OpError with a private
	// error type. Classify only known alerts and never report the raw error.
	var peer *net.OpError
	if errors.As(err, &peer) && peer.Op == "remote error" {
		switch peer.Err.Error() {
		case "tls: certificate required":
			return errors.New("TLS server requires a client certificate")
		case "tls: bad certificate", "tls: unsupported certificate", "tls: revoked certificate",
			"tls: expired certificate", "tls: unknown certificate", "tls: unknown certificate authority":
			if selected {
				return errors.New("TLS server rejected the client certificate")
			}
		}
	}
	if requested && err != nil {
		// The transport can lose the peer alert if it sees the connection
		// close first. Report the observed request without guessing why it closed.
		return errors.New("ingress connection failed after the TLS server requested a client certificate")
	}
	return nil
}
