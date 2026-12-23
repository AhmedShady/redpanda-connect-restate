// Package telemetry provides opt-in metrics and tracing for Restate ingestion.
package telemetry

import (
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Config enables a loopback Prometheus listener and an OTLP/HTTP trace exporter.
// Empty addresses disable their respective signals. TraceSampleRatio controls
// local sampling. A zero ratio only propagates validated upstream context.
type Config struct {
	MetricsAddress   string
	TraceEndpoint    string
	TraceSampleRatio float64
}

// Validate checks the configuration without starting a listener or exporter.
func (c Config) Validate() error {
	_, err := c.validate()
	return err
}

func (c Config) validate() (*url.URL, error) {
	if c.MetricsAddress != "" {
		addr, err := netip.ParseAddrPort(c.MetricsAddress)
		if err != nil || !addr.Addr().IsLoopback() || addr.Addr().Zone() != "" {
			return nil, errors.New("metrics_address must contain a literal loopback IP address and numeric port, such as 127.0.0.1:9464 or [::1]:9464")
		}
	}
	if math.IsNaN(c.TraceSampleRatio) || c.TraceSampleRatio < 0 || c.TraceSampleRatio > 1 {
		return nil, errors.New("trace_sample_ratio must be between 0 and 1")
	}
	if c.TraceEndpoint == "" {
		return nil, nil
	}
	endpoint, err := url.Parse(c.TraceEndpoint)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil ||
		strings.ContainsAny(c.TraceEndpoint, "?#%") || strings.HasSuffix(endpoint.Host, ":") {
		return nil, errors.New("trace_endpoint must be an HTTP(S) URL without credentials, query or fragment")
	}
	if port := endpoint.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, errors.New("trace_endpoint has an invalid port")
		}
	}
	switch endpoint.Scheme {
	case "http":
		addr, _ := netip.ParseAddr(endpoint.Hostname())
		if !addr.IsLoopback() {
			return nil, errors.New("plaintext trace_endpoint is restricted to literal loopback IP addresses. Use http://127.0.0.1:4318 or http://[::1]:4318 for a local collector, or HTTPS for other hosts")
		}
	case "https":
	default:
		return nil, errors.New("trace_endpoint scheme must be http or https")
	}
	if endpoint.Path == "" {
		endpoint.Path = "/v1/traces"
	}
	return endpoint, nil
}

// Telemetry owns one scrape listener and one trace provider. Its methods are
// safe for concurrent use. A nil receiver disables telemetry.
type Telemetry struct {
	metrics        *metrics
	metricsAddress string
	server         *http.Server
	serveDone      chan struct{}
	provider       *sdktrace.TracerProvider
	propagate      bool
	sampleRatio    float64
	tracer         trace.Tracer
	closeOnce      sync.Once
	closed         chan struct{}
	closeErr       error
}

// New initializes the enabled signals. With neither signal enabled it returns nil.
func New(cfg Config) (*Telemetry, error) {
	endpoint, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	if cfg.MetricsAddress == "" && endpoint == nil {
		return nil, nil
	}
	t := &Telemetry{closed: make(chan struct{}), propagate: endpoint != nil, sampleRatio: cfg.TraceSampleRatio}
	var listener net.Listener
	if cfg.MetricsAddress != "" {
		listener, err = net.Listen("tcp", cfg.MetricsAddress)
		if err != nil {
			return nil, err
		}
	}
	if endpoint != nil && cfg.TraceSampleRatio > 0 {
		t.provider, err = newTraceProvider(endpoint)
		if err != nil {
			if listener != nil {
				_ = listener.Close()
			}
			return nil, err
		}
		t.tracer = t.provider.Tracer("restate-connect/ingest")
	}
	if listener != nil {
		var handler http.Handler
		t.metrics, handler = newMetrics()
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", handler)
		t.server = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 2 * time.Second,
			ReadTimeout:       5 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       30 * time.Second,
			MaxHeaderBytes:    16 << 10,
		}
		t.metricsAddress = listener.Addr().String()
		t.serveDone = make(chan struct{})
		go func() {
			defer close(t.serveDone)
			_ = t.server.Serve(listener)
		}()
	}
	return t, nil
}

// MetricsAddress returns the listener address, including the port assigned for :0.
func (t *Telemetry) MetricsAddress() string {
	if t == nil {
		return ""
	}
	return t.metricsAddress
}

// Close stops scraping and flushes queued traces. Cleanup proceeds on a bounded
// background context so a canceled caller cannot leave a listener running.
func (t *Telemetry) Close(ctx context.Context) error {
	if t == nil || t.closed == nil {
		return nil
	}
	t.closeOnce.Do(func() {
		// Release the port before returning, even if the caller canceled.
		if t.server != nil {
			t.closeErr = t.server.Close()
			<-t.serveDone
		}
		go t.shutdown()
	})
	select {
	case <-t.closed:
		return t.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *Telemetry) shutdown() {
	defer close(t.closed)
	if t.provider != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		t.closeErr = errors.Join(t.closeErr, t.provider.Shutdown(ctx))
	}
}

func transportLabel(transport string) string {
	switch transport {
	case "http", "grpc":
		return transport
	default:
		return "other"
	}
}
