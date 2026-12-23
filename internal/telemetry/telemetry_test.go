package telemetry

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestConfig(t *testing.T) {
	for _, tc := range []struct {
		cfg  Config
		want string
	}{
		{Config{MetricsAddress: "0.0.0.0:1234"}, "127.0.0.1:9464 or [::1]:9464"},
		{Config{MetricsAddress: "localhost:1234"}, "127.0.0.1:9464 or [::1]:9464"},
		{Config{MetricsAddress: "127.0.0.1:http"}, "numeric port"},
		{Config{MetricsAddress: "secret:1234"}, "literal loopback IP address"},
		{Config{TraceEndpoint: "http://localhost:4318"}, "http://127.0.0.1:4318 or http://[::1]:4318"},
		{Config{TraceEndpoint: "http://192.0.2.1:4318"}, "HTTPS for other hosts"},
		{Config{TraceEndpoint: "http://secret:4318"}, "HTTPS for other hosts"},
		{Config{TraceEndpoint: "https://secret@collector.example/v1/traces"}, "without credentials"},
		{Config{TraceEndpoint: "https://collector.example/v1/traces?secret=1"}, "without credentials"},
		{Config{TraceSampleRatio: math.NaN()}, "between 0 and 1"},
		{Config{TraceSampleRatio: 1.1}, "between 0 and 1"},
	} {
		err := tc.cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("invalid telemetry config returned %v, want %q", err, tc.want)
		}
	}
	for _, cfg := range []Config{
		{},
		{MetricsAddress: "[::1]:0", TraceEndpoint: "http://[::1]:4318"},
		{MetricsAddress: "127.0.0.1:0", TraceEndpoint: "https://collector.example/custom", TraceSampleRatio: 1},
	} {
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate(%+v) returned %v", cfg, err)
		}
	}
	telemetry, err := New(Config{})
	if err != nil || telemetry != nil {
		t.Fatalf("New with no telemetry configured returned %v, %v", telemetry, err)
	}
	ctx, finish := telemetry.Begin(t.Context(), "http", "", "")
	finish(nil)
	telemetry.Inject(ctx, func(string, string) { t.Error("unexpected trace header") })
	if err := telemetry.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPrometheusScrape(t *testing.T) {
	telemetry, err := New(Config{MetricsAddress: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = telemetry.Close(context.Background()) })

	telemetry.DurableAccept("http")
	telemetry.HTTPDuplicateAccept()
	telemetry.SendFailure("grpc", "timeout")
	telemetry.SendFailure("event-id", "sensitive error text")
	telemetry.Retry("grpc")
	telemetry.AddPending("grpc", 2)
	telemetry.AddPending("grpc", -1)
	telemetry.ObserveDuration("http", 10*time.Millisecond)
	telemetry.GRPCStall()
	telemetry.ObserveCommitLatency(5 * time.Millisecond)
	telemetry.ReplaySkip("http")

	client := &http.Client{Timeout: 2 * time.Second}
	res, err := client.Get("http://" + telemetry.MetricsAddress() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("read metrics returned status %d, %v", res.StatusCode, err)
	}
	for _, want := range []string{
		`restate_ingest_durable_accepts_total{transport="http"} 1`,
		`restate_ingest_http_duplicate_accepts_total 1`,
		`restate_ingest_send_failures_total{class="timeout",transport="grpc"} 1`,
		`restate_ingest_send_failures_total{class="other",transport="other"} 1`,
		`restate_ingest_retries_total{transport="grpc"} 1`,
		`restate_ingest_pending{transport="grpc"} 1`,
		`restate_ingest_send_duration_seconds_count{transport="http"} 1`,
		`restate_ingest_grpc_stalls_total 1`,
		`restate_ingest_grpc_commit_latency_seconds_count 1`,
		`restate_ingest_replay_skips_total{transport="http"} 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("expected metrics scrape to include %q", want)
		}
	}
	for _, secret := range []string{"event-id", "sensitive error text"} {
		if strings.Contains(string(body), secret) {
			t.Errorf("metrics exposed %q", secret)
		}
	}
}

func TestConcurrentClose(t *testing.T) {
	for range 10 {
		telemetry, err := New(Config{MetricsAddress: "127.0.0.1:0"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var closing sync.WaitGroup
		closing.Go(func() { _ = telemetry.Close(ctx) })
		closing.Go(func() {
			if err := telemetry.Close(t.Context()); err != nil {
				t.Error(err)
			}
		})
		closing.Wait()
		listener, err := net.Listen("tcp", telemetry.MetricsAddress())
		if err != nil {
			t.Fatalf("metrics address still occupied after Close: %v", err)
		}
		_ = listener.Close()
	}
}

func TestOTLPTraceAndW3CPropagation(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://192.0.2.1:4318")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=ambient-secret")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "internal=ambient-secret")

	requests := make(chan *collector.ExportTraceServiceRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v1/traces" || req.Method != http.MethodPost || req.Header.Get("Content-Type") != "application/x-protobuf" {
			t.Error("unexpected OTLP request")
		}
		if req.Header.Get("Authorization") != "" {
			t.Error("ambient exporter authorization was sent")
		}
		data, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var traces collector.ExportTraceServiceRequest
		if err := proto.Unmarshal(data, &traces); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests <- &traces
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(server.Close)
	telemetry, err := New(Config{TraceEndpoint: server.URL, TraceSampleRatio: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = telemetry.Close(context.Background()) })

	const inbound = "00-11111111111111111111111111111111-2222222222222222-01"
	ctx, finish := telemetry.Begin(t.Context(), "grpc", inbound, "vendor=opaque")
	headers := make(http.Header)
	telemetry.Inject(ctx, headers.Set)
	if after := headers.Get("traceparent"); !strings.HasPrefix(after, "00-11111111111111111111111111111111-") || after == inbound {
		t.Errorf("outgoing traceparent did not preserve the trace and start a child: %q", after)
	}
	if state := headers.Get("tracestate"); state != "vendor=opaque" {
		t.Errorf("outgoing tracestate was %q", state)
	}
	finish(errors.New("sensitive send error"))

	ctx, finish = telemetry.Begin(t.Context(), "http", inbound+"-", "vendor=discard")
	headers = make(http.Header)
	telemetry.Inject(ctx, headers.Set)
	if after := headers.Get("traceparent"); after == "" || strings.HasPrefix(after, "00-11111111111111111111111111111111-") || headers.Get("tracestate") != "" {
		t.Errorf("outgoing headers reused invalid input: %v", headers)
	}
	finish(nil)
	if err := telemetry.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	var spans []*tracepb.Span
	for len(requests) > 0 {
		for _, resource := range (<-requests).GetResourceSpans() {
			attributes := resource.GetResource().GetAttributes()
			if len(attributes) != 1 || attributes[0].GetKey() != "service.name" || attributes[0].GetValue().GetStringValue() != "restate-connect" {
				t.Errorf("unexpected resource attributes %v", attributes)
			}
			for _, scope := range resource.GetScopeSpans() {
				spans = append(spans, scope.GetSpans()...)
			}
		}
	}
	if len(spans) != 2 {
		t.Fatalf("received %d spans, want 2", len(spans))
	}
	for _, span := range spans {
		if span.GetName() != "restate.ingest" || len(span.GetAttributes()) != 1 || len(span.GetEvents()) != 0 {
			t.Errorf("unexpected span contents %v", span)
		}
		if len(span.GetParentSpanId()) > 0 && span.GetStatus().GetMessage() != "ingestion failed" {
			t.Errorf("unexpected failed span status %v", span.GetStatus())
		}
	}
}

func TestLocalSamplingAndUpstreamFlags(t *testing.T) {
	for _, ratio := range []float64{0, 0.01} {
		obs, err := New(Config{TraceEndpoint: "http://127.0.0.1:1", TraceSampleRatio: ratio})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = obs.Close(context.Background()) })
		for _, flags := range []string{"00", "01"} {
			inbound := "00-11111111111111111111111111111111-2222222222222222-" + flags
			parent := (propagation.TraceContext{}).Extract(t.Context(), propagation.MapCarrier{"traceparent": inbound})
			sc := trace.SpanContextFromContext(parent)
			if obs.sample(sc, 0.5) || obs.sample(sc, 0) != (ratio > 0 && flags == "01") {
				t.Fatalf("remote trace flags %s bypassed local sampling at %v", flags, ratio)
			}
			if ratio > 0 && flags == "01" {
				continue // The local draw is random for this case.
			}
			ctx, finish := obs.Begin(t.Context(), "http", inbound, "vendor=test")
			headers := make(http.Header)
			obs.Inject(ctx, headers.Set)
			finish(nil)
			if headers.Get("traceparent") != inbound || headers.Get("tracestate") != "vendor=test" {
				t.Fatalf("changed upstream sampling or state: %v", headers)
			}
		}
	}
}
