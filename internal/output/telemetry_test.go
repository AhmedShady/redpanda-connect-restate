package output

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestTraceAndMetricsAcrossHTTPRetries(t *testing.T) {
	const traceID = "0123456789abcdef0123456789abcdef"
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Traceparent"), "00-"+traceID+"-") || r.Header.Get("Tracestate") != "test=1" {
			t.Errorf("missing upstream trace on request %d", requests.Load())
		}
		switch requests.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			w.WriteHeader(http.StatusBadRequest)
		default:
			w.WriteHeader(http.StatusAccepted)
			_, _ = fmt.Fprint(w, `{"status":"PreviouslyAccepted","invocationId":"test"}`)
		}
	}))
	defer srv.Close()
	c := testConfig()
	c.MetricsAddress = "127.0.0.1:0"
	c.TraceEndpoint = srv.URL
	c.TraceSampleRatio = 0
	c.Endpoint = srv.URL
	c.MaxRetries = 1
	o := newTestOutput(t, c)
	batch := service.MessageBatch{transfer("1", "1"), transfer("2", "2")}
	for _, m := range batch {
		m.MetaSet("traceparent", "00-"+traceID+"-0123456789abcdef-00")
		m.MetaSet("tracestate", "test=1")
	}
	if err := o.WriteBatch(t.Context(), batch); err == nil {
		t.Fatal("accepted partial batch")
	}
	if err := o.WriteBatch(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 4 {
		t.Fatalf("expected four requests, got %d", requests.Load())
	}
	res, err := http.Get("http://" + o.client.Telemetry.MetricsAddress() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{
		`durable_accepts_total{transport="http"} 2`,
		`http_duplicate_accepts_total 2`,
		`retries_total{transport="http"} 1`,
		`replay_skips_total{transport="http"} 1`,
		`send_failures_total{class="transient",transport="http"} 1`,
		`send_failures_total{class="permanent",transport="http"} 1`,
		`pending{transport="http"} 0`,
		`send_duration_seconds_count{transport="http"} 3`,
		`batch_duration_seconds_count{transport="http"} 1`,
		`batch_drain_seconds_count{transport="http"} 1`,
		`batch_drain_idle_seconds_total{transport="http"} 0`,
	} {
		if !strings.Contains(string(b), "restate_ingest_"+part+"\n") {
			t.Errorf("metric missing: %s", part)
		}
	}
}

func TestInvalidTelemetryDoesNotStartOutput(t *testing.T) {
	for _, field := range []func(*Config){
		func(c *Config) { c.MetricsAddress = "0.0.0.0:8123" },
		func(c *Config) { c.TraceEndpoint = "http://example.com" },
		func(c *Config) { c.TraceSampleRatio = 2 },
	} {
		c := testConfig()
		field(&c)
		if err := ValidateConfig(c); err == nil {
			t.Fatal("accepted invalid telemetry config")
		}
	}
}

func TestFailureClassDistinguishesAbortedWork(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("a peer send was rejected"))
	if class := failureClass(ctx, ctx.Err()); class != "aborted" {
		t.Fatalf("sibling cancellation classified as %s", class)
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if class := failureClass(ctx, ctx.Err()); class != "canceled" {
		t.Fatalf("caller cancellation classified as %s", class)
	}
}
