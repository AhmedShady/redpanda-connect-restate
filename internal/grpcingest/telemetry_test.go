package grpcingest

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AhmedShady/redpanda-connect-restate/internal/telemetry"
	"github.com/AhmedShady/redpanda-connect-restate/internal/transport"
)

func TestTraceAndMetricsOnFlowControlledStream(t *testing.T) {
	svc, addr := listen(t)
	obs, err := telemetry.New(telemetry.Config{MetricsAddress: "127.0.0.1:0", TraceEndpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = obs.Close(context.Background()) })
	s := newTestSender(t, transport.Config{Endpoint: "http://" + addr, Telemetry: obs})
	const parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00"
	ctx, finish := obs.Begin(t.Context(), "grpc", parent, "test=active")
	defer finish(nil)
	first := event("first")
	first.Payload = make([]byte, initialCredit)
	result := sendWithContext(ctx, s, first)
	stream := nextStream(t, svc)
	inv := invocation(t, stream, 0, first)
	if !strings.HasPrefix(inv.TraceParent, parent[:36]) || inv.TraceState != "test=active" {
		t.Error("missing trace context")
	}
	success(t, stream, 0, result)
	second := sendWithContext(ctx, s, event("next"))
	scrape := func() string {
		r, err := http.Get("http://" + obs.MetricsAddress() + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	deadline, cancel := context.WithTimeout(ctx, testTimeout)
	defer cancel()
	for !strings.Contains(scrape(), "restate_ingest_grpc_stalls_total 1\n") {
		if deadline.Err() != nil {
			t.Fatal("credit wait not recorded")
		}
		time.Sleep(time.Millisecond)
	}
	response(t, stream, window(initialCredit))
	invocation(t, stream, 1, event("next"))
	success(t, stream, 1, second)
	for _, sample := range []string{
		"grpc_commit_latency_seconds_count 2",
		"grpc_admission_seconds_count 2",
		"grpc_queue_seconds_count 2",
		"grpc_write_seconds_count 2",
		"grpc_ack_seconds_count 2",
		`grpc_stream_attempts_total{stream="0"} 2`,
	} {
		for !strings.Contains(scrape(), "restate_ingest_"+sample+"\n") {
			if deadline.Err() != nil {
				t.Fatalf("metric missing: %s", sample)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

func TestWindowedQueueGauge(t *testing.T) {
	svc, addr := listen(t)
	obs, err := telemetry.New(telemetry.Config{MetricsAddress: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = obs.Close(context.Background()) })
	s := newTestSender(t, transport.Config{
		Endpoint: "http://" + addr, GRPCAdmission: "windowed", Telemetry: obs,
	})
	first := send(t, s, event("1"))
	stream := nextStream(t, svc)
	invocation(t, stream, 0, event("1"))
	check := func(want string) {
		t.Helper()
		r, err := http.Get("http://" + obs.MetricsAddress() + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(b), `restate_ingest_grpc_queue_target_bytes{stream="0"} `+want+"\n") {
			t.Errorf("expected queue target %s, read error %v", want, err)
		}
	}
	check("32768")
	response(t, stream, window(96<<10))
	// The commit follows the window update on the same stream.
	success(t, stream, 0, first)
	check("49152")
}
