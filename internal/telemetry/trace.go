package telemetry

import (
	"context"
	"crypto/tls"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const traceExportTimeout = 2 * time.Second

var traceResource = resource.NewSchemaless(attribute.String("service.name", "restate-connect"))

func newTraceProvider(endpoint *url.URL) (*sdktrace.TracerProvider, error) {
	transport := &http.Transport{
		ForceAttemptHTTP2:      true,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		IdleConnTimeout:        30 * time.Second,
		MaxResponseHeaderBytes: 16 << 10,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   traceExportTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	exporter, err := otlptracehttp.New(context.Background(),
		otlptracehttp.WithEndpointURL(endpoint.String()),
		otlptracehttp.WithHTTPClient(client),
		otlptracehttp.WithTLSClientConfig(nil),
		otlptracehttp.WithHeaders(nil),
		otlptracehttp.WithEncoding(otlptracehttp.EncodingProtobuf),
		otlptracehttp.WithCompression(otlptracehttp.NoCompression),
		otlptracehttp.WithMaxResponseSize(16<<10),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
	)
	if err != nil {
		return nil, errors.New("cannot initialize the OTLP HTTP trace exporter")
	}
	return sdktrace.NewTracerProvider(
		sdktrace.WithResource(traceResource),
		sdktrace.WithoutPanicRecording(),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithBatcher(traceExporter{exporter, client},
			sdktrace.WithMaxQueueSize(2048),
			sdktrace.WithMaxExportBatchSize(512),
			sdktrace.WithBatchTimeout(time.Second),
			sdktrace.WithExportTimeout(traceExportTimeout),
		),
	), nil
}

type traceExporter struct {
	sdktrace.SpanExporter
	client *http.Client
}

type traceExportSpan struct{ sdktrace.ReadOnlySpan }

func (traceExportSpan) Resource() *resource.Resource { return traceResource }

func (e traceExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	// The SDK merges ambient resource attributes into the provider resource.
	// Export only the configured service name.
	for i, span := range spans {
		spans[i] = traceExportSpan{span}
	}
	if err := e.SpanExporter.ExportSpans(ctx, spans); err != nil {
		// Collector response bodies and connection URLs may contain sensitive data.
		return errors.New("OTLP HTTP trace export failed")
	}
	return nil
}

func (e traceExporter) Shutdown(ctx context.Context) error {
	defer e.client.CloseIdleConnections()
	return e.SpanExporter.Shutdown(ctx)
}

// Begin starts one logical ingestion span and extracts valid upstream W3C trace
// context. The returned context should be reused for every attempt of the send.
func (t *Telemetry) Begin(ctx context.Context, transport, traceparent, tracestate string) (context.Context, func(error)) {
	if t == nil || !t.propagate {
		return ctx, ignoreSendOutcome
	}
	if len(traceparent) >= 55 && len(traceparent) <= 512 &&
		(!strings.HasPrefix(traceparent, "00-") || len(traceparent) == 55) {
		if len(tracestate) > 512 {
			tracestate = ""
		}
		ctx = (propagation.TraceContext{}).Extract(ctx, propagation.MapCarrier{
			"traceparent": traceparent,
			"tracestate":  tracestate,
		})
	}
	// Decide locally, independently of producer-controlled IDs and flags.
	// When skipping a span, preserve the upstream trace and sampling decision.
	parent := trace.SpanContextFromContext(ctx)
	if !t.sample(parent, rand.Float64()) {
		return ctx, ignoreSendOutcome
	}
	ctx, span := t.tracer.Start(ctx, "restate.ingest",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("restate.transport", transportLabel(transport))),
	)
	return ctx, func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, "ingestion failed")
		}
		span.End()
	}
}

func (t *Telemetry) sample(parent trace.SpanContext, draw float64) bool {
	return draw < t.sampleRatio && (!parent.IsValid() || parent.IsSampled())
}

func ignoreSendOutcome(error) {}

// Inject writes W3C trace context to outgoing transport headers.
func (t *Telemetry) Inject(ctx context.Context, set func(key, value string)) {
	if t == nil || !t.propagate {
		return
	}
	carrier := propagation.MapCarrier{}
	(propagation.TraceContext{}).Inject(ctx, carrier)
	for key, value := range carrier {
		set(key, value)
	}
}
