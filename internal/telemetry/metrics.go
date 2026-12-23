package telemetry

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const metricNamespace = "restate_ingest"

type metrics struct {
	durableAccepts     *prometheus.CounterVec
	httpDuplicates     prometheus.Counter
	sendFailures       *prometheus.CounterVec
	retries            *prometheus.CounterVec
	pending            *prometheus.GaugeVec
	sendDuration       *prometheus.HistogramVec
	grpcStalls         prometheus.Counter
	grpcCommitLatency  prometheus.Histogram
	grpcAdmission      prometheus.Histogram
	grpcQueue          prometheus.Histogram
	grpcWrite          prometheus.Histogram
	grpcAck            prometheus.Histogram
	grpcStreamAttempts *prometheus.CounterVec
	grpcQueueLimit     *prometheus.GaugeVec
	batchDuration      *prometheus.HistogramVec
	batchDrain         *prometheus.HistogramVec
	batchIdle          *prometheus.CounterVec
	replaySkips        *prometheus.CounterVec
}

func newMetrics() (*metrics, http.Handler) {
	transport := []string{"transport"}
	m := &metrics{
		durableAccepts: prometheus.NewCounterVec(counterOpts("durable_accepts_total", "Invocations confirmed durably accepted by Restate, including duplicate acceptances."), transport),
		httpDuplicates: prometheus.NewCounter(counterOpts("http_duplicate_accepts_total", "HTTP acknowledgements marked PreviouslyAccepted by Restate.")),
		sendFailures:   prometheus.NewCounterVec(counterOpts("send_failures_total", "Failed ingestion send attempts by error class."), []string{"transport", "class"}),
		retries:        prometheus.NewCounterVec(counterOpts("retries_total", "Additional ingestion attempts after a failed send."), transport),
		pending: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "pending",
			Help:      "Invocations in flight awaiting a send outcome.",
		}, transport),
		sendDuration:       prometheus.NewHistogramVec(histogramOpts("send_duration_seconds", "Elapsed time of an ingestion send, including retries."), transport),
		grpcStalls:         prometheus.NewCounter(counterOpts("grpc_stalls_total", "gRPC admission waits and writer stalls on credit or capacity.")),
		grpcCommitLatency:  prometheus.NewHistogram(histogramOpts("grpc_commit_latency_seconds", "Elapsed time from gRPC submission to a durable commit.")),
		grpcAdmission:      prometheus.NewHistogram(histogramOpts("grpc_admission_seconds", "Time to admit a gRPC record including slot, credentials and capacity waits.")),
		grpcQueue:          prometheus.NewHistogram(histogramOpts("grpc_queue_seconds", "Time from admission until gRPC Send starts.")),
		grpcWrite:          prometheus.NewHistogram(histogramOpts("grpc_write_seconds", "Time inside gRPC Send, including failed writes.")),
		grpcAck:            prometheus.NewHistogram(histogramOpts("grpc_ack_seconds", "Time from the start of gRPC Send to a durable commit, including the write.")),
		grpcStreamAttempts: prometheus.NewCounterVec(counterOpts("grpc_stream_attempts_total", "Attempted sends by zero-based stream index."), []string{"stream"}),
		grpcQueueLimit: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "grpc_queue_target_bytes",
			Help:      "Most recent unsent byte target by stream in windowed mode.",
		}, []string{"stream"}),
		batchDuration: prometheus.NewHistogramVec(histogramOpts("batch_duration_seconds", "Duration of a successful batch with dedicated capacity and at least one send."), transport),
		batchDrain:    prometheus.NewHistogramVec(histogramOpts("batch_drain_seconds", "Time from the last dispatch to the last completed send in a successful batch."), transport),
		batchIdle:     prometheus.NewCounterVec(counterOpts("batch_drain_idle_seconds_total", "Idle slot seconds during batch drain divided by the batch worker count."), transport),
		replaySkips:   prometheus.NewCounterVec(counterOpts("replay_skips_total", "Previously accepted records skipped during batch replay."), transport),
	}
	for _, label := range []string{"http", "grpc"} {
		m.durableAccepts.WithLabelValues(label)
		m.retries.WithLabelValues(label)
		m.pending.WithLabelValues(label)
		m.sendDuration.WithLabelValues(label)
		m.replaySkips.WithLabelValues(label)
		m.batchDuration.WithLabelValues(label)
		m.batchDrain.WithLabelValues(label)
		m.batchIdle.WithLabelValues(label)
		for _, class := range []string{"transient", "permanent", "timeout", "canceled", "aborted"} {
			m.sendFailures.WithLabelValues(label, class)
		}
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(m.durableAccepts, m.httpDuplicates, m.sendFailures, m.retries, m.pending,
		m.sendDuration, m.grpcStalls, m.grpcCommitLatency, m.replaySkips,
		m.grpcAdmission, m.grpcQueue, m.grpcWrite, m.grpcAck, m.grpcStreamAttempts, m.grpcQueueLimit,
		m.batchDuration, m.batchDrain, m.batchIdle)
	return m, promhttp.HandlerFor(registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2})
}

// ObserveBatch records tail utilization for batches with dedicated capacity.
func (t *Telemetry) ObserveBatch(transport string, duration, drain, idle time.Duration) {
	if t != nil && t.metrics != nil {
		label := transportLabel(transport)
		t.metrics.batchDuration.WithLabelValues(label).Observe(duration.Seconds())
		t.metrics.batchDrain.WithLabelValues(label).Observe(drain.Seconds())
		t.metrics.batchIdle.WithLabelValues(label).Add(idle.Seconds())
	}
}

// GRPCStreamAttempt uses only a fixed pool index, never a routing key.
func (t *Telemetry) GRPCStreamAttempt(index int) {
	if t != nil && t.metrics != nil && index >= 0 && index < 8 {
		t.metrics.grpcStreamAttempts.WithLabelValues(strconv.Itoa(index)).Inc()
	}
}

func (t *Telemetry) SetQueueLimit(index int, limit int64) {
	if t != nil && t.metrics != nil && index >= 0 && index < 8 {
		t.metrics.grpcQueueLimit.WithLabelValues(strconv.Itoa(index)).Set(float64(limit))
	}
}

func (t *Telemetry) ObserveAdmission(d time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.grpcAdmission.Observe(d.Seconds())
	}
}

func (t *Telemetry) ObserveQueue(d time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.grpcQueue.Observe(d.Seconds())
	}
}

func (t *Telemetry) ObserveWrite(d time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.grpcWrite.Observe(d.Seconds())
	}
}

func (t *Telemetry) ObserveAck(d time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.grpcAck.Observe(d.Seconds())
	}
}

func counterOpts(name, help string) prometheus.CounterOpts {
	return prometheus.CounterOpts{Namespace: metricNamespace, Name: name, Help: help}
}

func histogramOpts(name, help string) prometheus.HistogramOpts {
	return prometheus.HistogramOpts{
		Namespace: metricNamespace,
		Name:      name,
		Help:      help,
		Buckets:   []float64{0.000001, 0.000005, 0.00001, 0.00005, 0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
	}
}

// DurableAccept counts an invocation accepted for durable processing.
func (t *Telemetry) DurableAccept(transport string) {
	if t != nil && t.metrics != nil {
		t.metrics.durableAccepts.WithLabelValues(transportLabel(transport)).Inc()
	}
}

// HTTPDuplicateAccept counts an HTTP PreviouslyAccepted acknowledgement.
func (t *Telemetry) HTTPDuplicateAccept() {
	if t != nil && t.metrics != nil {
		t.metrics.httpDuplicates.Inc()
	}
}

// SendFailure counts a failed send attempt with a bounded failure class.
func (t *Telemetry) SendFailure(transport, class string) {
	if t != nil && t.metrics != nil {
		switch class {
		case "transient", "permanent", "timeout", "canceled", "aborted":
		default:
			class = "other"
		}
		t.metrics.sendFailures.WithLabelValues(transportLabel(transport), class).Inc()
	}
}

// Retry counts an extra send attempt for the same invocation.
func (t *Telemetry) Retry(transport string) {
	if t != nil && t.metrics != nil {
		t.metrics.retries.WithLabelValues(transportLabel(transport)).Inc()
	}
}

// AddPending updates the number of invocations awaiting a send outcome.
func (t *Telemetry) AddPending(transport string, delta int) {
	if t != nil && t.metrics != nil {
		t.metrics.pending.WithLabelValues(transportLabel(transport)).Add(float64(delta))
	}
}

// ObserveDuration records the elapsed time of a logical send.
func (t *Telemetry) ObserveDuration(transport string, elapsed time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.sendDuration.WithLabelValues(transportLabel(transport)).Observe(elapsed.Seconds())
	}
}

// GRPCStall counts a send that had to wait for stream credit or capacity.
func (t *Telemetry) GRPCStall() {
	if t != nil && t.metrics != nil {
		t.metrics.grpcStalls.Inc()
	}
}

// ObserveCommitLatency records the time a submitted gRPC invocation spent awaiting commit.
func (t *Telemetry) ObserveCommitLatency(elapsed time.Duration) {
	if t != nil && t.metrics != nil {
		t.metrics.grpcCommitLatency.Observe(elapsed.Seconds())
	}
}

// ReplaySkip counts a previously accepted record skipped during batch replay.
func (t *Telemetry) ReplaySkip(transport string) {
	if t != nil && t.metrics != nil {
		t.metrics.replaySkips.WithLabelValues(transportLabel(transport)).Inc()
	}
}
