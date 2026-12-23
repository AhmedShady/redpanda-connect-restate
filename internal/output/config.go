package output

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/grpcingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/httpingest"
	"github.com/AhmedShady/redpanda-connect-restate/internal/telemetry"
)

type Config struct {
	Ordering         string  `json:"ordering"`
	OrderingKey      string  `json:"ordering_key"`
	Transport        string  `json:"transport"`
	Endpoint         string  `json:"endpoint"`
	Service          string  `json:"service"`
	Handler          string  `json:"handler"`
	Key              string  `json:"key"`
	Namespace        string  `json:"namespace"`
	IdempotencyKey   string  `json:"idempotency_key"`
	ContentType      string  `json:"content_type"`
	TokenEnv         string  `json:"token_env"`
	TokenFile        string  `json:"token_file"`
	TLSCAFile        string  `json:"tls_ca_file"`
	TLSCertFile      string  `json:"tls_cert_file"`
	TLSKeyFile       string  `json:"tls_key_file"`
	MaxInFlight      int     `json:"max_in_flight"`
	Concurrency      int     `json:"concurrency"`
	ConcurrencyScope string  `json:"concurrency_scope"`
	GRPCStreams      int     `json:"grpc_streams"`
	GRPCAdmission    string  `json:"grpc_admission"`
	Timeout          string  `json:"timeout"`
	MaxRetries       int     `json:"max_retries"`
	MetricsAddress   string  `json:"metrics_address"`
	TraceEndpoint    string  `json:"trace_endpoint"`
	TraceSampleRatio float64 `json:"trace_sample_ratio"`
}

// DefaultConfig returns the defaults used by the plugin manifest.
func DefaultConfig() Config {
	return Config{
		Ordering: "strict", ContentType: "application/json", MaxInFlight: 1,
		Concurrency: 1, ConcurrencyScope: "batch", GRPCStreams: 1, GRPCAdmission: "credit",
		Timeout: "10s", MaxRetries: 2, TraceSampleRatio: 0.01,
	}
}

func New(cfg Config) (service.BatchOutput, int, service.BatchPolicy, error) {
	out, err := newOutput(cfg)
	if err != nil {
		return nil, 0, service.BatchPolicy{}, err
	}
	return out, cfg.MaxInFlight, service.BatchPolicy{}, nil
}

func newOutput(c Config) (*output, error) {
	o, err := prepareConfig(c)
	if err != nil {
		return nil, err
	}
	o.client.Telemetry, err = telemetry.New(c.telemetryConfig())
	if err != nil {
		return nil, err
	}
	if c.Transport == "http" {
		o.sender, err = httpingest.New(o.client)
	} else {
		o.sender, err = grpcingest.NewPool(o.client, c.GRPCStreams)
	}
	if err != nil {
		_ = o.client.Telemetry.Close(context.Background())
		return nil, err
	}
	return o, nil
}

func (c Config) telemetryConfig() telemetry.Config {
	return telemetry.Config{MetricsAddress: c.MetricsAddress, TraceEndpoint: c.TraceEndpoint, TraceSampleRatio: c.TraceSampleRatio}
}

func prepareConfig(c Config) (*output, error) {
	if err := c.telemetryConfig().Validate(); err != nil {
		return nil, err
	}
	if c.MaxInFlight < 1 || c.MaxInFlight > 64 {
		return nil, errors.New("max_in_flight must be between 1 and 64")
	}
	if c.Concurrency < 1 || c.Concurrency > 1024 {
		return nil, errors.New("concurrency must be between 1 and 1024")
	}
	limit := c.Concurrency * c.MaxInFlight
	switch c.ConcurrencyScope {
	case "", "batch":
		if limit > 1024 {
			return nil, errors.New("concurrency times max_in_flight cannot exceed 1024")
		}
	case "output":
		if c.Ordering != "unordered" {
			return nil, errors.New("output concurrency scope requires unordered delivery")
		}
		limit = c.Concurrency
	default:
		return nil, errors.New("concurrency_scope must be batch or output")
	}
	switch c.Ordering {
	case "strict":
		if c.Concurrency != 1 {
			return nil, errors.New("strict ordering requires concurrency of 1")
		}
	case "per_key":
		if c.OrderingKey == "" && c.Key == "" {
			return nil, errors.New("per_key ordering requires ordering_key or key")
		}
	case "unordered":
	default:
		return nil, errors.New("ordering must be strict, per_key or unordered")
	}
	if c.Ordering != "per_key" && c.OrderingKey != "" {
		return nil, errors.New("ordering_key requires per_key ordering")
	}
	if c.Ordering != "unordered" && c.MaxInFlight != 1 {
		return nil, errors.New("concurrent batches require unordered delivery, set max_in_flight to 1")
	}
	if c.MaxRetries < 0 || c.MaxRetries > 8 {
		return nil, errors.New("max_retries must be between 0 and 8")
	}
	timeout, err := time.ParseDuration(c.Timeout)
	if err != nil || timeout <= 0 || timeout > 5*time.Minute {
		return nil, errors.New("timeout must be positive and at most 5m")
	}
	if !namespacePattern.MatchString(c.Namespace) || !ingest.ValidID(c.Namespace) {
		return nil, errors.New("namespace must be a stable feed identifier (letters, digits, dot, dash or underscore)")
	}
	inv := ingest.Invocation{Service: c.Service, Handler: c.Handler, ContentType: c.ContentType}
	if err := inv.ValidateRoute(); err != nil {
		return nil, err
	}
	id, err := selector(c.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("idempotency_key: %w", err)
	}
	var key, orderingKey lookup
	if c.Key != "" {
		if key, err = selector(c.Key); err != nil {
			return nil, fmt.Errorf("key: %w", err)
		}
	}
	if c.OrderingKey != "" {
		if orderingKey, err = selector(c.OrderingKey); err != nil {
			return nil, fmt.Errorf("ordering_key: %w", err)
		}
	}
	switch c.GRPCAdmission {
	case "", "credit":
	case "buffered", "windowed":
		if c.Transport != "grpc" {
			return nil, errors.New("buffered or windowed grpc_admission requires the grpc transport")
		}
	default:
		return nil, errors.New("grpc_admission must be credit, buffered or windowed")
	}
	switch c.Transport {
	case "http":
		if c.GRPCStreams != 1 {
			return nil, errors.New("grpc_streams requires the grpc transport")
		}
	case "grpc":
		if c.GRPCStreams < 1 || c.GRPCStreams > 8 {
			return nil, errors.New("grpc_streams must be between 1 and 8")
		}
		if c.GRPCStreams > limit {
			return nil, errors.New("grpc_streams cannot exceed send concurrency")
		}
	default:
		return nil, errors.New("transport must be http or grpc")
	}
	client, err := c.ingestConfig()
	if err != nil {
		return nil, err
	}
	if c.GRPCAdmission == "buffered" || c.GRPCAdmission == "windowed" {
		// Timed-out calls can still be queued. Bound outstanding records on
		// each producer, including any abandoned acknowledgements.
		client.GRPCMaxPending = (limit + c.GRPCStreams - 1) / c.GRPCStreams
	}
	var slots chan struct{}
	if c.ConcurrencyScope == "output" && c.MaxInFlight > 1 {
		slots = make(chan struct{}, limit)
	}
	return &output{
		sharedSlots: slots,
		client:      client, route: inv, transport: c.Transport,
		perKey: c.Ordering == "per_key", orderingKey: orderingKey,
		concurrency: c.Concurrency, singleBatch: c.MaxInFlight == 1,
		namespace: c.Namespace, id: id, key: key,
		timeout: timeout, retries: c.MaxRetries,
	}, nil
}

var (
	namespacePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	selectorPattern  = regexp.MustCompile(`^\$\{!\s*(?:@([A-Za-z0-9_-]+)|meta\("([A-Za-z0-9_.-]+)"\)|(json\("[A-Za-z0-9_.-]+"\)))\s*\}$`)
)

type lookup func(*service.Message) (string, bool)

// Only accept string values. Converting a JSON number or a missing field
// to text could silently collapse distinct event identities.
func selector(expr string) (lookup, error) {
	match := selectorPattern.FindStringSubmatch(expr)
	if match == nil {
		return nil, errors.New("expected a single metadata or JSON field lookup")
	}
	if match[3] == "" {
		name := cmp.Or(match[1], match[2]) // @name and meta("name") both read input metadata.
		return func(msg *service.Message) (string, bool) {
			value, _ := msg.MetaGetImmut(name)
			str, ok := value.(string)
			return str, ok
		}, nil
	}
	q, err := bloblang.Parse("root = " + match[3])
	if err != nil {
		return nil, errors.New("invalid field lookup")
	}
	return func(msg *service.Message) (string, bool) {
		value, err := msg.BloblangQueryValue(q)
		str, ok := value.(string)
		return str, ok && err == nil
	}, nil
}
