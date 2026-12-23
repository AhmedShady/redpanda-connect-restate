package output

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func testConfig() Config {
	return Config{
		Ordering: "strict", Key: `${! json("debit_account.id") }`, IdempotencyKey: `${! meta("timestamp") }`, Transport: "http", Endpoint: "http://127.0.0.1:8080",
		Service: "Ledger", Handler: "apply", Namespace: "tb-dev-0", ContentType: "application/json",
		MaxInFlight: 1, Concurrency: 1, GRPCStreams: 1, Timeout: "2s",
	}
}

func newTestOutput(t *testing.T, c Config) *output {
	t.Helper()
	o, err := newOutput(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close(context.Background()) })
	return o
}

func transfer(ts, account string) *service.Message {
	data := fmt.Sprintf(`{"timestamp":%q,"transfer":{"id":"3","timestamp":"123"},"debit_account":{"id":%q}}`, ts, account)
	m := service.NewMessage([]byte(data))
	m.MetaSet("timestamp", ts)
	m.MetaSet("timestamp_ms", "1797629440471")
	return m
}

func TestLargeStringIdentity(t *testing.T) {
	const account = "340282366920938463463374607431768211454"
	for _, transport := range []string{"http", "grpc"} {
		c := testConfig()
		c.Transport = transport
		o := newTestOutput(t, c)
		for _, ts := range []string{"1797629440471296102", "1797629440471296103", "18446744073709551615"} {
			msg := transfer(ts, account)
			inv, err := o.invocation(msg)
			raw, _ := msg.AsBytes()
			if err != nil || inv.Key != account || inv.IdempotencyKey != "tb-dev-0/"+ts || string(inv.Payload) != string(raw) {
				t.Fatalf("%s: incorrect mapping %+v, %v", transport, inv, err)
			}
		}
	}
}

func TestConfigValidation(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.Transport = "other" },
		func(c *Config) { c.Ordering = "" },
		func(c *Config) { c.Ordering = "unspecified" },
		func(c *Config) { c.Ordering = "per_key"; c.Key = "" },
		func(c *Config) { c.Ordering = "per_key"; c.MaxInFlight = 2 },
		func(c *Config) { c.OrderingKey = `${! @group }` },
		func(c *Config) { c.Ordering = "unordered"; c.OrderingKey = `${! @group }` },
		func(c *Config) { c.Ordering = "per_key"; c.OrderingKey = "invalid" },
		func(c *Config) { c.GRPCStreams = 2 },
		func(c *Config) { c.Transport = "grpc"; c.GRPCStreams = 2 },
		func(c *Config) { c.Transport = "grpc"; c.GRPCStreams = 9; c.Ordering = "per_key"; c.Concurrency = 16 },
		func(c *Config) { c.Concurrency = 0 },
		func(c *Config) { c.Concurrency = 2 },
		func(c *Config) { c.Ordering = "per_key"; c.Concurrency = 1025 },
		func(c *Config) { c.Ordering = "unordered"; c.Concurrency = 17; c.MaxInFlight = 64 },
		func(c *Config) { c.MaxInFlight = 2 }, func(c *Config) { c.MaxInFlight = 0 },
		func(c *Config) { c.Namespace = "a/b" }, func(c *Config) { c.Timeout = "0s" },
		func(c *Config) { c.MaxRetries = -1 }, func(c *Config) { c.Handler = "../send" },
		func(c *Config) { c.IdempotencyKey = "" },
		func(c *Config) { c.IdempotencyKey = "constant" },
		func(c *Config) { c.IdempotencyKey = `orders/${! json("id") }` },
		func(c *Config) { c.IdempotencyKey = `${! env("HOME") }` },
		func(c *Config) { c.Key = `${! file("secret") }` },
	} {
		c := testConfig()
		change(&c)
		if err := ValidateConfig(c); err == nil {
			t.Errorf("accepted invalid config %+v", c)
		}
	}
}

func TestValidModes(t *testing.T) {
	for _, configure := range []func(*Config){
		func(c *Config) { c.Key = "" },
		func(c *Config) { c.Ordering = "per_key"; c.Concurrency = 1024 },
		func(c *Config) { c.Ordering = "per_key"; c.Key = ""; c.OrderingKey = `${! @group }` },
		func(c *Config) { c.Ordering = "unordered"; c.MaxInFlight = 64; c.Concurrency = 16 },
		func(c *Config) {
			c.Ordering = "unordered"
			c.Transport = "grpc"
			c.GRPCStreams = 8
			c.MaxInFlight = 2
			c.Concurrency = 4
		},
	} {
		c := testConfig()
		configure(&c)
		if err := ValidateConfig(c); err != nil {
			t.Error(err)
		}
	}
}

func TestGenericLookups(t *testing.T) {
	c := testConfig()
	c.Key = `${! json("debit_account.id") }`
	for _, expr := range []string{`${! @timestamp }`, `${! json("timestamp") }`, `${! meta("timestamp") }`} {
		c.IdempotencyKey = expr
		o := newTestOutput(t, c)
		inv, err := o.invocation(transfer("1797629440471296102", "9007199254740993"))
		if err != nil || inv.Key != "9007199254740993" || inv.IdempotencyKey != "tb-dev-0/1797629440471296102" {
			t.Fatalf("%s: %+v, %v", expr, inv, err)
		}
		for _, m := range []*service.Message{service.NewMessage([]byte("{}")), transfer("", "1"), transfer("null", "1"), transfer("1", "null"), transfer(strings.Repeat("a", 1024), "1")} {
			if _, err := o.invocation(m); err == nil {
				t.Errorf("%s: missing or invalid ID accepted", expr)
			}
		}
	}
}

type sendFunc func(context.Context, ingest.Invocation) error

func (f sendFunc) Send(ctx context.Context, inv ingest.Invocation) error { return f(ctx, inv) }
func (sendFunc) Close() error                                            { return nil }

func TestBatchFailureAndReplay(t *testing.T) {
	c := testConfig()
	c.MaxRetries = 1
	o := newTestOutput(t, c)
	_ = o.sender.Close()
	var ids []string
	o.sender = sendFunc(func(ctx context.Context, inv ingest.Invocation) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("send without a deadline")
		}
		ids = append(ids, inv.IdempotencyKey)
		switch len(ids) {
		case 1:
			return ingest.Transient(errors.New("lost acknowledgement"))
		case 3:
			return errors.New("permanent rejection")
		}
		return nil
	})
	batch := service.MessageBatch{transfer("1", "1"), transfer("2", "1"), transfer("3", "1")}
	index := batch.Index()
	err := o.WriteBatch(t.Context(), batch)
	var partial *service.BatchError
	if !errors.As(err, &partial) {
		t.Fatalf("expected partial failure, got %v", err)
	}
	var failed []int
	partial.WalkMessagesIndexedBy(index, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed = append(failed, i)
		}
		return true
	})
	slices.Sort(failed)
	if !slices.Equal(failed, []int{1, 2}) || !slices.Equal(ids, []string{"tb-dev-0/1", "tb-dev-0/1", "tb-dev-0/2"}) {
		t.Fatalf("failed=%v sent=%v", failed, ids)
	}
}

func TestCancelDuringRetry(t *testing.T) {
	o := newTestOutput(t, testConfig())
	_ = o.sender.Close()
	o.retries = 8
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o.sender = sendFunc(func(context.Context, ingest.Invocation) error {
		cancel()
		return ingest.Transient(errors.New("unavailable"))
	})
	start := time.Now()
	if err := o.send(ctx, 0, transfer("1", "1")); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatalf("expected immediate cancellation, got %v", err)
	}
}

func TestOrderingKeyRequiresString(t *testing.T) {
	c := testConfig()
	c.Ordering = "per_key"
	c.Key = ""
	c.OrderingKey = `${! json("group") }`
	o := newTestOutput(t, c)
	for _, value := range []string{`null`, `"null"`, `""`, `" "`, `"x\n"`, `9007199254740993`, `true`, `[]`, `{}`, `"` + strings.Repeat("g", 1025) + `"`} {
		msg := service.NewMessage([]byte(`{"group":` + value + `}`))
		msg.MetaSet("timestamp", "1")
		if _, err := o.event(msg); err == nil || !strings.Contains(err.Error(), "ordering_key") {
			t.Errorf("invalid ordering group %s: %v", value, err)
		}
	}
}

func TestMetadataLookupsRequireStrings(t *testing.T) {
	msg := service.NewMessage([]byte("non-JSON payload"))
	for _, expr := range []string{`${! @id }`, `${! meta("id") }`} {
		lookup, err := selector(expr)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []any{nil, 42, true, []byte("42")} {
			msg.MetaSetMut("id", value)
			if _, ok := lookup(msg); ok {
				t.Errorf("%s accepted metadata of type %T", expr, value)
			}
		}
		msg.MetaSet("id", "42")
		if id, ok := lookup(msg); !ok || id != "42" {
			t.Errorf("%s returned %q, %t", expr, id, ok)
		}
	}
}

func TestAdmissionAndConcurrencyConfig(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.ConcurrencyScope = "invalid" },
		func(c *Config) { c.Ordering = "per_key"; c.MaxInFlight = 1 },
		func(c *Config) { c.GRPCAdmission = "buffered" },
		func(c *Config) { c.GRPCAdmission = "windowed" },
		func(c *Config) { c.Transport = "grpc"; c.GRPCAdmission = "unbounded" },
		func(c *Config) { c.Transport = "grpc"; c.GRPCStreams = 3 },
	} {
		c := sharedConfig()
		change(&c)
		if err := ValidateConfig(c); err == nil {
			t.Errorf("accepted invalid config %+v", c)
		}
	}
	for _, mode := range []string{"credit", "buffered", "windowed"} {
		c := sharedConfig()
		c.Transport, c.GRPCAdmission = "grpc", mode
		c.MaxInFlight, c.Concurrency, c.GRPCStreams = 64, 1023, 8
		o := newTestOutput(t, c)
		if cap(o.sharedSlots) != 1023 || o.client.GRPCAdmission != mode {
			t.Errorf("unexpected capacity or admission for %s", mode)
		}
		if mode != "credit" && o.client.GRPCMaxPending != 128 {
			t.Errorf("expected at most 128 outstanding records per stream in %s mode", mode)
		}
	}
}
