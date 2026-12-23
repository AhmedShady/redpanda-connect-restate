package ingest

import (
	"context"
	"crypto/tls"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb"
)

func TestEndpoint(t *testing.T) {
	for _, endpoint := range []string{"http://127.0.0.1:8080", "http://[::1]:8080", "https://example.com"} {
		if err := (ClientOptions{Endpoint: endpoint}).Validate(); err != nil {
			t.Error(err)
		}
	}
	for _, endpoint := range []string{"http://localhost:8080", "http://restate:8080", "http://192.0.2.1:8080"} {
		err := (ClientOptions{Endpoint: endpoint}).Validate()
		if err == nil || !strings.Contains(err.Error(), "http://127.0.0.1:8080") ||
			!strings.Contains(err.Error(), "http://[::1]:8080") || !strings.Contains(err.Error(), "HTTPS") ||
			strings.Contains(err.Error(), endpoint) {
			t.Errorf("Validate(%q) returned %v", endpoint, err)
		}
	}
	for _, endpoint := range []string{"", "grpc://127.0.0.1", "https://a:65536", "https://a:0", "https://a/path", "https://user:private@example.com", "https://a?token=private", "https://a#private", "https://a:"} {
		if err := (ClientOptions{Endpoint: endpoint}).Validate(); err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("invalid endpoint returned %v", err)
		}
	}

	for _, cfg := range []ClientOptions{
		{Endpoint: "http://127.0.0.1", TLS: &tls.Config{}},
		{Endpoint: "https://example.com", TLS: &tls.Config{InsecureSkipVerify: true}},
		{Endpoint: "https://example.com", Integration: strings.Repeat("a", 65)},
		{Endpoint: "https://example.com", Keepalive: -time.Second},
	} {
		if _, err := NewClient(cfg); err == nil {
			t.Fatal("invalid client options accepted")
		}
	}
}

type unavailableIngress struct{}

func (unavailableIngress) Ingest(context.Context, ...grpc.CallOption) (pb.IngestionSvc_IngestClient, error) {
	return nil, io.EOF
}

func TestExactlyOnceProducerReleasesIDOnStartupFailure(t *testing.T) {
	client := &Client{ctx: t.Context(), rpc: unavailableIngress{}}
	for range 2 {
		p, err := client.NewExactlyOnceProducer(t.Context(), "orders/1", ProducerOptions{})
		if p != nil || !IsTransient(err) {
			t.Fatalf("expected another connection attempt, got (%v, %v)", p, err)
		}
	}
}

func TestProducerConfigurationFailsBeforeDial(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		options  ProducerOptions
	}{
		{"http://127.0.0.1", ProducerOptions{BearerToken: "private"}},
		{"https://127.0.0.1:1", ProducerOptions{BearerToken: "private\r\n"}},
		{"https://127.0.0.1:1", ProducerOptions{BearerToken: strings.Repeat("a", 8193)}},
		{"https://127.0.0.1:1", ProducerOptions{MaxPending: -1}},
		{"https://127.0.0.1:1", ProducerOptions{MaxPayloadBytes: -1}},
		{"https://127.0.0.1:1", ProducerOptions{BufferMemory: -1}},
		{"https://127.0.0.1:1", ProducerOptions{WaitForCredit: true, BufferByWindow: true}},
	} {
		client, err := NewClient(ClientOptions{Endpoint: tc.endpoint})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.NewProducer(context.Background(), tc.options); err == nil || IsTransient(err) || strings.Contains(err.Error(), "private") {
			t.Errorf("invalid configuration returned %v", err)
		}
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
