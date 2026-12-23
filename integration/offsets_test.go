//go:build restate_offsets

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func TestOffsetReplay(t *testing.T) {
	endpoint := os.Getenv("RESTATE_OFFSET_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("run with integration/run.sh offsets")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" {
		t.Fatal("expected the loopback fixture endpoint")
	}
	const (
		sparse = 1_800_000_000_000_000_037
		gap    = sparse + 1
		higher = math.MaxUint64
	)

	invocation := func(offset uint64, handler string) ingest.Invocation {
		return ingest.Invocation{
			Service: "Ledger", Handler: handler, Key: "offset-replay",
			ContentType: "application/json",
			Payload:     fmt.Appendf(nil, `{"type":"single_phase","debit_account":{"id":"offset-replay"},"transfer":{"id":"%d"}}`, offset),
		}
	}
	open := func(t *testing.T, producerID string) (context.Context, *ingest.ExactlyOnceProducer) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		t.Cleanup(cancel)
		client, err := ingest.NewClient(ingest.ClientOptions{Endpoint: endpoint})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		producer, err := client.NewExactlyOnceProducer(ctx, producerID, ingest.ProducerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return ctx, producer
	}
	produce := func(t *testing.T, producerID string, reject bool, offsets ...uint64) {
		t.Helper()
		ctx, producer := open(t, producerID)
		for _, offset := range offsets {
			ack, err := producer.Send(ctx, offset, invocation(offset, "apply"))
			if err != nil {
				t.Fatalf("send offset %d: %v", offset, err)
			}
			if ack.Offset() != offset {
				t.Fatalf("acknowledgement offset %d, want %d", ack.Offset(), offset)
			}
			if err := ack.Wait(ctx); err != nil {
				t.Fatalf("wait for offset %d: %v", offset, err)
			}
			got, ok, err := producer.Flush(ctx)
			if err != nil || !ok || got != offset {
				t.Fatalf("unexpected flush after offset %d: (%d, %v, %v)", offset, got, ok, err)
			}
		}
		if reject {
			bad, err := producer.Send(ctx, gap, invocation(gap, "missing"))
			if err != nil {
				t.Fatalf("admit rejected offset %d: %v", gap, err)
			}
			later, admissionErr := producer.Send(ctx, higher, invocation(higher, "apply"))
			rejection := bad.Wait(ctx)
			if rejection == nil || ctx.Err() != nil || ingest.IsTransient(rejection) || !errors.Is(rejection, producer.Err()) {
				t.Fatalf("expected a terminal record rejection, got %v", rejection)
			}
			if later != nil {
				admissionErr = later.Wait(ctx)
			}
			if !ingest.IsTransient(admissionErr) {
				t.Fatalf("expected a retryable failure for the later offset, got %v", admissionErr)
			}
			if got, ok := producer.LastCommitted(); !ok || got != sparse {
				t.Fatalf("watermark after rejection = (%d, %v), want (%d, true)", got, ok, uint64(sparse))
			}
			return
		}
		if err := producer.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("initial", func(t *testing.T) {
		produce(t, "offset-replay", false, 0, sparse)
	})
	t.Run("reject", func(t *testing.T) {
		produce(t, "offset-replay", true, sparse)
	})
	t.Run("repair", func(t *testing.T) {
		produce(t, "offset-replay", false, 0, sparse, gap, higher)
	})
	t.Run("prefix", func(t *testing.T) {
		// The server has already committed higher on the previous stream.
		// A replay must only confirm offsets submitted on this one.
		ctx, producer := open(t, "offset-replay")
		for _, offset := range []uint64{0, sparse, gap} {
			if _, err := producer.Send(ctx, offset, invocation(offset, "apply")); err != nil {
				t.Fatal(err)
			}
		}
		if got, ok, err := producer.Flush(ctx); err != nil || !ok || got != gap {
			t.Fatalf("replayed prefix = (%d, %v, %v), want %d", got, ok, err, gap)
		}
		if err := producer.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("independent", func(t *testing.T) {
		produce(t, "offset-replay-independent", false, sparse)
	})
}
