package output

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func concurrentOutput(t *testing.T, concurrency int, send sendFunc) *output {
	t.Helper()
	c := testConfig()
	c.Ordering = "per_key"
	c.Concurrency = concurrency
	return outputWithSender(t, c, send)
}

func outputWithSender(t *testing.T, c Config, send sendFunc) *output {
	t.Helper()
	o := newTestOutput(t, c)
	_ = o.sender.Close()
	o.sender = send
	return o
}

func TestStrictOrderAcrossDestinationKeys(t *testing.T) {
	var got []string
	o := outputWithSender(t, testConfig(), func(_ context.Context, inv ingest.Invocation) error {
		got = append(got, inv.Key)
		return nil
	})
	batch := service.MessageBatch{transfer("1", "beta"), transfer("2", "alpha"), transfer("3", "beta")}
	if err := o.WriteBatch(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if want := []string{"beta", "alpha", "beta"}; !slices.Equal(got, want) {
		t.Fatalf("destination order %v, want %v", got, want)
	}
}

func TestPerKeyOrderUsesSeparateSelector(t *testing.T) {
	for _, mode := range []string{"object", "service"} {
		t.Run(mode, func(t *testing.T) {
			c := testConfig()
			c.Ordering = "per_key"
			c.Concurrency = 2
			c.OrderingKey = `${! @group }`
			wantKeys := map[string]string{"tb-dev-0/1": "alpha", "tb-dev-0/2": "beta", "tb-dev-0/3": "gamma"}
			if mode == "service" {
				c.Key = ""
				clear(wantKeys)
			}
			batch := service.MessageBatch{transfer("1", "alpha"), transfer("2", "beta"), transfer("3", "gamma")}
			batch[0].MetaSet("group", "one")
			batch[1].MetaSet("group", "one")
			batch[2].MetaSet("group", "two")

			var started atomic.Int32
			var firstComplete atomic.Bool
			var secondComplete atomic.Bool
			gate := make(chan struct{})
			o := outputWithSender(t, c, func(ctx context.Context, inv ingest.Invocation) error {
				if inv.Key != wantKeys[inv.IdempotencyKey] {
					t.Errorf("%s routed to %q, want %q", inv.IdempotencyKey, inv.Key, wantKeys[inv.IdempotencyKey])
				}
				if inv.IdempotencyKey == "tb-dev-0/2" {
					if !firstComplete.Load() {
						return errors.New("second event in group started before the first completed")
					}
					secondComplete.Store(true)
					return nil
				}
				if started.Add(1) == 2 {
					close(gate)
				}
				select {
				case <-gate:
					if inv.IdempotencyKey == "tb-dev-0/1" {
						firstComplete.Store(true)
					}
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if err := o.WriteBatch(t.Context(), batch); err != nil {
				t.Fatal(err)
			}
			if started.Load() != 2 || !secondComplete.Load() {
				t.Fatal("some events did not reach the sender")
			}
		})
	}
}

func TestUnorderedSendsToSameObjectConcurrently(t *testing.T) {
	for _, tc := range []struct {
		name                string
		concurrency, writes int
	}{
		{"within batch", 2, 1},
		{"across batches", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConfig()
			c.Ordering = "unordered"
			c.Concurrency = tc.concurrency
			c.MaxInFlight = tc.writes
			var started atomic.Int32
			gate := make(chan struct{})
			o := outputWithSender(t, c, func(ctx context.Context, inv ingest.Invocation) error {
				if inv.Key != "same-object" {
					t.Errorf("unexpected destination %q", inv.Key)
				}
				if started.Add(1) == 2 {
					close(gate)
				}
				select {
				case <-gate:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			batch := service.MessageBatch{transfer("1", "same-object"), transfer("2", "same-object")}
			if tc.writes == 1 {
				if err := o.WriteBatch(t.Context(), batch); err != nil {
					t.Fatal(err)
				}
			} else {
				done := make(chan error, 2)
				go func() { done <- o.WriteBatch(t.Context(), batch[:1]) }()
				go func() { done <- o.WriteBatch(t.Context(), batch[1:]) }()
				for range 2 {
					if err := <-done; err != nil {
						t.Error(err)
					}
				}
			}
			if got := started.Load(); got != 2 {
				t.Fatalf("sent %d events, want 2", got)
			}
		})
	}
}

func TestOrderedWritesRejectConcurrentBatches(t *testing.T) {
	for _, ordering := range []string{"strict", "per_key"} {
		t.Run(ordering, func(t *testing.T) {
			c := testConfig()
			c.Ordering = ordering
			c.Timeout = "10s"
			started := make(chan struct{})
			release := make(chan struct{})
			o := outputWithSender(t, c, func(ctx context.Context, inv ingest.Invocation) error {
				if inv.Key != "first" {
					t.Error("sent a concurrent ordered batch")
					return nil
				}
				close(started)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			done := make(chan error, 1)
			go func() { done <- o.WriteBatch(t.Context(), service.MessageBatch{transfer("1", "first")}) }()
			select {
			case <-started:
			case err := <-done:
				t.Fatalf("first batch returned before sending: %v", err)
			}
			if err := o.WriteBatch(t.Context(), service.MessageBatch{transfer("2", "different-key")}); err == nil {
				t.Error("acknowledged a concurrent ordered batch")
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPerKeyOrderAcrossChunks(t *testing.T) {
	const limit = 4
	var active, peak atomic.Int32
	var mu sync.Mutex
	seen := map[string][]string{}
	running := map[string]bool{}
	gate := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o := concurrentOutput(t, limit, func(ctx context.Context, inv ingest.Invocation) error {
		n := active.Add(1)
		defer active.Add(-1)
		mu.Lock()
		if running[inv.Key] {
			t.Errorf("overlapping sends for key %q", inv.Key)
		}
		running[inv.Key] = true
		defer func() {
			mu.Lock()
			delete(running, inv.Key)
			mu.Unlock()
		}()
		if n > peak.Load() {
			peak.Store(n)
			if n == limit {
				close(gate)
			}
		}
		seen[inv.Key] = append(seen[inv.Key], inv.IdempotencyKey)
		mu.Unlock()
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	var batch service.MessageBatch
	want := map[string][]string{}
	for i := 1; i <= 4100; i++ {
		key := strconv.Itoa(i%31 + 1)
		want[key] = append(want[key], fmt.Sprintf("tb-dev-0/%d", i))
		batch = append(batch, transfer(strconv.Itoa(i), key))
	}
	if err := o.WriteBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if peak.Load() != limit || active.Load() != 0 {
		t.Fatalf("peak=%d, still running=%d", peak.Load(), active.Load())
	}
	for key, ids := range want {
		if !slices.Equal(ids, seen[key]) {
			t.Errorf("wrong order or missing events for key %s", key)
		}
	}
}

func TestPerKeyFailureLeavesUnresolvedSuffix(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Key 2 accepts both events before key 1 rejects its second event.
	done := make(chan struct{})
	rejected := errors.New("rejected")
	o := concurrentOutput(t, 2, func(ctx context.Context, inv ingest.Invocation) error {
		switch inv.IdempotencyKey {
		case "tb-dev-0/2":
			select {
			case <-done:
				return rejected
			case <-ctx.Done():
				return ctx.Err()
			}
		case "tb-dev-0/4":
			close(done)
		case "tb-dev-0/5":
			t.Error("sent past failed event on the same key")
		}
		return nil
	})
	batch := service.MessageBatch{transfer("1", "1"), transfer("2", "1"), transfer("3", "2"), transfer("4", "2"), transfer("5", "1")}
	index := batch.Index()
	var partial *service.BatchError
	if err := o.WriteBatch(ctx, batch); !errors.As(err, &partial) {
		t.Fatalf("expected batch failure, got %v", err)
	}
	var failed []int
	partial.WalkMessagesIndexedBy(index, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed = append(failed, i)
		}
		return true
	})
	slices.Sort(failed)
	if !slices.Equal(failed, []int{1, 2, 3, 4}) {
		t.Fatalf("unresolved indices %v", failed)
	}
}

func TestPerKeyCancellationDrainsSenders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var active, calls atomic.Int32
	o := concurrentOutput(t, 2, func(ctx context.Context, _ ingest.Invocation) error {
		calls.Add(1)
		if active.Add(1) == 2 {
			cancel()
		}
		defer active.Add(-1)
		<-ctx.Done()
		return ctx.Err()
	})
	if err := o.WriteBatch(ctx, service.MessageBatch{transfer("1", "1"), transfer("2", "1"), transfer("3", "2")}); err == nil {
		t.Error("cancelled batch acknowledged")
	}
	if active.Load() != 0 || calls.Load() != 2 {
		t.Fatalf("active=%d calls=%d", active.Load(), calls.Load())
	}
}

func TestPerKeyValidatesChunkBeforeSending(t *testing.T) {
	o := concurrentOutput(t, 2, func(context.Context, ingest.Invocation) error {
		t.Error("submitted a batch before validation finished")
		return nil
	})
	if err := o.WriteBatch(t.Context(), service.MessageBatch{transfer("1", "1"), transfer("", "2")}); err == nil {
		t.Error("empty idempotency key accepted")
	}
}

func TestPerKeyByteLimitPreservesAcknowledgedPrefix(t *testing.T) {
	var accepted atomic.Int32
	o := concurrentOutput(t, 2, func(context.Context, ingest.Invocation) error {
		accepted.Add(1)
		return nil
	})
	var batch service.MessageBatch
	for i := 1; i <= 17; i++ {
		msg := transfer(strconv.Itoa(i), strconv.Itoa(i%2+1))
		payload, err := msg.AsBytes()
		if err != nil {
			t.Fatal(err)
		}
		padded := bytes.Repeat([]byte(" "), 1<<20)
		copy(padded, payload)
		msg.SetBytes(padded)
		batch = append(batch, msg)
	}
	// Invalid metadata fails validation of the second chunk before any sends.
	batch = append(batch, transfer("", "1"))
	index := batch.Index()
	var partial *service.BatchError
	if err := o.WriteBatch(t.Context(), batch); !errors.As(err, &partial) {
		t.Fatalf("expected batch failure, got %v", err)
	}
	if accepted.Load() != 16 {
		t.Fatalf("expected 16 accepted events, got %d", accepted.Load())
	}
	partial.WalkMessagesIndexedBy(index, func(i int, _ *service.Message, err error) bool {
		if (err != nil) != (i >= 16) {
			t.Errorf("unexpected acknowledgement at index %d: %v", i, err)
		}
		return true
	})
}

func TestPerKeyRetryKeepsIdentityAndOrder(t *testing.T) {
	var attempts []string
	o := concurrentOutput(t, 2, func(_ context.Context, inv ingest.Invocation) error {
		if inv.Key == "2" {
			return nil
		}
		attempts = append(attempts, inv.IdempotencyKey)
		if len(attempts) == 1 {
			return ingest.Transient(errors.New("ambiguous acceptance"))
		}
		return nil
	})
	o.retries = 1
	batch := service.MessageBatch{transfer("1", "1"), transfer("2", "2"), transfer("3", "1")}
	if err := o.WriteBatch(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(attempts, []string{"tb-dev-0/1", "tb-dev-0/1", "tb-dev-0/3"}) {
		t.Fatalf("key order across retry: %v", attempts)
	}
}

func TestPerKeyRejectionCancelsBlockedPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	drained := make(chan struct{})
	o := concurrentOutput(t, 2, func(ctx context.Context, inv ingest.Invocation) error {
		if inv.Key == "1" {
			close(started)
			<-ctx.Done()
			close(drained)
			return ctx.Err()
		}
		select {
		case <-started:
			return errors.New("rejected")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	o.timeout = time.Minute
	if err := o.WriteBatch(ctx, service.MessageBatch{transfer("1", "1"), transfer("2", "2")}); err == nil || ctx.Err() != nil {
		t.Fatalf("failed to abort blocked send on rejection: %v", err)
	}
	select {
	case <-drained:
	default:
		t.Fatal("batch returned while send was live")
	}
}

func TestBusyKeyStartsBeforeShortKeys(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	busy := make(chan struct{})
	o := concurrentOutput(t, 2, func(ctx context.Context, inv ingest.Invocation) error {
		if inv.IdempotencyKey == "tb-dev-0/3" {
			close(busy)
		}
		select {
		case <-busy:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	b := service.MessageBatch{transfer("1", "1"), transfer("2", "2"), transfer("3", "3"), transfer("4", "3")}
	if err := o.WriteBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
}

func TestLateBusyKeyLatency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := concurrentOutput(t, 4, func(context.Context, ingest.Invocation) error {
			time.Sleep(time.Millisecond)
			return nil
		})
		var batch service.MessageBatch
		for i := 1; i <= 192; i++ {
			batch = append(batch, transfer(strconv.Itoa(i), strconv.Itoa(min(i, 129))))
		}
		start := time.Now()
		if err := o.WriteBatch(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
		// The 64 events for the last key set the lower bound.
		// FIFO would spend another 32 ms on the 128 one-off transfers first.
		if elapsed := time.Since(start); elapsed != 64*time.Millisecond {
			t.Fatalf("time to accept skewed batch = %v", elapsed)
		}
	})
}

func TestPerKeyObjectChangesGroup(t *testing.T) {
	c := testConfig()
	c.Ordering = "per_key"
	c.Concurrency = 3
	c.OrderingKey = `${! @group }`
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var got []string
		o := outputWithSender(t, c, func(_ context.Context, inv ingest.Invocation) error {
			if inv.IdempotencyKey == "tb-dev-0/2" {
				time.Sleep(time.Second)
			}
			mu.Lock()
			defer mu.Unlock()
			got = append(got, inv.IdempotencyKey)
			return nil
		})
		// The first two events share a group, the second and third share
		// an object, and the last two share another group.
		b := service.MessageBatch{transfer("1", "a"), transfer("2", "b"), transfer("3", "b"), transfer("4", "c")}
		for i, group := range []string{"x", "x", "y", "y"} {
			b[i].MetaSet("group", group)
		}
		if err := o.WriteBatch(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, []string{"tb-dev-0/1", "tb-dev-0/2", "tb-dev-0/3", "tb-dev-0/4"}) {
			t.Fatalf("submission order %v", got)
		}
	})
}
