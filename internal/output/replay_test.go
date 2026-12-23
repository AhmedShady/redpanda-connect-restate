package output

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func TestReplayExpiresDuringRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := event{inv: ingest.Invocation{IdempotencyKey: "test/1"}}
		r := new(output).replayForFailure(1)
		r.confirmed[0] = e.fingerprint()
		if !r.contains(0, e) {
			t.Fatal("missing initial confirmation")
		}
		time.Sleep(time.Minute)
		if r.contains(0, e) {
			t.Fatal("used a confirmation that expired during the batch")
		}
	})
}

func replayConfig() Config {
	c := testConfig()
	c.Ordering = "per_key"
	c.Key = `${! @destination }`
	c.OrderingKey = `${! @group }`
	c.IdempotencyKey = `${! @id }`
	return c
}

func replayBatch() service.MessageBatch {
	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"event":"created"}`)),
		service.NewMessage([]byte(`{"event":"updated"}`)),
	}
	for i, id := range []string{"create", "update"} {
		batch[i].MetaSet("id", id)
		batch[i].MetaSet("destination", "record-1")
		batch[i].MetaSet("group", "group-1")
	}
	return batch
}

func TestReplayAfterPartialAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*output, *service.Message)
		want   []string
	}{
		{"same", nil, []string{"tb-dev-0/update"}},
		{"expired", func(o *output, _ *service.Message) { o.replay.expires = time.Now().Add(-time.Second) }, []string{"tb-dev-0/create", "tb-dev-0/update"}},
		{"payload", func(_ *output, m *service.Message) { m.SetBytes([]byte(`{"event":"different"}`)) }, []string{"tb-dev-0/create", "tb-dev-0/update"}},
		{"idempotency key", func(_ *output, m *service.Message) { m.MetaSet("id", "new-create") }, []string{"tb-dev-0/new-create", "tb-dev-0/update"}},
		{"destination key", func(_ *output, m *service.Message) { m.MetaSet("destination", "record-2") }, []string{"tb-dev-0/create", "tb-dev-0/update"}},
		{"ordering key", func(_ *output, m *service.Message) { m.MetaSet("group", "group-2") }, []string{"tb-dev-0/create", "tb-dev-0/update"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var seen []string
			fail := true
			c := replayConfig()
			c.Concurrency = 2
			o := outputWithSender(t, c, func(_ context.Context, inv ingest.Invocation) error {
				mu.Lock()
				seen = append(seen, inv.IdempotencyKey)
				mu.Unlock()
				if fail && inv.IdempotencyKey == "tb-dev-0/update" {
					return ingest.Transient(errors.New("ambiguous response"))
				}
				return nil
			})
			b := replayBatch()
			if err := o.WriteBatch(t.Context(), b); err == nil {
				t.Fatal("failed batch acknowledged")
			}
			if o.replay == nil {
				t.Fatal("missing replay state after partial acceptance")
			}
			fail = false
			seen = nil
			if tc.change != nil {
				tc.change(o, b[0])
			}
			if err := o.WriteBatch(t.Context(), b); err != nil {
				t.Fatal(err)
			}
			slices.Sort(seen)
			if !slices.Equal(seen, tc.want) {
				t.Fatalf("replayed %v, want %v", seen, tc.want)
			}
			if o.replay != nil {
				t.Fatal("retained a completed batch")
			}
		})
	}
}

func TestReplayAfterConcurrentGap(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	secondDone := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o := concurrentOutput(t, 2, func(ctx context.Context, inv ingest.Invocation) error {
		mu.Lock()
		seen[inv.IdempotencyKey]++
		n := seen[inv.IdempotencyKey]
		mu.Unlock()
		if inv.Key == "2" && n == 1 {
			close(secondDone)
		}
		if inv.Key == "1" && n == 1 {
			select {
			case <-secondDone:
				return errors.New("rejected")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	b := service.MessageBatch{transfer("1", "1"), transfer("2", "2")}
	if err := o.WriteBatch(ctx, b); err == nil {
		t.Fatal("gap acknowledged")
	}
	if err := o.WriteBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	if seen["tb-dev-0/1"] != 2 || seen["tb-dev-0/2"] != 1 {
		t.Fatal(seen)
	}
}

func TestReplayDoesNotExtendExpiry(t *testing.T) {
	var calls int
	o := outputWithSender(t, replayConfig(), func(_ context.Context, inv ingest.Invocation) error {
		calls++
		if inv.IdempotencyKey == "tb-dev-0/update" {
			return errors.New("permanent rejection")
		}
		return nil
	})
	batch := replayBatch()
	if err := o.WriteBatch(t.Context(), batch); err == nil || calls != 2 {
		t.Fatalf("initial batch: %v (%d attempts)", err, calls)
	}
	if o.replay == nil {
		t.Fatal("missing replay state after partial acceptance")
	}
	expires := o.replay.expires
	if err := o.WriteBatch(t.Context(), batch); err == nil || calls != 3 || o.replay == nil || o.replay.expires != expires {
		t.Fatalf("retry did not reuse the original receipt window: %v (%d attempts)", err, calls)
	}
}

func TestReplayRevalidatesPreviouslyAcceptedMessage(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt func(*service.Message)
	}{
		{"idempotency key", func(m *service.Message) { m.MetaDelete("id") }},
		{"destination key", func(m *service.Message) { m.MetaDelete("destination") }},
		{"ordering key", func(m *service.Message) { m.MetaDelete("group") }},
		{"upstream error", func(m *service.Message) { m.SetError(errors.New("processing failed")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []string
			o := outputWithSender(t, replayConfig(), func(_ context.Context, inv ingest.Invocation) error {
				seen = append(seen, inv.IdempotencyKey)
				if inv.IdempotencyKey == "tb-dev-0/update" {
					return errors.New("initial rejection")
				}
				return nil
			})
			batch := replayBatch()
			if err := o.WriteBatch(t.Context(), batch); err == nil || len(seen) != 2 {
				t.Fatalf("initial batch sent %v: %v", seen, err)
			}
			seen = nil
			tc.corrupt(batch[0])
			if err := o.WriteBatch(t.Context(), batch); err == nil || len(seen) != 0 {
				t.Fatalf("retry of invalid message sent %v: %v", seen, err)
			}
		})
	}
}

func TestReplayDoesNotSkipRejectedReplacement(t *testing.T) {
	var seen []string
	reject := "tb-dev-0/update"
	o := outputWithSender(t, replayConfig(), func(_ context.Context, inv ingest.Invocation) error {
		seen = append(seen, inv.IdempotencyKey)
		if inv.IdempotencyKey == reject {
			return errors.New("rejected")
		}
		return nil
	})
	batch := replayBatch()
	if err := o.WriteBatch(t.Context(), batch); err == nil {
		t.Fatal("failed batch acknowledged")
	}
	reject = "tb-dev-0/replacement"
	batch[0].MetaSet("id", "replacement")
	seen = nil
	if err := o.WriteBatch(t.Context(), batch); err == nil || !slices.Equal(seen, []string{reject}) {
		t.Fatalf("retry with rejected replacement sent %v: %v", seen, err)
	}
	reject = ""
	seen = nil
	if err := o.WriteBatch(t.Context(), batch); err != nil || !slices.Equal(seen, []string{"tb-dev-0/replacement", "tb-dev-0/update"}) {
		t.Fatalf("retry after replacement rejection sent %v: %v", seen, err)
	}
}

func TestReplayDisabledWhenConcurrentBatchesAllowed(t *testing.T) {
	c := replayConfig()
	c.Ordering = "unordered"
	c.OrderingKey = ""
	c.MaxInFlight = 2
	var seen []string
	fail := true
	o := outputWithSender(t, c, func(_ context.Context, inv ingest.Invocation) error {
		seen = append(seen, inv.IdempotencyKey)
		if fail && inv.IdempotencyKey == "tb-dev-0/update" {
			return errors.New("rejected")
		}
		return nil
	})
	batch := replayBatch()
	if err := o.WriteBatch(t.Context(), batch); err == nil {
		t.Fatal("failed batch acknowledged")
	}
	fail = false
	seen = nil
	if err := o.WriteBatch(t.Context(), batch); err != nil || !slices.Equal(seen, []string{"tb-dev-0/create", "tb-dev-0/update"}) {
		t.Fatalf("retry sent %v: %v", seen, err)
	}
}
