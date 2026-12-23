package output

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func windowMessage(id, object, group string, data []byte) *service.Message {
	m := service.NewMessage(data)
	m.MetaSet("id", id)
	m.MetaSet("destination", object)
	m.MetaSet("group", group)
	return m
}

func TestStagingWindowContinuesPastBlockedKey(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int
		body      []byte
		lookahead int
	}{
		{name: "event limit", limit: maxStagedEvents, body: []byte(`{}`)},
		{name: "byte limit", limit: maxStagedBytes / ingest.DefaultMaxPayload, body: make([]byte, ingest.DefaultMaxPayload), lookahead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var batch service.MessageBatch
				add := func(id, object, group string) {
					batch = append(batch, windowMessage(id, object, group, tc.body))
				}
				add("blocked", "object-a", "group-a")
				for i := 1; i < tc.limit; i++ {
					add(strconv.Itoa(i), "fast", "fast")
				}
				add("later", "fast", "fast")
				add("same-object", "object-a", "group-b")
				add("same-group", "other", "group-a")
				add("follow-group-b", "third", "group-b")

				firstFast, later := make(chan struct{}), make(chan struct{})
				var blockedAccepted, sameObjectAccepted atomic.Bool
				var evaluated atomic.Int32
				c := replayConfig()
				c.Concurrency = 2
				o := outputWithSender(t, c, func(ctx context.Context, inv ingest.Invocation) error {
					switch inv.IdempotencyKey {
					case "tb-dev-0/blocked":
						select {
						case <-later:
							blockedAccepted.Store(true)
						case <-ctx.Done():
							return ctx.Err()
						}
					case "tb-dev-0/1":
						<-firstFast
					case "tb-dev-0/later":
						close(later)
					case "tb-dev-0/same-object", "tb-dev-0/same-group":
						if !blockedAccepted.Load() {
							return errors.New("a dependent event started before the blocked event was accepted")
						}
						if inv.IdempotencyKey == "tb-dev-0/same-object" {
							sameObjectAccepted.Store(true)
						}
					case "tb-dev-0/follow-group-b":
						if !sameObjectAccepted.Load() {
							return errors.New("an event overtook an earlier event in its ordering group")
						}
					}
					return nil
				})
				lookup := o.id
				o.id = func(m *service.Message) (string, bool) {
					evaluated.Add(1)
					return lookup(m)
				}
				done := make(chan error, 1)
				go func() { done <- o.WriteBatch(t.Context(), batch) }()
				synctest.Wait()
				if count := int(evaluated.Load()); count != tc.limit+tc.lookahead {
					t.Errorf("evaluated %d events before releasing staging capacity, want %d", count, tc.limit+tc.lookahead)
				}
				close(firstFast)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestStagingWindowFailureAndReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var batch service.MessageBatch
		add := func(id, key string) {
			batch = append(batch, windowMessage(id, key, key, []byte(`{}`)))
		}
		add("prefix", "prefix")
		add("gap", "blocked")
		for i := 2; i < maxStagedEvents; i++ {
			add(strconv.Itoa(i), "fast")
		}
		add("accepted", "fast")
		add("canceled", "fast")
		add("dependent", "blocked")

		c := replayConfig()
		c.Concurrency = 2
		started := make(chan struct{})
		drained := make(chan struct{})
		rejected := errors.New("rejected")
		first := true
		var replayed []string
		var mu sync.Mutex
		o := outputWithSender(t, c, func(ctx context.Context, inv ingest.Invocation) error {
			if !first {
				mu.Lock()
				replayed = append(replayed, inv.IdempotencyKey)
				mu.Unlock()
				return nil
			}
			switch inv.IdempotencyKey {
			case "tb-dev-0/gap":
				select {
				case <-started:
					return rejected
				case <-ctx.Done():
					return ctx.Err()
				}
			case "tb-dev-0/canceled":
				close(started)
				<-ctx.Done()
				close(drained)
				return ctx.Err()
			case "tb-dev-0/dependent":
				t.Error("started an event after its predecessor failed")
			}
			return nil
		})
		index := batch.Index()
		var partial *service.BatchError
		if err := o.WriteBatch(t.Context(), batch); !errors.As(err, &partial) || !errors.Is(err, rejected) {
			t.Fatalf("expected batch rejection, got %v", err)
		}
		select {
		case <-drained:
		default:
			t.Fatal("returned while a send was live")
		}
		partial.WalkMessagesIndexedBy(index, func(i int, _ *service.Message, err error) bool {
			if (err != nil) != (i >= 1) {
				t.Errorf("unexpected acknowledgement at index %d: %v", i, err)
			}
			return true
		})
		first = false
		// A retry that fails validation before the previous gap must keep
		// confirmations for the events that were already accepted later.
		batch[0].MetaDelete("id")
		if err := o.WriteBatch(t.Context(), batch); err == nil {
			t.Fatal("acknowledged an invalid retry")
		}
		batch[0].MetaSet("id", "prefix")
		if err := o.WriteBatch(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
		slices.Sort(replayed)
		if want := []string{"tb-dev-0/canceled", "tb-dev-0/dependent", "tb-dev-0/gap"}; !slices.Equal(replayed, want) {
			t.Fatalf("replayed %v, want %v", replayed, want)
		}
	})
}
