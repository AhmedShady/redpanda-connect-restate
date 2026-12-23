package output

import (
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"google.golang.org/grpc"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
	"github.com/AhmedShady/redpanda-connect-restate/ingest/ingesttest"
)

func sharedConfig() Config {
	c := testConfig()
	c.Ordering, c.ConcurrencyScope = "unordered", "output"
	c.MaxInFlight, c.Concurrency = 3, 2
	return c
}

func TestSharedSlotsFollowAvailableWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := make(chan struct{}), make(chan struct{})
		var started atomic.Int32
		o := outputWithSender(t, sharedConfig(), func(_ context.Context, inv ingest.Invocation) error {
			started.Add(1)
			switch inv.Key {
			case "slow":
				<-first
			case "held":
				<-second
			}
			return nil
		})
		a, b := make(chan error, 1), make(chan error, 1)
		go func() {
			a <- o.WriteBatch(t.Context(), service.MessageBatch{transfer("1", "slow"), transfer("2", "held")})
		}()
		synctest.Wait()
		if started.Load() != 2 {
			t.Fatal("a single batch could not use all slots")
		}
		go func() {
			b <- o.WriteBatch(t.Context(), service.MessageBatch{transfer("3", "free"), transfer("4", "free")})
		}()
		synctest.Wait()
		if started.Load() != 2 {
			t.Fatal("concurrent batches exceeded the global send limit")
		}
		wait, cancel := context.WithCancel(t.Context())
		c := make(chan error, 1)
		go func() { c <- o.WriteBatch(wait, service.MessageBatch{transfer("5", "canceled")}) }()
		synctest.Wait()
		cancel()
		if err := <-c; err == nil || started.Load() != 2 {
			t.Fatal("cancellation while waiting for capacity admitted a send")
		}
		close(second)
		synctest.Wait()
		if err := <-b; err != nil || started.Load() != 4 || len(a) != 0 {
			t.Fatalf("second batch failed to use a released slot: %v", err)
		}
		close(first)
		if err := <-a; err != nil || len(o.sharedSlots) != 0 {
			t.Fatalf("first batch failed to drain: %v", err)
		}
	})
}

func TestSharedFailureIsLocalToBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		o := outputWithSender(t, sharedConfig(), func(ctx context.Context, inv ingest.Invocation) error {
			switch inv.Key {
			case "other":
				select {
				case <-hold:
				case <-ctx.Done():
					return ctx.Err()
				}
			case "bad":
				return errors.New("rejected")
			case "later":
				t.Error("delivered the suffix after a rejection")
			}
			return nil
		})
		done := make(chan error, 1)
		go func() { done <- o.WriteBatch(t.Context(), service.MessageBatch{transfer("1", "other")}) }()
		synctest.Wait()
		batch := service.MessageBatch{transfer("2", "ok"), transfer("3", "bad"), transfer("4", "later")}
		index := batch.Index()
		var partial *service.BatchError
		if err := o.WriteBatch(t.Context(), batch); !errors.As(err, &partial) {
			t.Fatalf("expected batch error, got %v", err)
		}
		var failed []int
		partial.WalkMessagesIndexedBy(index, func(i int, _ *service.Message, err error) bool {
			if err != nil {
				failed = append(failed, i)
			}
			return true
		})
		slices.Sort(failed)
		if !slices.Equal(failed, []int{1, 2}) {
			t.Fatalf("failed suffix %v", failed)
		}
		close(hold)
		if err := <-done; err != nil || len(o.sharedSlots) != 0 {
			t.Fatalf("peer batch canceled or slot leaked: %v", err)
		}
	})
}

func TestBatchTimingOnlyCountsFinalDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := batchTiming{capacity: 2}
		b.start()
		time.Sleep(time.Second)
		b.finish()
		b.start()
		b.start()
		time.Sleep(10 * time.Millisecond)
		b.finish()
		time.Sleep(30 * time.Millisecond)
		b.finish()
		if drain := b.changed.Sub(b.lastStart); drain != 40*time.Millisecond || b.idle != 30*time.Millisecond {
			t.Fatalf("drain %v, idle slot time %v", drain, b.idle)
		}
	})
}

// A local rejection cancels its sibling after admission. An independent batch
// on the same stream must still receive its commit without a retry.
func TestSharedGRPCFailureKeepsOtherBatchAlive(t *testing.T) {
	for _, mode := range []string{"credit", "buffered", "windowed"} {
		t.Run(mode, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			first := make(chan struct{})
			second := make(chan struct{})
			commit := make(chan struct{})
			server := grpc.NewServer()
			var streams atomic.Int32
			ingesttest.Register(server, func(stream ingesttest.Stream) error {
				if streams.Add(1) != 1 {
					return errors.New("unexpected replacement stream")
				}
				if _, err := stream.Recv(); err != nil {
					return err
				}
				for _, received := range []chan struct{}{first, second} {
					if _, err := stream.Recv(); err != nil {
						return err
					}
					close(received)
				}
				select {
				case <-commit:
				case <-stream.Context().Done():
					return stream.Context().Err()
				}
				last := uint64(1)
				if err := stream.Send(&ingesttest.Response{LastCommitted: &last}); err != nil {
					return err
				}
				_, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			})
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)

			c := sharedConfig()
			c.Transport, c.GRPCAdmission, c.Concurrency = "grpc", mode, 3
			c.Endpoint = "http://" + listener.Addr().String()
			o := newTestOutput(t, c)
			lookup := o.id
			o.id = func(msg *service.Message) (string, bool) {
				id, ok := lookup(msg)
				if id == "bad" {
					select {
					case <-second:
					case <-time.After(3 * time.Second):
						t.Error("sibling never reached the server")
					}
					return "", false
				}
				return id, ok
			}
			independent := make(chan error, 1)
			go func() {
				independent <- o.WriteBatch(t.Context(), service.MessageBatch{transfer("1", "other")})
			}()
			select {
			case <-first:
			case <-time.After(3 * time.Second):
				t.Fatal("first batch never reached the server")
			}
			if err := o.WriteBatch(t.Context(), service.MessageBatch{transfer("2", "peer"), transfer("bad", "bad")}); err == nil {
				t.Fatal("acknowledged a rejected batch")
			}
			close(commit)
			if err := <-independent; err != nil || streams.Load() != 1 {
				t.Fatalf("unrelated batch lost its stream: %v", err)
			}
		})
	}
}
