package output

import (
	"context"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// Each concurrent unordered batch competes for the same finite set of slots.
// Take a slot before starting a worker, so a lone batch can use all capacity
// without creating a backlog of goroutines when more batches arrive.
func (o *output) writeShared(ctx context.Context, batch service.MessageBatch) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var workers sync.WaitGroup
	var mu sync.Mutex
	gap := len(batch)
	failed := func(i int, err error) {
		mu.Lock()
		gap = min(gap, i)
		cancel(err)
		mu.Unlock()
	}
launch:
	for i, msg := range batch {
		select {
		case o.sharedSlots <- struct{}{}:
		case <-ctx.Done():
			failed(i, ctx.Err())
			break launch
		}
		if ctx.Err() != nil {
			<-o.sharedSlots
			failed(i, ctx.Err())
			break
		}
		workers.Go(func() {
			defer func() { <-o.sharedSlots }()
			if err := o.send(ctx, i, msg); err != nil {
				failed(i, err)
			}
		})
	}
	workers.Wait()
	if gap < len(batch) {
		return failFrom(batch, gap, context.Cause(ctx))
	}
	return nil
}
