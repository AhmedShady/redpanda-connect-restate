package output

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

type event struct {
	group    string
	inv      ingest.Invocation
	next     int
	accepted bool
}

type chain struct {
	head, tail, length int
}

// Bound the extra references and payload bytes staged by a single batch.
const (
	maxStagedEvents = 2048
	maxStagedBytes  = 16 << 20
)

func (o *output) writeConcurrent(ctx context.Context, batch service.MessageBatch) error {
	if err := ctx.Err(); err != nil {
		o.remember(batch, 0, nil)
		return failFrom(batch, 0, err)
	}
	events := make([]event, 0, min(maxStagedEvents, len(batch)))
	size, blockedBytes := 0, 0
	for i := 0; i < len(batch) && len(events) < cap(events); i++ {
		e, err := o.event(batch[i])
		if err != nil {
			o.remember(batch, 0, nil)
			return failFrom(batch, 0, err)
		}
		if len(e.inv.Payload) > maxStagedBytes-size {
			blockedBytes = len(e.inv.Payload)
			break
		}
		if o.replay.contains(i, e) {
			o.client.Telemetry.ReplaySkip(o.transport)
			e.accepted = true
		}
		size += len(e.inv.Payload)
		events = append(events, e)
	}
	if len(events) < len(batch) {
		return o.deliverWindow(ctx, batch, events, blockedBytes)
	}

	// A batch that fits in memory can usually give each worker a whole chain.
	// Use the window scheduler when object and ordering groups cross.
	chains := make([]chain, 0, len(events))
	var groups map[string]int
	if o.perKey {
		groups = make(map[string]int, len(events))
	}
	var objectGroups map[string]string
	if o.key != nil && o.orderingKey != nil {
		objectGroups = make(map[string]string, len(events))
	}
	for i, e := range events {
		if e.accepted {
			continue
		}
		if objectGroups != nil {
			if group, ok := objectGroups[e.inv.Key]; ok && group != e.group {
				return o.deliverWindow(ctx, batch, events, 0)
			}
			objectGroups[e.inv.Key] = e.group
		}
		if id, ok := groups[e.group]; ok {
			c := &chains[id]
			events[c.tail].next = i
			c.tail = i
			c.length++
		} else {
			if groups != nil {
				groups[e.group] = len(chains)
			}
			chains = append(chains, chain{head: i, tail: i, length: 1})
		}
	}
	// Start long chains first when workers are scarce.
	if o.perKey && len(chains) > o.concurrency && len(chains) < len(events) {
		slices.SortFunc(chains, func(a, b chain) int {
			return cmp.Or(cmp.Compare(b.length, a.length), cmp.Compare(a.head, b.head))
		})
	}
	if err := o.deliverChains(ctx, batch, events, chains); err != nil {
		gap := 0
		for gap < len(events) && events[gap].accepted {
			gap++
		}
		if gap < len(events) {
			o.remember(batch, 0, events)
			return failFrom(batch, gap, err)
		}
	}
	return nil
}

// A worker owns a chain until its last acknowledgement. On failure stop
// scheduling, cancel other sends and wait for the workers to exit. Sends
// without a confirmed response are retried using the original identity.
func (o *output) deliverChains(ctx context.Context, batch service.MessageBatch, events []event, chains []chain) error {
	if b, _ := ctx.Value(batchTimingKey{}).(*batchTiming); b != nil {
		b.capacity = min(o.concurrency, len(chains))
	}
	var next atomic.Uint32
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for range min(o.concurrency, len(chains)) {
		wg.Go(func() {
			for {
				n := int(next.Add(1)) - 1
				if n >= len(chains) {
					return
				}
				for i := chains[n].head; ; {
					if ctx.Err() != nil {
						return
					}
					if err := o.deliver(ctx, batch[i], events[i].inv); err != nil {
						cancel(err)
						return
					}
					events[i].accepted = true
					i = events[i].next
					if i == 0 {
						break
					}
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}
