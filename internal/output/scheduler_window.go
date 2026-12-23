package output

import (
	"context"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// The dispatch loop owns this state. Workers only read their assigned event
// and notify the loop when they have finished with it. Slot IDs start at one.
type stagingWindow struct {
	events       []event
	slots        []windowSlot
	groups       map[string]int
	objects      map[string]int
	free         []int
	pending      []int
	readyHead    int
	readyTail    int
	bytes        int
	blockedBytes int
}

type windowSlot struct {
	position              int // One-based batch index, zero if the slot is free.
	groupNext, objectNext int
	readyNext             int
	dependencies          int
}

func (w *stagingWindow) enqueue(id int) {
	if w.readyTail == 0 {
		w.readyHead = id
	} else {
		w.slots[w.readyTail].readyNext = id
	}
	w.readyTail = id
}

func (w *stagingWindow) dequeue() int {
	id := w.readyHead
	w.readyHead = w.slots[id].readyNext
	if w.readyHead == 0 {
		w.readyTail = 0
	}
	return id
}

func (w *stagingWindow) admit(id, index int) {
	e := &w.events[id-1]
	slot := &w.slots[id]
	slot.position = index + 1
	if w.groups != nil {
		if prev := w.groups[e.group]; prev != 0 {
			w.slots[prev].groupNext = id
			slot.dependencies++
		}
		w.groups[e.group] = id
	}
	if w.objects != nil {
		if prev := w.objects[e.inv.Key]; prev != 0 {
			w.slots[prev].objectNext = id
			slot.dependencies++
		}
		w.objects[e.inv.Key] = id
	}
	if slot.dependencies == 0 {
		w.enqueue(id)
	}
}

func (w *stagingWindow) release(id int) {
	e, slot := &w.events[id-1], &w.slots[id]
	if w.groups[e.group] == id {
		delete(w.groups, e.group)
	}
	if w.objects[e.inv.Key] == id {
		delete(w.objects, e.inv.Key)
	}
	for _, next := range [...]int{slot.groupNext, slot.objectNext} {
		if next == 0 {
			continue
		}
		w.slots[next].dependencies--
		if w.slots[next].dependencies == 0 {
			w.enqueue(next)
		}
	}
	w.bytes -= len(e.inv.Payload)
	*e, *slot = event{}, windowSlot{}
	w.free = append(w.free, id)
}

func (o *output) refillWindow(ctx context.Context, batch service.MessageBatch, w *stagingWindow, start int) (int, error) {
	next, size := start, w.bytes
	for next < len(batch) && len(w.free) > 0 && maxStagedBytes-size >= w.blockedBytes {
		if ctx.Err() != nil {
			break
		}
		e, err := o.event(batch[next])
		if err != nil {
			// Only publish the refill once it has been validated. Earlier
			// admissions can still finish and extend the acknowledged prefix.
			for _, id := range w.pending {
				w.events[id-1], w.slots[id] = event{}, windowSlot{}
			}
			w.free = append(w.free, w.pending...)
			w.pending = w.pending[:0]
			return start, err
		}
		w.blockedBytes = 0
		if o.replay.contains(next, e) {
			o.client.Telemetry.ReplaySkip(o.transport)
		} else {
			payload := len(e.inv.Payload)
			if maxStagedBytes-size < payload {
				w.blockedBytes = payload
				break
			}
			id := w.free[len(w.free)-1]
			w.free = w.free[:len(w.free)-1]
			w.events[id-1] = e
			w.slots[id].position = next + 1
			w.pending = append(w.pending, id)
			size += payload
		}
		next++
	}
	for _, id := range w.pending {
		w.admit(id, w.slots[id].position-1)
	}
	w.pending = w.pending[:0]
	w.bytes = size
	return next, nil
}

func (o *output) deliverWindow(ctx context.Context, batch service.MessageBatch, initial []event, blockedBytes int) error {
	capacity := cap(initial)
	w := stagingWindow{
		events:       initial[:capacity],
		slots:        make([]windowSlot, capacity+1),
		free:         make([]int, 0, capacity),
		blockedBytes: blockedBytes,
	}
	if o.perKey {
		w.groups = make(map[string]int, capacity)
	}
	if o.key != nil && o.orderingKey != nil {
		w.objects = make(map[string]int, capacity)
	}
	for i, e := range w.events {
		if i >= len(initial) || e.accepted {
			w.events[i] = event{}
			w.free = append(w.free, i+1)
			continue
		}
		w.bytes += len(e.inv.Payload)
		w.admit(i+1, i)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	workers := min(o.concurrency, capacity)
	jobs := make(chan int, workers)
	type completion struct {
		id       int
		accepted bool
	}
	finished := make(chan completion, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for id := range jobs {
				err := ctx.Err()
				if err == nil {
					err = o.deliver(ctx, batch[w.slots[id].position-1], w.events[id-1].inv)
				}
				if err != nil {
					cancel(err)
				}
				finished <- completion{id, err == nil}
			}
		})
	}

	next, active := len(initial), 0
	var validationErr error
	for {
		if validationErr == nil && ctx.Err() == nil && next < len(batch) {
			next, validationErr = o.refillWindow(ctx, batch, &w, next)
		}
		for w.readyHead != 0 && active < workers && ctx.Err() == nil {
			jobs <- w.dequeue()
			active++
		}
		if active == 0 {
			break
		}
		result := <-finished
		active--
		if result.accepted {
			w.release(result.id)
		}
	}
	close(jobs)
	wg.Wait()

	gap := next
	for _, slot := range w.slots {
		if slot.position != 0 {
			gap = min(gap, slot.position-1)
		}
	}
	if gap == len(batch) {
		return nil
	}
	if o.singleBatch && len(batch) <= maxReceipts {
		// Every admitted index that no longer occupies a slot was confirmed.
		// Compute receipts only after a failure, as on the short-batch path.
		unresolved := make([]bool, next)
		for _, slot := range w.slots {
			if slot.position != 0 {
				unresolved[slot.position-1] = true
			}
		}
		o.rememberWindow(batch, unresolved)
	}
	err := context.Cause(ctx)
	if err == nil {
		err = validationErr
	}
	return failFrom(batch, gap, err)
}
