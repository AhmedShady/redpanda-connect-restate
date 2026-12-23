package output

import (
	"crypto/sha256"
	"encoding/binary"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// The RPC bridge drops BatchError indexes. Remember confirmations only for
// immediate retries of a single failed batch. Concurrent batches, restarts
// and expired receipts fall back to Restate idempotency.
type replay struct {
	size      int
	expires   time.Time
	confirmed map[int][sha256.Size]byte
}

const maxReceipts = 8192

// Service, handler, namespace and content type are fixed for this output.
// Frame variable-length fields so two distinct routes cannot hash the same
// concatenation. The message body alone does not identify metadata-based sends.
func (e *event) fingerprint() [sha256.Size]byte {
	h := sha256.New()
	var size [4]byte
	for _, field := range []string{e.inv.IdempotencyKey, e.inv.Key, e.group} {
		binary.BigEndian.PutUint32(size[:], uint32(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	h.Write(e.inv.Payload)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func (r *replay) contains(index int, e event) bool {
	if r == nil {
		return false
	}
	h, ok := r.confirmed[index]
	// A large retry can still be refilling its window after receipts expire.
	return ok && time.Now().Before(r.expires) && h == e.fingerprint()
}

func (o *output) replayForFailure(size int) *replay {
	if o.replay != nil {
		// A retry can fail before it reaches a prior confirmation. Keep
		// receipts until expiry. Replays still check each full fingerprint.
		return o.replay
	}
	return &replay{size: size, expires: time.Now().Add(time.Minute), confirmed: make(map[int][sha256.Size]byte)}
}

func (o *output) remember(batch service.MessageBatch, prefix int, chunk []event) {
	if !o.singleBatch || len(batch) > maxReceipts {
		return
	}
	r := o.replayForFailure(len(batch))
	// Lookups are deterministic. Recompute the completed prefix on failure
	// so successful batches don't need hashes or retained payloads.
	for i, msg := range batch[:prefix] {
		if e, err := o.event(msg); err == nil {
			r.confirmed[i] = e.fingerprint()
		}
	}
	for i := range chunk {
		if chunk[i].accepted {
			r.confirmed[prefix+i] = chunk[i].fingerprint()
		}
	}
	o.replay = r
}

func (o *output) rememberWindow(batch service.MessageBatch, unresolved []bool) {
	r := o.replayForFailure(len(batch))
	for i, msg := range batch[:len(unresolved)] {
		if !unresolved[i] {
			if e, err := o.event(msg); err == nil {
				r.confirmed[i] = e.fingerprint()
			}
		}
	}
	o.replay = r
}
