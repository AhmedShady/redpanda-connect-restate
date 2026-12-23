# Restate gRPC ingestion

Stream invocations to Restate from any Go application. The client runs independently of Redpanda Connect.

**Experimental.** The `ingest` and `ingesttest` APIs may change before v1. The standalone module requires Go 1.26 or later.

## Send an event

From your application's Go module, fetch the current revision and commit the resulting `go.mod` and `go.sum` to pin it.

```sh
go get github.com/AhmedShady/redpanda-connect-restate/ingest@main
```

This example assumes the [Greeter service](../examples/quickstart/service.cjs) is registered on a local Restate server. Pass a context with a deadline, a stable ID unique to the event and a JSON payload such as `{"name":"Ada"}`.

```go
package example

import (
	"context"

	"github.com/AhmedShady/redpanda-connect-restate/ingest"
)

func deliver(ctx context.Context, eventID string, payload []byte) error {
	client, err := ingest.NewClient(ingest.ClientOptions{Endpoint: "http://127.0.0.1:8080"})
	if err != nil {
		return err
	}
	defer client.Close()

	p, err := client.NewProducer(ctx, ingest.ProducerOptions{})
	if err != nil {
		return err
	}
	defer p.Abort()
	ack, err := p.Send(ctx, ingest.Invocation{
		Service: "Greeter", Handler: "greet", IdempotencyKey: eventID,
		ContentType: "application/json", Payload: payload,
	})
	if err != nil {
		return err
	}
	if err := ack.Wait(ctx); err != nil {
		return err
	}
	return p.Close(ctx)
}
```

Plain HTTP requires a literal loopback IP and no bearer token. Use HTTPS everywhere else. For a continuous feed, reuse the client and producer and keep multiple acknowledgements outstanding. Concurrent sends follow admission order.

## Delivery and recovery

`Send` queues the invocation locally. When `Ack.Wait` returns `nil`, Restate has confirmed **durable acceptance**, including a possible deduplicated replay. Track handler completion and external effects separately.

Cancelling a wait leaves the invocation live. You can wait again on the same acknowledgement. If polling, check `Ack.Err()` only after `Ack.Done()` closes.

- `Flush` waits for the prefix admitted at the time of the call. Its boolean distinguishes a commit at offset zero from no commit.
- `Close` stops admission, drains the producer and checks the server's final status. Close producers before closing the client. A shutdown timeout, `Abort` or client closure leaves pending acknowledgements with a retryable `ErrUnconfirmed` wrapping the cause.
- Producers never reconnect or retry automatically. On a terminal failure, keep the source checkpoint at the last confirmed prefix. Use `ingest.IsTransient(err)` to identify retryable errors. Resolve any rejection before advancing past it.
- With `NewProducer`, offsets belong to one stream. Replay unconfirmed events on a fresh producer with the original destinations, payloads and idempotency keys. Replay after Restate's idempotency retention expires can run a handler again.
- An invalid commit or rejection offset permanently fails the stream. Pending acknowledgements return a retryable `ErrUnconfirmed`, and `LastCommitted` retains its last verified value. A send still waiting for capacity returns a retryable error without `ErrUnconfirmed` because the producer never admitted it.

## Flow control and timing

- `Send` waits for local capacity and copies the payload on admission. `TrySend` returns `ErrBackpressure` and a channel to wait on when full. The defaults allow a 1 MiB payload, 1,024 uncommitted records and 32 MiB of encoded invocations. Set `WaitForCredit` to also require a positive server window before admission.
- `BufferByWindow` caps unsent bytes using a moving average of server credit increments, starting at 32 KiB and never falling below it. The newest increment gets 25% weight. An empty queue can accept one larger invocation within the existing pending and memory limits. This option is mutually exclusive with `WaitForCredit`. `OnQueueLimit` reports the initial target and changes as new grants arrive.
- `OnQueue` measures admission to gRPC `Send` start, including any credit wait after admission. `OnWrite` measures the `Send` call through handoff to the transport on success. Both report when `Send` returns. `OnAck` measures `Send` start to the observed commit, which can arrive before `Send` returns. `OnCommit` measures admission to the observed commit.

## Ordered source offsets

Use `NewExactlyOnceProducer` for one source that can replay records in order. For example, a TigerBeetle CDC reader can use the full event timestamp in nanoseconds as a `uint64` offset. Assign one stable producer ID per cluster incarnation and subscription. For Kafka, include the partition. Keep one writer per ID. Each `Client` rejects a second active stream with the same ID. Before taking over, ensure the previous writer can no longer send, even from another client or process.

```go
p, err := client.NewExactlyOnceProducer(ctx, "tigerbeetle/cluster-1/ledger", ingest.ProducerOptions{})
if err != nil {
	return err
}
defer p.Abort()
for _, event := range events {
	if _, err := p.Send(ctx, event.Timestamp, event.Invocation); err != nil {
		return err
	}
}
if err := p.Close(ctx); err != nil {
	return err
}
if offset, ok := p.LastCommitted(); ok {
	return checkpoint(offset)
}
return nil
```

- Submit one invocation per source offset in strictly increasing order. Call `Send` or `TrySend` sequentially so a later offset cannot be admitted first. Zero and gaps are valid. `LastSent` includes queued records. Checkpoint only the confirmed prefix from `LastCommitted`, `Flush` or successful acknowledgements.
- Reopen with the same ID after failure. The previous stream may still be finishing on the server. Never change or skip an unconfirmed record. Replay the entire unconfirmed suffix in order with its original offsets, routes and payloads.
- Fix a confirmed rejection before proceeding. Restate can silently discard a previously unseen record below a higher committed offset.
- You may omit `IdempotencyKey`. If provided, it adds its own deduplication rule, so distinct events still need distinct keys.

## Testing

Run `GOWORK=off go test -race ./...` from this directory. The [offset recovery test](../integration/README.md#ordered-producer-replay) runs against a local Restate 1.8.2 server.

## License

The Go client uses the [MIT License](LICENSE). The Restate protocol and generated bindings retain their [upstream MIT notice](internal/ingestionpb/LICENSE).
