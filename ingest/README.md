# Restate gRPC ingestion

This module opens streaming producers against a Restate ingress. Its direct dependencies are gRPC and protobuf. The connector owns [pooling and credential rotation](../internal/grpcingest/), [retry policy](../internal/output/) and [telemetry](../internal/telemetry/). Import the client as `github.com/AhmedShady/redpanda-connect-restate/ingest` in this workspace.

```go
func deliver(ctx context.Context, client *ingest.Client, inv ingest.Invocation) error {
    p, err := client.NewProducer(ctx, ingest.ProducerOptions{})
    if err != nil {
        return err
    }
    defer p.Abort()
    ack, err := p.Send(ctx, inv)
    if err != nil {
        return err
    }
    if err := ack.Wait(ctx); err != nil {
        return err
    }
    return p.Close(ctx)
}
```

Create the client with `ingest.NewClient(ingest.ClientOptions{Endpoint: "https://ingress.example.com"})`. Use a deadline for startup, admission, waits and shutdown. For a continuous feed, reuse a producer and keep multiple acknowledgements outstanding. A producer accepts concurrent sends in admission order.

- `Send` waits for local capacity and copies the payload on admission. `TrySend` returns `ErrBackpressure` and a channel to wait on when full. The defaults allow a 1 MiB payload, 1,024 uncommitted records and 32 MiB of encoded invocations. Set `WaitForCredit` to also require a positive server window before admission.
- `BufferByWindow` caps unsent bytes using a moving average of server credit increments, starting at 32 KiB and never falling below it. The newest increment gets 25% weight. An empty queue can accept one larger invocation within the existing pending and memory limits. This option is mutually exclusive with `WaitForCredit`. `OnQueueLimit` reports the initial target and changes as new grants arrive.
- `Ack.Wait` succeeds on durable acceptance. Cancelling a wait leaves the record pending. `Flush` waits for the prefix admitted at the time of the call. Its boolean distinguishes a commit at offset zero from no commit.
- `OnQueue` measures admission to gRPC `Send` start, including any credit wait after admission. `OnWrite` measures the `Send` call through handoff to the transport on success. Both report when `Send` returns. `OnAck` measures `Send` start to the observed commit, which can arrive before `Send` returns. `OnCommit` measures admission to the observed commit.
- `Close` stops admission, drains the producer and checks the server’s final status. On shutdown timeout, `Abort` or client closure, pending acknowledgements return a retryable `ErrUnconfirmed` wrapping the cause. Close producers before closing the client.
- An invalid commit or rejection offset permanently fails the stream. Every pending acknowledgement returns a retryable `ErrUnconfirmed` wrapping the protocol error, and `LastCommitted` retains its last verified value. A send still waiting for capacity returns a retryable error without `ErrUnconfirmed` because the producer never admitted it.
- With `NewProducer`, offsets belong to one stream. On a terminal failure, open a fresh producer and replay unconfirmed records with their original destinations, payloads and stable idempotency keys within Restate’s retention window. Resolve any rejected record before advancing its source checkpoint.

## Ordered source offsets

Use `NewExactlyOnceProducer` for one source that can replay records in order. For example, a TigerBeetle CDC reader can use the full event timestamp in nanoseconds as a `uint64` offset. Assign one stable producer ID per cluster incarnation and subscription. For Kafka, include the partition. Keep a single writer for each ID. The client rejects a second active stream with the same ID locally. Fence old writers across clients or processes before taking over.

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

- Submit one invocation per source offset in strictly increasing order. Zero and gaps are valid. `LastSent` includes queued records. Checkpoint only the confirmed prefix from `LastCommitted`, `Flush` or successful acknowledgements.
- Reopen with the same ID after failure. The previous stream may still be finishing on the server. Never change or skip an unconfirmed record. Replay the entire unconfirmed suffix in order with its original offsets, routes and payloads.
- Fix a confirmed rejection before proceeding. Restate can silently discard a previously unseen record below a higher committed offset.
- You may omit `IdempotencyKey`. If provided, it adds its own deduplication rule, so distinct events still need distinct keys. A successful acknowledgement can represent a replay. Handler completion and external side effects require separate tracking.

## Testing

Run `GOWORK=off go test -race ./...` from this directory with Go 1.26 or later. The [offset recovery test](../integration/README.md#ordered-producer-replay) runs against a local Restate server.

## License

The Go client uses the [MIT License](LICENSE). The Restate protocol and generated bindings retain their [upstream MIT notice](internal/ingestionpb/LICENSE).
