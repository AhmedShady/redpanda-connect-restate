# Restate output for Redpanda Connect

This Go [RPC output](plugin.yaml) submits events to Restate services and virtual objects over HTTP or streaming gRPC. Any Connect input can supply the event ID and routing fields. The [examples](examples/) handle source-specific validation in Connect. This independent plugin is under development.

## Install

Install the development version with Go 1.27.4 or later.

```sh
go install github.com/AhmedShady/redpanda-connect-restate/cmd/restate-connect@main
```

Put the Go install directory on `PATH` and load [plugin.yaml](plugin.yaml) with Connect's `--rpc-plugins` flag. For reproducible builds, replace `main` with a commit hash and use the manifest from that commit.

## Quick start

Send one [generated event](examples/quickstart/hello.yaml) to a [Restate handler](examples/quickstart/service.cjs). On Linux x86-64 with Go, Node.js, npm, Python 3.12+, curl and tar, run these commands from the repository root.

```sh
./integration/install-linux.sh "$PWD/quickstart-tools" quickstart
export PATH="$PWD/quickstart-tools:$PATH"
./integration/run.sh quickstart
./integration/run.sh quickstart grpc
```

The first command installs Restate 1.8.2 and Redpanda Connect 4.124.0 in a new directory. Run it once. Each example builds the plugin, starts local services, checks the idempotency key and fetches the handler result before shutting down. Look for `http: Hello, Ada!` and `grpc: Hello, Ada!`. Neither run needs a broker or ledger.

To build just the plugin, run `go build -trimpath -o bin/restate-connect ./cmd/restate-connect` and add `$PWD/bin` to `PATH`. Connect loads it through [plugin.yaml](plugin.yaml).

## Choose a route

```yaml
output:
  restate:
    transport: grpc
    endpoint: http://127.0.0.1:8080
    service: OrderUpdates
    handler: ingest
    namespace: orders-v1
    idempotency_key: '${! json("event_id") }'
    key: '${! json("customer_id") }'
    ordering: per_key
    concurrency: 8
```

- `idempotency_key` identifies one logical event. Reuse it on retry and across transports. Two updates for the same customer need distinct IDs. Restate receives `<namespace>/<event ID>` (up to 1,024 visible ASCII bytes).
- `key` selects a virtual object. Omit it for an ordinary service.
- `ordering_key` groups sends locally in `per_key` mode. It defaults to `key`. Set it explicitly to order submissions to a regular service, or to serialize several object keys together. If one object changes groups within a batch, its next send waits for both the object and the new group.

Each lookup reads one string from JSON or metadata, such as `${! meta("event_id") }`. Compute composite values with a Bloblang processor. Clear any incoming copy of a derived ID and key before validation. Set the ID in the final processor only if all processing succeeded, including an explicit check of `errored()`. The RPC boundary can lose a processor error, so the output must also reject the missing ID. The plugin forwards the message body unchanged up to 1 MiB. Workflow starts are unsupported.

| Ordering | Submission rule | Parallelism |
| --- | --- | --- |
| `strict` (default) | Within a batch, wait for each acceptance before sending the next event | One send, one batch |
| `per_key` | Within a batch, serialize sends that share a group or object | Up to `concurrency` independent groups, one batch |
| `unordered` | No sequencing constraint, even on the same object | Separate or shared send limits across up to `max_in_flight` batches |

Both limits default to one. With `concurrency_scope: batch` (the default), each batch gets its own `concurrency` slots and the product of both limits cannot exceed 1,024. For unordered delivery, `concurrency_scope: output` shares up to 1,024 slots across batches. A batch can fill every available slot while another waits for its last acknowledgement. Each batch succeeds or retries independently. At most 64 batches may run concurrently.

**Across batches, the input must wait for acknowledgement.** For global order with `strict`, hold the next batch for the entire feed. With `per_key`, hold later batches for each affected group and object. Route each ordered sequence through one active owner and one output instance. Preserve order through processing.

One or more later batches can pass a failed batch during retry backoff. Even with one pipeline thread, `max_in_flight: 1` and a `retry` wrapper, events 4 and 5 can reach Restate before Connect retries event 3. Handler completion can also differ from submission order, particularly for regular services.

## Recipes

| Input | Destination | Routing rule |
| --- | --- | --- |
| TigerBeetle [debit](examples/tigerbeetle/debit-account.yaml) or [credit](examples/tigerbeetle/credit-account.yaml) | `Ledger/apply` or `CreditLedger/apply` | Serialize changes to the selected side of each transfer |
| TigerBeetle [payment lifecycle](examples/tigerbeetle/payment-lifecycle.yaml) | `Payment/apply` | Keep holds, posts, voids and expirations on the original transfer ID |
| TigerBeetle [analytics](examples/tigerbeetle/analytics.yaml) | `Analytics/record` | Submit independent events without an object key |
| Kafka [customer](examples/kafka/customer-ordered.yaml) or [partition](examples/kafka/partition-ordered.yaml) | `OrderUpdates/ingest` or `Orders/ingest` | Keep each customer in one partition or serialize by partition |
| SQS [Standard](examples/sqs/standard.yaml) or [FIFO](examples/sqs/fifo.yaml) | `Orders/ingest` or `OrderUpdates/ingest` | Allow reordering on Standard. For FIFO publish the JSON `order_id` as `MessageGroupId` |

- **TigerBeetle.** With `auto_replay_nacks: true`, CDC waits for the current batch to succeed before releasing the next one. Run one owner per feed. The keyed recipes serialize each debit account, credit account or payment respectively. Analytics allows reordering.
- **Kafka.** With `unordered_processing.enabled: false`, the input waits for acknowledgement before releasing another batch from the same partition. The partition recipe serializes each partition. The customer recipe can submit different customers in parallel within one partition batch. Keep each customer in one stable partition, including when changing the partition count. A rebalance can leave the previous owner retrying an ambiguous send. Use stable event IDs to deduplicate overlap within Restate's retention window.
- **SQS FIFO.** SQS orders messages within a group. Publish the JSON `order_id` as `MessageGroupId` so each object's messages share one group. Connect 4.124.0 does not expose that group ID. The recipe releases one message at a time to the pipeline. Connect can also prefetch one message from another group. During a stall its visibility can expire, allowing another consumer to receive it again. Allow for these extra receives when setting `maxReceiveCount`. SQS Standard has no source ordering guarantee.

## Try TigerBeetle locally

The [integration runner](integration/README.md) starts a disposable ledger, Restate server and test handler on loopback. Use the quick start prerequisites plus unzip, a kernel with io_uring enabled and 2 GiB of temporary storage.

```sh
./integration/install-linux.sh "$PWD/ledger-tools"
export PATH="$PWD/ledger-tools:$PATH"
./integration/run.sh
```

## Connect an existing ledger

Use the CGO build of Redpanda Connect with the [TigerBeetle CDC input](https://docs.redpanda.com/connect/components/inputs/tigerbeetle_cdc/). Register a Restate virtual object named `Ledger` with an `apply` handler that accepts the original change-event JSON. The following settings assume local development services and a test cluster.

```sh
go build -trimpath -o bin/restate-connect ./cmd/restate-connect
export PATH="$PWD/bin:$PATH"
export TIGERBEETLE_CLUSTER_ID=0 TIGERBEETLE_ADDRESS=127.0.0.1:3000
export CHECKPOINT_DIR="$PWD/checkpoints" FEED_NAMESPACE=tb-dev-0-ledger
export RESTATE_ENDPOINT=http://127.0.0.1:8080 RESTATE_TRANSPORT=grpc
mkdir -p "$CHECKPOINT_DIR/debit-account"
restate-connect lint examples/tigerbeetle/debit-account.yaml
restate-connect check examples/tigerbeetle/debit-account.yaml
redpanda-connect-cgo run --disable-telemetry --rpc-plugins plugin.yaml examples/tigerbeetle/debit-account.yaml
```

The built-in file cache is for local tests. Create the subdirectory named after the recipe before starting it. For example, use `$CHECKPOINT_DIR/payment-lifecycle` for the payment route. The input uses only the cluster ID in its checkpoint key, so two subscriptions must never share the same cache location. Use a dedicated durable cache for deployed subscriptions.

To switch to HTTP, stop Connect, set `RESTATE_TRANSPORT=http` and `RESTATE_GRPC_STREAMS=1`, then restart the same command. Keep the destination, namespace and checkpoint directory unchanged. Run one owner per feed and give each subscription a separate namespace. Changing object keys changes the destination and can bypass deduplication.

`lint` checks the Restate output fields and local TLS files after environment expansion. `check` also loads credentials and requests `GET /restate/health`, requiring HTTP/2 in gRPC mode. A healthy ingress can still reject an invocation. Run these commands on trusted pipeline files.

### Parallel delivery

The debit recipe defaults to one send at a time. If debit accounts can progress independently, set these variables before starting Connect.

```sh
export TIGERBEETLE_BATCH_SIZE=128
export RESTATE_CONCURRENCY=8
export RESTATE_GRPC_STREAMS=2  # use 1 for HTTP
```

Connect keeps one batch in flight. Each debit account waits for its previous event to be accepted. Other accounts can finish in any order, even if they share a credit account. Keep the default concurrency for global submission order. Restate can still execute different object keys concurrently. If your handler requires ordering on both sides of a transfer, debit-account routing alone is insufficient.

Size concurrency to the number of active accounts and the ingress capacity. For batches that fit in memory, the scheduler prioritizes longer account queues when workers are scarce. For larger batches it stages up to 2,048 events or 16 MiB at a time and refills free slots as sends complete. A single busy account remains serial and can delay the whole batch. HTTP/1.1 can use one socket per concurrent request. Each gRPC stream has independent credits and commits, and the same debit account stays on one stream. Large batches require a TigerBeetle cluster started without `--development`.

## Delivery and replay

- **Identity.** In the TigerBeetle recipes the idempotency key is `<namespace>/<event timestamp in nanoseconds>`. The event and metadata timestamps must match. A transfer can produce multiple events. Use a new namespace for a different cluster incarnation or subscription.
- **Acceptance.** HTTP requires a 202 with an invocation ID and an accepted status. gRPC waits for the stream's committed offset. Acknowledgement means Restate accepted the invocation for processing. Monitor handler completion separately.
- **Unbounded retries.** The TigerBeetle, Kafka and SQS recipes set `max_elapsed_time: 0s` on Connect's `retry` output. A permanent error, including invalid data, can keep a batch unacknowledged indefinitely. This stalls the TigerBeetle checkpoint or the failed Kafka partition and can block other partitions on that pipeline. One bad FIFO message can block other groups on that consumer. On SQS Standard, Connect can keep extending visibility, so the receive count may never reach the dead-letter threshold.
- **Detect stalled delivery.** Look for repeated `Failed to send message` warnings in Connect. Correlate them with a stalled TigerBeetle checkpoint while CDC events accumulate, growing Kafka consumer-group lag, or rising SQS message age and backlog. With plugin metrics enabled, check `restate_ingest_send_failures_total` against `restate_ingest_durable_accepts_total`. Validation failures before a send can appear in Connect logs without incrementing the send failure counter.
- **Recover and replay.** Fix the cause and let the batch retry. On restart, preserve the checkpoint or offsets, destination, namespace and event IDs. Keep TigerBeetle nack replay enabled. Skipping a record breaks ordered delivery. For an unordered route, quarantine only a confirmed record-level rejection and verify durable storage of the record and its source position before acknowledging it. Keep retrying ambiguous sends with the same ID.
- **Retention.** Recover before the source expires the oldest unacknowledged event. Replays can include previously accepted events. Beyond Restate's idempotency retention, reconcile before replay or deduplicate in the handler. For a ledger, store the processed event timestamps with the corresponding state changes.
- **Batch retries.** Connect can retry an entire failed batch. With `max_in_flight: 1` and up to 8,192 events, the plugin remembers confirmed positions and hashes of the event ID, route, group and body in memory for up to one minute after failure. It revalidates each event before skipping a match. Only one batch is remembered. Interleaved batches, expiry or a restart can cause resubmission under the same idempotency keys.

## gRPC admission

`grpc_admission` controls when a producer takes ownership of an event. The default `credit` waits for available stream credit. Use `buffered` to queue locally while the server window is full, or `windowed` to adjust the unsent queue to recent credit increments. All three modes enforce wire credit and wait for durable commits. Each stream holds at most 32 MiB of encoded records and 1,024 pending invocations. For `buffered` and `windowed`, the pending limit per stream is the total send limit divided by the stream count, rounded up. This bounds the number of queued records when acknowledgements slow down. A retry can overlap an earlier timed-out send. Keep the same event identity on every attempt.

Keyed sends stay on the same stream for the life of the pool. Unkeyed sends prefer a stream with fewer outstanding calls.

## TLS and observability

Plain HTTP requires a literal loopback IP such as `http://127.0.0.1:8080` or `http://[::1]:8080`. The plugin rejects `http://localhost:8080` and `http://restate:8080`. In containers, loopback reaches only the same network namespace. Use an HTTPS ingress with a certificate matching the service name, or a loopback sidecar that verifies TLS upstream. For gRPC, the proxy must support HTTP/2 and bidirectional streaming.

Bearer tokens require HTTPS. Set `token_file` to a token file or `token_env` to the variable name. Rotate token files by atomic rename. The connector reads the token for each send. When it changes, gRPC waits for pending commits. If the wait times out without progress, the next attempt opens a stream with the new token. Configure credential expiry and revocation for active streams at the gateway.

For a private CA or mutual TLS, add the relevant fields under `restate`. The CA bundle extends system trust at startup. New TLS handshakes reload the client certificate and key. Existing connections keep their current session.

```yaml
tls_ca_file: /run/secrets/ingress-ca.pem
tls_cert_file: /run/secrets/client.pem
tls_key_file: /run/secrets/client.key
metrics_address: 127.0.0.1:9464
trace_endpoint: http://127.0.0.1:4318
trace_sample_ratio: 0.01
```

Plugin metrics and tracing default to off. Redpanda Connect collects usage telemetry separately. The examples use `run --disable-telemetry` to disable it. The metrics listener accepts only literal loopback addresses. Scrape `/metrics` from the same network namespace on a distinct port per output. The `restate_ingest_` metrics cover durable acceptances, HTTP duplicates, pending sends, retries, failures, replay skips, latency and gRPC stalls. A retry can return a duplicate acceptance, so use source identities for reconciliation.

The gRPC histograms separate admission, queue wait and the interval from starting a write to observing a commit. The write itself overlaps that last interval. For batches with dedicated capacity, divide the rate of `batch_drain_idle_seconds_total` by the rate of `batch_duration_seconds_sum` to estimate the share of send capacity idle after the last dispatch.

With `trace_endpoint` set, the plugin propagates valid W3C `traceparent` and `tracestate` metadata. It samples local spans independently for roots and sampled parents. Zero only forwards existing context. The OTLP/HTTP exporter uses a bounded queue and can drop spans under load.

## Development

The experimental [gRPC client](ingest/) is a separate Go module. The [workspace](go.work) uses the local client during development. A remote install or a build with `GOWORK=off` uses the published client commit pinned in [go.mod](go.mod).

Both connector transports use event IDs. Ordered sources with exclusive ownership can use [offset deduplication](ingest/README.md#ordered-source-offsets) directly in Go. Routing, retries, credential rotation and telemetry live in the connector. The [HTTP adapter](internal/httpingest/) validates the acknowledgement and controls replay.

Run the unit tests from the repository root. The [integration tests](integration/README.md) cover routing, authentication, crash recovery and failover.

```sh
go test -race ./...
GOWORK=off go -C ingest test -race ./...
```

See [Contributing](CONTRIBUTING.md) for development checks and [Security](SECURITY.md) to report a vulnerability privately.

## License

The connector and Go ingestion client use the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY_NOTICES.md) for upstream components.
