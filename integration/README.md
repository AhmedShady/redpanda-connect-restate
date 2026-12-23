# Local integration tests

Run from the repository root with Go 1.27.4+, Node.js and npm. The runner builds the plugin for connector tests, installs the locked Restate JS SDK in a temporary directory and starts a Restate 1.8.2 server. All test endpoints use loopback.

For a first run, follow the [quick start](../README.md#quick-start). It uses the standard Connect build and a local Restate server. It checks the event ID and attaches to the invocation to read the handler's result.

CI runs nine suites in two jobs. The `tigerbeetle` job runs the producer, ledger, authentication and failover suites. The `queues` job first runs the documented quick start on both transports using the `quickstart` installer. It then installs the queue tools separately for Kafka and SQS. To run the queue tests on Linux x86-64 with Docker, use the following commands.

```sh
./integration/install-linux.sh "$PWD/queue-tools" queues
export PATH="$PWD/queue-tools:$PATH"
./integration/run.sh kafka
./integration/run.sh sqs
```

The runner verifies hashes for the Python 3.12 dependencies of both suites. To update a dependency, edit the corresponding `requirements-*.in` file and run the command at the top of its `.txt` file from the `integration` directory.

## Ordered producer replay

`./integration/run.sh offsets` runs the standalone Go producer against local Restate without idempotency keys. It kills the first producer with an acknowledgement withheld. Subsequent processes replay zero and sparse offsets, encounter a rejected handler, repair the gap and send the maximum uint64 offset. A pipelined replay below that mark verifies that `Flush` confirms only the submitted prefix. The test checks handler observations after each phase and verifies that a second producer ID can reuse the same offset.

## TigerBeetle

`./integration/run.sh` runs the [example](../examples/tigerbeetle/debit-account.yaml) against TigerBeetle 0.17.9 and the CGO build of Redpanda Connect 4.124.0. The [Linux setup](../README.md#try-tigerbeetle-locally) installs the service binaries and `restatectl`. The runner needs Python 3.12+, io_uring and at least 2 GiB of temporary storage. It uses a single development replica with experimental CDC enabled.

`./integration/run.sh routing` runs 160 processor checks, including malformed IDs and numeric boundaries. It then runs the [four routes](../examples/tigerbeetle/) over both transports on four Restate partitions. Each transport uses one parent directory for all four routes. The test checks original bodies, destination, event IDs, per-object order and each route’s independent checkpoint across single-phase transfers, holds, posts, voids and expiration.

The default test withholds a successful response, kills Connect and restarts it on the other transport. Both directions must preserve the original invocation ID and deliver eight events once per namespace, in order per debit account. The test includes adjacent nanosecond timestamps, an ID above 2⁵³, and posted, voided and expired pending transfers.

A second case corrupts the fourth event's timestamp metadata. After two failures the checkpoint must still point to event two. The Prometheus scrape must show three accepted sends and at least one replay skip. Restarting with the original mapping must recover all eight events without repeating the third handler observation.

The concurrent case runs with four Restate partitions and two debit accounts. The HTTP proxy withholds both acknowledgements. The gRPC proxy lets one of two streams advance while holding the other at its first commit. The gRPC case runs with credit, buffered and windowed admission. Both cases kill Connect with a nonzero checkpoint and switch transports. The checkpoint must stay put until replay succeeds, and every accepted transfer must retain its original invocation ID.

### Authentication and process failures

Each suite runs both transports on a single host.

- `./integration/run.sh auth` uses OpenSSL to create a disposable private CA. A loopback gateway checks the client certificate and bearer token and forwards HTTP/2 to a local Restate server over plaintext. The suite checks `lint`, read-only `check`, valid delivery, an unknown CA, a hostname mismatch, a missing client certificate and an invalid token.
- `./integration/run.sh replica-failover` needs at least 4 GiB of temporary storage. It kills the primary of a three-replica TigerBeetle development cluster with an acknowledgement outstanding. It then rejoins the old primary and stops another backup to require the recovered replica for quorum.
- `./integration/run.sh restate-failover` starts three Restate nodes with replication factor two. It kills the partition leader and Connect after acceptance but before checkpointing. The runner selects a surviving ingress for restart and checks the original invocation ID and a new transfer. Ingress selection is manual in a deployment without a load balancer.

## Kafka

`./integration/run.sh kafka` starts a disposable Apache Kafka 4.1.1 broker with two partitions. Both [recipes](../examples/kafka/) must commit both partitions and reconcile every event over each transport. The customer route also checks handler order per virtual object.

The partition test holds the first acknowledgement, then replaces a later acceptance with an error to force Connect to retry the batch. It holds the retry acknowledgement and checks that no later event or committed offset passes the gap in that partition. Replayed sends must preserve the original idempotency key and payload. Each event must reach the handler once.

## SQS

`./integration/run.sh sqs` requires `uv` and a standard `redpanda-connect` binary. It uses Moto with test credentials. It checks redelivery after a crash in both transport directions, republication with a new SQS message ID, a distinct update and a handler failure after acceptance. The [FIFO case](../examples/sqs/fifo.yaml) withholds the first acknowledgement and checks order within one message group. These tests do not cover AWS or dead-letter redrive.
