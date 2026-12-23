# Third-party notices

The connector and Go ingestion client are [MIT-licensed](LICENSE). Third-party components retain their own licenses.

## Restate ingestion protocol

Copyright (c) 2026 - Restate Software, Inc., Restate GmbH

The [protocol definition](ingest/internal/ingestionpb/ingestion_svc.proto) comes from [Restate 1.8.2](https://github.com/restatedev/restate/blob/v1.8.2/crates/ingress-http/protobuf/ingestion_svc.proto). The definition and generated Go bindings retain the upstream copyright headers and [MIT notice](ingest/internal/ingestionpb/LICENSE).

## Redpanda Connect plugin API

Copyright 2025 Redpanda Data, Inc.

The plugin links the [Go RPC plugin package](https://github.com/redpanda-data/connect/tree/v4.124.0/public/plugin/go/rpcn) and its [runtime bindings](https://github.com/redpanda-data/connect/tree/v4.124.0/internal/rpcplugin/runtimepb) under [Apache License 2.0](https://github.com/redpanda-data/connect/blob/v4.124.0/licenses/Apache-2.0.txt).

## Binary distributions

Include the applicable licenses and notices for the dependencies linked into the build. The [connector](go.mod) and [client](ingest/go.mod) track their dependencies separately.
