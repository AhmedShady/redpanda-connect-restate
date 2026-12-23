#!/usr/bin/env bash
# Regenerate the MIT-licensed Restate 1.8.2 ingestion bindings.
set -euo pipefail
export GOWORK=off
cd "$(dirname "$0")/../ingest/internal/ingestionpb"
echo '00dde1bb8e721a95624ccdac09212da9d7207d833b3c1f1839e2e8246440abd9  ingestion_svc.proto' | sha256sum -c -
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export GOBIN="$work"
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
export PATH="$work:$PATH"
mapping=Mingestion_svc.proto=github.com/AhmedShady/redpanda-connect-restate/ingest/internal/ingestionpb
uvx --from grpcio-tools==1.86.1 python -m grpc_tools.protoc -I. \
  --go_out=. --go_opt=paths=source_relative --go_opt="$mapping" \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative --go-grpc_opt="$mapping" \
  ingestion_svc.proto
