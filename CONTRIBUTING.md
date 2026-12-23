# Contributing

For security issues, follow the [private reporting instructions](SECURITY.md).

Use Go 1.27.4 or later from the repository root. Keep the workspace enabled for connector builds. The ingestion client also builds independently with Go 1.26.

```sh
go build -trimpath ./cmd/restate-connect
go vet ./...
go test -race ./...
GOWORK=off go -C ingest vet ./...
GOWORK=off go -C ingest test -race ./...
```

Keep source-specific routing in [Connect recipes](examples/). The [Go client](ingest/) handles the streaming protocol. The connector owns retries, transport selection and scheduling.

Keep changes focused, format Go code with `gofmt` and include a regression test for bug fixes. For delivery changes, run the relevant [integration tests](integration/README.md) and describe what happens on rejection, timeout and replay. Regenerate protocol bindings with [the generator](scripts/generate-proto.sh).

In your pull request, explain the behavior change and list the checks you ran. Update the [plugin fields](plugin.yaml), examples and documentation when configuration changes.
