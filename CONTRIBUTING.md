# Contributing

For security issues, follow the [private reporting instructions](SECURITY.md).

Use Go 1.27.4 or later from the repository root. The workspace picks up changes in `./ingest`. Test with `GOWORK=off` as well to exercise the client version installed by external users.

```sh
go build -trimpath ./cmd/restate-connect
go vet ./...
go test -race ./...
GOWORK=off go test -mod=readonly ./...
GOWORK=off go -C ingest vet ./...
GOWORK=off go -C ingest test -race ./...
```

The standalone client requires Go 1.26 for its patched HTTP/2 dependency. Go 1.25 is unsupported. To ease integration with the Restate Go SDK, CI checks the client and tests for Go 1.25 language features only. This check uses the Go 1.26 standard library.

When the connector needs a client change, merge the client change to `main` first. Use the resulting commit on `main` so the revision remains available after the feature branch is deleted. From the repository root, run `GOWORK=off go get github.com/AhmedShady/redpanda-connect-restate/ingest@<commit>` and `GOWORK=off go mod tidy`. Commit the resulting `go.mod` and `go.sum` changes.

Keep source-specific routing in [Connect recipes](examples/). The [Go client](ingest/) handles the streaming protocol. The connector owns retries, transport selection and scheduling.

Keep changes focused, format Go code with `gofmt` and include a regression test for bug fixes. For delivery changes, run the relevant [integration tests](integration/README.md) and describe what happens on rejection, timeout and replay. Regenerate protocol bindings with [the generator](scripts/generate-proto.sh).

In your pull request, explain the behavior change and list the checks you ran. Update the [plugin fields](plugin.yaml), examples and documentation when configuration changes.
