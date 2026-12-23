// Command restate-connect runs the Restate output as a Redpanda Connect RPC plugin.
package main

import (
	"context"
	"os"

	"github.com/redpanda-data/connect/v4/public/plugin/go/rpcn"

	"github.com/AhmedShady/redpanda-connect-restate/internal/output"
)

func main() {
	// Connect supplies the RPC socket. Keep plugin mode independent of
	// any extra arguments a launcher passes to the child process.
	if os.Getenv("REDPANDA_CONNECT_PLUGIN_ADDRESS") != "" {
		rpcn.OutputMain(output.New)
		return
	}
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
