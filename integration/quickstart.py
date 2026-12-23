"""Run the one-event quickstart against a local Restate server."""

import argparse
import json
import signal
from pathlib import Path

from fixture import HTTP, cluster, dump_logs, post, process, wait_for

ROOT = Path(__file__).resolve().parents[1]


def run(transport):
    with cluster() as (admin, ingress, _):
        with process(
            "connect",
            "redpanda-connect",
            "run",
            "--disable-telemetry",
            "--rpc-plugins",
            str(ROOT / "plugin.yaml"),
            str(ROOT / "examples/quickstart/hello.yaml"),
            RESTATE_ENDPOINT=ingress,
            RESTATE_TRANSPORT=transport,
        ) as connect:
            if connect.wait(timeout=30) != 0:
                raise RuntimeError(f"Redpanda Connect exited with status {connect.returncode}")

        query = "select id, idempotency_key from sys_invocation where target = 'Greeter/greet'"
        [invocation] = wait_for(
            "Greeter invocation",
            lambda: post(admin + "/query", {"query": query})["rows"],
        )
        assert invocation["idempotency_key"] == "quickstart/hello-1", invocation
        with HTTP.open(f"{ingress}/restate/invocation/{invocation['id']}/attach", timeout=10) as response:
            result = json.load(response)
        assert result == {"message": "Hello, Ada!"}, result
        print(f"{transport}: {result['message']}")


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("transport", nargs="?", choices=("http", "grpc"), default="http")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run(args.transport)
    except (Exception, KeyboardInterrupt):
        dump_logs()
        raise
