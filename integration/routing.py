"""Exercise each public TigerBeetle route across all five CDC event kinds."""

import signal
import time
from pathlib import Path

from fixture import address, log_position, post, process, rows, wait_for
from ledger import EXAMPLE, ROOT, checkpoint, create, interrupted, ledger_cluster, pipeline
from validation import run as validate_processors

LARGE = "340282366920938463463374607431768211454"


def seed(addr):
    create(addr, "accounts", [f"id={i} ledger=1 code=1" for i in (LARGE, 2, 3)])
    first = f"debit_account_id={LARGE} credit_account_id=2 ledger=1 code=1 amount=10"
    second = "debit_account_id=3 credit_account_id=2 ledger=1 code=1 amount=10"
    create(
        addr,
        "transfers",
        [f"id=1 {first}", f"id={LARGE} {first} flags=pending", f"id=3 {second} flags=pending"],
    )
    create(
        addr,
        "transfers",
        [
            f"id=4 pending_id={LARGE} flags=post_pending_transfer amount=10",
            "id=5 pending_id=3 flags=void_pending_transfer",
            f"id=6 {first} flags=pending timeout=1",
        ],
    )


def check_recipe(addr, admin, ingress, transport, recipe, service, keys):
    namespace = f"{recipe}-{transport}"
    # The same cluster and cache root must give each route an independent checkpoint.
    cache = Path(transport)
    cache.mkdir(exist_ok=True)
    config = EXAMPLE.with_name(f"{recipe}.yaml")
    start = log_position("ledger.jsonl")

    def completed():
        result = post(
            admin + "/query",
            {
                "query": "select id, target, idempotency_key, completion_result from sys_invocation "
                f"where idempotency_key like '{namespace}/%'"
            },
        )["rows"]
        if len(result) >= 7 and all(row.get("completion_result") == "success" for row in result):
            return result

    with pipeline(
        namespace,
        addr,
        namespace,
        transport,
        ingress,
        cache,
        config,
        batch=8,
        concurrency=4,
        streams=2,
        route=recipe,
    ) as connect:
        accepted = wait_for("all seven completed invocations", completed, connect)
        observed = rows("ledger.jsonl", start)
        assert len(accepted) == len(observed) == 7
        events = sorted(observed, key=lambda row: int(row["event"]["timestamp"]))
        assert [row["event"]["type"] for row in events] == [
            "single_phase",
            "two_phase_pending",
            "two_phase_pending",
            "two_phase_posted",
            "two_phase_voided",
            "two_phase_pending",
            "two_phase_expired",
        ]
        assert [row["key"] for row in events] == keys
        targets = {row["id"]: row["target"] for row in accepted}
        for row in observed:
            expected = f"{service}/{row['key']}/apply" if row["key"] else f"{service}/record"
            assert targets[row["id"]] == expected, (recipe, targets[row["id"]], expected)
        if any(keys):
            for key in set(keys):
                assert [row for row in observed if row["key"] == key] == [
                    row for row in events if row["key"] == key
                ]
        timestamps = [row["event"]["timestamp"] for row in events]
        assert len(set(timestamps)) == 7
        assert events[-1]["event"]["transfer"]["timestamp"] == timestamps[-2]
        assert {row["id"]: row["idempotency_key"] for row in accepted} == {
            row["id"]: f"{namespace}/{row['event']['timestamp']}" for row in observed
        }
        wait_for("final checkpoint", lambda: checkpoint(cache, recipe) == int(timestamps[-1]), connect)
    print(f"{transport} {recipe} verified event identities and routing")
    return [row["event"] for row in events]


def shared_batches(transport, proxy):
    # Use independent records. Ordered CDC sources must keep a single writer.
    config = Path(f"shared-{transport}.yaml")
    config.write_text(f"""
http:
  enabled: false
input:
  generate:
    interval: ""
    count: 8
    mapping: 'root.event_id = count("shared").string()'
output:
  restate:
    transport: {transport}
    endpoint: {address(proxy)}
    service: Orders
    handler: ingest
    namespace: shared-{transport}
    idempotency_key: '${{! json("event_id") }}'
    ordering: unordered
    max_in_flight: 4
    concurrency_scope: output
    concurrency: 2
    grpc_streams: {2 if transport == "grpc" else 1}
""")
    start = log_position("received.jsonl")
    release = Path("release-held-commits")
    with process(
        f"shared-{transport}", "redpanda-connect-cgo", "run", "--disable-telemetry",
        "--rpc-plugins", str(ROOT / "plugin.yaml"), str(config),
    ) as connect:
        try:
            wait_for("two independent batches", lambda: len(rows("received.jsonl", start)) >= 2, connect)
            assert len(rows("received.jsonl", start)) == 2, "shared concurrency limit exceeded"
            release.touch()
            assert connect.wait(timeout=20) == 0
        finally:
            release.unlink(missing_ok=True)
    # Successful sends can precede handler execution.
    deadline = time.monotonic() + 10
    while len(observed := rows("received.jsonl", start)) < 8 and time.monotonic() < deadline:
        time.sleep(0.05)
    assert sorted(row["event"]["event_id"] for row in observed) == list("12345678")
    print(f"{transport} shared slots drained eight unordered batches")


def run():
    with ledger_cluster(partitions=4) as (addr, admin, ingress, proxies):
        seed(addr)
        cases = {
            "debit-account": ("Ledger", [LARGE, LARGE, "3", LARGE, "3", LARGE, LARGE]),
            "credit-account": ("CreditLedger", ["2"] * 7),
            "payment-lifecycle": ("Payment", ["1", LARGE, "3", LARGE, "3", "6", "6"]),
            "analytics": ("Analytics", [None] * 7),
        }
        reference = None
        for transport in ("http", "grpc"):
            shared_batches(transport, proxies[transport])
            for recipe, (service, keys) in cases.items():
                events = check_recipe(addr, admin, ingress, transport, recipe, service, keys)
                if reference is None:
                    reference = events
                assert events == reference, "CDC bodies differ between routes"


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    validate_processors()
    run()
