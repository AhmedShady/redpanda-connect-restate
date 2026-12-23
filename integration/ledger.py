"""Run the shipping TigerBeetle CDC pipeline against disposable local processes."""

import json
import signal
import socket
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from fixture import (
    HOST,
    HTTP,
    address,
    cluster,
    log_position,
    ports,
    post,
    process,
    rows,
    stop,
    wait_for,
)

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples/tigerbeetle/debit-account.yaml"
LARGE_ID = "9007199254740993"


def listening(port):
    with socket.socket() as sock:
        return sock.connect_ex((HOST, port)) == 0


def create(addr, entity, fields):
    result = subprocess.run(
        [
            "tigerbeetle",
            "repl",
            "--cluster=0",
            f"--addresses={addr}",
            f"--command=create_{entity} " + ", ".join(fields) + ";",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    # The REPL prints a sequence of JSON objects, one per submitted record.
    decoder = json.JSONDecoder()
    text = result.stdout.strip()
    stamps = []
    while text:
        record, end = decoder.raw_decode(text)
        assert record["status"].endswith(".created"), record
        stamps.append(record["timestamp"])
        text = text[end:].lstrip()
    assert len(stamps) == len(fields), result.stderr
    return stamps


def pipeline(
    label,
    addr,
    namespace,
    transport,
    endpoint,
    cache,
    config=EXAMPLE,
    *,
    batch=128,
    concurrency=1,
    streams=1,
    route=EXAMPLE.stem,
):
    (cache / route).mkdir(exist_ok=True)
    return process(
        label,
        "redpanda-connect-cgo",
        "run",
        "--disable-telemetry",
        "--rpc-plugins",
        str(ROOT / "plugin.yaml"),
        str(config),
        CHECKPOINT_DIR=str(cache.resolve()),
        TIGERBEETLE_CLUSTER_ID="0",
        TIGERBEETLE_ADDRESS=addr,
        FEED_NAMESPACE=namespace,
        RESTATE_TRANSPORT=transport,
        RESTATE_ENDPOINT=endpoint,
        TIGERBEETLE_BATCH_SIZE=str(batch),
        RESTATE_CONCURRENCY=str(concurrency),
        RESTATE_GRPC_STREAMS=str(streams if transport == "grpc" else 1),
    )


def checkpoint(directory, route=EXAMPLE.stem):
    path = directory / route / "timestamp_last_0"
    return int.from_bytes(path.read_bytes(), "little") if path.exists() else 0


def drain_accounts(ingress, keys):
    def barrier(key):
        post(f"{ingress}/Ledger/{key}/barrier", {}, timeout=300)

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(barrier, keys))


def check_observations(ingress, start, expected):
    per_account = {}
    for ts, (_, key, _) in expected.items():
        per_account.setdefault(key, []).append(ts)
    drain_accounts(ingress, per_account)

    observed = {}
    seen = {}
    with Path("ledger.jsonl").open("rb") as log:
        log.seek(start)
        for line in log:
            row = json.loads(line)
            event = row["event"]
            ts = event["timestamp"]
            assert ts not in seen, f"duplicate handler observation for {ts}"
            transfer_id, key, kind = expected[ts]
            assert row["key"] == key == event["debit_account"]["id"]
            assert event["transfer"]["id"] == transfer_id
            assert event["type"] == kind
            if kind == "two_phase_expired":
                assert expected[event["transfer"]["timestamp"]] == (transfer_id, key, "two_phase_pending")
            seen[ts] = row["id"]
            observed.setdefault(key, []).append(ts)
    assert len(seen) == len(expected), (len(seen), len(expected))
    assert observed == per_account, "out-of-order events"
    assert len(set(seen.values())) == len(expected), "reused invocation ID"
    return seen


def reconcile(admin, ingress, namespace, start, expected):
    seen = check_observations(ingress, start, expected)
    results = post(
        admin + "/query",
        {
            "query": "select id, idempotency_key, completion_result from sys_invocation "
            f"where idempotency_key like '{namespace}/%'"
        },
        timeout=180,
    )["rows"]
    assert len(results) == len(expected), (len(results), len(expected))
    remaining = set(seen)
    for row in results:
        ts = row["idempotency_key"].removeprefix(namespace + "/")
        remaining.remove(ts)
        assert row["id"] == seen[ts]
        assert row["completion_result"] == "success"
    assert not remaining
    return seen


def scenario(addr, admin, ingress, proxies, first, second, expected, pending):
    namespace = "tb-dev-0-" + first
    cache = Path(namespace)
    cache.mkdir()
    start = log_position("ledger.jsonl")
    with pipeline("lost-" + first, addr, namespace, first, address(proxies[first]), cache) as connect:
        [held] = wait_for("withheld commit", lambda: rows(f"held-{first}.jsonl"), connect)
        first_id = next(iter(expected))
        [invocation] = post(
            admin + "/query",
            {"query": f"select id from sys_invocation where idempotency_key = '{namespace}/{first_id}'"},
        )["rows"]
        if first == "http":
            assert held["body"]["invocationId"] == invocation["id"]
        else:
            assert held["offset"] == "0"
        assert not checkpoint(cache), "unacknowledged batch advanced the checkpoint"
        stop(connect, signal.SIGKILL)
    with pipeline("recover-" + second, addr, namespace, second, ingress, cache) as connect:
        # Expiration is generated by the ledger, so it has no create_transfers receipt.
        wait_for("expiration checkpoint", lambda: checkpoint(cache) > int(pending), connect)
        expired = str(checkpoint(cache))
        events = expected | {expired: ("7", "1", "two_phase_expired")}
        observed = reconcile(admin, ingress, namespace, start, events)
        assert observed[first_id] == invocation["id"]
    print(f"TigerBeetle {first} → {second}: {len(events)} unique events, checkpoint {expired}")
    return expired


def scrape(port):
    with HTTP.open(address(port) + "/metrics", timeout=3) as response:
        samples = response.read().decode().splitlines()
    return dict(line.split()[:2] for line in samples if line.startswith("restate_ingest_"))


def rejected_record(addr, admin, ingress, expected):
    namespace = "tb-dev-0-repair"
    cache = Path(namespace)
    cache.mkdir()
    start = log_position("ledger.jsonl")
    bad = Path("mismatched-timestamp.yaml")
    metrics = ports(1)[0]
    bad.write_text(
        EXAMPLE.read_text()
        .replace("      restate:\n", f'      restate:\n        metrics_address: "{HOST}:{metrics}"\n', 1)
        .replace(
            "  processors:\n",
            """  processors:
    - mapping: |
        meta timestamp = if this.transfer.id == "4" { "1" } else { @timestamp }
        meta restate_event_id = "poisoned"
        meta restate_key = this.debit_account.id
""",
            1,
        )
    )
    with pipeline("reject", addr, namespace, "grpc", ingress, cache, bad, batch=2) as connect:
        wait_for(
            "repeated rejection",
            lambda: (
                sum(
                    "level=error" in line and "idempotency_key must resolve" in line
                    for line in Path("reject.log").read_text().splitlines()
                )
                >= 2
            ),
            connect,
        )
        assert "matching TigerBeetle event and metadata timestamps" in Path("reject.log").read_text()
        assert checkpoint(cache) == int(list(expected)[1]), "advanced past a rejected batch"
        counters = scrape(metrics)
        assert float(counters['restate_ingest_replay_skips_total{transport="grpc"}']) >= 1
        assert float(counters['restate_ingest_durable_accepts_total{transport="grpc"}']) == 3
        for key in (LARGE_ID, "1"):
            post(f"{ingress}/Ledger/{key}/barrier", {})
        assert sorted(row["event"]["transfer"]["id"] for row in rows("ledger.jsonl", start)) == [
            "1",
            "2",
            "3",
        ]
        stop(connect, signal.SIGKILL)
    with pipeline("repair", addr, namespace, "grpc", ingress, cache) as connect:
        last = int(next(reversed(expected)))
        wait_for("checkpoint after repair", lambda: checkpoint(cache) == last, connect)
        reconcile(admin, ingress, namespace, start, expected)
    print("TigerBeetle rejected a mismatched timestamp, retained the batch and recovered after repair.")


def concurrent_recovery(addr, admin, ingress, proxies, first, second, expected, mode="credit"):
    namespace = f"tb-dev-0-concurrent-{first}-{mode}"
    cache = Path(namespace)
    cache.mkdir()
    start = log_position("ledger.jsonl")

    def run_pipeline(label, transport, endpoint):
        config = EXAMPLE
        if transport == "grpc":
            config = cache / "pipeline.yaml"
            config.write_text(EXAMPLE.read_text().replace(
                "      restate:\n", f"      restate:\n        grpc_admission: {mode}\n", 1
            ))
        return pipeline(label, addr, namespace, transport, endpoint, cache, config, batch=4, concurrency=2, streams=2)

    previous = int(next(reversed(expected)))
    with run_pipeline("seed-" + first, first, ingress) as connect:
        wait_for("seed checkpoint", lambda: checkpoint(cache) == previous, connect)

    # Each account has two events in the blocked batch, followed by a second batch.
    accounts = (LARGE_ID, LARGE_ID, "1", "1", LARGE_ID, "1")
    first_id = max(int(transfer_id) for transfer_id, _, _ in expected.values()) + 1
    transfers = [(str(first_id + i), key) for i, key in enumerate(accounts)]
    timestamps = create(
        addr,
        "transfers",
        [
            f"id={id_} debit_account_id={key} credit_account_id=2 ledger=1 code=1 amount=1"
            for id_, key in transfers
        ],
    )
    appended = {ts: (id_, key, "single_phase") for ts, (id_, key) in zip(timestamps, transfers, strict=True)}
    before_crash = {ts: appended[ts] for ts in (timestamps[0], timestamps[2])}
    if first == "grpc":
        # Let one stream advance while the other waits for its first commit.
        Path("allow-one-grpc-commit").touch()
    held_log = f"held-{first}.jsonl"
    held_start = log_position(held_log)

    def both_accepted():
        held = rows(held_log, held_start)
        return len(held) >= 2

    with run_pipeline("concurrent-lost-" + first, first, address(proxies[first])) as connect:
        wait_for("withheld acceptance for both debit accounts", both_accepted, connect)
        assert checkpoint(cache) == previous, (
            "checkpoint advanced through a batch with withheld acknowledgments"
        )
        stop(connect, signal.SIGKILL)
    assert checkpoint(cache) == previous

    held = rows(held_log, held_start)
    if first == "grpc":
        assert sorted(int(row["offset"]) for row in held) == [0, 1]
        for key in (LARGE_ID, "1"):
            post(f"{ingress}/Ledger/{key}/barrier", {})
        observed_ids = {row["event"]["timestamp"] for row in rows("ledger.jsonl", start)}
        [extra] = observed_ids.intersection((timestamps[1], timestamps[3]))
        before_crash[extra] = appended[extra]
    accepted = reconcile(admin, ingress, namespace, start, expected | before_crash)
    if first == "http":
        assert sorted(row["body"]["invocationId"] for row in held) == sorted(
            accepted[ts] for ts in before_crash
        )

    expected = expected | appended
    last = int(timestamps[-1])
    with run_pipeline("concurrent-recover-" + second, second, ingress) as connect:
        wait_for("checkpoint after concurrent recovery", lambda: checkpoint(cache) == last, connect)
        observed = reconcile(admin, ingress, namespace, start, expected)
        for ts in before_crash:
            assert observed[ts] == accepted[ts]
    print(f"TigerBeetle concurrent {first} → {second} ({mode}): {len(appended)} new events, checkpoint {last}")
    return expected


def format_replica(index, count):
    database = f"0_{index}.tigerbeetle"
    subprocess.run(
        [
            "tigerbeetle",
            "format",
            "--cluster=0",
            f"--replica-count={count}",
            f"--replica={index}",
            "--development",
            database,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        timeout=30,
    )
    return database


def start_replica(label, database, addr):
    return process(
        label,
        "tigerbeetle",
        "start",
        f"--addresses={addr}",
        "--experimental",
        "--development",
        database,
    )


@contextmanager
def ledger_cluster(partitions=1):
    port = ports(1)[0]
    addr = f"{HOST}:{port}"
    database = format_replica(0, 1)
    with (
        start_replica("tigerbeetle", database, addr) as tb,
        cluster(partitions) as (admin, ingress, proxies),
    ):
        wait_for("TigerBeetle", lambda: listening(port), tb)
        yield addr, admin, ingress, proxies


def run():
    with ledger_cluster(partitions=4) as (addr, admin, ingress, proxies):
        create(addr, "accounts", [f"id={i} ledger=1 code=1" for i in (1, 2, LARGE_ID)])
        a, b, pending = create(
            addr,
            "transfers",
            [
                f"id=1 debit_account_id={LARGE_ID} credit_account_id=2 ledger=1 code=1 amount=1",
                "id=2 debit_account_id=1 credit_account_id=2 ledger=1 code=1 amount=2",
                "id=3 debit_account_id=1 credit_account_id=2 ledger=1 code=1 amount=3 flags=pending",
            ],
        )
        [posted] = create(addr, "transfers", ["id=4 pending_id=3 flags=post_pending_transfer amount=3"])
        [reserved] = create(
            addr,
            "transfers",
            ["id=5 debit_account_id=1 credit_account_id=2 ledger=1 code=1 amount=9 flags=pending"],
        )
        [voided] = create(addr, "transfers", ["id=6 pending_id=5 flags=void_pending_transfer"])
        [expiring] = create(
            addr,
            "transfers",
            ["id=7 debit_account_id=1 credit_account_id=2 ledger=1 code=1 amount=4 flags=pending timeout=1"],
        )
        expected = {
            a: ("1", LARGE_ID, "single_phase"),
            b: ("2", "1", "single_phase"),
            pending: ("3", "1", "two_phase_pending"),
            posted: ("4", "1", "two_phase_posted"),
            reserved: ("5", "1", "two_phase_pending"),
            voided: ("6", "1", "two_phase_voided"),
            expiring: ("7", "1", "two_phase_pending"),
        }
        assert int(a) > 2**53 and int(pending) - int(a) == 2
        expired = scenario(addr, admin, ingress, proxies, "http", "grpc", expected, expiring)
        other = scenario(addr, admin, ingress, proxies, "grpc", "http", expected, expiring)
        assert expired == other
        expected[expired] = ("7", "1", "two_phase_expired")
        rejected_record(addr, admin, ingress, expected)
        expected = concurrent_recovery(addr, admin, ingress, proxies, "http", "grpc", expected)
        for mode in ("credit", "buffered", "windowed"):
            expected = concurrent_recovery(addr, admin, ingress, proxies, "grpc", "http", expected, mode)


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run()
    except Exception:
        for log in sorted(Path.cwd().glob("*.log")):
            print(f"\n{log.name}\n{log.read_text()[-1500:]}", file=sys.stderr)
        raise
