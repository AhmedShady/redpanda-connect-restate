"""Exercise the public recipes against a disposable two-partition Kafka broker."""

import json
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fixture import (
    HOST,
    address,
    cluster,
    dump_logs,
    log_position,
    ports,
    post,
    process,
    rows,
    wait_for,
)

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "apache/kafka-native:4.1.1@sha256:b8faca36f5385f90e46861ea0b2f532ebed86e9b2868b717c75a67f6fda0c7ce"
TOPIC = "updates"


@contextmanager
def kafka():
    broker = f"{HOST}:{ports(1)[0]}"
    cid = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "-d",
            "-p",
            f"{broker}:9092",
            "-e",
            f"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{broker}",
            "-e",
            "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
            "-e",
            "KAFKA_NODE_ID=1",
            "-e",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "-e",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "-e",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "-e",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            IMAGE,
        ],
        text=True,
        timeout=180,
    ).strip()
    try:
        admin = AdminClient({"bootstrap.servers": broker, "log_level": 0})
        admin.create_topics([NewTopic(TOPIC, num_partitions=2, replication_factor=1)], request_timeout=30)[
            TOPIC
        ].result()
        yield broker
    finally:
        subprocess.run(["docker", "rm", "-f", cid], check=False, timeout=20, stdout=subprocess.DEVNULL)


def seed(broker, start=0, count=16):
    producer = Producer({"bootstrap.servers": broker, "enable.idempotence": True})
    expected = []
    errors = []

    def delivered(err, _msg):
        if err:
            errors.append(err)

    for i in range(start, start + count):
        event = {"event_id": f"event-{i}", "customer_id": f"customer-{i % 4}", "version": i}
        producer.produce(TOPIC, json.dumps(event), partition=i % 2, on_delivery=delivered)
        expected.append(event)
    assert producer.flush(15) == 0 and not errors, errors
    return expected


def run_recipe(broker, admin, ingress, proxies, mode, transport, expected):
    label = f"{mode}-{transport}"
    log = "order-updates.jsonl" if mode == "customer-ordered" else "received.jsonl"
    start = log_position(log)
    release = Path("release-held-commits")
    release_retry = Path("release-kafka-retry")
    retry_fixture = Path(f"kafka-retry-{transport}")
    held = f"held-{transport}.jsonl"
    first = log_position(held)
    if mode == "partition-ordered":
        release.unlink(missing_ok=True)
        release_retry.unlink(missing_ok=True)
        retry_fixture.touch()
        ingress = address(proxies[transport])
    group = Consumer({"bootstrap.servers": broker, "group.id": label, "enable.auto.commit": False})

    def offsets():
        return [p.offset for p in group.committed([TopicPartition(TOPIC, p) for p in (0, 1)], timeout=5)]

    def completions():
        result = post(
            admin + "/query",
            {
                "query": "select id, idempotency_key, completion_result from sys_invocation "
                f"where idempotency_key like '{label}/%'"
            },
        )["rows"]
        if len(result) == len(expected) and all(row.get("completion_result") == "success" for row in result):
            return {row["id"]: row["idempotency_key"] for row in result}

    try:
        with process(
            label,
            "redpanda-connect",
            "run",
            "--disable-telemetry",
            "--rpc-plugins",
            str(ROOT / "plugin.yaml"),
            str(ROOT / "examples/kafka" / f"{mode}.yaml"),
            KAFKA_BROKER=broker,
            KAFKA_TOPIC=TOPIC,
            KAFKA_CONSUMER_GROUP=label,
            RESTATE_TRANSPORT=transport,
            RESTATE_ENDPOINT=ingress,
            FEED_NAMESPACE=label,
        ) as connect:
            if mode == "partition-ordered":
                wait_for("withheld acceptance", lambda: rows(held, first), connect)
                [initial] = wait_for("first handler", lambda: rows(log, start), connect)
                assert initial["event"]["version"] in (0, 1), initial
                # Give each partition a later batch that could overtake the failed
                # batch during backoff. Subsequent consumer groups read it too.
                expected.extend(seed(broker, start=len(expected), count=2))
                assert all(n <= 0 for n in offsets()), "Kafka committed past an unacknowledged send"
                assert rows(log, start) == [initial], "later send overtook a held acceptance"
                release.touch()
                [failed] = wait_for("injected output failure", lambda: rows(f"kafka-failed-{transport}.jsonl"), connect)
                reason = "HTTP ingress returned status 400" if transport == "http" else "InvalidArgument"
                wait_for(
                    "Connect's output retry warning",
                    lambda: any(
                        "Failed to send message:" in line and reason in line
                        for line in Path(f"{label}.log").read_text().splitlines()
                    ),
                    connect,
                )
                [retried] = wait_for("held retry acceptance", lambda: rows(f"kafka-retried-{transport}.jsonl"), connect)
                assert retried == failed, (failed, retried)
                gap = failed["event"]["version"]
                partition = gap % 2
                assert failed["key"] == f"{label}/event-{gap}", failed
                attempts = rows(f"kafka-attempts-{transport}.jsonl")
                replayed = [row["event"]["version"] for row in attempts if row["event"]["version"] % 2 == partition]
                # An intervening batch for the other partition can evict the
                # cached prefix receipt. Restate deduplicates the prefix then.
                assert replayed in ([partition, gap, gap], [partition, gap, partition, gap]), attempts
                assert offsets()[partition] <= gap // 2, "Kafka committed past the held retry"
                release_retry.touch()
            ids = wait_for("handler completion", completions, connect, timeout=40)
            wait_for(
                "both partition commits", lambda: offsets() == [len(expected) // 2] * 2, connect, timeout=30
            )
            observed = rows(log, start)
            assert sorted((r["event"] for r in observed), key=lambda e: e["version"]) == expected
            assert all(ids[row["id"]] == f"{label}/{row['event']['event_id']}" for row in observed)
            if mode == "partition-ordered":
                attempts = rows(f"kafka-attempts-{transport}.jsonl")
                for p in (0, 1):
                    versions = [e["version"] for e in expected if e["version"] % 2 == p]
                    if p == partition:
                        versions = replayed + versions[2:]
                    assert [row for row in attempts if row["event"]["version"] % 2 == p] == [
                        {"key": f"{label}/{expected[v]['event_id']}", "event": expected[v]} for v in versions
                    ], attempts
            if mode == "customer-ordered":
                for key in {e["customer_id"] for e in expected}:
                    assert [row["event"] for row in observed if row["key"] == key] == [
                        event for event in expected if event["customer_id"] == key
                    ]
    finally:
        if mode == "partition-ordered":
            retry_fixture.unlink()
        group.close()
    print(f"Kafka {label} verified both partition offsets and all {len(expected)} events")


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


def run():
    with kafka() as addr, cluster() as (api, endpoint, fixture):
        events = seed(addr)
        for recipe in ("customer-ordered", "partition-ordered"):
            for protocol in ("http", "grpc"):
                run_recipe(addr, api, endpoint, fixture, recipe, protocol, events)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run()
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception:
        dump_logs()
        raise
