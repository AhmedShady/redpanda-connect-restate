"""Exercise the stock Connect process, Go output, Moto SQS, and Restate on loopback."""

import json
import logging
import signal
import sys
import time
from contextlib import ExitStack
from pathlib import Path

import boto3
from botocore.config import Config
from fixture import (
    HOST,
    address,
    cluster,
    dump_logs,
    log_position,
    post,
    process,
    rows,
    stop,
    wait_for,
)
from moto.server import ThreadedMotoServer

REPO = Path(__file__).resolve().parents[1]


def pipeline(label, recipe, queue, queue_endpoint, transport, endpoint, namespace):
    return process(
        label,
        "redpanda-connect",
        "run",
        "--disable-telemetry",
        "--rpc-plugins",
        str(REPO / "plugin.yaml"),
        str(REPO / "examples" / "sqs" / recipe),
        QUEUE_URL=queue,
        AWS_REGION="us-east-1",
        AWS_ACCESS_KEY_ID="test",
        AWS_SECRET_ACCESS_KEY="test",
        AWS_SESSION_TOKEN="",
        SQS_ENDPOINT=queue_endpoint,
        SQS_WAIT_TIME_SECONDS="1",
        SQS_MESSAGE_TIMEOUT="3s",
        RESTATE_TRANSPORT=transport,
        RESTATE_ENDPOINT=endpoint,
        FEED_NAMESPACE=namespace,
    )


def counts(sqs, queue):
    attributes = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
    return tuple(
        int(attributes["ApproximateNumberOfMessages" + suffix]) for suffix in ("", "NotVisible")
    )


def invocations(admin):
    query = "select id, idempotency_key, completion_result from sys_invocation where target = 'Orders/ingest'"
    return {
        row["id"]: {"completion_result": None} | row
        for row in post(admin + "/query", {"query": query})["rows"]
    }


def standard(sqs, queue_endpoint, admin, ingress, fixture, before, after):
    queue = sqs.create_queue(QueueName=f"orders-{before}", Attributes={"VisibilityTimeout": "3"})[
        "QueueUrl"
    ]
    order = f"order-{before}"
    original = {"order_id": order, "event_id": f"{order}-1", "version": 1, "hold": True}
    update = {"order_id": order, "event_id": f"{order}-2", "version": 2, "fail": True}
    expected_keys = {
        event["event_id"]: "orders-v1/" + event["event_id"] for event in (original, update)
    }
    existing = invocations(admin)

    def enqueue(event):
        return sqs.send_message(QueueUrl=queue, MessageBody=json.dumps(event))["MessageId"]

    def new_invocations():
        return {id_: row for id_, row in invocations(admin).items() if id_ not in existing}

    def observed():
        return [row for row in rows("received.jsonl") if row["event"]["order_id"] == order]

    def held_acceptance():
        assert sum(counts(sqs, queue)) == 1, (
            "SQS deleted the record before Connect received acceptance"
        )
        held = rows(f"held-{before}.jsonl")
        handled = observed()
        if not held or not handled:
            return None
        call = held[0]
        [row] = handled
        assert row["event"] == original
        assert row["gate"]
        if before == "http":
            assert call["status"] == 202 and call["body"]["status"] == "Accepted", call
            assert call["body"]["invocationId"] == row["id"], (call, row)
        else:
            assert int(call["offset"]) >= 0, call
        return row

    first = enqueue(original)
    with pipeline(
        f"{before}-crash",
        "standard.yaml",
        queue,
        queue_endpoint,
        before,
        address(fixture[before]),
        "orders-v1",
    ) as connect:
        accepted = wait_for(f"held {before} acceptance", held_acceptance, connect)
        invocation_id = accepted["id"]
        assert new_invocations() == {
            invocation_id: {
                "id": invocation_id,
                "idempotency_key": expected_keys[original["event_id"]],
                "completion_result": None,
            },
        }
        # Allow a premature acknowledgement time to reach the emulator before killing Connect.
        time.sleep(0.25)
        assert counts(sqs, queue) == (0, 1), "SQS should still own the unacknowledged delivery"
        assert connect.poll() is None
        stop(connect, signal.SIGKILL)
    assert sum(counts(sqs, queue)) == 1, "SQS lost the pending record when Connect was killed"

    with pipeline(
        f"{before}-replay",
        "standard.yaml",
        queue,
        queue_endpoint,
        after,
        ingress,
        "orders-v1",
    ) as connect:
        wait_for(
            f"{after} to drain the original SQS delivery",
            lambda: counts(sqs, queue) == (0, 0),
            connect,
        )
        assert set(new_invocations()) == {invocation_id}
        assert new_invocations()[invocation_id]["completion_result"] is None, (
            "handler completed before release"
        )
        assert observed() == [accepted]

        duplicate = enqueue(original)
        assert duplicate != first, "republication must have a distinct SQS message ID"
        update_id = enqueue(update)
        assert len({first, duplicate, update_id}) == 3
        wait_for(
            "duplicate and update to drain from SQS",
            lambda: counts(sqs, queue) == (0, 0),
            connect,
        )
        post(ingress + "/Orders/release", accepted["gate"])

        def completed():
            current = new_invocations()
            return (
                current
                if len(current) == 2 and all(r["completion_result"] for r in current.values())
                else None
            )

        current = wait_for("original success and update failure", completed, connect)
        [distinct_id] = current.keys() - {invocation_id}
        assert current[invocation_id]["completion_result"] == "success", current
        assert current[distinct_id]["idempotency_key"] == expected_keys[update["event_id"]], current
        assert current[distinct_id]["completion_result"] == "failure", current
        assert observed() == [accepted, {"id": distinct_id, "event": update}]
    print(
        f"{before} → {after}: replayed the unacknowledged delivery, deduplicated the new SQS publication, "
        "and drained a distinct update with an observable handler failure."
    )


def fifo(sqs, queue_endpoint, fixture):
    queue = sqs.create_queue(QueueName="orders.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
    order = "order-fifo"
    events = [
        {"order_id": order, "event_id": f"{order}-{version}", "version": version}
        for version in (1, 2)
    ]
    for event in events:
        sqs.send_message(
            QueueUrl=queue,
            MessageBody=json.dumps(event),
            MessageGroupId=order,
            MessageDeduplicationId=event["event_id"],
        )

    held_start = log_position("held-http.jsonl")

    def held_acceptance():
        held = rows("held-http.jsonl", held_start)
        observed = rows("order-updates.jsonl")
        if not held or not observed:
            return None
        [call], [row] = held, observed
        assert call["status"] == 202 and call["body"]["invocationId"] == row["id"], (
            call,
            row,
        )
        assert row["key"] == order and row["event"] == events[0], row
        return row

    def observed_updates():
        updates = rows("order-updates.jsonl")
        return updates if len(updates) >= len(events) else None

    with pipeline(
        "fifo",
        "fifo.yaml",
        queue,
        queue_endpoint,
        "http",
        address(fixture["http"]),
        "orders-fifo-v1",
    ) as connect:
        first = wait_for("held acceptance for the first FIFO delivery", held_acceptance, connect)
        time.sleep(0.25)
        assert counts(sqs, queue) == (1, 1), "FIFO should still hold both messages"
        assert rows("order-updates.jsonl") == [first]

        Path("release-held-commits").touch()
        wait_for(
            "both FIFO deliveries to drain",
            lambda: counts(sqs, queue) == (0, 0),
            connect,
        )
        observed = wait_for("two FIFO handler invocations", observed_updates, connect)
        assert [row["key"] for row in observed] == [order, order], observed
        assert [row["event"] for row in observed] == events, observed
        assert observed[0]["id"] != observed[1]["id"], observed
    print(
        "FIFO: held the first delivery until acceptance and submitted both updates to the same object in order."
    )


def run():
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    with ExitStack() as stack:
        admin, ingress, fixture = stack.enter_context(cluster())
        moto = ThreadedMotoServer(ip_address=HOST, port=0, verbose=False)
        moto.start()
        stack.callback(moto.stop)
        endpoint = address(moto.get_host_and_port()[1])
        sqs = boto3.client(
            "sqs",
            region_name="us-east-1",
            endpoint_url=endpoint,
            aws_access_key_id="test",
            aws_secret_access_key="test",
            config=Config(connect_timeout=2, read_timeout=2, retries={"max_attempts": 0}),
        )
        stack.callback(sqs.close)
        for before, after in (("http", "grpc"), ("grpc", "http")):
            standard(sqs, endpoint, admin, ingress, fixture, before, after)
        fifo(sqs, endpoint, fixture)


def interrupted(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run()
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception:
        dump_logs()
        raise
