"""Kill a real TigerBeetle primary while Connect is delivering its CDC feed."""

import json
import re
import signal
import tempfile
from contextlib import ExitStack, chdir
from pathlib import Path

from fixture import HOST, address, cluster, ports, rows, stop, wait_for
from ledger import (
    EXAMPLE,
    LARGE_ID,
    checkpoint,
    create,
    format_replica,
    interrupted,
    listening,
    pipeline,
    reconcile,
    start_replica,
)

NORMAL_VIEW = re.compile(r"transition_to_normal_from_\w+_status: view=(?:\d+\.\.)?(\d+) (primary|backup)")


def normal_views(label):
    return NORMAL_VIEW.findall(Path(f"{label}.log").read_text())


def primary(labels):
    # Replica logs name the active primary and its view when the election finishes.
    return max(
        (int(view), index)
        for index, label in enumerate(labels)
        for view, role in normal_views(label)
        if role == "primary"
    )


def run(transport):
    count = 3
    replica_ports = ports(count)
    addr = ",".join(f"{HOST}:{port}" for port in replica_ports)
    labels = [f"tigerbeetle-{index}" for index in range(count)]
    databases = [format_replica(index, count) for index in range(count)]
    config = Path("replica-failover.yaml")
    config.write_text(
        EXAMPLE.read_text()
        .replace('["${TIGERBEETLE_ADDRESS}"]', json.dumps(addr.split(",")))
        .replace("      restate:\n", "      restate:\n        timeout: 45s\n", 1)
    )
    namespace = f"tb-replica-failover-{transport}"
    cache = Path(namespace)
    cache.mkdir()
    release = Path("release-held-commits")
    release.touch()
    expected = {}

    def transfer(id_):
        [timestamp] = create(
            addr,
            "transfers",
            [f"id={id_} debit_account_id={LARGE_ID} credit_account_id=2 ledger=1 code=1 amount=1"],
        )
        expected[timestamp] = (str(id_), LARGE_ID, "single_phase")
        return int(timestamp)

    with ExitStack() as stack:
        replicas = [
            stack.enter_context(start_replica(label, db, addr))
            for label, db in zip(labels, databases, strict=True)
        ]
        for port, replica in zip(replica_ports, replicas, strict=True):
            wait_for("TigerBeetle replica", lambda port=port: listening(port), replica)
        admin, ingress, proxies = stack.enter_context(cluster())
        create(addr, "accounts", [f"id={i} ledger=1 code=1" for i in (LARGE_ID, 2)])

        with pipeline(
            namespace, addr, namespace, transport, address(proxies[transport]), cache, config, batch=1
        ) as connect:
            first = transfer(1)
            wait_for("baseline checkpoint", lambda: checkpoint(cache) == first, connect)

            release.unlink()
            held = transfer(2)
            wait_for("a withheld acknowledgement", lambda: rows(f"held-{transport}.jsonl"), connect)
            accepted = reconcile(admin, ingress, namespace, 0, expected)
            assert checkpoint(cache) == first < held

            old_view, old_primary = primary(labels)
            stop(replicas[old_primary], signal.SIGKILL)
            third = transfer(3)
            new_view, new_primary = primary(labels)
            assert new_view > old_view and new_primary != old_primary
            assert checkpoint(cache) == first, "checkpoint advanced through a withheld acknowledgement"

            release.touch()
            wait_for("checkpoint after primary loss", lambda: checkpoint(cache) == third, connect)

            # Restart the failed process using its existing data file. Remove the
            # other backup so the recovered replica must form the next quorum.
            restarted_label = f"{labels[old_primary]}-rejoined"
            restarted = stack.enter_context(
                start_replica(restarted_label, databases[old_primary], addr)
            )
            wait_for(
                "old primary to join the new view",
                lambda: (str(new_view), "backup") in normal_views(restarted_label),
                restarted,
            )
            [backup] = set(range(count)) - {old_primary, new_primary}
            stop(replicas[backup], signal.SIGKILL)
            last = transfer(4)
            wait_for("checkpoint after rejoin", lambda: checkpoint(cache) == last, connect)
            observed = reconcile(admin, ingress, namespace, 0, expected)
            assert all(observed[stamp] == id_ for stamp, id_ in accepted.items())
    print(
        f"TigerBeetle {transport}: primary {old_primary} in view {old_view} "
        f"changed to {new_primary} in view {new_view}; "
        f"{len(expected)} ordered events through failover and replica rejoin, checkpoint {last}"
    )


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    service = Path("service.cjs").resolve()
    for transport in ("http", "grpc"):
        with tempfile.TemporaryDirectory(dir=".") as tmp, chdir(tmp):
            Path("service.cjs").symlink_to(service)
            run(transport)
