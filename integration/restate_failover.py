"""Lose a Restate partition leader while a real CDC acknowledgement is in flight."""

import json
import re
import signal
import subprocess
import tempfile
from contextlib import ExitStack, chdir
from pathlib import Path

from fixture import HOST, address, ports, post, process, rows, stop, wait_for
from ledger import (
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


def leader(port):
    # Restate 1.8.2 status prints a table even with --json. Require three
    # metadata members in the log nodeset and exactly one partition leader.
    try:
        status = subprocess.run(
            ["restatectl", "status", "--color", "never", "-s", address(port)],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        ).stdout
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return None
    members = re.findall(
        r"^\s*N\d+:\d+\s+node([012])\s+.*?\bMember\s+([01])\s+[01]\s+1\s+", status, re.MULTILINE
    )
    leaders = [i for i, owns in members if owns == "1"]
    if len(members) == 3 and len(leaders) == 1:
        return leaders[0]


def start_cluster(stack):
    allocated = ports(9)
    fabric, admin, ingress = allocated[:3], allocated[3:6], allocated[6:]
    config = Path("cluster.toml")
    config.write_text(
        "default-replication = 2\ndefault-num-partitions = 1\ndisable-telemetry = true\n"
        'rocksdb-total-memory-size = "512 MiB"\n[metadata-client]\n'
        f"addresses = {json.dumps([address(port) for port in fabric])}\n"
    )
    nodes = [
        stack.enter_context(
            process(
                f"node{i}",
                "restate-server",
                "-c",
                str(config),
                "--base-dir",
                f"data{i}",
                "--node-name",
                f"node{i}",
                "--auto-provision",
                str(i == 0).lower(),
                "--bind-ip",
                HOST,
                "--bind-port",
                str(fabric[i]),
                "--advertised-host",
                HOST,
                "--listen-mode",
                "tcp",
                RESTATE_INGRESS__BIND_ADDRESS=f"{HOST}:{ingress[i]}",
                RESTATE_ADMIN__BIND_ADDRESS=f"{HOST}:{admin[i]}",
            )
        )
        for i in range(3)
    ]
    wait_for("Restate cluster", lambda: leader(fabric[0]) is not None, nodes[0], timeout=60)
    service = stack.enter_context(process("service", "node", "service.cjs", str(ingress[0])))
    fixture = Path("fixture-ports.json")
    wait_for("test service", fixture.exists, service)
    proxies = json.loads(fixture.read_text())
    api = address(admin[0])
    post(api + "/deployments", {"uri": address(proxies["service"])}, timeout=20)
    return nodes, fabric, admin, ingress, proxies


def scenario(transport):
    namespace = "tb-replicated-" + transport
    cache = Path("progress")
    cache.mkdir()
    with ExitStack() as stack:
        nodes, fabric, admins, ingresses, proxies = start_cluster(stack)
        tb_port = ports(1)[0]
        addr = f"{HOST}:{tb_port}"
        tb = stack.enter_context(start_replica("ledger", format_replica(0, 1), addr))
        wait_for("TigerBeetle", lambda: listening(tb_port), tb)
        create(addr, "accounts", [f"id={i} ledger=1 code=1" for i in (LARGE_ID, 2)])
        change = f"debit_account_id={LARGE_ID} credit_account_id=2 ledger=1 code=1 amount=1"
        [ts] = create(addr, "transfers", [f"id=1 {change}"])
        expected = {ts: ("1", LARGE_ID, "single_phase")}
        with pipeline("blocked", addr, namespace, transport, address(proxies[transport]), cache) as connect:
            wait_for("withheld acceptance", lambda: rows(f"held-{transport}.jsonl"), connect)
            before = reconcile(address(admins[0]), address(ingresses[0]), namespace, 0, expected)
            # Placement can change while the test service is registering.
            # Pick the actual leader immediately before stopping it.
            index = int(wait_for("current Restate leader", lambda: leader(fabric[0]), connect, timeout=10))
            assert checkpoint(cache) == 0
            stop(nodes[index], signal.SIGKILL)
            stop(connect, signal.SIGKILL)
        assert checkpoint(cache) == 0
        [last] = create(addr, "transfers", [f"id=2 {change}"])
        expected[last] = ("2", LARGE_ID, "single_phase")
        survivor = (index + 1) % 3
        admin, ingress = address(admins[survivor]), address(ingresses[survivor])
        with pipeline("restart", addr, namespace, transport, ingress, cache) as connect:
            wait_for("new leader and accepted replay", lambda: checkpoint(cache) == int(last), connect, 90)
            observed = reconcile(admin, ingress, namespace, 0, expected)
            assert observed[ts] == before[ts]
        print(f"{transport} recovered after loss of Restate leader node{index}, both events verified")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    service = Path("service.cjs").resolve()
    for mode in ("http", "grpc"):
        with tempfile.TemporaryDirectory(dir=".") as directory, chdir(directory):
            Path("service.cjs").symlink_to(service)
            try:
                scenario(mode)
            except Exception:
                for path in sorted(Path.cwd().glob("*.log")):
                    print(path.name, path.read_text()[-650:])
                raise
