"""Shared loopback Restate fixture and process helpers."""

import json
import os
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path
from urllib.error import URLError
from urllib.request import ProxyHandler, Request, build_opener

HOST = "127.0.0.1"
HTTP = build_opener(ProxyHandler({}))


def address(port):
    return f"http://{HOST}:{port}"


def post(url, data, timeout=5):
    request = Request(
        url,
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    with HTTP.open(request, timeout=timeout) as response:
        body = response.read()
        return json.loads(body) if body else None


def log_position(filename):
    path = Path(filename)
    return path.stat().st_size if path.exists() else 0


def dump_logs():
    for path in sorted(Path.cwd().glob("*.log")):
        with path.open("rb") as log:
            log.seek(max(0, path.stat().st_size - 3000))
            print(f"\n{path.name}\n{log.read(3000).decode(errors='replace')}", file=sys.stderr)


def rows(filename, start=0):
    path = Path(filename)
    if not path.exists():
        return []
    with path.open("rb") as log:
        log.seek(start)
        return [json.loads(line) for line in log]


def stop(proc, sig=signal.SIGTERM):
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, sig)
    with suppress(subprocess.TimeoutExpired):
        proc.wait(4)
    # Connect can exit before its plugin. Clean up the entire process group.
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait()


@contextmanager
def process(label, *command, **env):
    with Path(f"{label}.log").open("w") as log:
        proc = subprocess.Popen(
            command,
            env=os.environ | env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            yield proc
        finally:
            stop(proc)


def wait_for(description, condition, proc=None, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise AssertionError(f"{proc.args[0]} exited with {proc.returncode} while waiting for {description}")
        value = condition()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {description}")


def ports(count=3):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in sockets:
            listener.bind((HOST, 0))
        return [listener.getsockname()[1] for listener in sockets]


@contextmanager
def cluster(partitions=1):
    node_port, ingress_port, admin_port = ports()
    admin, ingress = address(admin_port), address(ingress_port)

    def server_ready():
        try:
            post(admin + "/query", {"query": "select count(*) from sys_invocation"})
            return True
        except URLError:
            return False

    with ExitStack() as stack:
        restate = stack.enter_context(
            process(
                "restate",
                "restate-server",
                "--bind-ip",
                HOST,
                "--advertised-host",
                HOST,
                "--bind-port",
                str(node_port),
                "--default-num-partitions",
                str(partitions),
                RESTATE_INGRESS__BIND_ADDRESS=f"{HOST}:{ingress_port}",
                RESTATE_ADMIN__BIND_ADDRESS=f"{HOST}:{admin_port}",
            )
        )
        node = stack.enter_context(process("service", "node", "service.cjs", str(ingress_port)))
        fixture = Path("fixture-ports.json")
        wait_for("Restate to answer queries", server_ready, restate)
        wait_for("the service and response proxies to listen", fixture.exists, node)
        fixture_ports = json.loads(fixture.read_text())
        post(admin + "/deployments", {"uri": address(fixture_ports["service"])})
        yield admin, ingress, fixture_ports
