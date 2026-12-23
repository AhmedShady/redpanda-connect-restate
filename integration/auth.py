"""Exercise HTTPS with a private test CA, client certificates and a bearer token."""

import json
import os
import secrets
import signal
import subprocess
from contextlib import contextmanager
from pathlib import Path

from fixture import HOST, log_position, process, stop, wait_for
from ledger import (
    EXAMPLE,
    LARGE_ID,
    checkpoint,
    create,
    interrupted,
    ledger_cluster,
    pipeline,
    reconcile,
)


def openssl(directory, *args):
    subprocess.run(
        ["openssl", *args],
        cwd=directory,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        check=True,
        timeout=15,
    )


def certificate_authority(directory, name):
    openssl(
        directory,
        "req",
        "-new",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        f"/CN=Restate integration {name}",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign",
        "-keyout",
        f"{name}.key",
        "-out",
        f"{name}.pem",
    )


def issue_certificate(directory, name, extensions):
    openssl(
        directory,
        "req",
        "-new",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        f"/CN={name}",
        "-keyout",
        f"{name}.key",
        "-out",
        f"{name}.csr",
    )
    (directory / f"{name}.ext").write_text(extensions)
    openssl(
        directory,
        "x509",
        "-req",
        "-in",
        f"{name}.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        f"{name}.ext",
        "-out",
        f"{name}.pem",
    )


def write_token(path):
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(secrets.token_hex(32) + "\n")


@contextmanager
def authenticated_edge(ingress):
    directory = Path("edge-credentials").resolve()
    directory.mkdir(mode=0o700)
    certificate_authority(directory, "ca")
    issue_certificate(directory, "server", f"extendedKeyUsage=serverAuth\nsubjectAltName=IP:{HOST}\n")
    issue_certificate(directory, "client", "extendedKeyUsage=clientAuth\n")
    write_token(directory / "token")
    settings = {
        "tls_ca_file": directory / "ca.pem",
        "tls_cert_file": directory / "client.pem",
        "tls_key_file": directory / "client.key",
        "token_file": directory / "token",
    }
    script = Path(__file__).with_name("secure-edge.cjs").resolve()
    port = Path("secure-port")
    try:
        with process("secure-edge", "node", str(script), ingress, str(directory)) as edge:
            wait_for("authenticated edge", port.exists, edge)
            yield f"https://{HOST}:{port.read_text()}", settings
    finally:
        tokens = [path.read_bytes().strip() for path in directory.glob("*token")]
        for log in Path.cwd().glob("*.log"):
            with log.open("rb") as output:
                assert all(token not in line for line in output for token in tokens), (
                    f"Bearer credential appeared in {log.name}"
                )


def authenticated_config(config, settings):
    fields = "".join(
        f"        {name}: {json.dumps(value, default=str)}\n" for name, value in settings.items()
    )
    return config.replace("      restate:\n", "      restate:\n" + fields, 1)


def rejected(addr, admin, ingress, endpoint, transport, settings, case, error):
    namespace = f"auth-{transport}-{case}"
    cache = Path(namespace)
    cache.mkdir()
    config = cache / "test.yaml"
    config.write_text(
        authenticated_config(
            EXAMPLE.read_text(),
            settings | {"timeout": "2s", "max_retries": 0},
        )
    )
    start = log_position("ledger.jsonl")
    with pipeline(namespace, addr, namespace, transport, endpoint, cache, config) as connect:
        wait_for(
            f"{case} rejection ({transport})", lambda: error in Path(f"{namespace}.log").read_text(), connect
        )
        assert checkpoint(cache) == 0
        stop(connect, signal.SIGKILL)
    reconcile(admin, ingress, namespace, start, {})


def run():
    with ledger_cluster() as (addr, admin, ingress, _), authenticated_edge(ingress) as (endpoint, settings):
        create(addr, "accounts", [f"id={i} ledger=1 code=1" for i in (LARGE_ID, 2)])
        [timestamp] = create(
            addr,
            "transfers",
            [f"id=1 debit_account_id={LARGE_ID} credit_account_id=2 ledger=1 code=1 amount=1"],
        )
        expected = {timestamp: ("1", LARGE_ID, "single_phase")}
        Path("ledger.jsonl").touch()
        directory = settings["token_file"].parent
        wrong_token = directory / "wrong-token"
        write_token(wrong_token)
        certificate_authority(directory, "other-ca")
        for transport in ("http", "grpc"):
            tls_error = "failed TLS verification" if transport == "http" else "TLS verification failed"
            unauthorized = "HTTP ingress returned status 401" if transport == "http" else "(Unauthenticated)"
            missing_client = "failed to send HTTP request" if transport == "http" else "(Unavailable)"
            cases = (
                ("wrong-ca", endpoint, settings | {"tls_ca_file": directory / "other-ca.pem"}, tls_error),
                ("wrong-host", endpoint.replace(HOST, "localhost"), settings, tls_error),
                (
                    "missing-client",
                    endpoint,
                    {k: settings[k] for k in ("tls_ca_file", "token_file")},
                    missing_client,
                ),
                ("wrong-token", endpoint, settings | {"token_file": wrong_token}, unauthorized),
            )
            for case, origin, config, error in cases:
                rejected(addr, admin, ingress, origin, transport, config, case, error)

            namespace = f"auth-{transport}"
            cache = Path(namespace)
            cache.mkdir()
            config = cache / "test.yaml"
            config.write_text(authenticated_config(EXAMPLE.read_text(), settings))
            start = log_position("ledger.jsonl")
            env = os.environ | {
                "CHECKPOINT_DIR": str(cache.resolve()),
                "TIGERBEETLE_CLUSTER_ID": "0",
                "TIGERBEETLE_ADDRESS": addr,
                "FEED_NAMESPACE": namespace,
                "RESTATE_TRANSPORT": transport,
                "RESTATE_ENDPOINT": endpoint,
            }
            for command in ("lint", "check"):
                subprocess.run(["restate-connect", command, str(config)], env=env, check=True, timeout=15)
            reconcile(admin, ingress, namespace, start, {})
            with pipeline(namespace, addr, namespace, transport, endpoint, cache, config) as connect:
                wait_for(
                    "authenticated checkpoint",
                    lambda cache=cache: checkpoint(cache) == int(timestamp),
                    connect,
                )
                reconcile(admin, ingress, namespace, start, expected)
            print(f"{transport}: verified the CA, server identity, client certificate and bearer token")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    run()
