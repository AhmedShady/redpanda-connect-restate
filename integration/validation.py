"""Exercise the shipping TigerBeetle processors at decimal boundaries."""

import json
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from ledger import EXAMPLE

UINT64_MAX = str(2**64 - 1)
UINT128_MAX = str(2**128 - 1)
DEBIT = str(2**128 - 2)
CREDIT = "9007199254740993"
TRANSFER = "9007199254740995"
PENDING = "9007199254740997"


def cases():
    def event(kind="single_phase", **overrides):
        return {
            "timestamp": UINT64_MAX,
            "source_timestamp": UINT64_MAX,
            "type": kind,
            "debit_account": {"id": DEBIT},
            "credit_account": {"id": CREDIT},
            "transfer": {"id": TRANSFER, "pending_id": PENDING},
        } | overrides

    for kind in (
        "single_phase",
        "two_phase_pending",
        "two_phase_posted",
        "two_phase_voided",
        "two_phase_expired",
    ):
        yield event(kind), True
    for value in ("0", "01", "+1", "1\n", str(2**64), 9007199254740993, None):
        yield event(timestamp=value, source_timestamp=value), False
    yield event(source_timestamp=str(2**64 - 2)), False
    yield event(timestamp="1", source_timestamp=1), False
    yield event("unknown"), False
    yield event(upstream_error=True), False
    for value in ("0", "01", UINT128_MAX, str(2**128), 9007199254740993, None):
        yield event(debit_account={"id": value}), False
        yield event(credit_account={"id": value}), False
        yield event("two_phase_voided", transfer={"id": value, "pending_id": PENDING}), False
        yield event("two_phase_posted", transfer={"id": TRANSFER, "pending_id": value}), False


def run():
    scenarios = list(cases())
    # Spacing makes a payload that has been parsed and re-encoded easy to detect.
    payloads = [json.dumps(event, separators=(", ", " : ")) for event, _ in scenarios]
    shared_validation = None
    with TemporaryDirectory() as directory:
        config = Path(directory) / "validation.yaml"
        for name in ("analytics", "credit-account", "debit-account", "payment-lifecycle"):
            recipe = EXAMPLE.with_name(f"{name}.yaml")
            text = recipe.read_text()
            # The input checkpoints even a nack if replay is disabled. Protect
            # these settings without teaching the RPC output about any input.
            assert "    auto_replay_nacks: true" in text.splitlines(), name
            assert "      max_elapsed_time: 0s" in text and "  retry:" in text, name
            processors = text.split("  processors:\n", 1)[1].split("\noutput:\n", 1)[0]
            checks = [
                line
                for line in processors.splitlines()
                if not line.strip().startswith("meta restate_key = $")
            ]
            if shared_validation is None:
                shared_validation = checks
            assert checks == shared_validation, f"{name} validation drifted from the other routes"
            config.write_text(
                """http: {enabled: false}
input: {stdin: {}}
pipeline:
  threads: 1
  processors:
    - mapping: |
        meta timestamp = this.source_timestamp
        meta restate_event_id = "poisoned"
        meta restate_key = "poisoned"
    - mapping: 'let checked = if this.upstream_error == true { throw("upstream error") }'
"""
                + processors
                + """
    - mapping: |
        root = {"id": @restate_event_id, "key": @restate_key, "body": content().string(), "failed": errored()}
output: {stdout: {}}
"""
            )
            result = subprocess.run(
                ["redpanda-connect-cgo", "run", "--disable-telemetry", str(config)],
                check=True,
                capture_output=True,
                text=True,
                input="\n".join(payloads) + "\n",
                timeout=30,
            )
            for line, body, (event, valid) in zip(
                result.stdout.splitlines(), payloads, scenarios, strict=True
            ):
                payment = PENDING if event["type"] in {"two_phase_posted", "two_phase_voided"} else TRANSFER
                key = {"debit-account": DEBIT, "credit-account": CREDIT, "payment-lifecycle": payment}.get(
                    name
                )
                expected = {"id": UINT64_MAX, "key": key} if valid else {"id": None, "key": None}
                actual = json.loads(line)
                assert actual == expected | {"body": body, "failed": not valid}, (recipe.name, event, actual)
            print(f"{name}: {len(scenarios)} validation cases passed")
