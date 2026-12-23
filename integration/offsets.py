"""Exercise standalone offset replay across producer processes."""

import signal
import sys
from pathlib import Path

from fixture import address, cluster, post, process, rows, stop, wait_for
from ledger import interrupted

ROOT = Path(__file__).resolve().parents[1]
SPARSE = 1_800_000_000_000_000_037
GAP = SPARSE + 1
HIGHER = (1 << 64) - 1


def run():
    with cluster() as (_, ingress, proxies):
        # Confirm zero, then lose the next acknowledgement after durable acceptance.
        Path("allow-one-grpc-commit").touch()
        for phase, expected in (
            ("initial", [0, SPARSE]),
            ("reject", [0, SPARSE]),
            ("repair", [0, SPARSE, GAP, HIGHER]),
            ("prefix", [0, SPARSE, GAP, HIGHER]),
            ("independent", [0, SPARSE, GAP, HIGHER, SPARSE]),
        ):
            with process(
                phase,
                "go",
                "-C",
                str(ROOT),
                "test",
                "-tags=restate_offsets",
                "-count=1",
                "-run",
                f"^TestOffsetReplay$/{phase}$",
                "./integration",
                RESTATE_OFFSET_TEST_ENDPOINT=address(proxies["grpc"]) if phase == "initial" else ingress,
            ) as producer:
                if phase == "initial":
                    wait_for(
                        "withheld offset acknowledgement",
                        lambda: any(row["offset"] == str(SPARSE) for row in rows("held-grpc.jsonl")),
                        producer,
                        timeout=60,
                    )
                    stop(producer, signal.SIGKILL)
                else:
                    status = producer.wait(timeout=60)
                    assert status == 0, f"{phase} producer exited with status {status}"

            post(f"{ingress}/Ledger/offset-replay/barrier", {}, timeout=30)
            observed = rows("ledger.jsonl")
            assert all(row["key"] == "offset-replay" for row in observed), observed
            assert [row["event"]["transfer"]["id"] for row in observed] == list(map(str, expected)), observed
            assert len({row["id"] for row in observed}) == len(expected), observed
    print("Offset crash recovery, rejection, repair, pipelined replay and producer isolation passed.")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run()
    except Exception:
        for log in sorted(Path.cwd().glob("*.log")):
            print(f"\n{log.name}\n{log.read_text()[-1500:]}", file=sys.stderr)
        raise
