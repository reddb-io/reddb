"""Apply session-timing.patch to 730db91d1 and build the release worker as in run.py.
Pass the instrumented worker, a plain release client and an output JSON path.
Samples include the warmup. Each worker samples one query per 256 per socket.
"""
import argparse
import json
import statistics
import tempfile
from pathlib import Path

from run import measure_cluster, sha256


def stats(samples_ns):
    ordered = sorted(samples_ns)
    return {"mean_us": statistics.mean(ordered) / 1000,
            "p95_us": ordered[(95 * len(ordered) + 99) // 100 - 1] / 1000}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("worker", "client", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    worker, client = args.worker.resolve(), args.client.resolve()
    report = {"profiled_revision": "730db91d1", "worker_sha256": sha256(worker),
              "client_sha256": sha256(client), "sample_every": 256, "warmup_s": 3,
              "measure_s": 10, "workers": 4, "tenants": 4, "query": "SELECT 1",
              "sampling_window": "warmup and timed queries on already-open connections",
              "dispatch": "outer elapsed minus require_live elapsed for the same query",
              "registry": "authority access, clock, durable read, decoding and grant validation",
              "runs": []}
    for index in range(4):
        for count in ([4, 32] if index % 2 == 0 else [32, 4]):
            with tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                result, = measure_cluster(worker, client, [count], 3, 10, directory)
                dispatch, registry, worker_samples = [], [], []
                for number in range(4):
                    found = 0
                    for line in (directory / f"{number}.log").read_bytes().splitlines():
                        if line.startswith(b"SESSION_TIMING "):
                            _, outer, inner = line.split()
                            outer, inner = int(outer), int(inner)
                            assert outer >= inner > 0
                            dispatch.append(outer - inner)
                            registry.append(inner)
                            found += 1
                    assert found > 0
                    worker_samples.append(found)
                result.update(round=index + 1, samples=len(dispatch), worker_samples=worker_samples,
                              dispatch=stats(dispatch), registry=stats(registry),
                              dispatch_share=sum(dispatch) / (sum(dispatch) + sum(registry)))
                report["runs"].append(result)
                print(index + 1, count, len(dispatch), result["dispatch"], result["registry"], flush=True)
                args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
