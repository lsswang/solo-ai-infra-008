"""Benchmark harness for the long scenario.

Measures, for each chunking scheme, the wall time of processing a stream, and
reports the median of three warm runs plus peak RSS.  Because Python's allocator
does not return memory to the OS, peak RSS is measured in a *fresh subprocess*
per scheme (``--child`` mode) so each measurement starts from a clean arena.

Usage::

    python -m layout_consumer.bench                 # default 16k/2k scenario
    python -m layout_consumer.bench --fragments 16000 --invocations 2000
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import subprocess
import sys
import tempfile
import time
from statistics import median

from .generator import generate_long
from .runner import chunkers, process_bytes, process_reference

_BUDGET_SECONDS = 15.0
_BUDGET_RSS_MIB = 96.0


def _peak_rss_mib() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def _run_child(scheme: str, data_path: str, warm: int, runs: int, min_refs: int) -> dict:
    """Process in this process; print a JSON result on stdout."""
    with open(data_path, "rb") as fh:
        data = fh.read()

    def factory(name):
        for nm, fac in chunkers(data):
            if nm == name:
                return fac
        raise KeyError(name)

    timings = []
    result = None
    fac = factory(scheme)
    # Warm-up.
    for _ in range(warm):
        process_bytes(fac())
    for _ in range(runs):
        t0 = time.perf_counter()
        result = process_bytes(fac())
        timings.append(time.perf_counter() - t0)
    return {
        "scheme": scheme,
        "median_s": median(timings),
        "timings_s": timings,
        "records": len(result.records),
        "peak_rss_mib": _peak_rss_mib(),
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fragments", type=int, default=16000)
    ap.add_argument("--invocations", type=int, default=2000)
    ap.add_argument("--warm", type=int, default=1)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--min-refs", type=int, default=2)
    ap.add_argument("--schemes", default="whole,burst-64k,bytewise,random-1-16,exact-64k")
    ap.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    ap.add_argument("--child", default=None, help=argparse.SUPPRESS)
    ap.add_argument("--data", default=None, help=argparse.SUPPRESS)
    args = ap.parse_args(argv)

    if args.child is not None:
        res = _run_child(args.child, args.data, args.warm, args.runs, args.min_refs)
        print(json.dumps(res))
        return 0

    data = generate_long(n_fragments=args.fragments, n_invocations=args.invocations)
    with tempfile.NamedTemporaryFile(delete=False, suffix=".ndjson") as tmp:
        tmp.write(data)
        data_path = tmp.name

    schemes = [s.strip() for s in args.schemes.split(",") if s.strip()]
    results = []
    try:
        # Reference time (independent whole-block decode + engine).
        ref_times = []
        for _ in range(max(1, args.runs)):
            t0 = time.perf_counter()
            process_reference(data)
            ref_times.append(time.perf_counter() - t0)
        ref_median = median(ref_times)

        for scheme in schemes:
            proc = subprocess.run(
                [sys.executable, "-m", "layout_consumer.bench",
                 "--child", scheme, "--data", data_path,
                 "--warm", str(args.warm), "--runs", str(args.runs),
                 "--min-refs", str(args.min_refs)],
                capture_output=True, text=True,
            )
            if proc.returncode != 0:
                sys.stderr.write(proc.stderr)
                return proc.returncode
            res = json.loads(proc.stdout.strip().splitlines()[-1])
            results.append(res)
    finally:
        os.unlink(data_path)

    ok = True
    for res in results:
        within_time = res["median_s"] <= _BUDGET_SECONDS
        within_rss = res["peak_rss_mib"] <= _BUDGET_RSS_MIB
        ok = ok and within_time and within_rss
        line = (f"{res['scheme']:12s} "
                f"median={res['median_s']:6.2f}s "
                f"peakRSS={res['peak_rss_mib']:6.1f}MiB "
                f"records={res['records']:6d} "
                f"[{'OK' if within_time else 'SLOW'}/"
                f"{'OK' if within_rss else 'OVER'}]")
        print(line)

    print(f"reference(independent) median={ref_median:.2f}s "
          f"bytes={len(data)}")
    if args.json:
        print(json.dumps({"reference_median_s": ref_median, "schemes": results,
                          "budget_s": _BUDGET_SECONDS,
                          "budget_rss_mib": _BUDGET_RSS_MIB, "ok": ok}))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
