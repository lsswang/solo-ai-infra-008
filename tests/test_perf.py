"""Performance / resource budget checks for the long scenario.

These assert the published budgets (median <= 15 s after warm-up, peak RSS
<= 96 MiB) using the *same* long scenario (16k fragments / 2k invocations).

They are marked ``slow`` so a quick ``pytest -m 'not slow'`` run skips them;
peak RSS is measured in a fresh subprocess to avoid allocator high-water
marks from earlier tests.
"""

import json
import os
import subprocess
import sys

import pytest

from layout_consumer.generator import generate_long

BUDGET_SECONDS = 15.0
BUDGET_RSS_MIB = 96.0
SCHEMES = ["whole", "burst-64k", "bytewise", "random-1-16", "exact-64k"]


@pytest.fixture(scope="module")
def long_input(tmp_path_factory):
    path = tmp_path_factory.mktemp("bench") / "long.ndjson"
    path.write_bytes(generate_long(16000, 2000))
    return str(path)


@pytest.mark.slow
@pytest.mark.parametrize("scheme", SCHEMES)
def test_long_scenario_within_budget(long_input, scheme):
    proc = subprocess.run(
        [sys.executable, "-m", "layout_consumer.bench",
         "--child", scheme, "--data", long_input,
         "--warm", "1", "--runs", "3"],
        capture_output=True, text=True,
    )
    assert proc.returncode == 0, proc.stderr
    res = json.loads(proc.stdout.strip().splitlines()[-1])
    assert res["median_s"] <= BUDGET_SECONDS, res
    assert res["peak_rss_mib"] <= BUDGET_RSS_MIB, res


@pytest.mark.slow
def test_long_scenario_chunk_equivalence(long_input):
    with open(long_input, "rb") as fh:
        data = fh.read()
    from layout_consumer import process_bytes, process_reference
    ref = process_reference(data).canonical()
    for chunk in (1, 7, 65536):
        chunks = [data[i:i + chunk] for i in range(0, len(data), chunk)]
        assert process_bytes(chunks).canonical() == ref
