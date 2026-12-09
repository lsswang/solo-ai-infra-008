"""CLI / end-to-end tests.

Validates that records stream out *before* end-of-input (a component closed in
a stall is immediately readable) and that ``--verify`` reports equivalence.
"""

import json
import os
import select
import subprocess
import sys

import pytest


def _python():
    return sys.executable


def test_cli_preview_readable_during_stall():
    """Write one component, keep stdin open, and assert the preview is
    readable within a short window."""
    proc = subprocess.Popen(
        [_python(), "-m", "layout_consumer", "-i", "-"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    try:
        rec = (b'{"seq":1,"kind":"fragment","component":"a","frag_id":0,'
               b'"text":"hi"}\n{"seq":1,"kind":"component","component":"a"}\n')
        proc.stdin.write(rec)
        proc.stdin.flush()  # keep stdin open -> producer "stalls"
        r, _, _ = select.select([proc.stdout], [], [], 3.0)
        assert r, "no preview emitted while input stalled"
        line = proc.stdout.readline()
        assert json.loads(line)["type"] == "preview"
    finally:
        try:
            proc.stdin.close()
        except Exception:
            pass
        proc.wait(timeout=5)


def test_cli_verify_reports_equivalence(tmp_path):
    from layout_consumer.generator import generate_stream
    path = tmp_path / "s.ndjson"
    path.write_bytes(generate_stream(n_fragments=120, n_invocations=12, seed=5))
    proc = subprocess.run(
        [_python(), "-m", "layout_consumer", "-i", str(path), "--verify"],
        capture_output=True, text=True,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    assert proc.returncode == 0
    assert "CHUNK-EQUIVALENT" in proc.stdout
    assert "MISMATCH" not in proc.stderr


def test_cli_metrics(tmp_path):
    from layout_consumer.generator import generate_stream
    path = tmp_path / "s.ndjson"
    path.write_bytes(generate_stream(n_fragments=120, n_invocations=12, seed=5))
    proc = subprocess.run(
        [_python(), "-m", "layout_consumer", "-i", str(path), "--metrics"],
        capture_output=True, text=True,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    assert proc.returncode == 0
    metrics = json.loads(proc.stderr.strip().splitlines()[-1])
    assert metrics["previews"] >= 1
    assert "first_preview_offset" in metrics
