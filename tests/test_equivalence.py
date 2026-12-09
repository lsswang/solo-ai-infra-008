"""End-to-end equivalence tests over the full stream: short scenarios compare
every single split point, long scenarios compare bytewise / random / burst /
whole-block reference.

These are the "分块等价" (chunk-equivalence) guarantees.
"""

import json
import random

import pytest

from layout_consumer import (LayoutEngine, StreamingParser, chunkers,
                             process_bytes, process_reference)
from layout_consumer.runner import collect_preview_progress


def _stream(events, sep=b"\n"):
    return sep.join(json.dumps(e, ensure_ascii=False).encode("utf-8")
                    for e in events)


def _short_events():
    return [
        {"seq": 1, "kind": "fragment", "component": "a", "frag_id": 0,
         "text": "多字"},
        {"seq": 1, "kind": "fragment", "component": "a", "frag_id": 1,
         "text": '\\u4e2d"x'},
        {"seq": 1, "kind": "component", "component": "a"},
        {"seq": 2, "kind": "fragment", "component": "b", "frag_id": 0,
         "text": "🎨"},
        {"seq": 2, "kind": "component", "component": "b"},
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "b"],
         "params": {"n": {"deep": [1, 2]}}},
        {"seq": 1, "kind": "confirm", "template": "t"},
        {"seq": 2, "kind": "withdraw", "component": "b"},
        {},  # empty block
        {"seq": 1, "kind": "bogus"},  # unknown kind isolated
    ]


@pytest.mark.parametrize("sep", [b"\n", b"", b"\r\n"])
def test_short_scenario_every_single_split_point(sep):
    data = _stream(_short_events(), sep=sep)
    ref = process_reference(data).canonical()
    for cut in range(len(data) + 1):
        got = process_bytes([data[:cut], data[cut:]]).canonical()
        assert got == ref, f"split at {cut} with sep={sep!r}"


def test_short_scenario_every_bytewise_truncation_prefix():
    """For every truncation prefix the *non-terminal* emitted records are a
    prefix of the full run's records (nothing leaked, nothing invented).
    Terminal end-of-input reports (``missing``) may legitimately differ:
    a truncated prefix can end while a template is still pending."""
    data = _stream(_short_events())
    full = [r for r in process_reference(data).records if r["type"] != "missing"]
    for cut in range(len(data) + 1):
        got = [r for r in process_bytes([data[:cut]]).records
               if r["type"] != "missing"]
        assert got == full[:len(got)], f"prefix mismatch at cut={cut}"


def test_long_scenario_all_chunk_schemes_match_reference():
    from layout_consumer.generator import generate_stream
    data = generate_stream(n_fragments=1200, n_invocations=40, seed=3)
    ref = process_reference(data).canonical()
    for name, factory in chunkers(data):
        got = process_bytes(factory()).canonical()
        assert got == ref, f"scheme {name} mismatch"


def test_long_scenario_preview_available_before_input_end():
    from layout_consumer.generator import generate_stream
    data = generate_stream(n_fragments=600, n_invocations=20, seed=4)
    prog = collect_preview_progress(lambda: [data[i:i + 50]
                                             for i in range(0, len(data), 50)])
    assert prog["consumed_at_first_preview"] is not None
    # The first preview happens well before the whole source is consumed.
    assert prog["consumed_at_first_preview"] < prog["total_source_bytes"]


def test_preview_after_component_close_without_further_input():
    """A single component close followed by *no* more bytes must already be
    previewable when the chunk that closed it is fed."""
    close = json.dumps({"seq": 1, "kind": "component", "component": "c"}).encode()
    pre = json.dumps({"seq": 1, "kind": "fragment", "component": "c",
                      "frag_id": 0, "text": "X"}).encode() + b"\n"
    p = StreamingParser()
    engine = LayoutEngine()
    for rec in p.feed(pre):
        engine.ingest(rec)
    assert engine.stats["previews"] == 0
    # Feed only the closing record; do NOT call finish() yet.
    for rec in p.feed(close):
        engine.ingest(rec)
    assert engine.stats["previews"] == 1
    assert engine.out_records[-1]["type"] == "preview"


def test_empty_chunks_are_noops():
    data = _stream(_short_events())
    with_empty = []
    for i in range(0, len(data), 5):
        with_empty.extend([data[i:i + 5], b"", b""])
    assert process_bytes(with_empty).canonical() == process_reference(data).canonical()


def test_random_splits_repeated():
    from layout_consumer.generator import generate_stream
    data = generate_stream(n_fragments=360, n_invocations=12, seed=7)
    ref = process_reference(data).canonical()
    rng = random.Random(2024)
    for _ in range(10):
        chunks = []
        i = 0
        while i < len(data):
            step = rng.randint(1, 37)
            chunks.append(data[i:i + step])
            i += step
        assert process_bytes(chunks).canonical() == ref


def test_conflict_records_are_chunk_invariant():
    events = [
        {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0, "text": "a"},
        {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0, "text": "b"},
        {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0, "text": "b"},
    ]
    data = _stream(events)
    ref = process_reference(data).canonical()
    for cut in range(0, len(data), 3):
        assert process_bytes([data[:cut], data[cut:]]).canonical() == ref
