"""High-level processing helpers: streaming, reference, and chunking schemes.

``process_bytes`` is the streaming entry point: it feeds byte chunks (from a
``rules`` iterable or from a whole buffer) to :class:`StreamingParser`, applies
each completed record to :class:`LayoutEngine` the moment it closes, and
returns a :class:`RunResult`.

``process_reference`` is the *independent whole-block* reference: it decodes
the full input as one block and applies the same engine to the same records in
the same order.  Because both paths only ever see complete events in input
order, their records must match byte-for-byte -- that is the "分块等价"
(chunk-equivalence) guarantee the tests check.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

from .engine import LayoutEngine
from .parser import Record, StreamingParser

# Cap the number of source bytes handed to the parser in one ``feed`` call.
# Slicing an oversized chunk does not change semantics (the parser is
# chunk-boundary-agnostic) but it bounds how many decoded ``Record`` objects
# are alive at once, keeping peak RSS flat even for a whole-block replay.
_FEED_SLICE = 64 * 1024


class RunResult:
    """Collected output of one processing run."""

    __slots__ = ("records", "conflicts", "invalid", "metrics", "truncated_bytes",
                 "trailing_source_bytes")

    def __init__(self, engine: LayoutEngine, parser: StreamingParser,
                 trailing_source_bytes: int = 0) -> None:
        self.records = engine.out_records
        self.conflicts = engine.conflicts
        self.invalid = engine.invalid_events
        self.metrics = engine.metrics()
        self.truncated_bytes = parser.truncated_bytes
        self.trailing_source_bytes = trailing_source_bytes

    def canonical(self) -> str:
        """Canonical text of the emitted records (used for equality checks)."""
        import json
        return json.dumps(self.records, sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False)


def _feed_bounded(parser: StreamingParser, chunk: bytes, sink) -> None:
    """Feed ``chunk`` to ``parser`` in bounded slices, applying records
    immediately so decoded objects are released instead of accumulating."""
    n = len(chunk)
    if n <= _FEED_SLICE:
        for rec in parser.feed(chunk):
            sink(rec)
        return
    for i in range(0, n, _FEED_SLICE):
        for rec in parser.feed(chunk[i:i + _FEED_SLICE]):
            sink(rec)


def process_bytes(chunks: Iterable[bytes], min_refs: int = 2,
                  on_record=None) -> RunResult:
    """Stream ``chunks`` through parser+engine, applying records as they close."""
    parser = StreamingParser()
    engine = LayoutEngine(min_refs=min_refs)
    ingest = engine.ingest
    hook = on_record
    if hook is None:
        for chunk in chunks:
            _feed_bounded(parser, chunk, ingest)
    else:
        def sink(rec):
            ingest(rec)
            hook(rec)
        for chunk in chunks:
            _feed_bounded(parser, chunk, sink)
    for rec in parser.finish():
        ingest(rec)
    engine.finish()
    return RunResult(engine, parser)


def process_reference(data: bytes, min_refs: int = 2,
                      independent: bool = True) -> RunResult:
    """Whole-block reference over ``data`` (single chunk).

    By default the records are located with an *independent* whole-buffer
    decoder (:func:`layout_consumer.reference.split_records_whole`) so the
    chunk-equivalence comparison against :func:`process_bytes` is not
    circular.  Pass ``independent=False`` to reuse the streaming parser
    (single chunk) for a pure self-consistency check.
    """
    if not independent:
        return process_bytes([data], min_refs=min_refs)
    from .reference import split_records_whole
    from .parser import Record, _decode
    engine = LayoutEngine(min_refs=min_refs)
    parser = StreamingParser()  # used only for record ordinals & truncation count
    last_end = 0
    for raw, end in split_records_whole(data):
        idx = parser.record_index
        parser.record_index += 1
        engine.ingest(Record(_decode(raw), end, idx))
        last_end = end
    parser.truncated_bytes = len(data) - last_end if last_end < len(data) else 0
    engine.finish()
    return RunResult(engine, parser)


# --- chunkers -------------------------------------------------------------

def iter_exact(data: bytes, size: int) -> Iterator[bytes]:
    """Fixed byte-size chunks (the final one may be short)."""
    if size <= 0:
        yield data
        return
    for i in range(0, len(data), size):
        yield data[i:i + size]


def iter_bytewise(data: bytes) -> Iterator[bytes]:
    """Every single byte as its own chunk."""
    for i in range(len(data)):
        yield data[i:i + 1]


def iter_random(data: bytes, seed: int, max_size: int = 16) -> Iterator[bytes]:
    """Random chunk sizes in ``[1, max_size]`` (deterministic per seed)."""
    import random
    rng = random.Random(seed)
    i = 0
    n = len(data)
    while i < n:
        step = rng.randint(1, max_size)
        yield data[i:i + step]
        i += step


def iter_burst(data: bytes, burst: int = 64 * 1024, gap: int = 0) -> Iterator[bytes]:
    """Bursts of ``burst`` bytes separated by ``gap``-byte chunks."""
    i = 0
    n = len(data)
    while i < n:
        yield data[i:i + burst]
        i += burst
        if gap and i < n:
            yield data[i:i + gap]
            i += gap


def chunkers(data: bytes) -> List[Tuple[str, Iterator[bytes]]]:
    """Named chunking schemes used by the equivalence checks.

    Each entry is ``(name, factory)``; call the factory to get a fresh
    iterator (iterators are single-use).
    """
    return [
        ("whole", lambda: iter([data])),
        ("bytewise", lambda: iter_bytewise(data)),
        ("exact-7", lambda: iter_exact(data, 7)),
        ("exact-64k", lambda: iter_exact(data, 64 * 1024)),
        ("burst-64k", lambda: iter_burst(data, 64 * 1024)),
        ("random-1-16", lambda: iter_random(data, seed=12345, max_size=16)),
        ("random-1-4096", lambda: iter_random(data, seed=999, max_size=4096)),
    ]


def collect_preview_progress(chunks_factory, min_refs: int = 2) -> Dict[str, Any]:
    """Run a stream and record when the first preview became readable.

    The first preview is observable as soon as the parser emits a ``preview``
    record, which happens *before* the whole input is consumed.  This helper
    reports the source-bytes consumed at that moment, proving previews do not
    wait for end-of-input.
    """
    parser = StreamingParser()
    engine = LayoutEngine(min_refs=min_refs)
    consumed_at_first_preview: Optional[int] = None
    total_consumed = 0
    for chunk in chunks_factory():
        total_consumed += len(chunk)
        # Bound feed size but check for the first preview after each record.
        n = len(chunk)
        step = _FEED_SLICE
        pieces = [chunk] if n <= step else [chunk[i:i + step]
                                            for i in range(0, n, step)]
        for piece in pieces:
            for rec in parser.feed(piece):
                engine.ingest(rec)
                if (consumed_at_first_preview is None
                        and engine.stats["previews"] > 0):
                    consumed_at_first_preview = rec.consumed
    for rec in parser.finish():
        engine.ingest(rec)
    engine.finish()
    return {
        "consumed_at_first_preview": consumed_at_first_preview,
        "total_source_bytes": total_consumed,
        "records": engine.out_records,
    }
