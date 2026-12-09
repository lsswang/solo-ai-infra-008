"""Command-line entry point for the layout-event consumer.

Reads a UTF-8 JSON event stream (newline/whitespace separated, or concatenated)
and emits the deterministic consumption records as NDJSON.

Examples::

    # Consume a file, print every record (preview/submit/release/...).
    python -m layout_consumer --input stream.ndjson

    # Stream from stdin, choosing an arbitrary chunk size.
    cat stream.ndjson | python -m layout_consumer --chunk 7

    # Verify chunk-equivalence: compare a whole-block run with several
    # arbitrarily-sliced runs and report byte-for-byte equality.
    python -m layout_consumer --input stream.ndjson --verify

Records are emitted *as they are produced* (streaming), so a preview becomes
visible the moment a component closes -- before the process exits.
"""

from __future__ import annotations

import argparse
import json
import sys

from .engine import LayoutEngine
from .parser import StreamingParser
from .runner import process_bytes, process_reference, chunkers, _FEED_SLICE


def _read_source(path: str) -> bytes:
    if path in ("-", "/dev/stdin"):
        return sys.stdin.buffer.read()
    with open(path, "rb") as fh:
        return fh.read()


def _stream_and_emit(path: str, chunk: int, min_refs: int,
                     want_metrics: bool = False) -> int:
    """Stream the source and print each record immediately (demand-driven)."""
    parser = StreamingParser()
    engine = LayoutEngine(min_refs=min_refs)
    emitted = 0

    def drain(new_records):
        nonlocal emitted
        for rec in new_records:
            engine.ingest(rec)
        # Emit anything the engine produced since the last drain, and flush so
        # it is *readable now* even while the producer is stalled.
        if emitted < len(engine.out_records):
            for i in range(emitted, len(engine.out_records)):
                sys.stdout.write(json.dumps(engine.out_records[i],
                                            ensure_ascii=False) + "\n")
            emitted = len(engine.out_records)
            sys.stdout.flush()

    src = sys.stdin.buffer if path in ("-", "/dev/stdin") else open(path, "rb")
    # ``read1`` (or a raw read) returns *available* bytes rather than blocking
    # for a full ``chunk``, so a preview is emitted as soon as the record that
    # completes it has been read -- even if the producer then stalls without
    # closing the stream.
    reader = getattr(src, "read1", None) or src.read
    try:
        while True:
            block = reader(chunk)
            if not block:
                break
            step = _FEED_SLICE
            for i in range(0, len(block), step):
                drain(parser.feed(block[i:i + step]))
        drain(parser.finish())
        engine.finish()
        # Flush trailing end-of-input records (missing reports).
        if emitted < len(engine.out_records):
            for i in range(emitted, len(engine.out_records)):
                sys.stdout.write(json.dumps(engine.out_records[i],
                                            ensure_ascii=False) + "\n")
            emitted = len(engine.out_records)
            sys.stdout.flush()
    finally:
        if src is not sys.stdin.buffer:
            src.close()
    if want_metrics:
        m = engine.metrics()
        m["truncated_bytes"] = parser.truncated_bytes
        sys.stderr.write(json.dumps(m, ensure_ascii=False) + "\n")
    return 0


def _verify(data: bytes, min_refs: int) -> int:
    ref = process_reference(data, min_refs=min_refs)
    ref_c = ref.canonical()
    ok = True
    print(f"reference: {len(ref.records)} records, "
          f"{ref.truncated_bytes} trailing bytes", file=sys.stderr)
    for name, factory in chunkers(data):
        got = process_bytes(factory(), min_refs=min_refs)
        same = got.canonical() == ref_c
        ok = ok and same
        print(f"  {name:12s} {'OK' if same else 'MISMATCH'} "
              f"({len(got.records)} records)", file=sys.stderr)
    print("CHUNK-EQUIVALENT" if ok else "NOT-EQUIVALENT")
    return 0 if ok else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="layout_consumer")
    ap.add_argument("--input", "-i", default="-",
                    help="input file (default: stdin)")
    ap.add_argument("--chunk", type=int, default=65536,
                    help="read this many bytes per feed (default 64 KiB)")
    ap.add_argument("--min-refs", type=int, default=2,
                    help="minimum completed refs per layout (default 2)")
    ap.add_argument("--verify", action="store_true",
                    help="check chunk-equivalence instead of dumping records")
    ap.add_argument("--metrics", action="store_true",
                    help="print run metrics to stderr after emitting records")
    args = ap.parse_args(argv)

    if args.verify:
        data = _read_source(args.input)
        return _verify(data, args.min_refs)

    rc = _stream_and_emit(args.input, max(1, args.chunk), args.min_refs,
                          want_metrics=args.metrics)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
