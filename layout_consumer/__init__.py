"""Streaming layout-event consumer.

The package consumes newline-delimited UTF-8 JSON *events* from arbitrarily
sliced byte chunks, applies them in complete-event input order, and produces
deterministic preview / submission / withdrawal / release / missing records.

Public entry points::

    from layout_consumer import LayoutEngine, StreamingParser, process_bytes

See ``README.md`` for the wire schema and the guarantees this package
implements.
"""

from .parser import StreamingParser
from .engine import LayoutEngine
from .runner import process_bytes, process_reference, chunkers
from .reference import split_records_whole

__all__ = [
    "StreamingParser",
    "LayoutEngine",
    "process_bytes",
    "process_reference",
    "chunkers",
    "split_records_whole",
]
