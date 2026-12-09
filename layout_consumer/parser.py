"""Incremental, chunk-boundary-agnostic scanner for the event stream.

Input is a sequence of UTF-8 JSON *records* (objects, one event each).  Records
may be separated by arbitrary ASCII whitespace (spaces, tabs, CR, LF), and may
be concatenated without separators.  Pretty-printed records (newlines *inside*
an object) are also accepted: the scanner tracks nesting depth and string
state, so a record is only considered complete when the top-level value closes.

The scanner works directly on raw bytes and keeps its state across
:meth:`feed` calls, therefore:

* a chunk may be split at *any* byte offset -- inside a multibyte UTF-8
  sequence, inside a ``\\`` escape (including ``\\uXXXX``), or inside a string;
* zero-length chunks are ignored;
* a record that is still open when the input ends (truncation) is never
  emitted.

UTF-8 is only decoded when a complete record is handed to :mod:`json`, so
partial multibyte text never has to be decoded by hand.

The scanner emits records in input order, immediately when each record closes
(that is what lets a preview become readable as soon as a component closes,
*before* the input ends).  To stay fast it uses compiled regexes to jump over
runs of ordinary content bytes instead of visiting every byte in Python; the
buffer is trimmed after each ``feed`` so peak memory tracks the largest
in-flight record, not the size of the whole input.
"""

from __future__ import annotations

import json
import re
from typing import Any, Callable, List, Optional

# Structural bytes we must inspect one-by-one.  Continuation bytes of multibyte
# UTF-8 sequences are >= 0x80 and can never collide with these.
_STRUCT = re.compile(rb'["{}\[\]]')
# The tail of a JSON string (everything after the opening quote) up to and
# including its closing quote.  ``\\.`` (with DOTALL) consumes an escape plus
# the escaped byte so escaped quotes/backslashes are not mistaken for
# delimiters.
_STRING_TAIL = re.compile(rb'(?:[^"\\]|\\.)*"', re.DOTALL)
_NON_WS = re.compile(rb'[^ \t\r\n]')
_WHITESPACE = re.compile(rb'[ \t\r\n]')

_LBRACE = 0x7B  # '{'
_LBRACK = 0x5B  # '['
_BACKSLASH = 0x5C

_JSON_DECODER = json.JSONDecoder()

# Bound regex methods hoisted to module scope to avoid per-call attribute lookups.
_STRUCT_SEARCH = _STRUCT.search
_STRING_TAIL_MATCH = _STRING_TAIL.match
_NON_WS_SEARCH = _NON_WS.search
_WHITESPACE_SEARCH = _WHITESPACE.search

# Bytes that are structural to an object/array body (anything else -- digits,
# commas, colons, letters, whitespace, multibyte payload bytes -- is "ordinary"
# and can be consumed without touching parser state).
_STRUCT_BYTES = frozenset(b'{}[]"')


class Record:
    """A single decoded event plus the byte offset at which it closed."""

    __slots__ = ("value", "consumed", "index")

    def __init__(self, value: Any, consumed: int, index: int) -> None:
        self.value = value
        self.consumed = consumed  # total bytes fed up to & including this record
        self.index = index  # zero-based record ordinal

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return f"Record(index={self.index}, consumed={self.consumed}, value={self.value!r})"


class StreamingParser:
    """Byte-level streaming parser for concatenated/whitespace-separated JSON.

    Feed arbitrary byte slices; :meth:`feed` returns the list of records that
    *completed* during that slice.  :meth:`finish` reports trailing data that
    never formed a complete record (truncation).
    """

    __slots__ = (
        "consumed",
        "record_index",
        "truncated_bytes",
        "_buf",
        "_base",
        "_pos",
        "_rec_start",
        "_depth",
        "_in_string",
        "_escape_pending",
        "_started",
        "_scalar",
    )

    def __init__(self) -> None:
        self.consumed = 0  # total bytes accepted so far
        self.record_index = 0
        self.truncated_bytes = 0  # bytes of an unterminated trailing record
        self._buf = bytearray()
        self._base = 0  # absolute offset of _buf[0]
        self._pos = 0  # next byte to scan, relative to _buf
        self._rec_start = 0  # start of the record currently being assembled
        self._depth = 0
        self._in_string = False
        self._escape_pending = False
        self._started = False
        self._scalar = False  # top-level value that is not { or [

    # -- public API ---------------------------------------------------------

    def feed(self, chunk: bytes) -> List[Record]:
        """Consume ``chunk`` and return records completed within it."""
        if not chunk:
            return []
        self.consumed += len(chunk)
        buf = self._buf
        buf += chunk

        # Fast path for byte-at-a-time feeding: consume one ordinary byte
        # without invoking the regex-driven scanner.  State is updated in
        # lock-step and ``_pos`` is advanced to the end of the buffer so the
        # scanner, when it is eventually invoked, resumes at the right offset.
        if len(chunk) == 1:
            c = chunk[0]
            end = len(buf)
            if not self._started:
                if c in (0x20, 0x09, 0x0D, 0x0A):
                    # Inter-record whitespace: drop everything.
                    buf.clear()
                    self._base = self.consumed
                    self._pos = 0
                    self._rec_start = 0
                    return []
            elif self._in_string:
                if self._escape_pending:
                    self._escape_pending = False
                    self._pos = end
                    return []
                if c == _BACKSLASH:
                    self._escape_pending = True
                    self._pos = end
                    return []
                if c != 0x22:
                    self._pos = end
                    return []
                # Closing quote: let the scanner resolve string end / scalar
                # record end.
            elif not self._scalar and c not in _STRUCT_BYTES:
                # Ordinary byte inside an object/array body: only append.
                self._pos = end
                return []
        return self._scan(buf)

    def _scan(self, buf: bytearray) -> List[Record]:
        out: List[Record] = []
        emit = out.append
        pos = self._pos
        rec_start = self._rec_start
        depth = self._depth
        in_string = self._in_string
        escape_pending = self._escape_pending
        started = self._started
        scalar = self._scalar
        base = self._base
        n = len(buf)

        while pos < n:
            if in_string:
                if escape_pending:
                    escape_pending = False
                    pos += 1
                    continue
                m = _STRING_TAIL_MATCH(buf, pos)
                if m is None:
                    # Unterminated string runs to the end of the buffer.
                    # Track whether the next byte is escaped (odd run of
                    # backslashes at the end).
                    j = n - 1
                    esc = 0
                    while j >= pos and buf[j] == _BACKSLASH:
                        esc += 1
                        j -= 1
                    escape_pending = (esc & 1) == 1
                    pos = n
                    break
                pos = m.end()
                in_string = False
                if started and scalar and depth == 0:
                    emit(self._make_record(buf, rec_start, pos, base))
                    started = False
                    rec_start = pos
                continue

            if not started:
                m = _NON_WS_SEARCH(buf, pos)
                if m is None:
                    pos = n
                    break
                pos = m.start()
                rec_start = pos
                started = True
                c0 = buf[pos]
                scalar = c0 != _LBRACE and c0 != _LBRACK
                if scalar and c0 == 0x22:  # '"' -> a bare top-level string
                    in_string = True
                    pos += 1
                    continue

            if started and scalar and depth == 0:
                # Bare scalar (number/true/false/null): ends at whitespace or
                # at end of input (handled in ``finish``).
                m = _WHITESPACE_SEARCH(buf, pos)
                if m is None:
                    pos = n
                    break
                end = m.start()
                if end > rec_start:
                    emit(self._make_record(buf, rec_start, end, base))
                    started = False
                    rec_start = end
                pos = end
                continue

            # Object / array body: skip to the next structural byte.
            m = _STRUCT_SEARCH(buf, pos)
            if m is None:
                pos = n
                break
            pos = m.start()
            c = buf[pos]
            if c == 0x22:  # '"' opens a string
                in_string = True
                pos += 1
            elif c == _LBRACE or c == _LBRACK:
                depth += 1
                pos += 1
            else:  # '}' or ']'
                depth -= 1
                pos += 1
                if depth == 0:
                    emit(self._make_record(buf, rec_start, pos, base))
                    started = False
                    rec_start = pos

        # Trim consumed bytes before the in-progress record.  When nothing is
        # in progress every byte is dead, so the whole buffer is dropped and
        # the next scan starts at offset 0 with no copy.
        if started:
            keep_from = rec_start
            if keep_from > 0:
                del buf[:keep_from]
                self._base = base + keep_from
                pos -= keep_from
                rec_start -= keep_from
            else:
                self._base = base
        else:
            buf.clear()
            self._base = base + n
            pos = 0
            rec_start = 0

        self._pos = pos
        self._rec_start = rec_start
        self._depth = depth
        self._in_string = in_string
        self._escape_pending = escape_pending
        self._started = started
        self._scalar = scalar
        return out

    def finish(self) -> List[Record]:
        """Finalize the stream.

        A bare scalar that ended exactly at EOF without a trailing separator is
        still a complete record, so it is returned here.  ``self.truncated_bytes``
        holds the size of any genuinely unterminated trailing record.
        """
        final: List[Record] = []
        buf = self._buf
        if self._started:
            if self._scalar and not self._in_string and self._depth == 0:
                raw = bytes(buf[self._rec_start:])
                if raw and raw.strip():
                    idx = self.record_index
                    self.record_index += 1
                    final.append(Record(_decode(raw), self.consumed, idx))
            else:
                self.truncated_bytes = len(buf) - self._rec_start
        self._buf = bytearray()
        self._pos = 0
        self._rec_start = 0
        self._started = False
        self._depth = 0
        self._in_string = False
        self._escape_pending = False
        return final

    # -- internals ----------------------------------------------------------

    def _make_record(self, buf: bytearray, start: int, end: int,
                     base: int) -> Record:
        idx = self.record_index
        self.record_index += 1
        return Record(_decode(bytes(buf[start:end])), base + end, idx)


def _decode(raw: bytes) -> Any:
    try:
        return _JSON_DECODER.decode(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return {"__invalid__": raw.decode("utf-8", "replace")}


def parse_stream(
    chunks, on_record: Optional[Callable[[Record], None]] = None
) -> List[Record]:
    """Convenience helper: feed an iterable of byte chunks, return all records."""
    parser = StreamingParser()
    records: List[Record] = []
    for chunk in chunks:
        got = parser.feed(chunk)
        if got:
            records.extend(got)
            if on_record is not None:
                for rec in got:
                    on_record(rec)
    parser.finish()
    return records
