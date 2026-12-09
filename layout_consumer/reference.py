"""Independent whole-block reference decoder.

The streaming parser and this reference must agree.  To make the comparison
non-circular this reference deliberately uses a *different* technique: it
scans the whole bytes as one blob with a simple brace/quote/escape depth walker
implemented separately from :mod:`layout_consumer.parser`, then feeds the
records to a fresh engine.

Both implementations are also cross-checked against :mod:`json`'s own
``raw_decode``-style scan in the equivalence tests.
"""

from __future__ import annotations

from typing import List, Tuple


def split_records_whole(data: bytes) -> List[Tuple[bytes, int]]:
    """Return ``(raw_json_bytes, absolute_end_offset)`` for every complete
    top-level JSON value in ``data``.

    This is a straightforward single-pass state machine over the whole buffer,
    written independently of the streaming parser.  An incomplete trailing
    value is ignored.
    """
    out: List[Tuple[bytes, int]] = []
    n = len(data)
    i = 0
    while i < n:
        # Skip inter-record whitespace.
        while i < n and data[i] in (0x20, 0x09, 0x0D, 0x0A):
            i += 1
        if i >= n:
            break
        start = i
        c0 = data[i]
        if c0 not in (0x7B, 0x5B):  # '{' or '['
            # Bare scalar: scan to whitespace.
            j = i
            while j < n and data[j] not in (0x20, 0x09, 0x0D, 0x0A):
                j += 1
            out.append((data[start:j], j))
            i = j
            continue
        depth = 0
        in_str = False
        esc = False
        j = i
        complete = False
        while j < n:
            b = data[j]
            if in_str:
                if esc:
                    esc = False
                elif b == 0x5C:  # backslash
                    esc = True
                elif b == 0x22:  # quote
                    in_str = False
            else:
                if b == 0x22:
                    in_str = True
                elif b in (0x7B, 0x5B):
                    depth += 1
                elif b in (0x7D, 0x5D):
                    depth -= 1
                    if depth == 0:
                        complete = True
                        j += 1
                        break
            j += 1
        if not complete:
            break  # truncated tail
        out.append((data[start:j], j))
        i = j
    return out


def record_count_whole(data: bytes) -> int:
    return len(split_records_whole(data))
