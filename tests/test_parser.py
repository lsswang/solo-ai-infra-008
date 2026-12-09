"""Parser-level tests: every possible single split point, truncation, UTF-8,
escapes, empty blocks, nesting.

These exercise the *byte scanner* directly.  The key property is that the
sequence of completed records is identical no matter where the stream is
split, including splits inside a multibyte character or inside an escape.
"""

import json

import pytest

from layout_consumer.parser import StreamingParser, parse_stream


def _events():
    return [
        {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0,
         "text": "多字节 文字 🎨"},
        {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 1,
         "text": 'esc\\n quote"\\u4e2d'},
        {"seq": 1, "kind": "component", "component": "c",
         "params": {"nested": {"a": [1, 2, {"b": "x"}]}}},
        {"seq": 2, "kind": "template", "template": "t", "refs": ["c", "d"]},
    ]


def _encode(events, sep=b"\n", pretty=False):
    if pretty:
        return sep.join(json.dumps(e, ensure_ascii=False, indent=2).encode("utf-8")
                        for e in events)
    return sep.join(json.dumps(e, ensure_ascii=False).encode("utf-8") for e in events)


def _values(records):
    return [r.value for r in records]


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize("sep", [b"\n", b"", b" \t\r\n"])
def test_all_single_split_points(pretty, sep):
    data = _encode(_events(), sep=sep, pretty=pretty)
    whole = _values(parse_stream([data]))
    for cut in range(len(data) + 1):
        got = _values(parse_stream([data[:cut], data[cut:]]))
        assert got == whole, f"split at {cut} differs (pretty={pretty}, sep={sep!r})"


def test_every_byte_at_a_time_equals_whole():
    data = _encode(_events())
    whole = _values(parse_stream([data]))
    bytewise = _values(parse_stream([data[i:i + 1] for i in range(len(data))]))
    assert bytewise == whole


def test_truncated_trailing_record_is_not_emitted():
    data = _encode(_events())
    cut = data.rindex(b"}")  # drop the final closing brace
    truncated = data[:cut]
    parser = StreamingParser()
    records = parser.feed(truncated)
    parser.finish()
    assert len(records) == len(_events()) - 1
    assert parser.truncated_bytes > 0


def test_truncation_inside_string_and_multibyte():
    data = _encode(_events())
    # Cut in the middle of the multibyte literal 多 (3 bytes).
    idx = data.index("多".encode("utf-8"))
    parser = StreamingParser()
    records = parser.feed(data[:idx + 1])
    parser.finish()
    assert parser.truncated_bytes > 0
    # Every emitted record must be a complete, valid object.
    assert all(isinstance(r.value, dict) and "__invalid__" not in r.value
               for r in records)


def test_empty_and_whitespace_chunks_ignored():
    data = _encode(_events())
    # Whitespace may only be inserted *between* records, not inside one, so
    # build the chunked stream from the same record list.
    event_chunks = [json.dumps(e, ensure_ascii=False).encode("utf-8")
                    for e in _events()]
    chunks = [b""]
    for ec in event_chunks:
        chunks.append(b"  ")
        chunks.extend([ec[i:i + 3] for i in range(0, len(ec), 3)])
        chunks.append(b"\t\n")
    got = _values(parse_stream(chunks))
    assert got == _values(parse_stream([data]))


def test_empty_chunks_between_real_chunks():
    data = _encode(_events())
    chunks = [data[:5], b"", b"", data[5:], b""]
    assert _values(parse_stream(chunks)) == _values(parse_stream([data]))


def test_nested_objects_and_arrays():
    data = _encode([{"seq": 1, "kind": "x",
                     "deep": {"a": [{"b": {"c": [1, 2, 3]}}], "d": "]}{"}}])
    records = parse_stream([data])
    assert len(records) == 1
    assert records[0].value["deep"]["a"][0]["b"]["c"] == [1, 2, 3]


def test_concatenated_objects_without_separator():
    objs = [{"a": 1}, {"b": 2}, {"c": 3}]
    data = b"".join(json.dumps(o).encode() for o in objs)
    assert _values(parse_stream([data])) == objs


def test_scalar_toplevel_records():
    data = b"1\n2\ntrue\nnull\n\"str\"\n"
    assert _values(parse_stream([data])) == [1, 2, True, None, "str"]


def test_invalid_json_is_isolated():
    data = b'{"seq": 1, "kind": "x"}\n{this is not json}\n{"seq": 2, "kind": "y"}'
    records = parse_stream([data])
    assert len(records) == 3
    assert records[1].value.get("__invalid__") is not None
    assert records[0].value["seq"] == 1
    assert records[2].value["seq"] == 2


def test_offsets_are_absolute_and_split_invariant():
    data = _encode(_events(), sep=b"")
    whole = parse_stream([data])
    split = parse_stream([data[:len(data) // 2], data[len(data) // 2:]])
    assert [r.consumed for r in whole] == [r.consumed for r in split]


def test_regex_parser_handles_escaped_quote_at_chunk_edge():
    # A chunk boundary right after a backslash must not end the string.
    data = b'{"seq":1,"kind":"x","text":"a\\"b"}\n{"seq":2,"kind":"y"}'
    whole = _values(parse_stream([data]))
    for cut in range(len(data) + 1):
        assert _values(parse_stream([data[:cut], data[cut:]])) == whole


def test_unicode_escape_split_across_chunks():
    data = _encode([{"seq": 1, "kind": "x", "text": "中文 \U0001f3a8"}])
    whole = _values(parse_stream([data]))
    for cut in range(len(data) + 1):
        assert _values(parse_stream([data[:cut], data[cut:]])) == whole
