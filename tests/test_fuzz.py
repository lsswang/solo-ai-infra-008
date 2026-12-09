"""Fuzz / differential tests for the streaming parser's fast paths.

Compares byte-at-a-time and random-split parsing against the whole-buffer
independent reference for a large corpus of adversarially-shaped records
(escapes, trailing backslashes, structural bytes inside strings, multibyte,
nested arrays/objects, empty blocks).
"""

import json
import random

import pytest

from layout_consumer.parser import StreamingParser, parse_stream
from layout_consumer.reference import split_records_whole


def _decode_all(chunks):
    p = StreamingParser()
    recs = []
    for c in chunks:
        recs.extend(p.feed(c))
    recs.extend(p.finish())
    return [r.value for r in recs]


_NASTY_TEXTS = [
    "", "plain", "a\"b", "a\\b", "a\\\\b", "a\\\"b", "\\u4e2d", "\\ud83c\\udfa8",
    "中文🎨", "tail\\", "x\\u12", "}{][:,", "\n\t\r", "\\/slash", "é",
    "{inside}", "[inside]", '"' , "\\", "\\\\",
]


def _corpus(seed, n=200):
    rng = random.Random(seed)
    objs = []
    for i in range(n):
        kind = rng.choice(["fragment", "component", "template", "confirm", "withdraw"])
        o = {"seq": rng.randint(0, 5), "kind": kind}
        if kind == "fragment":
            o["component"] = f"c{rng.randint(0, 9)}"
            o["frag_id"] = rng.randint(0, 3)
            o["text"] = rng.choice(_NASTY_TEXTS)
        elif kind == "component":
            o["component"] = f"c{rng.randint(0, 9)}"
            if rng.random() < 0.5:
                o["data"] = {"k": [rng.randint(0, 9), {"n": rng.choice(_NASTY_TEXTS)}]}
        elif kind == "template":
            o["template"] = f"t{rng.randint(0, 9)}"
            o["refs"] = [f"c{rng.randint(0, 9)}", f"c{rng.randint(0, 9)}"]
            if rng.random() < 0.5:
                o["params"] = {"deep": {"a": [1, 2, {"b": "]"}]}}
        elif kind == "confirm":
            o["template"] = f"t{rng.randint(0, 9)}"
        else:
            o["component"] = f"c{rng.randint(0, 9)}"
        objs.append(o)
    return objs


def _encode(objs, pretty, sep):
    sep_s = sep.decode("ascii")
    if pretty:
        text = sep_s.join(json.dumps(o, ensure_ascii=False, indent=2) for o in objs)
    else:
        text = sep_s.join(json.dumps(o, ensure_ascii=False, separators=(",", ":"))
                          for o in objs)
    return text.encode("utf-8")


@pytest.mark.parametrize("pretty", [False, True])
@pytest.mark.parametrize("sep", [b"\n", b"", b" ", b"\r\n\t"])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_differential_chunk_splits(pretty, sep, seed):
    objs = _corpus(seed)
    data = _encode(objs, pretty, sep)
    ref = [json.loads(raw) for raw, _ in split_records_whole(data)]
    # Whole parse via streaming parser (single chunk).
    assert _decode_all([data]) == ref
    # Byte-at-a-time.
    assert _decode_all([data[i:i + 1] for i in range(len(data))]) == ref
    # Random splits.
    rng = random.Random(seed * 7 + 1)
    for _ in range(4):
        chunks = []
        i = 0
        while i < len(data):
            step = rng.randint(1, 9)
            chunks.append(data[i:i + step])
            i += step
        assert _decode_all(chunks) == ref


def test_escape_at_every_split_point():
    # Build a record whose strings contain every tricky escape, then split at
    # every byte boundary.
    obj = {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0,
           "text": "\\u4e2d \\\\ \\\" tail\\ 🎨"}
    data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    whole = parse_stream([data])
    assert len(whole) == 1
    assert whole[0].value["text"] == obj["text"]
    for cut in range(len(data) + 1):
        got = parse_stream([data[:cut], data[cut:]])
        assert len(got) == 1
        assert got[0].value == obj


def test_trailing_backslash_runs_at_chunk_edges():
    # Strings ending in 1..5 backslashes before the closing quote, fed bytewise.
    for k in range(6):
        text = "x" + "\\" * k
        obj = {"seq": 1, "kind": "fragment", "component": "c", "frag_id": 0,
               "text": text}
        data = json.dumps(obj).encode()
        assert [r.value for r in parse_stream([data[i:i + 1] for i in range(len(data))])] == [obj]
