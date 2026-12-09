"""Engine behaviour tests: preview, submission ordering, waiting, release,
withdrawal history, dedup/conflict, missing-at-EOF, metrics."""

import json

from layout_consumer import process_bytes, process_reference
from layout_consumer.engine import LayoutEngine
from layout_consumer.parser import StreamingParser


def run(events, min_refs=2):
    data = b"\n".join(json.dumps(e, ensure_ascii=False).encode("utf-8")
                      for e in events)
    return process_reference(data, min_refs=min_refs)


def run_stream(events, chunk=3, min_refs=2):
    data = b"\n".join(json.dumps(e, ensure_ascii=False).encode("utf-8")
                      for e in events)
    chunks = [data[i:i + chunk] for i in range(0, len(data), chunk)]
    return process_bytes(chunks, min_refs=min_refs)


def emits(result, type_):
    return [r for r in result.records if r["type"] == type_]


FRAG_C1 = [{"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0,
            "text": "Hel"},
           {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 1,
            "text": "lo"},
           {"seq": 1, "kind": "component", "component": "c1"}]
FRAG_C2 = [{"seq": 1, "kind": "fragment", "component": "c2", "frag_id": 0,
            "text": "Wor"},
           {"seq": 1, "kind": "fragment", "component": "c2", "frag_id": 1,
            "text": "ld"},
           {"seq": 1, "kind": "component", "component": "c2"}]


def test_text_fragments_assemble_across_chunks():
    res = run(FRAG_C1)
    assert len(emits(res, "preview")) == 1
    assert emits(res, "preview")[0]["text"] == "Hello"


def test_preview_emitted_before_input_end():
    # Only c1's fragments + close, then a lot of trailing unrelated whitespace.
    data = b"\n".join(json.dumps(e).encode() for e in FRAG_C1) + b"\n   "
    res = process_bytes([data[i:i + 2] for i in range(0, len(data), 2)])
    previews = emits(res, "preview")
    assert len(previews) == 1
    # First preview offset is well before total source length.
    assert res.metrics["first_preview_offset"] < len(data)


def test_template_waits_for_all_deps_then_submits():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    res = run(events)
    subs = emits(res, "submit")
    assert len(subs) == 1
    assert subs[0]["template"] == "t1"
    assert [c["component"] for c in subs[0]["components"]] == ["c1", "c2"]
    # Submitted only after the second preview (c2 close).
    assert subs[0]["at"] >= max(p["at"] for p in emits(res, "preview"))


def test_confirm_before_dependencies_is_held_then_submits_late():
    events = [
        {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0, "text": "a"},
        {"seq": 1, "kind": "component", "component": "c1"},
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},  # c2 not yet
    ] + FRAG_C2
    res = run(events)
    subs = emits(res, "submit")
    assert len(subs) == 1
    # The submit fires when c2 closes (same close-event offset as its preview).
    assert subs[0]["at"] >= emits(res, "preview")[-1]["at"]


def test_confirm_arriving_after_template_and_deps():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    assert len(emits(run(events), "submit")) == 1


def test_template_rejected_with_fewer_than_two_refs():
    events = FRAG_C1 + [
        {"seq": 1, "kind": "template", "template": "bad", "refs": ["c1"]},
        {"seq": 1, "kind": "confirm", "template": "bad"},
    ]
    res = run(events)
    assert emits(res, "reject")
    assert not emits(res, "submit")


def test_reference_order_independent_of_arrival_order():
    # c2 fully arrives before c1, but the template references [c1, c2].
    events = FRAG_C2 + FRAG_C1 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    res = run(events)
    sub = emits(res, "submit")[0]
    # Component payload ordered by reference list, not arrival.
    assert [c["component"] for c in sub["components"]] == ["c1", "c2"]


def test_equivalent_component_arrival_order_same_template():
    """Two interleavings of the same components must yield the same payload."""
    a = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    # Full interleave: frag c1/0, c2/0, c1/1, c2/1, close c1, close c2.
    b = [
        {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0, "text": "Hel"},
        {"seq": 1, "kind": "fragment", "component": "c2", "frag_id": 0, "text": "Wor"},
        {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 1, "text": "lo"},
        {"seq": 1, "kind": "fragment", "component": "c2", "frag_id": 1, "text": "ld"},
        {"seq": 1, "kind": "component", "component": "c1"},
        {"seq": 1, "kind": "component", "component": "c2"},
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    sa = emits(run(a), "submit")[0]
    sb = emits(run(b), "submit")[0]
    # Payload and ordering identical; only the absolute byte offsets differ.
    assert sa["components"] == sb["components"]
    assert sa["refs"] == sb["refs"]


def test_withdraw_previewed_component_releases_dependent():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "withdraw", "component": "c2"},
    ]
    res = run(events)
    rel = emits(res, "release")
    assert len(rel) == 1
    assert rel[0]["template"] == "t1"
    assert rel[0]["reason"] == "dependency_withdrawn"
    assert "c2" in rel[0]["refs"]
    assert not emits(res, "submit")


def test_other_templates_still_submit_after_one_released():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t_bad", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "template", "template": "t_good", "refs": ["c1"]},
    ]
    # t_good has 1 ref -> rejected; use a real second component instead.
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "fragment", "component": "c3", "frag_id": 0, "text": "x"},
        {"seq": 1, "kind": "component", "component": "c3"},
        {"seq": 1, "kind": "template", "template": "t_bad", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "template", "template": "t_good", "refs": ["c1", "c3"]},
        {"seq": 1, "kind": "confirm", "template": "t_good"},
        {"seq": 1, "kind": "withdraw", "component": "c2"},
    ]
    res = run(events)
    assert [r["template"] for r in emits(res, "release")] == ["t_bad"]
    assert [r["template"] for r in emits(res, "submit")] == ["t_good"]


def test_confirmed_history_readable_after_withdraw():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
        {"seq": 1, "kind": "withdraw", "component": "c2"},
    ]
    res = run(events)
    assert len(emits(res, "submit")) == 1  # submitted before withdrawal
    assert not emits(res, "release")


def test_withdraw_invocation_releases_its_pending_templates():
    events = FRAG_C1 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c_missing"]},
        {"seq": 1, "kind": "withdraw", "seq_target": 1},
    ]
    res = run(events)
    assert emits(res, "release")[0]["reason"] == "invocation_withdrawn"


def test_duplicate_events_produce_one_effect():
    events = FRAG_C1 + FRAG_C1 + [  # exact repeats of every fragment+close
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
    ]
    res = run(events)  # c2 never arrives -> pending, but dedup counted
    assert len(emits(res, "preview")) == 1
    assert res.metrics["duplicates"] >= len(FRAG_C1) + 1


def test_conflicting_fragment_isolated():
    events = [{"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0,
               "text": "a"},
              {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0,
               "text": "DIFFERENT"},
              {"seq": 1, "kind": "component", "component": "c1"}]
    res = run(events)
    assert emits(res, "conflict")
    assert emits(res, "preview")[0]["text"] == "a"


def test_same_component_id_in_different_invocations_is_independent():
    # "同批": components are scoped per invocation. Two invocations may each
    # define a component with the same id; they are separate components, not a
    # conflict.
    events = [
        {"seq": 1, "kind": "fragment", "component": "c1", "frag_id": 0, "text": "a"},
        {"seq": 1, "kind": "component", "component": "c1"},
        {"seq": 2, "kind": "fragment", "component": "c1", "frag_id": 0, "text": "b"},
        {"seq": 2, "kind": "component", "component": "c1"},
    ]
    res = run(events)
    assert not emits(res, "conflict")
    assert [p["text"] for p in emits(res, "preview")] == ["a", "b"]
    assert {p["seq"] for p in emits(res, "preview")} == {1, 2}


def test_templates_scoped_per_invocation():
    # Each invocation's layout references *its own* components of the same id.
    events = [
        {"seq": 1, "kind": "fragment", "component": "a", "frag_id": 0, "text": "A1"},
        {"seq": 1, "kind": "fragment", "component": "b", "frag_id": 0, "text": "B1"},
        {"seq": 2, "kind": "fragment", "component": "a", "frag_id": 0, "text": "A2"},
        {"seq": 2, "kind": "fragment", "component": "b", "frag_id": 0, "text": "B2"},
        {"seq": 1, "kind": "component", "component": "a"},
        {"seq": 1, "kind": "component", "component": "b"},
        {"seq": 2, "kind": "component", "component": "a"},
        {"seq": 2, "kind": "component", "component": "b"},
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "b"]},
        {"seq": 2, "kind": "template", "template": "t", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "t"},
        {"seq": 2, "kind": "confirm", "template": "t"},
    ]
    res = run(events)
    subs = emits(res, "submit")
    assert len(subs) == 2
    by_seq = {s["seq"]: [c["text"] for c in s["components"]] for s in subs}
    assert by_seq == {1: ["A1", "B1"], 2: ["A2", "B2"]}


def test_cross_batch_reference_is_missing():
    # A layout may only reference components of its own invocation ("同批").
    # A ref that only exists in another batch is reported missing, not resolved.
    events = [
        {"seq": 2, "kind": "fragment", "component": "z", "frag_id": 0, "text": "Z"},
        {"seq": 2, "kind": "component", "component": "z"},
        {"seq": 1, "kind": "fragment", "component": "a", "frag_id": 0, "text": "A"},
        {"seq": 1, "kind": "component", "component": "a"},
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "z"]},
        {"seq": 1, "kind": "confirm", "template": "t"},
    ]
    res = run(events)
    missing = emits(res, "missing")
    assert missing and missing[0]["missing_refs"] == ["z"]
    assert not emits(res, "submit")


def test_missing_components_reported_at_eof():
    events = FRAG_C1 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "ghost"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    res = run(events)
    missing = emits(res, "missing")
    assert len(missing) == 1
    assert missing[0]["missing_refs"] == ["ghost"]
    assert res.metrics["missing_components"] == ["ghost"]


def test_metrics_first_preview_and_max_pending():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "template", "template": "t2", "refs": ["c1", "c3"]},
    ] + FRAG_C1  # duplicates only
    res = run(events)
    m = res.metrics
    assert m["first_preview_offset"] is not None
    assert m["max_pending_templates"] >= 2
    assert m["previews"] == 2


def test_pending_after_withdraw_recorded():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "template", "template": "t2", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "withdraw", "component": "c2"},
    ]
    res = run(events)
    paw = res.metrics["pending_after_withdraw"]
    assert paw and paw[0]["pending_templates"] == 0  # both released


def test_chunked_matches_whole_for_engine_records():
    events = FRAG_C1 + FRAG_C2 + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["c1", "c2"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
    ]
    whole = run(events).canonical()
    for chunk in (1, 2, 5, 7, 64):
        assert run_stream(events, chunk=chunk).canonical() == whole
