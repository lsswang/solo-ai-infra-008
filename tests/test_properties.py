"""Property-style tests for order-independence and lifecycle rules.

The core promises:

* Two layouts referencing the same completed components produce the *same*
  payload (component order, text, size) regardless of the order in which the
  components' fragments/close arrived.
* A confirm that arrives before dependencies is held, never dropped.
* Withdrawal of a previewed dependency releases exactly the still-unconfirmed
  layouts depending on it; confirmed ones remain readable.
"""

import itertools
import json

from layout_consumer import process_bytes, process_reference


def run(events, min_refs=2):
    data = b"\n".join(json.dumps(e, ensure_ascii=False).encode("utf-8")
                      for e in events)
    return process_reference(data, min_refs=min_refs)


def submits(res):
    return [r for r in res.records if r["type"] == "submit"]


def releases(res):
    return [r for r in res.records if r["type"] == "release"]


def _component(cid, seq, frags):
    out = [{"seq": seq, "kind": "fragment", "component": cid,
            "frag_id": i, "text": t} for i, t in enumerate(frags)]
    out.append({"seq": seq, "kind": "component", "component": cid})
    return out


def test_payload_identical_under_component_arrival_permutations():
    # Two components, each 3 fragments. For every permutation of the 6
    # fragment events (closest last), the submitted payload must be identical.
    c1 = _component("c1", 1, ["A", "B", "C"])
    c2 = _component("c2", 1, ["D", "E", "F"])
    frag_events = c1[:3] + c2[:3]
    closes = [c1[3], c2[3]]
    tpl = [{"seq": 1, "kind": "template", "template": "t", "refs": ["c1", "c2"]}]
    confirm = [{"seq": 1, "kind": "confirm", "template": "t"}]

    payloads = set()
    # Sample a subset of permutations to keep runtime sane.
    for perm in itertools.islice(itertools.permutations(frag_events), 40):
        events = list(perm) + closes + tpl + confirm
        sub = submits(run(events))
        assert len(sub) == 1
        payloads.add(json.dumps(sub[0]["components"], sort_keys=True))
        assert sub[0]["refs"] == ["c1", "c2"]
    assert len(payloads) == 1, "component payload depends on arrival order"


def test_template_event_position_independent_of_deps():
    # Template arrives before deps; confirm arrives last.
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = ([{"seq": 1, "kind": "template", "template": "t",
               "refs": ["a", "b"]}] + deps +
              [{"seq": 1, "kind": "confirm", "template": "t"}])
    assert len(submits(run(events))) == 1


def test_confirm_first_then_template_then_deps():
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = ([{"seq": 1, "kind": "confirm", "template": "t"},
               {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "b"]}]
              + deps)
    res = run(events)
    assert len(submits(res)) == 1


def test_only_confirmed_layouts_submit():
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = deps + [{"seq": 1, "kind": "template", "template": "t",
                      "refs": ["a", "b"]}]  # no confirm
    res = run(events)
    assert not submits(res)
    assert res.records[-1]["type"] == "missing"  # pending at EOF


def test_withdraw_releases_only_unconfirmed_dependents():
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = deps + [
        {"seq": 1, "kind": "template", "template": "confirmed", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "confirmed"},
        {"seq": 1, "kind": "template", "template": "pending", "refs": ["a", "b"]},
        {"seq": 1, "kind": "withdraw", "component": "b"},
    ]
    res = run(events)
    r = releases(res)
    assert len(r) == 1 and r[0]["template"] == "pending"
    assert [s["template"] for s in submits(res)] == ["confirmed"]  # history kept


def test_withdrawn_component_cannot_submit_new_layout():
    # A component withdrawn before it completes may still preview when its
    # close eventually arrives, but it remains withdrawn: a layout declared
    # afterwards cannot use it and is released.
    events = [
        {"seq": 1, "kind": "fragment", "component": "a", "frag_id": 0, "text": "x"},
        {"seq": 1, "kind": "component", "component": "a"},
        {"seq": 1, "kind": "fragment", "component": "b", "frag_id": 0, "text": "y"},
        {"seq": 1, "kind": "withdraw", "component": "b"},
        {"seq": 1, "kind": "component", "component": "b"},
        {"seq": 1, "kind": "template", "template": "t2", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "t2"},
    ]
    res = run(events)
    assert len(releases(res)) == 1
    assert not submits(res)
    assert len([p for p in res.records if p["type"] == "preview"]) == 2


def test_withdraw_after_submit_keeps_submission():
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = deps + [
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "t"},
        {"seq": 1, "kind": "withdraw", "component": "b"},
    ]
    res = run(events)
    assert len(submits(res)) == 1
    assert not releases(res)  # already submitted, nothing pending to release


def test_withdraw_never_arrived_dependency_releases():
    events = _component("a", 1, ["x"]) + [
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "ghost"]},
        {"seq": 1, "kind": "confirm", "template": "t"},
        {"seq": 1, "kind": "withdraw", "component": "ghost"},
    ]
    res = run(events)
    r = releases(res)
    assert len(r) == 1 and "ghost" in r[0]["refs"]


def test_confirmed_then_withdrawn_dependency_unaffects_submitted():
    # Confirm, deps complete, submit; then withdrawal arrives -> no release.
    a = _component("a", 1, ["x"])
    b = _component("b", 1, ["y"])
    events = a + b + [
        {"seq": 1, "kind": "template", "template": "t", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "t"},
        {"seq": 1, "kind": "withdraw", "component": "a"},
    ]
    res = run(events)
    assert len(submits(res)) == 1
    assert not releases(res)


def test_multiple_layouts_same_components_both_submit():
    deps = _component("a", 1, ["x"]) + _component("b", 1, ["y"])
    events = deps + [
        {"seq": 1, "kind": "template", "template": "t1", "refs": ["a", "b"]},
        {"seq": 1, "kind": "template", "template": "t2", "refs": ["a", "b"]},
        {"seq": 1, "kind": "confirm", "template": "t1"},
        {"seq": 1, "kind": "confirm", "template": "t2"},
    ]
    res = run(events)
    assert {s["template"] for s in submits(res)} == {"t1", "t2"}


def test_equivalent_interleaving_two_invocations():
    # Interleaved fragments across two invocations must not cross-contaminate.
    events = [
        {"seq": 1, "kind": "fragment", "component": "a1", "frag_id": 0, "text": "H"},
        {"seq": 2, "kind": "fragment", "component": "b1", "frag_id": 0, "text": "W"},
        {"seq": 1, "kind": "fragment", "component": "a1", "frag_id": 1, "text": "i"},
        {"seq": 2, "kind": "fragment", "component": "b1", "frag_id": 1, "text": "o"},
        {"seq": 1, "kind": "component", "component": "a1"},
        {"seq": 2, "kind": "component", "component": "b1"},
        {"seq": 1, "kind": "fragment", "component": "a2", "frag_id": 0, "text": "!"},
        {"seq": 2, "kind": "fragment", "component": "b2", "frag_id": 0, "text": "?"},
        {"seq": 1, "kind": "component", "component": "a2"},
        {"seq": 2, "kind": "component", "component": "b2"},
        {"seq": 1, "kind": "template", "template": "ta", "refs": ["a1", "a2"]},
        {"seq": 2, "kind": "template", "template": "tb", "refs": ["b1", "b2"]},
        {"seq": 2, "kind": "confirm", "template": "tb"},
        {"seq": 1, "kind": "confirm", "template": "ta"},
    ]
    res = run(events)
    texts = {}
    for s in submits(res):
        texts[s["template"]] = [c["text"] for c in s["components"]]
    assert texts == {"ta": ["Hi", "!"], "tb": ["Wo", "?"]}
