"""Synthetic event-stream generator for tests and benchmarks.

Produces deterministic, well-formed NDJSON streams that exercise:

* empty top-level blocks (``{}``) and empty-string fragments,
* nested ``params`` / ``data`` objects,
* JSON escapes that straddle fragment boundaries (a fragment ending in a
  lone backslash, ``\\uXXXX`` spans, adjacent ``\\\\`` pairs, quotes),
* multibyte UTF-8 (Chinese, emoji surrogate pairs, combining marks),
* many interleaved invocations whose component fragments arrive round-robin,
* deduplicated repeats (identical ``seq`` + content),
* conflicting repeats (same identity, different content),
* a withdrawal that releases a dependent layout,
* trailing truncation (an unclosed record at end-of-input).

All counts are exact and controllable so the long scenario can match a
specification such as "16,000 component fragments over 2,000 interleaved
invocations".
"""

from __future__ import annotations

import json
from typing import Dict, List, Optional


_MULTIBYTE = ["中文", "排版", "版样", "确认", "术语", "🎨", "ｱｲｳ", "é", "한국어", "—"]
_ESCAPE_FRAGMENTS = [
    "line\\nbreak",
    "tab\\there",
    "quote\\\"inside",
    "back\\\\slash",
    "\\u4e2d\\u6587",       # 中文 via escapes
    "\\u00e9",              # é
    "\\ud83c\\udfa8",       # 🎨 surrogate pair
    "tail\\",               # trailing lone backslash (splits an escape)
]


def _fragment_text(i: int, include_escapes: bool) -> str:
    if include_escapes:
        if i % 9 == 8:
            return "tail\\"          # forces the next fragment to start with uXXXX
        if i % 9 == 0:
            return "u4e2d\\u6587"     # completes an escape split by the previous one
        if i % 3 == 0:
            return _ESCAPE_FRAGMENTS[i % len(_ESCAPE_FRAGMENTS)]
    return _MULTIBYTE[i % len(_MULTIBYTE)]


def generate_stream(
    n_fragments: int,
    n_invocations: int = 1,
    components_per_invocation: Optional[int] = None,
    *,
    include_empty: bool = True,
    include_dedup: bool = True,
    include_conflicts: bool = True,
    include_nested: bool = True,
    include_escapes: bool = True,
    include_withdrawal: bool = True,
    include_truncation: bool = True,
    include_waiting_templates: bool = True,
    ensure_ascii: bool = False,
    seed: int = 0,
) -> bytes:
    """Emit ``n_fragments`` fragment events spread over ``n_invocations``
    interleaved invocations, followed by component closes, layouts, confirms,
    a withdrawal, and a truncated tail.

    Returns the raw UTF-8 bytes of a whitespace-separated JSON stream.
    """
    if n_invocations < 1:
        raise ValueError("n_invocations must be >= 1")
    if components_per_invocation is None:
        # Roughly one component per invocation for each ~2 fragments.
        components_per_invocation = max(1, n_fragments // (2 * n_invocations))

    lines: List[str] = []

    def add(obj) -> None:
        lines.append(json.dumps(obj, ensure_ascii=ensure_ascii,
                                separators=(",", ":")))

    if include_empty:
        add({"seq": 0, "kind": "fragment", "component": "empty", "frag_id": 0,
             "text": ""})
        add({"seq": 0, "kind": "component", "component": "empty"})
        add({})                            # empty block
        add({"seq": 1, "kind": "noop"})    # unknown kind -> isolated invalid

    # --- plan ------------------------------------------------------------
    # Each component belongs to exactly one invocation; all of a component's
    # fragments carry that invocation's ``seq``.  Fragments are emitted
    # round-robin across invocations so many calls are in flight at once.
    total_components = components_per_invocation * n_invocations
    comp_seq = {i: (i % n_invocations) + 1 for i in range(total_components)}
    frags_per_comp = max(1, n_fragments // total_components) if total_components else 1
    frag_events: List[dict] = []
    for k in range(n_fragments):
        comp_idx = k % total_components
        frag_id = k // total_components
        frag_events.append({
            "seq": comp_seq[comp_idx],
            "kind": "fragment",
            "component": f"c{comp_idx}",
            "frag_id": frag_id,
            "text": _fragment_text(k, include_escapes),
        })

    # Round-robin fragments across invocations so many calls are in flight, and
    # interleave layouts *before* their dependencies close so a large number of
    # layouts are simultaneously waiting (exercising the pending/unresolved
    # metrics and the held-confirm path).
    per_inv: Dict[int, List[int]] = {}
    for idx in range(total_components):
        per_inv.setdefault(comp_seq[idx], []).append(idx)

    templates: List[dict] = []
    confirmed = set()

    def layout_for(seq: int, members: List[int], j: int) -> dict:
        tid = f"t{len(templates)}"
        a, b = members[j], members[j + 1]
        tpl = {"seq": seq, "kind": "template", "template": tid,
               "refs": [f"c{a}", f"c{b}"]}
        if include_nested:
            tpl["data"] = {"meta": {"tag": tid, "pair": [a, b]}}
        templates.append(tpl)
        return tpl

    # Interleave fragment rounds with early layout declarations.
    n_frag_rounds = frags_per_comp
    for rnd in range(n_frag_rounds):
        for k in range(rnd, n_fragments, n_frag_rounds):
            ev = frag_events[k]
            add({"seq": ev["seq"], "kind": "fragment",
                 "component": ev["component"], "frag_id": ev["frag_id"],
                 "text": ev["text"]})
        # After the first set of fragment rounds, declare a batch of layouts
        # whose components have NOT yet closed -> they must wait.
        if rnd == max(0, n_frag_rounds - 2) and include_waiting_templates:
            for seq, members in per_inv.items():
                if len(members) < 2:
                    continue
                tpl = layout_for(seq, members, 0)
                add(tpl)
                if len(templates) % 4 == 1:  # confirm may arrive before deps
                    add({"seq": seq, "kind": "confirm", "template": tpl["template"]})
                    confirmed.add(tpl["template"])

    # --- close every component (dependencies complete here) --------------
    for idx in range(total_components):
        close = {"seq": comp_seq[idx], "kind": "component", "component": f"c{idx}"}
        if include_nested:
            close["params"] = {"layout": {"cols": 1, "meta": {"tag": f"m{idx}",
                                                              "nested": [idx]}}}
        add(close)

    if include_dedup and frag_events:
        # Repeat the first fragment (identical seq+content) and the close of a
        # component that has already closed identically -> one event each.
        first = frag_events[0]
        add({"seq": first["seq"], "kind": "fragment",
             "component": first["component"], "frag_id": first["frag_id"],
             "text": first["text"]})
        add({"seq": comp_seq[0], "kind": "component", "component": "c0"})

    if include_conflicts and frag_events:
        # Same identity as the first fragment but *different* text -> isolated.
        first = frag_events[0]
        add({"seq": first["seq"], "kind": "fragment",
             "component": first["component"], "frag_id": first["frag_id"],
             "text": first["text"] + "!conflict"})
        # Re-close c0 under a *different* invocation id -> isolated conflict.
        add({"seq": comp_seq[0] + n_invocations, "kind": "component",
             "component": "c0"})

    # --- remaining layouts declared after deps are already complete ------
    for seq, members in per_inv.items():
        if len(members) < 2:
            continue
        start = 1 if include_waiting_templates else 0
        for j in range(start, len(members) - 1):
            tpl = layout_for(seq, members, j)
            add(tpl)
            if len(templates) % 4 == 1:
                add({"seq": seq, "kind": "confirm", "template": tpl["template"]})
                confirmed.add(tpl["template"])

    # Withdrawal: pick a layout whose dependency is withdrawn *before* it is
    # confirmed, so it is still pending and must be released ("dependency_withdrawn").
    withdraw_target = None
    if include_withdrawal and templates:
        wseq = templates[-1]["seq"]
        victim = templates[-1]["refs"][0]
        add({"seq": wseq, "kind": "withdraw", "component": victim})
        withdraw_target = templates[-1]["template"]

    # Confirm the rest at the end (after all dependencies are present).
    for tpl in templates:
        tid = tpl["template"]
        if tid in confirmed or tid == withdraw_target:
            continue
        add({"seq": tpl["seq"], "kind": "confirm", "template": tid})

    raw = "\n".join(lines)
    if include_truncation:
        raw += ('\n{"seq": 1, "kind": "fragment", "component": "cut", '
                '"frag_id": 0, "text": "trunc')
    return raw.encode("utf-8")


def generate_long(n_fragments: int = 16000, n_invocations: int = 2000,
                  seed: int = 0) -> bytes:
    """The 16k-fragment / 2k-invocation long benchmark scenario."""
    return generate_stream(n_fragments=n_fragments,
                           n_invocations=n_invocations, seed=seed)
