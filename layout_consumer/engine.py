"""Deterministic event engine for the layout consumer.

Wire schema (one JSON object per event; see README for full details)
--------------------------------------------------------------------
Every event is an object with at least ``seq`` (the *invocation* / 调用号, an
integer) and ``kind``.  Supported kinds (canonical name first, aliases after):

``fragment``   -- a text/尺寸 fragment of a component
                 fields: ``component`` (id), ``frag_id`` (per-invocation
                 fragment ordinal), ``text`` (str), optional ``size``,
                 optional ``data``/``params`` (nested object).
``component``  -- the component *closes*; it is now preview material
                 fields: ``component`` (id), optional ``text`` (overrides
                 assembled fragments), optional ``size``, optional nested
                 ``data``.
``template``   -- a layout (版样) that references >= 2 completed components
                 fields: ``template`` (id), ``refs`` (list of component ids,
                 or ``{"seq":..,"component":..}`` objects).
``confirm``    -- the trailing confirmation for a layout
                 fields: ``template`` (id).
``withdraw``   -- withdraw a component / template / whole invocation
                 fields: optional ``component`` / ``template`` / ``target``;
                 with none of these the whole ``seq`` is withdrawn.

Semantics implemented (all orderings measured by *complete-event input
order*):

* **preview**: a component becomes preview material the instant its
  ``component`` event closes -- before the input ends.  Emits ``preview``.
* **submission**: a layout appears at the submission end iff *all* referenced
  components are completed and not withdrawn, a ``confirm`` was seen, and its
  invocation is not withdrawn.  A ``confirm`` that arrives before the
  dependencies is held; the layout submits later when they complete.
* **withdrawal**: withdrawing an already-previewed component releases every
  still-unconfirmed layout that depends on it (``release`` with a reason),
  while other layouts still submit and already-submitted history stays
  readable.  Withdrawing an invocation releases that invocation's pending
  layouts.
* **dedup**: byte-identical (same ``seq`` and same content) events collapse to
  one event; two events with the same identity but *different* content are
  recorded as a conflict scoped to the incoming ``seq`` and do not mutate
  global state.
* **missing at EOF**: pending layouts report which referenced components
  never arrived.

All emitted records and metrics are functions of the complete-event set and
their input order, never of how bytes were sliced into chunks.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, List, Optional, Tuple

from .parser import Record

# --- kinds ----------------------------------------------------------------
_FRAGMENT_ALIASES = ("fragment", "frag", "chunk", "text_fragment")
_COMPONENT_ALIASES = ("component", "complete", "component_complete", "close")
_TEMPLATE_ALIASES = ("template", "layout", "sample", "preview_template")
_CONFIRM_ALIASES = ("confirm", "ack", "commit", "finalize", "approve")
_WITHDRAW_ALIASES = ("withdraw", "cancel", "retract", "revoke", "withdrawal")
_KIND_MAP = {}
for _alias in _FRAGMENT_ALIASES:
    _KIND_MAP[_alias] = "fragment"
for _alias in _COMPONENT_ALIASES:
    _KIND_MAP[_alias] = "component"
for _alias in _TEMPLATE_ALIASES:
    _KIND_MAP[_alias] = "template"
for _alias in _CONFIRM_ALIASES:
    _KIND_MAP[_alias] = "confirm"
for _alias in _WITHDRAW_ALIASES:
    _KIND_MAP[_alias] = "withdraw"

# statuses
_PENDING = "pending"
_SUBMITTED = "submitted"
_RELEASED = "released"

_MIN_REFS = 2  # "two or more completed components"


def _canon(obj: Any) -> str:
    """Canonical JSON text for an event (used for dedup / conflict content)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _digest(content: str) -> bytes:
    """Fixed-width fingerprint of canonical content, for dedup/conflict.

    Storing an 8-byte blake2b digest instead of the full canonical text keeps
    the dedup index small (a 16k-event stream needs ~1 MB, not ~10 MB).  For
    the event counts this consumer targets (well under 10^9) the 64-bit
    collision probability is negligible, so digest equality is treated as
    content equality."""
    return hashlib.blake2b(content.encode("utf-8"), digest_size=8).digest()


def _frag_sort_key(fid: Any):
    """Order fragments by their ordinal, tolerating mixed int/str ids."""
    if isinstance(fid, bool):
        return (0, int(fid), "")
    if isinstance(fid, (int, float)):
        return (0, fid, "")
    return (1, 0, str(fid))


def _hashable_id(v: Any) -> Any:
    """Normalise ids so ints and their string forms do not collide but nested
    dicts are hashable."""
    if isinstance(v, dict):
        return ("obj", _canon(v))
    if isinstance(v, list):
        return ("list", _canon(v))
    return v


class _Components:
    __slots__ = ("seq", "cid", "fragments", "frag_sizes", "completed", "text",
                 "size", "data", "withdrawn", "previewed", "preview_at")

    def __init__(self, seq: Any, cid: Any) -> None:
        self.seq = seq
        self.cid = cid
        self.fragments: Dict[Any, str] = {}  # frag_id -> text
        self.frag_sizes: Dict[Any, Any] = {}
        self.completed = False
        self.text = ""
        self.size: Any = None
        self.data: Any = None
        self.withdrawn = False
        self.previewed = False
        self.preview_at: Optional[int] = None


class _Template:
    __slots__ = ("seq", "tid", "refs", "confirmed", "confirmed_at", "withdrawn",
                 "status", "release_reason", "released_refs", "submitted_at",
                 "ordinal", "unresolved")

    def __init__(self, seq: Any, tid: Any, refs: List[Any]) -> None:
        self.seq = seq
        self.tid = tid
        self.refs = refs
        self.confirmed = False
        self.confirmed_at: Optional[int] = None
        self.withdrawn = False
        self.status = _PENDING
        self.release_reason: Optional[str] = None
        self.released_refs: List[Any] = []
        self.submitted_at: Optional[int] = None
        self.ordinal: Optional[int] = None
        self.unresolved = 0  # count of refs not yet completed & not withdrawn


class LayoutEngine:
    """Applies complete events in input order; collects deterministic records."""

    def __init__(self, min_refs: int = _MIN_REFS) -> None:
        self.min_refs = min_refs
        # Components and layouts are scoped *per invocation* ("同批"): the key
        # is ``(seq, id)`` so two invocations may define the same component id
        # without colliding.  This is what "互相冲突的片段隔离在相应调用" requires.
        self.components: Dict[Tuple[Any, Any], _Components] = {}
        self.templates: Dict[Tuple[Any, Any], _Template] = {}
        self.withdrawn_invocations: Dict[Any, int] = {}  # seq -> at offset
        self._seen: Dict[Tuple[Any, ...], bytes] = {}
        self._confirm_seen: Dict[Tuple[Any, ...], int] = {}
        # (seq, component) -> list of (seq, template) that reference it.
        self._template_dependents: Dict[Tuple[Any, Any], List[Tuple[Any, Any]]] = {}
        # Per-invocation indices so an invocation-level withdrawal is O(batch).
        self._seq_components: Dict[Any, List[Tuple[Any, Any]]] = {}
        self._seq_templates: Dict[Any, List[Tuple[Any, Any]]] = {}

        self.out_records: List[Dict[str, Any]] = []
        self.conflicts: List[Dict[str, Any]] = []
        self.invalid_events: List[Dict[str, Any]] = []
        self.first_preview_offset: Optional[int] = None
        self.first_preview_index: Optional[int] = None
        self.first_preview_ordinal: Optional[int] = None

        self.stats = {
            "events": 0,
            "fragments": 0,
            "components": 0,
            "templates": 0,
            "confirms": 0,
            "withdraws": 0,
            "previews": 0,
            "submissions": 0,
            "releases": 0,
            "duplicates": 0,
            "conflicts": 0,
            "invalid": 0,
        }
        self.max_pending_templates = 0
        self.max_unresolved_refs = 0
        self.max_refs_per_pending = 0
        self._pending_count = 0
        self._unresolved_sum = 0
        self.pending_after_withdraw: List[Dict[str, Any]] = []
        self._submit_ordinal = 0

    # -- ingestion ---------------------------------------------------------

    def ingest(self, rec: Record) -> None:
        val = rec.value
        at = rec.consumed
        self.stats["events"] += 1
        if not isinstance(val, dict) or "__invalid__" in val:
            self._invalid(rec, "not_an_object")
            return
        seq = val.get("seq", val.get("call", val.get("invocation")))
        if seq is None:
            self._invalid(rec, "missing_seq")
            return
        raw_kind = val.get("kind", val.get("type", val.get("event")))
        if not isinstance(raw_kind, str):
            self._invalid(rec, "missing_kind")
            return
        kind = _KIND_MAP.get(raw_kind.lower())
        if kind is None:
            self._invalid(rec, "unknown_kind:" + raw_kind)
            return
        # Deduplicate / isolate at the event level.
        ident = self._identity(seq, kind, val)
        if ident is None:
            self._invalid(rec, "malformed_identity")
            return
        digest = _digest(_canon(val))
        prev = self._seen.get(ident)
        if prev is not None:
            if prev == digest:
                self.stats["duplicates"] += 1
                return
            self._conflict(seq, kind, ident, at)
            return

        if kind == "fragment":
            self._fragment(seq, val)
        elif kind == "component":
            self._component(seq, val, at, rec.index)
        elif kind == "template":
            self._template_event(seq, val, at, rec.index)
        elif kind == "confirm":
            self._confirm(seq, val, at)
        elif kind == "withdraw":
            self._withdraw(seq, val, at)
        self._seen[ident] = digest

    # -- event handlers ----------------------------------------------------

    def _fragment(self, seq: Any, val: Dict[str, Any]) -> None:
        cid, fid, text, size = self._frag_fields(val)
        if cid is None or fid is None:
            self._invalid_val(seq, "fragment_missing_fields")
            return
        key = (seq, cid)
        comp = self.components.get(key)
        if comp is None:
            comp = _Components(seq, cid)
            self.components[key] = comp
            self._seq_components.setdefault(seq, []).append(key)
        if comp.completed:
            # The component already closed; a late fragment cannot change it.
            self._invalid_val(seq, "late_fragment")
            return
        if not isinstance(text, str):
            text = "" if text is None else str(text)
        prev = comp.fragments.get(fid)
        if prev is not None:
            if prev == text and comp.frag_sizes.get(fid) == size:
                self.stats["duplicates"] += 1
            else:
                self._conflict(seq, "fragment", ("same_frag", cid, fid), -1)
            return
        comp.fragments[fid] = text
        comp.frag_sizes[fid] = size
        self.stats["fragments"] += 1

    def _component(self, seq: Any, val: Dict[str, Any], at: int, index: int) -> None:
        cid = self._component_id(val)
        if cid is None:
            self._invalid_val(seq, "component_missing_id")
            return
        key = (seq, cid)
        comp = self.components.get(key)
        if comp is None:
            comp = _Components(seq, cid)
            self.components[key] = comp
            self._seq_components.setdefault(seq, []).append(key)
        if comp.completed:
            return
        comp.completed = True
        if "size" in val:
            comp.size = val["size"]
        elif comp.frag_sizes:
            comp.size = comp.frag_sizes[max(comp.frag_sizes, key=_frag_sort_key)]
        else:
            comp.size = None
        if isinstance(val.get("text"), str):
            comp.text = val["text"]
        else:
            comp.text = "".join(comp.fragments[k]
                                for k in sorted(comp.fragments, key=_frag_sort_key))
        comp.data = val.get("data", val.get("params", val.get("payload")))
        self.stats["components"] += 1
        # -- preview is available the moment the component closes ---------
        comp.previewed = True
        comp.preview_at = at
        self.stats["previews"] += 1
        if self.first_preview_offset is None:
            self.first_preview_offset = at
            self.first_preview_index = index
            self.first_preview_ordinal = self.stats["previews"]
        self._emit({
            "type": "preview",
            "component": cid,
            "seq": seq,
            "size": comp.size,
            "text": comp.text,
            "at": at,
        })
        # Re-evaluate layouts in this batch that depend on this component.
        dep_key = (seq, cid)
        for tkey in self._template_dependents.get(dep_key, ()):
            t = self.templates.get(tkey)
            if t is not None and t.status == _PENDING:
                self._evaluate(t, at)

    def _template_event(self, seq: Any, val: Dict[str, Any], at: int, index: int) -> None:
        tid = val.get("template", val.get("layout", val.get("sample")))
        if tid is None:
            self._invalid_val(seq, "template_missing_id")
            return
        raw_refs = val.get("refs", val.get("components", val.get("dependencies")))
        refs = self._normalise_refs(raw_refs)
        if refs is None:
            self._invalid_val(seq, "template_missing_refs")
            return
        if len(refs) < self.min_refs:
            self._emit({
                "type": "reject",
                "template": tid,
                "seq": seq,
                "reason": "refs_too_few",
                "refs": refs,
                "at": at,
            })
            self.stats["invalid"] += 1
            return
        t = self.templates.get((seq, tid))
        if t is not None:
            if t.refs != refs:
                self._conflict(seq, "template", ("same_template", tid), at)
                return
            self.stats["duplicates"] += 1
            return
        t = _Template(seq, tid, refs)
        tkey = (seq, tid)
        self.templates[tkey] = t
        self._seq_templates.setdefault(seq, []).append(tkey)
        self._pending_count += 1
        for cid in refs:
            comp = self.components.get((seq, cid))
            if comp is None or not comp.completed or comp.withdrawn:
                t.unresolved += 1
        self._unresolved_sum += t.unresolved
        if t.unresolved > self.max_refs_per_pending:
            self.max_refs_per_pending = t.unresolved
        for cid in refs:
            self._template_dependents.setdefault((seq, cid), []).append(tkey)
        self.stats["templates"] += 1
        # A confirm may already have arrived ahead of the template.
        if self._find_confirm(seq, tid):
            t.confirmed = True
        self._evaluate(t, at)
        self._update_pending_metrics()

    def _confirm(self, seq: Any, val: Dict[str, Any], at: int) -> None:
        tid = val.get("template", val.get("layout", val.get("sample")))
        if tid is None:
            self._invalid_val(seq, "confirm_missing_template")
            return
        key = ("confirm", _hashable_id(seq), _hashable_id(tid))
        if key in self._confirm_seen:
            self.stats["duplicates"] += 1
            return
        self._confirm_seen[key] = at
        self.stats["confirms"] += 1
        t = self.templates.get((seq, tid))
        if t is not None:
            if not t.confirmed:
                t.confirmed = True
                t.confirmed_at = at
                if t.status == _PENDING:
                    self._evaluate(t, at)
        # else: kept for when the template event arrives.

    def _withdraw(self, seq: Any, val: Dict[str, Any], at: int) -> None:
        target_kind = None
        target = None
        if val.get("template", val.get("layout")) is not None:
            target_kind, target = "template", val.get("template", val.get("layout"))
        elif val.get("component") is not None:
            target_kind, target = "component", val["component"]
        elif val.get("target") is not None:
            tv = val["target"]
            if isinstance(tv, dict):
                target = tv.get("component", tv.get("template", tv.get("id")))
                target_kind = "template" if ("template" in tv) else "component"
            else:
                target = tv
                target_kind = val.get("target_kind", "component")
        self.stats["withdraws"] += 1

        if target_kind is None:
            self._withdraw_invocation(seq, at)
        elif target_kind == "component":
            self._withdraw_component(seq, target, at)
        else:
            self._withdraw_template(seq, target, at)

        pending = sum(1 for t in self.templates.values() if t.status == _PENDING)
        self.pending_after_withdraw.append(
            {"at": at, "seq": seq, "pending_templates": pending}
        )

    # -- withdrawal helpers ------------------------------------------------

    def _withdraw_invocation(self, seq: Any, at: int) -> None:
        if seq in self.withdrawn_invocations:
            self.stats["duplicates"] += 1
            return
        self.withdrawn_invocations[seq] = at
        self._emit({"type": "withdraw", "target_kind": "invocation", "target": seq,
                    "seq": seq, "at": at})
        # Components owned by this invocation become withdrawn (preview
        # history remains readable).
        for key in self._seq_components.get(seq, ()):
            comp = self.components.get(key)
            if comp is not None:
                comp.withdrawn = True
        # Every pending layout of this batch is released.
        for tkey in self._seq_templates.get(seq, ()):
            t = self.templates.get(tkey)
            if t is not None and t.status == _PENDING:
                self._release(t, "invocation_withdrawn", list(t.refs), at)
        self._recompute_pending()

    def _withdraw_component(self, seq: Any, cid: Any, at: int) -> None:
        key = (seq, cid)
        comp = self.components.get(key)
        if comp is None:
            comp = _Components(seq, cid)
            comp.withdrawn = True
            self.components[key] = comp
            self._seq_components.setdefault(seq, []).append(key)
        elif comp.withdrawn:
            self.stats["duplicates"] += 1
            return
        comp.withdrawn = True
        self._emit({"type": "withdraw", "target_kind": "component", "target": cid,
                    "seq": seq, "at": at})
        for tkey in self._template_dependents.get(key, ()):
            t = self.templates.get(tkey)
            if t is not None and t.status == _PENDING:
                self._evaluate(t, at)

    def _withdraw_template(self, seq: Any, tid: Any, at: int) -> None:
        t = self.templates.get((seq, tid))
        if t is None:
            self._emit({"type": "withdraw", "target_kind": "template", "target": tid,
                        "seq": seq, "at": at, "note": "unknown_template"})
            return
        if t.withdrawn:
            self.stats["duplicates"] += 1
            return
        t.withdrawn = True
        self._emit({"type": "withdraw", "target_kind": "template", "target": tid,
                    "seq": source_seq, "at": at})
        if t.status == _PENDING:
            self._release(t, "template_withdrawn", list(t.refs), at)

    # -- evaluation --------------------------------------------------------

    def _evaluate(self, t: _Template, at: int) -> None:
        if t.status != _PENDING:
            return
        if t.withdrawn:
            self._release(t, "template_withdrawn", list(t.refs), at)
            return
        if t.seq in self.withdrawn_invocations:
            self._release(t, "invocation_withdrawn", list(t.refs), at)
            return
        missing: List[Any] = []
        withdrawn_refs: List[Any] = []
        for cid in t.refs:
            comp = self.components.get((t.seq, cid))
            if comp is not None and comp.withdrawn:
                # A withdrawn reference can never complete, so any layout
                # depending on it (previewed or not) is released rather than
                # left waiting forever.
                withdrawn_refs.append(cid)
            elif comp is None or not comp.completed:
                missing.append(cid)
        # Track how many references are still outstanding (completed-or-not).
        self._set_unresolved(t, len(missing) + len(withdrawn_refs))
        if withdrawn_refs:
            self._release(t, "dependency_withdrawn", withdrawn_refs, at)
            return
        if missing:
            # Still waiting; nothing to submit yet.
            self._update_pending_metrics()
            return
        if not t.confirmed:
            self._update_pending_metrics()
            return
        self._submit(t, at)

    def _set_unresolved(self, t: _Template, newval: int) -> None:
        self._unresolved_sum += newval - t.unresolved
        t.unresolved = newval
        if newval > self.max_refs_per_pending:
            self.max_refs_per_pending = newval

    def _submit(self, t: _Template, at: int) -> None:
        t.status = _SUBMITTED
        t.submitted_at = at
        t.ordinal = self._submit_ordinal
        self._submit_ordinal += 1
        self._pending_count -= 1
        self._set_unresolved(t, 0)
        comps = []
        for cid in t.refs:
            comp = self.components[(t.seq, cid)]
            comps.append({"component": cid, "text": comp.text, "size": comp.size})
        self.stats["submissions"] += 1
        self._emit({
            "type": "submit",
            "template": t.tid,
            "seq": t.seq,
            "refs": list(t.refs),
            "components": comps,
            "at": at,
            "ordinal": t.ordinal,
        })
        self._update_pending_metrics()

    def _release(self, t: _Template, reason: str, refs: List[Any], at: int) -> None:
        if t.status != _PENDING:
            return
        t.status = _RELEASED
        t.release_reason = reason
        t.released_refs = list(refs)
        self._pending_count -= 1
        self._set_unresolved(t, 0)
        self.stats["releases"] += 1
        self._emit({
            "type": "release",
            "template": t.tid,
            "seq": t.seq,
            "reason": reason,
            "refs": list(refs),
            "at": at,
        })
        self._update_pending_metrics()

    # -- EOF ---------------------------------------------------------------

    def finish(self) -> None:
        """Emit ``missing`` reports for layouts still pending at end of input."""
        union_missing: List[Any] = []
        seen_missing = set()
        for t in self.templates.values():
            if t.status != _PENDING:
                continue
            missing = []
            for cid in t.refs:
                comp = self.components.get((t.seq, cid))
                if comp is None or not comp.completed:
                    missing.append(cid)
                    mk = (t.seq, _hashable_id(cid))
                    if mk not in seen_missing:
                        seen_missing.add(mk)
                        union_missing.append(cid)
            self._emit({
                "type": "missing",
                "template": t.tid,
                "seq": t.seq,
                "missing_refs": missing,
                "confirmed": t.confirmed,
                "at_eof": True,
            })
        self.missing_components = union_missing

    # -- metrics -----------------------------------------------------------

    def _update_pending_metrics(self) -> None:
        """O(1) running max of pending layouts.

        The pending *count* and per-template unresolved-ref *counts* are
        maintained incrementally by the state transitions, so this stays
        constant-time per event.  Exact end-of-run values are recomputed once
        in :meth:`metrics`."""
        n = self._pending_count
        if n > self.max_pending_templates:
            self.max_pending_templates = n
        u = self._unresolved_sum
        if u > self.max_unresolved_refs:
            self.max_unresolved_refs = u

    def _recompute_pending(self) -> None:
        """Recompute cached pending counters by walking live templates (used
        after withdrawals change dependency withdrawal state)."""
        pending = 0
        unresolved = 0
        for t in self.templates.values():
            if t.status == _PENDING:
                pending += 1
                r = t.unresolved
                if r > 0:
                    unresolved += r
        self._pending_count = pending
        self._unresolved_sum = unresolved

    def metrics(self) -> Dict[str, Any]:
        self._recompute_pending()
        return {
            "events": self.stats["events"],
            "fragments": self.stats["fragments"],
            "components": self.stats["components"],
            "templates": self.stats["templates"],
            "confirms": self.stats["confirms"],
            "withdraws": self.stats["withdraws"],
            "previews": self.stats["previews"],
            "submissions": self.stats["submissions"],
            "releases": self.stats["releases"],
            "duplicates": self.stats["duplicates"],
            "conflicts": len(self.conflicts),
            "invalid": len(self.invalid_events),
            "first_preview_offset": self.first_preview_offset,
            "first_preview_index": self.first_preview_index,
            "max_pending_templates": self.max_pending_templates,
            "max_unresolved_refs": self.max_unresolved_refs,
            "max_refs_per_pending": self.max_refs_per_pending,
            "pending_after_withdraw": self.pending_after_withdraw,
            "missing_components": getattr(self, "missing_components", []),
        }

    # -- helpers -----------------------------------------------------------

    def _identity(self, seq: Any, kind: str, val: Dict[str, Any]) -> Optional[Tuple[Any, ...]]:
        s = _hashable_id(seq)
        if kind == "fragment":
            cid = self._component_id(val)
            fid = val.get("frag_id", val.get("fragment_id", val.get("index")))
            if cid is None or fid is None:
                return None
            return ("fragment", s, _hashable_id(cid), _hashable_id(fid))
        if kind == "component":
            cid = self._component_id(val)
            if cid is None:
                return None
            return ("component", s, _hashable_id(cid))
        if kind == "template":
            tid = val.get("template", val.get("layout", val.get("sample")))
            if tid is None:
                return None
            return ("template", s, _hashable_id(tid))
        if kind == "confirm":
            tid = val.get("template", val.get("layout", val.get("sample")))
            if tid is None:
                return None
            return ("confirm", s, _hashable_id(tid))
        if kind == "withdraw":
            return ("withdraw", s, _canon(val))
        return None

    def _find_confirm(self, seq: Any, tid: Any) -> bool:
        return ("confirm", _hashable_id(seq), _hashable_id(tid)) in self._confirm_seen

    def _component_id(self, val: Dict[str, Any]) -> Any:
        cid = val.get("component", val.get("component_id", val.get("id")))
        if isinstance(cid, dict):
            cid = cid.get("component", cid.get("id"))
        return cid

    def _frag_fields(self, val: Dict[str, Any]):
        cid = self._component_id(val)
        fid = val.get("frag_id", val.get("fragment_id", val.get("index")))
        text = val.get("text", val.get("content"))
        size = val.get("size")
        return cid, fid, text, size

    def _normalise_refs(self, raw: Any) -> Optional[List[Any]]:
        if raw is None:
            return None
        if isinstance(raw, (list, tuple)):
            out = []
            seen = set()
            for r in raw:
                cid = r
                if isinstance(r, dict):
                    cid = r.get("component", r.get("id"))
                h = _hashable_id(cid)
                if h in seen:
                    continue
                seen.add(h)
                out.append(cid)
            return out
        # A single ref is accepted but will fail the >=2 check.
        return [raw]

    def _conflict(self, seq: Any, kind: str, ident: Tuple[Any, ...], at: int) -> None:
        self.stats["conflicts"] += 1
        rec = {
            "type": "conflict",
            "seq": seq,
            "kind": kind,
            "identity": [repr(x) for x in ident],
            "at": at,
        }
        self.conflicts.append(rec)
        self._emit(rec)

    def _invalid(self, rec: Record, reason: str) -> None:
        self.stats["invalid"] += 1
        out = {
            "type": "invalid",
            "reason": reason,
            "at": rec.consumed,
            "record_index": rec.index,
            "raw": rec.value.get("__invalid__") if isinstance(rec.value, dict) else None,
        }
        self.invalid_events.append(out)
        self._emit(out)

    def _invalid_val(self, seq: Any, reason: str) -> None:
        self.stats["invalid"] += 1
        out = {"type": "invalid", "reason": reason, "seq": seq}
        self.invalid_events.append(out)
        self._emit(out)

    def _emit(self, rec: Dict[str, Any]) -> None:
        self.out_records.append(rec)
