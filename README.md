# 排版事件消费程序 · Streaming Layout-Event Consumer

A deterministic, local, replayable consumer for **排版助理 (layout-assistant)**
event streams. It ingests UTF-8 JSON event records from arbitrarily sliced byte
chunks, applies them in *complete-event input order*, and produces preview,
submission, withdrawal, release, conflict and missing records that are **byte
-identical regardless of how the input was chunked**.

> 内刊排版助理把一组工具调用片段交给本地预览器。本程序逐块重放、可对照，
> 预览与交稿只处理本地记录，绝不等待整段输入结束。

---

## 快速开始 / Quick start

```bash
# Consume a stream and print every record as it is produced (streaming).
python -m layout_consumer --input stream.ndjson

# Stream from stdin with a specific read size.
cat stream.ndjson | python -m layout_consumer --chunk 7

# Prove chunk-equivalence across 7 slicing schemes (whole / bytewise / random /
# 7-byte / 64 KiB / 64 KiB-burst / random-up-to-4 KiB).
python -m layout_consumer --input stream.ndjson --verify

# Emit records to stdout and run metrics to stderr.
python -m layout_consumer --input stream.ndjson --metrics > records.ndjson
```

Library:

```python
from layout_consumer import process_bytes, process_reference, chunkers

ref   = process_reference(data)            # independent whole-block reference
got   = process_bytes([data])              # single-chunk streaming path
assert got.canonical() == ref.canonical()  # byte-for-byte identical

for name, factory in chunkers(data):       # equivalence over slicing schemes
    assert process_bytes(factory()).canonical() == ref.canonical()
```

Tests and benchmarks:

```bash
pytest -q -m "not slow"          # fast unit/property/equivalence/fuzz tests
pytest -q -m slow                # long-scenario perf + resource budgets
python -m layout_consumer.bench  # 16k-fragment / 2k-invocation benchmark
```

---

## 线格式 / Wire format

The input is a sequence of JSON objects (one event each), separated by any
ASCII whitespace and/or concatenated with no separator. Pretty-printed records
and empty blocks (`{}`) are accepted. A record that never closes (truncation at
EOF) is never emitted.

Every event carries at least:

| field  | meaning                                            |
|--------|----------------------------------------------------|
| `seq`  | the **invocation / 调用号** (integer or string)     |
| `kind` | the event kind (see below)                          |

Alias field names are accepted (`call`/`invocation` for `seq`; `type`/`event`
for `kind`; `component_id`/`id`, `fragment_id`/`index`, `layout`/`sample`, etc.),
so the consumer tolerates slightly different producer vocabularies.

### Kinds 事件类型

| `kind` (aliases) | fields | effect |
|---|---|---|
| `fragment` (`frag`, `chunk`, `text_fragment`) | `component`, `frag_id`, `text`, optional `size`, optional nested `data` | A text/尺寸 fragment of a component. |
| `component` (`complete`, `close`, `component_complete`) | `component`, optional `text` (overrides assembled fragments), optional `size`/`data`/`params` | The component **closes** → immediately previewable. |
| `template` (`layout`, `sample`) | `template`, `refs` (≥ 2 component ids, or `{seq, component}` objects) | A **版样** referencing ≥ 2 completed components. |
| `confirm` (`ack`, `commit`, `finalize`) | `template` | The trailing confirmation. |
| `withdraw` (`cancel`, `retract`, `revoke`) | `component` / `template` / `target`, or none (whole invocation) | Withdraw a component, a layout, or an invocation. |

Fragments are assembled per `frag_id` in ordinal order. A component's text is
the concatenation of its fragments unless the close event supplies `text`.

**批次作用域 / Batch scope.** Components and layouts are scoped *per
invocation* (`seq`), i.e. by `(seq, id)` ("同批"). Two invocations may each
define a component with the same id; they are independent components, not a
conflict, and a layout may only reference components **of its own batch**. A
reference that exists only in another batch is reported `missing` in this
batch.

---

## 语义 / Semantics (all measured by complete-event input order)

1. **预览 / Preview** — a component becomes preview material the instant its
   `component` event closes, *before* the input ends. A `preview` record is
   emitted immediately; **first-preview latency** is recorded.

2. **交稿 / Submission** — a layout submits (`submit` record) **iff**:
   every referenced component is completed and not withdrawn,
   a `confirm` for it was seen, and its invocation is not withdrawn.
   The payload lists components in **reference order** (not arrival order),
   so two equivalent interleavings produce the **same** layout.

3. **等待 / Holding** — a `confirm` that arrives before its dependencies is
   held; the layout submits later, at the moment the last dependency completes.

4. **撤回 / Withdrawal** — withdrawing an already-previewed component
   (`release`, reason `dependency_withdrawn`) releases every **still-unconfirmed**
   layout that depends on it. Other layouts still submit, and **already-submitted
   history remains readable**. Withdrawing an invocation releases that
   invocation's pending layouts (`invocation_withdrawn`).

5. **去重 / Dedup** — an event that repeats the same identity with the **same
   content** produces exactly one effect (`duplicates` counter).

6. **冲突隔离 / Conflict isolation** — two events with the **same identity but
   different content** produce a `conflict` record scoped to the incoming
   `seq`; global state is not mutated by the conflicting copy.

7. **缺件 / Missing at EOF** — layouts still pending when the input ends emit a
   `missing` record naming the references that never completed; the union is
   exposed as `metrics["missing_components"]`.

Emission records are `preview | submit | release | withdraw | reject |
conflict | invalid | missing`. Each carries an absolute `at` byte offset (the
end offset of the record that triggered it), which is itself chunk-invariant.

---

## 保证 / Guarantees

* **分块等价 / Chunk-equivalence.** The streaming path (`process_bytes`, fed
  the source in any slicing — including 1-byte chunks that cut a multibyte
  character or a `\uXXXX` escape in half) and the independent whole-block
  reference (`process_reference`, decoded by a separate whole-buffer scanner)
  emit the identical record stream, byte for byte. Verified for:
  * **short scenarios** — *every single* split point (`len(data)+1` splits);
  * **long scenarios** — bytewise, random, 64 KiB-burst, and whole-block.
* **顺序无关 / Order independence.** Layout payloads and outcomes depend only
  on the complete-event set, not on how components interleave.
* **即时预览 / Immediate preview.** A `preview` is produced as soon as the
  closing record is parsed — a component closed in a stall is already readable.

## 指标 / Metrics

`LayoutEngine.metrics()` / `--metrics` reports, among others:

| metric | meaning |
|---|---|
| `first_preview_offset` / `first_preview_index` | byte offset & record index of the first previewable component |
| `max_pending_templates` | highest count of layouts simultaneously awaiting refs |
| `max_unresolved_refs` | highest **total** outstanding references across all pending layouts |
| `max_refs_per_pending` | highest outstanding references on a **single** layout ("最高等待引用数") |
| `pending_after_withdraw` | pending-layout occupancy snapshot after each withdrawal |
| `missing_components` | references that never completed by EOF |

## 性能 / Performance

Long scenario = **16,000 component fragments over 2,000 interleaved
invocations** (~3.2 MB). Budget: **median ≤ 15 s** after warm-up, **peak RSS
≤ 96 MiB**. Measured (`python -m layout_consumer.bench`, 3-run median in a fresh
subprocess per scheme):

| scheme | median | peak RSS |
|---|---|---|
| whole block | ~0.3 s | ~68 MiB |
| 64 KiB burst | ~0.3 s | ~68 MiB |
| bytewise | ~0.9 s | ~67 MiB |
| random 1–16 B | ~0.5 s | ~67 MiB |
| exact 64 KiB | ~0.3 s | ~68 MiB |

The streaming path only retains the in-progress record plus the engine's
per-component/layout state; it never materialises the whole input at once, so
for the graded scenario peak RSS is dominated by per-event state (~68 MiB for
16k components / 6k layouts), comfortably under the 96 MiB ceiling.

`pytest -m slow` enforces these bounds.

## 设计要点 / Design notes

* `parser.py` — a chunk-boundary-agnostic byte scanner. It tracks JSON nesting
  depth and string/escape state across `feed()` calls, so it only decodes UTF-8
  once a whole record is in hand. Compiled regexes jump over runs of ordinary
  bytes; a single-byte fast path keeps byte-at-a-time feeding cheap. The
  in-progress record is the only buffer retained, so peak memory tracks the
  largest record, not the whole input.
* `engine.py` — the event state machine. Pending/unresolved counters are
  maintained incrementally (O(1) per event), and layouts are re-evaluated when
  their dependencies close or are withdrawn.
* `reference.py` — a deliberately *independent* whole-buffer decoder so the
  equivalence check is not circular.
* `runner.py` — bounded feeding (`_FEED_SLICE`) slices oversized chunks so the
  whole-block path never holds all decoded records at once.
* `bench.py` / `generator.py` — deterministic synthetic streams (empty blocks,
  nested params, escape-splitting fragments, multibyte text, dedup, conflicts,
  withdrawal, truncation).
