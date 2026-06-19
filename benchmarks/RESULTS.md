# The Deserialize Tax — Results

`VRGB-CANARY-TAX-c04060` · seed=42 · checksum `e4c8be54b8d18237`

Reproduce: `python benchmarks/deserialize_tax.py`. The checksum is taken over the
deterministic `bytes_touched` fields only (not wall-clock). If your re-run prints
a different checksum, the code changed or the number was hallucinated.

## The claim under test

VRGB-Kafka is **not** a throughput play — the VRGB spec is explicit that the
substrate trades raw speed for interpretability ("low-latency workloads will find
the contract expensive"). So we do not benchmark speed. We benchmark the one cost
claim that is structural and provable:

> To decide where a message goes, a **content router** must deserialize the
> payload far enough to read a routing field — cost grows with payload size and
> with where the field sits. A **VRGB router** reads a fixed 7-byte hex header —
> cost is constant. The gap is a *tax* the content router pays and VRGB does not.

## Bytes touched per routing decision (the invariant)

This metric is hardware-independent — it does not move with CPU, language, or JVM.
VRGB always touches **7 bytes**. The content router touches as far as it must scan
to find the field.

| Payload | Field first (best case) | Field last (worst case) | VRGB | Tax (field-last) |
|--------:|------------------------:|------------------------:|-----:|-----------------:|
| 16 B    | 20 B                    | 30 B                    | 7 B  | 23 B             |
| 256 B   | 20 B                    | 244 B                   | 7 B  | 237 B            |
| 1 KB    | 20 B                    | 1,012 B                 | 7 B  | 1,005 B          |
| 16 KB   | 20 B                    | 16,372 B                | 7 B  | 16,365 B         |
| 64 KB   | 20 B                    | 65,524 B                | 7 B  | 65,517 B         |
| 1 MB    | 20 B                    | 1,048,564 B             | 7 B  | 1,048,557 B      |

The content router's cost is flat (~20 B) **only** when the routing field happens
to serialize first. It is O(payload) the moment the field sits anywhere else.
VRGB is flat at 7 B regardless of field position, payload size, or document shape.

## Wall-clock (indicative only — single-threaded CPython)

Trust the bytes table above, not these. They are here to show the invariant has a
real runtime shadow, and to show where VRGB **loses**.

| Payload | Field-first speedup | Field-last speedup |
|--------:|--------------------:|-------------------:|
| 16 B    | **0.83×** (VRGB slower) | 0.81× (VRGB slower) |
| 1 KB    | 0.86× (VRGB slower)     | 1.96×              |
| 16 KB   | 0.83× (VRGB slower)     | 5.78×              |
| 64 KB   | 1.46×                   | 15.24×             |
| 1 MB    | 1.69×                   | 735×               |

**Read the losses first.** When the routing field is cheap to find (small payload,
field near the front), VRGB is *slower* — a C-level `bytes.find` beats Python hex
parsing. The win is not universal. It appears only as payloads grow and the field
sits deep, which is exactly where content inspection gets expensive.

## The wasted-work lens

A filter exists to reject. At reject rate ρ, the content router deserializes ρ·N
messages only to throw them away. VRGB reads 7 bytes and rejects. Worst case
(64 KB payload, routing field last):

| Reject rate | Content wasted / 1k msgs | VRGB wasted / 1k msgs |
|------------:|-------------------------:|----------------------:|
| 50%         | ~32 MB                   | ~3.5 KB               |
| 90%         | ~59 MB                   | ~6.3 KB               |
| 99%         | ~65 MB                   | ~6.9 KB               |
| 99.9%       | ~65 MB                   | ~7.0 KB               |

The more selective your consumer, the more deserialization the content router
spends on messages it discards. VRGB's wasted work is bounded by the header size.

## Scope — what this does and does not show

**Holds only when the routing property lives in the payload.** If your routing key
already fits in the Kafka topic name or a message header, traditional Kafka also
skips deserialization and VRGB offers no routing-cost advantage. VRGB's move is to
*lift* a semantic property out of the payload into a fixed-size header.

**The content baseline is steelmanned.** It is not `json.loads`. It is an
early-exit byte scan that stops the instant it finds the field — faster than any
real streaming JSON parser. We measured its best case (field-first) and worst case
(field-last). A full-parse baseline would make VRGB look far better and would be
less honest.

**Does NOT show:** end-to-end Kafka throughput (no broker/network here), that VRGB
beats topic- or header-based routing (it does not — see scope), or anything about
the correctness of the semantic color mapping.
