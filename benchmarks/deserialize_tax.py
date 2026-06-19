"""
The Deserialize Tax
===================

A falsifiable benchmark for the ONE claim VRGB-Kafka can honestly make about
routing cost. It is not a throughput brag. The VRGB spec is explicit that the
substrate trades raw speed for interpretability and stable geometry
(vrgb-spec: "Low-latency workloads will find the contract expensive"). So we do
not claim VRGB is fast. We claim something narrower and provable:

    To make a routing decision, a CONTENT router must deserialize the payload
    far enough to inspect a routing field. Its cost grows with payload size and
    with where the field sits. A VRGB router reads a fixed 7-byte hex header
    (#RRGGBB). Its cost is constant. The advantage is therefore not a fixed
    multiplier -- it is a TAX the content router pays and VRGB does not,
    proportional to payload size and to how often you reject.

Scope of the claim (read this before citing any number):
  - This is only an advantage when the routing-relevant property lives in the
    PAYLOAD. If your routing key already fits in the Kafka topic name or a
    message header, traditional Kafka also avoids deserialization and VRGB
    offers no routing-cost win. VRGB's move is to LIFT a semantic property out
    of the payload and into a fixed-size header.
  - The content baseline is STEELMANNED. It is not full json.loads. It is a
    hyper-optimized early-exit byte scan that stops the instant it finds the
    field -- faster than any real streaming JSON parser. We give the opponent
    the best honest case AND its worst case (field-first vs field-last).
  - The hardware-independent metric is bytes_touched_per_decision. The
    wall-clock numbers are single-threaded CPython and are indicative only;
    they will differ on the JVM, on your CPU, on a Tuesday. The bytes-touched
    invariant does not move. Trust that one.

What this does NOT show:
  - End-to-end Kafka throughput. No broker, no network, no consumer group here.
  - That VRGB beats topic-based or header-based routing (it does not; see scope).
  - Anything about correctness of the semantic color mapping itself.

Verification: deterministic at seed=42. A canary and a SHA-256 checksum over the
canonical metrics are printed at the end and committed in RESULTS.md. If you
re-run and the checksum differs, either the code changed or the result was
hallucinated. Do not trust a quoted number without the matching checksum.
"""

import json
import os
import sys
import time
import random
import hashlib
import statistics

# Use the REAL repo routing primitive, not a reimplementation -- fair to VRGB too.
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from vrgb.colors import hex_to_rgb

CANARY = "VRGB-CANARY-TAX-c04060"
SEED = 42

# Payload sizes to sweep (bytes, approximate serialized size of the JSON doc).
PAYLOAD_SIZES = [16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576]

# Messages timed per (size, position) cell. Whole-loop timing, not per-message
# perf_counter (per-call timing adds more overhead than the work being measured).
N_MESSAGES = 20000
WARMUP = 2000

# The routing target: "is this a high-priority event?"
# Content router answers by finding the "priority" field. VRGB answers by
# reading the red channel of the 7-byte header.
TARGET_PRIORITIES = {"critical", "high"}
PRIORITY_FIELD = b'"priority"'

# Color convention: red channel encodes priority. r > 200 == high priority.
# (Matches vrgb_routing_benchmark.py and the README color table.)
HIGH_PRIORITY_HEX = "#FF0000"   # red channel 255 -> routes
LOW_PRIORITY_HEX = "#3498DB"    # blue-ish, red channel 52 -> rejects


def build_payload(size_bytes, field_last, priority):
    """
    Build a JSON message of approximately size_bytes whose routing field
    ("priority") sits either first (best case for content router) or last
    (worst case). Padding lives in a "data" filler field.
    """
    core_first = '{"priority":"%s","user":"u","data":"' % priority
    core_last_head = '{"data":"'
    core_last_tail = '","priority":"%s","user":"u"}' % priority
    closing = '"}'

    if field_last:
        overhead = len(core_last_head) + len(core_last_tail)
        pad = max(0, size_bytes - overhead)
        doc = core_last_head + ("x" * pad) + core_last_tail
    else:
        overhead = len(core_first) + len(closing)
        pad = max(0, size_bytes - overhead)
        doc = core_first + ("x" * pad) + closing
    return doc.encode("utf-8")


# ---------------------------------------------------------------------------
# The two routers. Each returns (matched: bool, bytes_touched: int).
# ---------------------------------------------------------------------------

def content_route(payload_bytes):
    """
    STEELMAN content router. Early-exit byte scan: find the priority field,
    read its string value, stop. No full parse. bytes_touched = how far into
    the payload we had to read to decide. This is the cheapest honest way to
    inspect a payload field, so it is the strongest opponent.
    """
    idx = payload_bytes.find(PRIORITY_FIELD)
    if idx == -1:
        return (False, len(payload_bytes))  # had to scan everything, found nothing
    # advance past '"priority"' and the ':' and opening quote
    cursor = idx + len(PRIORITY_FIELD)
    # find opening quote of value
    q1 = payload_bytes.find(b'"', cursor)
    q2 = payload_bytes.find(b'"', q1 + 1)
    value = payload_bytes[q1 + 1:q2].decode("ascii", "ignore")
    bytes_touched = q2 + 1  # everything from byte 0 to the end of the value
    return (value in TARGET_PRIORITIES, bytes_touched)


def vrgb_route(header_hex):
    """
    VRGB router. Read the 7-byte hex header, check the red channel. O(1) in
    payload size -- the payload is never touched. bytes_touched = 7.
    """
    r, g, b = hex_to_rgb(header_hex)
    return (r > 200, 7)


# ---------------------------------------------------------------------------
# Measurement
# ---------------------------------------------------------------------------

def time_loop(fn, items):
    """Whole-loop wall clock in microseconds-per-call. Warmup excluded."""
    for it in items[:WARMUP]:
        fn(it)
    start = time.perf_counter()
    for it in items:
        fn(it)
    elapsed = time.perf_counter() - start
    return (elapsed / len(items)) * 1_000_000.0


def run_size(size_bytes, field_last, rng):
    """One sweep cell: build N messages at this size, route both ways."""
    # Half high-priority, half low, shuffled -- realistic mix.
    payloads = []
    headers = []
    for i in range(N_MESSAGES):
        high = rng.random() < 0.5
        prio = rng.choice(("critical", "high")) if high else rng.choice(("low", "background"))
        payloads.append(build_payload(size_bytes, field_last, prio))
        headers.append(HIGH_PRIORITY_HEX if high else LOW_PRIORITY_HEX)

    # bytes touched (deterministic, the invariant)
    content_touch = [content_route(p)[1] for p in payloads]
    vrgb_touch = [vrgb_route(h)[1] for h in headers]

    # wall clock (indicative)
    content_us = time_loop(content_route, payloads)
    vrgb_us = time_loop(vrgb_route, headers)

    return {
        "payload_size": size_bytes,
        "field_position": "last" if field_last else "first",
        "content_bytes_touched_mean": round(statistics.mean(content_touch), 1),
        "vrgb_bytes_touched_mean": round(statistics.mean(vrgb_touch), 1),
        "deserialize_tax_bytes": round(statistics.mean(content_touch) - statistics.mean(vrgb_touch), 1),
        "content_latency_us": round(content_us, 4),
        "vrgb_latency_us": round(vrgb_us, 4),
        "wallclock_speedup": round(content_us / vrgb_us, 2) if vrgb_us > 0 else None,
    }


def selectivity_sweep(size_bytes, rng):
    """
    The wasted-work lens. At reject rate rho, the content router deserializes
    payloads only to throw them away. 'Wasted' = bytes touched for messages that
    were rejected. VRGB wastes ~7 bytes per reject. Shows the win is biggest
    exactly when your consumer is selective -- which is the whole point of a
    filter.
    """
    rows = []
    for reject_rate in (0.5, 0.9, 0.99, 0.999):
        wasted_content = 0
        wasted_vrgb = 0
        n = 5000
        for _ in range(n):
            rejected = rng.random() < reject_rate
            prio = rng.choice(("low", "background")) if rejected else rng.choice(("critical", "high"))
            hdr = LOW_PRIORITY_HEX if rejected else HIGH_PRIORITY_HEX
            # field-last (worst case) so the content router pays full freight on rejects
            payload = build_payload(size_bytes, True, prio)
            matched_c, touched_c = content_route(payload)
            matched_v, touched_v = vrgb_route(hdr)
            if not matched_c:
                wasted_content += touched_c
            if not matched_v:
                wasted_vrgb += touched_v
        rows.append({
            "reject_rate": reject_rate,
            "wasted_content_bytes_per_1k": round(wasted_content / n * 1000, 0),
            "wasted_vrgb_bytes_per_1k": round(wasted_vrgb / n * 1000, 0),
        })
    return rows


def main():
    rng = random.Random(SEED)
    print("=" * 64)
    print("THE DESERIALIZE TAX  --  VRGB-Kafka routing-cost benchmark")
    print("=" * 64)
    print("seed=%d  messages/cell=%d  canary=%s" % (SEED, N_MESSAGES, CANARY))
    print()

    sweep = []
    for size in PAYLOAD_SIZES:
        for field_last in (False, True):
            row = run_size(size, field_last, rng)
            sweep.append(row)
            print("  %8dB  field=%-5s  content_touch=%10.0fB  vrgb_touch=%dB  tax=%10.0fB  wallclock=%6.2fx" % (
                row["payload_size"], row["field_position"],
                row["content_bytes_touched_mean"], row["vrgb_bytes_touched_mean"],
                row["deserialize_tax_bytes"], row["wallclock_speedup"]))

    print()
    print("  WASTED-WORK LENS (field-last, 64KB payload): bytes deserialized for rejected messages")
    waste = selectivity_sweep(65536, rng)
    for w in waste:
        print("    reject %.1f%%  content wastes %12.0f B / 1k msgs   vrgb wastes %6.0f B / 1k msgs" % (
            w["reject_rate"] * 100, w["wasted_content_bytes_per_1k"], w["wasted_vrgb_bytes_per_1k"]))

    results = {
        "canary": CANARY,
        "seed": SEED,
        "n_messages_per_cell": N_MESSAGES,
        "claim": "Content routing cost is O(payload); VRGB header routing is O(1). "
                 "The gap is a deserialize tax proportional to payload size and reject rate.",
        "sweep": sweep,
        "wasted_work_64KB_field_last": waste,
        "scope_limit": "Advantage holds only when the routing property lives in the payload. "
                       "Content baseline is a steelmanned early-exit byte scan. Wall-clock is "
                       "single-threaded CPython and indicative only; bytes_touched is the invariant.",
    }

    # Tamper-evident checksum over the deterministic (non-wallclock) fields.
    canonical = {
        "sweep_bytes": [
            {"payload_size": r["payload_size"], "field_position": r["field_position"],
             "content_bytes_touched_mean": r["content_bytes_touched_mean"],
             "vrgb_bytes_touched_mean": r["vrgb_bytes_touched_mean"],
             "deserialize_tax_bytes": r["deserialize_tax_bytes"]}
            for r in sweep
        ],
        "wasted": waste,
    }
    digest = hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()[:16]
    results["checksum"] = digest

    out_path = os.path.join(os.path.dirname(__file__), "deserialize_tax_results.json")
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)

    print()
    print("  checksum (bytes-touched invariant, seed=42): %s" % digest)
    print("  wrote %s" % out_path)
    print("=" * 64)


if __name__ == "__main__":
    main()
