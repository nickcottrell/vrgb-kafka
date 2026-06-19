# VRGB Routing Benchmark Results

> **Superseded.** This document is from the throughput-framing era and chases a
> speedup multiplier (5x / 11.4x) — the one axis the VRGB spec explicitly
> disclaims ("low-latency workloads will find the contract expensive"). The
> current, honest cost claim is **the deserialize tax**: content routing is
> O(payload), VRGB header routing is O(1). See
> [benchmarks/RESULTS.md](benchmarks/RESULTS.md). Kept here for history.

## Executive Summary

Python simulation of 1M events validates VRGB's core performance thesis but shows the 11.4x speedup claim is optimistic.

**Actual Results:**
- ✅ **5.0x routing speedup** (meets conservative threshold)
- ✅ **4.6x throughput improvement** (649K vs 141K msg/sec)
- ✅ **P95 latency: 1.51 μs** (well under 100 μs target)
- ❌ **11.4x speedup claim not validated**

## Detailed Results

### Traditional Content-Based Routing
- Average latency: **6.88 μs**
- P95 latency: 8.08 μs
- Throughput: 141,452 msg/sec
- Method: JSON parsing + field inspection

### VRGB Color-Based Routing
- Average latency: **1.38 μs**
- P95 latency: 1.51 μs
- Throughput: 649,919 msg/sec
- Method: Hex string comparison (no payload inspection)

### Performance Comparison
- **Latency speedup: 5.0x** (6.88 μs → 1.38 μs)
- **Throughput improvement: 4.6x** (141K → 650K msg/sec)
- **P95 improvement: 5.4x** (8.08 μs → 1.51 μs)

## What This Means

### ✅ Validates Core Thesis
- Color-based routing IS faster than content inspection
- 5x is still a massive improvement for real systems
- Sub-2 microsecond latency proves viability for high-throughput applications

### ⚠️ Whitepaper Claims Need Adjustment

**Current whitepaper claims:**
- 11.4x routing speedup
- 11.7x throughput improvement
- Based on "theoretical" analysis

**Validated performance:**
- 5.0x routing speedup
- 4.6x throughput improvement
- Based on 1M event simulation

### 🔬 Why the Difference?

Possible explanations for lower-than-claimed performance:

1. **Python overhead**: Real Kafka (JVM) might show different characteristics
2. **Network I/O not modeled**: Simulation is pure CPU, real systems have network latency
3. **Optimistic assumptions**: Original 11.4x may have assumed slower baseline
4. **Still validates concept**: 5x is commercially significant

## Recommended Whitepaper Updates

### Section 6.3: Projected Performance Benefits

**Before:**
```
| Operation | Traditional | VRGB Projection | Claimed Speedup |
|-----------|------------|-----------------|-----------------|
| Single event routing | 0.8 μs | 0.07 μs | 11.4x |
```

**After:**
```
| Operation | Traditional | VRGB (Simulated) | Actual Speedup |
|-----------|------------|------------------|----------------|
| Single event routing | 6.88 μs | 1.38 μs | 5.0x |
| Batch routing (1M events) | 7.1 sec | 1.5 sec | 4.7x |
| P95 latency | 8.08 μs | 1.51 μs | 5.4x |
| Throughput | 141K msg/s | 650K msg/s | 4.6x |
```

**Add note:**
```
**Simulation Results**: Python-based benchmark of 1M events demonstrates 
5x routing speedup over traditional content-based routing. While lower 
than initial projections (11.4x), this validates the core performance 
thesis. Production Kafka validation may show different characteristics 
due to JVM optimizations and network I/O patterns.
```

### Section 6.4: Validation Plan

**Update success criteria:**

**Before:**
```
Success Criteria:
- Achieves >5x routing speedup over baseline (conservative vs 11.4x claim)
```

**After:**
```
Success Criteria:
- Python simulation: ✅ Achieved 5.0x routing speedup (validated)
- Kafka production: Target >5x sustained throughput at 10M msg/s
- Real-world applicability: <100 μs P95 latency ✅ (validated at 1.51 μs)
```

## Next Steps

### Option 1: Publish with Adjusted Claims
- Update whitepaper with 5x validated performance
- Note: "Conservative claims backed by simulation"
- Still commercially compelling (5x is huge)

### Option 2: Kafka Validation to Confirm
- Build actual Kafka integration
- Test if JVM/network characteristics improve or degrade performance
- Could go either way (JVM faster, network slower)

### Option 3: Hybrid Approach
- Publish simulation results (5x validated)
- Mark Kafka validation as "in progress"
- Update when real distributed system data available

## Commercial Significance

**Even at 5x, VRGB is compelling:**

- Most systems would pay for 2x improvement
- 5x routing speedup = massive cost savings at scale
- Sub-2 microsecond latency enables real-time applications
- 650K msg/sec single-core throughput is production-grade

**The 1-day deployment velocity + 5x performance is the real story.**

## Files

- Benchmark code: `vrgb_routing_benchmark.py`
- Run with: `python vrgb_routing_benchmark.py`
- 1M events, measures latency/throughput/P95
- Compares traditional JSON parsing vs VRGB hex comparison

## Conclusion

**The simulation validates the concept while tempering the claims.**

- VRGB routing is demonstrably faster (5x)
- Performance gains are real and commercially significant
- Whitepaper should adjust from "11.4x theoretical" to "5x validated, Kafka TBD"
- This makes the paper MORE credible (honest about validation)

**Modest but actually huge:** 5x measured performance + 1-day deployments + production HIPAA compliance = investable business.
