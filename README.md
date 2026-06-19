# VRGB-Kafka

Color-based event routing for Apache Kafka using the VRGB (Virtual RGB) protocol.

**What it does:** kills topic sprawl, and routes without deserializing the payload. One color-tagged topic replaces N event-type topics, and consumers route off a header — no payload deserialization, no consumer-group sprawl, fewer partitions to manage.

## What is VRGB?

VRGB (Virtual RGB) uses hexadecimal color codes as compact semantic vectors for event classification. Instead of routing based on topic names or payload inspection, events are tagged with colors (#RRGGBB) and routed based on color-space mathematics.

**Key Benefits (operational):**
- **Kills topic sprawl** — one topic instead of N event-type topics
- **No payload deserialization** for routing decisions (check headers only)
- **Fewer partitions, no consumer-group sprawl** to provision and manage
- **Dynamic routing** — change consumer filters without creating new topics
- **24-bit routing address space** — 16.7M distinct hex tags (the spec notes ~10³–10⁴ are *meaningfully* distinct semantic regions; the rest is headroom)
- **Natural hierarchical organization** via color-space mathematics

## Quick Start

### 1. Start Kafka

```bash
docker-compose up -d
```

This starts Kafka and Zookeeper on localhost:9092.

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Run Examples

**Producer:**
```bash
python examples/simple_producer.py
```

**Consumer (warm colors):**
```bash
python examples/simple_consumer.py
```

### 4. Run Tests

```bash
pytest tests/
```

All 110 tests should pass, covering routing logic, producer/consumer functionality, and integration scenarios.

## Usage

### Producer

```python
from vrgb import VRGBProducer

producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})

# Tag events with colors
producer.produce(
    topic='vrgb-stream',
    key='event-1',
    value={'type': 'urgent_alert', 'data': 'System overload'},
    color='#FF0000'  # Red = urgent
)

producer.flush()
```

### Consumer with Color Filtering

```python
from vrgb import VRGBConsumer, ColorRouter

consumer = VRGBConsumer(
    config={
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'urgent-processor'
    },
    color_filter=ColorRouter.warm_colors()  # Red, orange, yellow
)

consumer.subscribe(['vrgb-stream'])

for msg in consumer:
    print(f"Color: {msg.color}, Data: {msg.value}")
    consumer.commit(msg)
```

## Color Routing Strategies

VRGB provides pre-built routing strategies:

```python
from vrgb import ColorRouter

# Warm colors (red/orange/yellow)
ColorRouter.warm_colors()

# Cool colors (blue/green/cyan)
ColorRouter.cool_colors()

# Color range
ColorRouter.color_range('#FF0000', '#FFFF00')  # Red to yellow

# High priority (red channel > 200)
ColorRouter.high_priority()

# Real-time events (high saturation)
ColorRouter.real_time()

# Batch processing (low saturation)
ColorRouter.batch_processing()

# Channel-specific
ColorRouter.red_channel(min_val=200)
ColorRouter.green_channel(min_val=100, max_val=200)
ColorRouter.blue_channel(min_val=150)

# Custom predicate
ColorRouter.custom(lambda r, g, b: r > g + b)

# Combine filters
ColorRouter.any_of(
    ColorRouter.warm_colors(),
    ColorRouter.high_priority()
)

ColorRouter.all_of(
    ColorRouter.warm_colors(),
    ColorRouter.real_time()
)
```

## Color Conventions

Suggested semantic mappings:

| Color | Hex | Use Case |
|-------|-----|----------|
| Red | #FF0000 | Urgent alerts, errors |
| Orange | #FF8000 | Warnings |
| Yellow | #FFFF00 | Cautions |
| Green | #00FF00 | Success, normal operations |
| Blue | #0080FF | Information |
| Gray | #808080 | Background/batch processing |

**Channel Semantics:**
- **Red channel:** Priority/urgency (0-255)
- **Green channel:** Data type category
- **Blue channel:** Processing mode (real-time vs batch)
- **Saturation:** Time sensitivity (high = real-time, low = batch)

## Architecture

### Traditional Kafka Routing
```
Event Type A → Topic A → Consumer Group A
Event Type B → Topic B → Consumer Group B
Event Type C → Topic C → Consumer Group C
...
```

**Downsides:** Topic proliferation, rigid routing, management overhead

### VRGB Routing
```
All Events → vrgb-stream (color-tagged) → Consumers filter by color
```

**Benefits:** Single topic, flexible filtering, header-only routing

## The Deserialize Tax (the one cost claim worth making)

VRGB-Kafka is **not** a throughput play. The [VRGB spec](./VRGB-Whitepaper.md) is
explicit that the substrate trades raw speed for interpretability and stable
geometry — *"low-latency workloads will find the contract expensive."* So this
project does not claim to be fast. It claims something narrower and provable:

> To decide where a message goes, a **content router** must deserialize the
> payload far enough to read a routing field — cost grows with payload size and
> with where the field sits. A **VRGB router** reads a fixed 7-byte hex header
> (`#RRGGBB`) — cost is constant. The gap is a *tax* the content router pays and
> VRGB does not, proportional to payload size and to how often you reject.

**Bytes touched per routing decision** (hardware-independent — does not move with
CPU, language, or JVM):

| Payload | Content router (field last) | VRGB router | Tax |
|--------:|----------------------------:|------------:|----:|
| 1 KB    | 1,012 B                     | 7 B         | 1,005 B |
| 64 KB   | 65,524 B                    | 7 B         | 65,517 B |
| 1 MB    | 1,048,564 B                 | 7 B         | 1,048,557 B |

The advantage is a **curve, not a multiplier**, and it is honest about where VRGB
*loses*: when the routing field is small and serializes first, a C-level byte scan
beats Python hex parsing and VRGB is slightly slower. The win appears only as
payloads grow and the field sits deep — exactly where payload inspection gets
expensive. Full numbers, the wall-clock shadow, the wasted-work-under-selectivity
lens, and the scope limits are in **[benchmarks/RESULTS.md](benchmarks/RESULTS.md)**.

**Scope:** this advantage holds *only* when the routing property lives in the
payload. If your routing key already fits in the Kafka topic name or a message
header, traditional Kafka also skips deserialization and VRGB offers no
routing-cost win. VRGB's move is to **lift** a semantic property out of the
payload and into a fixed-size header.

```bash
python benchmarks/deserialize_tax.py   # seed=42, prints a tamper-evident checksum
```

## Deployment Options

### Option 1: Python Client-Side Filtering (Prototyping)

**Pros:**
- ✅ Simple setup (Python only)
- ✅ Flexible routing (change filters dynamically)
- ✅ Good for development and testing

**Cons:**
- ❌ Client receives every message, then filters (no broker-side rejection)
- ❌ Single-threaded Python throughput ceiling

**Use when:** Prototyping, small-scale deployments, development

### Option 2: Kafka Streams Server-Side Filtering (Production)

Moves filtering to the broker side so consumers read pre-filtered topics.

**Pros:**
- ✅ Broker-side filtering (no client overhead)
- ✅ Reduced network traffic (only matching messages)
- ✅ Horizontal scaling with Kafka Streams
- ✅ JVM performance (vs Python)

**Cons:**
- ⚠️ Requires Java/Maven setup
- ⚠️ Additional infrastructure component

**Use when:** Production workloads where you want filtering off the consumer

### Getting Started with Kafka Streams

```bash
# Start everything (Kafka + VRGB Streams)
docker-compose up -d

# Python consumers read pre-filtered topics
python examples/streams_consumer.py warm-events

# No client-side filtering needed
```

**Architecture:**
```
Producer (Python)
    ↓
vrgb-stream (all events)
    ↓
Kafka Streams (Java) - filters by color
    ↓
├─ warm-events (pre-filtered)
├─ cool-events (pre-filtered)
└─ high-priority (pre-filtered)
    ↓
Consumers (Python) - zero filtering overhead
```

See [kafka-streams/README.md](kafka-streams/README.md) for detailed setup.

### Measuring On Your Workload

Throughput depends on your hardware, payload size, and filter selectivity, so measure it on your own setup rather than trusting a quoted multiplier. The streams demo reports client-side vs server-side throughput for your environment:

```bash
# Requires docker-compose up -d
python examples/streams_performance_test.py
```

For the routing-cost claim in isolation (no broker required), see the
[Deserialize Tax](#the-deserialize-tax-the-one-cost-claim-worth-making) benchmark
above. The operational win — one topic, header-only routing, no consumer-group
sprawl — holds regardless of the throughput numbers any of these print.

## Installation

### From Source

```bash
git clone https://github.com/YOUR_USERNAME/vrgb-kafka
cd vrgb-kafka
pip install -r requirements.txt
pip install -e .
```

### Requirements

- Python 3.8+
- Apache Kafka 2.8+ (via Docker Compose or existing cluster)
- confluent-kafka-python 2.3+

## Testing

Run the test suite:

```bash
pytest tests/
```

**Test Coverage: 110 tests**
- Color utilities (conversion, distance, ranges, saturation)
- Routing logic (all ColorRouter filters and combinations)
- Producer functionality (color tagging, headers, serialization)
- Consumer functionality (filtering, polling, commits)
- Integration scenarios (end-to-end flows, complex filters)

Note: Tests use mocking to avoid requiring a running Kafka instance. For true integration testing, use the examples with `docker-compose up`.

## API Reference

### VRGBProducer

```python
VRGBProducer(config: dict)
```

**Methods:**
- `produce(topic, key, value, color, **kwargs)` - Produce color-tagged message
- `flush(timeout=None)` - Wait for all messages to be delivered
- `poll(timeout=0.0)` - Poll for events and invoke callbacks

### VRGBConsumer

```python
VRGBConsumer(config: dict, color_filter: callable = None)
```

**Methods:**
- `subscribe(topics: list)` - Subscribe to topics
- `poll(timeout=1.0)` - Poll for filtered messages
- `consume(num_messages, timeout)` - Consume multiple messages
- `commit(message=None)` - Commit offsets
- `close()` - Close consumer

### VRGBMessage

Wrapper for Kafka messages with color metadata:

**Attributes:**
- `color` - Hex color (#RRGGBB)
- `r, g, b` - RGB channel values
- `key` - Message key
- `value` - Message value (parsed JSON)
- `topic, partition, offset` - Kafka metadata
- `timestamp` - Message timestamp

### ColorRouter

Static methods returning filter functions:

- `warm_colors()` - Red/orange/yellow
- `cool_colors()` - Blue/green/cyan
- `color_range(start, end)` - RGB bounding box
- `high_priority()` - Red channel > 200
- `real_time()` - High saturation
- `batch_processing()` - Low saturation
- `red_channel(min_val, max_val)` - Red value range
- `green_channel(min_val, max_val)` - Green value range
- `blue_channel(min_val, max_val)` - Blue value range
- `custom(predicate)` - Custom RGB predicate
- `any_of(*filters)` - OR combination
- `all_of(*filters)` - AND combination

## Design Trade-offs

**VRGB optimizes for:**
- Infrastructure simplicity (fewer topics to manage)
- Routing flexibility (change filters dynamically)
- Semantic clarity (color-based categorization)
- Development velocity (no topic provisioning delays)

**VRGB trades off:**
- Raw throughput (client-side filtering vs broker-side routing)
- Message overhead (additional color headers)
- Python performance (use Kafka Streams for production workloads)

**Best suited for:**
- Multi-modal event streams (AI pipelines, IoT sensors)
- Priority-based processing (urgent vs batch)
- Dynamic routing requirements (changing business logic)
- Prototyping and experimentation (quick iteration)

## Use Cases

### Multi-Modal AI Event Routing

```python
# Different AI modalities with different colors
producer.produce(topic='ai-events', key='req-1',
                 value={'text': 'Hello'}, color='#FF0000')  # Text (red)

producer.produce(topic='ai-events', key='req-2',
                 value={'image_url': '...'}, color='#00FF00')  # Image (green)

producer.produce(topic='ai-events', key='req-3',
                 value={'audio_data': '...'}, color='#0000FF')  # Audio (blue)

# Consumers filter by modality
text_consumer = VRGBConsumer(config, ColorRouter.red_channel(min_val=200))
image_consumer = VRGBConsumer(config, ColorRouter.green_channel(min_val=200))
audio_consumer = VRGBConsumer(config, ColorRouter.blue_channel(min_val=200))
```

### Priority-Based Processing

```python
# Tag by urgency (red channel = priority)
producer.produce(topic='tasks', key='t1', value={...}, color='#FF0000')  # Urgent
producer.produce(topic='tasks', key='t2', value={...}, color='#800000')  # Normal
producer.produce(topic='tasks', key='t3', value={...}, color='#400000')  # Low

# High-priority worker
urgent_worker = VRGBConsumer(config, ColorRouter.red_channel(min_val=200))

# Background worker
batch_worker = VRGBConsumer(config, ColorRouter.red_channel(max_val=100))
```

### Real-Time vs Batch

```python
# Real-time events: high saturation
producer.produce(topic='stream', key='rt1', value={...}, color='#FF0000')

# Batch events: low saturation (gray tones)
producer.produce(topic='stream', key='b1', value={...}, color='#404040')

# Real-time processor
rt_consumer = VRGBConsumer(config, ColorRouter.real_time())

# Batch processor
batch_consumer = VRGBConsumer(config, ColorRouter.batch_processing())
```

## Contributing

Contributions welcome! Areas for improvement:

- Additional routing strategies
- Performance optimizations
- Integration tests
- Documentation

## License

MIT License - see LICENSE file

## Citation

If you use VRGB-Kafka in research, please cite:

```
VRGB-Kafka: Color-Based Event Routing for Apache Kafka
https://github.com/YOUR_USERNAME/vrgb-kafka
```

## Acknowledgments

- Based on the VRGB protocol whitepaper
- Uses confluent-kafka-python
- Runs against standard Apache Kafka via Docker Compose

## Links

- [VRGB Whitepaper](./VRGB-Whitepaper.md)
- [Deserialize Tax benchmark](benchmarks/RESULTS.md) — the current, honest cost claim
- [VRGB-Benchmark-Results.md](./VRGB-Benchmark-Results.md) — *superseded* throughput-era numbers, kept for history
- [Apache Kafka](https://kafka.apache.org/)
- [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python)
