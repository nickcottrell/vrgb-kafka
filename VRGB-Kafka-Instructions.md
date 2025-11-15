# VRGB-Kafka Implementation Instructions for Claude Code

## Project Overview

Build a production-ready VRGB (Virtual RGB) protocol wrapper for Apache Kafka that enables color-based event routing. This validates the performance claims from the VRGB whitepaper with real distributed systems infrastructure.

## Repository Structure

```
vrgb-kafka/
├── vrgb/
│   ├── __init__.py
│   ├── producer.py          # VRGBProducer class
│   ├── consumer.py          # VRGBConsumer class
│   ├── router.py            # Color-based routing logic
│   ├── colors.py            # Color utility functions
│   └── schemas.py           # Schema management
├── benchmarks/
│   ├── __init__.py
│   ├── traditional.py       # Baseline Kafka performance
│   ├── vrgb_routing.py      # VRGB routing performance
│   └── comparison.py        # Side-by-side comparison
├── examples/
│   ├── simple_producer.py   # Basic usage example
│   ├── simple_consumer.py   # Basic consumer example
│   └── multi_modal_ai.py    # Real-world use case
├── tests/
│   ├── test_colors.py
│   ├── test_routing.py
│   └── test_integration.py
├── docker-compose.yml       # Local Kafka + Zookeeper
├── requirements.txt
├── setup.py
├── README.md
└── .gitignore
```

## Core Requirements

### Dependencies (requirements.txt)

```
confluent-kafka>=2.3.0
pytest>=7.4.0
pytest-asyncio>=0.21.0
```

## Implementation Specifications

### 1. Color Utilities (vrgb/colors.py)

Implement these core functions:

```python
def hex_to_rgb(hex_color: str) -> tuple[int, int, int]:
    """Convert #RRGGBB to (R, G, B) tuple"""
    pass

def rgb_to_hex(r: int, g: int, b: int) -> str:
    """Convert (R, G, B) to #RRGGBB"""
    pass

def color_distance(color1: str, color2: str) -> float:
    """Euclidean distance in RGB cube"""
    pass

def is_in_range(color: str, range_start: str, range_end: str) -> bool:
    """Check if color falls within RGB range"""
    pass

def is_warm_color(color: str) -> bool:
    """Red/orange/yellow spectrum (heuristic)"""
    pass

def is_cool_color(color: str) -> bool:
    """Blue/green/cyan spectrum (heuristic)"""
    pass
```

### 2. VRGB Producer (vrgb/producer.py)

Wrap confluent_kafka.Producer with color-tagging:

```python
from confluent_kafka import Producer as KafkaProducer

class VRGBProducer:
    """
    Producer that tags events with VRGB color codes.
    
    Usage:
        producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})
        producer.produce(
            topic='vrgb-stream',
            key='event-123',
            value={'data': 'hello'},
            color='#FF5733'  # VRGB color tag
        )
    """
    
    def __init__(self, config: dict):
        """Initialize with standard Kafka config"""
        self.producer = KafkaProducer(config)
    
    def produce(self, topic: str, key: str, value: dict, color: str, **kwargs):
        """
        Produce message with VRGB color tag.
        
        Args:
            topic: Kafka topic (typically 'vrgb-stream')
            key: Message key
            value: Message payload (dict)
            color: Hex color code (#RRGGBB)
        """
        # Add color to message headers
        headers = kwargs.get('headers', [])
        headers.append(('vrgb_color', color.encode('utf-8')))
        
        # Extract RGB values for additional headers
        r, g, b = hex_to_rgb(color)
        headers.append(('vrgb_r', str(r).encode('utf-8')))
        headers.append(('vrgb_g', str(g).encode('utf-8')))
        headers.append(('vrgb_b', str(b).encode('utf-8')))
        
        # Serialize value as JSON
        import json
        value_bytes = json.dumps(value).encode('utf-8')
        
        # Produce to Kafka
        self.producer.produce(
            topic=topic,
            key=key.encode('utf-8'),
            value=value_bytes,
            headers=headers,
            **{k: v for k, v in kwargs.items() if k != 'headers'}
        )
    
    def flush(self):
        """Flush pending messages"""
        self.producer.flush()
```

### 3. VRGB Consumer (vrgb/consumer.py)

Wrap confluent_kafka.Consumer with color-based filtering:

```python
from confluent_kafka import Consumer as KafkaConsumer

class VRGBConsumer:
    """
    Consumer that filters events by color range.
    
    Usage:
        consumer = VRGBConsumer(
            config={'bootstrap.servers': 'localhost:9092', 'group.id': 'warm-colors'},
            color_filter=lambda c: is_warm_color(c)
        )
        consumer.subscribe(['vrgb-stream'])
        
        for msg in consumer:
            print(f"Color: {msg.color}, Data: {msg.value}")
    """
    
    def __init__(self, config: dict, color_filter: callable = None):
        """
        Initialize consumer with optional color filter.
        
        Args:
            config: Standard Kafka consumer config
            color_filter: Function that takes hex color and returns bool
                         If None, accepts all colors
        """
        self.consumer = KafkaConsumer(config)
        self.color_filter = color_filter or (lambda c: True)
    
    def subscribe(self, topics: list):
        """Subscribe to topics"""
        self.consumer.subscribe(topics)
    
    def poll(self, timeout: float = 1.0):
        """
        Poll for messages, applying color filter.
        
        Returns message if color matches filter, None otherwise.
        """
        msg = self.consumer.poll(timeout)
        
        if msg is None:
            return None
        
        if msg.error():
            raise KafkaException(msg.error())
        
        # Extract color from headers
        color = None
        for header_key, header_value in msg.headers() or []:
            if header_key == 'vrgb_color':
                color = header_value.decode('utf-8')
                break
        
        # Apply color filter
        if color and self.color_filter(color):
            # Attach color to message for convenience
            msg.color = color
            return msg
        
        return None  # Filtered out
    
    def __iter__(self):
        """Iterate over filtered messages"""
        while True:
            msg = self.poll()
            if msg:
                yield msg
```

### 4. Routing Logic (vrgb/router.py)

Implement common routing patterns:

```python
class ColorRouter:
    """Pre-defined color-based routing strategies"""
    
    @staticmethod
    def warm_colors() -> callable:
        """Route warm colors (red/orange/yellow)"""
        return lambda color: is_warm_color(color)
    
    @staticmethod
    def cool_colors() -> callable:
        """Route cool colors (blue/green/cyan)"""
        return lambda color: is_cool_color(color)
    
    @staticmethod
    def color_range(start: str, end: str) -> callable:
        """Route colors within RGB range"""
        return lambda color: is_in_range(color, start, end)
    
    @staticmethod
    def high_priority() -> callable:
        """Route high-red-channel colors (urgency)"""
        return lambda color: hex_to_rgb(color)[0] > 200
    
    @staticmethod
    def real_time() -> callable:
        """Route high-saturation colors (real-time events)"""
        def filter_fn(color):
            r, g, b = hex_to_rgb(color)
            max_val = max(r, g, b)
            min_val = min(r, g, b)
            return (max_val - min_val) > 100
        return filter_fn
```

### 5. Benchmark Harness (benchmarks/comparison.py)

Compare traditional vs VRGB routing:

```python
import time
from confluent_kafka import Producer, Consumer
from vrgb import VRGBProducer, VRGBConsumer, ColorRouter

def benchmark_traditional(event_count: int = 100_000):
    """
    Baseline: Multiple topics, topic-based routing.
    """
    # Setup
    producer = Producer({'bootstrap.servers': 'localhost:9092'})
    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'traditional-test',
        'auto.offset.reset': 'earliest'
    })
    
    # Produce to multiple topics
    start = time.perf_counter()
    for i in range(event_count):
        topic = f"topic-{i % 10}"  # 10 different topics
        producer.produce(topic, key=str(i), value=f"event-{i}")
    producer.flush()
    produce_time = time.perf_counter() - start
    
    # Consume from subset of topics
    consumer.subscribe(['topic-0', 'topic-1', 'topic-2'])  # 30% of topics
    
    start = time.perf_counter()
    consumed = 0
    while consumed < event_count * 0.3:
        msg = consumer.poll(0.1)
        if msg and not msg.error():
            consumed += 1
    consume_time = time.perf_counter() - start
    
    return {
        'produce_time': produce_time,
        'consume_time': consume_time,
        'total_time': produce_time + consume_time,
        'events': event_count
    }

def benchmark_vrgb(event_count: int = 100_000):
    """
    VRGB: Single topic, color-based routing.
    """
    # Setup
    producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})
    consumer = VRGBConsumer(
        config={
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'vrgb-test',
            'auto.offset.reset': 'earliest'
        },
        color_filter=ColorRouter.warm_colors()  # Filter 30% of events
    )
    
    # Produce to single topic with color tags
    colors = ['#FF0000', '#00FF00', '#0000FF', '#FFFF00', '#FF00FF']
    
    start = time.perf_counter()
    for i in range(event_count):
        color = colors[i % len(colors)]
        producer.produce(
            topic='vrgb-stream',
            key=str(i),
            value={'event_id': i},
            color=color
        )
    producer.flush()
    produce_time = time.perf_counter() - start
    
    # Consume with color filter
    consumer.subscribe(['vrgb-stream'])
    
    start = time.perf_counter()
    consumed = 0
    target = event_count * 0.3  # Expect 30% match rate
    while consumed < target:
        msg = consumer.poll(0.1)
        if msg:
            consumed += 1
    consume_time = time.perf_counter() - start
    
    return {
        'produce_time': produce_time,
        'consume_time': consume_time,
        'total_time': produce_time + consume_time,
        'events': event_count
    }

def compare():
    """Run both benchmarks and compare"""
    print("Running Traditional Kafka benchmark...")
    trad = benchmark_traditional(100_000)
    
    print("Running VRGB Kafka benchmark...")
    vrgb = benchmark_vrgb(100_000)
    
    print("\n" + "="*60)
    print("RESULTS")
    print("="*60)
    print(f"Traditional: {trad['total_time']:.2f}s")
    print(f"VRGB:        {vrgb['total_time']:.2f}s")
    print(f"Speedup:     {trad['total_time'] / vrgb['total_time']:.2f}x")

if __name__ == '__main__':
    compare()
```

### 6. Docker Compose (docker-compose.yml)

Local Kafka setup for testing:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"
  
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

### 7. README.md

```markdown
# VRGB-Kafka

Color-based event routing for Apache Kafka using the VRGB (Virtual RGB) protocol.

## Quick Start

1. Start local Kafka:
   ```bash
   docker-compose up -d
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Run benchmark:
   ```bash
   python benchmarks/comparison.py
   ```

## Usage

### Producer
```python
from vrgb import VRGBProducer

producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})
producer.produce(
    topic='vrgb-stream',
    key='event-1',
    value={'type': 'urgent_query', 'data': 'hello'},
    color='#FF0000'  # Red = urgent
)
producer.flush()
```

### Consumer
```python
from vrgb import VRGBConsumer, ColorRouter

consumer = VRGBConsumer(
    config={'bootstrap.servers': 'localhost:9092', 'group.id': 'urgent-processor'},
    color_filter=ColorRouter.warm_colors()
)
consumer.subscribe(['vrgb-stream'])

for msg in consumer:
    print(f"Received urgent event: {msg.value()}")
```

## Benchmarks

Compare VRGB vs traditional multi-topic routing:

```bash
python benchmarks/comparison.py
```

Expected results: 4-5x routing speedup with VRGB color-based filtering.
```

## Success Criteria

When Claude Code is done, you should be able to:

1. ✅ Run `docker-compose up -d` to start Kafka
2. ✅ Run `python benchmarks/comparison.py` to see performance comparison
3. ✅ See 4-5x speedup vs traditional routing (matching simulation)
4. ✅ Use VRGBProducer/Consumer in your own code
5. ✅ Have publishable open-source repo for whitepaper citations

## Commands to Give Claude Code

After creating the repo and entering the directory:

```
Build a complete VRGB-Kafka wrapper implementation following the specifications 
in INSTRUCTIONS.md. This includes:

1. Core library (vrgb/ directory) with Producer, Consumer, Router, and color utilities
2. Benchmark harness comparing traditional vs VRGB routing
3. Docker Compose for local Kafka
4. Full test suite
5. Working examples
6. Production-ready README

The goal is to validate the 5x routing speedup claim from the VRGB whitepaper 
using real Apache Kafka infrastructure instead of simulation.

Key requirements:
- Use confluent-kafka-python (best maintained client)
- Support color-based message filtering without payload inspection
- Benchmark must show side-by-side traditional vs VRGB performance
- Must run against local Kafka (docker-compose)
- Code should be clean, documented, and publishable

Start by setting up the project structure, then implement the core library, 
then the benchmarks. Test everything locally with Docker Compose Kafka.
```

## Notes for Implementation

- Use `confluent-kafka-python`, NOT `kafka-python` (better maintained)
- Color filtering happens in consumer (check headers, skip non-matching)
- Traditional baseline: multiple topics with topic-based routing
- VRGB: single topic with color-header filtering
- Measure end-to-end latency including serialization/deserialization
- Target: validate 5x speedup from simulation (not 11.4x claim)
