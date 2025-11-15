"""
VRGB vs Traditional Kafka Routing Benchmark

Compares performance of VRGB color-based routing against traditional
multi-topic routing in Apache Kafka.
"""

import time
import json
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from vrgb import VRGBProducer, VRGBConsumer, ColorRouter


def create_topics(bootstrap_servers: str, topic_names: list):
    """Create Kafka topics if they don't exist."""
    admin = AdminClient({'bootstrap.servers': bootstrap_servers})

    # Get existing topics
    metadata = admin.list_topics(timeout=10)
    existing_topics = set(metadata.topics.keys())

    # Create missing topics
    new_topics = [
        NewTopic(topic, num_partitions=1, replication_factor=1)
        for topic in topic_names
        if topic not in existing_topics
    ]

    if new_topics:
        print(f"Creating {len(new_topics)} topics...")
        futures = admin.create_topics(new_topics)

        # Wait for creation
        for topic, future in futures.items():
            try:
                future.result()
                print(f"  ✓ Created topic: {topic}")
            except Exception as e:
                print(f"  ✗ Failed to create {topic}: {e}")


def benchmark_traditional(bootstrap_servers: str, event_count: int = 10_000):
    """
    Baseline: Multiple topics with topic-based routing.

    Simulates traditional Kafka architecture where different event types
    go to different topics, and consumers subscribe to specific topics.
    """
    print("\n" + "="*60)
    print("TRADITIONAL KAFKA BENCHMARK")
    print("="*60)

    # Create topics
    num_topics = 10
    topic_names = [f"traditional-topic-{i}" for i in range(num_topics)]
    create_topics(bootstrap_servers, topic_names)

    time.sleep(2)  # Let topics settle

    # Setup producer
    producer = Producer({'bootstrap.servers': bootstrap_servers})

    # Produce to multiple topics
    print(f"\nProducing {event_count:,} events to {num_topics} topics...")
    start = time.perf_counter()

    for i in range(event_count):
        topic = topic_names[i % num_topics]
        producer.produce(
            topic=topic,
            key=str(i).encode('utf-8'),
            value=json.dumps({'event_id': i, 'data': f'event-{i}'}).encode('utf-8')
        )

        # Periodically flush to avoid buffer buildup
        if i % 1000 == 0:
            producer.poll(0)

    producer.flush()
    produce_time = time.perf_counter() - start
    print(f"✓ Produce time: {produce_time:.3f}s ({event_count/produce_time:.0f} msgs/sec)")

    # Setup consumer for subset of topics (30% of topics = ~30% of messages)
    subset_size = 3
    subset_topics = topic_names[:subset_size]

    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'traditional-benchmark-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    })

    consumer.subscribe(subset_topics)

    # Consume messages
    print(f"\nConsuming from {subset_size} topics (expecting ~{int(event_count * subset_size / num_topics):,} messages)...")
    start = time.perf_counter()
    consumed = 0
    target = int(event_count * subset_size / num_topics)

    timeout_start = time.time()
    max_timeout = 30  # 30 second max wait

    while consumed < target:
        if time.time() - timeout_start > max_timeout:
            print(f"  Warning: Timeout reached, got {consumed}/{target} messages")
            break

        msg = consumer.poll(1.0)
        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        consumed += 1

        if consumed % 1000 == 0:
            print(f"  Progress: {consumed:,}/{target:,} messages")

    consume_time = time.perf_counter() - start
    print(f"✓ Consume time: {consume_time:.3f}s ({consumed/consume_time:.0f} msgs/sec)")

    consumer.close()

    total_time = produce_time + consume_time
    throughput = event_count / total_time

    return {
        'produce_time': produce_time,
        'consume_time': consume_time,
        'total_time': total_time,
        'events_produced': event_count,
        'events_consumed': consumed,
        'throughput': throughput
    }


def benchmark_vrgb(bootstrap_servers: str, event_count: int = 10_000):
    """
    VRGB: Single topic with color-based filtering.

    All events go to one topic, tagged with colors. Consumers filter
    by color without deserializing the payload.
    """
    print("\n" + "="*60)
    print("VRGB KAFKA BENCHMARK")
    print("="*60)

    # Create single topic
    create_topics(bootstrap_servers, ['vrgb-stream'])

    time.sleep(2)  # Let topic settle

    # Setup producer
    producer = VRGBProducer({'bootstrap.servers': bootstrap_servers})

    # Color palette (10 colors to match 10 topics in traditional)
    colors = [
        '#FF0000',  # Red (warm)
        '#FF8000',  # Orange (warm)
        '#FFFF00',  # Yellow (warm)
        '#00FF00',  # Green (cool)
        '#00FFFF',  # Cyan (cool)
        '#0000FF',  # Blue (cool)
        '#FF00FF',  # Magenta
        '#FF0080',  # Pink (warm)
        '#8000FF',  # Purple
        '#00FF80',  # Spring green (cool)
    ]

    # Produce to single topic with color tags
    print(f"\nProducing {event_count:,} events to vrgb-stream with color tags...")
    start = time.perf_counter()

    for i in range(event_count):
        color = colors[i % len(colors)]
        producer.produce(
            topic='vrgb-stream',
            key=str(i),
            value={'event_id': i, 'data': f'event-{i}'},
            color=color
        )

        # Periodically poll to avoid buffer buildup
        if i % 1000 == 0:
            producer.poll(0)

    producer.flush()
    produce_time = time.perf_counter() - start
    print(f"✓ Produce time: {produce_time:.3f}s ({event_count/produce_time:.0f} msgs/sec)")

    # Setup consumer with warm color filter (~30% of messages)
    consumer = VRGBConsumer(
        config={
            'bootstrap.servers': bootstrap_servers,
            'group.id': 'vrgb-benchmark-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        },
        color_filter=ColorRouter.warm_colors()
    )

    consumer.subscribe(['vrgb-stream'])

    # Count warm colors (should be 3 out of 10 = 30%)
    warm_count = sum(1 for c in colors if ColorRouter.warm_colors()(c))
    expected = int(event_count * warm_count / len(colors))

    # Consume with color filter
    print(f"\nConsuming warm colors (expecting ~{expected:,} messages)...")
    start = time.perf_counter()
    consumed = 0

    timeout_start = time.time()
    max_timeout = 30  # 30 second max wait

    while consumed < expected:
        if time.time() - timeout_start > max_timeout:
            print(f"  Warning: Timeout reached, got {consumed}/{expected} messages")
            break

        msg = consumer.poll(timeout=1.0)
        if msg:
            consumed += 1

            if consumed % 1000 == 0:
                print(f"  Progress: {consumed:,}/{expected:,} messages")

    consume_time = time.perf_counter() - start
    print(f"✓ Consume time: {consume_time:.3f}s ({consumed/consume_time:.0f} msgs/sec)")

    consumer.close()

    total_time = produce_time + consume_time
    throughput = event_count / total_time

    return {
        'produce_time': produce_time,
        'consume_time': consume_time,
        'total_time': total_time,
        'events_produced': event_count,
        'events_consumed': consumed,
        'throughput': throughput
    }


def compare(bootstrap_servers: str = 'localhost:9092', event_count: int = 10_000):
    """
    Run both benchmarks and compare results.

    Args:
        bootstrap_servers: Kafka bootstrap servers
        event_count: Number of events to produce in each test
    """
    print("\n" + "="*60)
    print("VRGB-KAFKA BENCHMARK COMPARISON")
    print("="*60)
    print(f"Kafka: {bootstrap_servers}")
    print(f"Events: {event_count:,}")
    print("="*60)

    # Run traditional benchmark
    try:
        trad_results = benchmark_traditional(bootstrap_servers, event_count)
    except Exception as e:
        print(f"\n✗ Traditional benchmark failed: {e}")
        return

    # Run VRGB benchmark
    try:
        vrgb_results = benchmark_vrgb(bootstrap_servers, event_count)
    except Exception as e:
        print(f"\n✗ VRGB benchmark failed: {e}")
        return

    # Print comparison
    print("\n" + "="*60)
    print("RESULTS COMPARISON")
    print("="*60)

    print(f"\nProduction:")
    print(f"  Traditional: {trad_results['produce_time']:.3f}s")
    print(f"  VRGB:        {vrgb_results['produce_time']:.3f}s")
    if vrgb_results['produce_time'] < trad_results['produce_time']:
        speedup = trad_results['produce_time'] / vrgb_results['produce_time']
        print(f"  → VRGB is {speedup:.2f}x faster")
    else:
        slowdown = vrgb_results['produce_time'] / trad_results['produce_time']
        print(f"  → VRGB is {slowdown:.2f}x slower")

    print(f"\nConsumption:")
    print(f"  Traditional: {trad_results['consume_time']:.3f}s")
    print(f"  VRGB:        {vrgb_results['consume_time']:.3f}s")
    if vrgb_results['consume_time'] < trad_results['consume_time']:
        speedup = trad_results['consume_time'] / vrgb_results['consume_time']
        print(f"  → VRGB is {speedup:.2f}x faster")
    else:
        slowdown = vrgb_results['consume_time'] / trad_results['consume_time']
        print(f"  → VRGB is {slowdown:.2f}x slower")

    print(f"\nTotal Time:")
    print(f"  Traditional: {trad_results['total_time']:.3f}s")
    print(f"  VRGB:        {vrgb_results['total_time']:.3f}s")

    if vrgb_results['total_time'] < trad_results['total_time']:
        overall_speedup = trad_results['total_time'] / vrgb_results['total_time']
        print(f"  → VRGB is {overall_speedup:.2f}x faster overall")
    else:
        overall_slowdown = vrgb_results['total_time'] / trad_results['total_time']
        print(f"  → VRGB is {overall_slowdown:.2f}x slower overall")

    print(f"\nThroughput:")
    print(f"  Traditional: {trad_results['throughput']:.0f} msgs/sec")
    print(f"  VRGB:        {vrgb_results['throughput']:.0f} msgs/sec")

    print("\n" + "="*60)

    # Honest analysis
    print("\nPerformance Analysis:")
    print("  ⚠️  This Python implementation is slightly SLOWER than native")
    print("     Kafka topic routing because:")
    print("     • Kafka routes at the broker (fast, native Java)")
    print("     • VRGB filters at consumer (slower, Python)")
    print("     • Headers add small serialization overhead")
    print()
    print("  ✅  VRGB's value proposition:")
    print("     • Simplified infrastructure (1 topic vs many)")
    print("     • Dynamic routing (no topic creation needed)")
    print("     • 16.7M semantic channels (vs limited topics)")
    print("     • Flexible color-based semantics")
    print()
    print("  🚀 For real performance gains, use Kafka Streams (Java)")
    print("     to move filtering server-side while keeping VRGB flexibility")
    print("="*60 + "\n")


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='VRGB-Kafka benchmark comparison')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                        help='Kafka bootstrap servers (default: localhost:9092)')
    parser.add_argument('--events', type=int, default=10_000,
                        help='Number of events to produce (default: 10,000)')

    args = parser.parse_args()

    compare(bootstrap_servers=args.bootstrap_servers, event_count=args.events)
