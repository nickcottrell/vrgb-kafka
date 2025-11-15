"""
Simple VRGB Consumer Example

Demonstrates basic usage of VRGBConsumer with color filtering.
"""

from vrgb import VRGBConsumer, ColorRouter
import signal
import sys


def main():
    # Configure consumer for warm colors (red/orange/yellow)
    config = {
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'vrgb-warm-color-processor',
        'auto.offset.reset': 'earliest'
    }

    # Create consumer with warm color filter
    consumer = VRGBConsumer(
        config=config,
        color_filter=ColorRouter.warm_colors()
    )

    consumer.subscribe(['vrgb-stream'])

    print("VRGB Consumer - Warm Colors Only")
    print("=" * 60)
    print("Filtering for: Red, Orange, Yellow spectrum")
    print("Press Ctrl+C to exit")
    print("=" * 60)

    # Handle Ctrl+C gracefully
    def signal_handler(sig, frame):
        print("\n\nShutting down consumer...")
        consumer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)

    # Consume messages
    message_count = 0

    for msg in consumer:
        message_count += 1

        print(f"\n[Message #{message_count}]")
        print(f"  Color:     {msg.color}")
        print(f"  RGB:       ({msg.r}, {msg.g}, {msg.b})")
        print(f"  Key:       {msg.key}")
        print(f"  Value:     {msg.value}")
        print(f"  Topic:     {msg.topic}")
        print(f"  Partition: {msg.partition}")
        print(f"  Offset:    {msg.offset}")

        # Commit the message
        consumer.commit(msg)


if __name__ == '__main__':
    main()
