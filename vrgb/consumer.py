"""
VRGB Consumer

Kafka consumer wrapper that filters messages by VRGB color.
"""

import json
from typing import Any, Dict, List, Optional, Callable
from confluent_kafka import Consumer as KafkaConsumer, KafkaException


class VRGBMessage:
    """
    Wrapper for Kafka message with VRGB color metadata.

    Attributes:
        color: VRGB hex color code (#RRGGBB)
        r, g, b: Individual RGB channel values
        key: Message key (decoded string)
        value: Message value (parsed JSON dict)
        topic: Topic name
        partition: Partition number
        offset: Message offset
        timestamp: Message timestamp tuple (type, value)
    """

    def __init__(self, kafka_msg):
        """
        Initialize from confluent_kafka.Message.

        Args:
            kafka_msg: Raw Kafka message object
        """
        self._msg = kafka_msg

        # Extract VRGB color from headers
        self.color = None
        self.r = None
        self.g = None
        self.b = None

        if kafka_msg.headers():
            for header_key, header_value in kafka_msg.headers():
                if header_key == 'vrgb_color':
                    self.color = header_value.decode('utf-8')
                elif header_key == 'vrgb_r':
                    self.r = int(header_value.decode('utf-8'))
                elif header_key == 'vrgb_g':
                    self.g = int(header_value.decode('utf-8'))
                elif header_key == 'vrgb_b':
                    self.b = int(header_value.decode('utf-8'))

        # Decode key and value
        self.key = kafka_msg.key().decode('utf-8') if kafka_msg.key() else None

        try:
            self.value = json.loads(kafka_msg.value().decode('utf-8'))
        except (json.JSONDecodeError, UnicodeDecodeError):
            # Fall back to raw bytes if not JSON
            self.value = kafka_msg.value()

        # Metadata
        self.topic = kafka_msg.topic()
        self.partition = kafka_msg.partition()
        self.offset = kafka_msg.offset()
        self.timestamp = kafka_msg.timestamp()

    def __repr__(self) -> str:
        return (f"VRGBMessage(color={self.color}, key={self.key}, "
                f"topic={self.topic}, partition={self.partition}, offset={self.offset})")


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

    def __init__(self, config: Dict[str, Any], color_filter: Optional[Callable[[str], bool]] = None):
        """
        Initialize consumer with optional color filter.

        Args:
            config: Standard Kafka consumer config dict.
                   Must include 'bootstrap.servers' and 'group.id'.
            color_filter: Function that takes hex color and returns bool.
                         If None, accepts all colors.

        Example:
            config = {
                'bootstrap.servers': 'localhost:9092',
                'group.id': 'my-consumer-group',
                'auto.offset.reset': 'earliest'
            }
            consumer = VRGBConsumer(config, lambda c: c.startswith('#FF'))
        """
        self.consumer = KafkaConsumer(config)
        self.color_filter = color_filter or (lambda c: True)
        self._running = False

    def subscribe(self, topics: List[str], on_assign: Optional[Callable] = None, on_revoke: Optional[Callable] = None):
        """
        Subscribe to topics.

        Args:
            topics: List of topic names to subscribe to
            on_assign: Optional callback for partition assignment
            on_revoke: Optional callback for partition revocation

        Example:
            consumer.subscribe(['vrgb-stream', 'vrgb-events'])
        """
        if on_assign is not None or on_revoke is not None:
            self.consumer.subscribe(topics, on_assign=on_assign, on_revoke=on_revoke)
        else:
            self.consumer.subscribe(topics)

    def poll(self, timeout: float = 1.0) -> Optional[VRGBMessage]:
        """
        Poll for messages, applying color filter.

        Args:
            timeout: Maximum time to wait in seconds

        Returns:
            VRGBMessage if color matches filter, None otherwise

        Raises:
            KafkaException: If Kafka error occurs

        Example:
            msg = consumer.poll(timeout=5.0)
            if msg:
                process(msg.value)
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
        if color is None or not self.color_filter(color):
            return None  # Filtered out

        # Return wrapped message
        return VRGBMessage(msg)

    def consume(self, num_messages: int = 1, timeout: float = -1) -> List[VRGBMessage]:
        """
        Consume multiple messages with color filtering.

        Args:
            num_messages: Maximum number of messages to return
            timeout: Maximum time to wait in seconds (-1 = infinite)

        Returns:
            List of VRGBMessage objects that passed color filter

        Example:
            messages = consumer.consume(num_messages=100, timeout=10.0)
            for msg in messages:
                process(msg)
        """
        raw_messages = self.consumer.consume(num_messages, timeout)
        filtered_messages = []

        for msg in raw_messages:
            if msg.error():
                raise KafkaException(msg.error())

            # Extract color and filter
            color = None
            for header_key, header_value in msg.headers() or []:
                if header_key == 'vrgb_color':
                    color = header_value.decode('utf-8')
                    break

            if color and self.color_filter(color):
                filtered_messages.append(VRGBMessage(msg))

        return filtered_messages

    def commit(self, message: Optional[VRGBMessage] = None, asynchronous: bool = True):
        """
        Commit offsets.

        Args:
            message: Optional message to commit. If None, commits current position.
            asynchronous: Whether to commit asynchronously

        Example:
            consumer.commit(msg)  # Commit this message's offset
        """
        if message:
            self.consumer.commit(message=message._msg, asynchronous=asynchronous)
        else:
            self.consumer.commit(asynchronous=asynchronous)

    def close(self):
        """
        Close consumer and leave consumer group.

        Example:
            consumer.close()
        """
        self._running = False
        self.consumer.close()

    def __iter__(self):
        """
        Iterate over filtered messages indefinitely.

        Yields:
            VRGBMessage objects that pass color filter

        Example:
            for msg in consumer:
                if msg.color.startswith('#FF'):
                    print("Red message:", msg.value)
        """
        self._running = True
        while self._running:
            msg = self.poll(timeout=1.0)
            if msg:
                yield msg

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
