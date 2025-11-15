"""
VRGB Producer

Kafka producer wrapper that tags messages with VRGB color codes.
"""

import json
from typing import Any, Dict, List, Optional, Tuple
from confluent_kafka import Producer as KafkaProducer

from .colors import hex_to_rgb


class VRGBProducer:
    """
    Producer that tags events with VRGB color codes.

    The color is embedded in Kafka message headers for efficient routing
    without payload deserialization.

    Usage:
        producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})
        producer.produce(
            topic='vrgb-stream',
            key='event-123',
            value={'data': 'hello'},
            color='#FF5733'  # VRGB color tag
        )
        producer.flush()
    """

    def __init__(self, config: Dict[str, Any]):
        """
        Initialize VRGB producer.

        Args:
            config: Standard Kafka producer configuration dict.
                   Must include 'bootstrap.servers' at minimum.

        Example:
            config = {
                'bootstrap.servers': 'localhost:9092',
                'client.id': 'vrgb-producer-1'
            }
        """
        self.producer = KafkaProducer(config)

    def produce(
        self,
        topic: str,
        key: str,
        value: Dict[str, Any],
        color: str,
        callback: Optional[callable] = None,
        **kwargs
    ):
        """
        Produce message with VRGB color tag.

        Args:
            topic: Kafka topic (typically 'vrgb-stream')
            key: Message key (string)
            value: Message payload (dict, will be JSON serialized)
            color: Hex color code (#RRGGBB or RRGGBB)
            callback: Optional delivery callback function
            **kwargs: Additional arguments passed to underlying producer

        Raises:
            ValueError: If color format is invalid
            BufferError: If producer queue is full

        Example:
            producer.produce(
                topic='vrgb-stream',
                key='user-action-123',
                value={'action': 'click', 'user_id': 456},
                color='#FF0000'  # Red for urgent
            )
        """
        # Normalize color (ensure it has # prefix)
        if not color.startswith('#'):
            color = '#' + color

        # Validate and extract RGB values
        try:
            r, g, b = hex_to_rgb(color)
        except ValueError as e:
            raise ValueError(f"Invalid VRGB color: {e}")

        # Build headers with color metadata
        headers = kwargs.get('headers', [])
        if not isinstance(headers, list):
            headers = []

        # Add VRGB headers
        headers.extend([
            ('vrgb_color', color.encode('utf-8')),
            ('vrgb_r', str(r).encode('utf-8')),
            ('vrgb_g', str(g).encode('utf-8')),
            ('vrgb_b', str(b).encode('utf-8'))
        ])

        # Serialize value as JSON
        value_bytes = json.dumps(value).encode('utf-8')

        # Prepare kwargs for underlying producer
        produce_kwargs = {k: v for k, v in kwargs.items() if k != 'headers'}
        produce_kwargs['headers'] = headers

        # Produce to Kafka
        self.producer.produce(
            topic=topic,
            key=key.encode('utf-8') if key else None,
            value=value_bytes,
            callback=callback,
            **produce_kwargs
        )

    def flush(self, timeout: Optional[float] = None) -> int:
        """
        Wait for all messages to be delivered.

        Args:
            timeout: Maximum time to wait in seconds (None = wait forever)

        Returns:
            Number of messages still in queue after flush

        Example:
            remaining = producer.flush(timeout=10.0)
            if remaining > 0:
                print(f"Warning: {remaining} messages not delivered")
        """
        if timeout is not None:
            return self.producer.flush(timeout)
        else:
            return self.producer.flush()

    def poll(self, timeout: float = 0.0) -> int:
        """
        Poll the producer for events and invoke callbacks.

        Args:
            timeout: Maximum time to wait in seconds

        Returns:
            Number of events processed

        Example:
            producer.poll(0.1)  # Process delivery callbacks
        """
        return self.producer.poll(timeout)

    def __len__(self) -> int:
        """Return number of messages waiting in producer queue."""
        return len(self.producer)

    def __del__(self):
        """Ensure all messages are flushed when producer is destroyed."""
        try:
            self.producer.flush()
        except:
            pass  # Best effort cleanup
