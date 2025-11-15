"""
VRGB-Kafka

Color-based event routing for Apache Kafka using the VRGB (Virtual RGB) protocol.

Example:
    from vrgb import VRGBProducer, VRGBConsumer, ColorRouter

    # Producer
    producer = VRGBProducer({'bootstrap.servers': 'localhost:9092'})
    producer.produce(
        topic='vrgb-stream',
        key='event-1',
        value={'data': 'hello'},
        color='#FF0000'
    )
    producer.flush()

    # Consumer
    consumer = VRGBConsumer(
        config={'bootstrap.servers': 'localhost:9092', 'group.id': 'warm-colors'},
        color_filter=ColorRouter.warm_colors()
    )
    consumer.subscribe(['vrgb-stream'])

    for msg in consumer:
        print(f"Color: {msg.color}, Value: {msg.value}")
"""

__version__ = '0.1.0'

from .producer import VRGBProducer
from .consumer import VRGBConsumer, VRGBMessage
from .router import ColorRouter
from .colors import (
    hex_to_rgb,
    rgb_to_hex,
    color_distance,
    is_in_range,
    is_warm_color,
    is_cool_color,
    get_saturation,
    get_brightness
)

__all__ = [
    'VRGBProducer',
    'VRGBConsumer',
    'VRGBMessage',
    'ColorRouter',
    'hex_to_rgb',
    'rgb_to_hex',
    'color_distance',
    'is_in_range',
    'is_warm_color',
    'is_cool_color',
    'get_saturation',
    'get_brightness'
]
