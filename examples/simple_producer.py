"""
Simple VRGB Producer Example

Demonstrates basic usage of VRGBProducer to send color-tagged events.
"""

from vrgb import VRGBProducer
import time


def main():
    # Configure producer
    config = {
        'bootstrap.servers': 'localhost:9092',
        'client.id': 'vrgb-simple-producer'
    }

    producer = VRGBProducer(config)

    print("Sending VRGB-tagged events...")
    print("-" * 60)

    # Example 1: Urgent alert (red)
    producer.produce(
        topic='vrgb-stream',
        key='alert-1',
        value={'type': 'alert', 'message': 'System overload detected'},
        color='#FF0000'  # Red for urgent
    )
    print("✓ Sent urgent alert (red: #FF0000)")

    # Example 2: Normal operation (green)
    producer.produce(
        topic='vrgb-stream',
        key='status-1',
        value={'type': 'status', 'message': 'All systems nominal'},
        color='#00FF00'  # Green for normal
    )
    print("✓ Sent status update (green: #00FF00)")

    # Example 3: Warning (yellow/orange)
    producer.produce(
        topic='vrgb-stream',
        key='warning-1',
        value={'type': 'warning', 'message': 'CPU usage at 75%'},
        color='#FFAA00'  # Orange for warning
    )
    print("✓ Sent warning (orange: #FFAA00)")

    # Example 4: Info (blue)
    producer.produce(
        topic='vrgb-stream',
        key='info-1',
        value={'type': 'info', 'message': 'Scheduled maintenance at 3am'},
        color='#0080FF'  # Blue for info
    )
    print("✓ Sent info (blue: #0080FF)")

    # Example 5: Background task (gray - low saturation)
    producer.produce(
        topic='vrgb-stream',
        key='task-1',
        value={'type': 'task', 'message': 'Daily backup started'},
        color='#808080'  # Gray for background
    )
    print("✓ Sent background task (gray: #808080)")

    # Flush all messages
    print("\nFlushing messages...")
    producer.flush()
    print("✓ All messages sent successfully")

    print("-" * 60)
    print("\nColor conventions used:")
    print("  #FF0000 (Red)    - Urgent alerts requiring immediate action")
    print("  #FFAA00 (Orange) - Warnings that need attention")
    print("  #FFFF00 (Yellow) - Cautionary information")
    print("  #00FF00 (Green)  - Normal operations / success")
    print("  #0080FF (Blue)   - Informational messages")
    print("  #808080 (Gray)   - Background / batch processing")
    print("\nVRGB enables 16.7M semantic channels using color codes!")


if __name__ == '__main__':
    main()
