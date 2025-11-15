"""
VRGB Router

Pre-defined color-based routing strategies for common use cases.
"""

from typing import Callable
from .colors import hex_to_rgb, is_warm_color, is_cool_color, is_in_range, get_saturation


class ColorRouter:
    """
    Collection of pre-defined color-based routing strategies.

    Each method returns a callable that can be used as a color_filter
    for VRGBConsumer.
    """

    @staticmethod
    def warm_colors() -> Callable[[str], bool]:
        """
        Route warm colors (red/orange/yellow spectrum).

        Returns:
            Filter function that accepts warm colors

        Example:
            consumer = VRGBConsumer(config, color_filter=ColorRouter.warm_colors())
        """
        return is_warm_color

    @staticmethod
    def cool_colors() -> Callable[[str], bool]:
        """
        Route cool colors (blue/green/cyan spectrum).

        Returns:
            Filter function that accepts cool colors

        Example:
            consumer = VRGBConsumer(config, color_filter=ColorRouter.cool_colors())
        """
        return is_cool_color

    @staticmethod
    def color_range(start: str, end: str) -> Callable[[str], bool]:
        """
        Route colors within RGB bounding box.

        Args:
            start: Lower bound hex color (#RRGGBB)
            end: Upper bound hex color (#RRGGBB)

        Returns:
            Filter function that accepts colors in range

        Example:
            # Route orange colors
            filter_fn = ColorRouter.color_range('#FF0000', '#FFFF00')
            consumer = VRGBConsumer(config, color_filter=filter_fn)
        """
        return lambda color: is_in_range(color, start, end)

    @staticmethod
    def high_priority() -> Callable[[str], bool]:
        """
        Route high-priority events (high red channel > 200).

        Convention: Red channel indicates urgency/priority.

        Returns:
            Filter function that accepts high-priority colors

        Example:
            # Process only urgent events
            consumer = VRGBConsumer(config, color_filter=ColorRouter.high_priority())
        """
        def filter_fn(color: str) -> bool:
            r, g, b = hex_to_rgb(color)
            return r > 200

        return filter_fn

    @staticmethod
    def real_time() -> Callable[[str], bool]:
        """
        Route real-time events (high saturation > 100).

        Convention: High saturation indicates real-time/live events.

        Returns:
            Filter function that accepts high-saturation colors

        Example:
            # Process only real-time events
            consumer = VRGBConsumer(config, color_filter=ColorRouter.real_time())
        """
        def filter_fn(color: str) -> bool:
            return get_saturation(color) > 100

        return filter_fn

    @staticmethod
    def batch_processing() -> Callable[[str], bool]:
        """
        Route batch events (low saturation <= 100).

        Convention: Low saturation indicates batch/background processing.

        Returns:
            Filter function that accepts low-saturation colors

        Example:
            # Process only batch events
            consumer = VRGBConsumer(config, color_filter=ColorRouter.batch_processing())
        """
        def filter_fn(color: str) -> bool:
            return get_saturation(color) <= 100

        return filter_fn

    @staticmethod
    def red_channel(min_val: int = 0, max_val: int = 255) -> Callable[[str], bool]:
        """
        Route by red channel value range.

        Args:
            min_val: Minimum red value (0-255)
            max_val: Maximum red value (0-255)

        Returns:
            Filter function that accepts colors with red in range

        Example:
            # Route high-red events
            filter_fn = ColorRouter.red_channel(min_val=200)
            consumer = VRGBConsumer(config, color_filter=filter_fn)
        """
        def filter_fn(color: str) -> bool:
            r, g, b = hex_to_rgb(color)
            return min_val <= r <= max_val

        return filter_fn

    @staticmethod
    def green_channel(min_val: int = 0, max_val: int = 255) -> Callable[[str], bool]:
        """
        Route by green channel value range.

        Args:
            min_val: Minimum green value (0-255)
            max_val: Maximum green value (0-255)

        Returns:
            Filter function that accepts colors with green in range

        Example:
            # Route events with moderate green
            filter_fn = ColorRouter.green_channel(min_val=100, max_val=200)
        """
        def filter_fn(color: str) -> bool:
            r, g, b = hex_to_rgb(color)
            return min_val <= g <= max_val

        return filter_fn

    @staticmethod
    def blue_channel(min_val: int = 0, max_val: int = 255) -> Callable[[str], bool]:
        """
        Route by blue channel value range.

        Args:
            min_val: Minimum blue value (0-255)
            max_val: Maximum blue value (0-255)

        Returns:
            Filter function that accepts colors with blue in range

        Example:
            # Route high-blue events
            filter_fn = ColorRouter.blue_channel(min_val=200)
        """
        def filter_fn(color: str) -> bool:
            r, g, b = hex_to_rgb(color)
            return min_val <= b <= max_val

        return filter_fn

    @staticmethod
    def custom(predicate: Callable[[int, int, int], bool]) -> Callable[[str], bool]:
        """
        Create custom router with RGB predicate function.

        Args:
            predicate: Function taking (r, g, b) and returning bool

        Returns:
            Filter function using custom predicate

        Example:
            # Route events where red > green + blue
            filter_fn = ColorRouter.custom(lambda r, g, b: r > g + b)
            consumer = VRGBConsumer(config, color_filter=filter_fn)
        """
        def filter_fn(color: str) -> bool:
            r, g, b = hex_to_rgb(color)
            return predicate(r, g, b)

        return filter_fn

    @staticmethod
    def any_of(*filters: Callable[[str], bool]) -> Callable[[str], bool]:
        """
        Combine multiple filters with OR logic.

        Args:
            *filters: Variable number of filter functions

        Returns:
            Filter function that accepts if any filter matches

        Example:
            # Route warm OR high-priority
            filter_fn = ColorRouter.any_of(
                ColorRouter.warm_colors(),
                ColorRouter.high_priority()
            )
        """
        def filter_fn(color: str) -> bool:
            return any(f(color) for f in filters)

        return filter_fn

    @staticmethod
    def all_of(*filters: Callable[[str], bool]) -> Callable[[str], bool]:
        """
        Combine multiple filters with AND logic.

        Args:
            *filters: Variable number of filter functions

        Returns:
            Filter function that accepts only if all filters match

        Example:
            # Route warm AND high-priority
            filter_fn = ColorRouter.all_of(
                ColorRouter.warm_colors(),
                ColorRouter.high_priority()
            )
        """
        def filter_fn(color: str) -> bool:
            return all(f(color) for f in filters)

        return filter_fn
