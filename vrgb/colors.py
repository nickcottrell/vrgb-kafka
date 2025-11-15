"""
VRGB Color Utilities

Provides color conversion and comparison functions for VRGB event routing.
"""

import math
from typing import Tuple


def hex_to_rgb(hex_color: str) -> Tuple[int, int, int]:
    """
    Convert hex color code to RGB tuple.

    Args:
        hex_color: Hex color string in format #RRGGBB or RRGGBB

    Returns:
        Tuple of (R, G, B) values in range 0-255

    Examples:
        >>> hex_to_rgb('#FF0000')
        (255, 0, 0)
        >>> hex_to_rgb('00FF00')
        (0, 255, 0)
    """
    hex_color = hex_color.lstrip('#')
    if len(hex_color) != 6:
        raise ValueError(f"Invalid hex color: {hex_color}. Must be 6 characters.")

    r = int(hex_color[0:2], 16)
    g = int(hex_color[2:4], 16)
    b = int(hex_color[4:6], 16)

    return (r, g, b)


def rgb_to_hex(r: int, g: int, b: int) -> str:
    """
    Convert RGB values to hex color code.

    Args:
        r: Red value (0-255)
        g: Green value (0-255)
        b: Blue value (0-255)

    Returns:
        Hex color string in format #RRGGBB

    Examples:
        >>> rgb_to_hex(255, 0, 0)
        '#FF0000'
        >>> rgb_to_hex(0, 255, 0)
        '#00FF00'
    """
    if not (0 <= r <= 255 and 0 <= g <= 255 and 0 <= b <= 255):
        raise ValueError(f"RGB values must be in range 0-255. Got: ({r}, {g}, {b})")

    return f"#{r:02X}{g:02X}{b:02X}"


def color_distance(color1: str, color2: str) -> float:
    """
    Calculate Euclidean distance between two colors in RGB cube.

    Args:
        color1: First hex color (#RRGGBB)
        color2: Second hex color (#RRGGBB)

    Returns:
        Distance in range 0-441.67 (sqrt(255^2 * 3))

    Examples:
        >>> color_distance('#FF0000', '#FF0000')
        0.0
        >>> color_distance('#000000', '#FFFFFF')
        441.6729559300637
    """
    r1, g1, b1 = hex_to_rgb(color1)
    r2, g2, b2 = hex_to_rgb(color2)

    return math.sqrt((r2 - r1)**2 + (g2 - g1)**2 + (b2 - b1)**2)


def is_in_range(color: str, range_start: str, range_end: str) -> bool:
    """
    Check if color falls within RGB bounding box.

    Args:
        color: Color to check (#RRGGBB)
        range_start: Lower bound of range (#RRGGBB)
        range_end: Upper bound of range (#RRGGBB)

    Returns:
        True if color is within range (inclusive), False otherwise

    Examples:
        >>> is_in_range('#FF8000', '#FF0000', '#FFFF00')
        True
        >>> is_in_range('#00FF00', '#FF0000', '#FFFF00')
        False
    """
    r, g, b = hex_to_rgb(color)
    r_start, g_start, b_start = hex_to_rgb(range_start)
    r_end, g_end, b_end = hex_to_rgb(range_end)

    # Ensure start <= end for each channel
    r_min, r_max = min(r_start, r_end), max(r_start, r_end)
    g_min, g_max = min(g_start, g_end), max(g_start, g_end)
    b_min, b_max = min(b_start, b_end), max(b_start, b_end)

    return (r_min <= r <= r_max and
            g_min <= g <= g_max and
            b_min <= b <= b_max)


def is_warm_color(color: str) -> bool:
    """
    Check if color is in warm spectrum (red/orange/yellow).

    Uses heuristic: warm colors have high red channel and
    red > blue by significant margin.

    Args:
        color: Hex color (#RRGGBB)

    Returns:
        True if warm color, False otherwise

    Examples:
        >>> is_warm_color('#FF0000')  # Red
        True
        >>> is_warm_color('#FF8000')  # Orange
        True
        >>> is_warm_color('#FFFF00')  # Yellow
        True
        >>> is_warm_color('#0000FF')  # Blue
        False
    """
    r, g, b = hex_to_rgb(color)

    # Warm colors: R > B and R is relatively high
    return r > b and r > 100


def is_cool_color(color: str) -> bool:
    """
    Check if color is in cool spectrum (blue/green/cyan).

    Uses heuristic: cool colors have high blue/green channels and
    blue > red by significant margin.

    Args:
        color: Hex color (#RRGGBB)

    Returns:
        True if cool color, False otherwise

    Examples:
        >>> is_cool_color('#0000FF')  # Blue
        True
        >>> is_cool_color('#00FF00')  # Green
        True
        >>> is_cool_color('#00FFFF')  # Cyan
        True
        >>> is_cool_color('#FF0000')  # Red
        False
    """
    r, g, b = hex_to_rgb(color)

    # Cool colors: B > R or G > R, and blue/green are relatively high
    return (b > r or g > r) and (b > 100 or g > 100)


def get_saturation(color: str) -> int:
    """
    Calculate color saturation (difference between max and min channels).

    Args:
        color: Hex color (#RRGGBB)

    Returns:
        Saturation value (0-255)

    Examples:
        >>> get_saturation('#FF0000')  # Pure red
        255
        >>> get_saturation('#808080')  # Gray
        0
    """
    r, g, b = hex_to_rgb(color)
    return max(r, g, b) - min(r, g, b)


def get_brightness(color: str) -> int:
    """
    Calculate color brightness (average of RGB channels).

    Args:
        color: Hex color (#RRGGBB)

    Returns:
        Brightness value (0-255)

    Examples:
        >>> get_brightness('#FFFFFF')
        255
        >>> get_brightness('#000000')
        0
        >>> get_brightness('#808080')
        128
    """
    r, g, b = hex_to_rgb(color)
    return (r + g + b) // 3
