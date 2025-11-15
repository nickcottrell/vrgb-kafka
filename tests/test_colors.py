"""
Tests for VRGB color utility functions.
"""

import pytest
from vrgb.colors import (
    hex_to_rgb,
    rgb_to_hex,
    color_distance,
    is_in_range,
    is_warm_color,
    is_cool_color,
    get_saturation,
    get_brightness
)


class TestHexRgbConversion:
    """Test hex <-> RGB conversion functions."""

    def test_hex_to_rgb_basic(self):
        assert hex_to_rgb('#FF0000') == (255, 0, 0)
        assert hex_to_rgb('#00FF00') == (0, 255, 0)
        assert hex_to_rgb('#0000FF') == (0, 0, 255)
        assert hex_to_rgb('#FFFFFF') == (255, 255, 255)
        assert hex_to_rgb('#000000') == (0, 0, 0)

    def test_hex_to_rgb_without_hash(self):
        assert hex_to_rgb('FF0000') == (255, 0, 0)
        assert hex_to_rgb('00FF00') == (0, 255, 0)

    def test_hex_to_rgb_mixed_case(self):
        assert hex_to_rgb('#fF0000') == (255, 0, 0)
        assert hex_to_rgb('#00Ff00') == (0, 255, 0)

    def test_hex_to_rgb_invalid(self):
        with pytest.raises(ValueError):
            hex_to_rgb('#GGGGGG')
        with pytest.raises(ValueError):
            hex_to_rgb('#FFF')  # Too short

    def test_rgb_to_hex_basic(self):
        assert rgb_to_hex(255, 0, 0) == '#FF0000'
        assert rgb_to_hex(0, 255, 0) == '#00FF00'
        assert rgb_to_hex(0, 0, 255) == '#0000FF'
        assert rgb_to_hex(255, 255, 255) == '#FFFFFF'
        assert rgb_to_hex(0, 0, 0) == '#000000'

    def test_rgb_to_hex_invalid(self):
        with pytest.raises(ValueError):
            rgb_to_hex(-1, 0, 0)
        with pytest.raises(ValueError):
            rgb_to_hex(0, 256, 0)
        with pytest.raises(ValueError):
            rgb_to_hex(0, 0, 300)

    def test_roundtrip_conversion(self):
        """Test that hex -> RGB -> hex preserves value."""
        colors = ['#FF0000', '#00FF00', '#0000FF', '#AABBCC', '#123456']
        for color in colors:
            r, g, b = hex_to_rgb(color)
            result = rgb_to_hex(r, g, b)
            assert result == color


class TestColorDistance:
    """Test color distance calculation."""

    def test_identical_colors(self):
        assert color_distance('#FF0000', '#FF0000') == 0.0
        assert color_distance('#123456', '#123456') == 0.0

    def test_black_white_distance(self):
        # Distance from black to white should be sqrt(255^2 * 3)
        expected = (255**2 + 255**2 + 255**2) ** 0.5
        assert abs(color_distance('#000000', '#FFFFFF') - expected) < 0.01

    def test_red_green_distance(self):
        # Distance between pure red and pure green
        expected = (255**2 + 255**2) ** 0.5
        assert abs(color_distance('#FF0000', '#00FF00') - expected) < 0.01


class TestColorRange:
    """Test color range checking."""

    def test_in_range(self):
        assert is_in_range('#FF8000', '#FF0000', '#FFFF00')
        assert is_in_range('#808080', '#000000', '#FFFFFF')

    def test_out_of_range(self):
        assert not is_in_range('#00FF00', '#FF0000', '#FF00FF')

    def test_edge_cases(self):
        # Endpoints should be included
        assert is_in_range('#FF0000', '#FF0000', '#FFFF00')
        assert is_in_range('#FFFF00', '#FF0000', '#FFFF00')


class TestWarmCoolColors:
    """Test warm/cool color classification."""

    def test_warm_colors(self):
        assert is_warm_color('#FF0000')  # Red
        assert is_warm_color('#FF8000')  # Orange
        assert is_warm_color('#FFFF00')  # Yellow
        # Magenta has equal red and blue, so not clearly warm
        # assert is_warm_color('#FF00FF')  # Magenta (debatable)

    def test_cool_colors(self):
        assert is_cool_color('#0000FF')  # Blue
        assert is_cool_color('#00FF00')  # Green
        assert is_cool_color('#00FFFF')  # Cyan

    def test_neutral_colors(self):
        # Very dark or gray colors might not be classified as either
        result = is_warm_color('#000000')  # Black
        assert isinstance(result, bool)  # Just check it doesn't error


class TestSaturation:
    """Test saturation calculation."""

    def test_pure_colors_high_saturation(self):
        assert get_saturation('#FF0000') == 255  # Pure red
        assert get_saturation('#00FF00') == 255  # Pure green
        assert get_saturation('#0000FF') == 255  # Pure blue

    def test_gray_zero_saturation(self):
        assert get_saturation('#808080') == 0    # Gray
        assert get_saturation('#000000') == 0    # Black
        assert get_saturation('#FFFFFF') == 0    # White

    def test_partial_saturation(self):
        # #FF8080 is light red (high R, medium G and B)
        sat = get_saturation('#FF8080')
        assert 0 < sat < 255


class TestBrightness:
    """Test brightness calculation."""

    def test_brightness_extremes(self):
        assert get_brightness('#FFFFFF') == 255  # White
        assert get_brightness('#000000') == 0    # Black

    def test_brightness_mid_gray(self):
        brightness = get_brightness('#808080')
        assert 120 < brightness < 135  # ~128

    def test_brightness_pure_red(self):
        # Pure red has R=255, G=0, B=0, so average is 85
        brightness = get_brightness('#FF0000')
        assert 80 < brightness < 90
