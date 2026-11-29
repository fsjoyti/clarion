"""Tests for URL canonicalization."""

from __future__ import annotations

import pytest

from clarion.urls import canonicalize_url


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            "https://Example.COM/Path/",
            "https://example.com/Path",
        ),
        (
            "https://example.com/a?utm_source=x&b=2&a=1",
            "https://example.com/a?a=1&b=2",
        ),
        (
            "https://example.com/a?fbclid=abc&gclid=def&ref=home&ref_src=tw",
            "https://example.com/a",
        ),
        (
            "https://example.com/a#section",
            "https://example.com/a",
        ),
        (
            "https://example.com/",
            "https://example.com/",
        ),
        (
            "HTTP://Example.com/path/?utm_campaign=c&z=1&m=2",
            "http://example.com/path?m=2&z=1",
        ),
    ],
)
def test_canonicalize_url(raw: str, expected: str) -> None:
    assert canonicalize_url(raw) == expected
