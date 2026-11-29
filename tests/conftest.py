"""Shared pytest fixtures for Clarion tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@pytest.fixture
def load_fixture() -> Any:
    """Load a committed JSON fixture by relative path under tests/fixtures/."""

    def _load(relative_path: str) -> Any:
        path = FIXTURES_DIR / relative_path
        return json.loads(path.read_text(encoding="utf-8"))

    return _load
