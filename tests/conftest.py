"""Shared pytest fixtures.

The repository's own tests are written to run from the repo root
(``python -m pytest``).  This conftest also makes the documented plain
``pytest -q`` invocation work by putting the repository root on ``sys.path``
before test modules are imported.
"""

from __future__ import annotations

import importlib
import os
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A fresh app + SQLite file per test, exactly like tests/test_api.py."""
    db = tmp_path / "sync.db"
    monkeypatch.setenv("SYNC_DB_PATH", str(db))
    for module in [m for m in sys.modules if m.startswith("app.") or m == "app"]:
        del sys.modules[module]
    main = importlib.import_module("app.main")
    with TestClient(main.app) as test_client:
        yield test_client
