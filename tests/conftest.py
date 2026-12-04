import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import database  # noqa: E402
from mongo_fake import fake_database  # noqa: E402


@pytest.fixture(autouse=True)
def offline_database(monkeypatch):
    """The app connects to an in-memory database named after config.database_url."""
    monkeypatch.setattr(database, "connect", lambda config: (None, fake_database(config.database_url)))


@pytest.fixture(autouse=True)
def database_settings(monkeypatch):
    """Settings tests read the environment: give them a database address."""
    monkeypatch.setenv("DATABASE_URL", "mongodb://127.0.0.1:27017/")
    for key in ("DB_USERNAME", "DB_PASSWORD", "DATABASE_NAME", "database_url"):
        monkeypatch.delenv(key, raising=False)
