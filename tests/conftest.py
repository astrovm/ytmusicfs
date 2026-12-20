import sqlite3
from pathlib import Path

import pytest


@pytest.fixture
def ascii_default_text_files(monkeypatch):
    """Model a locale whose default text encoding cannot represent UTF-8 input."""
    original_read = Path.read_text
    original_write = Path.write_text

    def read_text(path, encoding=None, errors=None, newline=None):
        return original_read(
            path, encoding=encoding or "ascii", errors=errors, newline=newline
        )

    def write_text(path, data, encoding=None, errors=None, newline=None):
        return original_write(
            path, data, encoding=encoding or "ascii", errors=errors, newline=newline
        )

    monkeypatch.setattr(Path, "read_text", read_text)
    monkeypatch.setattr(Path, "write_text", write_text)


@pytest.fixture(autouse=True)
def check_database_cleanup(monkeypatch):
    """Report a leaked connection in the owning test, before pytest shuts down."""
    connect = sqlite3.connect
    connections = []

    def track(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connections.append(connection)
        return connection

    monkeypatch.setattr(sqlite3, "connect", track)
    yield
    leaked = 0
    for connection in connections:
        try:
            _ = connection.in_transaction
        except sqlite3.ProgrammingError:
            continue
        connection.close()
        leaked += 1
    assert not leaked, f"{leaked} SQLite connection(s) left open"
