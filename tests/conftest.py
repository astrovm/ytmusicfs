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
