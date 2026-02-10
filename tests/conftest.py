import os
import sqlite3
import tempfile
import pytest

@pytest.fixture()
def tmp_db_path():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    os.remove(path)

@pytest.fixture()
def sqlite_conn(tmp_db_path):
    conn = sqlite3.connect(tmp_db_path)
    try:
        yield conn
    finally:
        conn.close()
