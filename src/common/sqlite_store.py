# src/common/sqlite_store.py
import sqlite3
from contextlib import contextmanager
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

@contextmanager
def sqlite_conn(db_path: str) -> Iterator[sqlite3.Connection]:
    """
    Context manager yielding a sqlite3.Connection with sensible pragmas.
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def ensure_table(conn: sqlite3.Connection, create_sql: str) -> None:
    conn.execute(create_sql)


def executemany(
    conn: sqlite3.Connection,
    sql: str,
    rows: Sequence[Tuple[Any, ...]],
    chunk_size: int = 2000,
) -> int:
    """
    Execute many rows in chunks. Returns the number of total changes (best-effort).
    """
    before = conn.total_changes
    if not rows:
        return 0
    for i in range(0, len(rows), chunk_size):
        conn.executemany(sql, rows[i : i + chunk_size])
    return conn.total_changes - before


def fetch_existing_rows(
    conn: sqlite3.Connection, table_name: str, urls: Sequence[str]
) -> Dict[str, Dict[str, Optional[str]]]:
    """
    Return a dict mapping url -> row dict for rows that already exist in table_name.
    Only selects columns that Task 2 uses: sources, first_seen_at, last_seen_at, metadata.
    """
    if not urls:
        return {}
    placeholders = ",".join("?" for _ in urls)
    sql = f"""
    SELECT url, sources, first_seen_at, last_seen_at, metadata
    FROM {table_name}
    WHERE url IN ({placeholders})
    """
    cur = conn.execute(sql, list(urls))
    rows = {}
    for r in cur.fetchall():
        rows[r[0]] = {
            "sources": r[1],
            "first_seen_at": r[2],
            "last_seen_at": r[3],
            "metadata": r[4],
        }
    return rows


def upsert_sitemap_staging(
    *,
    db_path: str,
    table_name: str,
    rows: Sequence[Tuple[str, Optional[str], str]],
) -> int:
    """
    Create and upsert into the sitemap staging table used by Task 1.
    Each row is (url, lastmod, extracted_at)
    """
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        url TEXT PRIMARY KEY,
        lastmod TEXT,
        extracted_at TEXT NOT NULL
    )
    """
    upsert_sql = f"""
    INSERT INTO {table_name} (url, lastmod, extracted_at)
    VALUES (?, ?, ?)
    ON CONFLICT(url) DO UPDATE SET
        lastmod = COALESCE(excluded.lastmod, {table_name}.lastmod),
        extracted_at = excluded.extracted_at
    """
    with sqlite_conn(db_path) as conn:
        ensure_table(conn, create_sql)
        return executemany(conn, upsert_sql, list(rows))


def upsert_docs_master(
    *,
    db_path: str,
    table_name: str,
    rows: Sequence[Tuple[str, str, str, str, str]],
) -> int:
    """
    Create and upsert into DOCS_MASTER-like table.

    Expected row tuple: (url, sources_json, first_seen_at, last_seen_at, metadata_json)

    Note: rows should have already merged sources/first/last/metadata in Python
    (this keeps SQL simple and portable).
    """
    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        url TEXT PRIMARY KEY,
        title TEXT,
        content TEXT,
        sources TEXT,        -- JSON array stored as TEXT
        first_seen_at TEXT,
        last_seen_at TEXT,
        metadata TEXT        -- JSON object stored as TEXT
    )
    """
    # Insert the provided values; on conflict overwrite with the provided (merged) values.
    upsert_sql = f"""
    INSERT INTO {table_name} (url, sources, first_seen_at, last_seen_at, metadata)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(url) DO UPDATE SET
        sources = excluded.sources,
        first_seen_at = excluded.first_seen_at,
        last_seen_at = excluded.last_seen_at,
        metadata = excluded.metadata
    """
    with sqlite_conn(db_path) as conn:
        ensure_table(conn, create_sql)
        return executemany(conn, upsert_sql, list(rows))
