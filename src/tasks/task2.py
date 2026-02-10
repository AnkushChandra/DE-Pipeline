# src/tasks/task02_data_consolidation_simple.py
import json
from typing import Dict, List, Optional, Tuple

from src.common.sqlite_store import sqlite_conn, fetch_existing_rows, upsert_docs_master

INITIALS = "AC"
DB_PATH = "sitemaps.db"
SITEMAP_TABLE = f"CANDIDATE_{INITIALS}_SITEMAP_STAGING"
DOCS_TABLE = f"CANDIDATE_{INITIALS}_DOCS_MASTER"


def ensure_docs_master(db_path: str, table: str) -> None:
    with sqlite_conn(db_path) as conn:
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {table} (
                url TEXT PRIMARY KEY,
                sources TEXT,
                first_seen_at TEXT,
                last_seen_at TEXT,
                metadata TEXT
            )
            """
        )


def read_staging(db_path: str, table: str) -> List[Tuple[str, Optional[str], str]]:
    with sqlite_conn(db_path) as conn:
        cur = conn.execute(f"SELECT url, lastmod, extracted_at FROM {table}")
        return [(r[0], r[1], r[2]) for r in cur.fetchall()]


def merge(
    url: str,
    lastmod: Optional[str],
    extracted_at: str,
    existing: Optional[Dict[str, Optional[str]]],
) -> Tuple[str, str, str, str, str]:
    if not existing:
        meta = {"lastmod": lastmod} if lastmod else {}
        return (url, json.dumps(["sitemap"]), extracted_at, extracted_at, json.dumps(meta))

    # sources
    try:
        sources = set(json.loads(existing.get("sources") or "[]"))
    except Exception:
        sources = set()
    sources.add("sitemap")

    # first/last
    first_seen = min(existing.get("first_seen_at") or extracted_at, extracted_at)
    last_seen = max(existing.get("last_seen_at") or extracted_at, extracted_at)

    # metadata
    try:
        meta = json.loads(existing.get("metadata") or "{}")
        if not isinstance(meta, dict):
            meta = {}
    except Exception:
        meta = {}
    if lastmod:
        meta["lastmod"] = lastmod

    return (url, json.dumps(sorted(sources)), first_seen, last_seen, json.dumps(meta))


def run(batch_size: int = 5000) -> None:
    ensure_docs_master(DB_PATH, DOCS_TABLE)

    staging = read_staging(DB_PATH, SITEMAP_TABLE)
    if not staging:
        print("No staging rows.")
        return

    for i in range(0, len(staging), batch_size):
        batch = staging[i : i + batch_size]
        urls = [u for u, _, _ in batch]

        with sqlite_conn(DB_PATH) as conn:
            existing_map = fetch_existing_rows(conn, DOCS_TABLE, urls)

        rows = [merge(url, lastmod, extracted_at, existing_map.get(url)) for url, lastmod, extracted_at in batch]
        changed = upsert_docs_master(db_path=DB_PATH, table_name=DOCS_TABLE, rows=rows)
        print(f"Batch {i//batch_size + 1}: {len(batch)} rows -> {changed} changes")

    print("Done.")


if __name__ == "__main__":
    run()
