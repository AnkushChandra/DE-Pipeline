# src/tasks/task03_document_content_ingestion_threaded.py
import hashlib
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from queue import Queue, Empty
from typing import Dict, Optional, Tuple
from urllib.parse import urlparse

import requests

from src.common.sqlite_store import sqlite_conn

INITIALS = "AC"
DB_PATH = "sitemaps.db"

DOCS_TABLE = f"CANDIDATE_{INITIALS}_DOCS_MASTER"
CONTENT_TABLE = f"CANDIDATE_{INITIALS}_DOCUMENT_CONTENT"

# Defaults
REQUEST_TIMEOUT_SECS = 20
MAX_BYTES = 1_000_000          # 1MB cap
MAX_RETRIES = 3

# Threading knobs
MAX_WORKERS = 10
PER_HOST_DELAY = 0.2          # throttle per host
WRITE_BATCH = 200             # write to sqlite in batches (main thread)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_document_content_table() -> None:
    with sqlite_conn(DB_PATH) as conn:
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {CONTENT_TABLE} (
                url TEXT PRIMARY KEY,

                etag TEXT,
                last_modified TEXT,
                content_hash TEXT,

                content BLOB,
                content_bytes INTEGER,
                truncated INTEGER DEFAULT 0,

                status_code INTEGER,
                error TEXT,
                fetched_at TEXT,
                last_success_at TEXT,
                fail_count INTEGER DEFAULT 0
            )
            """
        )


def list_urls_from_docs_master() -> list[str]:
    with sqlite_conn(DB_PATH) as conn:
        cur = conn.execute(f"SELECT url FROM {DOCS_TABLE}")
        return [r[0] for r in cur.fetchall()]


def get_existing_fingerprint(url: str) -> Dict[str, Optional[str]]:
    with sqlite_conn(DB_PATH) as conn:
        cur = conn.execute(
            f"""
            SELECT etag, last_modified, content_hash, last_success_at, fail_count
            FROM {CONTENT_TABLE}
            WHERE url = ?
            """,
            (url,),
        )
        row = cur.fetchone()

    if not row:
        return {"etag": None, "last_modified": None, "content_hash": None, "last_success_at": None, "fail_count": None}

    return {
        "etag": row[0],
        "last_modified": row[1],
        "content_hash": row[2],
        "last_success_at": row[3],
        "fail_count": row[4],
    }


def upsert_content_row(
    *,
    url: str,
    etag: Optional[str],
    last_modified: Optional[str],
    content_hash: Optional[str],
    content: Optional[bytes],
    content_bytes: Optional[int],
    truncated: int,
    status_code: Optional[int],
    error: Optional[str],
    fetched_at: str,
    last_success_at: Optional[str],
    fail_count: int,
) -> None:
    with sqlite_conn(DB_PATH) as conn:
        conn.execute(
            f"""
            INSERT INTO {CONTENT_TABLE} (
                url, etag, last_modified, content_hash,
                content, content_bytes, truncated,
                status_code, error, fetched_at, last_success_at, fail_count
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                content_hash = excluded.content_hash,
                content = excluded.content,
                content_bytes = excluded.content_bytes,
                truncated = excluded.truncated,
                status_code = excluded.status_code,
                error = excluded.error,
                fetched_at = excluded.fetched_at,
                last_success_at = excluded.last_success_at,
                fail_count = excluded.fail_count
            """,
            (
                url, etag, last_modified, content_hash,
                content, content_bytes, truncated,
                status_code, error, fetched_at, last_success_at, fail_count,
            ),
        )


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def fetch_with_change_detection(
    session: requests.Session,
    url: str,
    fp: Dict[str, Optional[str]],
) -> Tuple[str, Optional[bytes], int, Optional[str], Optional[str], Optional[str], int]:
    """
    Returns: (result, content, status_code, etag, last_modified, content_hash, truncated)
      result: "unchanged" | "fetched" | "failed"
    """
    headers = {}
    if fp.get("etag"):
        headers["If-None-Match"] = fp["etag"]
    if fp.get("last_modified"):
        headers["If-Modified-Since"] = fp["last_modified"]

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(url, headers=headers, stream=True, timeout=REQUEST_TIMEOUT_SECS)
            status = r.status_code

            if status == 304:
                return ("unchanged", None, 304, fp.get("etag"), fp.get("last_modified"), fp.get("content_hash"), 0)

            if 500 <= status < 600:
                time.sleep(0.5 * attempt)
                continue

            if status != 200:
                return ("failed", None, status, None, None, None, 0)

            buf = bytearray()
            truncated = 0
            for chunk in r.iter_content(chunk_size=64 * 1024):
                if not chunk:
                    continue
                remaining = MAX_BYTES - len(buf)
                if remaining <= 0:
                    truncated = 1
                    break
                buf.extend(chunk[:remaining])
                if len(buf) >= MAX_BYTES:
                    truncated = 1
                    break

            content = bytes(buf)
            etag = r.headers.get("ETag")
            last_modified = r.headers.get("Last-Modified")
            chash = sha256(content)

            # Hash fallback obeys "don't refetch unchanged" constraint
            if fp.get("content_hash") and fp["content_hash"] == chash:
                return ("unchanged", None, 200, etag or fp.get("etag"), last_modified or fp.get("last_modified"), chash, truncated)

            return ("fetched", content, 200, etag, last_modified, chash, truncated)

        except (requests.Timeout, requests.ConnectionError):
            time.sleep(0.5 * attempt)
            continue
        except Exception:
            break

    return ("failed", None, 0, None, None, None, 0)


# --- Thread-safe throttle (per host) ---
_host_lock = threading.Lock()
_last_hit_by_host: Dict[str, float] = {}


def throttle(url: str) -> None:
    host = urlparse(url).netloc
    with _host_lock:
        now = time.time()
        last = _last_hit_by_host.get(host, 0.0)
        wait = PER_HOST_DELAY - (now - last)
        if wait > 0:
            time.sleep(wait)
        _last_hit_by_host[host] = time.time()


# --- Worker produces "actions" to write ---
def worker(url: str) -> Dict[str, object]:
    """
    Fetch + decide what to write.
    Returns a dict of fields for upsert_content_row.
    SQLite writes are done in the main thread to keep it simple/safe.
    """
    throttle(url)

    session = requests.Session()  # per-thread session (simple, safe)
    fp = get_existing_fingerprint(url)

    result, content, status, etag, last_modified, chash, truncated = fetch_with_change_detection(session, url, fp)
    ts = utc_now()
    prev_fail = int(fp.get("fail_count") or 0)

    if result == "unchanged":
        return {
            "url": url,
            "etag": etag,
            "last_modified": last_modified,
            "content_hash": chash,
            "content": None,
            "content_bytes": None,
            "truncated": 0,
            "status_code": status,
            "error": None,
            "fetched_at": ts,
            "last_success_at": fp.get("last_success_at"),
            "fail_count": prev_fail,
        }

    if result == "fetched":
        return {
            "url": url,
            "etag": etag,
            "last_modified": last_modified,
            "content_hash": chash,
            "content": content,
            "content_bytes": len(content) if content is not None else 0,
            "truncated": truncated,
            "status_code": status,
            "error": None,
            "fetched_at": ts,
            "last_success_at": ts,
            "fail_count": 0,
        }

    # failed
    return {
        "url": url,
        "etag": fp.get("etag"),
        "last_modified": fp.get("last_modified"),
        "content_hash": fp.get("content_hash"),
        "content": None,
        "content_bytes": None,
        "truncated": 0,
        "status_code": status or None,
        "error": "fetch_failed",
        "fetched_at": ts,
        "last_success_at": fp.get("last_success_at"),
        "fail_count": prev_fail + 1,
    }


def run() -> None:
    ensure_document_content_table()
    urls = list_urls_from_docs_master()
    if not urls:
        print("No URLs found in DOCS_MASTER.")
        return

    fetched = 0
    unchanged = 0
    failed = 0

    # Submit fetch jobs
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(worker, url) for url in urls]

        for fut in as_completed(futures):
            row = fut.result()

            # Write result (single-threaded sqlite write; simple & safe)
            upsert_content_row(**row)  # type: ignore[arg-type]

            # Update counters
            if row["error"] == "fetch_failed":
                failed += 1
            elif row["content"] is None and row["status_code"] in (200, 304):
                unchanged += 1
            else:
                fetched += 1

    print(f"Done. fetched={fetched} unchanged={unchanged} failed={failed}")


if __name__ == "__main__":
    run()
