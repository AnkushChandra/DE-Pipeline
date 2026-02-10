import json
import time
import sqlite3
import threading
from typing import Dict, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

BASE_URL = "https://api.github.com"
OWNER = "apache"
REPO = "airflow"


def sqlite_conn(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def ensure_table(conn: sqlite3.Connection, table_name: str) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            endpoint TEXT NOT NULL,
            payload_json TEXT NOT NULL
        )
        """
    )


def insert_rows(conn: sqlite3.Connection, table_name: str, endpoint: str, items: List[dict]) -> int:
    if not items:
        return 0
    rows = [(endpoint, json.dumps(x)) for x in items]
    conn.executemany(
        f"INSERT INTO {table_name} (endpoint, payload_json) VALUES (?, ?)",
        rows,
    )
    return len(rows)


def parse_next_link(link_header: Optional[str]) -> Optional[str]:
    if not link_header:
        return None
    parts = [p.strip() for p in link_header.split(",")]
    for p in parts:
        if 'rel="next"' in p:
            url_part = p.split(";")[0].strip()
            return url_part.strip("<>").strip()
    return None


def make_session(github_token: Optional[str]) -> requests.Session:
    s = requests.Session()
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "candidate-assessment",
    }
    if github_token:
        headers["Authorization"] = f"Bearer {github_token}"
    s.headers.update(headers)
    return s


def github_get_paginated(
    session: requests.Session,
    url: str,
    params: Optional[dict] = None,
    *,
    max_pages: Optional[int] = None,
    sleep_between: float = 0.15,
) -> List[dict]:
    out: List[dict] = []
    next_url = url
    page = 1
    next_params = params or {}

    while next_url:
        if max_pages is not None and page > max_pages:
            break

        r = session.get(next_url, params=next_params, timeout=30)

        # Rate limit handling
        if r.status_code == 403 and "X-RateLimit-Remaining" in r.headers:
            remaining = r.headers.get("X-RateLimit-Remaining")
            reset = r.headers.get("X-RateLimit-Reset")
            if remaining == "0" and reset:
                sleep_for = max(0, int(reset) - int(time.time())) + 1
                print(f"[rate-limit] sleeping {sleep_for}s...")
                time.sleep(sleep_for)
                continue

        # Secondary rate limit often returns 403 with message mentioning abuse/secondary limit
        if r.status_code == 403:
            try:
                msg = r.json().get("message", "")
            except Exception:
                msg = ""
            if "secondary rate limit" in msg.lower() or "abuse detection" in msg.lower():
                time.sleep(2.0)
                continue

        r.raise_for_status()

        data = r.json()
        if isinstance(data, list):
            out.extend(data)
        else:
            out.append(data)

        next_url = parse_next_link(r.headers.get("Link"))
        next_params = {}  # next link already includes params
        page += 1
        time.sleep(sleep_between)

    return out


def ingest_task2(
    *,
    initials: str,
    db_path: str,
    github_token: Optional[str] = None,
    per_page: int = 100,
    max_pages: Optional[int] = None,  # set None for full run
    review_workers: int = 8,          # tune: 4-12 typical
) -> Dict[str, int]:
    """
    Ingest required endpoints and store each as separate table.
    Threading is used ONLY for PR reviews (big speed-up, safer for rate limits).
    """
    session = make_session(github_token)

    table_commits     = f"CANDIDATE_{initials}_GH_COMMITS"
    table_pulls       = f"CANDIDATE_{initials}_GH_PULLS"
    table_pr_comments = f"CANDIDATE_{initials}_GH_PULL_COMMENTS"
    table_issues      = f"CANDIDATE_{initials}_GH_ISSUES"
    table_reviews     = f"CANDIDATE_{initials}_GH_PULL_REVIEWS"

    conn = sqlite_conn(db_path)
    write_lock = threading.Lock()

    try:
        for t in [table_commits, table_pulls, table_pr_comments, table_issues, table_reviews]:
            ensure_table(conn, t)
        conn.commit()

        counts: Dict[str, int] = {}

        # --- Base endpoints (sequential pagination) ---
        commits_url = f"{BASE_URL}/repos/{OWNER}/{REPO}/commits"
        pulls_url = f"{BASE_URL}/repos/{OWNER}/{REPO}/pulls"
        pr_comments_url = f"{BASE_URL}/repos/{OWNER}/{REPO}/pulls/comments"
        issues_url = f"{BASE_URL}/repos/{OWNER}/{REPO}/issues"

        commits = github_get_paginated(session, commits_url, {"per_page": per_page}, max_pages=max_pages)
        pulls   = github_get_paginated(session, pulls_url, {"state": "all", "per_page": per_page}, max_pages=max_pages)
        pr_comments = github_get_paginated(session, pr_comments_url, {"per_page": per_page}, max_pages=max_pages)
        issues  = github_get_paginated(session, issues_url, {"state": "all", "per_page": per_page}, max_pages=max_pages)

        counts["commits"] = insert_rows(conn, table_commits, commits_url, commits)
        counts["pulls"] = insert_rows(conn, table_pulls, pulls_url, pulls)
        counts["pulls_comments"] = insert_rows(conn, table_pr_comments, pr_comments_url, pr_comments)
        counts["issues"] = insert_rows(conn, table_issues, issues_url, issues)
        conn.commit()

        # --- Reviews (threaded) ---
        pr_numbers = [p.get("number") for p in pulls if isinstance(p, dict) and p.get("number")]
        pr_numbers = list(dict.fromkeys(pr_numbers))  # unique, preserves order

        def fetch_one_pr_reviews(pr_number: int) -> Tuple[int, str, List[dict]]:
            # each thread uses its own session
            s = make_session(github_token)
            url = f"{BASE_URL}/repos/{OWNER}/{REPO}/pulls/{pr_number}/reviews"
            data = github_get_paginated(s, url, {"per_page": per_page}, max_pages=max_pages, sleep_between=0.05)
            return pr_number, url, data

        total_reviews_inserted = 0
        if pr_numbers:
            with ThreadPoolExecutor(max_workers=review_workers) as ex:
                futures = [ex.submit(fetch_one_pr_reviews, n) for n in pr_numbers]
                for fut in as_completed(futures):
                    pr_number, url, data = fut.result()
                    # serialize writes to SQLite
                    with write_lock:
                        total_reviews_inserted += insert_rows(conn, table_reviews, url, data)
                        conn.commit()

        counts["pull_reviews"] = total_reviews_inserted
        return counts

    finally:
        conn.close()
