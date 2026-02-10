from datetime import datetime, timezone

from src.common.sqlite_store import upsert_sitemap_staging, sqlite_conn
from src.tasks import task2 as t2

def utc():
    return datetime.now(timezone.utc).isoformat()

def test_consolidation_idempotent(tmp_db_path, monkeypatch):
    monkeypatch.setattr(t2, "DB_PATH", tmp_db_path)
    monkeypatch.setattr(t2, "SITEMAP_TABLE", "STAGING")
    monkeypatch.setattr(t2, "DOCS_TABLE", "MASTER")

    rows = [
        ("https://a.com", "2025-01-01", utc()),
        ("https://a.com", "2025-01-01", utc()),
        ("https://b.com", None, utc()),
    ]

    upsert_sitemap_staging(
        db_path=tmp_db_path,
        table_name="STAGING",
        rows=rows,
    )

    t2.run()
    t2.run()  # idempotency

    with sqlite_conn(tmp_db_path) as conn:
        count = conn.execute("SELECT COUNT(*) FROM MASTER").fetchone()[0]
        assert count == 2
