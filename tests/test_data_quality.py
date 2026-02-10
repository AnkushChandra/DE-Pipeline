from src.common.sqlite_store import upsert_sitemap_staging, sqlite_conn

def test_primary_key_enforced(tmp_db_path):
    rows = [
        ("https://x.com", None, "2025-01-01T00:00:00Z"),
        ("https://x.com", None, "2025-01-02T00:00:00Z"),
    ]

    upsert_sitemap_staging(
        db_path=tmp_db_path,
        table_name="STAGING",
        rows=rows,
    )

    with sqlite_conn(tmp_db_path) as conn:
        n = conn.execute("SELECT COUNT(*) FROM STAGING").fetchone()[0]
        assert n == 1
