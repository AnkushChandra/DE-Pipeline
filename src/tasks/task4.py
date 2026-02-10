# scripts/run_task4_queries.py
# Run: python -m scripts.run_task4_queries
# (make sure scripts/__init__.py exists OR run: python scripts/run_task4_queries.py)

import sqlite3
from pathlib import Path

INITIALS = "AC"
DB_PATH = "sitemaps.db"

DOCS_MASTER = f"CANDIDATE_{INITIALS}_DOCS_MASTER"
DOC_CONTENT = f"CANDIDATE_{INITIALS}_DOCUMENT_CONTENT"

QUERIES = {
    "4a_document_count_by_source": f"""
    WITH src AS (
      SELECT m.url, json_each.value AS source
      FROM {DOCS_MASTER} m, json_each(m.sources)
    )
    SELECT source, COUNT(*) AS document_count
    FROM src
    GROUP BY source
    ORDER BY document_count DESC, source ASC;
    """,
    "4b_monthly_distribution_lastmod_12mo": f"""
    WITH params AS (
      SELECT date('now','start of month') AS this_month_start
    ),
    months AS (
      SELECT 0 AS i, (SELECT this_month_start FROM params) AS month_start
      UNION ALL
      SELECT i + 1, date(month_start, '-1 month')
      FROM months
      WHERE i < 11
    ),
    docs AS (
      SELECT date(json_extract(m.metadata, '$.lastmod'), 'start of month') AS lastmod_month
      FROM {DOCS_MASTER} m
      WHERE json_extract(m.metadata, '$.lastmod') IS NOT NULL
    )
    SELECT months.month_start AS month, COUNT(docs.lastmod_month) AS document_count
    FROM months
    LEFT JOIN docs ON docs.lastmod_month = months.month_start
    GROUP BY months.month_start
    ORDER BY months.month_start ASC;
    """,
    "4c_fetch_success_rate_by_source": f"""
    WITH src AS (
      SELECT m.url, json_each.value AS source
      FROM {DOCS_MASTER} m, json_each(m.sources)
    ),
    joined AS (
      SELECT src.source, c.status_code, c.error
      FROM src
      LEFT JOIN {DOC_CONTENT} c ON c.url = src.url
    )
    SELECT
      source,
      COUNT(*) AS total_urls,
      SUM(CASE WHEN status_code = 200 AND error IS NULL THEN 1 ELSE 0 END) AS success_urls,
      ROUND(
        100.0 * SUM(CASE WHEN status_code = 200 AND error IS NULL THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0),
        2
      ) AS success_rate_pct
    FROM joined
    GROUP BY source
    ORDER BY success_rate_pct DESC, source ASC;
    """,
    "4d_top10_first_path_segment": f"""
    WITH cleaned AS (
      SELECT
        url,
        CASE
          WHEN instr(url, '://') > 0 THEN substr(url, instr(url, '://') + 3)
          ELSE url
        END AS no_scheme
      FROM {DOCS_MASTER}
    ),
    path_only AS (
      SELECT
        url,
        CASE
          WHEN instr(no_scheme, '/') > 0 THEN substr(no_scheme, instr(no_scheme, '/') + 1)
          ELSE ''
        END AS path
      FROM cleaned
    ),
    first_segment AS (
      SELECT
        url,
        CASE
          WHEN path = '' THEN ''
          WHEN instr(path, '/') > 0 THEN substr(path, 1, instr(path, '/') - 1)
          ELSE path
        END AS segment
      FROM path_only
    )
    SELECT segment, COUNT(*) AS frequency
    FROM first_segment
    WHERE segment <> ''
    GROUP BY segment
    ORDER BY frequency DESC, segment ASC
    LIMIT 10;
    """,
    "4e_stale_lastmod_180_days": f"""
    WITH docs AS (
      SELECT json_extract(metadata, '$.lastmod') AS lastmod
      FROM {DOCS_MASTER}
      WHERE json_extract(metadata, '$.lastmod') IS NOT NULL
    ),
    flags AS (
      SELECT
        lastmod,
        CASE WHEN date(lastmod) <= date('now', '-180 days') THEN 1 ELSE 0 END AS is_stale
      FROM docs
    )
    SELECT
      SUM(is_stale) AS stale_count,
      COUNT(*) AS total_with_lastmod,
      ROUND(100.0 * SUM(is_stale) / NULLIF(COUNT(*), 0), 2) AS stale_pct
    FROM flags;
    """,
}


def print_rows(name: str, cols: list[str], rows: list[tuple], max_rows: int = 50) -> None:
    print("\n" + "=" * 90)
    print(name)
    print("=" * 90)
    print(" | ".join(cols))
    print("-" * 90)
    for r in rows[:max_rows]:
        print(" | ".join("" if v is None else str(v) for v in r))
    if len(rows) > max_rows:
        print(f"... ({len(rows) - max_rows} more rows)")
    print()


def run_query(conn: sqlite3.Connection, sql: str) -> tuple[list[str], list[tuple]]:
    cur = conn.execute(sql)
    cols = [d[0] for d in cur.description] if cur.description else []
    rows = cur.fetchall()
    return cols, rows


def main() -> None:
    db_file = Path(DB_PATH)
    if not db_file.exists():
        raise SystemExit(f"DB not found: {db_file.resolve()}")

    with sqlite3.connect(DB_PATH) as conn:
        # helpful: return rows as tuples (default). JSON1 is usually enabled in stdlib sqlite.
        for name, sql in QUERIES.items():
            try:
                cols, rows = run_query(conn, sql)
                print_rows(name, cols, rows)
            except sqlite3.OperationalError as e:
                print("\n" + "=" * 90)
                print(name)
                print("=" * 90)
                print(f"ERROR: {e}")
                print("Tip: confirm your tables exist and JSON1 is enabled.")
                print()


if __name__ == "__main__":
    main()
