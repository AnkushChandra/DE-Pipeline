# Snowflake Documentation Pipeline

An end-to-end data pipeline that extracts, consolidates, ingests, and analyzes Snowflake documentation URLs from public sitemaps. Built as a multi-task assessment covering sitemap parsing, data consolidation, concurrent content fetching, analytical SQL queries, and query optimization — all backed by a local SQLite database.

## Project Structure

```
├── src/
│   ├── common/
│   │   └── sqlite_store.py        # Shared SQLite helpers (connection manager, upserts, fetch)
│   └── tasks/
│       ├── task1.py               # Task 1 – Sitemap extraction
│       ├── task2.py               # Task 2 – Data consolidation into DOCS_MASTER
│       ├── task3.py               # Task 3 – Concurrent document content ingestion
│       ├── task4.py               # Task 4 – Analytical SQL queries
│       ├── task5.txt              # Task 5 – Query optimization (SQL + rationale)
│       └── github_pipeline.py     # Bonus – GitHub API ingestion (Apache Airflow repo)
├── tests/
│   ├── conftest.py                # Pytest fixtures (temp DB, SQLite connection)
│   ├── test_task01_unit.py        # Unit tests for sitemap parsing
│   ├── test_task02_integration.py # Integration tests for data consolidation
│   ├── test_task03_unit.py        # Unit tests for per-host throttling
│   └── test_data_quality.py       # Data quality checks (PK enforcement)
├── final.ipynb                    # Jupyter notebook with full walkthrough
├── requirements.txt               # Python dependencies
└── sitemaps.db                    # SQLite database (generated at runtime)
```

## Tasks Overview

### Task 1 – Sitemap Extraction (`task1.py`)
Recursively crawls Snowflake sitemap indexes, handles gzip-compressed XML, deduplicates URLs, and upserts results into a `CANDIDATE_AC_SITEMAP_STAGING` table with `(url, lastmod, extracted_at)`.

### Task 2 – Data Consolidation (`task2.py`)
Reads staging rows and merges them into a `CANDIDATE_AC_DOCS_MASTER` table. Handles source tracking (JSON array), `first_seen_at` / `last_seen_at` timestamps, and metadata merging. Processes in configurable batches and is idempotent.

### Task 3 – Document Content Ingestion (`task3.py`)
Multi-threaded fetcher (10 workers) that downloads document content from every URL in DOCS_MASTER. Features include:
- **Change detection** via `ETag`, `Last-Modified`, and SHA-256 content hashing
- **Per-host throttling** to respect rate limits
- **Retry logic** with exponential backoff for 5xx errors and timeouts
- **1 MB content cap** with truncation tracking
- Results stored in `CANDIDATE_AC_DOCUMENT_CONTENT`

### Task 4 – Analytical Queries (`task4.py`)
Five SQL queries run against the populated database:
- **4a** – Document count by source
- **4b** – Monthly distribution of `lastmod` over the last 12 months
- **4c** – Fetch success rate by source
- **4d** – Top 10 first URL path segments by frequency
- **4e** – Stale documents (lastmod > 180 days old)

### Task 5 – Query Optimization (`task5.txt`)
For three analytical scenarios, provides both a **cost-efficient** and a **time-efficient** SQL implementation with written rationale covering indexing strategies, precomputed columns, and JSON expansion trade-offs.

### Bonus – GitHub Pipeline (`github_pipeline.py`)
Ingests data from the Apache Airflow GitHub repo (commits, pulls, PR comments, issues, reviews) with paginated API calls, rate-limit handling, and threaded review fetching.

## Setup

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Usage

Run each task sequentially — each builds on the output of the previous:

```bash
# Task 1: Extract sitemap URLs
python -m src.tasks.task1

# Task 2: Consolidate into DOCS_MASTER
python -m src.tasks.task2

# Task 3: Fetch document content (threaded)
python -m src.tasks.task3

# Task 4: Run analytical queries
python -m src.tasks.task4
```

## Testing

```bash
pytest tests/ -v
```

Tests cover:
- **Sitemap parsing** – validates XML extraction with monkeypatched HTTP
- **Consolidation idempotency** – ensures re-runs don't duplicate rows
- **Throttle behavior** – confirms per-host delay is enforced
- **Primary key enforcement** – verifies upsert deduplication in SQLite

## Tech Stack

- **Python 3.10+**
- **SQLite** (WAL mode) – local storage for all pipeline data
- **requests** – HTTP client for sitemap/content fetching
- **pandas** – data analysis (notebook)
- **pytest** – test framework
- **concurrent.futures** – thread pool for parallel fetching
