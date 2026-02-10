# src/tasks/task01_sitemap_extraction.py
import gzip
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set, Tuple

import requests

from src.common.sqlite_store import upsert_sitemap_staging


INITIALS = "AC"  # <-- change to your initials
DB_PATH = "sitemaps.db"
TABLE_NAME = f"CANDIDATE_{INITIALS}_SITEMAP_STAGING"

START_SITEMAPS = [
    "https://docs.snowflake.com/en/sitemap.xml",
    "https://other-docs.snowflake.com/en/sitemap.xml",
]

visited_sitemaps: Set[str] = set()
seen_urls: Set[str] = set()


def fetch_xml(url: str) -> bytes:
    r = requests.get(
        url,
        timeout=30,
        headers={"User-Agent": "candidate-sitemap-parser/1.0"},
    )
    r.raise_for_status()
    content = r.content

    is_gz = (
        url.endswith(".gz")
        or r.headers.get("Content-Encoding", "").lower() == "gzip"
        or content[:2] == b"\x1f\x8b"
    )
    if is_gz:
        return gzip.decompress(content)
    return content


def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1]


def parse_sitemap(url: str, out_rows: List[Dict[str, Optional[str]]]) -> None:
    if url in visited_sitemaps:
        return
    visited_sitemaps.add(url)

    xml_bytes = fetch_xml(url)
    root = ET.fromstring(xml_bytes)
    root_tag = strip_ns(root.tag)

    if root_tag == "sitemapindex":
        for sm in root.findall(".//{*}sitemap"):
            loc_el = sm.find("{*}loc")
            if loc_el is None or not loc_el.text:
                continue
            parse_sitemap(loc_el.text.strip(), out_rows)

    elif root_tag == "urlset":
        for u in root.findall(".//{*}url"):
            loc_el = u.find("{*}loc")
            if loc_el is None or not loc_el.text:
                continue

            doc_url = loc_el.text.strip()
            if not doc_url or doc_url in seen_urls:
                continue
            seen_urls.add(doc_url)

            lastmod_el = u.find("{*}lastmod")
            lastmod = lastmod_el.text.strip() if (lastmod_el is not None and lastmod_el.text) else None

            out_rows.append({"url": doc_url, "lastmod": lastmod})


def main() -> None:
    extracted: List[Dict[str, Optional[str]]] = []
    for sitemap in START_SITEMAPS:
        parse_sitemap(sitemap, extracted)

    now = datetime.now(timezone.utc).isoformat()
    rows: List[Tuple[str, Optional[str], str]] = [(r["url"], r["lastmod"], now) for r in extracted]

    changes = upsert_sitemap_staging(
        db_path=DB_PATH,
        table_name=TABLE_NAME,
        rows=rows,
    )

    print(f"Collected {len(extracted)} unique URLs; applied {changes} row changes.")
    print(f"Saved to SQLite: {DB_PATH} | Table: {TABLE_NAME}")


if __name__ == "__main__":
    main()
