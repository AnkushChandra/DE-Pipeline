import gzip
from src.tasks import task1 as t1

def test_sitemap_parsing(monkeypatch):
    sitemap = b"""
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://a.com</loc></url>
      <url><loc>https://b.com</loc></url>
    </urlset>
    """

    def fake_fetch(url):
        return sitemap

    monkeypatch.setattr(t1, "fetch_xml", fake_fetch)

    t1.visited_sitemaps.clear()
    t1.seen_urls.clear()

    out = []
    t1.parse_sitemap("http://test", out)

    urls = {r["url"] for r in out}
    assert urls == {"https://a.com", "https://b.com"}
