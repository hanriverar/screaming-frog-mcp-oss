import asyncio
from screaming_frog_mcp import server

def test_standalone_crawl_never_launches_without_coordinator(monkeypatch):
    monkeypatch.delenv("SF_MVP2_HUB_URL", raising=False)
    async def forbidden(*args, **kwargs):
        raise AssertionError("direct launch must not be called")
    monkeypatch.setattr(server, "_crawl_site_direct", forbidden)
    answer = asyncio.run(server.crawl_site("https://example.com"))
    assert "authorization required" in answer.lower()
