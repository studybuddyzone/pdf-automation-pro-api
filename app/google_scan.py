"""Google discovery mode: instead of crawling the site, ask Google (via Serper.dev) for
`site:<host> filetype:pdf`, then reuse ScanJob's verify step so results/downloads/ZIP/preview work unchanged."""
import asyncio
from typing import Awaitable, Callable, Optional
from urllib.parse import urlsplit

from .config import settings
from .scanner import ScanJob
from . import safety

SERPER_URL = "https://google.serper.dev/search"
PER_PAGE = 10           # Google's normal page size (1 Serper credit per call)

# search_fn(query, page) -> list of result URLs. Raises RuntimeError(message) on API errors.
SearchFn = Callable[[str, int], Awaitable[list]]


def make_serper_search(api_key: str) -> SearchFn:
    import httpx

    async def search(query: str, page: int) -> list:
        async with httpx.AsyncClient(timeout=30) as c:
            r = await c.post(SERPER_URL, headers={"X-API-KEY": api_key, "Content-Type": "application/json"},
                             json={"q": query, "page": page} if page > 1 else {"q": query})
        if r.status_code in (401, 403): raise RuntimeError("Serper API key invalid or out of credits")
        if r.status_code == 429: raise RuntimeError("Serper rate limit hit; try again in a minute")
        if r.status_code >= 400: raise RuntimeError(f"Serper HTTP {r.status_code}: {r.text[:200]}")
        return [o["link"] for o in r.json().get("organic", []) if o.get("link")]
    return search


def _in_site(url: str, host: str) -> bool:
    h = safety.host_of(url)
    strip = lambda x: x[4:] if x.startswith("www.") else x
    h, host = strip(h), strip(host)
    return h == host or h.endswith("." + host)


class GoogleScanJob(ScanJob):
    def __init__(self, *a, search_fn: Optional[SearchFn] = None, **kw):
        super().__init__(*a, **kw)
        self.search_fn = search_fn
        self.google_urls = set()

    async def _allowed(self, url):
        # Google mode fetches individual public file URLs (no crawling), so robots.txt is optional here.
        if settings.google_respect_robots or safety.normalize(url) not in self.google_urls:
            return await super()._allowed(url)
        return True, 0

    async def _google_phase(self):
            host = safety.host_of(self.url)
            bare = host[4:] if host.startswith("www.") else host
            query = f"site:{bare} filetype:pdf"
            pages = max(1, -(-settings.google_max_results // PER_PAGE))   # keep paging until Google runs out (cap from env)
            self.log(f"Google search started: {query}")
            await self._guard(self.url)
            empty = 0
            for n in range(1, pages + 1):
                await self._run_gate.wait()
                self.seen.add(f"serp-page-{n}")
                try:
                    links = await self.search_fn(query, n)
                except RuntimeError as e:
                    self.log(str(e), "error"); return False
                self.scanned += 1
                new = 0
                for u in links:
                    if urlsplit(u).scheme in ("http", "https") and _in_site(u, host):
                        before = len(self.pdfs); self._add_pdf(u, f"google:{query}"); self.google_urls.add(safety.normalize(u)); new += len(self.pdfs) - before
                self.log(f"Google page {n}: {len(links)} result(s), {new} new PDF candidate(s) (total {len(self.pdfs)})")
                empty = empty + 1 if new == 0 else 0
                if not links or empty >= 2 or len(self.pdfs) >= settings.max_pdfs: break
                await asyncio.sleep(0.3)
            return True

    async def _main(self):
        try:
            self.state = "running"
            if not await self._google_phase(): self.state = "failed"; return
            if self.pdfs: self.log(f"Verifying {len(self.pdfs)} PDF candidate(s)..."); await self._verify()
            self.state = "done"; self.log(f"Google scan complete: {len(self.pdfs)} PDFs")
        except asyncio.CancelledError:
            self.state = "cancelled"
        except Exception as e:
            self.state = "failed"; self.log(f"Scan failed: {type(e).__name__}: {e}", "error")


class CombinedScanJob(GoogleScanJob):
    """Google results first, then a full website crawl on top: the union gives the most PDFs."""
    async def _main(self):
        try:
            self.state = "running"
            if self.search_fn is not None:
                if not await self._google_phase(): self.log("Google step failed - continuing with the website crawl only", "warn")
            else:
                self.log("No Serper key - using the website crawl only", "warn")
        except asyncio.CancelledError:
            self.state = "cancelled"; return
        except Exception as e:
            self.log(f"Google step error ({type(e).__name__}: {e}) - continuing with the crawl", "warn")
        await ScanJob._main(self)   # crawl + verify everything (Google-listed + crawled)
