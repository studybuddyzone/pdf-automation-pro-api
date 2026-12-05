"""Deep scan engine: polite BFS crawler that discovers PDF links. Stdlib + bs4 only (HTTP is injected)."""
import asyncio, hashlib, re, time
from collections import deque
from datetime import datetime
from typing import Optional
from urllib.parse import urljoin, urlsplit, unquote, parse_qs
from urllib.robotparser import RobotFileParser
from bs4 import BeautifulSoup

from .config import settings
from . import safety

SKIP_EXT = {"zip","rar","7z","exe","jpg","jpeg","png","gif","webp","svg","mp4","mp3","avi","mov","doc","docx","xls","xlsx","ppt","pptx","css","js","ico","woff","woff2","ttf","apk","dmg","iso"}
PDF_PATH = re.compile(r"\.pdf($|[/?#])", re.I)
DOC_HINT = re.compile(r"download|getfile|attachment|file_?id", re.I)
PDF_IN_TEXT = re.compile(r"""https?://[^\s"'<>\\()]+?\.pdf(?:\?[^\s"'<>\\()]*)?|["'](/?[^"'\s<>\\()]+?\.pdf(?:\?[^"'\s<>\\()]*)?)["']""", re.I)


def _looks_pdf(url: str) -> bool:
    return bool(PDF_PATH.search(urlsplit(url).path + "/"))


def extract(html: str, base: str):
    """-> (page_links [(url, doc_like)], pdf_urls). Handles <a>, embed/object/iframe, PDF.js viewer ?file=, inline scripts."""
    soup = BeautifulSoup(html, "html.parser")
    pages, pdfs = [], []
    def consider(raw, doc_like=False):
        if not raw or raw.strip().lower().startswith(("mailto:", "javascript:", "tel:", "data:", "#")):
            return
        u = urljoin(base, raw.strip())
        if urlsplit(u).scheme not in ("http", "https"):
            return
        if _looks_pdf(u):
            pdfs.append(u); return
        for vals in parse_qs(urlsplit(u).query).values():  # e.g. viewer.html?file=/x.pdf
            for v in vals:
                if _looks_pdf(unquote(v)):
                    pdfs.append(urljoin(u, unquote(v))); return
        ext = urlsplit(u).path.rsplit(".", 1)[-1].lower() if "." in urlsplit(u).path.rsplit("/", 1)[-1] else ""
        if ext in SKIP_EXT:
            return
        pages.append((u, doc_like or bool(DOC_HINT.search(u))))
    for t in soup.find_all("a", href=True):
        consider(t["href"], t.has_attr("download"))
    for tag, attr in (("embed", "src"), ("iframe", "src"), ("object", "data"), ("source", "src"), ("link", "href")):
        for t in soup.find_all(tag, **{attr: True}):
            consider(t[attr])
    for m in PDF_IN_TEXT.finditer(html):  # inline scripts / data attributes
        raw = m.group(1) or m.group(0)
        u = urljoin(base, raw)
        if urlsplit(u).scheme in ("http", "https"): pdfs.append(u)
    return list(dict.fromkeys(pages)), list(dict.fromkeys(pdfs))


class ScanJob:
    def __init__(self, scan_id, url, fetcher, depth=2, max_pages=100, delay_ms=1000, allow_private=None):
        self.id, self.url, self.fetcher = scan_id, safety.normalize(url), fetcher
        self.depth = max(0, min(depth, settings.max_depth))
        self.max_pages = max(1, min(max_pages, settings.max_pages))
        self.delay = max(delay_ms, settings.min_delay_ms) / 1000
        self.allow_private = settings.allow_private if allow_private is None else allow_private
        self.state, self.seen, self.scanned = "queued", set(), 0
        self.pdfs: dict = {}
        self.logs, self._delivered = [], 0
        self.created = time.time()
        self._run_gate = asyncio.Event(); self._run_gate.set()
        self._robots, self._last = {}, 0.0
        self.task: Optional[asyncio.Task] = None

    # ---- public API ----
    def log(self, msg, level="info"):
        self.logs.append({"t": datetime.now().strftime("%H:%M:%S"), "level": level, "msg": msg})

    def status(self, since: Optional[int] = None):
        if since is None:  # default: only entries not yet delivered (frontend appends them)
            out, self._delivered = self.logs[self._delivered:], len(self.logs)
        else:
            out = self.logs[max(0, since):]
        return {"scan_id": self.id, "state": self.state, "pages_discovered": len(self.seen), "pages_scanned": self.scanned,
                "pdfs_found": len(self.pdfs), "duplicates": sum(p["status"] == "duplicate" for p in self.pdfs.values()),
                "log": out, "log_cursor": len(self.logs)}

    def results(self, status=None):
        return {"scan_id": self.id, "state": self.state,
                "pdfs": [p for p in self.pdfs.values() if not status or p["status"] == status]}

    def start(self):
        self.task = asyncio.create_task(self._main())

    def pause(self):
        if self.state != "running": raise ValueError(f"cannot pause while {self.state}")
        self.state = "paused"; self._run_gate.clear(); self.log("Scan paused")

    def resume(self):
        if self.state != "paused": raise ValueError(f"cannot resume while {self.state}")
        self.state = "running"; self._run_gate.set(); self.log("Scan resumed")

    def cancel(self):
        if self.state in ("done", "cancelled", "failed"): raise ValueError(f"scan already {self.state}")
        self.state = "cancelled"; self._run_gate.set()
        if self.task: self.task.cancel()
        self.log("Scan cancelled")

    # ---- internals ----
    async def _guard(self, url):
        if not self.allow_private:
            await asyncio.to_thread(safety.assert_public_host, safety.host_of(url))

    async def _throttle(self, extra=0.0):
        await self._run_gate.wait()
        wait = max(self.delay, extra) - (time.monotonic() - self._last)
        if wait > 0: await asyncio.sleep(wait)
        await self._run_gate.wait()
        self._last = time.monotonic()

    async def _allowed(self, url):
        p = urlsplit(url); origin = f"{p.scheme}://{p.netloc}"
        if origin not in self._robots:
            await self._throttle()
            r = await self.fetcher.get(origin + "/robots.txt", self._guard, 500_000, True)
            rp = RobotFileParser()
            if r.status == 200 and r.text is not None: rp.parse(r.text.splitlines())
            elif r.status in (401, 403) or r.status >= 500 or r.error: rp.disallow_all = True
            else: rp.allow_all = True
            self._robots[origin] = rp
            self.log(f"robots.txt for {p.netloc}: {'blocks everything' if rp.disallow_all else 'loaded' if r.status == 200 else 'none (allowed)'}")
        rp = self._robots[origin]
        return rp.can_fetch(settings.user_agent, url), (rp.crawl_delay(settings.user_agent) or 0)

    def _add_pdf(self, url, source):
        key = safety.normalize(url)
        if key in self.pdfs or len(self.pdfs) >= settings.max_pdfs: return
        name = unquote(urlsplit(key).path.rsplit("/", 1)[-1]) or "document.pdf"
        self.pdfs[key] = {"id": hashlib.sha1(key.encode()).hexdigest()[:12], "filename": name, "url": key,
                          "source_url": source, "size": None, "pages": None, "status": "pending", "error": None}
        self.log(f"PDF found: {name}")

    async def _verify(self):
        """HEAD every candidate: confirm it is really a PDF, read size, flag duplicates (same filename + size)."""
        sigs = {}
        for rec in list(self.pdfs.values()):
            ok, crawl_delay = await self._allowed(rec["url"])
            if not ok:
                rec["status"], rec["error"] = "failed", "disallowed by robots.txt"; continue
            await self._throttle(crawl_delay)
            r = await self.fetcher.head(rec["url"], self._guard)
            ct, cd = r.headers.get("content-type", "").lower(), r.headers.get("content-disposition", "").lower()
            if r.error: rec["status"], rec["error"] = "failed", r.error
            elif r.status in (401, 402, 403): rec["status"], rec["error"] = "failed", f"access restricted (HTTP {r.status}) - not bypassed"
            elif r.status >= 400: rec["status"], rec["error"] = "failed", f"HTTP {r.status}"
            elif "pdf" in ct or ("octet-stream" in ct and (".pdf" in cd or _looks_pdf(rec["url"]))):
                cr = r.headers.get("content-range", "")
                size = cr.rsplit("/", 1)[-1] if "/" in cr else r.headers.get("content-length")
                rec["size"] = int(size) if size and size.isdigit() else None
                sig = (rec["filename"].lower(), rec["size"])
                if rec["size"] is not None and sig in sigs: rec["status"] = "duplicate"
                else: rec["status"] = "downloadable"; sigs.setdefault(sig, rec["id"])
            else: rec["status"], rec["error"] = "failed", f"not a PDF (content-type: {ct or 'unknown'})"

    async def _main(self):
        try:
            self.state = "running"; self.log(f"Scan started: {self.url} (depth {self.depth}, max {self.max_pages} pages)")
            validate = await self._guard(self.url)
            queue, self.seen = deque([(self.url, 0, self.url)]), {self.url}
            while queue and self.scanned < self.max_pages:
                url, d, parent = queue.popleft()
                ok, cdelay = await self._allowed(url)
                if not ok: self.log(f"Skipped (robots.txt): {url}", "warn"); continue
                await self._throttle(cdelay)
                r = await self.fetcher.get(url, self._guard, settings.max_html_bytes)
                self.scanned += 1
                ct = r.headers.get("content-type", "").lower()
                if r.error: self.log(f"Failed {url}: {r.error}", "warn")
                elif r.status in (401, 402, 403, 407): self.log(f"Access restricted (HTTP {r.status}), skipped - never bypassed: {url}", "warn")
                elif r.status in (429, 503):
                    wait = min(int(r.headers["retry-after"]) if r.headers.get("retry-after", "").isdigit() else 10, 60)
                    self.log(f"Rate limited (HTTP {r.status}); backing off {wait}s", "warn"); await asyncio.sleep(wait)
                elif r.status >= 400: self.log(f"HTTP {r.status}: {url}", "warn")
                elif "pdf" in ct: self._add_pdf(r.url, parent)
                elif r.text is not None and not safety.same_site(r.url, self.url): self.log(f"Redirected off-site, skipped: {r.url}", "warn")
                elif r.text is not None:
                    links, pdfs = extract(r.text, r.url)
                    for u in pdfs: self._add_pdf(u, r.url)
                    for u, doc_like in links:
                        k = safety.normalize(u)
                        if k in self.seen or not safety.same_site(k, self.url): continue
                        if d < self.depth or (doc_like and d <= self.depth):
                            self.seen.add(k); queue.append((k, d + 1, r.url))
                    self.log(f"Scanned ({self.scanned}) {url} - {len(pdfs)} PDF link(s)")
            if self.pdfs: self.log(f"Verifying {len(self.pdfs)} PDF candidate(s)..."); await self._verify()
            self.state = "done"; self.log(f"Scan complete: {self.scanned} pages, {len(self.pdfs)} PDFs")
        except asyncio.CancelledError:
            self.state = "cancelled"
        except Exception as e:
            self.state = "failed"; self.log(f"Scan failed: {type(e).__name__}: {e}", "error")
