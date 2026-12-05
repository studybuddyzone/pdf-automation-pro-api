"""Run: python -m unittest -v   (uses a local test site; needs only bs4)"""
import asyncio, threading, unittest, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, HTTPServer
from app.fetcher import Resp
from app.scanner import ScanJob, extract

PDF = b"%PDF-1.4 " + b"x" * 91  # 100 bytes
PAGES = {
 "/": '<a href="/a.html">A</a><a href="/files/x.pdf">x</a><a href="/files/x.pdf">again</a><embed src="/files/embedded.pdf">'
      '<a href="/viewer.html?file=/files/viewer.pdf">v</a><a href="/dl?id=1" download>Get</a><a href="/forbidden">f</a>'
      '<a href="https://other.example/y.pdf">ext</a><a href="/private/">p</a><a href="/files/copy/x.pdf">copy</a>',
 "/a.html": '<a href="/deep/c.html">c</a><script>var f="/files/script.pdf";</script>',
 "/deep/c.html": '<a href="/files/toodeep.pdf">t</a>',
 "/private/": '<a href="/files/secret.pdf">s</a>',
}
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _do(self, body=True):
        p = self.path.split("?")[0]
        if p == "/robots.txt": return self._send(200, "text/plain", b"User-agent: *\nDisallow: /private/\n", body)
        if p in PAGES: return self._send(200, "text/html", PAGES[p].encode(), body)
        if p.startswith("/files/") and p != "/files/missing.pdf": return self._send(200, "application/pdf", PDF, body)
        if p == "/dl": return self._send(200, "application/pdf", PDF, body)
        if p == "/forbidden": return self._send(403, "text/html", b"no", body)
        self._send(404, "text/html", b"nf", body)
    def _send(self, code, ct, data, body):
        self.send_response(code); self.send_header("Content-Type", ct); self.send_header("Content-Length", str(len(data))); self.end_headers()
        if body: self.wfile.write(data)
    def do_GET(self): self._do()
    def do_HEAD(self): self._do(False)

class UrllibFetcher:  # test double: same interface as HttpxFetcher
    def _sync(self, method, url, text):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=5) as r:
                h = {k.lower(): v for k, v in r.headers.items()}
                return Resp(url, r.status, h, r.read().decode() if text and "html" in h.get("content-type", "") or text == "force" else None)
        except urllib.error.HTTPError as e:
            return Resp(url, e.code, {k.lower(): v for k, v in e.headers.items()})
        except Exception as e: return Resp(url, 0, {}, None, str(e))
    async def get(self, url, guard, max_bytes, force_text=False): return await asyncio.to_thread(self._sync, "GET", url, "force" if force_text else True)
    async def head(self, url, guard): return await asyncio.to_thread(self._sync, "HEAD", url, False)

class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = HTTPServer(("127.0.0.1", 0), H); cls.base = f"http://127.0.0.1:{cls.srv.server_port}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
    @classmethod
    def tearDownClass(cls): cls.srv.shutdown()

    def run_scan(self, depth=1, **kw):
        async def go():
            j = ScanJob("t1", self.base + "/", UrllibFetcher(), depth=depth, max_pages=50, delay_ms=0, allow_private=True)
            j.delay = 0; j.start(); await j.task; return j
        return asyncio.run(go())

    def test_discovery_and_rules(self):
        j = self.run_scan(depth=1); urls = {p["url"].replace(self.base, "") for p in j.pdfs.values()}
        self.assertEqual(j.state, "done")
        for want in ("/files/x.pdf", "/files/embedded.pdf", "/files/viewer.pdf", "/files/script.pdf", "/dl?id=1", "/files/copy/x.pdf"):
            self.assertIn(want, urls, want)
        self.assertNotIn("/files/secret.pdf", urls)      # robots.txt disallow respected
        self.assertNotIn("/files/toodeep.pdf", urls)     # depth limit respected
        self.assertFalse(any("other.example" in u for u in j.seen))  # off-site pages never crawled
        self.assertIn("https://other.example/y.pdf", j.pdfs)         # off-site PDF link still listed (verified, not crawled)
        self.assertEqual(sum(p["url"].endswith("/files/x.pdf") for p in j.pdfs.values()), 1)  # URL dedup
        st = {p["url"].replace(self.base, ""): p["status"] for p in j.pdfs.values()}
        self.assertEqual(st["/files/x.pdf"], "downloadable"); self.assertEqual(st["/files/copy/x.pdf"], "duplicate")
        self.assertEqual(j.pdfs[next(k for k in j.pdfs if k.endswith("/files/x.pdf"))]["size"], 100)
        self.assertTrue(any("never bypassed" in l["msg"] for l in j.logs))  # 403 skipped, logged
        self.assertTrue(any("robots" in l["msg"] for l in j.logs))

    def test_depth_two_reaches_deeper(self):
        urls = {p["url"].replace(self.base, "") for p in self.run_scan(depth=2).pdfs.values()}
        self.assertIn("/files/toodeep.pdf", urls)

    def test_status_log_delivery(self):
        j = self.run_scan(); a = j.status(); b = j.status()
        self.assertTrue(a["log"]); self.assertEqual(b["log"], [])  # drained once
        self.assertEqual(len(j.status(since=0)["log"]), a["log_cursor"])

    def test_cancel_and_pause_guards(self):
        async def go():
            j = ScanJob("t2", self.base + "/", UrllibFetcher(), depth=2, max_pages=50, delay_ms=0, allow_private=True); j.delay = 0.2
            j.start(); await asyncio.sleep(0.3); j.pause(); self.assertEqual(j.state, "paused")
            n = j.scanned; await asyncio.sleep(0.5); self.assertLessEqual(j.scanned - n, 1)
            j.resume(); await asyncio.sleep(0.1); j.cancel()
            try: await j.task
            except asyncio.CancelledError: pass
            self.assertEqual(j.state, "cancelled")
            with self.assertRaises(ValueError): j.cancel()
        asyncio.run(go())

    def test_extract(self):
        pages, pdfs = extract('<a href="mailto:a@b.c">m</a><a href="/x.zip">z</a><a href="/p">p</a><a href="/f.PDF?dl=1">f</a>', "http://s.test/")
        self.assertEqual([u for u, _ in pages], ["http://s.test/p"]); self.assertEqual(pdfs, ["http://s.test/f.PDF?dl=1"])

if __name__ == "__main__": unittest.main()


class StubSiteFetcher:
    """Serves robots.txt with a Sitemap line, a sitemap index, a sitemap and one page - no network."""
    FILES = {
        "/robots.txt": "User-agent: *\nDisallow: /private/\nSitemap: https://s.example/sm-index.xml\n",
        "/sm-index.xml": "<sitemapindex><sitemap><loc>https://s.example/sm1.xml</loc></sitemap></sitemapindex>",
        "/sm1.xml": "<urlset><url><loc>https://s.example/docs/hidden.pdf</loc></url><url><loc>https://s.example/page2</loc></url>"
                    "<url><loc>https://other.example/x.pdf</loc></url></urlset>",
        "/": "<p>no links</p>", "/page2": '<a href="/docs/two.pdf">t</a>',
    }
    async def get(self, url, guard, max_bytes, force_text=False):
        from urllib.parse import urlsplit
        p = urlsplit(url).path or "/"
        if p in self.FILES: return Resp(url, 200, {"content-type": "text/xml" if p.endswith(".xml") else "text/html" if p != "/robots.txt" else "text/plain"}, self.FILES[p])
        return Resp(url, 404, {})
    async def head(self, url, guard):
        return Resp(url, 200, {"content-type": "application/pdf", "content-length": "100"})


class SitemapTest(unittest.TestCase):
    def test_sitemap_finds_hidden_pdfs(self):
        async def go():
            j = ScanJob("s1", "https://s.example/", StubSiteFetcher(), depth=1, max_pages=20, delay_ms=0, allow_private=True)
            j.delay = 0; j.start(); await j.task; return j
        j = asyncio.run(go()); names = {p["filename"] for p in j.pdfs.values()}
        self.assertEqual(j.state, "done")
        self.assertIn("hidden.pdf", names)      # from sitemap
        self.assertIn("two.pdf", names)         # page only reachable via sitemap
        self.assertNotIn("x.pdf", names)        # off-site ignored


class JsAndExportTest(unittest.TestCase):
    def test_js_pdf_and_csv_and_filters(self):
        class F(StubSiteFetcher):
            FILES = {"/robots.txt": "User-agent: *\nAllow: /\n", "/": '<script src="/app.js"></script>',
                     "/app.js": 'var a="/docs/from-js.pdf"; var b="/docs/Big-Notes.pdf";'}
        async def go():
            j = ScanJob("j1", "https://s.example/", F(), depth=1, max_pages=10, delay_ms=0, allow_private=True)
            j.delay = 0; j.start(); await j.task; return j
        j = asyncio.run(go()); names = {p["filename"] for p in j.pdfs.values()}
        self.assertEqual(names, {"from-js.pdf", "Big-Notes.pdf"})
        self.assertEqual([p["filename"] for p in j.results(q="big")["pdfs"]], ["Big-Notes.pdf"])
        self.assertEqual(len(j.results(min_kb=1)["pdfs"]), 0)   # 100-byte files are below 1 KB filter
        self.assertIn("from-js.pdf", j.export_csv())
