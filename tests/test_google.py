import asyncio, unittest
from app.fetcher import Resp
from app.google_scan import GoogleScanJob

class F:
    async def head(self, url, guard): return Resp(url, 200, {"content-type": "application/pdf", "content-length": "100"})

class GoogleTest(unittest.TestCase):
    def test_google_scan(self):
        async def fake(q, page):
            self.assertEqual(q, "site:example.com filetype:pdf")
            return ["https://example.com/a.pdf", "https://sub.example.com/b.pdf", "https://evil.com/c.pdf", "https://example.com/a.pdf"]
        async def run():
            j = GoogleScanJob("t1", "https://example.com", F(), 2, 100, 0, allow_private=True, search_fn=fake)
            j.start(); await j.task; return j
        j = asyncio.run(run())
        self.assertEqual(j.state, "done")
        self.assertEqual(sorted(p["filename"] for p in j.pdfs.values()), ["a.pdf", "b.pdf"])
        self.assertTrue(all(p["status"] == "downloadable" for p in j.pdfs.values()))

    def test_api_error_fails_scan(self):
        async def bad(q, page): raise RuntimeError("Serper API key invalid or out of credits")
        async def run():
            j = GoogleScanJob("t2", "https://example.com", F(), 2, 100, 0, allow_private=True, search_fn=bad)
            j.start(); await j.task; return j
        self.assertEqual(asyncio.run(run()).state, "failed")

class CombinedTest(unittest.TestCase):
    def test_combined_without_key_still_runs_crawl(self):
        from app.google_scan import CombinedScanJob
        from app.scanner import ScanJob
        async def fake_main(self): self.state = "done"
        orig = ScanJob._main; ScanJob._main = fake_main
        try:
            async def run():
                j = CombinedScanJob("t3", "https://example.com", F(), 2, 100, 0, allow_private=True, search_fn=None)
                j.start(); await j.task; return j
            self.assertEqual(asyncio.run(run()).state, "done")
        finally: ScanJob._main = orig
