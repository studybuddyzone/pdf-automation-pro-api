"""Run: python -m unittest -v"""
import asyncio, tempfile, threading, unittest, urllib.request, zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from app.config import settings
from app.fetcher import Resp
from app.scanner import ScanJob
from app.downloader import DownloadJob, safe_name

A = b"%PDF-1.4 AAAA" + b"a" * 50
FILES = {"/a.pdf": A, "/b.pdf": A, "/c.pdf": b"%PDF-1.4 CCCC" + b"c" * 70, "/fake.pdf": b"<html>not a pdf</html>", "/big.pdf": b"%PDF" + b"x" * 2_000_000}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        d = FILES.get(self.path)
        if d is None: self.send_response(404); self.end_headers(); return
        self.send_response(200); self.send_header("Content-Length", str(len(d))); self.end_headers(); self.wfile.write(d)

class Fx:  # test double with the same download() interface as HttpxFetcher
    async def download(self, url, dest, guard, max_bytes):
        def go():
            try:
                with urllib.request.urlopen(url, timeout=5) as r, open(dest, "wb") as f:
                    n = 0
                    while chunk := r.read(65536):
                        n += len(chunk)
                        if n > max_bytes: return Resp(url, 200, {}, None, "file larger than limit")
                        f.write(chunk)
                    return Resp(url, 200, {}, None, None, n)
            except urllib.error.HTTPError as e: return Resp(url, e.code, {}, None, f"HTTP {e.code}")
        return await asyncio.to_thread(go)

class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = HTTPServer(("127.0.0.1", 0), H); cls.base = f"http://127.0.0.1:{cls.srv.server_port}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
    @classmethod
    def tearDownClass(cls): cls.srv.shutdown()

    def scan(self, names):
        s = ScanJob("s1", self.base + "/", Fx(), allow_private=True); s.delay = 0
        for n in names:
            u = f"{self.base}/{n}.pdf"
            s.pdfs[u] = {"id": n, "filename": n + ".pdf", "url": u, "source_url": self.base, "size": None, "pages": None, "status": "downloadable", "error": None}
        return s

    def run_job(self, names, ids, want_zip):
        settings.data_dir = tempfile.mkdtemp()
        async def go():
            j = DownloadJob(self.scan(names), ids, want_zip); j.start(Fx()); await j.task; return j
        return asyncio.run(go())

    def test_zip_dedup_and_manifest(self):
        j = self.run_job(["a", "b", "c"], ["a", "b", "c"], True)
        self.assertEqual(j.state, "done"); self.assertEqual(j.downloaded, 2)  # b is a content-duplicate of a
        names = zipfile.ZipFile(j.path).namelist()
        self.assertEqual(sorted(names), ["a.pdf", "c.pdf", "manifest.csv"])
        self.assertEqual([i["status"] for i in j.items], ["ok", "duplicate", "ok"])
        self.assertEqual(j.scan.pdfs[f"{self.base}/b.pdf"]["status"], "duplicate")
        self.assertEqual(j.progress, 100); self.assertEqual(j.bytes, len(A) + len(FILES["/c.pdf"]))

    def test_single_selected_returns_pdf(self):
        j = self.run_job(["c"], ["c"], False)
        self.assertEqual(j.state, "done"); self.assertEqual(j.filename, "c.pdf"); self.assertEqual(Path(j.path).read_bytes(), FILES["/c.pdf"])

    def test_fake_pdf_and_missing_are_failed_not_hidden(self):
        j = self.run_job(["fake", "nope", "c"], ["fake", "nope", "c"], False)
        self.assertEqual(j.state, "done"); self.assertEqual(j.failed, 2)
        self.assertIn("not a PDF", j.items[0]["error"]); self.assertEqual(j.items[1]["error"], "HTTP 404")
        self.assertEqual(j.scan.pdfs[f"{self.base}/fake.pdf"]["status"], "failed")

    def test_all_failed_marks_job_failed(self):
        j = self.run_job(["fake"], ["fake"], True)
        self.assertEqual(j.state, "failed"); self.assertTrue(j.error)

    def test_size_limit(self):
        old, settings.max_pdf_mb = settings.max_pdf_mb, 1
        try: j = self.run_job(["big"], ["big"], False)
        finally: settings.max_pdf_mb = old
        self.assertEqual(j.state, "failed"); self.assertIn("larger", j.items[0]["error"])

    def test_safe_name(self):
        self.assertNotIn("?", safe_name("a?b.pdf")); self.assertFalse(safe_name("../../etc/x").startswith("."))
        self.assertNotIn("/", safe_name("../../x")); self.assertTrue(safe_name("noext").endswith(".pdf"))

try: import pypdf
except ImportError: pypdf = None

@unittest.skipIf(pypdf is None, "pypdf not installed")
class PdfInfoTest(unittest.TestCase):
    def test_blank_pdf_is_flagged_scanned_with_page_count(self):
        from app import pdfinfo
        w = pypdf.PdfWriter(); w.add_blank_page(100, 100); w.add_blank_page(100, 100)
        f = tempfile.mktemp(suffix=".pdf"); w.write(f)
        info = pdfinfo.inspect(f); self.assertEqual(info["pages"], 2); self.assertTrue(info["scanned"])
        self.assertEqual(pdfinfo.inspect(__file__), {})  # garbage input -> {} not a crash

if __name__ == "__main__": unittest.main()
