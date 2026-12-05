import asyncio, io, tempfile, unittest, zipfile
from pathlib import Path
from app.fetcher import Resp
from app.streamzip import stream_zip

PDF = b"%PDF-1.4 " + b"x" * 91
class Scan:
    delay = 0
    async def _guard(self, url): pass
class F:
    async def download(self, url, dest, guard, max_bytes):
        if "missing" in url: return Resp(url, 404, {}, None, "HTTP 404")
        data = PDF if "same" in url else PDF + url.encode()
        Path(dest).write_bytes(data); return Resp(url, 200, {}, None, None, len(data))
def rec(i, u, name=None): return {"id": str(i), "filename": name or u.rsplit("/", 1)[-1], "url": "https://e.com/" + u, "source_url": "s"}

class T(unittest.TestCase):
    def test_stream(self):
        recs = [rec(1, "a.pdf"), rec(2, "other/b.pdf", "a.pdf"), rec(3, "missing.pdf"), rec(4, "same1.pdf"), rec(5, "same2.pdf")]
        async def run():
            out = b""
            async for c in stream_zip(Scan(), recs, F(), Path(tempfile.mkdtemp()) / "t"): out += c
            return out
        z = zipfile.ZipFile(io.BytesIO(asyncio.run(run())))
        self.assertIsNone(z.testzip())
        names = z.namelist()
        self.assertEqual(sorted(names), ["a.pdf", "a_1.pdf", "manifest.csv", "same1.pdf"])
        m = z.read("manifest.csv").decode(); self.assertIn("failed: HTTP 404", m); self.assertIn("duplicate", m)
