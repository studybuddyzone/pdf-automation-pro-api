"""One-shot streaming ZIP: the browser makes ONE request and the ZIP is built and sent on the fly.
No job state, no polling, no 429, nothing to get stuck. PDFs are fetched a few at a time, written into the ZIP
as they arrive, and deleted right after."""
import asyncio, csv, io, shutil, zipfile
from pathlib import Path
from .config import settings
from .downloader import safe_name, _sha, _is_pdf


class _Sink(io.RawIOBase):
    """Unseekable in-memory sink; zipfile switches to streaming (data-descriptor) mode on it."""
    def __init__(self): self.buf, self.pos = bytearray(), 0
    def writable(self): return True
    def write(self, b): self.buf += b; self.pos += len(b); return len(b)
    def tell(self): return self.pos
    def take(self):
        d = bytes(self.buf); self.buf.clear(); return d


async def stream_zip(scan, recs, fetcher, tmpdir: Path):
    tmpdir.mkdir(parents=True, exist_ok=True)
    sem, limit, spent = asyncio.Semaphore(max(1, settings.download_concurrency)), settings.max_zip_mb * 1048576, [0]

    async def fetch(n, rec):
        async with sem:
            if spent[0] >= limit: return None, f"size limit {settings.max_zip_mb} MB reached"
            part = tmpdir / f"{n:04d}.part"
            r = await fetcher.download(rec["url"], part, scan._guard, settings.max_pdf_mb * 1048576)
            await asyncio.sleep(scan.delay)  # polite pacing per download slot
        if r.error or r.status != 200: part.unlink(missing_ok=True); return None, r.error or f"HTTP {r.status}"
        if not _is_pdf(part): part.unlink(missing_ok=True); return None, "not a PDF"
        spent[0] += r.size
        return part, r.size

    tasks = [asyncio.create_task(fetch(n, rec)) for n, rec in enumerate(recs, 1)]
    sink = _Sink(); z = zipfile.ZipFile(sink, "w", zipfile.ZIP_STORED, allowZip64=True)
    used, seen = {}, set()
    rows = [["filename", "url", "source_url", "size_bytes", "status", "sha256"]]
    try:
        for rec, task in zip(recs, tasks):
            try: part, info = await task
            except Exception as e: part, info = None, f"{type(e).__name__}: {e}"
            if part is None:
                rows.append([rec["filename"], rec["url"], rec["source_url"], "", f"failed: {info}", ""]); continue
            sha = await asyncio.to_thread(_sha, part)
            if sha in seen:
                part.unlink(missing_ok=True); rows.append([rec["filename"], rec["url"], rec["source_url"], info, "duplicate (skipped)", sha]); continue
            seen.add(sha)
            name = safe_name(rec["filename"]); k = name.lower()
            if k in used: used[k] += 1; name = f"{name[:-4]}_{used[k]}.pdf"
            else: used[k] = 0
            with z.open(name, "w", force_zip64=True) as dest, open(part, "rb") as src:
                while True:
                    chunk = src.read(1 << 20)
                    if not chunk: break
                    dest.write(chunk)
                    data = sink.take()
                    if data: yield data
            part.unlink(missing_ok=True)
            data = sink.take()
            if data: yield data
            rows.append([name, rec["url"], rec["source_url"], info, "ok", sha])
        buf = io.StringIO(); csv.writer(buf).writerows(rows); z.writestr("manifest.csv", buf.getvalue())
        z.close()
        data = sink.take()
        if data: yield data
    finally:
        for t in tasks: t.cancel()
        shutil.rmtree(tmpdir, ignore_errors=True)
