"""Download jobs: fetch selected PDFs (polite, size-capped, validated), build ZIP + manifest, serve via /api/download/{job}/file."""
import asyncio, csv, hashlib, io, re, time, uuid, zipfile
from pathlib import Path
from .config import settings
from . import pdfinfo


def safe_name(name: str) -> str:
    n = re.sub(r"[^\w.\- ]", "_", name or "document.pdf").strip(" .")[:120] or "document.pdf"
    return n if n.lower().endswith(".pdf") else n + ".pdf"


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""): h.update(chunk)
    return h.hexdigest()


def _is_pdf(path: Path) -> bool:
    with open(path, "rb") as f: return b"%PDF" in f.read(1024)


def _build_zip(job, got, zip_path: Path):
    used, rows = {}, [["filename", "url", "source_url", "size_bytes", "pages", "status", "sha256"]]
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_STORED) as z:
        for rec, part in got:
            name = safe_name(rec["filename"]); k = name.lower()
            if k in used: used[k] += 1; name = f"{name[:-4]}_{used[k]}.pdf"
            else: used[k] = 0
            z.write(part, name)
            rows.append([name, rec["url"], rec["source_url"], rec["size"], rec["pages"], rec["status"], rec.get("sha256", "")])
        buf = io.StringIO(); csv.writer(buf).writerows(rows); z.writestr("manifest.csv", buf.getvalue())


class DownloadJob:
    def __init__(self, scan, ids, want_zip):
        self.id, self.scan, self.ids, self.zip = uuid.uuid4().hex[:12], scan, ids, want_zip
        self.state, self.progress, self.downloaded, self.failed, self.bytes = "queued", 0, 0, 0, 0
        self.filename = self.error = self.path = None
        self.items, self.created, self.task = [], time.time(), None
        self.dir = Path(settings.data_dir) / "jobs" / self.id

    def status(self):
        return {"job_id": self.id, "state": self.state, "progress": self.progress, "downloaded": self.downloaded,
                "failed": self.failed, "bytes": self.bytes, "filename": self.filename, "error": self.error, "items": self.items}

    def start(self, fetcher):
        self.task = asyncio.create_task(self._run(fetcher))

    async def _run(self, fetcher):
        try:
            self.state = "running"; self.dir.mkdir(parents=True, exist_ok=True)
            by_id = {p["id"]: p for p in self.scan.pdfs.values()}
            recs, got, hashes, limit = [by_id[i] for i in self.ids], [], set(), settings.max_zip_mb * 1048576
            self.items = [{"id": r["id"], "status": "failed", "error": None} for r in recs]
            sem, finished = asyncio.Semaphore(max(1, settings.download_concurrency)), 0

            async def one(n, rec, item):
                nonlocal finished
                def fail(msg, mark=True):
                    item["error"] = msg; self.failed += 1
                    if mark: rec["status"], rec["error"] = "failed", msg
                try:
                    async with sem:
                        if self.bytes >= limit: return fail(f"job size limit {settings.max_zip_mb} MB reached", False)
                        part = self.dir / f"{n:04d}.part"
                        r = await fetcher.download(rec["url"], part, self.scan._guard, settings.max_pdf_mb * 1048576)
                        await asyncio.sleep(self.scan.delay)  # stay polite: each slot waits between files
                    if r.error or r.status != 200: part.unlink(missing_ok=True); return fail(r.error or f"HTTP {r.status}")
                    if not _is_pdf(part): part.unlink(missing_ok=True); return fail("downloaded file is not a PDF")
                    sha, info = await asyncio.to_thread(_sha, part), await asyncio.to_thread(pdfinfo.inspect, part)
                    rec.update(size=r.size, pages=info.get("pages"), sha256=sha, error=None)
                    if info.get("scanned"): rec["status"] = "scanned"
                    elif rec["status"] in ("pending", "failed"): rec["status"] = "downloadable"
                    if sha in hashes: item["status"] = "duplicate"; rec["status"] = "duplicate"; part.unlink(missing_ok=True); return
                    hashes.add(sha); got.append((n, rec, part)); item["status"] = "ok"; self.downloaded += 1; self.bytes += r.size
                finally:
                    finished += 1; self.progress = int(finished / len(recs) * 90)

            await asyncio.gather(*(one(n, rec, it) for n, (rec, it) in enumerate(zip(recs, self.items), 1)))
            got = [(rec, part) for _, rec, part in sorted(got, key=lambda g: g[0])]
            if not got: self.state, self.error = "failed", "no PDF could be downloaded"; return
            stamp = time.strftime("%Y%m%d-%H%M")
            if self.zip or len(got) > 1:
                self.filename = f"pdf-automation-{self.scan.id}-{stamp}.zip"; self.path = self.dir / self.filename
                await asyncio.to_thread(_build_zip, self, got, self.path)
                for _, p in got: p.unlink(missing_ok=True)
            else:
                self.filename = safe_name(got[0][0]["filename"]); self.path = self.dir / self.filename; got[0][1].replace(self.path)
            self.progress, self.state = 100, "done"
        except asyncio.CancelledError: self.state = "failed"; self.error = "cancelled"
        except Exception as e: self.state, self.error = "failed", f"{type(e).__name__}: {e}"


def cleanup(jobs: dict):
    """Delete expired job/preview files and forget old jobs."""
    import shutil
    ttl = settings.job_ttl_min * 60
    for jid in [j for j, job in jobs.items() if time.time() - job.created > ttl and job.state in ("done", "failed")]:
        shutil.rmtree(jobs[jid].dir, ignore_errors=True); jobs.pop(jid)
    prev = Path(settings.data_dir) / "preview"
    if prev.exists():
        for f in prev.iterdir():
            if time.time() - f.stat().st_mtime > ttl: f.unlink(missing_ok=True)
