"""FastAPI app - Stage 2 (final): scan + download/ZIP + safe preview + optional API key."""
import asyncio, hmac, time, uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field

from .config import settings
from .fetcher import HttpxFetcher
from .scanner import ScanJob
from .google_scan import GoogleScanJob, CombinedScanJob, make_serper_search
from .downloader import DownloadJob, cleanup, _is_pdf
from . import safety
from .streamzip import stream_zip
from urllib.parse import parse_qs

SCANS: dict[str, ScanJob] = {}
JOBS: dict[str, DownloadJob] = {}
RUNNING = ("queued", "running", "paused")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.fetcher = HttpxFetcher(settings.user_agent, settings.timeout)
    cleanup(JOBS)
    yield
    await app.state.fetcher.aclose()

app = FastAPI(title="PDF Automation Pro API", version="1.0", lifespan=lifespan)


@app.middleware("http")
async def api_key_guard(request, call_next):  # registered BEFORE CORS so CORS wraps it (401s keep CORS headers)
    p = request.url.path
    if settings.api_key and p.startswith("/api/") and p not in ("/api/health", "/api/download/stream") and request.method != "OPTIONS":
        key = request.headers.get("x-api-key", "")
        if not key and ((p.startswith("/api/download/") and p.endswith("/file")) or p.endswith("/export.csv")):  # plain browser download link can't send headers
            key = request.query_params.get("key", "")
        if not hmac.compare_digest(key, settings.api_key):
            return JSONResponse({"detail": "invalid or missing API key"}, status_code=401)
    return await call_next(request)

app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origins, allow_methods=["*"], allow_headers=["*"],
                   expose_headers=["Content-Disposition"])


@app.middleware("http")   # outermost: lets the https website talk to a backend running on the user's own PC (localhost)
async def private_network_access(request, call_next):
    resp = await call_next(request)
    if request.headers.get("access-control-request-private-network"):
        resp.headers["Access-Control-Allow-Private-Network"] = "true"
    return resp


class StartReq(BaseModel):
    url: str
    max_depth: int = Field(2, ge=0, le=10)
    max_pages: int = Field(100, ge=1, le=5000)
    delay_ms: int = Field(1000, ge=0)
    respect_robots: bool = True      # accepted for compatibility; robots.txt is ALWAYS enforced
    same_domain_only: bool = True    # accepted for compatibility; crawling is ALWAYS same-site only
    source: str = Field("crawler", pattern="^(crawler|google|both)$")   # google = discover PDFs via Google (Serper.dev)
    google_api_key: Optional[str] = Field(None, max_length=200)


class DlReq(BaseModel):
    scan_id: str
    pdf_ids: list[str] = Field(min_length=1)


def _scan(scan_id: str) -> ScanJob:
    if scan_id not in SCANS: raise HTTPException(404, "scan not found")
    return SCANS[scan_id]

def _job(job_id: str) -> DownloadJob:
    if job_id not in JOBS: raise HTTPException(404, "download job not found (expired?)")
    return JOBS[job_id]


@app.get("/api/health")
def health():
    return {"ok": True, "stage": 2, "auth_required": bool(settings.api_key),
            "running_scans": sum(j.state in RUNNING for j in SCANS.values())}


# ---------------- scan ----------------
@app.post("/api/scan/start")
async def scan_start(req: StartReq):
    try: url = safety.validate_start_url(req.url)
    except ValueError as e: raise HTTPException(400, str(e))
    if sum(j.state in RUNNING for j in SCANS.values()) >= settings.max_concurrent:
        raise HTTPException(429, "too many scans running; wait for one to finish")
    if not settings.allow_private:
        try: await asyncio.to_thread(safety.assert_public_host, safety.host_of(url))
        except ValueError as e: raise HTTPException(400, str(e))
    for old in sorted((j for j in SCANS.values() if j.state not in RUNNING), key=lambda j: j.created)[:-30]:
        SCANS.pop(old.id, None)
    if req.source in ("google", "both"):
        key = (req.google_api_key or settings.serper_api_key).strip()
        if not key and req.source == "google": raise HTTPException(400, "Google mode needs a Serper.dev API key (Settings, or SERPER_API_KEY on the server)")
        cls = CombinedScanJob if req.source == "both" else GoogleScanJob
        job = cls(uuid.uuid4().hex[:12], url, app.state.fetcher, req.max_depth, req.max_pages, req.delay_ms,
                  search_fn=make_serper_search(key) if key else None)
    else:
        job = ScanJob(uuid.uuid4().hex[:12], url, app.state.fetcher, req.max_depth, req.max_pages, req.delay_ms)
    SCANS[job.id] = job; job.start()
    return {"scan_id": job.id, "state": job.state}

@app.get("/api/scan/{scan_id}/status")
def scan_status(scan_id: str, since: Optional[int] = Query(None, ge=0)):
    return _scan(scan_id).status(since)

def _ctl(scan_id: str, action: str):
    job = _scan(scan_id)
    try: getattr(job, action)()
    except ValueError as e: raise HTTPException(409, str(e))
    return {"scan_id": scan_id, "state": job.state}

@app.post("/api/scan/{scan_id}/pause")
def scan_pause(scan_id: str): return _ctl(scan_id, "pause")
@app.post("/api/scan/{scan_id}/resume")
def scan_resume(scan_id: str): return _ctl(scan_id, "resume")
@app.post("/api/scan/{scan_id}/cancel")
def scan_cancel(scan_id: str): return _ctl(scan_id, "cancel")

@app.get("/api/scan/{scan_id}/results")   # optional filters: ?q=text&min_kb=10&max_kb=5000
def scan_results(scan_id: str, status: Optional[str] = None, q: Optional[str] = Query(None, max_length=100),
                 min_kb: Optional[int] = Query(None, ge=0), max_kb: Optional[int] = Query(None, ge=0)):
    return _scan(scan_id).results(status, q, min_kb, max_kb)

@app.get("/api/scan/{scan_id}/export.csv")   # all found PDFs as CSV (browser link works with ?key=API_KEY)
def scan_export(scan_id: str):
    return Response(_scan(scan_id).export_csv(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="pdfs-{scan_id}.csv"'})


# ---------------- preview (only PDFs discovered by a scan -> not an open proxy) ----------------
@app.get("/api/scan/{scan_id}/pdf/{pdf_id}")
async def scan_pdf(scan_id: str, pdf_id: str):
    scan = _scan(scan_id)
    rec = next((p for p in scan.pdfs.values() if p["id"] == pdf_id), None)
    if not rec: raise HTTPException(404, "PDF not found in this scan")
    cleanup(JOBS)
    cache = Path(settings.data_dir) / "preview"; cache.mkdir(parents=True, exist_ok=True)
    f = cache / f"{scan_id}_{pdf_id}.pdf"
    if not f.exists():
        tmp = f.with_suffix(".tmp")
        r = await app.state.fetcher.download(rec["url"], tmp, scan._guard, settings.max_pdf_mb * 1048576)
        if r.error or r.status != 200 or not _is_pdf(tmp):
            tmp.unlink(missing_ok=True); raise HTTPException(502, r.error or "source did not return a PDF")
        tmp.replace(f)
    return FileResponse(f, media_type="application/pdf", headers={"Content-Disposition": "inline"})


# ---------------- downloads ----------------
def _new_job(req: DlReq, want_zip: bool):
    scan = _scan(req.scan_id)
    ids = list(dict.fromkeys(req.pdf_ids))
    if len(ids) > settings.max_files_per_job: raise HTTPException(400, f"max {settings.max_files_per_job} PDFs per job")
    known = {p["id"] for p in scan.pdfs.values()}
    bad = [i for i in ids if i not in known]
    if bad: raise HTTPException(400, f"unknown pdf_ids: {bad[:3]}")
    cleanup(JOBS)
    for j in JOBS.values():  # a job stuck for too long must never block new ones
        if j.state in ("queued", "running") and time.time() - j.created > settings.job_stale_min * 60:
            if j.task: j.task.cancel()
            j.state, j.error = "failed", "timed out"
    if sum(j.state in ("queued", "running") for j in JOBS.values()) >= settings.max_concurrent_jobs:
        raise HTTPException(429, "too many download jobs running; try again shortly")
    job = DownloadJob(scan, ids, want_zip); JOBS[job.id] = job; job.start(app.state.fetcher)
    return {"job_id": job.id, "state": job.state}

@app.post("/api/download/selected")   # 1 PDF -> the PDF itself; 2+ PDFs -> one ZIP (browsers block multi-downloads)
def dl_selected(req: DlReq): return _new_job(req, False)

@app.post("/api/download/zip")
def dl_zip(req: DlReq): return _new_job(req, True)

@app.get("/api/download/{job_id}/status")
def dl_status(job_id: str): return _job(job_id).status()

@app.get("/api/download/{job_id}/file")
def dl_file(job_id: str):
    job = _job(job_id)
    if job.state != "done" or not job.path or not Path(job.path).exists():
        raise HTTPException(409, f"file not ready (state: {job.state})")
    return FileResponse(job.path, filename=job.filename, media_type="application/zip" if job.filename.endswith(".zip") else "application/pdf")


# ---------------- one-shot streaming ZIP (no job, no polling) ----------------
STREAMS = [0]

def _check_ids(scan, ids):
    ids = list(dict.fromkeys(i for i in ids if i))
    if not ids: raise HTTPException(400, "no PDFs selected")
    if len(ids) > settings.max_files_per_job: raise HTTPException(400, f"max {settings.max_files_per_job} PDFs per download")
    known = {p["id"]: p for p in scan.pdfs.values()}
    bad = [i for i in ids if i not in known]
    if bad: raise HTTPException(400, f"unknown pdf_ids: {bad[:3]}")
    return [known[i] for i in ids]

@app.post("/api/download/check")      # cheap pre-flight (also wakes a sleeping server) -> then the browser submits the form
def dl_check(req: DlReq):
    recs = _check_ids(_scan(req.scan_id), req.pdf_ids)
    if STREAMS[0] >= settings.max_concurrent_jobs: raise HTTPException(429, "another ZIP is being prepared; wait for it to finish")
    return {"ok": True, "count": len(recs)}

@app.post("/api/download/stream")     # form POST: key, scan_id, ids  -> the ZIP starts downloading immediately
async def dl_stream(request: Request):
    form = parse_qs((await request.body()).decode("utf-8", "replace"))
    one = lambda k: (form.get(k) or [""])[0]
    if settings.api_key and not hmac.compare_digest(one("key"), settings.api_key):
        raise HTTPException(401, "invalid or missing API key")
    scan = _scan(one("scan_id")); recs = _check_ids(scan, one("ids").split(","))
    if STREAMS[0] >= settings.max_concurrent_jobs: raise HTTPException(429, "another ZIP is being prepared; wait for it to finish")
    tmp = Path(settings.data_dir) / "stream" / uuid.uuid4().hex[:12]
    async def gen():
        STREAMS[0] += 1
        try:
            async for chunk in stream_zip(scan, recs, app.state.fetcher, tmp): yield chunk
        finally:
            STREAMS[0] -= 1
    name = f"pdf-automation-{scan.id}-{time.strftime('%Y%m%d-%H%M')}.zip"
    return StreamingResponse(gen(), media_type="application/zip", headers={"Content-Disposition": f'attachment; filename="{name}"'})
