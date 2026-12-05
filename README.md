# PDF Automation Pro — API (FastAPI)

Backend for the PDF Automation Pro dashboard: polite website crawler, PDF detection, download jobs, ZIP + manifest, safe PDF preview.

## Deploy (Render / Railway / any Python host)
- Root directory: repo root · Python 3.11+
- Build: `pip install -r requirements.txt`
- Start: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`  (**one worker only** — state is in memory)
- Or use the included `Dockerfile` (it reads `$PORT`).
- Environment variables (set in the host dashboard, never commit `.env`):

| Variable | Value |
|---|---|
| `CORS_ORIGINS` | frontend **origin** only (no path, no trailing slash): `https://studybuddyzone.github.io` (add a custom domain too, comma separated) |
| `API_KEY` | long random secret (frontend sends it as `X-API-Key`) |
| `USER_AGENT` | `PDFAutomationPro/1.0 (+https://your-site/contact)` |
| `ALLOW_PRIVATE_HOSTS` | `false` |
| optional | `MAX_DEPTH, MAX_PAGES, MIN_DELAY_MS, MAX_PDF_MB, MAX_ZIP_MB, MAX_FILES_PER_JOB, MAX_CONCURRENT_SCANS, MAX_CONCURRENT_JOBS, JOB_TTL_MIN` (defaults in `.env.example`) |

Check: open `https://<your-backend>/api/health` -> `{"ok":true,"stage":2,"auth_required":true}`

## Google mode
`POST /scan/start` with `"source":"google"` searches `site:<host> filetype:pdf` through Serper.dev (Google's own search API is closed to new users) instead of crawling. Key comes from `google_api_key` in the request or the `SERPER_API_KEY` env var. Same results/download/ZIP/preview endpoints.

## Run locally
```
python -m venv venv && venv\Scripts\activate        # Linux/Mac: source venv/bin/activate
pip install -r requirements.txt
copy .env.example .env                              # then edit; load it with --env-file
uvicorn app.main:app --host 127.0.0.1 --port 8000 --env-file .env
python -m unittest -v                               # 12 tests
```

## API (all under /api; everything except /health needs `X-API-Key` when API_KEY is set)
POST /scan/start · GET /scan/{id}/status[?since=N] · POST /scan/{id}/pause|resume|cancel · GET /scan/{id}/results[?status=] · GET /scan/{id}/pdf/{pdf_id} ·
POST /download/selected · POST /download/zip · GET /download/{job}/status · GET /download/{job}/file · GET /health

## Rules enforced server-side
robots.txt (+Crawl-delay) · same-site only · rate limit · never bypasses login/CAPTCHA/paywall · SSRF guard · size caps · real-PDF validation · SHA-256 de-duplication · temp files auto-deleted.
Scan only sites you own or have permission to scan. Limits: JavaScript-rendered pages are not executed; scanned-PDF detection is a text-layer heuristic; scans/jobs reset on restart.
