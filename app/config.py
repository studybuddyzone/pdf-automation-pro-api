import os

def _i(k, d): return int(os.getenv(k, d))
def _b(k, d): return os.getenv(k, str(d)).strip().lower() in ("1", "true", "yes")

class Settings:
    cors_origins = [o.strip() for o in os.getenv("CORS_ORIGINS", "https://studybuddyzone.github.io,http://localhost:5500,http://127.0.0.1:5500").split(",") if o.strip()]
    user_agent = os.getenv("USER_AGENT", "PDFAutomationPro/1.0")
    max_depth = _i("MAX_DEPTH", 5)
    max_pages = _i("MAX_PAGES", 500)
    min_delay_ms = _i("MIN_DELAY_MS", 500)
    max_pdfs = _i("MAX_PDFS", 2000)
    max_concurrent = _i("MAX_CONCURRENT_SCANS", 3)
    timeout = _i("REQUEST_TIMEOUT", 15)
    max_html_bytes = _i("MAX_HTML_BYTES", 2_000_000)
    allow_private = _b("ALLOW_PRIVATE_HOSTS", False)
    api_key = os.getenv("API_KEY", "")                      # empty = auth disabled (local dev only)
    data_dir = os.getenv("DATA_DIR", "./data")
    max_pdf_mb = _i("MAX_PDF_MB", 100)
    max_zip_mb = _i("MAX_ZIP_MB", 500)
    max_files_per_job = _i("MAX_FILES_PER_JOB", 1000)
    max_concurrent_jobs = _i("MAX_CONCURRENT_JOBS", 4)
    job_ttl_min = _i("JOB_TTL_MIN", 60)
    download_concurrency = _i("DOWNLOAD_CONCURRENCY", 4)   # PDFs downloaded in parallel per job
    google_max_results = _i("GOOGLE_MAX_RESULTS", 500)      # cap on Google results per scan
    job_stale_min = _i("JOB_STALE_MIN", 30)                 # running jobs older than this are cancelled
    serper_api_key = os.getenv("SERPER_API_KEY", "")        # optional server-side key for Google mode
    google_respect_robots = _b("GOOGLE_RESPECT_ROBOTS", False)
    # Hosts you own / have written permission to scan. robots.txt is not applied to these (and subdomains).
    trusted_hosts = [h.strip().lower().removeprefix("www.") for h in os.getenv("TRUSTED_HOSTS", "").split(",") if h.strip()]

settings = Settings()
