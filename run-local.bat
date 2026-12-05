@echo off
cd /d %~dp0
where python >nul 2>nul
if errorlevel 1 (
  echo Python install nahi hai. https://www.python.org/downloads/ se install karo ^(Add Python to PATH tick karna^), phir ye file dobara chalao.
  pause
  exit /b
)
if not exist venv python -m venv venv
call venv\Scripts\activate
pip install -q -r requirements.txt
set CORS_ORIGINS=https://studybuddyzone.github.io,http://localhost:5500,http://127.0.0.1:5500
set DATA_DIR=./data
set MIN_DELAY_MS=300
set MAX_DEPTH=10
set MAX_PAGES=3000
set MAX_PDFS=10000
set MAX_FILES_PER_JOB=5000
set MAX_ZIP_MB=4000
echo.
echo ===== Backend chal raha hai: http://127.0.0.1:8000  (band karne ke liye ye window band karo) =====
uvicorn app.main:app --host 127.0.0.1 --port 8000
pause
