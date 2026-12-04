@echo off
title Real-Time Trending Topic Detector

echo ==========================================
echo   REAL-TIME TRENDING TOPIC DETECTOR
echo ==========================================

echo.
echo [1/5] Starting Kafka...
cd /d "%~dp0kafka"
docker compose up -d

timeout /t 10 /nobreak >nul

echo.
echo [2/5] Starting Consumer...
start "Consumer" cmd /k "cd /d %~dp0backend && venv\Scripts\activate && python consumer.py"

timeout /t 3 /nobreak >nul

echo.
echo [3/5] Starting Producer...
start "Producer" cmd /k "cd /d %~dp0backend && venv\Scripts\activate && python producer.py"

timeout /t 3 /nobreak >nul

echo.
echo [4/5] Starting FastAPI...
start "FastAPI" cmd /k "cd /d %~dp0backend && venv\Scripts\activate && uvicorn main:app --reload --port 8000"

timeout /t 5 /nobreak >nul

echo.
echo [5/5] Starting React Dashboard...
start "Frontend" cmd /k "cd /d %~dp0frontend && npm run dev"

timeout /t 8 /nobreak >nul

echo.
echo ==========================================
echo   PROJECT STARTED
echo ==========================================
echo.
echo Dashboard: http://localhost:5173
echo API Docs : http://localhost:8000/docs
echo.

start http://localhost:5173

pause