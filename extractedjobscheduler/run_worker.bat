@echo off
cd /d "%~dp0"
python scheduler_app.py worker --concurrency 3
