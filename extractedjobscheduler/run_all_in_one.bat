@echo off
cd /d "%~dp0"
python scheduler_app.py init
python scheduler_app.py serve --workers 3 --port 8000
