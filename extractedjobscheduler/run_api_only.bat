@echo off
cd /d "%~dp0"
python scheduler_app.py init
python scheduler_app.py api --port 8000
