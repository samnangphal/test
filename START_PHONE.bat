@echo off
cd /d "%~dp0"
set MYDESK_HOST=0.0.0.0
title My Desk 1
py -3.12 server.py
pause
