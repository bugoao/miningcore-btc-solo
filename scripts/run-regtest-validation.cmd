@echo off
setlocal
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run-regtest-validation.ps1" %*
exit /b %errorlevel%
