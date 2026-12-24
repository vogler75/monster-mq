@echo off
setlocal DisableDelayedExpansion
pushd "%~dp0..\broker" || exit /b 1
"%~dp0dist\monstermq.exe" %*
set "RESULT=%errorlevel%"
popd
exit /b %RESULT%
