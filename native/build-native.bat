@echo off
setlocal DisableDelayedExpansion
where cl.exe >nul 2>nul && goto build
set "VSWHERE=%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe"
if not exist "%VSWHERE%" goto missing
for /f "usebackq delims=" %%i in (`"%VSWHERE%" -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath`) do set "VSROOT=%%i"
if not defined VSROOT goto missing
call "%VSROOT%\VC\Auxiliary\Build\vcvars64.bat" || exit /b 1

:build
python "%~dp0build.py" %*
exit /b %errorlevel%

:missing
echo Install Visual Studio C++ x64 tools and the Windows SDK or use an x64 Native Tools prompt. 1>&2
exit /b 1
