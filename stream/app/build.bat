@echo off
setlocal

echo Building stream_helper.exe...

where gcc >nul 2>nul
if %errorlevel%==0 (
  gcc -O2 -Wall -std=c11 -o stream_helper.exe stream_helper.c -lws2_32 -luser32
  if %errorlevel%==0 (
    echo [OK] Built stream_helper.exe with MinGW gcc.
    exit /b 0
  )
)

where cl >nul 2>nul
if %errorlevel%==0 (
  cl /nologo /O2 /W3 /Fe:stream_helper.exe stream_helper.c ws2_32.lib user32.lib
  if %errorlevel%==0 (
    echo [OK] Built stream_helper.exe with MSVC cl.
    exit /b 0
  )
)

echo [ERROR] Neither gcc (MinGW) nor cl (MSVC) was found in PATH.
echo Install MinGW-w64 (e.g. winget install BrechtSanders.WinLibs.POSIX.UCRT) or Visual Studio Build Tools.
exit /b 1
