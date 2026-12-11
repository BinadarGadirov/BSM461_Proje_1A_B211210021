@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo BSM 461 - Grup B211210021 - butun olcum ve deneyler basliyor (75-100 dk).
echo Bilgisayarin uyku moduna girmemesine dikkat edin. Pencereyi kapatmayin.
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0deneyler\calistir_hepsi.ps1" %*
echo.
echo Bitti. Kanitlar: %~dp0kanit
pause
