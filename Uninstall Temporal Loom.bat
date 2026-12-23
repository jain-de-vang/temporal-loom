@echo off
set "TARGET=%LOCALAPPDATA%\Programs\TemporalLoom"
echo Removing Temporal Loom shortcuts and installed files...
del /f /q "%USERPROFILE%\Desktop\Temporal Loom.lnk" 2>nul
del /f /q "%APPDATA%\Microsoft\Windows\Start Menu\Programs\Temporal Loom.lnk" 2>nul
if exist "%TARGET%" (
  echo Closing Temporal Loom if running...
  taskkill /IM temporal-loom.exe /F >nul 2>&1
  rmdir /s /q "%TARGET%"
)
echo Temporal Loom has been uninstalled.
echo (Your settings in %%LOCALAPPDATA%%\TemporalLoom\settings.json were kept.)
pause
