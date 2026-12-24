@echo off
title Temporal Loom — Multi-WAN Manager
cd /d "%~dp0"
if exist "target\release\temporal-loom.exe" (
    start "" "target\release\temporal-loom.exe" tray
) else if exist "temporal-loom.exe" (
    start "" "temporal-loom.exe" tray
) else (
    echo Could not find temporal-loom.exe. Please extract the full release folder.
    pause
)
