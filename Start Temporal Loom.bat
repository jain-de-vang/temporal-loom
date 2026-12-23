@echo off
title Temporal Loom — Multi-WAN Manager
cd /d "%~dp0"
if exist "target\release\temporal-loom.exe" (
    "target\release\temporal-loom.exe" gui
) else if exist "temporal-loom.exe" (
    "temporal-loom.exe" gui
) else (
    echo Could not find temporal-loom.exe. Please extract the full release folder.
    pause
)
