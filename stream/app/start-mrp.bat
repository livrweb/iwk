@echo off
if not exist stream_helper.exe call build.bat
stream_helper.exe --channel mrp --streamer "Mr. Pringle" --title "Drawing trees" --cat "Art" --port 8766 %*
