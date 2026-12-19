@echo off
if not exist stream_helper.exe call build.bat
stream_helper.exe --channel liver --streamer "Liver B" --mode obs --title "Liver B Live (OBS)" --cat "Dev & Games" %*
