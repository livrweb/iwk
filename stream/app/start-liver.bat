@echo off
if not exist stream_helper.exe call build.bat
stream_helper.exe --channel liver --streamer "Liver B" --title "IWK Dev Stream" --cat "Godot & Games" %*
