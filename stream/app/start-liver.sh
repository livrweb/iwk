#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
[ -x ./stream_helper ] || make
exec ./stream_helper --channel liver --streamer "Liver B" --title "IWK Dev Stream" --cat "Godot & Games" "$@"
