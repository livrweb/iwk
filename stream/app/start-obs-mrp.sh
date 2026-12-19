#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
[ -x ./stream_helper ] || make
exec ./stream_helper --channel mrp --streamer "Mr. Pringle" --mode obs --title "Drawing trees (OBS)" --cat "Art" --port 8766 "$@"
