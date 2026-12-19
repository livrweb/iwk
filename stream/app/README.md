# Idiots With Knifes — Custom C Stream Helper (Liver B & Mr. Pringle)

Cross-platform C11 streaming helper for **idiotswithknifes.com/stream/** (and **liversprojects.uk/stream/**).

Both **Liver B** (`--channel liver`) and **Mr. Pringle** (`--channel mrp`) can stream at the same time — viewers on `idiotswithknifes.com/stream/` can switch between you or click **Watch Both (Co-Stream)**!

## Prerequisites
1. **C compiler**: `gcc` (Linux / MinGW-w64 on Windows) or MSVC `cl.exe`
2. **FFmpeg** in PATH (`winget install Gyan.FFmpeg` on Windows, `sudo apt install ffmpeg` on Linux)
3. **curl** (pre-installed on Windows 10/11 and Linux)
4. *(Optional)* `cloudflared` only if you pass `--tunnel` (by default it pushes directly to `https://liversprojects.uk/live/`!)

## Quick Start

### Windows
- **Liver B**: double-click or run `start-liver.bat`
- **Mr. Pringle**: double-click or run `start-mrp.bat`

### Linux / macOS
```bash
chmod +x start-liver.sh start-mrp.sh

# Liver B
./start-liver.sh

# Mr. Pringle
./start-mrp.sh
```

## Streaming with OBS
In OBS: **Settings -> Output -> Recording -> Type: Custom Output (FFmpeg) -> Output to URL**: `udp://127.0.0.1:10000` (format `mpegts`), then pass `--mode obs`:
```bash
# Liver B
./start-liver.sh --mode obs --title "Slime Knight 2.0"

# Mr. Pringle
./start-mrp.sh --mode obs --title "Drawing trees"
```

## Live Terminal Commands
- `<any text>` — chat directly to your channel as `[LIVE]` streamer
- `/title <new title>` — update your stream title on the website
- `/cat <category>` — update your category/game
- `/clip [title]` — save the last ~24s as an `.mp4` clip and publish it straight to **liversprojects.uk/videos/#clips**
- `/clear` — clear your channel's chat
- `/status` — show live URL, uptime, viewer count, and HLS segments
- `/stop` or `Ctrl+C` — cleanly go offline and stop FFmpeg + tunnel
