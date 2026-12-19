/*
 * stream_helper.c — Self-hosted HLS Streaming Helper & Terminal Chat Client
 * for Liver B (liversprojects.uk/stream) and Idiots With Knifes (idiotswithknifes.com/stream)
 *
 * Cross-platform C11 (Windows MinGW/MSVC + Linux/macOS) with ZERO external C libraries.
 *
 * Features:
 *   - Built-in multi-threaded HTTP/1.1 server for HLS (.m3u8/.ts) and recorded clips (.mp4)
 *     with CORS headers and HTTP Range support.
 *   - FFmpeg launcher supporting desktop capture (screen), OBS ingest (obs), local video
 *     loop (file), test pattern (test), or external HLS directory (external).
 *   - Automatic Cloudflare Quick Tunnel (cloudflared) launcher & public URL detection
 *     (or manual --public-url / --no-tunnel).
 *   - Firebase Realtime Database sync (live status, title, category, heartbeat, clips).
 *   - Real-time terminal chat viewer + interactive slash commands (/title, /cat, /clip,
 *     /clear, /status, /stop).
 *
 * Build:
 *   Linux/macOS:  gcc -O2 -Wall -pthread -o stream_helper stream_helper.c
 *   Windows MinGW: gcc -O2 -Wall -o stream_helper.exe stream_helper.c -lws2_32
 *   Windows MSVC:  cl /O2 /Fe:stream_helper.exe stream_helper.c ws2_32.lib
 */

#if !defined(_WIN32)
#define _POSIX_C_SOURCE 200809L
#endif

#include <ctype.h>
#include <errno.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#ifdef _WIN32
  #define WIN32_LEAN_AND_MEAN
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #include <windows.h>
  #include <direct.h>
  #include <process.h>
  #include <io.h>
  #ifdef _MSC_VER
    #pragma comment(lib, "ws2_32.lib")
    #pragma comment(lib, "user32.lib")
  #endif
  typedef SOCKET sock_t;
  #define INVALID_SOCK INVALID_SOCKET
  #define close_sock closesocket
  #define popen_cmd _popen
  #define pclose_cmd _pclose
  #define mkdir_p(p) _mkdir(p)
  #define sleep_ms(ms) Sleep(ms)
  typedef HANDLE thread_t;
  typedef CRITICAL_SECTION mutex_t;
  #define mutex_init(m) InitializeCriticalSection(m)
  #define mutex_lock(m) EnterCriticalSection(m)
  #define mutex_unlock(m) LeaveCriticalSection(m)
  #define mutex_destroy(m) DeleteCriticalSection(m)
#else
  #include <arpa/inet.h>
  #include <dirent.h>
  #include <netinet/in.h>
  #include <pthread.h>
  #include <sys/socket.h>
  #include <sys/time.h>
  #include <sys/types.h>
  #include <sys/wait.h>
  #include <unistd.h>
  typedef int sock_t;
  #define INVALID_SOCK (-1)
  #define close_sock close
  #define popen_cmd popen
  #define pclose_cmd pclose
  #define mkdir_p(p) mkdir(p, 0755)
  static void sleep_ms(unsigned int ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
  }
  typedef pthread_t thread_t;
  typedef pthread_mutex_t mutex_t;
  #define mutex_init(m) pthread_mutex_init(m, NULL)
  #define mutex_lock(m) pthread_mutex_lock(m)
  #define mutex_unlock(m) pthread_mutex_unlock(m)
  #define mutex_destroy(m) pthread_mutex_destroy(m)
#endif

#define DEFAULT_FIREBASE_URL "https://randomass-d006a-default-rtdb.firebaseio.com"
#define DEFAULT_SERVER_URL   "https://liversprojects.uk"
#define DEFAULT_STREAM_KEY   "iwk-live-2026"
#define DEFAULT_PORT 8765
#define DEFAULT_FPS 30
#define DEFAULT_BITRATE "2500k"
#define MAX_SEEN_CHAT 256

/* ─────────────────────────── Config & Global State ─────────────────────────── */

typedef struct {
  char channel[32];        /* "liver" or "mrp" */
  char streamer[64];       /* "Liver B" or "Mr. Pringle" */
  char title[256];
  char category[128];
  char mode[32];           /* screen | obs | file | test | external */
  char input[512];         /* file path, OBS udp/rtmp url, or display */
  char audio_dev[256];     /* optional audio capture device */
  char work_dir[512];      /* base dir containing hls/ and clips/ */
  char firebase_url[256];
  char server_url[256];    /* direct ingest server (default: https://liversprojects.uk) */
  char stream_key[128];    /* X-Stream-Key for /live-ingest/ */
  char public_url[512];    /* set by --public-url, server, or cloudflared */
  char bitrate[32];
  int  port;
  int  fps;
  int  screen_index;       /* -1 = auto/prompt if >1, 0 = all, 1..N = specific monitor */
  bool cap_region;
  int  cap_x, cap_y, cap_w, cap_h;
  bool use_server;
  bool use_tunnel;
  bool enable_firebase;
  bool enable_chat;
} Config;

static Config g_cfg;
static volatile sig_atomic_t g_running = 1;
static mutex_t g_lock;
static sock_t g_server_sock = INVALID_SOCK;
static int64_t g_started_at_ms = 0;
static int g_viewer_count = 0;
static int g_clip_count = 0;
static int g_uploaded_segs = 0;

/* Child process handles */
#ifdef _WIN32
static PROCESS_INFORMATION g_ffmpeg_proc;
static bool g_ffmpeg_running = false;
static PROCESS_INFORMATION g_tunnel_proc;
static bool g_tunnel_running = false;
static HANDLE g_tunnel_read_pipe = NULL;
#else
static pid_t g_ffmpeg_pid = -1;
static pid_t g_tunnel_pid = -1;
static int g_tunnel_read_fd = -1;
#endif

/* Seen chat IDs ring buffer */
static char g_seen_chat[MAX_SEEN_CHAT][64];
static int g_seen_count = 0;
static int g_seen_head = 0;

/* ─────────────────────────── Utilities ─────────────────────────── */

static int64_t now_ms(void) {
#ifdef _WIN32
  FILETIME ft;
  GetSystemTimeAsFileTime(&ft);
  uint64_t t = ((uint64_t)ft.dwHighDateTime << 32) | ft.dwLowDateTime;
  return (int64_t)((t - 116444736000000000ULL) / 10000ULL);
#else
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
#endif
}

static void log_line(const char *tag, const char *fmt, ...) {
  time_t t = time(NULL);
  struct tm tm_buf;
#ifdef _WIN32
  localtime_s(&tm_buf, &t);
#else
  localtime_r(&t, &tm_buf);
#endif
  char tstr[16];
  strftime(tstr, sizeof(tstr), "%H:%M:%S", &tm_buf);

  mutex_lock(&g_lock);
  fprintf(stdout, "\r[%s] [%s] ", tstr, tag);
  va_list ap;
  va_start(ap, fmt);
  vfprintf(stdout, fmt, ap);
  va_end(ap);
  fprintf(stdout, "\n");
  fflush(stdout);
  mutex_unlock(&g_lock);
}

static void ensure_dir(const char *path) {
  mkdir_p(path);
}

static void json_escape(const char *in, char *out, size_t out_sz) {
  size_t j = 0;
  for (size_t i = 0; in && in[i] && j + 6 < out_sz; i++) {
    unsigned char c = (unsigned char)in[i];
    if (c == '"' || c == '\\') {
      out[j++] = '\\';
      out[j++] = (char)c;
    } else if (c == '\n') {
      out[j++] = '\\'; out[j++] = 'n';
    } else if (c == '\r') {
      out[j++] = '\\'; out[j++] = 'r';
    } else if (c == '\t') {
      out[j++] = '\\'; out[j++] = 't';
    } else if (c < 0x20) {
      /* skip control chars */
    } else {
      out[j++] = (char)c;
    }
  }
  out[j] = '\0';
}

/* Safe shell-argument escaping for URL/temp paths (no single quotes on POSIX, no double quotes on Win) */
static bool is_safe_path_token(const char *s) {
  if (!s || !*s) return false;
  for (const char *p = s; *p; p++) {
    unsigned char c = (unsigned char)*p;
    if (c < 0x20 || c == '"' || c == '\'' || c == '`' || c == '$' || c == ';' || c == '|' || c == '&')
      return false;
  }
  return true;
}

static void trim_newline(char *s) {
  size_t n = strlen(s);
  while (n > 0 && (s[n - 1] == '\n' || s[n - 1] == '\r')) s[--n] = '\0';
}

/* ─────────────────────────── Hidden Subprocess Helper (No cmd.exe on Windows) ─────────────────────────── */

static int run_hidden_cmd(const char *cmd, char *out_buf, size_t out_sz) {
  if (out_buf && out_sz > 0) out_buf[0] = '\0';
#ifdef _WIN32
  SECURITY_ATTRIBUTES sa = { sizeof(sa), NULL, TRUE };
  HANDLE rd = NULL, wr = NULL;
  HANDLE nul = CreateFileA("NUL", GENERIC_WRITE, FILE_SHARE_WRITE | FILE_SHARE_READ,
                           &sa, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
  if (out_buf && out_sz > 1) {
    if (!CreatePipe(&rd, &wr, &sa, 0)) {
      if (nul != INVALID_HANDLE_VALUE) CloseHandle(nul);
      return -1;
    }
    SetHandleInformation(rd, HANDLE_FLAG_INHERIT, 0);
  }

  STARTUPINFOA si;
  memset(&si, 0, sizeof(si));
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESTDHANDLES | STARTF_USESHOWWINDOW;
  si.wShowWindow = SW_HIDE;
  si.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
  si.hStdOutput = wr ? wr : (nul != INVALID_HANDLE_VALUE ? nul : NULL);
  si.hStdError  = (nul != INVALID_HANDLE_VALUE ? nul : NULL);

  char *mutable_cmd = _strdup(cmd);
  if (!mutable_cmd) {
    if (rd) CloseHandle(rd);
    if (wr) CloseHandle(wr);
    if (nul != INVALID_HANDLE_VALUE) CloseHandle(nul);
    return -1;
  }

  PROCESS_INFORMATION pi;
  memset(&pi, 0, sizeof(pi));
  BOOL ok = CreateProcessA(NULL, mutable_cmd, NULL, NULL, TRUE,
                           CREATE_NO_WINDOW, NULL, NULL, &si, &pi);
  free(mutable_cmd);
  if (wr) CloseHandle(wr);
  if (nul != INVALID_HANDLE_VALUE) CloseHandle(nul);
  if (!ok) {
    if (rd) CloseHandle(rd);
    return -1;
  }

  if (rd && out_buf && out_sz > 1) {
    size_t total = 0;
    DWORD got = 0;
    while (total + 1 < out_sz &&
           ReadFile(rd, out_buf + total, (DWORD)(out_sz - 1 - total), &got, NULL) && got > 0) {
      total += got;
    }
    out_buf[total] = '\0';
    CloseHandle(rd);
  }

  WaitForSingleObject(pi.hProcess, 15000);
  DWORD code = 1;
  GetExitCodeProcess(pi.hProcess, &code);
  CloseHandle(pi.hProcess);
  CloseHandle(pi.hThread);
  return (int)code;
#else
  char full[2200];
  snprintf(full, sizeof(full), "%s 2>/dev/null", cmd);
  FILE *fp = popen_cmd(full, "r");
  if (!fp) return -1;
  if (out_buf && out_sz > 1) {
    size_t total = 0, n;
    while ((n = fread(out_buf + total, 1, out_sz - 1 - total, fp)) > 0) {
      total += n;
      if (total >= out_sz - 1) break;
    }
    out_buf[total] = '\0';
  } else {
    char drain[256];
    while (fread(drain, 1, sizeof(drain), fp) > 0) {}
  }
  return pclose_cmd(fp);
#endif
}

/* ─────────────────────────── Firebase RTDB via curl CLI ─────────────────────────── */

static bool firebase_request(const char *method, const char *path, const char *json_body,
                             char *resp_buf, size_t resp_sz) {
  if (!g_cfg.enable_firebase) return false;
  if (resp_buf && resp_sz > 0) resp_buf[0] = '\0';

  char tmp_file[600] = "";
  if (json_body) {
    snprintf(tmp_file, sizeof(tmp_file), "%s/fb_payload_%lld.json",
             g_cfg.work_dir, (long long)now_ms());
    FILE *f = fopen(tmp_file, "wb");
    if (!f) return false;
    fwrite(json_body, 1, strlen(json_body), f);
    fclose(f);
  }

  char cmd[2048];
  if (json_body) {
    snprintf(cmd, sizeof(cmd),
             "curl -sS --max-time 8 -X %s -H \"Content-Type: application/json\" --data-binary \"@%s\" \"%s/%s\"",
             method, tmp_file, g_cfg.firebase_url, path);
  } else {
    snprintf(cmd, sizeof(cmd),
             "curl -sS --max-time 8 -X %s \"%s/%s\"",
             method, g_cfg.firebase_url, path);
  }

  int rc = run_hidden_cmd(cmd, resp_buf, resp_sz);
  if (tmp_file[0]) remove(tmp_file);
  return rc == 0;
}

static void firebase_publish_state(bool live) {
  if (!g_cfg.enable_firebase) return;

  char e_chan[64], e_streamer[128], e_title[512], e_cat[256], e_base[1024], e_hls[1024];
  char hls_url[600] = "";

  mutex_lock(&g_lock);
  if (g_cfg.use_server) {
    snprintf(hls_url, sizeof(hls_url), "%s/live/%s/stream.m3u8", g_cfg.server_url, g_cfg.channel);
  } else if (g_cfg.public_url[0]) {
    snprintf(hls_url, sizeof(hls_url), "%s/hls/stream.m3u8", g_cfg.public_url);
  }
  json_escape(g_cfg.channel, e_chan, sizeof(e_chan));
  json_escape(g_cfg.streamer, e_streamer, sizeof(e_streamer));
  json_escape(g_cfg.title, e_title, sizeof(e_title));
  json_escape(g_cfg.category, e_cat, sizeof(e_cat));
  json_escape(g_cfg.public_url, e_base, sizeof(e_base));
  json_escape(hls_url, e_hls, sizeof(e_hls));
  mutex_unlock(&g_lock);

  char body[4096];
  snprintf(body, sizeof(body),
           "{\"channel\":\"%s\",\"streamer\":\"%s\",\"live\":%s,"
           "\"title\":\"%s\",\"category\":\"%s\",\"baseUrl\":\"%s\","
           "\"hlsUrl\":\"%s\",\"startedAt\":%lld,\"heartbeat\":%lld}",
           e_chan, e_streamer, live ? "true" : "false",
           e_title, e_cat, e_base, e_hls,
           (long long)g_started_at_ms, (long long)now_ms());

  char path[128];
  snprintf(path, sizeof(path), "streams/channels/%s.json", g_cfg.channel);
  firebase_request("PUT", path, body, NULL, 0);
}

static void firebase_send_chat(const char *msg) {
  if (!g_cfg.enable_firebase || !msg || !*msg) return;
  char e_user[128], e_text[1024];
  json_escape(g_cfg.streamer, e_user, sizeof(e_user));
  json_escape(msg, e_text, sizeof(e_text));

  char body[1536];
  snprintf(body, sizeof(body),
           "{\"user\":\"%s\",\"text\":\"%s\",\"ts\":%lld,\"role\":\"streamer\"}",
           e_user, e_text, (long long)now_ms());

  char path[128];
  snprintf(path, sizeof(path), "streams/chat/%s.json", g_cfg.channel);
  firebase_request("POST", path, body, NULL, 0);
}

static void firebase_register_clip(const char *clip_id, const char *title, const char *filename, int duration_s) {
  if (!g_cfg.enable_firebase) return;
  char clip_url[700];
  mutex_lock(&g_lock);
  if (g_cfg.use_server) {
    snprintf(clip_url, sizeof(clip_url), "%s/live/clips/%s", g_cfg.server_url, filename);
  } else {
    snprintf(clip_url, sizeof(clip_url), "%s/clips/%s", g_cfg.public_url, filename);
  }
  mutex_unlock(&g_lock);

  char e_id[128], e_title[512], e_chan[64], e_streamer[128], e_url[1024];
  json_escape(clip_id, e_id, sizeof(e_id));
  json_escape(title, e_title, sizeof(e_title));
  json_escape(g_cfg.channel, e_chan, sizeof(e_chan));
  json_escape(g_cfg.streamer, e_streamer, sizeof(e_streamer));
  json_escape(clip_url, e_url, sizeof(e_url));

  char body[2560];
  snprintf(body, sizeof(body),
           "{\"id\":\"%s\",\"title\":\"%s\",\"channel\":\"%s\",\"streamer\":\"%s\","
           "\"url\":\"%s\",\"createdAt\":%lld,\"duration\":%d}",
           e_id, e_title, e_chan, e_streamer, e_url, (long long)now_ms(), duration_s);

  char path[160];
  snprintf(path, sizeof(path), "streams/clips/%s.json", clip_id);
  if (firebase_request("PUT", path, body, NULL, 0)) {
    log_line("CLIP", "Published clip to liversprojects.uk/videos -> %s", title);
  } else {
    log_line("CLIP", "Saved locally, but Firebase publish failed.");
  }
}

/* ─────────────────────────── Minimal JSON helpers for chat/viewers ─────────────────────────── */

static bool chat_was_seen(const char *id) {
  for (int i = 0; i < g_seen_count; i++) {
    if (strcmp(g_seen_chat[i], id) == 0) return true;
  }
  return false;
}

static void chat_mark_seen(const char *id) {
  snprintf(g_seen_chat[g_seen_head], sizeof(g_seen_chat[0]), "%s", id);
  g_seen_head = (g_seen_head + 1) % MAX_SEEN_CHAT;
  if (g_seen_count < MAX_SEEN_CHAT) g_seen_count++;
}

static bool extract_json_string(const char *obj, const char *key, char *out, size_t out_sz) {
  char needle[64];
  snprintf(needle, sizeof(needle), "\"%s\":\"", key);
  const char *p = strstr(obj, needle);
  if (!p) return false;
  p += strlen(needle);
  size_t j = 0;
  while (*p && *p != '"' && j + 1 < out_sz) {
    if (*p == '\\' && p[1]) {
      p++;
      if (*p == 'n') out[j++] = ' ';
      else out[j++] = *p;
      p++;
    } else {
      out[j++] = *p++;
    }
  }
  out[j] = '\0';
  return true;
}

static void poll_firebase_chat(bool initial_load) {
  char path[256];
  snprintf(path, sizeof(path), "streams/chat/%s.json?orderBy=%%22%%24key%%22&limitToLast=20", g_cfg.channel);
  char buf[16384];
  if (!firebase_request("GET", path, NULL, buf, sizeof(buf))) return;
  if (buf[0] != '{') return;

  /* Parse flat map of pushId -> { ... } */
  const char *p = buf + 1;
  while (*p) {
    while (*p && (*p == ' ' || *p == ',' || *p == '\n' || *p == '\r')) p++;
    if (*p != '"') break;
    p++;
    char id[64];
    size_t k = 0;
    while (*p && *p != '"' && k + 1 < sizeof(id)) id[k++] = *p++;
    id[k] = '\0';
    if (*p == '"') p++;
    while (*p && *p != '{') p++;
    if (*p != '{') break;
    const char *obj_start = p;
    int depth = 0;
    bool in_str = false;
    while (*p) {
      if (*p == '"' && (p == obj_start || p[-1] != '\\')) in_str = !in_str;
      if (!in_str) {
        if (*p == '{') depth++;
        else if (*p == '}') {
          depth--;
          if (depth == 0) { p++; break; }
        }
      }
      p++;
    }
    size_t obj_len = (size_t)(p - obj_start);
    if (obj_len >= 2048) obj_len = 2047;
    char obj[2048];
    memcpy(obj, obj_start, obj_len);
    obj[obj_len] = '\0';

    if (!chat_was_seen(id)) {
      chat_mark_seen(id);
      if (!initial_load) {
        char user[64] = "anon", text[512] = "", role[32] = "viewer";
        extract_json_string(obj, "user", user, sizeof(user));
        extract_json_string(obj, "text", text, sizeof(text));
        extract_json_string(obj, "role", role, sizeof(role));
        if (text[0]) {
          if (strcmp(role, "streamer") == 0) {
            log_line("CHAT*", "%s: %s", user, text);
          } else {
            log_line("CHAT", "%s: %s", user, text);
          }
        }
      }
    }
  }
}

static void poll_viewer_count(void) {
  char path[128];
  snprintf(path, sizeof(path), "streams/viewers/%s.json", g_cfg.channel);
  char buf[8192];
  if (!firebase_request("GET", path, NULL, buf, sizeof(buf))) return;
  if (buf[0] != '{') {
    g_viewer_count = 0;
    return;
  }
  int64_t cutoff = now_ms() - 45000;
  int count = 0;
  const char *p = buf;
  while ((p = strstr(p, "\"t\":")) != NULL) {
    p += 4;
    int64_t ts = strtoll(p, NULL, 10);
    if (ts >= cutoff) count++;
  }
  g_viewer_count = count;
}

/* ─────────────────────────── Built-in HTTP/1.1 Server ─────────────────────────── */

static const char *mime_type_for(const char *path) {
  const char *ext = strrchr(path, '.');
  if (!ext) return "application/octet-stream";
  if (strcmp(ext, ".m3u8") == 0) return "application/vnd.apple.mpegurl";
  if (strcmp(ext, ".ts") == 0)   return "video/mp2t";
  if (strcmp(ext, ".m4s") == 0)  return "video/iso.segment";
  if (strcmp(ext, ".mp4") == 0)  return "video/mp4";
  if (strcmp(ext, ".json") == 0) return "application/json";
  if (strcmp(ext, ".txt") == 0)  return "text/plain; charset=utf-8";
  return "application/octet-stream";
}

static void send_all(sock_t s, const char *buf, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    int n = (int)send(s, buf + sent, (int)(len - sent), 0);
    if (n <= 0) break;
    sent += (size_t)n;
  }
}

static int count_hls_segments(void) {
  char hls_dir[600];
  snprintf(hls_dir, sizeof(hls_dir), "%s/hls", g_cfg.work_dir);
  int cnt = 0;
#ifdef _WIN32
  char pat[620];
  snprintf(pat, sizeof(pat), "%s\\*.ts", hls_dir);
  WIN32_FIND_DATAA fd;
  HANDLE h = FindFirstFileA(pat, &fd);
  if (h != INVALID_HANDLE_VALUE) {
    do { cnt++; } while (FindNextFileA(h, &fd));
    FindClose(h);
  }
#else
  DIR *d = opendir(hls_dir);
  if (d) {
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
      const char *ext = strrchr(e->d_name, '.');
      if (ext && strcmp(ext, ".ts") == 0) cnt++;
    }
    closedir(d);
  }
#endif
  return cnt;
}

static void graceful_close_sock(sock_t s) {
#ifdef _WIN32
  shutdown(s, SD_SEND);
  DWORD tv = 200;
  setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof(tv));
#else
  shutdown(s, SHUT_WR);
  struct timeval tv;
  tv.tv_sec = 0;
  tv.tv_usec = 200000;
  setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
#endif
  char drain[512];
  while (recv(s, drain, sizeof(drain), 0) > 0) {}
  close_sock(s);
}

static void handle_http_client(sock_t client) {
#ifdef _WIN32
  DWORD rtv = 3000;
  setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, (const char *)&rtv, sizeof(rtv));
#else
  struct timeval rtv;
  rtv.tv_sec = 3;
  rtv.tv_usec = 0;
  setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &rtv, sizeof(rtv));
#endif

  char req[8192];
  size_t total = 0;
  while (total + 1 < sizeof(req)) {
    int n = (int)recv(client, req + total, (int)(sizeof(req) - 1 - total), 0);
    if (n <= 0) break;
    total += (size_t)n;
    req[total] = '\0';
    if (strstr(req, "\r\n\r\n") != NULL) break;
  }
  if (total == 0) { close_sock(client); return; }

  char method[16] = "", raw_path[512] = "";
  if (sscanf(req, "%15s %511s", method, raw_path) != 2) {
    graceful_close_sock(client);
    return;
  }

  /* Strip query string */
  char *q = strchr(raw_path, '?');
  if (q) *q = '\0';

  const char *cors =
    "Access-Control-Allow-Origin: *\r\n"
    "Access-Control-Allow-Methods: GET, HEAD, OPTIONS\r\n"
    "Access-Control-Allow-Headers: Range, Content-Type\r\n"
    "Access-Control-Expose-Headers: Content-Length, Content-Range, Accept-Ranges\r\n";

  if (strcmp(method, "OPTIONS") == 0) {
    char hdr[512];
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 204 No Content\r\n%sContent-Length: 0\r\nConnection: close\r\n\r\n", cors);
    send_all(client, hdr, strlen(hdr));
    graceful_close_sock(client);
    return;
  }

  if (strcmp(raw_path, "/status.json") == 0 || strcmp(raw_path, "/") == 0) {
    char e_chan[64], e_streamer[128], e_title[512], e_cat[256];
    mutex_lock(&g_lock);
    json_escape(g_cfg.channel, e_chan, sizeof(e_chan));
    json_escape(g_cfg.streamer, e_streamer, sizeof(e_streamer));
    json_escape(g_cfg.title, e_title, sizeof(e_title));
    json_escape(g_cfg.category, e_cat, sizeof(e_cat));
    mutex_unlock(&g_lock);

    char body[2048];
    int64_t up_s = (now_ms() - g_started_at_ms) / 1000;
    snprintf(body, sizeof(body),
             "{\"ok\":true,\"channel\":\"%s\",\"streamer\":\"%s\",\"title\":\"%s\","
             "\"category\":\"%s\",\"uptimeSec\":%lld,\"segments\":%d,\"viewers\":%d}",
             e_chan, e_streamer, e_title, e_cat, (long long)up_s, count_hls_segments(), g_viewer_count);
    char hdr[1024];
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 200 OK\r\n%sContent-Type: application/json\r\n"
             "Cache-Control: no-cache\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
             cors, strlen(body));
    send_all(client, hdr, strlen(hdr));
    if (strcmp(method, "HEAD") != 0) send_all(client, body, strlen(body));
    graceful_close_sock(client);
    return;
  }

  /* Security: allow only /hls/<file> or /clips/<file>, no ".." */
  if (strstr(raw_path, "..") != NULL ||
      (strncmp(raw_path, "/hls/", 5) != 0 && strncmp(raw_path, "/clips/", 7) != 0)) {
    const char *msg = "404 Not Found\n";
    char hdr[512];
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 404 Not Found\r\n%sContent-Type: text/plain\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
             cors, strlen(msg));
    send_all(client, hdr, strlen(hdr));
    send_all(client, msg, strlen(msg));
    graceful_close_sock(client);
    return;
  }

  char full_path[1024];
  snprintf(full_path, sizeof(full_path), "%s%s", g_cfg.work_dir, raw_path);

  FILE *f = fopen(full_path, "rb");
  if (!f) {
    const char *msg = "404 Not Found\n";
    char hdr[512];
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 404 Not Found\r\n%sContent-Type: text/plain\r\nCache-Control: no-cache\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
             cors, strlen(msg));
    send_all(client, hdr, strlen(hdr));
    send_all(client, msg, strlen(msg));
    graceful_close_sock(client);
    return;
  }

  fseek(f, 0, SEEK_END);
  long fsize = ftell(f);
  if (fsize < 0) fsize = 0;
  fseek(f, 0, SEEK_SET);

  /* Optional HTTP Range support (for MP4 clip scrubbing) */
  long r_start = 0, r_end = fsize > 0 ? fsize - 1 : 0;
  bool is_range = false;
  const char *rh = strstr(req, "Range: bytes=");
  if (!rh) rh = strstr(req, "range: bytes=");
  if (rh && fsize > 0) {
    rh += 13;
    char *dash = strchr(rh, '-');
    if (dash) {
      r_start = strtol(rh, NULL, 10);
      if (dash[1] >= '0' && dash[1] <= '9') {
        r_end = strtol(dash + 1, NULL, 10);
      }
      if (r_start < 0) r_start = 0;
      if (r_end >= fsize) r_end = fsize - 1;
      if (r_start <= r_end) is_range = true;
    }
  }

  long send_len = (fsize == 0) ? 0 : (r_end - r_start + 1);
  const char *mime = mime_type_for(full_path);
  bool is_playlist = (strstr(full_path, ".m3u8") != NULL);
  const char *cache_hdr = is_playlist ? "no-cache, no-store, must-revalidate" : "public, max-age=10";

  char hdr[1024];
  if (is_range) {
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 206 Partial Content\r\n%sContent-Type: %s\r\nAccept-Ranges: bytes\r\n"
             "Content-Range: bytes %ld-%ld/%ld\r\nCache-Control: %s\r\n"
             "Content-Length: %ld\r\nConnection: close\r\n\r\n",
             cors, mime, r_start, r_end, fsize, cache_hdr, send_len);
  } else {
    snprintf(hdr, sizeof(hdr),
             "HTTP/1.1 200 OK\r\n%sContent-Type: %s\r\nAccept-Ranges: bytes\r\n"
             "Cache-Control: %s\r\nContent-Length: %ld\r\nConnection: close\r\n\r\n",
             cors, mime, cache_hdr, send_len);
  }
  send_all(client, hdr, strlen(hdr));

  if (strcmp(method, "HEAD") != 0 && send_len > 0) {
    fseek(f, r_start, SEEK_SET);
    char buf[16384];
    long left = send_len;
    while (left > 0) {
      size_t chunk = (size_t)(left > (long)sizeof(buf) ? (long)sizeof(buf) : left);
      size_t rd = fread(buf, 1, chunk, f);
      if (rd == 0) break;
      send_all(client, buf, rd);
      left -= (long)rd;
    }
  }

  fclose(f);
  graceful_close_sock(client);
}

#ifdef _WIN32
static unsigned __stdcall client_worker(void *arg) {
  sock_t c = (sock_t)(uintptr_t)arg;
  handle_http_client(c);
  return 0;
}
static unsigned __stdcall http_server_thread(void *arg) {
  (void)arg;
#else
static void *client_worker(void *arg) {
  sock_t c = (sock_t)(intptr_t)arg;
  handle_http_client(c);
  return NULL;
}
static void *http_server_thread(void *arg) {
  (void)arg;
#endif
  while (g_running) {
    struct sockaddr_in caddr;
    socklen_t clen = sizeof(caddr);
    sock_t client = accept(g_server_sock, (struct sockaddr *)&caddr, &clen);
    if (client == INVALID_SOCK) {
      if (!g_running) break;
      sleep_ms(50);
      continue;
    }
#ifdef _WIN32
    HANDLE h = (HANDLE)_beginthreadex(NULL, 0, client_worker, (void *)(uintptr_t)client, 0, NULL);
    if (h) CloseHandle(h);
    else handle_http_client(client);
#else
    pthread_t th;
    if (pthread_create(&th, NULL, client_worker, (void *)(intptr_t)client) == 0) {
      pthread_detach(th);
    } else {
      handle_http_client(client);
    }
#endif
  }
#ifdef _WIN32
  return 0;
#else
  return NULL;
#endif
}

static bool start_http_server(void) {
#ifdef _WIN32
  WSADATA wsa;
  if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
    log_line("ERR", "WSAStartup failed");
    return false;
  }
#endif
  g_server_sock = socket(AF_INET, SOCK_STREAM, 0);
  if (g_server_sock == INVALID_SOCK) {
    log_line("ERR", "socket() failed");
    return false;
  }
  int opt = 1;
  setsockopt(g_server_sock, SOL_SOCKET, SO_REUSEADDR, (const char *)&opt, sizeof(opt));

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons((uint16_t)g_cfg.port);

  if (bind(g_server_sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    log_line("ERR", "bind() on port %d failed (is another instance running?)", g_cfg.port);
    close_sock(g_server_sock);
    g_server_sock = INVALID_SOCK;
    return false;
  }
  if (listen(g_server_sock, 32) < 0) {
    log_line("ERR", "listen() failed");
    close_sock(g_server_sock);
    g_server_sock = INVALID_SOCK;
    return false;
  }
  log_line("HTTP", "Serving HLS & Clips on http://127.0.0.1:%d", g_cfg.port);
  return true;
}

/* ─────────────────────────── Multi-Monitor Detection & Selection ─────────────────────────── */

typedef struct {
  char name[64];
  int x, y, w, h;
  bool primary;
} MonitorInfo;

#define MAX_MONITORS 16
static MonitorInfo g_monitors[MAX_MONITORS];
static int g_monitor_count = 0;

#ifdef _WIN32
static BOOL CALLBACK enum_monitor_cb(HMONITOR hMon, HDC hdc, LPRECT lprc, LPARAM data) {
  (void)hdc; (void)lprc; (void)data;
  if (g_monitor_count >= MAX_MONITORS) return FALSE;
  MONITORINFOEXA mi;
  memset(&mi, 0, sizeof(mi));
  mi.cbSize = sizeof(mi);
  if (GetMonitorInfoA(hMon, (LPMONITORINFO)&mi)) {
    MonitorInfo *m = &g_monitors[g_monitor_count++];
    snprintf(m->name, sizeof(m->name), "Monitor %d%s",
             g_monitor_count, (mi.dwFlags & MONITORINFOF_PRIMARY) ? " (Primary)" : "");
    m->x = mi.rcMonitor.left;
    m->y = mi.rcMonitor.top;
    m->w = mi.rcMonitor.right - mi.rcMonitor.left;
    m->h = mi.rcMonitor.bottom - mi.rcMonitor.top;
    m->primary = (mi.dwFlags & MONITORINFOF_PRIMARY) != 0;
  }
  return TRUE;
}

static void detect_monitors(void) {
  g_monitor_count = 0;
  EnumDisplayMonitors(NULL, NULL, enum_monitor_cb, 0);
}
#else
static void detect_monitors(void) {
  g_monitor_count = 0;
  FILE *fp = popen_cmd("xrandr --query 2>/dev/null", "r");
  if (!fp) return;
  char line[512];
  while (fgets(line, sizeof(line), fp) && g_monitor_count < MAX_MONITORS) {
    if (!strstr(line, " connected")) continue;
    char name[64] = "";
    if (sscanf(line, "%63s", name) != 1) continue;
    bool is_primary = strstr(line, " primary ") != NULL;
    /* Find WxH+X+Y token */
    const char *p = line;
    int w = 0, h = 0, x = 0, y = 0;
    bool found = false;
    while (*p) {
      if (isdigit((unsigned char)*p)) {
        if (sscanf(p, "%dx%d+%d+%d", &w, &h, &x, &y) == 4 && w > 100 && h > 100) {
          found = true;
          break;
        }
      }
      p++;
    }
    if (found) {
      MonitorInfo *m = &g_monitors[g_monitor_count++];
      snprintf(m->name, sizeof(m->name), "%s%s", name, is_primary ? " (Primary)" : "");
      m->x = x; m->y = y; m->w = w; m->h = h;
      m->primary = is_primary;
    }
  }
  pclose_cmd(fp);
}
#endif

static void select_screen_if_needed(void) {
  if (strcmp(g_cfg.mode, "screen") != 0) return;
  detect_monitors();
  if (g_monitor_count <= 1) {
    /* Only 0 or 1 monitor detected — no prompt needed */
    return;
  }

  int choice = g_cfg.screen_index;
  if (choice < 0) {
    int def_idx = 1;
    for (int i = 0; i < g_monitor_count; i++) {
      if (g_monitors[i].primary) { def_idx = i + 1; break; }
    }
    printf("Multiple screens detected:\n");
    for (int i = 0; i < g_monitor_count; i++) {
      printf("  [%d] %s: %dx%d at (%d,%d)\n",
             i + 1, g_monitors[i].name, g_monitors[i].w, g_monitors[i].h,
             g_monitors[i].x, g_monitors[i].y);
    }
    printf("  [0] All screens (full desktop)\n");
    printf("Select screen [%d]: ", def_idx);
    fflush(stdout);

    char buf[64];
    if (fgets(buf, sizeof(buf), stdin) != NULL) {
      trim_newline(buf);
      if (buf[0] == '\0') {
        choice = def_idx;
      } else {
        choice = atoi(buf);
      }
    } else {
      choice = def_idx;
    }
  }

  if (choice >= 1 && choice <= g_monitor_count) {
    MonitorInfo *m = &g_monitors[choice - 1];
    g_cfg.cap_region = true;
    g_cfg.cap_x = m->x;
    g_cfg.cap_y = m->y;
    g_cfg.cap_w = m->w;
    g_cfg.cap_h = m->h;
    log_line("SCREEN", "Capturing [%d] %s (%dx%d at %d,%d)",
             choice, m->name, m->w, m->h, m->x, m->y);
  } else {
    g_cfg.cap_region = false;
    log_line("SCREEN", "Capturing all screens (full desktop)");
  }
}

/* ─────────────────────────── Process Management (FFmpeg & cloudflared) ─────────────────────────── */

static void build_ffmpeg_command(char *cmd, size_t cmd_sz) {
  char hls_out[600], seg_pat[600], log_path[600];
  snprintf(hls_out, sizeof(hls_out), "%s/hls/stream.m3u8", g_cfg.work_dir);
  snprintf(seg_pat, sizeof(seg_pat), "%s/hls/seg_%%05d.ts", g_cfg.work_dir);
  snprintf(log_path, sizeof(log_path), "%s/ffmpeg.log", g_cfg.work_dir);

  /* Common low-latency HLS output flags (atomic temp_file so pusher never uploads partial chunks) */
  char out_flags[2400];
#ifdef _WIN32
  (void)log_path;
  snprintf(out_flags, sizeof(out_flags),
           "-vf \"scale=trunc(iw/2)*2:trunc(ih/2)*2\" "
           "-c:v libx264 -preset veryfast -tune zerolatency -pix_fmt yuv420p "
           "-b:v %s -maxrate %s -bufsize 5000k -g %d -keyint_min %d -sc_threshold 0 "
           "-c:a aac -b:a 128k -ar 44100 "
           "-f hls -hls_time 1 -hls_list_size 6 -hls_delete_threshold 20 "
           "-hls_flags delete_segments+omit_endlist+independent_segments+temp_file "
           "-hls_segment_filename \"%s\" \"%s\"",
           g_cfg.bitrate, g_cfg.bitrate, g_cfg.fps, g_cfg.fps,
           seg_pat, hls_out);
#else
  snprintf(out_flags, sizeof(out_flags),
           "-vf \"scale=trunc(iw/2)*2:trunc(ih/2)*2\" "
           "-c:v libx264 -preset veryfast -tune zerolatency -pix_fmt yuv420p "
           "-b:v %s -maxrate %s -bufsize 5000k -g %d -keyint_min %d -sc_threshold 0 "
           "-c:a aac -b:a 128k -ar 44100 "
           "-f hls -hls_time 1 -hls_list_size 6 -hls_delete_threshold 20 "
           "-hls_flags delete_segments+omit_endlist+independent_segments+temp_file "
           "-hls_segment_filename \"%s\" \"%s\" 2>\"%s\"",
           g_cfg.bitrate, g_cfg.bitrate, g_cfg.fps, g_cfg.fps,
           seg_pat, hls_out, log_path);
#endif

  if (strcmp(g_cfg.mode, "test") == 0) {
    snprintf(cmd, cmd_sz,
             "ffmpeg -hide_banner -loglevel warning -re "
             "-f lavfi -i \"testsrc2=size=1280x720:rate=%d\" "
             "-f lavfi -i \"sine=frequency=440:sample_rate=44100\" "
             "%s", g_cfg.fps, out_flags);
  } else if (strcmp(g_cfg.mode, "file") == 0) {
    snprintf(cmd, cmd_sz,
             "ffmpeg -hide_banner -loglevel warning -re -stream_loop -1 -i \"%s\" %s",
             g_cfg.input, out_flags);
  } else if (strcmp(g_cfg.mode, "obs") == 0) {
    char rtmp_default[256];
    snprintf(rtmp_default, sizeof(rtmp_default), "rtmp://127.0.0.1:1935/live/%s", g_cfg.channel);
    const char *src = g_cfg.input[0] ? g_cfg.input : rtmp_default;
    char obs_hls[1600];
#ifdef _WIN32
    snprintf(obs_hls, sizeof(obs_hls),
             "-c:v copy -c:a copy "
             "-f hls -hls_time 2 -hls_list_size 6 -hls_delete_threshold 20 "
             "-hls_flags delete_segments+omit_endlist+independent_segments+temp_file "
             "-hls_segment_filename \"%s\" \"%s\"",
             seg_pat, hls_out);
#else
    snprintf(obs_hls, sizeof(obs_hls),
             "-c:v copy -c:a copy "
             "-f hls -hls_time 2 -hls_list_size 6 -hls_delete_threshold 20 "
             "-hls_flags delete_segments+omit_endlist+independent_segments+temp_file "
             "-hls_segment_filename \"%s\" \"%s\" 2>\"%s\"",
             seg_pat, hls_out, log_path);
#endif
    if (strncmp(src, "rtmp://", 7) == 0) {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning -listen 1 -f flv -i \"%s\" %s",
               src, obs_hls);
    } else {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning -i \"%s\" %s",
               src, obs_hls);
    }
  } else {
    /* mode == "screen" */
#ifdef _WIN32
    char reg[160] = "";
    if (g_cfg.cap_region) {
      snprintf(reg, sizeof(reg), "-offset_x %d -offset_y %d -video_size %dx%d ",
               g_cfg.cap_x, g_cfg.cap_y, g_cfg.cap_w, g_cfg.cap_h);
    }
    if (g_cfg.audio_dev[0]) {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning "
               "-f gdigrab -draw_mouse 0 -framerate %d %s-i desktop "
               "-f dshow -i audio=\"%s\" %s",
               g_cfg.fps, reg, g_cfg.audio_dev, out_flags);
    } else {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning "
               "-f gdigrab -draw_mouse 0 -framerate %d %s-i desktop "
               "-f lavfi -i anullsrc=channel_layout=stereo:sample_rate=44100 %s",
               g_cfg.fps, reg, out_flags);
    }
#else
    const char *disp = g_cfg.input[0] ? g_cfg.input : (getenv("DISPLAY") ? getenv("DISPLAY") : ":0.0");
    char src_disp[256];
    char vsize[64] = "";
    if (g_cfg.cap_region) {
      snprintf(vsize, sizeof(vsize), "-video_size %dx%d ", g_cfg.cap_w, g_cfg.cap_h);
      snprintf(src_disp, sizeof(src_disp), "%s+%d,%d", disp, g_cfg.cap_x, g_cfg.cap_y);
    } else {
      snprintf(src_disp, sizeof(src_disp), "%s", disp);
    }
    if (g_cfg.audio_dev[0]) {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning "
               "-f x11grab -framerate %d %s-i \"%s\" "
               "-f pulse -i \"%s\" %s",
               g_cfg.fps, vsize, src_disp, g_cfg.audio_dev, out_flags);
    } else {
      snprintf(cmd, cmd_sz,
               "ffmpeg -hide_banner -loglevel warning "
               "-f x11grab -framerate %d %s-i \"%s\" "
               "-f lavfi -i anullsrc=channel_layout=stereo:sample_rate=44100 %s",
               g_cfg.fps, vsize, src_disp, out_flags);
    }
#endif
  }
}

static bool start_ffmpeg(void) {
  if (strcmp(g_cfg.mode, "external") == 0) {
    log_line("FFMPEG", "External mode: point OBS/FFmpeg HLS output to %s/hls/stream.m3u8", g_cfg.work_dir);
    return true;
  }

  char cmd[4096];
  build_ffmpeg_command(cmd, sizeof(cmd));
  log_line("FFMPEG", "Starting (%s mode)...", g_cfg.mode);

#ifdef _WIN32
  SECURITY_ATTRIBUTES sa = { sizeof(sa), NULL, TRUE };
  char log_path[600];
  snprintf(log_path, sizeof(log_path), "%s/ffmpeg.log", g_cfg.work_dir);
  HANDLE hlog = CreateFileA(log_path, GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
                            &sa, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
  STARTUPINFOA si;
  memset(&si, 0, sizeof(si));
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESHOWWINDOW;
  si.wShowWindow = SW_HIDE;
  if (hlog != INVALID_HANDLE_VALUE) {
    si.dwFlags |= STARTF_USESTDHANDLES;
    si.hStdOutput = hlog;
    si.hStdError = hlog;
  }
  memset(&g_ffmpeg_proc, 0, sizeof(g_ffmpeg_proc));
  BOOL ok = CreateProcessA(NULL, cmd, NULL, NULL, hlog != INVALID_HANDLE_VALUE,
                           CREATE_NO_WINDOW, NULL, NULL, &si, &g_ffmpeg_proc);
  if (hlog != INVALID_HANDLE_VALUE) CloseHandle(hlog);
  if (!ok) {
    log_line("ERR", "Failed to start ffmpeg.exe (make sure ffmpeg is in PATH)");
    return false;
  }
  g_ffmpeg_running = true;
  return true;
#else
  pid_t pid = fork();
  if (pid == 0) {
    execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
    _exit(127);
  } else if (pid > 0) {
    g_ffmpeg_pid = pid;
    return true;
  }
  log_line("ERR", "fork() failed for ffmpeg");
  return false;
#endif
}

static void stop_ffmpeg(void) {
#ifdef _WIN32
  if (g_ffmpeg_running) {
    TerminateProcess(g_ffmpeg_proc.hProcess, 0);
    WaitForSingleObject(g_ffmpeg_proc.hProcess, 2000);
    CloseHandle(g_ffmpeg_proc.hProcess);
    CloseHandle(g_ffmpeg_proc.hThread);
    g_ffmpeg_running = false;
  }
#else
  if (g_ffmpeg_pid > 0) {
    kill(g_ffmpeg_pid, SIGTERM);
    waitpid(g_ffmpeg_pid, NULL, WNOHANG);
    g_ffmpeg_pid = -1;
  }
#endif
}

static void check_obs_ffmpeg_restart(void) {
  if (!g_running || strcmp(g_cfg.mode, "obs") != 0) return;
#ifdef _WIN32
  if (g_ffmpeg_running && WaitForSingleObject(g_ffmpeg_proc.hProcess, 0) == WAIT_OBJECT_0) {
    CloseHandle(g_ffmpeg_proc.hProcess);
    CloseHandle(g_ffmpeg_proc.hThread);
    g_ffmpeg_running = false;
    log_line("OBS", "OBS disconnected — re-arming RTMP listener for next Start Streaming...");
    start_ffmpeg();
  }
#else
  if (g_ffmpeg_pid > 0) {
    int st = 0;
    if (waitpid(g_ffmpeg_pid, &st, WNOHANG) == g_ffmpeg_pid) {
      g_ffmpeg_pid = -1;
      log_line("OBS", "OBS disconnected — re-arming RTMP listener for next Start Streaming...");
      start_ffmpeg();
    }
  }
#endif
}

static bool start_cloudflared(void) {
  if (!g_cfg.use_tunnel) return true;
  char cmd[512];
  snprintf(cmd, sizeof(cmd), "cloudflared tunnel --no-autoupdate --protocol http2 --url http://127.0.0.1:%d", g_cfg.port);
  log_line("TUNNEL", "Starting Cloudflare Quick Tunnel (HTTP/2)...");

#ifdef _WIN32
  SECURITY_ATTRIBUTES sa = { sizeof(sa), NULL, TRUE };
  HANDLE rd = NULL, wr = NULL;
  if (!CreatePipe(&rd, &wr, &sa, 0)) return false;
  SetHandleInformation(rd, HANDLE_FLAG_INHERIT, 0);

  STARTUPINFOA si;
  memset(&si, 0, sizeof(si));
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESTDHANDLES;
  si.hStdOutput = wr;
  si.hStdError = wr;

  memset(&g_tunnel_proc, 0, sizeof(g_tunnel_proc));
  if (!CreateProcessA(NULL, cmd, NULL, NULL, TRUE, CREATE_NO_WINDOW, NULL, NULL, &si, &g_tunnel_proc)) {
    CloseHandle(rd); CloseHandle(wr);
    log_line("ERR", "Failed to start cloudflared (install cloudflared or pass --public-url)");
    return false;
  }
  CloseHandle(wr);
  g_tunnel_read_pipe = rd;
  g_tunnel_running = true;
  return true;
#else
  int pipefd[2];
  if (pipe(pipefd) != 0) return false;
  pid_t pid = fork();
  if (pid == 0) {
    close(pipefd[0]);
    dup2(pipefd[1], STDOUT_FILENO);
    dup2(pipefd[1], STDERR_FILENO);
    close(pipefd[1]);
    execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
    _exit(127);
  } else if (pid > 0) {
    close(pipefd[1]);
    g_tunnel_pid = pid;
    g_tunnel_read_fd = pipefd[0];
    return true;
  }
  close(pipefd[0]); close(pipefd[1]);
  return false;
#endif
}

static void stop_cloudflared(void) {
#ifdef _WIN32
  if (g_tunnel_running) {
    TerminateProcess(g_tunnel_proc.hProcess, 0);
    WaitForSingleObject(g_tunnel_proc.hProcess, 2000);
    CloseHandle(g_tunnel_proc.hProcess);
    CloseHandle(g_tunnel_proc.hThread);
    g_tunnel_running = false;
  }
  if (g_tunnel_read_pipe) {
    CloseHandle(g_tunnel_read_pipe);
    g_tunnel_read_pipe = NULL;
  }
#else
  if (g_tunnel_pid > 0) {
    kill(g_tunnel_pid, SIGTERM);
    waitpid(g_tunnel_pid, NULL, WNOHANG);
    g_tunnel_pid = -1;
  }
  if (g_tunnel_read_fd >= 0) {
    close(g_tunnel_read_fd);
    g_tunnel_read_fd = -1;
  }
#endif
}

/* Watch cloudflared output for https://<id>.trycloudflare.com */
static void parse_tunnel_chunk(const char *chunk) {
  const char *p = strstr(chunk, "https://");
  while (p) {
    const char *end = p + 8;
    while (*end && (isalnum((unsigned char)*end) || *end == '-' || *end == '.')) end++;
    size_t len = (size_t)(end - p);
    if (len > 15 && len < 256) {
      char url[256];
      memcpy(url, p, len);
      url[len] = '\0';
      if (strstr(url, "trycloudflare.com") != NULL) {
        bool changed = false;
        mutex_lock(&g_lock);
        if (strcmp(g_cfg.public_url, url) != 0) {
          strncpy(g_cfg.public_url, url, sizeof(g_cfg.public_url) - 1);
          changed = true;
        }
        mutex_unlock(&g_lock);
        if (changed) {
          log_line("TUNNEL", "LIVE URL READY: %s/hls/stream.m3u8", url);
          firebase_publish_state(true);
        }
        return;
      }
    }
    p = strstr(end, "https://");
  }
}

#ifdef _WIN32
static unsigned __stdcall tunnel_reader_thread(void *arg) {
  (void)arg;
  char buf[1024];
  DWORD rd = 0;
  while (g_running && g_tunnel_read_pipe && ReadFile(g_tunnel_read_pipe, buf, sizeof(buf) - 1, &rd, NULL) && rd > 0) {
    buf[rd] = '\0';
    parse_tunnel_chunk(buf);
  }
  return 0;
}
#else
static void *tunnel_reader_thread(void *arg) {
  (void)arg;
  char buf[1024];
  ssize_t rd;
  while (g_running && g_tunnel_read_fd >= 0 && (rd = read(g_tunnel_read_fd, buf, sizeof(buf) - 1)) > 0) {
    buf[rd] = '\0';
    parse_tunnel_chunk(buf);
  }
  return NULL;
}
#endif

/* ─────────────────────────── Instant Clip Recorder (/clip) ─────────────────────────── */

static int cmp_str(const void *a, const void *b) {
  return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static bool server_put_file(const char *target_chan, const char *local_path, const char *remote_name);

static void record_clip(const char *clip_title) {
  char hls_dir[600];
  snprintf(hls_dir, sizeof(hls_dir), "%s/hls", g_cfg.work_dir);

  char *segs[64];
  int seg_cnt = 0;

#ifdef _WIN32
  char pat[620];
  snprintf(pat, sizeof(pat), "%s\\*.ts", hls_dir);
  WIN32_FIND_DATAA fd;
  HANDLE h = FindFirstFileA(pat, &fd);
  if (h != INVALID_HANDLE_VALUE) {
    do {
      if (seg_cnt < 64) segs[seg_cnt++] = _strdup(fd.cFileName);
    } while (FindNextFileA(h, &fd));
    FindClose(h);
  }
#else
  DIR *d = opendir(hls_dir);
  if (d) {
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
      const char *ext = strrchr(e->d_name, '.');
      if (ext && strcmp(ext, ".ts") == 0 && seg_cnt < 64) {
        segs[seg_cnt++] = strdup(e->d_name);
      }
    }
    closedir(d);
  }
#endif

  if (seg_cnt == 0) {
    log_line("CLIP", "No HLS segments available yet. Wait a few seconds and try again.");
    return;
  }

  qsort(segs, (size_t)seg_cnt, sizeof(char *), cmp_str);
  /* Take up to last 12 segments (~24 seconds) */
  int start = seg_cnt > 12 ? seg_cnt - 12 : 0;
  int used = seg_cnt - start;

  char list_path[620];
  snprintf(list_path, sizeof(list_path), "%s/clip_concat.txt", g_cfg.work_dir);
  FILE *lf = fopen(list_path, "wb");
  if (!lf) {
    for (int i = 0; i < seg_cnt; i++) free(segs[i]);
    log_line("CLIP", "Could not create concat list.");
    return;
  }
  for (int i = start; i < seg_cnt; i++) {
    fprintf(lf, "file 'hls/%s'\n", segs[i]);
  }
  fclose(lf);
  for (int i = 0; i < seg_cnt; i++) free(segs[i]);

  long long ts = (long long)(now_ms() / 1000);
  char clip_id[64], fname[96], out_mp4[640];
  snprintf(clip_id, sizeof(clip_id), "%s_%lld", g_cfg.channel, ts);
  snprintf(fname, sizeof(fname), "clip_%s.mp4", clip_id);
  snprintf(out_mp4, sizeof(out_mp4), "%s/clips/%s", g_cfg.work_dir, fname);

  char title_use[256];
  if (clip_title && *clip_title) {
    strncpy(title_use, clip_title, sizeof(title_use) - 1);
    title_use[sizeof(title_use) - 1] = '\0';
  } else {
    snprintf(title_use, sizeof(title_use), "%s — %s (Clip)", g_cfg.streamer, g_cfg.title);
  }

  char cmd[1536];
  snprintf(cmd, sizeof(cmd),
           "ffmpeg -hide_banner -loglevel error -y -f concat -safe 0 -i \"%s\" "
           "-c copy -movflags +faststart \"%s\"",
           list_path, out_mp4);

  log_line("CLIP", "Stitching last %d segments (~%ds)...", used, used * 2);
  int rc = run_hidden_cmd(cmd, NULL, 0);
  remove(list_path);

  if (rc == 0) {
    g_clip_count++;
    log_line("CLIP", "Saved %s", out_mp4);
    if (g_cfg.use_server) {
      log_line("CLIP", "Uploading clip to %s/live/clips/%s ...", g_cfg.server_url, fname);
      if (server_put_file("clips", out_mp4, fname)) {
        firebase_register_clip(clip_id, title_use, fname, used * 2);
      } else {
        log_line("CLIP", "Upload to server failed.");
      }
    } else {
      firebase_register_clip(clip_id, title_use, fname, used * 2);
    }
  } else {
    log_line("CLIP", "FFmpeg clip stitch failed (code %d).", rc);
  }
}

/* ─────────────────────────── Direct Server Push (End-to-End HTTPS) ─────────────────────────── */

static bool server_put_file(const char *target_chan, const char *local_path, const char *remote_name) {
  char cmd[2048];
  snprintf(cmd, sizeof(cmd),
           "curl -sS -f --max-time 12 -X PUT -H \"X-Stream-Key: %s\" "
           "--data-binary \"@%s\" \"%s/live-ingest/%s/%s\"",
           g_cfg.stream_key, local_path, g_cfg.server_url, target_chan, remote_name);
  return run_hidden_cmd(cmd, NULL, 0) == 0;
}

static void server_delete_file(const char *target_chan, const char *remote_name) {
  char cmd[1024];
  snprintf(cmd, sizeof(cmd),
           "curl -sS --max-time 6 -X DELETE -H \"X-Stream-Key: %s\" "
           "\"%s/live-ingest/%s/%s\"",
           g_cfg.stream_key, g_cfg.server_url, target_chan, remote_name);
  (void)run_hidden_cmd(cmd, NULL, 0);
}

typedef struct {
  char name[264];
  long long size;
  long long mtime;
} PushEntry;

static PushEntry g_pushed[64];
static int g_pushed_cnt = 0;

static bool was_pushed(const char *name, long long size, long long mtime) {
  for (int i = 0; i < g_pushed_cnt; i++) {
    if (strcmp(g_pushed[i].name, name) == 0) {
      return g_pushed[i].size == size && g_pushed[i].mtime == mtime;
    }
  }
  return false;
}

static void mark_pushed(const char *name, long long size, long long mtime) {
  for (int i = 0; i < g_pushed_cnt; i++) {
    if (strcmp(g_pushed[i].name, name) == 0) {
      g_pushed[i].size = size;
      g_pushed[i].mtime = mtime;
      return;
    }
  }
  int slot = (g_pushed_cnt < 64) ? g_pushed_cnt++ : (g_uploaded_segs % 64);
  snprintf(g_pushed[slot].name, sizeof(g_pushed[slot].name), "%s", name);
  g_pushed[slot].size = size;
  g_pushed[slot].mtime = mtime;
}

#ifdef _WIN32
static unsigned __stdcall server_pusher_thread(void *arg) {
#else
static void *server_pusher_thread(void *arg) {
#endif
  (void)arg;
  char hls_dir[600];
  snprintf(hls_dir, sizeof(hls_dir), "%s/hls", g_cfg.work_dir);
  long long last_m3u8_mtime = -1, last_m3u8_size = -1;

  while (g_running) {
    sleep_ms(200);
    if (!g_running) break;

    /* 1. Upload any new or updated .ts segments first */
#ifdef _WIN32
    char pat[620];
    snprintf(pat, sizeof(pat), "%s\\*.ts", hls_dir);
    WIN32_FIND_DATAA fd;
    HANDLE h = FindFirstFileA(pat, &fd);
    if (h != INVALID_HANDLE_VALUE) {
      do {
        if (!g_running) break;
        char fp[1024];
        snprintf(fp, sizeof(fp), "%s/%s", hls_dir, fd.cFileName);
        struct stat st;
        if (stat(fp, &st) == 0 && st.st_size > 0) {
          if (!was_pushed(fd.cFileName, (long long)st.st_size, (long long)st.st_mtime)) {
            if (server_put_file(g_cfg.channel, fp, fd.cFileName)) {
              mark_pushed(fd.cFileName, (long long)st.st_size, (long long)st.st_mtime);
              g_uploaded_segs++;
              if (g_uploaded_segs == 1) {
                log_line("LIVE", "First video segment uploaded directly to %s!", g_cfg.server_url);
              }
            }
          }
        }
      } while (FindNextFileA(h, &fd));
      FindClose(h);
    }
#else
    DIR *d = opendir(hls_dir);
    if (d) {
      struct dirent *e;
      while (g_running && (e = readdir(d)) != NULL) {
        const char *ext = strrchr(e->d_name, '.');
        if (!ext || strcmp(ext, ".ts") != 0) continue;
        char fp[1024];
        snprintf(fp, sizeof(fp), "%s/%s", hls_dir, e->d_name);
        struct stat st;
        if (stat(fp, &st) == 0 && st.st_size > 0) {
          if (!was_pushed(e->d_name, (long long)st.st_size, (long long)st.st_mtime)) {
            if (server_put_file(g_cfg.channel, fp, e->d_name)) {
              mark_pushed(e->d_name, (long long)st.st_size, (long long)st.st_mtime);
              g_uploaded_segs++;
              if (g_uploaded_segs == 1) {
                log_line("LIVE", "First video segment uploaded directly to %s!", g_cfg.server_url);
              }
            }
          }
        }
      }
      closedir(d);
    }
#endif

    /* 2. Upload stream.m3u8 right after its segments are on the server */
    char m3u8_path[700];
    snprintf(m3u8_path, sizeof(m3u8_path), "%s/stream.m3u8", hls_dir);
    struct stat mst;
    if (stat(m3u8_path, &mst) == 0 && mst.st_size > 0) {
      if ((long long)mst.st_mtime != last_m3u8_mtime || (long long)mst.st_size != last_m3u8_size) {
        if (server_put_file(g_cfg.channel, m3u8_path, "stream.m3u8")) {
          last_m3u8_mtime = (long long)mst.st_mtime;
          last_m3u8_size = (long long)mst.st_size;
        }
      }
    }
  }

#ifdef _WIN32
  return 0;
#else
  return NULL;
#endif
}

/* ─────────────────────────── Background Sync & Chat Thread ─────────────────────────── */

#ifdef _WIN32
static unsigned __stdcall sync_thread_fn(void *arg) {
#else
static void *sync_thread_fn(void *arg) {
#endif
  (void)arg;
  if (g_cfg.enable_firebase && g_cfg.enable_chat) {
    poll_firebase_chat(true); /* seed seen IDs without spamming old history */
  }
  int tick = 0;
  while (g_running) {
    sleep_ms(2500);
    if (!g_running) break;
    tick++;
    check_obs_ffmpeg_restart();
    if (g_cfg.enable_firebase && g_cfg.enable_chat) {
      poll_firebase_chat(false);
    }
    if (tick % 6 == 0) { /* every ~15s */
      if (g_cfg.enable_firebase) {
        poll_viewer_count();
        if (g_cfg.public_url[0]) {
          firebase_publish_state(true);
        }
      }
    }
  }
#ifdef _WIN32
  return 0;
#else
  return NULL;
#endif
}

/* ─────────────────────────── Signal Handling ─────────────────────────── */

static void initiate_shutdown(void) {
  g_running = 0;
  sock_t s = g_server_sock;
  if (s != INVALID_SOCK) {
    g_server_sock = INVALID_SOCK;
#ifdef _WIN32
    shutdown(s, SD_BOTH);
#else
    shutdown(s, SHUT_RDWR);
#endif
    close_sock(s);
  }
}

#ifdef _WIN32
static BOOL WINAPI console_ctrl_handler(DWORD ctrl) {
  if (ctrl == CTRL_C_EVENT || ctrl == CTRL_CLOSE_EVENT || ctrl == CTRL_BREAK_EVENT) {
    initiate_shutdown();
    return TRUE;
  }
  return FALSE;
}
#else
static void posix_sig_handler(int sig) {
  (void)sig;
  initiate_shutdown();
}
#endif

/* ─────────────────────────── CLI & Interactive Commands ─────────────────────────── */

static void print_usage(const char *prog) {
  printf("Usage: %s [options]\n\n", prog);
  printf("Options:\n");
  printf("  --channel <liver|mrp>   Channel ID (default: liver)\n");
  printf("  --streamer <name>       Display name (default: Liver B / Mr. Pringle)\n");
  printf("  --title <text>          Initial stream title\n");
  printf("  --cat <text>            Initial category / game\n");
  printf("  --mode <mode>           screen | obs | file | test | external (default: screen)\n");
  printf("  --screen <num>          Monitor number (1..N, or 0 for all; prompts if >1)\n");
  printf("  --input <src>           Input file, OBS UDP/RTMP URL, or X11 display\n");
  printf("  --audio <device>        Audio capture device (dshow on Windows, pulse on Linux)\n");
  printf("  --server <url>          Direct ingest server (default: %s)\n", DEFAULT_SERVER_URL);
  printf("  --key <secret>          Stream key for direct server ingest\n");
  printf("  --tunnel                Use cloudflared quick tunnel instead of direct server\n");
  printf("  --no-server             Disable direct server push (LAN/localhost only)\n");
  printf("  --public-url <url>      Use custom public URL (disables direct server & tunnel)\n");
  printf("  --port <num>            Local HTTP port (default: 8765)\n");
  printf("  --fps <num>             Capture framerate (default: 30)\n");
  printf("  --bitrate <rate>        Video bitrate (default: 2500k)\n");
  printf("  --no-firebase           Disable Firebase RTDB sync (offline/local test)\n");
  printf("  --dir <path>            Working directory for hls/ and clips/ (default: .stream_data)\n");
  printf("  --help                  Show this help\n");
}

static void print_help_commands(void) {
  printf("\nCommands:\n");
  printf("  <message>          Send a streamer chat message\n");
  printf("  /title <text>      Update stream title live\n");
  printf("  /cat <text>        Update stream category/game live\n");
  printf("  /clip [title]      Save last ~24s as MP4 clip & publish to liversprojects.uk/videos\n");
  printf("  /clear             Clear chat messages on this channel\n");
  printf("  /status            Show live URL, uptime, segments, uploads, viewers\n");
  printf("  /help              Show commands\n");
  printf("  /stop or /quit     Go offline cleanly and exit\n\n");
}

int main(int argc, char **argv) {
  memset(&g_cfg, 0, sizeof(g_cfg));
  strcpy(g_cfg.channel, "liver");
  strcpy(g_cfg.streamer, "");
  strcpy(g_cfg.title, "Late night stream");
  strcpy(g_cfg.category, "Dev & Games");
  strcpy(g_cfg.mode, "screen");
  strcpy(g_cfg.work_dir, ".stream_data");
  strcpy(g_cfg.firebase_url, DEFAULT_FIREBASE_URL);
  strcpy(g_cfg.server_url, DEFAULT_SERVER_URL);
  strcpy(g_cfg.stream_key, DEFAULT_STREAM_KEY);
  strcpy(g_cfg.bitrate, DEFAULT_BITRATE);
  g_cfg.port = DEFAULT_PORT;
  g_cfg.fps = DEFAULT_FPS;
  g_cfg.screen_index = -1;
  g_cfg.use_server = true;
  g_cfg.use_tunnel = false;
  g_cfg.enable_firebase = true;
  g_cfg.enable_chat = true;

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
      print_usage(argv[0]);
      return 0;
    } else if (strcmp(argv[i], "--channel") == 0 && i + 1 < argc) {
      strncpy(g_cfg.channel, argv[++i], sizeof(g_cfg.channel) - 1);
    } else if (strcmp(argv[i], "--streamer") == 0 && i + 1 < argc) {
      strncpy(g_cfg.streamer, argv[++i], sizeof(g_cfg.streamer) - 1);
    } else if (strcmp(argv[i], "--title") == 0 && i + 1 < argc) {
      strncpy(g_cfg.title, argv[++i], sizeof(g_cfg.title) - 1);
    } else if (strcmp(argv[i], "--cat") == 0 && i + 1 < argc) {
      strncpy(g_cfg.category, argv[++i], sizeof(g_cfg.category) - 1);
    } else if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc) {
      strncpy(g_cfg.mode, argv[++i], sizeof(g_cfg.mode) - 1);
    } else if (strcmp(argv[i], "--screen") == 0 && i + 1 < argc) {
      g_cfg.screen_index = atoi(argv[++i]);
    } else if (strcmp(argv[i], "--input") == 0 && i + 1 < argc) {
      strncpy(g_cfg.input, argv[++i], sizeof(g_cfg.input) - 1);
    } else if (strcmp(argv[i], "--audio") == 0 && i + 1 < argc) {
      strncpy(g_cfg.audio_dev, argv[++i], sizeof(g_cfg.audio_dev) - 1);
    } else if (strcmp(argv[i], "--server") == 0 && i + 1 < argc) {
      strncpy(g_cfg.server_url, argv[++i], sizeof(g_cfg.server_url) - 1);
      g_cfg.use_server = true;
      g_cfg.use_tunnel = false;
    } else if (strcmp(argv[i], "--key") == 0 && i + 1 < argc) {
      strncpy(g_cfg.stream_key, argv[++i], sizeof(g_cfg.stream_key) - 1);
    } else if (strcmp(argv[i], "--tunnel") == 0) {
      g_cfg.use_tunnel = true;
      g_cfg.use_server = false;
    } else if (strcmp(argv[i], "--no-server") == 0) {
      g_cfg.use_server = false;
    } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
      g_cfg.port = atoi(argv[++i]);
    } else if (strcmp(argv[i], "--fps") == 0 && i + 1 < argc) {
      g_cfg.fps = atoi(argv[++i]);
    } else if (strcmp(argv[i], "--bitrate") == 0 && i + 1 < argc) {
      strncpy(g_cfg.bitrate, argv[++i], sizeof(g_cfg.bitrate) - 1);
    } else if (strcmp(argv[i], "--public-url") == 0 && i + 1 < argc) {
      strncpy(g_cfg.public_url, argv[++i], sizeof(g_cfg.public_url) - 1);
      g_cfg.use_tunnel = false;
      g_cfg.use_server = false;
    } else if (strcmp(argv[i], "--no-tunnel") == 0) {
      g_cfg.use_tunnel = false;
    } else if (strcmp(argv[i], "--no-firebase") == 0) {
      g_cfg.enable_firebase = false;
    } else if (strcmp(argv[i], "--dir") == 0 && i + 1 < argc) {
      strncpy(g_cfg.work_dir, argv[++i], sizeof(g_cfg.work_dir) - 1);
    }
  }

  /* Default streamer name based on channel */
  if (!g_cfg.streamer[0]) {
    if (strcmp(g_cfg.channel, "mrp") == 0) {
      strcpy(g_cfg.streamer, "Mr. Pringle");
    } else if (strcmp(g_cfg.channel, "liver") == 0) {
      strcpy(g_cfg.streamer, "Liver B");
    } else {
      strncpy(g_cfg.streamer, g_cfg.channel, sizeof(g_cfg.streamer) - 1);
    }
  }

  if (!is_safe_path_token(g_cfg.channel) || !is_safe_path_token(g_cfg.work_dir)) {
    fprintf(stderr, "Invalid characters in --channel or --dir.\n");
    return 1;
  }

  if (g_cfg.use_server) {
    snprintf(g_cfg.public_url, sizeof(g_cfg.public_url), "%s/live/%s", g_cfg.server_url, g_cfg.channel);
  } else if (!g_cfg.use_tunnel && !g_cfg.public_url[0]) {
    snprintf(g_cfg.public_url, sizeof(g_cfg.public_url), "http://127.0.0.1:%d", g_cfg.port);
  }

  mutex_init(&g_lock);
  g_started_at_ms = now_ms();

#ifdef _WIN32
  SetConsoleCtrlHandler(console_ctrl_handler, TRUE);
#else
  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = posix_sig_handler;
  sigaction(SIGINT, &sa, NULL);
  sigaction(SIGTERM, &sa, NULL);
  signal(SIGPIPE, SIG_IGN);
#endif

  /* Prepare hls/ and clips/ directories */
  char sub_hls[600], sub_clips[600];
  snprintf(sub_hls, sizeof(sub_hls), "%s/hls", g_cfg.work_dir);
  snprintf(sub_clips, sizeof(sub_clips), "%s/clips", g_cfg.work_dir);
  ensure_dir(g_cfg.work_dir);
  ensure_dir(sub_hls);
  ensure_dir(sub_clips);

  printf("\n============================================================\n");
  printf("  LIVER / IWK STREAM HELPER (C11 — Direct Server Mode)\n");
  printf("  Channel : %s (%s)\n", g_cfg.channel, g_cfg.streamer);
  printf("  Title   : %s\n", g_cfg.title);
  printf("  Category: %s\n", g_cfg.category);
  printf("  Mode    : %s @ %dfps (%s)\n", g_cfg.mode, g_cfg.fps, g_cfg.bitrate);
  if (g_cfg.use_server) {
    printf("  Target  : %s/live/%s/stream.m3u8 (direct)\n", g_cfg.server_url, g_cfg.channel);
  }
  if (strcmp(g_cfg.mode, "obs") == 0) {
    printf("  ----------------------------------------------------------\n");
    printf("  OBS Settings -> Stream -> Service: Custom\n");
    printf("    Server     : rtmp://127.0.0.1:1935/live\n");
    printf("    Stream Key : %s\n", g_cfg.channel);
    printf("    (Tip: Output -> Keyframe Interval = 2s)\n");
  }
  printf("============================================================\n\n");

  if (!start_http_server()) {
    mutex_destroy(&g_lock);
    return 1;
  }

  /* Launch HTTP accept thread */
  thread_t th_http, th_sync, th_tunnel, th_push;
  bool has_tunnel_thread = false;
  bool has_push_thread = false;

#ifdef _WIN32
  th_http = (HANDLE)_beginthreadex(NULL, 0, http_server_thread, NULL, 0, NULL);
#else
  pthread_create(&th_http, NULL, http_server_thread, NULL);
#endif

  select_screen_if_needed();
  start_ffmpeg();

  if (g_cfg.use_server) {
    log_line("DIRECT", "Pushing end-to-end directly to %s/live/%s/stream.m3u8", g_cfg.server_url, g_cfg.channel);
    firebase_publish_state(true);
#ifdef _WIN32
    th_push = (HANDLE)_beginthreadex(NULL, 0, server_pusher_thread, NULL, 0, NULL);
#else
    pthread_create(&th_push, NULL, server_pusher_thread, NULL);
#endif
    has_push_thread = true;
  } else if (g_cfg.use_tunnel) {
    if (start_cloudflared()) {
#ifdef _WIN32
      th_tunnel = (HANDLE)_beginthreadex(NULL, 0, tunnel_reader_thread, NULL, 0, NULL);
#else
      pthread_create(&th_tunnel, NULL, tunnel_reader_thread, NULL);
#endif
      has_tunnel_thread = true;
    }
  } else {
    log_line("LIVE", "Public HLS URL: %s/hls/stream.m3u8", g_cfg.public_url);
    firebase_publish_state(true);
  }

#ifdef _WIN32
  th_sync = (HANDLE)_beginthreadex(NULL, 0, sync_thread_fn, NULL, 0, NULL);
#else
  pthread_create(&th_sync, NULL, sync_thread_fn, NULL);
#endif

  print_help_commands();

  /* Interactive REPL */
  char line[1024];
  while (g_running && fgets(line, sizeof(line), stdin) != NULL) {
    trim_newline(line);
    if (!line[0]) continue;

    if (strcmp(line, "/quit") == 0 || strcmp(line, "/stop") == 0 || strcmp(line, "/exit") == 0) {
      break;
    } else if (strcmp(line, "/help") == 0) {
      print_help_commands();
    } else if (strncmp(line, "/title ", 7) == 0) {
      mutex_lock(&g_lock);
      strncpy(g_cfg.title, line + 7, sizeof(g_cfg.title) - 1);
      g_cfg.title[sizeof(g_cfg.title) - 1] = '\0';
      mutex_unlock(&g_lock);
      log_line("INFO", "Title updated: %s", g_cfg.title);
      firebase_publish_state(true);
    } else if (strncmp(line, "/cat ", 5) == 0) {
      mutex_lock(&g_lock);
      strncpy(g_cfg.category, line + 5, sizeof(g_cfg.category) - 1);
      g_cfg.category[sizeof(g_cfg.category) - 1] = '\0';
      mutex_unlock(&g_lock);
      log_line("INFO", "Category updated: %s", g_cfg.category);
      firebase_publish_state(true);
    } else if (strcmp(line, "/clip") == 0 || strncmp(line, "/clip ", 6) == 0) {
      const char *ct = (strlen(line) > 6) ? (line + 6) : "";
      record_clip(ct);
    } else if (strcmp(line, "/clear") == 0) {
      char path[128];
      snprintf(path, sizeof(path), "streams/chat/%s.json", g_cfg.channel);
      firebase_request("DELETE", path, NULL, NULL, 0);
      log_line("CHAT", "Cleared channel chat.");
    } else if (strcmp(line, "/status") == 0) {
      int64_t up = (now_ms() - g_started_at_ms) / 1000;
      log_line("STATUS", "channel=%s | uptime=%llds | viewers=%d | segments=%d | uploaded=%d | clips=%d | url=%s",
               g_cfg.channel, (long long)up, g_viewer_count, count_hls_segments(), g_uploaded_segs, g_clip_count,
               g_cfg.public_url[0] ? g_cfg.public_url : "(waiting)");
    } else {
      const char *msg = (strncmp(line, "/say ", 5) == 0) ? (line + 5) : line;
      firebase_send_chat(msg);
      log_line("YOU", "%s: %s", g_cfg.streamer, msg);
    }
  }

  log_line("EXIT", "Going offline and cleaning up...");
  initiate_shutdown();
  firebase_publish_state(false);
  if (g_cfg.use_server) {
    server_delete_file(g_cfg.channel, "stream.m3u8");
  }
  stop_ffmpeg();
  stop_cloudflared();

#ifdef _WIN32
  WaitForSingleObject(th_http, 1500);
  CloseHandle(th_http);
  WaitForSingleObject(th_sync, 1500);
  CloseHandle(th_sync);
  if (has_push_thread) {
    WaitForSingleObject(th_push, 2000);
    CloseHandle(th_push);
  }
  if (has_tunnel_thread) {
    WaitForSingleObject(th_tunnel, 1500);
    CloseHandle(th_tunnel);
  }
  WSACleanup();
#else
  pthread_join(th_http, NULL);
  pthread_join(th_sync, NULL);
  if (has_push_thread) pthread_join(th_push, NULL);
  if (has_tunnel_thread) pthread_join(th_tunnel, NULL);
#endif

  mutex_destroy(&g_lock);
  log_line("EXIT", "Stream stopped cleanly.");
  return 0;
}
