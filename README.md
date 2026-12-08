# Build Your Own HTTP/1.1 Server (PromptWars Project)

A pure-Python HTTP/1.1 server built from scratch using only the Python standard library (`socket`, `selectors`, `concurrent.futures`, `threading`, `ssl`, `gzip`), paired with a **built-in live Web Control Center GUI**, production scaling & security features, an automated 26-test suite, a concurrency benchmark demo, and an 11-slide PowerPoint presentation (`HTTP_Server_PromptWars.pptx`).

## Implemented Core Stages (1–13)

| # | Category | Stage | Implementation |
|---|---|---|---|
| 1 | Core | Bind to a port (`4221`) | `HttpServer.start()` with `SO_REUSEADDR` |
| 2 | Core | Respond with `200 OK` | `GET /` -> `HTTP/1.1 200 OK\r\n\r\n` |
| 3 | Core | Extract URL path | `try_parse_request_from_buffer()` + `route_request()` (`404 Not Found`) |
| 4 | Core | Respond with body | `GET /echo/<str>` -> `text/plain` + `Content-Length` |
| 5 | Core | Read header | `GET /user-agent` -> case-insensitive header lookup |
| 6 | Concurrency | Concurrent connections | Bounded `ThreadPoolExecutor` or `selectors` event loop |
| 7 | Files | Return a file | `GET /files/<filename>` with `--directory` |
| 8 | Files | Read request body | `POST /files/<filename>` (`Content-Length` & `chunked`) -> `201 Created` |
| 9 | Compression | Compression headers | Inspects `Accept-Encoding`, omits unsupported encodings |
| 10 | Compression | Multiple compression schemes | Parses comma-separated `Accept-Encoding` and selects `gzip` |
| 11 | Compression | Gzip compression | `gzip.compress()` + `Content-Encoding: gzip` + compressed `Content-Length` |
| 12 | Persistent | Persistent connections | Keep-alive loop + `Keep-Alive` header + `Connection: close` |
| 13 | Persistent | Concurrent persistent connections | Isolated per-socket buffers across concurrent clients |

## Standout GUI & Production Scaling Upgrades

- **Built-In Live Web Dashboard (`dashboard.py`)**: Open `http://127.0.0.1:4221` in any browser (or `/dashboard`) to inspect live `/api/stats` telemetry, test `/echo` + gzip byte savings, upload/download files with `Range: bytes=0-9`, and fire a 15-request concurrency burst.
- **Dual Concurrency Engines (`--mode`)**:
  - `threadpool` (default): Bounded `ThreadPoolExecutor` (`--workers 64`).
  - `selector`: Single-thread non-blocking `selectors.DefaultSelector` event loop.
- **Static Web Site MIME Types**: `.html`, `.css`, `.js`, `.json`, `.svg`, `.png`, `.jpg`, `.ico` served with proper `Content-Type` headers.
- **HTTP/1.1 Performance & Caching**: `HEAD` method, `ETag` + `If-None-Match` (`304 Not Modified`), bounded `OrderedDict` LRU file cache with `mtime_ns` invalidation, and `Range` (`206 Partial Content` / `416`).
- **Security & Hardening**: Header limit (`431`), body limit (`413`), sliding-window IP rate limiter (`--rate-limit`, returns `429`), path-traversal guard (`403`), and optional HTTPS/TLS (`--tls-cert`, `--tls-key`).

## Quick Start

```powershell
# 1. Start the server and open the live GUI at http://127.0.0.1:4221
python server.py --port 4221 --mode selector

# 2. Run all 26 automated tests (both engines, compression, range, rate limit, TLS)
python -m unittest test_server.py -v

# 3. Run the live demo & ThreadPool vs Selectors benchmark
python demo.py
```
