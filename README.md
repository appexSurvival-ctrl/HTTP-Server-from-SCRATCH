# HTTP/1.1 Server from Scratch

An HTTP/1.1 server written in Python using only the standard library (`socket`, `selectors`, `concurrent.futures`, `ssl`, `gzip`). No web frameworks like Flask, FastAPI, or `http.server` are used.

## What It Supports

- **Core HTTP/1.1 routing:** `GET /`, `GET /echo/<text>`, `GET /user-agent`, and `404 Not Found` for unknown paths.
- **Persistent and concurrent connections:** Keeps TCP connections open across sequential requests until `Connection: close` (or the 100-request cap), and handles multiple clients concurrently.
- **File serving, uploads, and deletion (`--directory`):**
  - `GET /files/<name>` returns files with `ETag`, `Last-Modified`, `Accept-Ranges: bytes`, and proper web MIME types for `.html`, `.css`, `.js`, `.json`, `.svg`, `.png`, `.jpg`, `.ico` (`.txt` and unknown files use `application/octet-stream`).
  - `POST /files/<name>` accepts `Content-Length` and `Transfer-Encoding: chunked` bodies and supports `Expect: 100-continue`.
  - `DELETE /files/<name>` removes files safely inside `--directory` (path traversal like `../` returns `403`).
- **Compression:** Parses `Accept-Encoding` quality values (skipping `gzip;q=0`), compresses responses with `gzip`, caches the compressed bytes for static files, and skips redundant compression on already-compressed images.
- **Byte ranges & conditional caching:** Supports `Range` (`206 Partial Content` / `416`), `If-None-Match`, and `If-Modified-Since` (`304 Not Modified`).
- **Two concurrency engines (`--mode`) + multi-core workers (`--processes`):**
  - `threadpool`: Bounded `ThreadPoolExecutor` (`--workers 64`).
  - `selector`: Single-thread non-blocking I/O loop using `selectors.DefaultSelector` (including non-blocking TLS handshakes).
  - `--processes N`: Shares one bound listening socket across `N` OS worker processes (`MultiProcessHttpServer`).
- **Large file streaming & caching:** Files over `1 MB` stream via `socket.sendfile()` (or `64 KB` chunks over TLS / `selector`), while smaller files use a `64`-entry LRU cache with `ETag`, `Last-Modified`, `304`, and `Range` (`206`).
- **Hardening:** Enforces `Host` headers on HTTP/1.1 (`400`), caps header (`16 KB`) and body (`10 MB`) sizes (`431`/`413`), optional per-IP rate limiting (`--rate-limit`), and optional HTTPS (`--tls-cert`, `--tls-key`).
- **Built-in Web Inspector (`dashboard.py`) + WebSocket (`GET /ws`):** Opening `http://127.0.0.1:4221` in a browser connects over RFC 6455 WebSockets (`101 Switching Protocols`) for instant telemetry push updates backed by `/api/stats`, `/api/files`, and `/stream`.

## Running Locally

```powershell
# Start the server with 2 selector worker processes and open http://127.0.0.1:4221
python server.py --port 4221 --mode selector --processes 2

# Run the automated test suite (36 tests across both engines, WebSockets, streaming, multi-process, TLS)
python -m unittest test_server.py -v

# Run the interactive CLI walkthrough and engine benchmark
python demo.py
```

## Project Layout

- `server.py` - Socket listener, HTTP/1.1 parser, router, file cache, rate limiter, and dual I/O engines
- `dashboard.py` - Self-contained HTML/CSS/JS inspector UI
- `test_server.py` - 36 unit and integration tests
- `demo.py` - Scripted walkthrough and `threadpool` vs `selector` benchmark
