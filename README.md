# HTTP/1.1 Server from Scratch

[![CI](https://github.com/harshitgit2008-ctrl/HTTP-Server-from-SCRATCH/actions/workflows/ci.yml/badge.svg)](https://github.com/harshitgit2008-ctrl/HTTP-Server-from-SCRATCH/actions/workflows/ci.yml)

An HTTP/1.1 server built directly on raw Python TCP sockets (`socket`, `selectors`, `concurrent.futures`, `multiprocessing`, `ssl`, `gzip`) with zero external dependencies and no web frameworks (no Flask, FastAPI, or `http.server`).

## Features

- TCP socket binding (`SO_REUSEADDR`) and raw `\r\n\r\n` HTTP/1.1 request framing
- Persistent `Keep-Alive` loops (up to 100 requests or 30s idle timeout) and `Connection: close`
- Concurrent connections via two interchangeable engines (`--mode threadpool` or `--mode selector`), plus multi-process socket sharing (`--processes N`)
- `Accept-Encoding` negotiation (respecting `;q=` quality weights and skipping `q=0`) with `gzip` response compression
- File serving, uploads, and deletion under `--directory` with path-traversal protection (`403`)
- Web MIME types (`.html`, `.css`, `.js`, `.json`, `.svg`, `.png`, `.jpg`, `.ico`) and `application/octet-stream` fallback
- `ETag`, `Last-Modified`, `If-None-Match` / `If-Modified-Since` (`304 Not Modified`), `HEAD`, and `Range` byte slices (`206 Partial Content` / `416`)
- `64`-entry LRU cache (with cached pre-compressed gzip variant) for files up to `1 MB`, and `sendfile()` / `64 KB` streaming for files over `1 MB`
- `Transfer-Encoding: chunked` request decoding, chunked `/stream` responses, and `Expect: 100-continue`
- RFC 9112 `Host` enforcement (`400`), `16 KB` header limit (`431`), `10 MB` body limit (`413`), `10s` Slowloris header-read timeout, security headers (`X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`), sliding-window per-IP rate limiting (`429`), optional `--auth-token` (`401`), and optional HTTPS/TLS (`--tls-cert`, `--tls-key`)
- Built-in local inspector UI (`GET /dashboard`, or `GET /` from a browser) updated live over RFC 6455 WebSockets (`GET /ws` -> `101 Switching Protocols`)

## Quick Start

Start the server (single process keeps unified telemetry in the WebSocket UI):

```bash
python server.py --port 4221 --directory ./files --mode selector --access-log
```

Open `http://127.0.0.1:4221` in a browser for the inspector UI, or test from a terminal with `curl`:

```bash
# Basic routing, echo body, and header inspection
curl -i http://127.0.0.1:4221/
curl -i http://127.0.0.1:4221/echo/hello-world
curl -i -H "User-Agent: test-client/1.0" http://127.0.0.1:4221/user-agent

# File upload, download, byte range, and deletion
curl -i -X POST -d "hello file world" http://127.0.0.1:4221/files/notes.txt
curl -i http://127.0.0.1:4221/files/notes.txt
curl -i -H "Range: bytes=0-4" http://127.0.0.1:4221/files/notes.txt
curl -i -X DELETE http://127.0.0.1:4221/files/notes.txt

# Gzip compression and persistent keep-alive connection reuse
curl -i --compressed -H "Accept-Encoding: br, gzip" http://127.0.0.1:4221/echo/compress-me
curl -v http://127.0.0.1:4221/echo/first http://127.0.0.1:4221/echo/second
```

*(On Windows PowerShell, use `curl.exe` instead of `curl`.)*

## Routes

| Method | Path | Behavior |
|---|---|---|
| `GET`, `HEAD` | `/` | `200 OK` (serves Inspector HTML when `Accept: text/html` is sent) |
| `GET`, `HEAD` | `/dashboard` | Serves the Inspector UI |
| `GET`, `POST` | `/app` | Server-rendered HTML notes web app (`303` redirect on `POST`) |
| `GET`, `HEAD` | `/ws` | Upgrades to RFC 6455 WebSocket (`101 Switching Protocols`) for live stats |
| `GET`, `HEAD` | `/echo/<text>` | Returns `<text>` as `text/plain` (supports `gzip`) |
| `GET`, `HEAD` | `/user-agent` | Echoes the request `User-Agent` header |
| `GET`, `HEAD` | `/files/` | Serves `index.html` if present, or an HTML directory listing |
| `GET`, `HEAD` | `/files/<name>` | Downloads file (`200`, `206` for `Range`, `304` on matching cache headers) |
| `POST` | `/files/<name>` | Saves request body to `--directory` (`201 Created`) |
| `DELETE` | `/files/<name>` | Deletes file from `--directory` (`200 OK` JSON) |
| `GET`, `POST` | `/api/notes` | RESTful JSON list & create (`201 Created`) |
| `GET`, `PUT`, `DELETE` | `/api/notes/<id>` | RESTful JSON read, update, and delete |
| `GET`, `HEAD` | `/stream` | Streams sample chunks with `Transfer-Encoding: chunked` |
| `GET`, `HEAD` | `/api/stats` | Returns JSON server metrics |
| `GET`, `HEAD` | `/api/files` | Returns JSON file list in `--directory` |

## CLI Flags

| Flag | Default | Description |
|---|---|---|
| `--host` | `0.0.0.0` | Address to bind |
| `--port` | `4221` | TCP port to listen on |
| `--directory` | temp dir | Root directory for `/files/<name>` |
| `--mode` | `threadpool` | `threadpool` or single-thread `selector` event loop |
| `--workers` | `64` | Max threads in `threadpool` mode |
| `--processes` | `1` | Number of worker processes sharing the listening socket |
| `--rate-limit` | `0` | Max requests per second per IP (`0` disables) |
| `--tls-cert`, `--tls-key` | `None` | PEM certificate and key paths for HTTPS |
| `--access-log` | `False` | Print request logs to stdout |
| `--auth-token` | `None` | Require `Authorization: Bearer` or `X-API-Key` on write routes (`401`) |

## Tests & Benchmark

```bash
python -m unittest test_server.py -v
python demo.py
```

`test_server.py` runs 39 tests covering all HTTP/1.1 stages, `ThreadPoolExecutor` and `selectors` engines, static index serving, RESTful `/api/notes` CRUD, `/app` HTML form web app, large-file streaming (`1.3 MB`), WebSocket `101` frames, rate limiting, bearer auth, security headers, multi-process workers, and TLS.

## Files

- `server.py` - Socket server, HTTP/1.1 & WebSocket parser, cache, rate limiter, and engines
- `dashboard.py` - Built-in HTML/JS diagnostic page
- `test_server.py` - 39-test suite
- `demo.py` - End-to-end walkthrough and concurrency benchmark
- `.github/workflows/ci.yml` - Automated test workflow on Linux and Windows
- `LICENSE` - MIT License
