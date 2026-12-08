"""Scaled HTTP/1.1 Server built from scratch with Python's standard library.

Supports all 13 core HTTP/1.1 stages plus production scaling upgrades:
  - Dual concurrency engines: bounded ThreadPoolExecutor OR single-thread selectors event loop
  - Built-in live Web Dashboard (GET / with browser Accept: text/html, or GET /dashboard)
  - Live JSON telemetry API (GET /api/stats)
  - Static web asset MIME types (.html, .css, .js, .json, .svg, .png, .jpg, .ico)
  - HEAD method, ETag + 304 Not Modified, Byte-Range 206 Partial Content / 416
  - In-memory LRU file cache with mtime invalidation
  - Transfer-Encoding: chunked request body decoding
  - Security & hardening: header/body limits (431/413), sliding-window rate limiter (429),
    path-traversal guard (403), Keep-Alive limits, and optional TLS/HTTPS (--tls-cert/--tls-key)
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import selectors
import socket
import ssl
import tempfile
import threading
import time
from collections import OrderedDict, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional, Tuple
from urllib.parse import unquote

from dashboard import DASHBOARD_HTML


DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 4221
BUFFER_SIZE = 4096
SOCKET_TIMEOUT_SECONDS = 30.0
MAX_HEADER_BYTES = 16 * 1024
MAX_BODY_BYTES = 10 * 1024 * 1024
MAX_KEEPALIVE_REQUESTS = 100
CACHE_MAX_ENTRIES = 64
CACHE_MAX_FILE_BYTES = 1024 * 1024

STATUS_REASONS = {
    200: "OK",
    201: "Created",
    206: "Partial Content",
    304: "Not Modified",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    413: "Payload Too Large",
    416: "Range Not Satisfiable",
    429: "Too Many Requests",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
}

WEB_MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".ico": "image/x-icon",
}


class HttpProtocolError(Exception):
    """Raised when an incoming HTTP request violates protocol or size limits."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


@dataclass
class HttpRequest:
    method: str
    target: str
    version: str
    headers: Dict[str, str]
    body: bytes


@dataclass
class HttpResponseData:
    status_code: int
    body: bytes = b""
    content_type: Optional[str] = None
    extra_headers: List[Tuple[str, str]] = field(default_factory=list)
    is_head: bool = False


class ServerMetrics:
    """Thread-safe telemetry collector exposed via GET /api/stats."""

    def __init__(self, mode: str, tls_enabled: bool) -> None:
        self._lock = threading.Lock()
        self.mode = mode
        self.tls = tls_enabled
        self.total_connections = 0
        self.active_connections = 0
        self.total_requests = 0
        self.keepalive_reuses = 0
        self.gzip_responses = 0
        self.gzip_bytes_saved = 0
        self.cache_hits = 0
        self.recent_requests: Deque[Dict[str, Any]] = deque(maxlen=25)

    def on_connect(self) -> None:
        with self._lock:
            self.total_connections += 1
            self.active_connections += 1

    def on_disconnect(self) -> None:
        with self._lock:
            self.active_connections = max(0, self.active_connections - 1)

    def on_request(
        self,
        method: str,
        path: str,
        status: int,
        client_ip: str,
        reused_socket: bool,
        gzip_saved: int = 0,
    ) -> None:
        with self._lock:
            self.total_requests += 1
            if reused_socket:
                self.keepalive_reuses += 1
            if gzip_saved > 0:
                self.gzip_responses += 1
                self.gzip_bytes_saved += gzip_saved
            self.recent_requests.append(
                {"method": method, "path": path, "status": status, "client": client_ip}
            )

    def on_cache_hit(self) -> None:
        with self._lock:
            self.cache_hits += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "mode": self.mode,
                "tls": self.tls,
                "total_connections": self.total_connections,
                "active_connections": self.active_connections,
                "total_requests": self.total_requests,
                "keepalive_reuses": self.keepalive_reuses,
                "gzip_responses": self.gzip_responses,
                "gzip_bytes_saved": self.gzip_bytes_saved,
                "cache_hits": self.cache_hits,
                "recent_requests": list(self.recent_requests),
            }


class FileCache:
    """Thread-safe bounded LRU cache for static files with mtime validation."""

    def __init__(self, max_entries: int = CACHE_MAX_ENTRIES) -> None:
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._store: OrderedDict[Path, Tuple[int, int, bytes, str]] = OrderedDict()

    def get_or_load(self, path: Path) -> Tuple[bytes, str, bool]:
        stat = path.stat()
        key = path
        with self._lock:
            cached = self._store.get(key)
            if cached is not None and cached[0] == stat.st_mtime_ns and cached[1] == stat.st_size:
                self._store.move_to_end(key)
                return cached[2], cached[3], True

        data = path.read_bytes()
        etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
        if len(data) <= CACHE_MAX_FILE_BYTES:
            with self._lock:
                self._store[key] = (stat.st_mtime_ns, stat.st_size, data, etag)
                self._store.move_to_end(key)
                if len(self._store) > self._max_entries:
                    self._store.popitem(last=False)
        return data, etag, False

    def invalidate(self, path: Path) -> None:
        with self._lock:
            self._store.pop(path, None)


class RateLimiter:
    """Thread-safe per-IP sliding-window rate limiter."""

    def __init__(self, max_per_second: int = 0) -> None:
        self._max = max_per_second
        self._lock = threading.Lock()
        self._hits: Dict[str, Deque[float]] = defaultdict(deque)

    def allow(self, client_ip: str) -> bool:
        if self._max <= 0:
            return True
        now = time.monotonic()
        cutoff = now - 1.0
        with self._lock:
            q = self._hits[client_ip]
            while q and q[0] < cutoff:
                q.popleft()
            if len(q) >= self._max:
                return False
            q.append(now)
            return True


def _decode_chunked_from_buffer(buf: bytearray) -> Optional[Tuple[bytes, int]]:
    """Try decoding a Transfer-Encoding: chunked body from buf.

    Returns (decoded_bytes, consumed_len) if complete, or None if more bytes needed.
    """
    pos = 0
    out = bytearray()
    while True:
        crlf = buf.find(b"\r\n", pos)
        if crlf == -1:
            return None
        size_line = bytes(buf[pos:crlf]).decode("ascii", errors="strict").split(";", 1)[0].strip()
        try:
            chunk_size = int(size_line, 16)
        except ValueError as exc:
            raise HttpProtocolError(400, "Invalid chunked size") from exc

        pos = crlf + 2
        if chunk_size == 0:
            if len(buf) < pos + 2:
                return None
            if buf[pos : pos + 2] == b"\r\n":
                return bytes(out), pos + 2
            trailer_end = buf.find(b"\r\n\r\n", pos)
            if trailer_end == -1:
                return None
            return bytes(out), trailer_end + 4

        if len(out) + chunk_size > MAX_BODY_BYTES:
            raise HttpProtocolError(413, "Payload Too Large")
        if len(buf) < pos + chunk_size + 2:
            return None
        out.extend(buf[pos : pos + chunk_size])
        if buf[pos + chunk_size : pos + chunk_size + 2] != b"\r\n":
            raise HttpProtocolError(400, "Malformed chunk terminator")
        pos += chunk_size + 2


def try_parse_request_from_buffer(buf: bytearray) -> Optional[HttpRequest]:
    """Attempt to parse one full HTTP/1.1 request from buf, consuming bytes on success.

    Returns None when more socket bytes are needed. Raises HttpProtocolError on invalid input.
    """
    head_end = buf.find(b"\r\n\r\n")
    if head_end == -1:
        if len(buf) > MAX_HEADER_BYTES:
            raise HttpProtocolError(431, "Request Header Fields Too Large")
        return None
    if head_end > MAX_HEADER_BYTES:
        raise HttpProtocolError(431, "Request Header Fields Too Large")

    raw_head = bytes(buf[:head_end])
    body_start = head_end + 4

    lines = raw_head.split(b"\r\n")
    if not lines or not lines[0]:
        raise HttpProtocolError(400, "Empty request line")

    try:
        request_line = lines[0].decode("ascii")
    except UnicodeDecodeError as exc:
        raise HttpProtocolError(400, "Non-ASCII request line") from exc

    parts = request_line.split(" ")
    if len(parts) != 3:
        raise HttpProtocolError(400, f"Malformed request line: {request_line!r}")

    method, target, version = parts
    headers: Dict[str, str] = {}
    for line_bytes in lines[1:]:
        if not line_bytes:
            continue
        line = line_bytes.decode("latin-1")
        if ":" not in line:
            continue
        name, value = line.split(":", 1)
        key = name.strip().lower()
        val = value.strip()
        headers[key] = f"{headers[key]}, {val}" if key in headers else val

    transfer_encoding = headers.get("transfer-encoding", "").lower()
    if "chunked" in transfer_encoding:
        chunked_view = bytearray(buf[body_start:])
        decoded = _decode_chunked_from_buffer(chunked_view)
        if decoded is None:
            return None
        body, consumed = decoded
        del buf[: body_start + consumed]
    else:
        content_length = 0
        if "content-length" in headers:
            try:
                content_length = int(headers["content-length"])
            except ValueError as exc:
                raise HttpProtocolError(400, "Invalid Content-Length") from exc
            if content_length < 0:
                raise HttpProtocolError(400, "Negative Content-Length")
            if content_length > MAX_BODY_BYTES:
                raise HttpProtocolError(413, "Payload Too Large")

        if len(buf) < body_start + content_length:
            return None
        body = bytes(buf[body_start : body_start + content_length])
        del buf[: body_start + content_length]

    return HttpRequest(
        method=method.upper(),
        target=target,
        version=version,
        headers=headers,
        body=body,
    )


def parse_request_blocking(conn: socket.socket, buf: bytearray) -> Optional[HttpRequest]:
    """Read from a blocking socket until one complete HttpRequest is parsed or EOF."""
    while True:
        req = try_parse_request_from_buffer(buf)
        if req is not None:
            return req
        chunk = conn.recv(BUFFER_SIZE)
        if not chunk:
            if not buf:
                return None
            raise HttpProtocolError(400, "Incomplete HTTP request before EOF")
        buf.extend(chunk)


def select_encoding(accept_encoding: Optional[str]) -> Optional[str]:
    """Select the first supported compression scheme from Accept-Encoding."""
    if not accept_encoding:
        return None
    for raw_item in accept_encoding.split(","):
        scheme = raw_item.split(";", 1)[0].strip().lower()
        if scheme == "gzip":
            return "gzip"
    return None


def build_response(
    resp: HttpResponseData,
    accept_encoding: Optional[str] = None,
    close_connection: bool = False,
) -> Tuple[bytes, int]:
    """Serialize an HttpResponseData into wire bytes and return (raw_bytes, gzip_bytes_saved)."""
    reason = STATUS_REASONS.get(resp.status_code, "Unknown")
    headers: List[Tuple[str, str]] = list(resp.extra_headers)
    payload = resp.body
    gzip_saved = 0

    encoding = select_encoding(accept_encoding)
    if encoding == "gzip" and (resp.body or resp.content_type is not None) and resp.status_code != 304:
        compressed = gzip.compress(resp.body)
        gzip_saved = max(0, len(resp.body) - len(compressed))
        payload = compressed
        headers.append(("Content-Encoding", "gzip"))

    if resp.content_type is not None:
        headers.append(("Content-Type", resp.content_type))

    if payload or resp.content_type is not None:
        headers.append(("Content-Length", str(len(payload))))

    if close_connection:
        headers.append(("Connection", "close"))
    else:
        headers.append(("Keep-Alive", f"timeout={int(SOCKET_TIMEOUT_SECONDS)}, max={MAX_KEEPALIVE_REQUESTS}"))

    status_line = f"HTTP/1.1 {resp.status_code} {reason}\r\n"
    header_lines = "".join(f"{k}: {v}\r\n" for k, v in headers)
    head = (status_line + header_lines + "\r\n").encode("ascii")
    wire_body = b"" if resp.is_head else payload
    return head + wire_body, gzip_saved


def resolve_safe_path(base_dir: Path, filename: str) -> Optional[Path]:
    """Resolve a filename safely within base_dir, preventing directory traversal."""
    if not filename:
        return None
    resolved_base = base_dir.resolve()
    candidate = (resolved_base / filename).resolve()
    try:
        candidate.relative_to(resolved_base)
    except ValueError:
        return None
    return candidate


def detect_mime_type(file_path: Path) -> str:
    """Return web MIME type for web assets, defaulting to application/octet-stream."""
    return WEB_MIME_TYPES.get(file_path.suffix.lower(), "application/octet-stream")


def parse_byte_range(range_header: str, total_size: int) -> Optional[Tuple[int, int]]:
    """Parse single HTTP Range header (e.g. 'bytes=0-9'). Returns (start, end) inclusive."""
    if not range_header.lower().startswith("bytes="):
        return None
    spec = range_header[6:].split(",", 1)[0].strip()
    if "-" not in spec:
        return None
    start_s, end_s = spec.split("-", 1)
    if total_size <= 0:
        return None

    try:
        if start_s == "":
            suffix_len = int(end_s)
            if suffix_len <= 0:
                return None
            start = max(0, total_size - suffix_len)
            end = total_size - 1
        else:
            start = int(start_s)
            end = int(end_s) if end_s else total_size - 1
    except ValueError:
        return None

    if start < 0 or start >= total_size or end < start:
        return None
    return start, min(end, total_size - 1)


def route_request(
    request: HttpRequest,
    files_dir: Optional[Path],
    cache: FileCache,
    metrics: ServerMetrics,
) -> HttpResponseData:
    """Route an HttpRequest to the appropriate handler."""
    path = request.target.split("?", 1)[0]
    method = request.method
    is_head = method == "HEAD"
    effective_method = "GET" if is_head else method

    if path == "/":
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        if "text/html" in request.headers.get("accept", "").lower():
            return HttpResponseData(200, DASHBOARD_HTML.encode("utf-8"), "text/html; charset=utf-8", is_head=is_head)
        return HttpResponseData(200, is_head=is_head)

    if path in ("/dashboard", "/ui"):
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        return HttpResponseData(200, DASHBOARD_HTML.encode("utf-8"), "text/html; charset=utf-8", is_head=is_head)

    if path == "/api/stats":
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        payload = json.dumps(metrics.snapshot()).encode("utf-8")
        return HttpResponseData(200, payload, "application/json; charset=utf-8", is_head=is_head)

    if path.startswith("/echo/"):
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        echo_text = unquote(path[len("/echo/") :])
        return HttpResponseData(200, echo_text.encode("utf-8"), "text/plain", is_head=is_head)

    if path == "/user-agent":
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        user_agent = request.headers.get("user-agent", "")
        return HttpResponseData(200, user_agent.encode("utf-8"), "text/plain", is_head=is_head)

    if path.startswith("/files/"):
        if files_dir is None:
            return HttpResponseData(404, is_head=is_head)
        filename = unquote(path[len("/files/") :])
        file_path = resolve_safe_path(files_dir, filename)
        if file_path is None:
            return HttpResponseData(403, is_head=is_head)

        if effective_method == "GET":
            if not file_path.is_file():
                return HttpResponseData(404, is_head=is_head)
            data, etag, hit = cache.get_or_load(file_path)
            if hit:
                metrics.on_cache_hit()

            mime_type = detect_mime_type(file_path)
            if request.headers.get("if-none-match") == etag:
                return HttpResponseData(304, extra_headers=[("ETag", etag)], is_head=is_head)

            base_headers = [("ETag", etag), ("Accept-Ranges", "bytes")]
            if "range" in request.headers:
                byte_range = parse_byte_range(request.headers["range"], len(data))
                if byte_range is None:
                    return HttpResponseData(
                        416,
                        extra_headers=[("Content-Range", f"bytes */{len(data)}")],
                        is_head=is_head,
                    )
                start, end = byte_range
                sliced = data[start : end + 1]
                return HttpResponseData(
                    206,
                    sliced,
                    mime_type,
                    extra_headers=base_headers + [("Content-Range", f"bytes {start}-{end}/{len(data)}")],
                    is_head=is_head,
                )
            return HttpResponseData(200, data, mime_type, extra_headers=base_headers, is_head=is_head)

        if method == "POST":
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_bytes(request.body)
            cache.invalidate(file_path)
            return HttpResponseData(201)

        return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD, POST")])

    return HttpResponseData(404, is_head=is_head)


def should_close_connection(request: HttpRequest, requests_handled: int) -> bool:
    """Determine whether the TCP connection should close after this response."""
    if requests_handled >= MAX_KEEPALIVE_REQUESTS:
        return True
    conn_header = request.headers.get("connection", "").lower()
    tokens = [token.strip() for token in conn_header.split(",") if token.strip()]
    if "close" in tokens:
        return True
    if request.version == "HTTP/1.0" and "keep-alive" not in tokens:
        return True
    return False


def process_request(
    request: HttpRequest,
    client_ip: str,
    requests_on_socket: int,
    files_dir: Optional[Path],
    cache: FileCache,
    metrics: ServerMetrics,
    rate_limiter: RateLimiter,
) -> Tuple[bytes, bool]:
    """Process one parsed HttpRequest through rate limiter, router, and serializer."""
    path = request.target.split("?", 1)[0]
    if not rate_limiter.allow(client_ip):
        resp_data = HttpResponseData(
            429,
            b"Too Many Requests",
            "text/plain",
            extra_headers=[("Retry-After", "1")],
        )
        raw_resp, _ = build_response(resp_data, close_connection=True)
        metrics.on_request(request.method, path, 429, client_ip, requests_on_socket > 0)
        return raw_resp, True

    close_conn = should_close_connection(request, requests_on_socket + 1)
    resp_data = route_request(request, files_dir, cache, metrics)
    raw_resp, gzip_saved = build_response(
        resp_data,
        accept_encoding=request.headers.get("accept-encoding"),
        close_connection=close_conn,
    )
    metrics.on_request(
        request.method,
        path,
        resp_data.status_code,
        client_ip,
        reused_socket=(requests_on_socket > 0),
        gzip_saved=gzip_saved,
    )
    return raw_resp, close_conn


class _SelectorClientState:
    """Per-connection non-blocking state for selectors event-loop mode."""

    def __init__(self, conn: socket.socket, client_ip: str) -> None:
        self.conn = conn
        self.client_ip = client_ip
        self.in_buf = bytearray()
        self.out_buf = bytearray()
        self.requests_handled = 0
        self.close_after_write = False
        self.last_active = time.monotonic()


class HttpServer:
    """Scalable HTTP/1.1 server supporting ThreadPoolExecutor or selectors event-loop engines."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        directory: Optional[str | Path] = None,
        mode: str = "threadpool",
        max_workers: int = 64,
        rate_limit: int = 0,
        tls_cert: Optional[str | Path] = None,
        tls_key: Optional[str | Path] = None,
    ) -> None:
        if mode not in ("threadpool", "selector"):
            raise ValueError("mode must be 'threadpool' or 'selector'")

        self.host = host
        self.port = port
        self.files_dir = Path(directory) if directory else None
        self.mode = mode
        self.max_workers = max_workers
        self.rate_limiter = RateLimiter(rate_limit)
        self.cache = FileCache()
        self.ssl_context: Optional[ssl.SSLContext] = None
        if tls_cert and tls_key:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(certfile=str(tls_cert), keyfile=str(tls_key))
            self.ssl_context = ctx

        self.metrics = ServerMetrics(mode=mode, tls_enabled=self.ssl_context is not None)
        self._server_socket: Optional[socket.socket] = None
        self._running = threading.Event()
        self._loop_thread: Optional[threading.Thread] = None
        self._executor: Optional[ThreadPoolExecutor] = None

    def start(self) -> int:
        """Bind, listen, and launch the chosen concurrency engine."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(512)
        self._server_socket = srv
        self.port = srv.getsockname()[1]
        self._running.set()

        if self.mode == "threadpool":
            srv.settimeout(0.5)
            self._executor = ThreadPoolExecutor(max_workers=self.max_workers)
            self._loop_thread = threading.Thread(target=self._threadpool_accept_loop, daemon=True)
        else:
            srv.setblocking(False)
            self._loop_thread = threading.Thread(target=self._selector_loop, daemon=True)

        self._loop_thread.start()
        return self.port

    def _threadpool_accept_loop(self) -> None:
        assert self._server_socket is not None
        assert self._executor is not None
        while self._running.is_set():
            try:
                conn, addr = self._server_socket.accept()
            except (TimeoutError, socket.timeout):
                continue
            except OSError:
                break

            try:
                self._executor.submit(self._handle_blocking_client, conn, addr[0])
            except RuntimeError:
                conn.close()
                break

    def _handle_blocking_client(self, raw_conn: socket.socket, client_ip: str) -> None:
        self.metrics.on_connect()
        conn: socket.socket = raw_conn
        buf = bytearray()
        requests_handled = 0
        try:
            conn.settimeout(SOCKET_TIMEOUT_SECONDS)
            if self.ssl_context is not None:
                conn = self.ssl_context.wrap_socket(raw_conn, server_side=True)
                conn.settimeout(SOCKET_TIMEOUT_SECONDS)

            while self._running.is_set():
                try:
                    request = parse_request_blocking(conn, buf)
                except HttpProtocolError as exc:
                    err_bytes, _ = build_response(
                        HttpResponseData(exc.status_code, exc.message.encode("utf-8"), "text/plain"),
                        close_connection=True,
                    )
                    conn.sendall(err_bytes)
                    break
                except (TimeoutError, socket.timeout, ConnectionResetError, EOFError, ssl.SSLError, OSError):
                    break

                if request is None:
                    break

                raw_resp, close_conn = process_request(
                    request, client_ip, requests_handled, self.files_dir, self.cache, self.metrics, self.rate_limiter
                )
                conn.sendall(raw_resp)
                requests_handled += 1
                if close_conn:
                    break
        except (ssl.SSLError, OSError):
            pass
        finally:
            self.metrics.on_disconnect()
            try:
                conn.close()
            except OSError:
                pass

    def _selector_loop(self) -> None:
        srv = self._server_socket
        if srv is None:
            return
        sel = selectors.DefaultSelector()
        sel.register(srv, selectors.EVENT_READ, data=None)
        states: Dict[socket.socket, _SelectorClientState] = {}

        try:
            while self._running.is_set():
                try:
                    events = sel.select(timeout=0.5)
                except OSError:
                    break
                now = time.monotonic()

                for key, mask in events:
                    if key.data is None:
                        self._selector_accept(sel, srv, states)
                    else:
                        state: _SelectorClientState = key.data
                        if mask & selectors.EVENT_READ:
                            self._selector_read(sel, states, state)
                        if state.conn in states and (mask & selectors.EVENT_WRITE):
                            self._selector_write(sel, states, state)

                for sock in list(states.keys()):
                    st = states[sock]
                    if now - st.last_active > SOCKET_TIMEOUT_SECONDS:
                        self._selector_close(sel, states, st)
        finally:
            for st in list(states.values()):
                self._selector_close(sel, states, st)
            sel.close()

    def _selector_accept(
        self,
        sel: selectors.DefaultSelector,
        srv: socket.socket,
        states: Dict[socket.socket, _SelectorClientState],
    ) -> None:
        while self._running.is_set():
            try:
                conn, addr = srv.accept()
            except BlockingIOError:
                break
            except OSError:
                break

            try:
                if self.ssl_context is not None:
                    conn = self.ssl_context.wrap_socket(conn, server_side=True, do_handshake_on_connect=False)
                conn.setblocking(False)
                state = _SelectorClientState(conn, addr[0])
                states[conn] = state
                self.metrics.on_connect()
                sel.register(conn, selectors.EVENT_READ, data=state)
            except OSError:
                conn.close()

    def _selector_read(
        self,
        sel: selectors.DefaultSelector,
        states: Dict[socket.socket, _SelectorClientState],
        state: _SelectorClientState,
    ) -> None:
        while True:
            try:
                chunk = state.conn.recv(BUFFER_SIZE)
            except (ssl.SSLWantReadError, BlockingIOError):
                break
            except ssl.SSLWantWriteError:
                sel.modify(state.conn, selectors.EVENT_READ | selectors.EVENT_WRITE, data=state)
                break
            except (ConnectionResetError, ssl.SSLError, OSError):
                self._selector_close(sel, states, state)
                return

            if not chunk:
                self._selector_close(sel, states, state)
                return
            state.in_buf.extend(chunk)
            state.last_active = time.monotonic()

        while True:
            try:
                req = try_parse_request_from_buffer(state.in_buf)
            except HttpProtocolError as exc:
                err_bytes, _ = build_response(
                    HttpResponseData(exc.status_code, exc.message.encode("utf-8"), "text/plain"),
                    close_connection=True,
                )
                state.out_buf.extend(err_bytes)
                state.close_after_write = True
                break

            if req is None:
                break

            raw_resp, close_conn = process_request(
                req,
                state.client_ip,
                state.requests_handled,
                self.files_dir,
                self.cache,
                self.metrics,
                self.rate_limiter,
            )
            state.out_buf.extend(raw_resp)
            state.requests_handled += 1
            if close_conn:
                state.close_after_write = True
                break

        if state.out_buf and state.conn in states:
            sel.modify(state.conn, selectors.EVENT_READ | selectors.EVENT_WRITE, data=state)

    def _selector_write(
        self,
        sel: selectors.DefaultSelector,
        states: Dict[socket.socket, _SelectorClientState],
        state: _SelectorClientState,
    ) -> None:
        while state.out_buf:
            try:
                sent = state.conn.send(state.out_buf)
            except (ssl.SSLWantWriteError, BlockingIOError):
                break
            except ssl.SSLWantReadError:
                break
            except (ConnectionResetError, BrokenPipeError, ssl.SSLError, OSError):
                self._selector_close(sel, states, state)
                return

            if sent == 0:
                break
            del state.out_buf[:sent]
            state.last_active = time.monotonic()

        if not state.out_buf:
            if state.close_after_write:
                self._selector_close(sel, states, state)
            elif state.conn in states:
                sel.modify(state.conn, selectors.EVENT_READ, data=state)

    def _selector_close(
        self,
        sel: selectors.DefaultSelector,
        states: Dict[socket.socket, _SelectorClientState],
        state: _SelectorClientState,
    ) -> None:
        if state.conn in states:
            del states[state.conn]
            self.metrics.on_disconnect()
        try:
            sel.unregister(state.conn)
        except Exception:
            pass
        try:
            state.conn.close()
        except OSError:
            pass

    def serve_forever(self) -> None:
        """Start the server and block until KeyboardInterrupt."""
        bound_port = self.start()
        scheme = "https" if self.ssl_context else "http"
        print(f"HTTP/1.1 server ({self.mode}) listening on {scheme}://{self.host}:{bound_port}")
        print(f"Live Web Dashboard: {scheme}://127.0.0.1:{bound_port}/dashboard")
        if self.files_dir is not None:
            print(f"Serving/storing files in: {self.files_dir.resolve()}")
        try:
            while self._running.is_set():
                self._running.wait(0.5)
        except KeyboardInterrupt:
            print("\nShutting down HTTP server...")
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop accepting new connections and tear down pools cleanly."""
        self._running.clear()
        srv = self._server_socket
        self._server_socket = None
        if srv is not None:
            try:
                srv.close()
            except OSError:
                pass
        if self._loop_thread is not None:
            self._loop_thread.join(timeout=2.0)
            self._loop_thread = None
        if self._executor is not None:
            self._executor.shutdown(wait=False)
            self._executor = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Scalable HTTP/1.1 Server built from scratch")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind port (default: 4221)")
    parser.add_argument("--directory", default=None, help="Directory for /files/<name> endpoints")
    parser.add_argument(
        "--mode",
        choices=("threadpool", "selector"),
        default="threadpool",
        help="Concurrency engine: threadpool or single-thread selectors event loop",
    )
    parser.add_argument("--workers", type=int, default=64, help="ThreadPoolExecutor worker count")
    parser.add_argument("--rate-limit", type=int, default=0, help="Max req/sec per IP (0 = unlimited)")
    parser.add_argument("--tls-cert", default=None, help="Optional TLS certificate PEM path for HTTPS")
    parser.add_argument("--tls-key", default=None, help="Optional TLS private key PEM path for HTTPS")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    files_dir = Path(args.directory) if args.directory else Path(tempfile.gettempdir()) / "promptwars_files"
    files_dir.mkdir(parents=True, exist_ok=True)
    server = HttpServer(
        host=args.host,
        port=args.port,
        directory=files_dir,
        mode=args.mode,
        max_workers=args.workers,
        rate_limit=args.rate_limit,
        tls_cert=args.tls_cert,
        tls_key=args.tls_key,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()
