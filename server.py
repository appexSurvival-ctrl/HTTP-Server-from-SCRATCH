"""Scaled HTTP/1.1 Server built from scratch with Python's standard library.

Supports all 13 core HTTP/1.1 stages plus production scaling upgrades:
  - Dual concurrency engines: bounded ThreadPoolExecutor OR single-thread selectors event loop
  - Built-in live Web Dashboard (GET / with browser Accept: text/html, or GET /dashboard)
  - File management & telemetry APIs (GET /api/stats, GET /api/files, DELETE /files/<name>)
  - Static web asset MIME types (.html, .css, .js, .json, .svg, .png, .jpg, .ico)
  - RFC 9112 compliance: Host validation, Date, Last-Modified, If-Modified-Since, ETag (304),
    Expect: 100-continue, Accept-Encoding q-value negotiation, HEAD, Byte-Range (206/416),
    and Transfer-Encoding: chunked request decoding & response streaming (/stream)
  - In-memory LRU file cache with pre-compressed gzip variant & mtime invalidation
  - Security & hardening: header/body limits (431/413), pruning sliding-window rate limiter (429),
    path-traversal guard (403), Keep-Alive limits, and optional TLS/HTTPS in both engines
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
from email.utils import formatdate, parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple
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
    100: "Continue",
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

NON_COMPRESSIBLE_MIMES = {"image/png", "image/jpeg", "image/x-icon"}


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
    compressible: bool = True
    precompressed_gzip: Optional[bytes] = None
    chunked_parts: Optional[List[bytes]] = None


class ServerMetrics:
    """Thread-safe telemetry collector exposed via GET /api/stats."""

    def __init__(self, mode: str, tls_enabled: bool, access_log: bool = False) -> None:
        self._lock = threading.Lock()
        self.mode = mode
        self.tls = tls_enabled
        self.access_log = access_log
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
        bytes_sent: int = 0,
        latency_ms: float = 0.0,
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
                {
                    "method": method,
                    "path": path,
                    "status": status,
                    "client": client_ip,
                    "bytes": bytes_sent,
                    "latency_ms": round(latency_ms, 2),
                }
            )
        if self.access_log:
            print(f"{client_ip} {method} {path} -> {status} ({bytes_sent}B, {latency_ms:.2f}ms)")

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


@dataclass
class _CachedFileEntry:
    mtime_ns: int
    size: int
    data: bytes
    etag: str
    last_modified: str
    gzip_data: Optional[bytes] = None


class FileCache:
    """Thread-safe bounded LRU cache for static files with mtime validation & gzip variant."""

    def __init__(self, max_entries: int = CACHE_MAX_ENTRIES) -> None:
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._store: OrderedDict[Path, _CachedFileEntry] = OrderedDict()

    def get_or_load(self, path: Path, want_gzip: bool = False) -> Tuple[bytes, str, str, Optional[bytes], bool]:
        stat = path.stat()
        mtime_s = int(stat.st_mtime_ns // 1_000_000_000)
        with self._lock:
            entry = self._store.get(path)
            if entry is not None and entry.mtime_ns == stat.st_mtime_ns and entry.size == stat.st_size:
                self._store.move_to_end(path)
                if want_gzip and entry.gzip_data is None:
                    entry.gzip_data = gzip.compress(entry.data)
                return entry.data, entry.etag, entry.last_modified, entry.gzip_data if want_gzip else None, True

        data = path.read_bytes()
        etag = f'"{hashlib.sha256(data).hexdigest()[:16]}"'
        last_mod = formatdate(mtime_s, usegmt=True)
        gzip_data = gzip.compress(data) if want_gzip and len(data) <= CACHE_MAX_FILE_BYTES else None

        if len(data) <= CACHE_MAX_FILE_BYTES:
            with self._lock:
                self._store[path] = _CachedFileEntry(
                    mtime_ns=stat.st_mtime_ns,
                    size=stat.st_size,
                    data=data,
                    etag=etag,
                    last_modified=last_mod,
                    gzip_data=gzip_data,
                )
                self._store.move_to_end(path)
                if len(self._store) > self._max_entries:
                    self._store.popitem(last=False)
        return data, etag, last_mod, gzip_data, False

    def invalidate(self, path: Path) -> None:
        with self._lock:
            self._store.pop(path, None)


class RateLimiter:
    """Thread-safe per-IP sliding-window rate limiter with stale-IP pruning."""

    def __init__(self, max_per_second: int = 0) -> None:
        self._max = max_per_second
        self._lock = threading.Lock()
        self._hits: Dict[str, Deque[float]] = defaultdict(deque)
        self._calls = 0

    def allow(self, client_ip: str) -> bool:
        if self._max <= 0:
            return True
        now = time.monotonic()
        cutoff = now - 1.0
        with self._lock:
            self._calls += 1
            if self._calls % 128 == 0:
                self.prune_stale(cutoff)
            q = self._hits[client_ip]
            while q and q[0] < cutoff:
                q.popleft()
            if len(q) >= self._max:
                return False
            q.append(now)
            return True

    def prune_stale(self, cutoff: Optional[float] = None) -> int:
        """Remove client buckets with no activity since cutoff; returns pruned count."""
        limit = (time.monotonic() - 1.0) if cutoff is None else cutoff
        removed = 0
        for ip in list(self._hits.keys()):
            q = self._hits[ip]
            while q and q[0] < limit:
                q.popleft()
            if not q:
                del self._hits[ip]
                removed += 1
        return removed


def _decode_chunked_from_buffer(buf: bytearray) -> Optional[Tuple[bytes, int]]:
    """Try decoding a Transfer-Encoding: chunked body from buf."""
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


def _parse_headers_block(raw_head: bytes) -> Tuple[str, str, str, Dict[str, str]]:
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

    if version == "HTTP/1.1" and "host" not in headers:
        raise HttpProtocolError(400, "Missing required Host header")
    return method.upper(), target, version, headers


def try_parse_request_from_buffer(
    buf: bytearray,
    on_100_continue: Optional[Callable[[], None]] = None,
) -> Optional[HttpRequest]:
    """Attempt to parse one full HTTP/1.1 request from buf, consuming bytes on success."""
    head_end = buf.find(b"\r\n\r\n")
    if head_end == -1:
        if len(buf) > MAX_HEADER_BYTES:
            raise HttpProtocolError(431, "Request Header Fields Too Large")
        return None
    if head_end > MAX_HEADER_BYTES:
        raise HttpProtocolError(431, "Request Header Fields Too Large")

    raw_head = bytes(buf[:head_end])
    body_start = head_end + 4
    method, target, version, headers = _parse_headers_block(raw_head)

    if on_100_continue is not None and headers.get("expect", "").lower() == "100-continue":
        on_100_continue()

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

    return HttpRequest(method=method, target=target, version=version, headers=headers, body=body)


def parse_request_blocking(conn: socket.socket, buf: bytearray) -> Optional[HttpRequest]:
    """Read from a blocking socket until one complete HttpRequest is parsed or EOF."""
    sent_continue = False

    def send_100() -> None:
        nonlocal sent_continue
        if not sent_continue:
            sent_continue = True
            conn.sendall(b"HTTP/1.1 100 Continue\r\n\r\n")

    while True:
        req = try_parse_request_from_buffer(buf, on_100_continue=send_100)
        if req is not None:
            return req
        chunk = conn.recv(BUFFER_SIZE)
        if not chunk:
            if not buf:
                return None
            raise HttpProtocolError(400, "Incomplete HTTP request before EOF")
        buf.extend(chunk)


def select_encoding(accept_encoding: Optional[str]) -> Optional[str]:
    """Select supported encoding from Accept-Encoding respecting q-weights (rejecting q=0)."""
    if not accept_encoding:
        return None
    best_q = 0.0
    for raw_item in accept_encoding.split(","):
        parts = [p.strip() for p in raw_item.split(";")]
        scheme = parts[0].lower()
        q_val = 1.0
        for param in parts[1:]:
            if param.lower().startswith("q="):
                try:
                    q_val = float(param[2:])
                except ValueError:
                    q_val = 0.0
        if scheme == "gzip" and q_val > best_q:
            best_q = q_val
    return "gzip" if best_q > 0.0 else None


def encode_chunked_body(parts: List[bytes]) -> bytes:
    """Encode a list of byte chunks into HTTP/1.1 Transfer-Encoding: chunked format."""
    out = bytearray()
    for part in parts:
        if not part:
            continue
        out.extend(f"{len(part):x}\r\n".encode("ascii"))
        out.extend(part)
        out.extend(b"\r\n")
    out.extend(b"0\r\n\r\n")
    return bytes(out)


def build_response(
    resp: HttpResponseData,
    accept_encoding: Optional[str] = None,
    close_connection: bool = False,
) -> Tuple[bytes, int]:
    """Serialize an HttpResponseData into wire bytes and return (raw_bytes, gzip_bytes_saved)."""
    reason = STATUS_REASONS.get(resp.status_code, "Unknown")
    headers: List[Tuple[str, str]] = [("Date", formatdate(usegmt=True)), *resp.extra_headers]
    gzip_saved = 0

    if resp.chunked_parts is not None and not resp.is_head:
        headers.append(("Transfer-Encoding", "chunked"))
        if resp.content_type is not None:
            headers.append(("Content-Type", resp.content_type))
        wire_body = encode_chunked_body(resp.chunked_parts)
    else:
        payload = resp.body
        encoding = select_encoding(accept_encoding) if resp.compressible else None
        if encoding == "gzip" and (resp.body or resp.content_type is not None) and resp.status_code != 304:
            compressed = resp.precompressed_gzip if resp.precompressed_gzip is not None else gzip.compress(resp.body)
            gzip_saved = max(0, len(resp.body) - len(compressed))
            payload = compressed
            headers.append(("Content-Encoding", "gzip"))

        if resp.content_type is not None:
            headers.append(("Content-Type", resp.content_type))

        if payload or resp.content_type is not None:
            headers.append(("Content-Length", str(len(payload))))

        wire_body = b"" if resp.is_head else payload

    if close_connection:
        headers.append(("Connection", "close"))
    else:
        headers.append(("Keep-Alive", f"timeout={int(SOCKET_TIMEOUT_SECONDS)}, max={MAX_KEEPALIVE_REQUESTS}"))

    status_line = f"HTTP/1.1 {resp.status_code} {reason}\r\n"
    header_lines = "".join(f"{k}: {v}\r\n" for k, v in headers)
    head = (status_line + header_lines + "\r\n").encode("ascii")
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


def _matches_if_modified_since(ims_header: Optional[str], mtime_ns: int) -> bool:
    if not ims_header:
        return False
    try:
        ims_dt = parsedate_to_datetime(ims_header)
        return int(mtime_ns // 1_000_000_000) <= int(ims_dt.timestamp())
    except (TypeError, ValueError):
        return False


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

    if path == "/api/files":
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        items = []
        if files_dir is not None and files_dir.is_dir():
            for entry in sorted(files_dir.iterdir(), key=lambda p: p.name.lower()):
                if entry.is_file():
                    st = entry.stat()
                    items.append(
                        {
                            "name": entry.name,
                            "size": st.st_size,
                            "mime_type": detect_mime_type(entry),
                            "modified": formatdate(st.st_mtime, usegmt=True),
                        }
                    )
        return HttpResponseData(200, json.dumps(items).encode("utf-8"), "application/json; charset=utf-8", is_head=is_head)

    if path == "/stream":
        if effective_method != "GET":
            return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD")])
        chunks = [
            b"chunk-1: raw TCP framing\n",
            b"chunk-2: Transfer-Encoding chunked\n",
            b"chunk-3: zero-framework streaming\n",
        ]
        return HttpResponseData(200, content_type="text/plain; charset=utf-8", is_head=is_head, chunked_parts=chunks)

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

            mime_type = detect_mime_type(file_path)
            compressible = mime_type not in NON_COMPRESSIBLE_MIMES
            want_gzip = compressible and (select_encoding(request.headers.get("accept-encoding")) == "gzip")
            stat = file_path.stat()

            # Fast path for partial Range requests on uncached huge files
            if "range" in request.headers and stat.st_size > CACHE_MAX_FILE_BYTES:
                byte_range = parse_byte_range(request.headers["range"], stat.st_size)
                if byte_range is None:
                    return HttpResponseData(416, extra_headers=[("Content-Range", f"bytes */{stat.st_size}")], is_head=is_head)
                start, end = byte_range
                with file_path.open("rb") as f:
                    f.seek(start)
                    sliced = f.read(end - start + 1)
                return HttpResponseData(
                    206,
                    sliced,
                    mime_type,
                    extra_headers=[("Accept-Ranges", "bytes"), ("Content-Range", f"bytes {start}-{end}/{stat.st_size}")],
                    is_head=is_head,
                    compressible=compressible,
                )

            data, etag, last_mod, pre_gz, hit = cache.get_or_load(
                file_path, want_gzip=(want_gzip and "range" not in request.headers)
            )
            if hit:
                metrics.on_cache_hit()

            cond_headers = [("ETag", etag), ("Last-Modified", last_mod)]
            if request.headers.get("if-none-match") == etag or _matches_if_modified_since(
                request.headers.get("if-modified-since"), stat.st_mtime_ns
            ):
                return HttpResponseData(304, extra_headers=cond_headers, is_head=is_head)

            base_headers = [*cond_headers, ("Accept-Ranges", "bytes")]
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
                    compressible=compressible,
                )
            return HttpResponseData(
                200,
                data,
                mime_type,
                extra_headers=base_headers,
                is_head=is_head,
                compressible=compressible,
                precompressed_gzip=pre_gz,
            )

        if method == "POST":
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_bytes(request.body)
            cache.invalidate(file_path)
            return HttpResponseData(201)

        if method == "DELETE":
            if not file_path.is_file():
                return HttpResponseData(404)
            file_path.unlink()
            cache.invalidate(file_path)
            return HttpResponseData(
                200,
                json.dumps({"deleted": filename}).encode("utf-8"),
                "application/json; charset=utf-8",
            )

        return HttpResponseData(405, extra_headers=[("Allow", "GET, HEAD, POST, DELETE")])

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
    t0 = time.perf_counter()
    path = request.target.split("?", 1)[0]
    if not rate_limiter.allow(client_ip):
        resp_data = HttpResponseData(
            429,
            b"Too Many Requests",
            "text/plain",
            extra_headers=[("Retry-After", "1")],
        )
        raw_resp, _ = build_response(resp_data, close_connection=True)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        metrics.on_request(request.method, path, 429, client_ip, requests_on_socket > 0, len(raw_resp), latency_ms)
        return raw_resp, True

    close_conn = should_close_connection(request, requests_on_socket + 1)
    resp_data = route_request(request, files_dir, cache, metrics)
    raw_resp, gzip_saved = build_response(
        resp_data,
        accept_encoding=request.headers.get("accept-encoding"),
        close_connection=close_conn,
    )
    latency_ms = (time.perf_counter() - t0) * 1000.0
    metrics.on_request(
        request.method,
        path,
        resp_data.status_code,
        client_ip,
        reused_socket=(requests_on_socket > 0),
        bytes_sent=len(raw_resp),
        latency_ms=latency_ms,
        gzip_saved=gzip_saved,
    )
    return raw_resp, close_conn


class _SelectorClientState:
    """Per-connection non-blocking state for selectors event-loop mode."""

    def __init__(self, conn: socket.socket, client_ip: str, tls_handshaked: bool) -> None:
        self.conn = conn
        self.client_ip = client_ip
        self.tls_handshaked = tls_handshaked
        self.in_buf = bytearray()
        self.out_buf = bytearray()
        self.requests_handled = 0
        self.sent_100_continue = False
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
        access_log: bool = False,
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

        self.metrics = ServerMetrics(mode=mode, tls_enabled=self.ssl_context is not None, access_log=access_log)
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
                        if not state.tls_handshaked:
                            self._selector_tls_handshake(sel, states, state)
                            continue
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
                tls_ready = self.ssl_context is None
                if self.ssl_context is not None:
                    conn = self.ssl_context.wrap_socket(conn, server_side=True, do_handshake_on_connect=False)
                conn.setblocking(False)
                state = _SelectorClientState(conn, addr[0], tls_handshaked=tls_ready)
                states[conn] = state
                self.metrics.on_connect()
                sel.register(conn, selectors.EVENT_READ, data=state)
            except OSError:
                conn.close()

    def _selector_tls_handshake(
        self,
        sel: selectors.DefaultSelector,
        states: Dict[socket.socket, _SelectorClientState],
        state: _SelectorClientState,
    ) -> None:
        try:
            assert isinstance(state.conn, ssl.SSLSocket)
            state.conn.do_handshake()
            state.tls_handshaked = True
            state.last_active = time.monotonic()
            sel.modify(state.conn, selectors.EVENT_READ, data=state)
        except ssl.SSLWantReadError:
            sel.modify(state.conn, selectors.EVENT_READ, data=state)
        except ssl.SSLWantWriteError:
            sel.modify(state.conn, selectors.EVENT_READ | selectors.EVENT_WRITE, data=state)
        except (ssl.SSLError, OSError):
            self._selector_close(sel, states, state)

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

        def queue_100() -> None:
            if not state.sent_100_continue:
                state.sent_100_continue = True
                state.out_buf.extend(b"HTTP/1.1 100 Continue\r\n\r\n")

        while True:
            try:
                req = try_parse_request_from_buffer(state.in_buf, on_100_continue=queue_100)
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

            state.sent_100_continue = False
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


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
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
    parser.add_argument("--access-log", action="store_true", help="Print per-request access logs")
    return parser.parse_args(argv)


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
        access_log=args.access_log,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()
