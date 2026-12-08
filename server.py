"""HTTP/1.1 Server built from scratch using Python's standard socket & threading modules.

Supports all stages:
  1. Bind to a port (default 4221)
  2. Respond with 200 OK / 404 Not Found
  3. Extract URL path
  4. Respond with body (/echo/<text>)
  5. Read header (/user-agent)
  6. Concurrent connections (thread-per-connection)
  7. Return a file (GET /files/<filename> with --directory)
  8. Read request body (POST /files/<filename> -> 201 Created)
  9. Compression headers & multiple schemes (Accept-Encoding)
 10. Gzip compression (Content-Encoding: gzip + compressed payload)
 11. Persistent connections (HTTP/1.1 keep-alive & Connection: close)
 12. Concurrent persistent connections
"""

from __future__ import annotations

import argparse
import gzip
import socket
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional, Tuple


DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 4221
BUFFER_SIZE = 4096
SOCKET_TIMEOUT_SECONDS = 30.0

STATUS_REASONS = {
    200: "OK",
    201: "Created",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    500: "Internal Server Error",
}


@dataclass
class HttpRequest:
    method: str
    target: str
    version: str
    headers: Dict[str, str]
    body: bytes


class BufferedSocketReader:
    """Reads CRLF-delimited lines and exact byte counts from a TCP socket."""

    def __init__(self, conn: socket.socket) -> None:
        self._conn = conn
        self._buffer = bytearray()

    def read_until(self, delimiter: bytes) -> Optional[bytes]:
        while True:
            idx = self._buffer.find(delimiter)
            if idx != -1:
                end = idx + len(delimiter)
                chunk = bytes(self._buffer[:idx])
                del self._buffer[:end]
                return chunk

            data = self._conn.recv(BUFFER_SIZE)
            if not data:
                if not self._buffer:
                    return None
                chunk = bytes(self._buffer)
                self._buffer.clear()
                return chunk
            self._buffer.extend(data)

    def read_exact(self, num_bytes: int) -> bytes:
        while len(self._buffer) < num_bytes:
            data = self._conn.recv(BUFFER_SIZE)
            if not data:
                raise EOFError("Connection closed before full request body was received")
            self._buffer.extend(data)
        result = bytes(self._buffer[:num_bytes])
        del self._buffer[:num_bytes]
        return result


def parse_request(reader: BufferedSocketReader) -> Optional[HttpRequest]:
    """Parse one HTTP/1.1 request from the buffered socket reader."""
    raw_head = reader.read_until(b"\r\n\r\n")
    if raw_head is None:
        return None

    lines = raw_head.split(b"\r\n")
    if not lines or not lines[0]:
        raise ValueError("Empty request line")

    request_line = lines[0].decode("ascii")
    parts = request_line.split(" ")
    if len(parts) != 3:
        raise ValueError(f"Malformed request line: {request_line!r}")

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
        if key in headers:
            headers[key] = f"{headers[key]}, {val}"
        else:
            headers[key] = val

    content_length = 0
    if "content-length" in headers:
        try:
            content_length = max(0, int(headers["content-length"]))
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc

    body = reader.read_exact(content_length) if content_length > 0 else b""
    return HttpRequest(
        method=method.upper(),
        target=target,
        version=version,
        headers=headers,
        body=body,
    )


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
    status_code: int,
    body: bytes = b"",
    content_type: Optional[str] = None,
    accept_encoding: Optional[str] = None,
    close_connection: bool = False,
) -> bytes:
    """Construct a complete HTTP/1.1 response message."""
    reason = STATUS_REASONS.get(status_code, "Unknown")
    headers = []

    encoding = select_encoding(accept_encoding)
    payload = body
    if encoding == "gzip" and (body or content_type is not None):
        payload = gzip.compress(body)
        headers.append(("Content-Encoding", "gzip"))

    if content_type is not None:
        headers.append(("Content-Type", content_type))

    if payload or content_type is not None:
        headers.append(("Content-Length", str(len(payload))))

    if close_connection:
        headers.append(("Connection", "close"))

    status_line = f"HTTP/1.1 {status_code} {reason}\r\n"
    header_lines = "".join(f"{k}: {v}\r\n" for k, v in headers)
    head = (status_line + header_lines + "\r\n").encode("ascii")
    return head + payload


def resolve_safe_path(base_dir: Path, filename: str) -> Optional[Path]:
    """Resolve a filename safely within base_dir, preventing path traversal."""
    if not filename:
        return None
    resolved_base = base_dir.resolve()
    candidate = (resolved_base / filename).resolve()
    try:
        candidate.relative_to(resolved_base)
    except ValueError:
        return None
    return candidate


def route_request(request: HttpRequest, files_dir: Optional[Path]) -> Tuple[int, bytes, Optional[str]]:
    """Route an HttpRequest and return (status_code, body_bytes, content_type)."""
    path = request.target.split("?", 1)[0]

    if path == "/":
        if request.method != "GET":
            return 405, b"", None
        return 200, b"", None

    if path.startswith("/echo/"):
        if request.method != "GET":
            return 405, b"", None
        echo_text = path[len("/echo/"):]
        return 200, echo_text.encode("utf-8"), "text/plain"

    if path == "/user-agent":
        if request.method != "GET":
            return 405, b"", None
        user_agent = request.headers.get("user-agent", "")
        return 200, user_agent.encode("utf-8"), "text/plain"

    if path.startswith("/files/"):
        if files_dir is None:
            return 404, b"", None
        filename = path[len("/files/"):]
        file_path = resolve_safe_path(files_dir, filename)
        if file_path is None:
            return 403, b"", None

        if request.method == "GET":
            if not file_path.is_file():
                return 404, b"", None
            return 200, file_path.read_bytes(), "application/octet-stream"

        if request.method == "POST":
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_bytes(request.body)
            return 201, b"", None

        return 405, b"", None

    return 404, b"", None


def should_close_connection(request: HttpRequest) -> bool:
    """Determine whether the TCP connection should close after this response."""
    conn_header = request.headers.get("connection", "").lower()
    tokens = [token.strip() for token in conn_header.split(",") if token.strip()]
    if "close" in tokens:
        return True
    if request.version == "HTTP/1.0" and "keep-alive" not in tokens:
        return True
    return False


def handle_client(conn: socket.socket, addr: Tuple[str, int], files_dir: Optional[Path]) -> None:
    """Handle one client TCP connection, supporting persistent keep-alive requests."""
    conn.settimeout(SOCKET_TIMEOUT_SECONDS)
    reader = BufferedSocketReader(conn)
    try:
        while True:
            try:
                request = parse_request(reader)
            except (TimeoutError, socket.timeout, ConnectionResetError, EOFError):
                break
            except ValueError:
                err_resp = build_response(400, b"Bad Request", "text/plain", close_connection=True)
                conn.sendall(err_resp)
                break

            if request is None:
                break

            close_conn = should_close_connection(request)
            status, body, content_type = route_request(request, files_dir)
            response = build_response(
                status_code=status,
                body=body,
                content_type=content_type,
                accept_encoding=request.headers.get("accept-encoding"),
                close_connection=close_conn,
            )
            conn.sendall(response)

            if close_conn:
                break
    finally:
        try:
            conn.close()
        except OSError:
            pass


class HttpServer:
    """Multi-threaded HTTP/1.1 server over raw TCP sockets."""

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        directory: Optional[str | Path] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.files_dir = Path(directory) if directory else None
        self._server_socket: Optional[socket.socket] = None
        self._running = threading.Event()
        self._accept_thread: Optional[threading.Thread] = None

    def start(self) -> int:
        """Bind, listen, and start accepting connections in a background thread."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(128)
        srv.settimeout(0.5)
        self._server_socket = srv
        self.port = srv.getsockname()[1]
        self._running.set()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        return self.port

    def _accept_loop(self) -> None:
        assert self._server_socket is not None
        while self._running.is_set():
            try:
                conn, addr = self._server_socket.accept()
            except (TimeoutError, socket.timeout):
                continue
            except OSError:
                break

            worker = threading.Thread(
                target=handle_client,
                args=(conn, addr, self.files_dir),
                daemon=True,
            )
            worker.start()

    def serve_forever(self) -> None:
        """Start the server and block until KeyboardInterrupt."""
        bound_port = self.start()
        print(f"HTTP/1.1 server listening on {self.host}:{bound_port}")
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
        """Stop accepting new connections and close the listening socket."""
        self._running.clear()
        if self._server_socket is not None:
            try:
                self._server_socket.close()
            except OSError:
                pass
            self._server_socket = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="HTTP/1.1 Server built from scratch")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Bind host (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Bind port (default: 4221)")
    parser.add_argument("--directory", default=None, help="Directory for /files/<name> endpoints")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    server = HttpServer(host=args.host, port=args.port, directory=args.directory)
    server.serve_forever()


if __name__ == "__main__":
    main()
