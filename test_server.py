"""Comprehensive test suite covering all 13 HTTP/1.1 server stages."""

from __future__ import annotations

import gzip
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Dict, Tuple

from server import HttpServer


def recv_http_response(sock: socket.socket) -> Tuple[int, str, Dict[str, str], bytes]:
    """Read a single HTTP/1.1 response from an open TCP socket."""
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError("Connection closed before response headers finished")
        buf.extend(chunk)

    head_end = buf.index(b"\r\n\r\n")
    head_bytes = bytes(buf[:head_end])
    rest = bytearray(buf[head_end + 4 :])

    lines = head_bytes.split(b"\r\n")
    status_line = lines[0].decode("ascii")
    _, code_str, reason = status_line.split(" ", 2)
    status_code = int(code_str)

    headers: Dict[str, str] = {}
    for line in lines[1:]:
        name, value = line.decode("latin-1").split(":", 1)
        headers[name.strip().lower()] = value.strip()

    content_length = int(headers.get("content-length", "0"))
    while len(rest) < content_length:
        chunk = sock.recv(4096)
        if not chunk:
            break
        rest.extend(chunk)

    body = bytes(rest[:content_length])
    return status_code, reason, headers, body


class TestHttpServerAllStages(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.files_path = Path(self.temp_dir.name)
        (self.files_path / "hello.txt").write_text("Hello from file!", encoding="utf-8")
        self.server = HttpServer(host="127.0.0.1", port=0, directory=self.files_path)
        self.port = self.server.start()

    def tearDown(self) -> None:
        self.server.stop()
        self.temp_dir.cleanup()

    def _connect(self) -> socket.socket:
        return socket.create_connection(("127.0.0.1", self.port), timeout=5.0)

    def test_01_and_02_bind_and_respond_200(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, reason, _, body = recv_http_response(sock)
            self.assertEqual((status, reason, body), (200, "OK", b""))

    def test_03_extract_url_path_404(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /abcdefg HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, reason, _, _ = recv_http_response(sock)
            self.assertEqual((status, reason), (404, "Not Found"))

    def test_04_respond_with_body_echo(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /echo/abc HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-type"), "text/plain")
            self.assertEqual(headers.get("content-length"), "3")
            self.assertEqual(body, b"abc")

    def test_05_read_header_user_agent(self) -> None:
        with self._connect() as sock:
            sock.sendall(
                b"GET /user-agent HTTP/1.1\r\nHost: localhost\r\nUser-Agent: foobar/1.2.3\r\n\r\n"
            )
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-type"), "text/plain")
            self.assertEqual(body, b"foobar/1.2.3")

    def test_06_concurrent_connections(self) -> None:
        idle_sock = self._connect()
        try:
            results = []
            errors = []

            def worker(idx: int) -> None:
                try:
                    with self._connect() as s:
                        msg = f"client-{idx}".encode("ascii")
                        s.sendall(b"GET /echo/" + msg + b" HTTP/1.1\r\nHost: localhost\r\n\r\n")
                        status, _, _, body = recv_http_response(s)
                        results.append((status, body))
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5.0)
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 10)
        finally:
            idle_sock.close()

    def test_07_return_a_file(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /files/hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-type"), "application/octet-stream")
            self.assertEqual(body, b"Hello from file!")

    def test_08_read_request_body_post_file(self) -> None:
        payload = b"1234567890abcdef"
        with self._connect() as sock:
            req = (
                f"POST /files/upload.bin HTTP/1.1\r\n"
                f"Host: localhost\r\nContent-Length: {len(payload)}\r\n\r\n"
            ).encode("ascii") + payload
            sock.sendall(req)
            status, reason, _, _ = recv_http_response(sock)
            self.assertEqual((status, reason), (201, "Created"))
        self.assertEqual((self.files_path / "upload.bin").read_bytes(), payload)

    def test_09_compression_headers_invalid_and_valid(self) -> None:
        with self._connect() as sock:
            sock.sendall(
                b"GET /echo/abc HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: invalid-encoding\r\n\r\n"
            )
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual((status, body), (200, b"abc"))
            self.assertNotIn("content-encoding", headers)

    def test_10_multiple_compression_schemes(self) -> None:
        with self._connect() as sock:
            sock.sendall(
                b"GET /echo/abc HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: invalid-1, gzip, invalid-2\r\n\r\n"
            )
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-encoding"), "gzip")
            self.assertEqual(gzip.decompress(body), b"abc")

    def test_11_gzip_compression_payload_and_length(self) -> None:
        text = "promptwars-http-server-compression-test"
        with self._connect() as sock:
            sock.sendall(
                f"GET /echo/{text} HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n".encode("ascii")
            )
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(int(headers["content-length"]), len(body))
            self.assertEqual(gzip.decompress(body).decode("utf-8"), text)

    def test_12_persistent_connections_and_close(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /echo/first HTTP/1.1\r\nHost: localhost\r\n\r\n")
            s1, _, _, b1 = recv_http_response(sock)
            self.assertEqual((s1, b1), (200, b"first"))

            sock.sendall(b"GET /echo/last HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            s2, _, h2, b2 = recv_http_response(sock)
            self.assertEqual((s2, b2), (200, b"last"))
            self.assertEqual(h2.get("connection"), "close")
            self.assertEqual(sock.recv(1024), b"")

    def test_13_concurrent_persistent_connections(self) -> None:
        errors = []

        def persistent_client(cid: int) -> None:
            try:
                with self._connect() as sock:
                    for step in range(4):
                        close_hdr = "Connection: close\r\n" if step == 3 else ""
                        req = f"GET /echo/c{cid}-r{step} HTTP/1.1\r\nHost: localhost\r\n{close_hdr}\r\n".encode("ascii")
                        sock.sendall(req)
                        status, _, _, body = recv_http_response(sock)
                        self.assertEqual(status, 200)
                        self.assertEqual(body.decode("ascii"), f"c{cid}-r{step}")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=persistent_client, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_14_edge_cases_security_and_empty_gzip(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /files/../secret.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, _, _, _ = recv_http_response(sock)
            self.assertEqual(status, 403)

        with self._connect() as sock:
            sock.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n")
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertNotIn("content-encoding", headers)
            self.assertEqual(body, b"")


if __name__ == "__main__":
    unittest.main(verbosity=2)
