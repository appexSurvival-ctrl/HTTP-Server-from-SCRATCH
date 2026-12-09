"""Comprehensive test suite covering all 13 core stages plus scaling & GUI upgrades."""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import socket
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Dict, Tuple

from server import (
    CACHE_MAX_FILE_BYTES,
    HttpServer,
    MAX_BODY_BYTES,
    MAX_HEADER_BYTES,
    MultiProcessHttpServer,
    NotesStore,
    RateLimiter,
    WS_GUID,
    parse_args,
    try_decode_ws_frame,
)


def recv_http_response(
    sock: socket.socket, is_head: bool = False
) -> Tuple[int, str, Dict[str, str], bytes]:
    """Read a single HTTP/1.1 response from an open TCP/TLS socket."""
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

    if is_head or status_code == 304:
        return status_code, reason, headers, b""

    if headers.get("transfer-encoding", "").lower() == "chunked":
        out = bytearray()
        pos = 0
        while True:
            while b"\r\n" not in rest[pos:]:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                rest.extend(chunk)
            crlf = rest.index(b"\r\n", pos)
            size = int(bytes(rest[pos:crlf]).decode("ascii"), 16)
            pos = crlf + 2
            if size == 0:
                break
            while len(rest) < pos + size + 2:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                rest.extend(chunk)
            out.extend(rest[pos : pos + size])
            pos += size + 2
        return status_code, reason, headers, bytes(out)

    content_length = int(headers.get("content-length", "0"))
    while len(rest) < content_length:
        chunk = sock.recv(4096)
        if not chunk:
            break
        rest.extend(chunk)

    return status_code, reason, headers, bytes(rest[:content_length])


class CoreStagesMixin:
    """Shared tests run against both ThreadPool and Selectors engines."""

    server_mode = "threadpool"

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.files_path = Path(self.temp_dir.name)
        (self.files_path / "hello.txt").write_text("Hello from file!", encoding="utf-8")
        (self.files_path / "index.html").write_text("<h1>Static Site Works</h1>", encoding="utf-8")
        (self.files_path / "app.js").write_text("console.log('ok');", encoding="utf-8")
        self.server = HttpServer(
            host="127.0.0.1",
            port=0,
            directory=self.files_path,
            mode=self.server_mode,
        )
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
            self.assertTrue(all(st == 200 for st, _ in results))
        finally:
            idle_sock.close()

    def test_07_return_a_file(self) -> None:
        with self._connect() as sock:
            sock.sendall(b"GET /files/hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, _, headers, body = recv_http_response(sock)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("content-type"), "application/octet-stream")
            self.assertEqual(body, b"Hello from file!")

        with self._connect() as sock:
            sock.sendall(b"GET /files/missing.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            status, _, _, _ = recv_http_response(sock)
            self.assertEqual(status, 404)

    def test_08_read_request_body_post_file(self) -> None:
        payload = b"1234567890abcdef"
        with self._connect() as sock:
            req = (
                f"POST /files/upload.bin HTTP/1.1\r\n"
                f"Host: localhost\r\n"
                f"Content-Length: {len(payload)}\r\n\r\n"
            ).encode("ascii") + payload
            sock.sendall(req)
            status, reason, _, _ = recv_http_response(sock)
            self.assertEqual((status, reason), (201, "Created"))
        self.assertEqual((self.files_path / "upload.bin").read_bytes(), payload)

    def test_09_to_11_http_compression(self) -> None:
        with self._connect() as sock:
            sock.sendall(
                b"GET /echo/abc HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: invalid-encoding\r\n\r\n"
            )
            st, _, hdrs, body = recv_http_response(sock)
            self.assertEqual((st, body), (200, b"abc"))
            self.assertNotIn("content-encoding", hdrs)

            sock.sendall(
                b"GET /echo/promptwars-compression HTTP/1.1\r\n"
                b"Host: localhost\r\n"
                b"Accept-Encoding: invalid-1, gzip, invalid-2\r\n\r\n"
            )
            st2, _, hdrs2, body2 = recv_http_response(sock)
            self.assertEqual(st2, 200)
            self.assertEqual(hdrs2.get("content-encoding"), "gzip")
            self.assertEqual(int(hdrs2["content-length"]), len(body2))
            self.assertEqual(gzip.decompress(body2), b"promptwars-compression")

    def test_12_and_13_persistent_and_concurrent_persistent(self) -> None:
        errors = []

        def persistent_client(cid: int) -> None:
            try:
                with self._connect() as sock:
                    for step in range(4):
                        close_hdr = "Connection: close\r\n" if step == 3 else ""
                        req = (
                            f"GET /echo/c{cid}-r{step} HTTP/1.1\r\n"
                            f"Host: localhost\r\n{close_hdr}\r\n"
                        ).encode("ascii")
                        sock.sendall(req)
                        st, _, hdrs, body = recv_http_response(sock)
                        self.assertEqual(st, 200)
                        self.assertEqual(body.decode("ascii"), f"c{cid}-r{step}")
                        if step == 3:
                            self.assertEqual(hdrs.get("connection"), "close")
                    self.assertEqual(sock.recv(1024), b"")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=persistent_client, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
        self.assertEqual(errors, [])

    def test_14_web_dashboard_mime_and_stats_api(self) -> None:
        with self._connect() as sock:
            # Browser Accept: text/html on / serves Dashboard UI
            sock.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\nAccept: text/html\r\n\r\n")
            st, _, hdrs, body = recv_http_response(sock)
            self.assertEqual(st, 200)
            self.assertIn("text/html", hdrs.get("content-type", ""))
            self.assertIn(b"HTTP/1.1 Server Inspector", body)
            self.assertIn(b'hdrLines.join("\\n")', body)
            self.assertIn(b"function escapeHtml(", body)
            self.assertEqual(hdrs.get("x-content-type-options"), "nosniff")
            self.assertEqual(hdrs.get("x-frame-options"), "DENY")

            # Static web MIME types
            sock.sendall(b"GET /files/index.html HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_h, _, hdrs_h, body_h = recv_http_response(sock)
            self.assertEqual(st_h, 200)
            self.assertEqual(hdrs_h.get("content-type"), "text/html; charset=utf-8")
            self.assertIn(b"Static Site Works", body_h)

            sock.sendall(b"GET /files/app.js HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_js, _, hdrs_js, _ = recv_http_response(sock)
            self.assertEqual(st_js, 200)
            self.assertEqual(hdrs_js.get("content-type"), "application/javascript; charset=utf-8")

            # Live telemetry API
            sock.sendall(b"GET /api/stats HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_api, _, hdrs_api, body_api = recv_http_response(sock)
            self.assertEqual(st_api, 200)
            self.assertIn("application/json", hdrs_api.get("content-type", ""))
            stats = json.loads(body_api.decode("utf-8"))
            self.assertEqual(stats["mode"], self.server_mode)
            self.assertGreaterEqual(stats["total_requests"], 3)
            self.assertGreaterEqual(stats["keepalive_reuses"], 2)

    def test_15_head_etag_304_cache_and_byte_range(self) -> None:
        with self._connect() as sock:
            # HEAD request
            sock.sendall(b"HEAD /files/hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_hd, _, hdrs_hd, body_hd = recv_http_response(sock, is_head=True)
            self.assertEqual(st_hd, 200)
            self.assertEqual(body_hd, b"")
            self.assertEqual(hdrs_hd.get("content-length"), "16")
            etag = hdrs_hd["etag"]

            # Conditional If-None-Match -> 304 Not Modified (also hits LRU cache)
            sock.sendall(
                f"GET /files/hello.txt HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: {etag}\r\n\r\n".encode()
            )
            st_304, _, _, body_304 = recv_http_response(sock)
            self.assertEqual((st_304, body_304), (304, b""))

            # Byte Range request -> 206 Partial Content
            sock.sendall(
                b"GET /files/hello.txt HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-4\r\n\r\n"
            )
            st_206, _, hdrs_206, body_206 = recv_http_response(sock)
            self.assertEqual((st_206, body_206), (206, b"Hello"))
            self.assertEqual(hdrs_206.get("content-range"), "bytes 0-4/16")

            # Invalid Range -> 416 Range Not Satisfiable
            sock.sendall(
                b"GET /files/hello.txt HTTP/1.1\r\nHost: localhost\r\nRange: bytes=99-200\r\n\r\n"
            )
            st_416, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_416, 416)

    def test_16_chunked_upload_and_security_limits(self) -> None:
        with self._connect() as sock:
            # Transfer-Encoding: chunked POST
            chunked_req = (
                b"POST /files/chunked.txt HTTP/1.1\r\n"
                b"Host: localhost\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                b"6\r\nHello \r\n"
                b"9\r\nChunked!!\r\n"
                b"0\r\n\r\n"
            )
            sock.sendall(chunked_req)
            st, _, _, _ = recv_http_response(sock)
            self.assertEqual(st, 201)
            self.assertEqual((self.files_path / "chunked.txt").read_bytes(), b"Hello Chunked!!")

            # Path traversal -> 403
            sock.sendall(b"GET /files/../secret.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_403, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_403, 403)

            # Unsupported method -> 405
            sock.sendall(b"DELETE /echo/abc HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_405, _, hdrs_405, _ = recv_http_response(sock)
            self.assertEqual(st_405, 405)
            self.assertIn("GET", hdrs_405.get("allow", ""))

        # Oversized Content-Length -> 413
        with self._connect() as sock:
            sock.sendall(
                f"POST /files/huge.bin HTTP/1.1\r\nHost: localhost\r\nContent-Length: {MAX_BODY_BYTES + 1}\r\n\r\n".encode()
            )
            st_413, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_413, 413)

        # Oversized Headers -> 431
        with self._connect() as sock:
            big_hdr = b"X-Big: " + (b"a" * (MAX_HEADER_BYTES + 64)) + b"\r\n\r\n"
            sock.sendall(b"GET / HTTP/1.1\r\n" + big_hdr)
            st_431, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_431, 431)

    def test_17_rfc_fixes_host_qvalues_expect_100_and_last_modified(self) -> None:
        # Missing Host on HTTP/1.1 -> 400 Bad Request
        with self._connect() as sock:
            sock.sendall(b"GET / HTTP/1.1\r\nUser-Agent: test\r\n\r\n")
            st_400, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_400, 400)

        with self._connect() as sock:
            # Accept-Encoding: gzip;q=0 should NOT compress
            sock.sendall(
                b"GET /echo/no-compress HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip;q=0\r\n\r\n"
            )
            st_q0, _, hdrs_q0, body_q0 = recv_http_response(sock)
            self.assertEqual((st_q0, body_q0), (200, b"no-compress"))
            self.assertNotIn("content-encoding", hdrs_q0)
            self.assertIn("date", hdrs_q0)

            # Accept-Encoding: gzip;q=0.8 should compress
            sock.sendall(
                b"GET /echo/yes-compress HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip;q=0.8\r\n\r\n"
            )
            st_q8, _, hdrs_q8, body_q8 = recv_http_response(sock)
            self.assertEqual(st_q8, 200)
            self.assertEqual(hdrs_q8.get("content-encoding"), "gzip")
            self.assertEqual(gzip.decompress(body_q8), b"yes-compress")

            # Already-compressed image (.png) should NOT be gzipped
            (self.files_path / "img.png").write_bytes(b"\x89PNG\r\n\x1a\n" + b"\x00" * 32)
            sock.sendall(
                b"GET /files/img.png HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: gzip\r\n\r\n"
            )
            st_png, _, hdrs_png, _ = recv_http_response(sock)
            self.assertEqual(st_png, 200)
            self.assertEqual(hdrs_png.get("content-type"), "image/png")
            self.assertNotIn("content-encoding", hdrs_png)
            last_mod = hdrs_png["last-modified"]

            # Conditional If-Modified-Since -> 304 Not Modified
            sock.sendall(
                f"GET /files/img.png HTTP/1.1\r\nHost: localhost\r\nIf-Modified-Since: {last_mod}\r\n\r\n".encode()
            )
            st_304, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_304, 304)

        # Expect: 100-continue upload flow
        with self._connect() as sock:
            payload = b"streamed-after-100-continue"
            sock.sendall(
                f"POST /files/expect100.txt HTTP/1.1\r\nHost: localhost\r\n"
                f"Expect: 100-continue\r\nContent-Length: {len(payload)}\r\n\r\n".encode()
            )
            st_100, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_100, 100)
            sock.sendall(payload)
            st_201, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_201, 201)
            self.assertEqual((self.files_path / "expect100.txt").read_bytes(), payload)

    def test_18_file_browser_delete_and_chunked_stream(self) -> None:
        with self._connect() as sock:
            # GET /api/files lists directory contents
            sock.sendall(b"GET /api/files HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_list, _, _, body_list = recv_http_response(sock)
            self.assertEqual(st_list, 200)
            names = [item["name"] for item in json.loads(body_list.decode("utf-8"))]
            self.assertIn("hello.txt", names)

            # DELETE /files/hello.txt
            sock.sendall(b"DELETE /files/hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_del, _, _, body_del = recv_http_response(sock)
            self.assertEqual(st_del, 200)
            self.assertEqual(json.loads(body_del.decode("utf-8"))["deleted"], "hello.txt")
            self.assertFalse((self.files_path / "hello.txt").exists())

            # Deleting again -> 404
            sock.sendall(b"DELETE /files/hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_404, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_404, 404)

            # GET /stream -> Transfer-Encoding: chunked response
            sock.sendall(b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_stream, _, hdrs_stream, body_stream = recv_http_response(sock)
            self.assertEqual(st_stream, 200)
            self.assertEqual(hdrs_stream.get("transfer-encoding"), "chunked")
            self.assertIn(b"Transfer-Encoding chunked", body_stream)

    def test_19_large_file_streaming(self) -> None:
        big_data = (b"0123456789ABCDEF" * ((CACHE_MAX_FILE_BYTES // 16) + 2048))
        (self.files_path / "large.bin").write_bytes(big_data)
        with self._connect() as sock:
            sock.sendall(b"GET /files/large.bin HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st, _, hdrs, body = recv_http_response(sock)
            self.assertEqual(st, 200)
            self.assertEqual(int(hdrs["content-length"]), len(big_data))
            self.assertEqual(hashlib.sha256(body).hexdigest(), hashlib.sha256(big_data).hexdigest())

    def test_20_websocket_101_live_push_and_ping_pong(self) -> None:
        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        expected_accept = base64.b64encode(
            hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()
        ).decode("ascii")

        with self._connect() as sock:
            sock.sendall(
                f"GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Key: {ws_key}\r\n"
                f"Sec-WebSocket-Version: 13\r\n\r\n".encode("ascii")
            )
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                buf.extend(sock.recv(4096))
            head_end = buf.index(b"\r\n\r\n")
            head = bytes(buf[:head_end]).decode("ascii")
            ws_buf = bytearray(buf[head_end + 4 :])
            self.assertIn("HTTP/1.1 101 Switching Protocols", head)
            self.assertIn(f"Sec-WebSocket-Accept: {expected_accept}", head)

            while True:
                frame = try_decode_ws_frame(ws_buf)
                if frame is not None:
                    break
                ws_buf.extend(sock.recv(4096))
            opcode, payload = frame
            self.assertEqual(opcode, 0x1)
            msg = json.loads(payload.decode("utf-8"))
            self.assertEqual(msg["stats"]["mode"], self.server_mode)

            # Send masked ping frame (opcode 0x9) -> expect pong (0xA)
            mask = b"\x12\x34\x56\x78"
            ping_body = b"hi"
            masked_body = bytes(b ^ mask[i % 4] for i, b in enumerate(ping_body))
            sock.sendall(bytes([0x89, 0x80 | len(ping_body)]) + mask + masked_body)
            while True:
                pong = try_decode_ws_frame(ws_buf)
                if pong is not None:
                    break
                ws_buf.extend(sock.recv(4096))
            self.assertEqual(pong, (0xA, ping_body))

            # Send masked close frame (0x8)
            sock.sendall(bytes([0x88, 0x80]) + mask)

    def test_21_static_index_rest_crud_api_and_form_web_app(self) -> None:
        with self._connect() as sock:
            # 1. GET /files/ serves index.html automatically (Simple Web Server)
            sock.sendall(b"GET /files/ HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_idx, _, hdrs_idx, body_idx = recv_http_response(sock)
            self.assertEqual(st_idx, 200)
            self.assertIn("text/html", hdrs_idx.get("content-type", ""))
            self.assertIn(b"Static Site Works", body_idx)

            # Subdirectory without index.html renders directory listing
            sub = self.files_path / "docs"
            sub.mkdir()
            (sub / "guide.txt").write_text("hi", encoding="utf-8")
            sock.sendall(b"GET /files/docs/ HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_dir, _, _, body_dir = recv_http_response(sock)
            self.assertEqual(st_dir, 200)
            self.assertIn(b"guide.txt", body_dir)

            # 2. RESTful JSON CRUD API (/api/notes)
            create_body = b'{"title":"First","body":"Hello REST"}'
            sock.sendall(
                f"POST /api/notes HTTP/1.1\r\nHost: localhost\r\n"
                f"Content-Type: application/json\r\nContent-Length: {len(create_body)}\r\n\r\n".encode()
                + create_body
            )
            st_c, _, _, b_c = recv_http_response(sock)
            self.assertEqual(st_c, 201)
            created = json.loads(b_c.decode("utf-8"))
            nid = created["id"]
            self.assertEqual(created["title"], "First")

            upd_body = b'{"title":"Updated","body":"Edited"}'
            sock.sendall(
                f"PUT /api/notes/{nid} HTTP/1.1\r\nHost: localhost\r\n"
                f"Content-Type: application/json\r\nContent-Length: {len(upd_body)}\r\n\r\n".encode()
                + upd_body
            )
            st_u, _, _, b_u = recv_http_response(sock)
            self.assertEqual(st_u, 200)
            self.assertEqual(json.loads(b_u.decode("utf-8"))["title"], "Updated")

            sock.sendall(f"GET /api/notes/{nid} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            st_g, _, _, b_g = recv_http_response(sock)
            self.assertEqual(st_g, 200)
            self.assertEqual(json.loads(b_g.decode("utf-8"))["body"], "Edited")

            sock.sendall(f"DELETE /api/notes/{nid} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            st_d, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_d, 200)

            sock.sendall(f"GET /api/notes/{nid} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            st_404, _, _, _ = recv_http_response(sock)
            self.assertEqual(st_404, 404)

            # 3. Server-rendered HTML form Web App (/app)
            form_body = b"title=Demo+Note&body=From+HTML+Form"
            sock.sendall(
                f"POST /app HTTP/1.1\r\nHost: localhost\r\n"
                f"Content-Type: application/x-www-form-urlencoded\r\n"
                f"Content-Length: {len(form_body)}\r\n\r\n".encode()
                + form_body
            )
            st_p, _, hdrs_p, _ = recv_http_response(sock)
            self.assertEqual(st_p, 303)
            self.assertEqual(hdrs_p.get("location"), "/app")

            sock.sendall(b"GET /app HTTP/1.1\r\nHost: localhost\r\n\r\n")
            st_app, _, hdrs_app, body_app = recv_http_response(sock)
            self.assertEqual(st_app, 200)
            self.assertIn("text/html", hdrs_app.get("content-type", ""))
            self.assertIn(b"Demo Note", body_app)


class TestThreadPoolEngine(CoreStagesMixin, unittest.TestCase):
    server_mode = "threadpool"


class TestSelectorEventLoopEngine(CoreStagesMixin, unittest.TestCase):
    server_mode = "selector"


def _der_len(n: int) -> bytes:
    if n < 0x80:
        return bytes([n])
    b = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return bytes([0x80 | len(b)]) + b


def _der_tlv(tag: int, val: bytes) -> bytes:
    return bytes([tag]) + _der_len(len(val)) + val


def _der_int(n: int) -> bytes:
    b = n.to_bytes(max(1, (n.bit_length() + 8) // 8), "big")
    return _der_tlv(0x02, b)


def _generate_test_cert(cert_path: Path, key_path: Path) -> bool:
    """Generate a valid self-signed RSA X.509 certificate in PEM format."""
    try:
        import base64
        from Crypto.Hash import SHA256
        from Crypto.PublicKey import RSA
        from Crypto.Signature import pkcs1_15
    except ImportError:
        import shutil
        import subprocess

        openssl_bin = shutil.which("openssl")
        if not openssl_bin:
            return False
        res = subprocess.run(
            [
                openssl_bin,
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-keyout",
                str(key_path),
                "-out",
                str(cert_path),
                "-days",
                "1",
                "-nodes",
                "-subj",
                "/CN=127.0.0.1",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return res.returncode == 0

    key = RSA.generate(2048)
    key_path.write_bytes(key.export_key("PEM"))

    # AlgorithmIdentifier: sha256WithRSAEncryption (1.2.840.113549.1.1.11) + NULL
    oid_sha256_rsa = b"\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x01\x0b\x05\x00"
    alg_id = _der_tlv(0x30, oid_sha256_rsa)

    # Subject / Issuer: CN=127.0.0.1
    oid_cn = b"\x06\x03\x55\x04\x03" + _der_tlv(0x0C, b"127.0.0.1")
    name = _der_tlv(0x30, _der_tlv(0x31, _der_tlv(0x30, oid_cn)))

    # Validity: UTCTime 2025-01-01 to 2035-01-01
    validity = _der_tlv(0x30, _der_tlv(0x17, b"250101000000Z") + _der_tlv(0x17, b"350101000000Z"))

    # SubjectPublicKeyInfo (DER from pycryptodome)
    spki = key.publickey().export_key("DER")

    tbs = _der_tlv(
        0x30,
        _der_tlv(0xA0, _der_int(2))  # v3
        + _der_int(1)
        + alg_id
        + name
        + validity
        + name
        + spki,
    )
    sig = pkcs1_15.new(key).sign(SHA256.new(tbs))
    cert_der = _der_tlv(0x30, tbs + alg_id + _der_tlv(0x03, b"\x00" + sig))
    b64 = base64.encodebytes(cert_der).decode("ascii")
    cert_path.write_text(f"-----BEGIN CERTIFICATE-----\n{b64}-----END CERTIFICATE-----\n", encoding="ascii")
    return True


class TestHardeningAndTLS(unittest.TestCase):
    def test_rate_limiter_429(self) -> None:
        srv = HttpServer(host="127.0.0.1", port=0, mode="threadpool", rate_limit=3)
        port = srv.start()
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                statuses = []
                for _ in range(4):
                    sock.sendall(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    st, _, _, _ = recv_http_response(sock)
                    statuses.append(st)
                self.assertEqual(statuses[:3], [200, 200, 200])
                self.assertEqual(statuses[3], 429)
        finally:
            srv.stop()

    def test_https_tls_threadpool_and_selector_engines(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cert = tmp_path / "cert.pem"
            key = tmp_path / "key.pem"
            if not _generate_test_cert(cert, key):
                self.skipTest("pycryptodome required for self-signed TLS test")
            for mode in ("threadpool", "selector"):
                with self.subTest(mode=mode):
                    srv = HttpServer(host="127.0.0.1", port=0, mode=mode, tls_cert=cert, tls_key=key)
                    port = srv.start()
                    try:
                        client_ctx = ssl.create_default_context()
                        client_ctx.check_hostname = False
                        client_ctx.verify_mode = ssl.CERT_NONE
                        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as raw:
                            with client_ctx.wrap_socket(raw, server_hostname="127.0.0.1") as tls_sock:
                                tls_sock.sendall(b"GET /echo/secure-tls HTTP/1.1\r\nHost: localhost\r\n\r\n")
                                st, _, _, body = recv_http_response(tls_sock)
                                self.assertEqual((st, body), (200, b"secure-tls"))
                    finally:
                        srv.stop()

    def test_rate_limiter_prunes_stale_ips_and_cli_parse_args(self) -> None:
        limiter = RateLimiter(max_per_second=5)
        limiter.allow("10.0.0.1")
        limiter.allow("10.0.0.2")
        pruned = limiter.prune_stale(cutoff=1e18)
        self.assertEqual(pruned, 2)

        args = parse_args(["--port", "9090", "--mode", "selector", "--processes", "2", "--rate-limit", "50", "--access-log", "--auth-token", "secret123"])
        self.assertEqual(
            (args.port, args.mode, args.processes, args.rate_limit, args.access_log, args.auth_token),
            (9090, "selector", 2, 50, True, "secret123"),
        )

    def test_auth_token_401_and_notes_store_cap(self) -> None:
        store = NotesStore(max_entries=2)
        store.create("n1", "a")
        store.create("n2", "b")
        store.create("n3", "c")
        self.assertEqual([n["title"] for n in store.list_all()], ["n2", "n3"])

        srv = HttpServer(host="127.0.0.1", port=0, mode="selector", auth_token="top-secret")
        port = srv.start()
        try:
            # Read routes stay open
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                sock.sendall(b"GET /api/notes HTTP/1.1\r\nHost: localhost\r\n\r\n")
                st, _, _, _ = recv_http_response(sock)
                self.assertEqual(st, 200)

                # Mutating route without token -> 401
                body = b'{"title":"hacked"}'
                sock.sendall(
                    f"POST /api/notes HTTP/1.1\r\nHost: localhost\r\nContent-Length: {len(body)}\r\n\r\n".encode()
                    + body
                )
                st_401, _, hdrs_401, _ = recv_http_response(sock)
                self.assertEqual(st_401, 401)
                self.assertEqual(hdrs_401.get("www-authenticate"), "Bearer")

            # Valid Bearer token -> 201
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                body = b'{"title":"authed"}'
                sock.sendall(
                    f"POST /api/notes HTTP/1.1\r\nHost: localhost\r\n"
                    f"Authorization: Bearer top-secret\r\nContent-Length: {len(body)}\r\n\r\n".encode()
                    + body
                )
                st_201, _, _, _ = recv_http_response(sock)
                self.assertEqual(st_201, 201)
        finally:
            srv.stop()

    def test_multiprocess_worker_server(self) -> None:
        srv = MultiProcessHttpServer(host="127.0.0.1", port=0, mode="selector", processes=2)
        port = srv.start()
        try:
            pids = set()
            for i in range(8):
                with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
                    sock.sendall(f"GET /echo/mp-{i} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode("ascii"))
                    st, _, _, body = recv_http_response(sock)
                    self.assertEqual((st, body.decode("ascii")), (200, f"mp-{i}"))
                    sock.sendall(b"GET /api/stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    st2, _, _, stats_raw = recv_http_response(sock)
                    self.assertEqual(st2, 200)
                    pids.add(json.loads(stats_raw.decode("utf-8"))["pid"])
            self.assertGreaterEqual(len(pids), 1)
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
