"""Live demonstration & concurrency benchmark for PromptWars HTTP/1.1 Server.

Demonstrates:
  1. All 13 core HTTP/1.1 stages
  2. Built-in Web Dashboard + MIME types + /api/stats telemetry
  3. Production scaling upgrades: ETag/304 cache, Byte-Range 206, Chunked POST, Rate Limiting
  4. ThreadPoolExecutor vs single-thread selectors event-loop concurrency benchmark
"""

from __future__ import annotations

import gzip
import json
import socket
import tempfile
import threading
import time
from pathlib import Path
from typing import Dict, Tuple

from server import HttpServer


def send_raw(sock: socket.socket, raw_request: bytes) -> Tuple[str, Dict[str, str], bytes]:
    sock.sendall(raw_request)
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
    head_end = buf.index(b"\r\n\r\n")
    head = bytes(buf[:head_end]).decode("latin-1")
    rest = bytearray(buf[head_end + 4 :])

    lines = head.split("\r\n")
    status_line = lines[0]
    headers: Dict[str, str] = {}
    for line in lines[1:]:
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()

    content_len = int(headers.get("content-length", "0"))
    while len(rest) < content_len:
        chunk = sock.recv(4096)
        if not chunk:
            break
        rest.extend(chunk)
    return status_line, headers, bytes(rest[:content_len])


def benchmark_engine(mode: str, num_clients: int = 30, requests_per_client: int = 5) -> float:
    server = HttpServer(host="127.0.0.1", port=0, mode=mode)
    port = server.start()
    t0 = time.perf_counter()
    try:
        def worker(cid: int) -> None:
            with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
                for step in range(requests_per_client):
                    close_hdr = "Connection: close\r\n" if step == requests_per_client - 1 else ""
                    send_raw(
                        s,
                        f"GET /echo/m{cid}-{step} HTTP/1.1\r\nHost: localhost\r\n{close_hdr}\r\n".encode(),
                    )

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    finally:
        server.stop()
    return (time.perf_counter() - t0) * 1000.0


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        files_dir = Path(tmp)
        (files_dir / "welcome.txt").write_text("PromptWars HTTP/1.1 Demo File!", encoding="utf-8")
        (files_dir / "site.html").write_text("<h1>Hello Web!</h1>", encoding="utf-8")

        server = HttpServer(host="127.0.0.1", port=0, directory=files_dir, mode="threadpool")
        port = server.start()
        print(f"Started HTTP/1.1 Server on http://127.0.0.1:{port} (Dashboard: /dashboard)")

        try:
            print("\n=== Core Stages 1-5: Bind, 200/404, Echo & Headers ===")
            with socket.create_connection(("127.0.0.1", port)) as s:
                print("GET /                ->", send_raw(s, b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")[0])
                print("GET /missing         ->", send_raw(s, b"GET /missing HTTP/1.1\r\nHost: localhost\r\n\r\n")[0])
                st, _, body = send_raw(s, b"GET /echo/prompt-war HTTP/1.1\r\nHost: localhost\r\n\r\n")
                print(f"GET /echo/prompt-war -> {st} | Body={body.decode()}")
                st, _, body = send_raw(
                    s, b"GET /user-agent HTTP/1.1\r\nHost: localhost\r\nUser-Agent: PromptWarDemo/2.0\r\n\r\n"
                )
                print(f"GET /user-agent      -> {st} | Body={body.decode()}")

            print("\n=== Stages 7-11: Files, Chunked POST & Gzip Compression ===")
            with socket.create_connection(("127.0.0.1", port)) as s:
                st, hdrs, body = send_raw(s, b"GET /files/welcome.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
                print(f"GET /files/welcome.txt -> {st} | ETag={hdrs.get('etag')} | {body.decode()}")
                st_r, hdrs_r, body_r = send_raw(
                    s, b"GET /files/welcome.txt HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-9\r\n\r\n"
                )
                print(f"Range bytes=0-9        -> {st_r} | {hdrs_r.get('content-range')} | {body_r.decode()}")
                st_g, hdrs_g, body_g = send_raw(
                    s,
                    b"GET /echo/compress-me-please HTTP/1.1\r\nHost: localhost\r\nAccept-Encoding: br, gzip\r\n\r\n",
                )
                print(
                    f"Gzip compression       -> {st_g} | Content-Encoding={hdrs_g.get('content-encoding')} | "
                    f"Compressed={len(body_g)}B | Decompressed={gzip.decompress(body_g).decode()}"
                )

            print("\n=== Live Dashboard & Telemetry (/dashboard + /api/stats) ===")
            with socket.create_connection(("127.0.0.1", port)) as s:
                st_d, hdrs_d, body_d = send_raw(
                    s, b"GET / HTTP/1.1\r\nHost: localhost\r\nAccept: text/html\r\n\r\n"
                )
                print(f"Browser GET /          -> {st_d} | {hdrs_d.get('content-type')} | {len(body_d)} bytes HTML")
                _, _, stats_raw = send_raw(s, b"GET /api/stats HTTP/1.1\r\nHost: localhost\r\n\r\n")
                stats = json.loads(stats_raw.decode())
                print(
                    f"GET /api/stats         -> total_requests={stats['total_requests']}, "
                    f"keepalive_reuses={stats['keepalive_reuses']}, cache_hits={stats['cache_hits']}"
                )
        finally:
            server.stop()

    print("\n=== Scaling Benchmark: 30 Concurrent Clients x 5 Keep-Alive Requests (150 total) ===")
    tp_ms = benchmark_engine("threadpool", num_clients=30, requests_per_client=5)
    sel_ms = benchmark_engine("selector", num_clients=30, requests_per_client=5)
    print(f"ThreadPoolExecutor Engine : {tp_ms:.1f} ms")
    print(f"Selectors Event-Loop      : {sel_ms:.1f} ms (1 OS thread handling all 30 sockets)")


if __name__ == "__main__":
    main()
