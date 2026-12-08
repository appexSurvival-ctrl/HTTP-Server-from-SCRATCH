"""Self-contained interactive Web Dashboard served directly by our raw-socket HTTP/1.1 server."""

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PromptWars HTTP/1.1 Server — Live Control Center</title>
  <style>
    :root {
      --bg: #0b1120;
      --card: #131c31;
      --card-alt: #19243e;
      --border: #263554;
      --cyan: #22d3ee;
      --blue: #6366f1;
      --green: #34d399;
      --amber: #fbbf24;
      --rose: #fb7185;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --mono: Consolas, "Courier New", monospace;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: "Segoe UI", system-ui, -apple-system, sans-serif;
      background: radial-gradient(circle at top right, #172554 0%, var(--bg) 55%);
      color: var(--text);
      min-height: 100vh;
      padding: 24px;
    }
    .container { max-width: 1220px; margin: 0 auto; }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      padding-bottom: 18px;
      border-bottom: 1px solid var(--border);
      margin-bottom: 22px;
    }
    .badge {
      display: inline-block;
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      letter-spacing: 0.04em;
      background: rgba(34, 211, 238, 0.14);
      color: var(--cyan);
      border: 1px solid rgba(34, 211, 238, 0.4);
      margin-bottom: 6px;
    }
    h1 { font-size: 26px; font-weight: 700; }
    .sub { color: var(--muted); font-size: 14px; margin-top: 4px; }
    .pill-row { display: flex; gap: 10px; flex-wrap: wrap; }
    .pill {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 12px;
      font-size: 13px;
      color: var(--muted);
    }
    .pill strong { color: var(--green); }
    .grid-4 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 14px;
      margin-bottom: 20px;
    }
    .stat-card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
      position: relative;
      overflow: hidden;
    }
    .stat-card::before {
      content: "";
      position: absolute;
      top: 0; left: 0; right: 0; height: 3px;
      background: var(--accent, var(--cyan));
    }
    .stat-label { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .stat-value { font-size: 28px; font-weight: 700; margin-top: 6px; font-family: var(--mono); }
    .stat-note { font-size: 12px; color: var(--muted); margin-top: 4px; }
    .grid-2 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
      gap: 18px;
      margin-bottom: 20px;
    }
    .panel {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 18px;
    }
    .panel h2 { font-size: 17px; margin-bottom: 10px; color: var(--cyan); }
    .row { display: flex; gap: 8px; margin-bottom: 10px; flex-wrap: wrap; }
    input[type="text"], textarea {
      flex: 1;
      min-width: 170px;
      background: #090e1a;
      border: 1px solid var(--border);
      color: var(--text);
      border-radius: 8px;
      padding: 9px 12px;
      font-family: var(--mono);
      font-size: 13px;
    }
    button {
      background: linear-gradient(135deg, var(--cyan), var(--blue));
      color: #06101f;
      border: none;
      border-radius: 8px;
      padding: 8px 13px;
      font-weight: 700;
      font-size: 12.5px;
      cursor: pointer;
    }
    button.secondary {
      background: var(--card-alt);
      color: var(--text);
      border: 1px solid var(--border);
    }
    button.danger {
      background: rgba(251, 113, 133, 0.16);
      color: var(--rose);
      border: 1px solid rgba(251, 113, 133, 0.45);
      padding: 4px 9px;
      font-size: 11.5px;
    }
    button:hover { opacity: 0.92; }
    pre {
      background: #090e1a;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      font-family: var(--mono);
      font-size: 12px;
      color: #cbd5e1;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-word;
      max-height: 210px;
    }
    .list-box {
      max-height: 230px;
      overflow-y: auto;
      font-family: var(--mono);
      font-size: 12px;
      background: #090e1a;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px;
    }
    .list-item {
      padding: 6px 4px;
      border-bottom: 1px solid rgba(51, 65, 85, 0.45);
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }
    .list-item:last-child { border-bottom: none; }
    .status-2xx { color: var(--green); font-weight: 700; }
    .status-3xx { color: var(--amber); font-weight: 700; }
    .status-4xx { color: var(--rose); font-weight: 700; }
    .hint { font-size: 12px; color: var(--muted); margin-bottom: 10px; line-height: 1.45; }
    .meta { color: var(--muted); font-size: 11.5px; }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <span class="badge">LIVE CUSTOM HTTP/1.1 ENGINE</span>
        <h1>PromptWars HTTP/1.1 Server Control Center</h1>
        <p class="sub">Served directly from raw Python TCP sockets — zero Flask, zero Django, zero external HTTP frameworks.</p>
      </div>
      <div class="pill-row">
        <div class="pill">Engine: <strong id="engine-mode">loading...</strong></div>
        <div class="pill">Protocol: <strong>HTTP/1.1 Keep-Alive</strong></div>
        <div class="pill">RFC 9112: <strong>Host, Date, Range, ETag, Chunked</strong></div>
      </div>
    </header>

    <section class="grid-4">
      <div class="stat-card" style="--accent: var(--cyan);">
        <div class="stat-label">Total Requests</div>
        <div class="stat-value" id="st-reqs">0</div>
        <div class="stat-note">Served across all routes</div>
      </div>
      <div class="stat-card" style="--accent: var(--blue);">
        <div class="stat-label">Active Connections</div>
        <div class="stat-value" id="st-active">0</div>
        <div class="stat-note">Total accepted: <span id="st-conns">0</span></div>
      </div>
      <div class="stat-card" style="--accent: var(--green);">
        <div class="stat-label">Gzip Bytes Saved</div>
        <div class="stat-value" id="st-saved">0 B</div>
        <div class="stat-note">Compressed responses: <span id="st-gzip">0</span></div>
      </div>
      <div class="stat-card" style="--accent: var(--amber);">
        <div class="stat-label">Cache Hits / Keep-Alive</div>
        <div class="stat-value"><span id="st-cache">0</span> / <span id="st-ka">0</span></div>
        <div class="stat-note">Pre-compressed LRU cache &amp; reused sockets</div>
      </div>
    </section>

    <section class="grid-2">
      <div class="panel">
        <h2>1. Echo, Headers &amp; Wire Inspector</h2>
        <p class="hint">Inspects raw HTTP response headers (<code>Date</code>, <code>Content-Encoding</code>, <code>Keep-Alive</code>) or tests <code>/stream</code> chunked encoding.</p>
        <div class="row">
          <input type="text" id="echo-input" value="PromptWars-HTTP-Server-Demo-Repeated-Repeated-Repeated" />
          <button onclick="runEcho()">Test /echo</button>
          <button class="secondary" onclick="runUserAgent()">/user-agent</button>
          <button class="secondary" onclick="runStream()">/stream (Chunked)</button>
        </div>
        <pre id="echo-out">Click any button above to inspect the live HTTP/1.1 wire headers &amp; body...</pre>
      </div>

      <div class="panel">
        <h2>2. File Upload, Range &amp; Directory Explorer</h2>
        <p class="hint">Upload via <code>POST /files/&lt;name&gt;</code>, fetch full or <code>Range: bytes=0-9</code>, or manage files in <code>--directory</code>.</p>
        <div class="row">
          <input type="text" id="file-name" value="promptwars-demo.txt" placeholder="filename" />
          <button onclick="uploadFile()">POST</button>
          <button class="secondary" onclick="downloadFile(false)">GET</button>
          <button class="secondary" onclick="downloadFile(true)">Range 0-9</button>
        </div>
        <textarea id="file-content" rows="2">Hello from the raw TCP HTTP/1.1 file server!</textarea>
        <pre id="file-out" style="margin-top: 8px; margin-bottom: 10px;">Upload or fetch a file to inspect ETag, Last-Modified &amp; Range headers...</pre>
        <div class="list-box" id="file-list">Loading directory...</div>
      </div>
    </section>

    <section class="grid-2">
      <div class="panel">
        <h2>3. Concurrency &amp; Keep-Alive Burst Test</h2>
        <p class="hint">Fires 15 parallel requests from your browser to prove concurrent + persistent connection handling.</p>
        <div class="row">
          <button onclick="runConcurrencyBurst()">Run 15 Concurrent Requests</button>
        </div>
        <pre id="burst-out">Ready to benchmark concurrent requests...</pre>
      </div>

      <div class="panel">
        <h2>4. Live Request Telemetry Feed (Latency &amp; Wire Bytes)</h2>
        <p class="hint">Auto-updates every 1.5 seconds from <code>GET /api/stats</code>.</p>
        <div class="list-box" id="log-feed">Waiting for requests...</div>
      </div>
    </section>
  </div>

  <script>
    function formatWireResponse(method, path, res, bodyText) {
      const hdrLines = [];
      res.headers.forEach((v, k) => hdrLines.push(`${k}: ${v}`));
      return `> ${method} ${path} HTTP/1.1\n< HTTP/1.1 ${res.status} ${res.statusText}\n` +
        hdrLines.join("\n") + `\n\n${bodyText}`;
    }

    async function runEcho() {
      const val = encodeURIComponent(document.getElementById("echo-input").value || "hello");
      const path = "/echo/" + val;
      const res = await fetch(path);
      const text = await res.text();
      document.getElementById("echo-out").textContent = formatWireResponse("GET", path, res, text);
      refreshAll();
    }

    async function runUserAgent() {
      const res = await fetch("/user-agent");
      const text = await res.text();
      document.getElementById("echo-out").textContent = formatWireResponse("GET", "/user-agent", res, text);
      refreshAll();
    }

    async function runStream() {
      const res = await fetch("/stream");
      const text = await res.text();
      document.getElementById("echo-out").textContent = formatWireResponse("GET", "/stream", res, text);
      refreshAll();
    }

    async function uploadFile() {
      const name = document.getElementById("file-name").value.trim() || "demo.txt";
      const body = document.getElementById("file-content").value;
      const res = await fetch("/files/" + encodeURIComponent(name), {
        method: "POST",
        headers: { "Content-Type": "application/octet-stream" },
        body
      });
      document.getElementById("file-out").textContent =
        `POST /files/${name} -> ${res.status} ${res.statusText}`;
      refreshAll();
    }

    async function downloadFile(useRange, explicitName) {
      const name = explicitName || document.getElementById("file-name").value.trim() || "demo.txt";
      if (explicitName) document.getElementById("file-name").value = explicitName;
      const headers = useRange ? { "Range": "bytes=0-9" } : {};
      const res = await fetch("/files/" + encodeURIComponent(name), { headers });
      const text = await res.text();
      document.getElementById("file-out").textContent =
        formatWireResponse("GET", "/files/" + name, res, text);
      refreshAll();
    }

    async function deleteFile(name) {
      const res = await fetch("/files/" + encodeURIComponent(name), { method: "DELETE" });
      const text = await res.text();
      document.getElementById("file-out").textContent =
        `DELETE /files/${name} -> ${res.status} ${res.statusText}\n${text}`;
      refreshAll();
    }

    async function runConcurrencyBurst() {
      const t0 = performance.now();
      const jobs = Array.from({ length: 15 }, (_, i) =>
        fetch(`/echo/burst-worker-${i + 1}`).then(r => r.text().then(b => `${r.status}:${b}`))
      );
      const results = await Promise.all(jobs);
      const elapsed = (performance.now() - t0).toFixed(1);
      document.getElementById("burst-out").textContent =
        `Completed 15 parallel requests in ${elapsed} ms\n` + results.join(" | ");
      refreshAll();
    }

    async function refreshFiles() {
      try {
        const res = await fetch("/api/files");
        const files = await res.json();
        const box = document.getElementById("file-list");
        if (!files.length) {
          box.innerHTML = '<span class="meta">No files in directory yet. Use POST above to upload one.</span>';
          return;
        }
        box.innerHTML = files.map(f => {
          const safe = encodeURIComponent(f.name);
          return `<div class="list-item">
            <span><strong>${f.name}</strong> <span class="meta">(${f.size} B, ${f.mime_type})</span></span>
            <span>
              <button class="secondary" style="padding:3px 8px;font-size:11px;" onclick="downloadFile(false, decodeURIComponent('${safe}'))">Inspect</button>
              <button class="danger" onclick="deleteFile(decodeURIComponent('${safe}'))">Delete</button>
            </span>
          </div>`;
        }).join("");
      } catch (e) {}
    }

    async function refreshStats() {
      try {
        const res = await fetch("/api/stats");
        const data = await res.json();
        document.getElementById("engine-mode").textContent = data.mode + (data.tls ? " + TLS" : "");
        document.getElementById("st-reqs").textContent = data.total_requests;
        document.getElementById("st-active").textContent = data.active_connections;
        document.getElementById("st-conns").textContent = data.total_connections;
        document.getElementById("st-saved").textContent = data.gzip_bytes_saved + " B";
        document.getElementById("st-gzip").textContent = data.gzip_responses;
        document.getElementById("st-cache").textContent = data.cache_hits;
        document.getElementById("st-ka").textContent = data.keepalive_reuses;

        const feed = document.getElementById("log-feed");
        feed.innerHTML = (data.recent_requests || []).slice().reverse().map(item => {
          const cls = item.status < 300 ? "status-2xx" : (item.status < 400 ? "status-3xx" : "status-4xx");
          return `<div class="list-item">
            <span>${item.method} ${item.path} <span class="meta">(${item.bytes}B, ${item.latency_ms}ms)</span></span>
            <span class="${cls}">${item.status}</span>
          </div>`;
        }).join("") || "No requests recorded yet.";
      } catch (e) {}
    }

    function refreshAll() {
      refreshStats();
      refreshFiles();
    }

    refreshAll();
    setInterval(refreshAll, 1500);
  </script>
</body>
</html>
"""
