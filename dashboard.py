"""Built-in request inspector and file console served by the HTTP/1.1 server."""

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>HTTP/1.1 Server Inspector</title>
  <style>
    :root {
      --bg: #f6f8fa;
      --surface: #ffffff;
      --surface-muted: #f1f5f9;
      --border: #d0d7de;
      --text: #1f2328;
      --muted: #59636e;
      --primary: #0969da;
      --green: #1a7f37;
      --amber: #9a6700;
      --red: #cf222e;
      --mono: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 24px;
      line-height: 1.45;
    }
    .wrap { max-width: 1120px; margin: 0 auto; }
    header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: flex-end;
      gap: 12px;
      padding-bottom: 16px;
      border-bottom: 1px solid var(--border);
      margin-bottom: 20px;
    }
    h1 { font-size: 22px; font-weight: 600; }
    .sub { font-size: 13.5px; color: var(--muted); margin-top: 3px; }
    .tags { display: flex; gap: 8px; flex-wrap: wrap; }
    .tag {
      font-size: 12px;
      padding: 4px 10px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 6px;
      color: var(--muted);
    }
    .tag strong { color: var(--text); }
    .stats {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 12px;
      margin-bottom: 18px;
    }
    .stat {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 14px 16px;
    }
    .stat-k { font-size: 12px; color: var(--muted); }
    .stat-v { font-size: 24px; font-weight: 600; font-family: var(--mono); margin-top: 4px; }
    .stat-s { font-size: 11.5px; color: var(--muted); margin-top: 2px; }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 16px;
    }
    .card h2 { font-size: 15px; font-weight: 600; margin-bottom: 6px; }
    .hint { font-size: 12.5px; color: var(--muted); margin-bottom: 10px; }
    .row { display: flex; gap: 8px; margin-bottom: 10px; flex-wrap: wrap; }
    input[type="text"], textarea {
      flex: 1;
      min-width: 170px;
      background: var(--surface);
      border: 1px solid var(--border);
      color: var(--text);
      border-radius: 6px;
      padding: 7px 10px;
      font-family: var(--mono);
      font-size: 12.5px;
    }
    button {
      background: var(--primary);
      color: #ffffff;
      border: 1px solid rgba(27, 31, 36, 0.15);
      border-radius: 6px;
      padding: 7px 12px;
      font-weight: 500;
      font-size: 12.5px;
      cursor: pointer;
    }
    button.sec {
      background: var(--surface-muted);
      color: var(--text);
      border-color: var(--border);
    }
    button.del {
      background: #ffffff;
      color: var(--red);
      border-color: var(--border);
      padding: 3px 8px;
      font-size: 11.5px;
    }
    button:hover { filter: brightness(0.96); }
    pre {
      background: #0d1117;
      color: #e6edf3;
      border-radius: 6px;
      padding: 11px;
      font-family: var(--mono);
      font-size: 12px;
      overflow-x: auto;
      white-space: pre-wrap;
      word-break: break-word;
      max-height: 205px;
    }
    .list {
      max-height: 210px;
      overflow-y: auto;
      border: 1px solid var(--border);
      border-radius: 6px;
      background: var(--bg);
      padding: 6px 10px;
      font-family: var(--mono);
      font-size: 12px;
    }
    .item {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      padding: 6px 0;
      border-bottom: 1px solid var(--border);
    }
    .item:last-child { border-bottom: none; }
    .meta { color: var(--muted); font-size: 11.5px; }
    .c2 { color: var(--green); font-weight: 600; }
    .c3 { color: var(--amber); font-weight: 600; }
    .c4 { color: var(--red); font-weight: 600; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>HTTP/1.1 Server Inspector</h1>
        <p class="sub">Local test console running on our socket-based Python server.</p>
      </div>
      <div class="tags">
        <span class="tag">Engine: <strong id="engine-mode">loading...</strong></span>
        <span class="tag">PID: <strong id="server-pid">-</strong></span>
        <span class="tag">Feed: <strong id="ws-state">connecting...</strong></span>
        <button class="sec" id="poll-btn" onclick="togglePolling()">Pause Live</button>
        <button class="sec" onclick="refreshAll()">Refresh</button>
      </div>
    </header>

    <section class="stats">
      <div class="stat">
        <div class="stat-k">Requests Handled</div>
        <div class="stat-v" id="st-reqs">0</div>
        <div class="stat-s">Across all endpoints</div>
      </div>
      <div class="stat">
        <div class="stat-k">Active Sockets</div>
        <div class="stat-v" id="st-active">0</div>
        <div class="stat-s">Total accepted: <span id="st-conns">0</span></div>
      </div>
      <div class="stat">
        <div class="stat-k">Gzip Savings</div>
        <div class="stat-v" id="st-saved">0 B</div>
        <div class="stat-s">Compressed responses: <span id="st-gzip">0</span></div>
      </div>
      <div class="stat">
        <div class="stat-k">Cache Hits / Keep-Alive</div>
        <div class="stat-v"><span id="st-cache">0</span> / <span id="st-ka">0</span></div>
        <div class="stat-s">File cache &amp; reused connections</div>
      </div>
    </section>

    <section class="grid">
      <div class="card">
        <h2>Request &amp; Header Inspector</h2>
        <p class="hint">Check response headers (<code>Date</code>, <code>Content-Encoding</code>, <code>Keep-Alive</code>) or chunked streaming.</p>
        <div class="row">
          <input type="text" id="echo-input" value="hello-http-server-repeated-repeated-repeated" />
          <button onclick="runEcho()">GET /echo</button>
          <button class="sec" onclick="runUserAgent()">/user-agent</button>
          <button class="sec" onclick="runStream()">/stream</button>
        </div>
        <pre id="echo-out">Run a request above to view response headers and body.</pre>
      </div>

      <div class="card">
        <h2>Files &amp; Byte Ranges (/files/*)</h2>
        <p class="hint">Upload with <code>POST</code> (writes directly to <code id="server-dir">disk</code>), read full or <code>Range: bytes=0-9</code>, or delete below.</p>
        <div class="row">
          <input type="text" id="file-name" value="notes.txt" placeholder="filename" />
          <button onclick="uploadFile()">POST</button>
          <button class="sec" onclick="downloadFile(false)">GET</button>
          <button class="sec" onclick="downloadFile(true)">Range 0-9</button>
        </div>
        <textarea id="file-content" rows="2">Sample text uploaded through raw TCP sockets.</textarea>
        <pre id="file-out" style="margin-top: 8px; margin-bottom: 10px;">Upload or fetch a file to inspect ETag and Last-Modified headers.</pre>
        <div class="list" id="file-list">Loading files...</div>
      </div>
    </section>

    <section class="grid">
      <div class="card">
        <h2>Concurrency Check</h2>
        <p class="hint">Sends 15 parallel requests from the browser and measures total round-trip time.</p>
        <div class="row">
          <button onclick="runConcurrencyBurst()">Send 15 Parallel Requests</button>
        </div>
        <pre id="burst-out">Click to run parallel requests.</pre>
      </div>

      <div class="card">
        <h2>Recent Requests</h2>
        <p class="hint">Polls <code>GET /api/stats</code> every 1.5s.</p>
        <div class="list" id="log-feed">No requests yet.</div>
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
      const name = document.getElementById("file-name").value.trim() || "notes.txt";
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
      const name = explicitName || document.getElementById("file-name").value.trim() || "notes.txt";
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
        fetch(`/echo/worker-${i + 1}`).then(r => r.text().then(b => `${r.status}:${b}`))
      );
      const results = await Promise.all(jobs);
      const elapsed = (performance.now() - t0).toFixed(1);
      document.getElementById("burst-out").textContent =
        `Finished 15 parallel requests in ${elapsed} ms\n` + results.join(" | ");
      refreshAll();
    }

    function renderFiles(files) {
      const box = document.getElementById("file-list");
      if (!files.length) {
        box.innerHTML = '<span class="meta">Directory is empty. Upload a file above.</span>';
        return;
      }
      box.innerHTML = files.map(f => {
        const safe = encodeURIComponent(f.name);
        return `<div class="item">
          <span><strong>${f.name}</strong> <span class="meta">(${f.size} B, ${f.mime_type})</span></span>
          <span>
            <button class="sec" style="padding:3px 8px;font-size:11.5px;" onclick="downloadFile(false, decodeURIComponent('${safe}'))">Open</button>
            <button class="del" onclick="deleteFile(decodeURIComponent('${safe}'))">Delete</button>
          </span>
        </div>`;
      }).join("");
    }

    function renderStats(data) {
      document.getElementById("engine-mode").textContent = data.mode + (data.tls ? " + tls" : "");
      document.getElementById("server-pid").textContent = data.pid || "-";
      if (data.directory) document.getElementById("server-dir").textContent = data.directory;
      document.getElementById("st-reqs").textContent = data.total_requests;
      document.getElementById("st-active").textContent = data.active_connections;
      document.getElementById("st-conns").textContent = data.total_connections;
      document.getElementById("st-saved").textContent = data.gzip_bytes_saved + " B";
      document.getElementById("st-gzip").textContent = data.gzip_responses;
      document.getElementById("st-cache").textContent = data.cache_hits;
      document.getElementById("st-ka").textContent = data.keepalive_reuses;

      const feed = document.getElementById("log-feed");
      feed.innerHTML = (data.recent_requests || []).slice().reverse().map(item => {
        const cls = item.status < 300 ? "c2" : (item.status < 400 ? "c3" : "c4");
        return `<div class="item">
          <span>${item.method} ${item.path} <span class="meta">(${item.bytes}B, ${item.latency_ms}ms)</span></span>
          <span class="${cls}">${item.status}</span>
        </div>`;
      }).join("") || "No requests yet.";
    }

    async function refreshFiles() {
      try {
        const res = await fetch("/api/files?poll=1");
        renderFiles(await res.json());
      } catch (e) {}
    }

    async function refreshStats() {
      try {
        const res = await fetch("/api/stats?poll=1");
        renderStats(await res.json());
      } catch (e) {}
    }

    function refreshAll() {
      refreshStats();
      refreshFiles();
    }

    let ws = null;
    let pollTimer = null;
    let livePaused = false;

    function startFallbackPoll() {
      if (!pollTimer && !livePaused) {
        pollTimer = setInterval(refreshAll, 1500);
      }
    }

    function connectWebSocket() {
      if (livePaused) return;
      const proto = location.protocol === "https:" ? "wss://" : "ws://";
      try {
        ws = new WebSocket(proto + location.host + "/ws");
        ws.onopen = () => {
          document.getElementById("ws-state").textContent = "WebSocket (101)";
          if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
        };
        ws.onmessage = (ev) => {
          if (livePaused) return;
          const msg = JSON.parse(ev.data);
          if (msg.stats) renderStats(msg.stats);
          if (msg.files) renderFiles(msg.files);
        };
        ws.onclose = () => {
          document.getElementById("ws-state").textContent = livePaused ? "paused" : "polling";
          ws = null;
          startFallbackPoll();
        };
      } catch (e) {
        document.getElementById("ws-state").textContent = "polling";
        startFallbackPoll();
      }
    }

    function togglePolling() {
      const btn = document.getElementById("poll-btn");
      livePaused = !livePaused;
      if (livePaused) {
        if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
        if (ws) { ws.close(); ws = null; }
        document.getElementById("ws-state").textContent = "paused";
        btn.textContent = "Resume Live";
      } else {
        btn.textContent = "Pause Live";
        refreshAll();
        connectWebSocket();
      }
    }

    refreshAll();
    connectWebSocket();
  </script>
</body>
</html>
"""
