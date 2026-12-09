"""Built-in request inspector and file console served by the HTTP/1.1 server."""

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>HTTP/1.1 Server Inspector</title>
  <style>
    * { box-sizing: border-box; }
    body {
      font-family: Arial, Helvetica, sans-serif;
      font-size: 14px;
      line-height: 1.45;
      color: #222222;
      background: #ffffff;
      margin: 0;
      padding: 20px 28px;
    }
    .page { max-width: 980px; margin: 0 auto; }
    h1 { font-size: 20px; margin: 0 0 4px 0; font-weight: bold; }
    .subtitle { color: #555555; font-size: 13px; margin: 0 0 10px 0; }
    .status-bar {
      background: #f4f4f4;
      border: 1px solid #cccccc;
      padding: 8px 12px;
      font-size: 13px;
      margin-bottom: 16px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
    }
    .status-bar span { margin-right: 12px; }
    table.metrics {
      width: 100%;
      border-collapse: collapse;
      margin-bottom: 18px;
      font-size: 13px;
    }
    table.metrics th, table.metrics td {
      border: 1px solid #cccccc;
      padding: 6px 10px;
      text-align: left;
    }
    table.metrics th { background: #f4f4f4; font-weight: bold; color: #333333; }
    table.metrics td { font-family: "Courier New", Courier, monospace; font-weight: bold; }
    fieldset {
      border: 1px solid #cccccc;
      margin: 0 0 16px 0;
      padding: 12px 14px;
    }
    legend {
      font-weight: bold;
      font-size: 14px;
      padding: 0 6px;
      color: #222222;
    }
    .note { font-size: 12.5px; color: #555555; margin: 0 0 10px 0; }
    .controls { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
    input[type="text"], textarea {
      font-family: "Courier New", Courier, monospace;
      font-size: 13px;
      padding: 5px 8px;
      border: 1px solid #999999;
      color: #111111;
      background: #ffffff;
    }
    input[type="text"] { flex: 1; min-width: 200px; }
    textarea { width: 100%; margin-bottom: 8px; }
    button {
      font-family: Arial, Helvetica, sans-serif;
      font-size: 13px;
      padding: 5px 11px;
      background: #eeeeee;
      color: #111111;
      border: 1px solid #888888;
      cursor: pointer;
    }
    button:hover { background: #e2e2e2; }
    button.primary { background: #333333; color: #ffffff; border-color: #222222; }
    button.primary:hover { background: #444444; }
    button.danger { color: #8b0000; border-color: #aa6666; background: #fff8f8; }
    pre.output {
      background: #f8f8f8;
      border: 1px solid #cccccc;
      padding: 10px;
      margin: 0;
      font-family: "Courier New", Courier, monospace;
      font-size: 12.5px;
      color: #111111;
      white-space: pre-wrap;
      word-break: break-word;
      max-height: 210px;
      overflow-y: auto;
    }
    table.log-table {
      width: 100%;
      border-collapse: collapse;
      font-family: "Courier New", Courier, monospace;
      font-size: 12.5px;
    }
    table.log-table th, table.log-table td {
      border-bottom: 1px solid #e0e0e0;
      padding: 5px 6px;
      text-align: left;
    }
    table.log-table th { font-family: Arial, Helvetica, sans-serif; background: #f4f4f4; }
    .scroll-box { max-height: 210px; overflow-y: auto; border: 1px solid #cccccc; }
    .ok { color: #1b5e20; font-weight: bold; }
    .warn { color: #8a5300; font-weight: bold; }
    .err { color: #8b0000; font-weight: bold; }
    .split { display: flex; gap: 16px; flex-wrap: wrap; }
    .split > fieldset { flex: 1; min-width: 300px; }
  </style>
</head>
<body>
  <div class="page">
    <h1>HTTP/1.1 Server Inspector</h1>
    <p class="subtitle">Local diagnostic page served directly over raw Python sockets.</p>

    <div class="status-bar">
      <div>
        <span>Engine: <strong id="engine-mode">loading...</strong></span>
        <span>PID: <strong id="server-pid">-</strong></span>
        <span>Live feed: <strong id="ws-state">connecting...</strong></span>
      </div>
      <div>
        <button id="poll-btn" onclick="togglePolling()">Pause Live</button>
        <button onclick="refreshAll()">Refresh</button>
      </div>
    </div>

    <table class="metrics">
      <tr>
        <th>Requests Handled</th>
        <th>Active Sockets (Total)</th>
        <th>Keep-Alive Reuses</th>
        <th>Gzip Responses (Saved)</th>
        <th>Cache Hits</th>
      </tr>
      <tr>
        <td id="st-reqs">0</td>
        <td><span id="st-active">0</span> (<span id="st-conns">0</span>)</td>
        <td id="st-ka">0</td>
        <td><span id="st-gzip">0</span> (<span id="st-saved">0 B</span>)</td>
        <td id="st-cache">0</td>
      </tr>
    </table>

    <fieldset>
      <legend>1. Request &amp; Header Check (/echo, /user-agent, /stream)</legend>
      <p class="note">Sends a live request and prints the exact HTTP response headers and body.</p>
      <div class="controls">
        <input type="text" id="echo-input" value="hello-http-server-repeated-repeated-repeated" />
        <button class="primary" onclick="runEcho()">Send /echo</button>
        <button onclick="runUserAgent()">Check /user-agent</button>
        <button onclick="runStream()">Test /stream (Chunked)</button>
      </div>
      <pre class="output" id="echo-out">Output will appear here...</pre>
    </fieldset>

    <fieldset>
      <legend>2. File Operations (/files/*)</legend>
      <p class="note">Directory on disk: <code id="server-dir">-</code></p>
      <div class="controls">
        <input type="text" id="file-name" value="notes.txt" placeholder="filename" />
        <button class="primary" onclick="uploadFile()">POST Upload</button>
        <button onclick="downloadFile(false)">GET Full</button>
        <button onclick="downloadFile(true)">GET Range (0-9)</button>
      </div>
      <textarea id="file-content" rows="2">Sample text uploaded through raw TCP sockets.</textarea>
      <pre class="output" id="file-out" style="margin-bottom: 10px;">Upload or fetch a file to inspect ETag, Last-Modified, or Content-Range.</pre>
      <div class="scroll-box" id="file-list" style="padding: 6px 8px;">Loading files...</div>
    </fieldset>

    <div class="split">
      <fieldset>
        <legend>3. Parallel Request Test</legend>
        <p class="note">Fires 15 requests concurrently and measures total time.</p>
        <div class="controls">
          <button class="primary" onclick="runConcurrencyBurst()">Send 15 Requests</button>
        </div>
        <pre class="output" id="burst-out">Click to run 15 parallel requests.</pre>
      </fieldset>

      <fieldset>
        <legend>4. Recent Requests Log</legend>
        <p class="note">Updates live over WebSocket (<code>/ws</code>) without counting background polls.</p>
        <div class="scroll-box">
          <table class="log-table">
            <thead>
              <tr><th>Method &amp; Path</th><th>Size / Time</th><th>Status</th></tr>
            </thead>
            <tbody id="log-feed">
              <tr><td colspan="3">No requests yet.</td></tr>
            </tbody>
          </table>
        </div>
      </fieldset>
    </div>
  </div>

  <script>
    function escapeHtml(str) {
      return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
    }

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
        box.innerHTML = '<span style="color:#666666;font-size:12.5px;">Directory is empty. Upload a file above.</span>';
        return;
      }
      box.innerHTML = '<table class="log-table"><thead><tr><th>Filename</th><th>Size &amp; Type</th><th>Actions</th></tr></thead><tbody>' +
        files.map(f => {
          const safe = encodeURIComponent(f.name);
          return `<tr>
            <td><strong>${escapeHtml(f.name)}</strong></td>
            <td>${escapeHtml(f.size)} B (${escapeHtml(f.mime_type)})</td>
            <td>
              <button onclick="downloadFile(false, decodeURIComponent('${safe}'))">Open</button>
              <button class="danger" onclick="deleteFile(decodeURIComponent('${safe}'))">Delete</button>
            </td>
          </tr>`;
        }).join("") + '</tbody></table>';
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
      const rows = (data.recent_requests || []).slice().reverse().map(item => {
        const cls = item.status < 300 ? "ok" : (item.status < 400 ? "warn" : "err");
        return `<tr>
          <td>${escapeHtml(item.method)} ${escapeHtml(item.path)}</td>
          <td>${escapeHtml(item.bytes)} B / ${escapeHtml(item.latency_ms)} ms</td>
          <td class="${cls}">${escapeHtml(item.status)}</td>
        </tr>`;
      }).join("");
      feed.innerHTML = rows || '<tr><td colspan="3">No requests yet.</td></tr>';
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
