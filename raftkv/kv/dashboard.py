from __future__ import annotations

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>RaftKV (Python) Cluster Dashboard</title>
  <style>
    :root {
      --bg: #0f172a;
      --panel: #1e293b;
      --border: #334155;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --green: #22c55e;
      --amber: #f59e0b;
      --red: #ef4444;
      --blue: #3b82f6;
      --purple: #a855f7;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 24px;
    }
    .container { max-width: 1180px; margin: 0 auto; }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 24px;
      flex-wrap: wrap;
      gap: 12px;
    }
    h1 { margin: 0; font-size: 1.5rem; }
    .subtitle { color: var(--muted); font-size: 0.9rem; margin-top: 4px; }
    .badge {
      padding: 6px 12px;
      border-radius: 999px;
      font-weight: 600;
      font-size: 0.85rem;
      text-transform: uppercase;
    }
    .healthy { background: rgba(34,197,94,.18); color: var(--green); border: 1px solid rgba(34,197,94,.4); }
    .degraded { background: rgba(245,158,11,.18); color: var(--amber); border: 1px solid rgba(245,158,11,.4); }
    .unhealthy { background: rgba(239,68,68,.18); color: var(--red); border: 1px solid rgba(239,68,68,.4); }
    .grid-metrics {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
      gap: 14px;
      margin-bottom: 24px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
    }
    .metric-label { color: var(--muted); font-size: 0.8rem; margin-bottom: 6px; }
    .metric-value { font-size: 1.5rem; font-weight: 700; }
    .section-title { font-size: 1.05rem; font-weight: 600; margin: 20px 0 12px; }
    .nodes-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
      gap: 16px;
      margin-bottom: 24px;
    }
    .node-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; }
    .role-pill { font-size: 0.78rem; padding: 3px 10px; border-radius: 999px; font-weight: 600; }
    .role-Leader { background: rgba(59,130,246,.2); color: #60a5fa; border: 1px solid rgba(59,130,246,.45); }
    .role-Follower { background: rgba(34,197,94,.16); color: #4ade80; border: 1px solid rgba(34,197,94,.4); }
    .role-Candidate { background: rgba(168,85,247,.18); color: #c084fc; border: 1px solid rgba(168,85,247,.4); }
    .role-Offline { background: rgba(239,68,68,.18); color: #f87171; border: 1px solid rgba(239,68,68,.4); }
    .kv-row { display: flex; justify-content: space-between; padding: 4px 0; font-size: 0.88rem; border-bottom: 1px solid rgba(51,65,85,.5); }
    .kv-row:last-child { border-bottom: none; }
    .muted { color: var(--muted); }
    .controls { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 14px; }
    input {
      background: #0f172a;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px 12px;
      font-size: 0.9rem;
    }
    button {
      background: var(--blue);
      color: white;
      border: none;
      border-radius: 8px;
      padding: 8px 14px;
      font-weight: 600;
      cursor: pointer;
    }
    button.danger { background: var(--red); }
    button.secondary { background: #475569; }
    pre {
      background: #0b1220;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      overflow-x: auto;
      font-size: 0.85rem;
      margin: 0;
    }
  </style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>RaftKV Cluster Monitor (Python)</h1>
      <div class="subtitle" id="sub">Loading cluster state...</div>
    </div>
    <span class="badge" id="health-badge">-</span>
  </header>

  <div class="grid-metrics">
    <div class="card"><div class="metric-label">Current Leader</div><div class="metric-value" id="m-leader">-</div></div>
    <div class="card"><div class="metric-label">Current Term</div><div class="metric-value" id="m-term">-</div></div>
    <div class="card"><div class="metric-label">Nodes Online</div><div class="metric-value" id="m-nodes">-</div></div>
    <div class="card"><div class="metric-label">Commit / Applied</div><div class="metric-value" id="m-commit">-</div></div>
    <div class="card"><div class="metric-label">Successful Writes</div><div class="metric-value" id="m-writes">-</div></div>
    <div class="card"><div class="metric-label">Failed Requests</div><div class="metric-value" id="m-failed">-</div></div>
  </div>

  <div class="section-title">Cluster Nodes &amp; Replication Status</div>
  <div class="nodes-grid" id="nodes-grid"></div>

  <div class="section-title">Key-Value Explorer</div>
  <div class="card">
    <div class="controls">
      <input id="kv-key" placeholder="Key (e.g. user:1)" />
      <input id="kv-val" placeholder="Value (e.g. Abid)" />
      <button onclick="putKey()">PUT</button>
      <button class="secondary" onclick="getKey()">GET</button>
      <button class="danger" onclick="deleteKey()">DELETE</button>
      <button class="secondary" onclick="listKeys()">LIST ALL</button>
    </div>
    <pre id="kv-output">Ready.</pre>
  </div>
</div>

<script>
function escapeHtml(val) {
  return String(val)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

async function refresh() {
  try {
    const res = await fetch('/cluster/status');
    const data = await res.json();
    document.getElementById('sub').textContent = 'Viewing from ' + data.node_id + ' (' + data.role + ') • Keys stored: ' + data.total_keys;
    const badge = document.getElementById('health-badge');
    badge.textContent = data.cluster_health;
    const safeHealth = ['healthy', 'degraded', 'unhealthy'].includes(data.cluster_health) ? data.cluster_health : 'unhealthy';
    badge.className = 'badge ' + safeHealth;

    document.getElementById('m-leader').textContent = data.current_leader || 'None';
    document.getElementById('m-term').textContent = data.term;
    document.getElementById('m-nodes').textContent = data.online_nodes + ' / ' + data.total_nodes;
    document.getElementById('m-commit').textContent = data.commit_index + ' / ' + data.last_applied;
    document.getElementById('m-writes').textContent = data.successful_writes;
    document.getElementById('m-failed').textContent = data.failed_requests;

    const grid = document.getElementById('nodes-grid');
    grid.innerHTML = '';
    for (const n of data.nodes) {
      let repHtml = '';
      if (n.status === 'Leader' && n.peer_replication) {
        repHtml = Object.entries(n.peer_replication).map(([pid, r]) =>
          '<div class="kv-row"><span class="muted">Peer ' + escapeHtml(pid) + '</span><span>next=' + escapeHtml(r.next_index) + ' match=' + escapeHtml(r.match_index) + (r.reachable ? ' ✓' : ' ✗') + '</span></div>'
        ).join('');
      }
      const safeRole = ['Leader', 'Follower', 'Candidate', 'Offline'].includes(n.status) ? n.status : 'Offline';
      const card = document.createElement('div');
      card.className = 'card';
      card.innerHTML =
        '<div class="node-head"><strong>' + escapeHtml(n.id) + '</strong><span class="role-pill role-' + safeRole + '">' + escapeHtml(n.status) + '</span></div>' +
        '<div class="kv-row"><span class="muted">Term</span><span>' + escapeHtml(n.term) + '</span></div>' +
        '<div class="kv-row"><span class="muted">Commit / Applied</span><span>' + escapeHtml(n.commit_index) + ' / ' + escapeHtml(n.last_applied) + '</span></div>' +
        '<div class="kv-row"><span class="muted">Last Log / Snapshot</span><span>' + escapeHtml(n.last_log_index) + ' / ' + escapeHtml(n.snapshot_index) + '</span></div>' +
        '<div class="kv-row"><span class="muted">Keys / Writes</span><span>' + escapeHtml(n.key_count) + ' / ' + escapeHtml(n.successful_writes) + '</span></div>' +
        '<div class="kv-row"><span class="muted">HTTP / Raft</span><span>' + escapeHtml(n.http_addr) + '</span></div>' +
        repHtml;
      grid.appendChild(card);
    }
  } catch (err) {
    document.getElementById('sub').textContent = 'Node unreachable: ' + err;
  }
}

async function putKey() {
  const k = document.getElementById('kv-key').value.trim();
  const v = document.getElementById('kv-val').value;
  if (!k) return;
  const r = await fetch('/kv/' + encodeURIComponent(k), {
    method: 'PUT',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({value: v})
  });
  document.getElementById('kv-output').textContent = JSON.stringify(await r.json(), null, 2);
  refresh();
}

async function getKey() {
  const k = document.getElementById('kv-key').value.trim();
  if (!k) return;
  const r = await fetch('/kv/' + encodeURIComponent(k));
  document.getElementById('kv-output').textContent = JSON.stringify(await r.json(), null, 2);
}

async function deleteKey() {
  const k = document.getElementById('kv-key').value.trim();
  if (!k) return;
  const r = await fetch('/kv/' + encodeURIComponent(k), {method: 'DELETE'});
  document.getElementById('kv-output').textContent = JSON.stringify(await r.json(), null, 2);
  refresh();
}

async function listKeys() {
  const r = await fetch('/kv');
  document.getElementById('kv-output').textContent = JSON.stringify(await r.json(), null, 2);
}

refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"""
