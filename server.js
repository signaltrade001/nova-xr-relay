'use strict';

const express = require('express');
const WebSocket = require('ws');

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const ADMIN_SECRET = (process.env.ADMIN_SECRET || '').trim();

const XR_WS_URL = 'wss://socket.bxtrade.net/socket.io/?EIO=4&transport=websocket';
const XR_HISTORY_URL = 'https://api.bxtrade.net/charts/timestamp';
const XR_HISTORY_LOOKBACK_SEC = 10800; // 3 hours
const MAX_CANDLES = 720;

const PAIRS = [
  { key: 'BTCUSDT', xrEvent: 'chart', xrPair: 'BTC', symbol: 'BTC', decimals: 2 },
  { key: 'ETHUSDT', xrEvent: 'chartEth', xrPair: 'ETH', symbol: 'ETH', decimals: 2 },
  { key: 'BNBUSDT', xrEvent: 'chartBnb', xrPair: 'BNB', symbol: 'BNB', decimals: 2 },
  { key: 'SOLUSDT', xrEvent: 'chartSol', xrPair: 'SOL', symbol: 'SOL', decimals: 2 },
  { key: 'SUIUSDT', xrEvent: 'chartSui', xrPair: 'SUI', symbol: 'SUI', decimals: 4 },
  { key: 'XRPUSDT', xrEvent: 'chartXrp', xrPair: 'XRP', symbol: 'XRP', decimals: 4 },
  { key: 'DOGEUSDT', xrEvent: 'chartDoge', xrPair: 'DOGE', symbol: 'DOGE', decimals: 5 },
  { key: 'TRXUSDT', xrEvent: 'chartTrx', xrPair: 'TRX', symbol: 'TRX', decimals: 5 },
  { key: 'XAUUSD', xrEvent: 'chartXau', xrPair: 'XAU', xrPairAlt: 'GOLD', symbol: 'GOLD', decimals: 2 },
  { key: 'XAGUSD', xrEvent: 'chartSilver', xrPair: 'SILVER', xrPairAlt: 'XAG', symbol: 'SILVER', decimals: 3 }
];

const EVENT_MAP = Object.fromEntries(PAIRS.map((p) => [p.xrEvent, p.key]));
const PAIR_MAP = Object.fromEntries(PAIRS.map((p) => [p.key, p]));

const state = {};
for (const p of PAIRS) {
  state[p.key] = {
    key: p.key,
    symbol: p.symbol,
    xrPair: p.xrPair,
    decimals: p.decimals,
    price: 0,
    xrSentiment: null,
    xrTimeFrame: null,
    xrPrevTf: null,
    xrIsOrder: false,
    xrAnchorCyclePos: null,
    xrAnchorWallMs: 0,
    lastTickAt: 0,
    candles: []
  };
}

let xrAuthToken = (process.env.XR_TOKEN || '').replace(/^Bearer\s+/i, '').trim();
let ws = null;
let wsState = xrAuthToken ? 'connecting' : 'waiting_token';
let wsReconnectTimer = null;
let wsHeartbeatTimer = null;
let wsReconnectAttempts = 0;
let lastWsMessageAt = 0;
let xrTimeOffsetMs = 0;
let xrHasTimeSync = false;

// --- Middleware (CORS enabled so GitHub Pages / any frontend can read) ---
app.use(express.json({ limit: '100kb' }));
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type,Authorization,X-Admin-Secret');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

// --- Helpers ---
function clearTimers() {
  if (wsReconnectTimer) {
    clearTimeout(wsReconnectTimer);
    wsReconnectTimer = null;
  }
  if (wsHeartbeatTimer) {
    clearTimeout(wsHeartbeatTimer);
    wsHeartbeatTimer = null;
  }
}

function resetHeartbeat() {
  if (wsHeartbeatTimer) clearTimeout(wsHeartbeatTimer);
  wsHeartbeatTimer = setTimeout(() => {
    if (ws && ws.readyState === WebSocket.OPEN) {
      try { ws.close(); } catch (_) {}
    }
  }, 40000);
}

function scheduleReconnect() {
  if (wsReconnectTimer) return;
  if (!xrAuthToken) {
    wsState = 'waiting_token';
    return;
  }
  wsReconnectAttempts++;
  const delay = Math.min(20000, 1500 * Math.pow(1.5, Math.min(wsReconnectAttempts, 5)));
  wsState = 'reconnecting';
  wsReconnectTimer = setTimeout(() => {
    wsReconnectTimer = null;
    connectXrWebSocket();
  }, delay);
}

async function fetchXrHistoryForPair(pairCode, fromSec, toSec) {
  const url = `${XR_HISTORY_URL}?pair=${encodeURIComponent(pairCode)}&from=${fromSec}&to=${toSec}`;
  const headers = xrAuthToken ? { Authorization: `Bearer ${xrAuthToken}` } : {};
  const ctrl = new AbortController();
  const tid = setTimeout(() => ctrl.abort(), 8000);
  try {
    const res = await fetch(url, { headers, signal: ctrl.signal });
    if (!res.ok) return null;
    const json = await res.json();
    return json && json.data && Array.isArray(json.data.charts) && json.data.charts.length > 0
      ? json.data.charts
      : null;
  } catch (_) {
    return null;
  } finally {
    clearTimeout(tid);
  }
}

async function loadHistoryForPair(pair) {
  if (!xrAuthToken) return;
  const st = state[pair.key];
  const toSec = Math.floor((Date.now() + xrTimeOffsetMs) / 1000);
  const fromSec = toSec - XR_HISTORY_LOOKBACK_SEC;

  let raw = await fetchXrHistoryForPair(pair.xrPair, fromSec, toSec);
  if ((!raw || raw.length === 0) && pair.xrPairAlt) {
    raw = await fetchXrHistoryForPair(pair.xrPairAlt, fromSec, toSec);
  }
  if (!raw || raw.length === 0) return;

  const map = new Map();
  for (const item of raw) {
    const t = Number(item.time);
    const open = Number(item.open);
    const high = Number(item.high);
    const low = Number(item.low);
    const close = Number(item.close);
    if (!Number.isFinite(t) || !Number.isFinite(open) || !Number.isFinite(high) || !Number.isFinite(low) || !Number.isFinite(close) || close <= 0) continue;
    const exactT = Math.floor(t);
    const vol = Math.max(0, Number(item.volume) || 0);
    const effVol = vol > 0 ? vol : Math.max(0.0001, (Math.abs(high - low) / Math.max(close, 1e-9)) * 1000);
    const ratio = close > open ? 0.62 : (close < open ? 0.38 : 0.50);
    map.set(exactT, {
      time: exactT,
      open,
      high,
      low,
      close,
      volume: effVol,
      buyVol: effVol * ratio,
      sellVol: effVol * (1 - ratio)
    });
  }

  const sorted = Array.from(map.values()).sort((a, b) => a.time - b.time).slice(-MAX_CANDLES);
  if (sorted.length > 0) {
    const lastLive = st.candles.slice(-2);
    const merged = new Map();
    for (const c of sorted) merged.set(c.time, c);
    for (const c of lastLive) {
      if (!merged.has(c.time) || c.time >= sorted[sorted.length - 1].time) {
        merged.set(c.time, c);
      }
    }
    st.candles = Array.from(merged.values()).sort((a, b) => a.time - b.time).slice(-MAX_CANDLES);
    if (!st.price) st.price = st.candles[st.candles.length - 1].close;
  }
}

async function loadAllHistories() {
  if (!xrAuthToken) return;
  await Promise.allSettled(PAIRS.map((p) => loadHistoryForPair(p)));
}

function ingestXrPayload(pairKey, payload) {
  const st = state[pairKey];
  if (!st || !payload || !payload.chartData) return;

  const cd = payload.chartData;
  const tSec = Number(cd.time);
  const open = Number(cd.open);
  const high = Number(cd.high);
  const low = Number(cd.low);
  const close = Number(cd.close);
  if (!Number.isFinite(open) || !Number.isFinite(high) || !Number.isFinite(low) || !Number.isFinite(close) || close <= 0) return;

  const vol = Math.max(0, Number(payload.volume) || 0);
  const hasSent = payload.sentiment !== undefined && payload.sentiment !== null && Number.isFinite(Number(payload.sentiment));
  const sentiment = hasSent ? Math.max(0, Math.min(100, Number(payload.sentiment))) : null;

  if (Number.isFinite(tSec) && tSec > 1000000000) {
    const nextOffset = Math.round((tSec * 1000) - Date.now());
    if (!xrHasTimeSync || Math.abs(nextOffset - xrTimeOffsetMs) > 2500) {
      xrTimeOffsetMs = nextOffset;
      xrHasTimeSync = true;
    } else {
      xrTimeOffsetMs = Math.round(xrTimeOffsetMs * 0.75 + nextOffset * 0.25);
    }
  }

  const nowWall = Date.now();
  const isSignalWindow = !Boolean(payload.isOrder); // isOrder=true => ANALYZE (0..29)
  const rawTf = (payload.timeFrame !== undefined && Number.isFinite(Number(payload.timeFrame)))
    ? Math.max(1, Math.min(30, Math.round(Number(payload.timeFrame))))
    : null;

  st.price = close;
  st.xrIsOrder = isSignalWindow;
  st.xrTimeFrame = rawTf;
  if (sentiment !== null) st.xrSentiment = sentiment;
  st.lastTickAt = nowWall;

  if (rawTf !== null) {
    const incomingPos = (isSignalWindow ? 30 : 0) + (30 - rawTf);
    if (st.xrAnchorCyclePos === null || st.xrAnchorWallMs === 0) {
      st.xrAnchorCyclePos = incomingPos;
      st.xrAnchorWallMs = nowWall;
    } else {
      const predElapsed = Math.max(0, Math.floor((nowWall - st.xrAnchorWallMs) / 1000));
      const predPos = (st.xrAnchorCyclePos + predElapsed) % 60;
      const predIsSignal = predPos >= 30;
      let diff = incomingPos - predPos;
      if (diff > 30) diff -= 60;
      if (diff < -30) diff += 60;
      if (predIsSignal !== isSignalWindow || Math.abs(diff) >= 2) {
        st.xrAnchorCyclePos = incomingPos;
        st.xrAnchorWallMs = nowWall;
      }
    }
  }

  const exactTimeSec = Number.isFinite(tSec) && tSec > 1000000000 ? Math.floor(tSec) : Math.floor((nowWall + xrTimeOffsetMs) / 1000);
  const effVol = vol > 0 ? vol : Math.max(0.0001, (Math.abs(high - low) / Math.max(close, 1e-9)) * 1000);
  const buyRatio = sentiment !== null ? (sentiment / 100) : (close >= open ? 0.62 : 0.38);
  const buyVol = effVol * buyRatio;
  const sellVol = Math.max(0, effVol - buyVol);

  const last = st.candles.length > 0 ? st.candles[st.candles.length - 1] : null;
  const tfReset = rawTf !== null && st.xrPrevTf !== null && rawTf > st.xrPrevTf + 10;
  const timeGap = last ? (exactTimeSec - last.time) : 999;
  const isNewCandle = !last || tfReset || timeGap >= 29 || (timeGap >= 2 && last.open !== open && exactTimeSec !== last.time);
  if (rawTf !== null) st.xrPrevTf = rawTf;

  if (isNewCandle) {
    st.candles.push({ time: exactTimeSec, open, high, low, close, volume: effVol, buyVol, sellVol });
    if (st.candles.length > MAX_CANDLES) st.candles.shift();
  } else {
    last.open = open;
    last.high = high;
    last.low = low;
    last.close = close;
    last.volume = Math.max(last.volume || 0, effVol);
    last.buyVol = buyVol;
    last.sellVol = sellVol;
  }
}

function connectXrWebSocket() {
  clearTimers();
  if (ws) {
    ws.removeAllListeners();
    try { ws.close(); } catch (_) {}
    ws = null;
  }

  if (!xrAuthToken) {
    wsState = 'waiting_token';
    return;
  }

  wsState = 'connecting';
  try {
    ws = new WebSocket(XR_WS_URL);
  } catch (err) {
    console.error('WS init error:', err.message);
    scheduleReconnect();
    return;
  }

  ws.on('open', () => {
    resetHeartbeat();
  });

  ws.on('message', (data) => {
    lastWsMessageAt = Date.now();
    resetHeartbeat();
    const raw = data.toString();
    if (!raw) return;

    if (raw === '2') {
      try { ws.send('3'); } catch (_) {}
      return;
    }
    if (raw.startsWith('0')) {
      try {
        ws.send('40' + JSON.stringify({
          Authorization: `Bearer ${xrAuthToken}`,
          'recaptcha-token': null
        }));
      } catch (_) {}
      return;
    }
    if (raw.startsWith('40')) {
      wsReconnectAttempts = 0;
      wsState = 'online';
      console.log('XR WebSocket connected');
      return;
    }
    if (raw.startsWith('44')) {
      wsState = 'token_invalid';
      console.error('XR Token invalid or expired');
      return;
    }
    if (raw.startsWith('42')) {
      let parsed;
      try { parsed = JSON.parse(raw.slice(2)); } catch (_) { return; }
      if (!Array.isArray(parsed) || parsed.length < 2) return;
      const pairKey = EVENT_MAP[parsed[0]];
      if (pairKey && parsed[1]) {
        ingestXrPayload(pairKey, parsed[1]);
      }
    }
  });

  ws.on('error', (err) => {
    console.error('WS error:', err.message);
  });

  ws.on('close', () => {
    if (wsHeartbeatTimer) {
      clearTimeout(wsHeartbeatTimer);
      wsHeartbeatTimer = null;
    }
    if (wsState !== 'token_invalid') {
      scheduleReconnect();
    }
  });
}

// --- Routes ---
app.get('/health', (req, res) => {
  res.json({
    ok: true,
    wsState,
    hasToken: Boolean(xrAuthToken),
    lastTickAgeSec: lastWsMessageAt ? Math.round((Date.now() - lastWsMessageAt) / 1000) : null,
    uptimeSec: Math.round(process.uptime())
  });
});

app.get('/api/state', (req, res) => {
  const now = Date.now();
  const pairs = {};
  for (const p of PAIRS) {
    const st = state[p.key];
    let cycleSec = null;
    let remainingSec = null;
    let phase = null;
    if (st.xrAnchorCyclePos !== null && st.xrAnchorWallMs > 0) {
      const elapsed = Math.max(0, Math.floor((now - st.xrAnchorWallMs) / 1000));
      cycleSec = (st.xrAnchorCyclePos + elapsed) % 60;
      const isAnalyze = cycleSec < 30;
      phase = isAnalyze ? 'ANALYZE' : 'ORDER';
      remainingSec = isAnalyze ? (30 - cycleSec) : (60 - cycleSec);
    }
    pairs[p.key] = {
      key: st.key,
      symbol: st.symbol,
      xrPair: st.xrPair,
      decimals: st.decimals,
      price: st.price,
      xrSentiment: st.xrSentiment,
      phase,
      cycleSec,
      remainingSec,
      candleCount: st.candles.length,
      lastTickAt: st.lastTickAt
    };
  }
  res.json({
    ok: true,
    wsState,
    hasToken: Boolean(xrAuthToken),
    serverTimeMs: now,
    xrTimeOffsetMs,
    pairs
  });
});

app.get('/api/candles', (req, res) => {
  const rawPair = String(req.query.pair || 'BTCUSDT').trim().toUpperCase();
  const pairObj = PAIR_MAP[rawPair] || PAIRS.find((p) => p.xrPair === rawPair || p.xrPairAlt === rawPair);
  if (!pairObj) return res.status(404).json({ ok: false, error: 'Pair not found' });

  const limit = Math.max(10, Math.min(MAX_CANDLES, Number(req.query.limit) || 240));
  const st = state[pairObj.key];
  res.json({
    ok: true,
    key: pairObj.key,
    symbol: pairObj.symbol,
    wsState,
    price: st.price,
    candles: st.candles.slice(-limit)
  });
});

app.post('/api/token', (req, res) => {
  if (ADMIN_SECRET) {
    const provided = String(req.body?.secret || req.headers['x-admin-secret'] || '').trim();
    if (provided !== ADMIN_SECRET) {
      return res.status(401).json({ ok: false, error: 'Invalid admin secret' });
    }
  }
  const nextToken = String(req.body?.token || '').replace(/^Bearer\s+/i, '').trim();
  xrAuthToken = nextToken;
  wsReconnectAttempts = 0;
  for (const p of PAIRS) {
    state[p.key].xrAnchorCyclePos = null;
    state[p.key].xrAnchorWallMs = 0;
    state[p.key].price = 0;
  }
  if (xrAuthToken) {
    loadAllHistories();
    connectXrWebSocket();
  } else {
    connectXrWebSocket();
  }
  res.json({ ok: true, hasToken: Boolean(xrAuthToken), wsState });
});

app.get('/', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html>
<html lang="lo">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>NOVA XR Relay Server</title>
  <style>
    body{font-family:system-ui,-apple-system,sans-serif;background:#0b0e14;color:#f1f5f9;margin:0;padding:18px;display:flex;justify-content:center}
    .box{width:100%;max-width:520px;background:#131924;border:1px solid #263144;border-radius:16px;padding:16px}
    h2{margin:0 0 8px;font-size:18px}
    .status{font-size:13px;padding:8px 10px;border-radius:10px;background:#1c2536;margin-bottom:12px}
    .row{display:flex;gap:8px;margin-bottom:10px}
    input{flex:1;padding:9px 10px;border-radius:9px;border:1px solid #334155;background:#0b0e14;color:#fff;font-size:12px}
    button{padding:9px 14px;border:none;border-radius:9px;background:#2563eb;color:#fff;font-weight:700;cursor:pointer}
    table{width:100%;border-collapse:collapse;font-size:12px;margin-top:8px}
    td,th{padding:6px 4px;border-bottom:1px solid #1f2937;text-align:left}
  </style>
</head>
<body>
  <div class="box">
    <h2>NOVA XR Relay (24/7)</h2>
    <div class="status" id="st">ກຳລັງໂຫຼດສະຖານະ...</div>
    <div class="row">
      <input id="tok" type="password" placeholder="ວາງ XR Bearer Token ໃໝ່..." autocomplete="off">
      ${ADMIN_SECRET ? '<input id="sec" type="password" placeholder="Admin Secret" style="max-width:130px">' : ''}
      <button onclick="saveTok()">ອັບເດດ</button>
    </div>
    <div id="msg" style="font-size:12px;color:#34d399;min-height:16px"></div>
    <table>
      <thead><tr><th>Pair</th><th>Price</th><th>Phase</th><th>Timer</th><th>Candles</th></tr></thead>
      <tbody id="tb"></tbody>
    </table>
  </div>
  <script>
    async function refresh() {
      try {
        const r = await fetch('/api/state');
        const d = await r.json();
        document.getElementById('st').textContent = 'WS: ' + d.wsState + ' | Token: ' + (d.hasToken ? 'OK' : 'Missing');
        document.getElementById('tb').innerHTML = Object.values(d.pairs).map(p =>
          '<tr><td>' + p.symbol + '</td><td>' + (p.price > 0 ? p.price.toFixed(p.decimals) : '--') + '</td><td>' + (p.phase || '--') + '</td><td>' + (p.remainingSec ?? '--') + 's</td><td>' + p.candleCount + '</td></tr>'
        ).join('');
      } catch (e) {
        document.getElementById('st').textContent = 'Error loading state';
      }
    }
    async function saveTok() {
      const token = document.getElementById('tok').value.trim();
      const secEl = document.getElementById('sec');
      const secret = secEl ? secEl.value.trim() : '';
      const r = await fetch('/api/token', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ token, secret })
      });
      const d = await r.json();
      document.getElementById('msg').textContent = d.ok ? 'ອັບເດດ Token ແລ້ວ (' + d.wsState + ')' : (d.error || 'Error');
      if (d.ok) document.getElementById('tok').value = '';
      refresh();
    }
    refresh();
    setInterval(refresh, 2000);
  </script>
</body>
</html>`);
});

// Watchdog: if WS silently hangs for > 25s while we have a token, force reconnect
setInterval(() => {
  if (xrAuthToken && wsState === 'online' && lastWsMessageAt > 0 && Date.now() - lastWsMessageAt > 25000) {
    console.warn('XR WS silent >25s, reconnecting...');
    connectXrWebSocket();
  }
}, 10000);

app.listen(PORT, () => {
  console.log(`NOVA XR Relay listening on port ${PORT}`);
  if (xrAuthToken) {
    loadAllHistories();
    connectXrWebSocket();
  }
});
