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
const sseClients = new Set();

function computePairSnapshot(p, now) {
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
  return {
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
    lastTickAt: st.lastTickAt,
    lastTickAgeMs: st.lastTickAt > 0 ? Math.max(0, now - st.lastTickAt) : null
  };
}

function buildStateSnapshot() {
  const now = Date.now();
  const pairs = {};
  for (const p of PAIRS) pairs[p.key] = computePairSnapshot(p, now);
  return {
    ok: true,
    wsState,
    hasToken: Boolean(xrAuthToken),
    serverTimeMs: now,
    xrTimeOffsetMs,
    sseCount: sseClients.size,
    pairs
  };
}

function broadcastSseEvent(eventName, payload) {
  if (sseClients.size === 0) return;
  const chunk = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try {
      if (res.writableEnded || res.destroyed) {
        sseClients.delete(res);
      } else {
        res.write(chunk);
      }
    } catch (_) {
      sseClients.delete(res);
    }
  }
}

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
  if (req.path.startsWith('/api/')) {
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.setHeader('Pragma', 'no-cache');
    res.setHeader('Expires', '0');
  }
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});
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
  const headers = {
    'User-Agent': 'Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36',
    'Origin': 'https://xrtradings.com',
    'Referer': 'https://xrtradings.com/',
    ...(xrAuthToken ? { Authorization: `Bearer ${xrAuthToken}` } : {})
  };
  const ctrl = new AbortController();
  const tid = setTimeout(() => ctrl.abort(), 8000);
  try {
    const res = await fetch(url, { headers, signal: ctrl.signal });
    if (!res.ok) {
      if (pairCode === 'BTC') {
        let bodySnippet = '';
        try { bodySnippet = (await res.text()).slice(0, 140).replace(/\s+/g, ' '); } catch (_) {}
        console.warn('XR history HTTP', res.status, 'for', pairCode, bodySnippet);
      }
      return null;
    }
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

  // Zero-delay real-time push to all connected SSE clients immediately upon XR tick arrival
  if (sseClients.size > 0) {
    const pObj = PAIR_MAP[pairKey];
    if (pObj) {
      broadcastSseEvent('tick', {
        serverTimeMs: nowWall,
        wsState,
        hasToken: Boolean(xrAuthToken),
        pair: computePairSnapshot(pObj, nowWall),
        candle: st.candles.length > 0 ? st.candles[st.candles.length - 1] : null
      });
    }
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
    ws = new WebSocket(XR_WS_URL, {
      headers: {
        'Origin': 'https://xrtradings.com',
        'User-Agent': 'Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36'
      }
    });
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
      console.error('XR Token invalid or expired:', raw.slice(0, 120));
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
  res.json(buildStateSnapshot());
});

// Real-time Server-Sent Events (SSE) stream: pushes ticks immediately with zero server polling delay
app.get('/api/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  if (req.socket && typeof req.socket.setNoDelay === 'function') {
    req.socket.setNoDelay(true);
  }
  if (typeof res.flushHeaders === 'function') res.flushHeaders();

  sseClients.add(res);
  res.write(`event: state\ndata: ${JSON.stringify(buildStateSnapshot())}\n\n`);

  const keepAlive = setInterval(() => {
    try {
      if (res.writableEnded || res.destroyed) {
        clearInterval(keepAlive);
        sseClients.delete(res);
      } else {
        res.write(': ping\n\n');
      }
    } catch (_) {
      clearInterval(keepAlive);
      sseClients.delete(res);
    }
  }, 15000);

  req.on('close', () => {
    clearInterval(keepAlive);
    sseClients.delete(res);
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

async function verifyXrTokenWithHistory(candidateToken) {
  const nowSec = Math.floor(Date.now() / 1000);
  const url = `${XR_HISTORY_URL}?pair=BTC&from=${nowSec - 300}&to=${nowSec}`;
  const ctrl = new AbortController();
  const tid = setTimeout(() => ctrl.abort(), 6000);
  try {
    const res = await fetch(url, {
      headers: {
        'User-Agent': 'Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36',
        'Origin': 'https://xrtradings.com',
        'Referer': 'https://xrtradings.com/',
        'Authorization': `Bearer ${candidateToken}`
      },
      signal: ctrl.signal
    });
    return { ok: res.ok, status: res.status };
  } catch (err) {
    return { ok: false, status: 0, error: err.message };
  } finally {
    clearTimeout(tid);
  }
}

app.post('/api/token', async (req, res) => {
  if (ADMIN_SECRET) {
    const provided = String(req.body?.secret || req.headers['x-admin-secret'] || '').trim();
    if (provided !== ADMIN_SECRET) {
      return res.status(401).json({ ok: false, error: 'Invalid admin secret' });
    }
  }
  const nextToken = String(req.body?.token || '').replace(/^Bearer\s+/i, '').trim();
  let meta = { len: nextToken.length };
  try {
    const parts = nextToken.split('.');
    if (parts.length === 3) {
      let b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
      while (b64.length % 4) b64 += '=';
      const pl = JSON.parse(Buffer.from(b64, 'base64').toString('utf8'));
      const minsLeft = pl.exp ? Math.round((pl.exp * 1000 - Date.now()) / 60000) : null;
      meta = { len: nextToken.length, minsLeft, memberId: Boolean(pl.memberId) };
    }
  } catch (_) {}

  // Allow explicit clear
  if (!nextToken) {
    xrAuthToken = '';
    for (const p of PAIRS) {
      state[p.key].xrAnchorCyclePos = null;
      state[p.key].xrAnchorWallMs = 0;
      state[p.key].price = 0;
    }
    connectXrWebSocket();
    return res.json({ ok: true, hasToken: false, wsState });
  }

  // Deduplicate identical active token (do NOT wipe live prices or reconnect WS)
  if (nextToken === xrAuthToken && wsState === 'online') {
    return res.json({ ok: true, hasToken: true, wsState, unchanged: true });
  }

  // Verify candidate token against XR API BEFORE overwriting current working token
  const check = await verifyXrTokenWithHistory(nextToken);
  if (!check.ok && (check.status === 401 || check.status === 403)) {
    console.warn('Rejected invalid XR token:', { ...meta, status: check.status });
    return res.status(400).json({ ok: false, error: 'XR rejected token (likely refreshToken)', status: check.status });
  }

  console.log('Accepted live XR token:', { ...meta, status: check.status });
  xrAuthToken = nextToken;
  wsReconnectAttempts = 0;
  for (const p of PAIRS) {
    state[p.key].xrAnchorCyclePos = null;
    state[p.key].xrAnchorWallMs = 0;
  }
  loadAllHistories();
  connectXrWebSocket();
  res.json({ ok: true, hasToken: true, wsState });
});

app.get('/', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html>
<html lang="lo">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,viewport-fit=cover">
  <title>NOVA XR Relay Server</title>
  <style>
    *,*::before,*::after{box-sizing:border-box}
    html,body{margin:0;padding:0;width:100%;min-height:100%;overflow-x:hidden;background:#070b12;color:#f1f5f9;font-family:system-ui,-apple-system,'Segoe UI',Roboto,sans-serif}
    body{display:flex;justify-content:center;align-items:flex-start;padding:clamp(10px,3vw,24px)}
    .wrap{width:100%;max-width:860px;background:#101722;border:1px solid #223047;border-radius:18px;padding:clamp(14px,3vw,22px);box-shadow:0 16px 40px rgba(0,0,0,.45)}
    .head{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;margin-bottom:14px}
    .title{display:flex;align-items:center;gap:9px;font-size:clamp(17px,4vw,21px);font-weight:800;letter-spacing:.2px;margin:0}
    .live-dot{width:10px;height:10px;border-radius:50%;background:#64748b;flex:0 0 auto;box-shadow:0 0 0 3px rgba(100,116,139,.2)}
    .live-dot.online{background:#10b981;box-shadow:0 0 12px #10b981}
    .live-dot.warn{background:#f59e0b;box-shadow:0 0 10px #f59e0b}
    .live-dot.err{background:#ef4444;box-shadow:0 0 10px #ef4444}
    .chips{display:flex;flex-wrap:wrap;gap:6px;width:100%;margin-bottom:14px}
    .chip{font-size:12px;font-weight:600;padding:5px 10px;border-radius:999px;background:#192334;border:1px solid #2a3a54;color:#cbd5e1;white-space:nowrap}
    .chip.ok{color:#34d399;border-color:rgba(52,211,153,.35);background:rgba(16,185,129,.12)}
    .chip.bad{color:#f87171;border-color:rgba(248,113,113,.35);background:rgba(239,68,68,.12)}
    .form{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:8px;width:100%}
    .form input{flex:1 1 220px;min-width:0;width:100%;padding:11px 12px;border-radius:11px;border:1px solid #2f405c;background:#0a0f18;color:#f8fafc;font-size:13px;outline:none;transition:border-color .15s}
    .form input:focus{border-color:#3b82f6}
    .form input.sec{flex:0 1 170px}
    .btn{flex:0 0 auto;padding:11px 18px;border:none;border-radius:11px;background:linear-gradient(135deg,#2563eb,#1d4ed8);color:#fff;font-size:13px;font-weight:700;cursor:pointer;white-space:nowrap;transition:opacity .15s,transform .1s}
    .btn:active{transform:scale(.98)}
    .msg{font-size:12px;min-height:18px;margin-bottom:10px;color:#34d399}
    .msg.err{color:#f87171}
    .table-wrap{width:100%;overflow-x:auto;-webkit-overflow-scrolling:touch;border:1px solid #1e2c40;border-radius:13px;background:#0b111b}
    table{width:100%;min-width:430px;border-collapse:collapse;font-size:clamp(12px,2.4vw,13px)}
    thead th{padding:10px 10px;text-align:left;font-size:11px;text-transform:uppercase;letter-spacing:.4px;color:#94a3b8;background:#131c2b;border-bottom:1px solid #223047;white-space:nowrap}
    tbody td{padding:9px 10px;border-bottom:1px solid #182334;white-space:nowrap;font-variant-numeric:tabular-nums}
    tbody tr:last-child td{border-bottom:none}
    .num{text-align:right}
    .sym{font-weight:800;color:#f8fafc}
    .price{font-weight:700;transition:color .2s}
    .price.up{color:#34d399}
    .price.dn{color:#f87171}
    .badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:700;letter-spacing:.2px}
    .badge.an{background:rgba(59,130,246,.16);color:#60a5fa}
    .badge.or{background:rgba(16,185,129,.16);color:#34d399}
    .badge.na{background:rgba(100,116,139,.18);color:#94a3b8}
    .timer{font-weight:800;color:#e2e8f0}
    .muted{color:#94a3b8}
    @media (max-width:560px){
      .form{flex-direction:column}
      .form input,.form input.sec,.btn{width:100%;flex:1 1 auto}
      table{min-width:0}
      thead th,tbody td{padding:8px 6px}
      .col-age{display:none}
    }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="head">
      <h1 class="title"><span class="live-dot" id="dot"></span><span>NOVA XR Relay (24/7)</span></h1>
      <span class="chip" id="modeChip">SSE: Connecting...</span>
    </div>
    <div class="chips">
      <span class="chip" id="wsChip">WS: loading</span>
      <span class="chip" id="tokChip">Token: --</span>
      <span class="chip" id="pairsChip">10 Pairs</span>
    </div>
    <form class="form" onsubmit="event.preventDefault();saveTok();">
      <input id="tok" type="password" placeholder="ວາງ XR Bearer Token ໃໝ່..." autocomplete="off">
      ${ADMIN_SECRET ? '<input id="sec" class="sec" type="password" placeholder="Admin Secret" autocomplete="off">' : ''}
      <button class="btn" type="submit">ອັບເດດ Token</button>
    </form>
    <div class="msg" id="msg"></div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Pair</th>
            <th class="num">Price</th>
            <th>Phase</th>
            <th class="num">Timer</th>
            <th class="num">Candles</th>
            <th class="num col-age">Age</th>
          </tr>
        </thead>
        <tbody id="tb"></tbody>
      </table>
    </div>
  </div>
  <script>
    const stateMap = {};
    const prevPrice = {};
    const flashDir = {};
    let currentWsState = 'connecting';
    let currentHasToken = false;
    let sseOk = false;
    let es = null;

    function updateChips() {
      const dot = document.getElementById('dot');
      const wsChip = document.getElementById('wsChip');
      const tokChip = document.getElementById('tokChip');
      const modeChip = document.getElementById('modeChip');
      wsChip.textContent = 'WS: ' + currentWsState;
      wsChip.className = 'chip ' + (currentWsState === 'online' ? 'ok' : (currentWsState === 'token_invalid' ? 'bad' : ''));
      tokChip.textContent = 'Token: ' + (currentHasToken ? 'OK' : 'Missing');
      tokChip.className = 'chip ' + (currentHasToken ? 'ok' : 'bad');
      modeChip.textContent = sseOk ? '⚡ Realtime SSE' : 'Polling';
      modeChip.className = 'chip ' + (sseOk ? 'ok' : '');
      dot.className = 'live-dot ' + (currentWsState === 'online' && currentHasToken ? 'online' : (currentWsState === 'token_invalid' || !currentHasToken ? 'err' : 'warn'));
    }

    function renderRows() {
      const keys = Object.keys(stateMap);
      if (keys.length === 0) return;
      const now = Date.now();
      document.getElementById('tb').innerHTML = keys.map(k => {
        const p = stateMap[k];
        const cls = flashDir[k] === 'up' ? 'price up' : (flashDir[k] === 'dn' ? 'price dn' : 'price');
        const pStr = p.price > 0 ? p.price.toFixed(p.decimals) : '--';
        const ph = p.phase || '--';
        const phCls = ph === 'ORDER' ? 'badge or' : (ph === 'ANALYZE' ? 'badge an' : 'badge na');
        const rem = p.remainingSec !== null && p.remainingSec !== undefined ? (p.remainingSec + 's') : '--';
        const age = p.lastTickAt > 0 ? Math.max(0, now - p.lastTickAt) + 'ms' : '--';
        return '<tr>'
          + '<td class="sym">' + p.symbol + '</td>'
          + '<td class="num ' + cls + '">' + pStr + '</td>'
          + '<td><span class="' + phCls + '">' + ph + '</span></td>'
          + '<td class="num timer">' + rem + '</td>'
          + '<td class="num muted">' + (p.candleCount ?? 0) + '</td>'
          + '<td class="num muted col-age">' + age + '</td>'
          + '</tr>';
      }).join('');
    }

    function applyPair(p) {
      if (!p || !p.key) return;
      const old = prevPrice[p.key];
      if (old !== undefined && p.price > 0 && p.price !== old) {
        flashDir[p.key] = p.price > old ? 'up' : 'dn';
      }
      if (p.price > 0) prevPrice[p.key] = p.price;
      stateMap[p.key] = p;
    }

    function applyFullState(d) {
      if (!d || !d.pairs) return;
      currentWsState = d.wsState || 'connecting';
      currentHasToken = Boolean(d.hasToken);
      Object.values(d.pairs).forEach(applyPair);
      updateChips();
      renderRows();
    }

    async function fallbackPoll() {
      try {
        const r = await fetch('/api/state?_t=' + Date.now(), { cache: 'no-store' });
        if (!r.ok) return;
        applyFullState(await r.json());
      } catch (e) {}
    }

    function startStream() {
      if (es) { try { es.close(); } catch (e) {} }
      if (typeof EventSource === 'undefined') {
        sseOk = false;
        fallbackPoll();
        return;
      }
      es = new EventSource('/api/stream');
      es.addEventListener('state', (evt) => {
        sseOk = true;
        try { applyFullState(JSON.parse(evt.data)); } catch (e) {}
      });
      es.addEventListener('tick', (evt) => {
        sseOk = true;
        try {
          const d = JSON.parse(evt.data);
          currentWsState = d.wsState || currentWsState;
          currentHasToken = Boolean(d.hasToken);
          if (d.pair) applyPair(d.pair);
          updateChips();
          renderRows();
        } catch (e) {}
      });
      es.onopen = () => { sseOk = true; updateChips(); };
      es.onerror = () => {
        sseOk = false;
        updateChips();
        fallbackPoll();
      };
    }

    async function saveTok() {
      const tokEl = document.getElementById('tok');
      const secEl = document.getElementById('sec');
      const msgEl = document.getElementById('msg');
      const token = tokEl.value.trim();
      const secret = secEl ? secEl.value.trim() : '';
      msgEl.className = 'msg';
      msgEl.textContent = 'ກຳລັງອັບເດດ...';
      try {
        const r = await fetch('/api/token', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ token, secret })
        });
        const d = await r.json();
        if (d.ok) {
          msgEl.textContent = '✓ ອັບເດດ Token ແລ້ວ (' + d.wsState + ')';
          tokEl.value = '';
        } else {
          msgEl.className = 'msg err';
          msgEl.textContent = d.error || 'Error';
        }
        fallbackPoll();
      } catch (e) {
        msgEl.className = 'msg err';
        msgEl.textContent = 'ເຊື່ອມຕໍ່ Server ບໍ່ໄດ້';
      }
    }

    fallbackPoll();
    startStream();
    setInterval(() => { if (!sseOk) fallbackPoll(); else renderRows(); }, 1000);
  </script>
</body>
</html>`);
});

// Watchdog: if WS silently hangs for > 45s while we have a token, force reconnect (respects Socket.IO 25s pingInterval)
setInterval(() => {
  if (xrAuthToken && wsState === 'online' && lastWsMessageAt > 0 && Date.now() - lastWsMessageAt > 45000) {
    console.warn('XR WS silent >45s, reconnecting...');
    connectXrWebSocket();
  }
}, 15000);

// Fast 250ms state pulse for connected SSE clients when online
setInterval(() => {
  if (sseClients.size > 0 && xrAuthToken && wsState === 'online') {
    broadcastSseEvent('state', buildStateSnapshot());
  }
}, 250);

// Periodic history reconciliation: keep OHLC aligned with official XR candles every 60s
setInterval(() => {
  if (xrAuthToken && wsState === 'online') {
    loadAllHistories().catch(() => {});
  }
}, 60000);

app.listen(PORT, () => {
  console.log(`NOVA XR Relay listening on port ${PORT}`);
  if (xrAuthToken) {
    loadAllHistories();
    connectXrWebSocket();
  }
});
