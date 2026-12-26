'use strict';

const crypto = require('crypto');
const express = require('express');
const WebSocket = require('ws');

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const ADMIN_SECRET = (process.env.ADMIN_SECRET || 'Daodao22022011').trim();

function generateServerKey() {
  return 'NOVA-' + crypto.randomBytes(4).toString('hex').toUpperCase();
}
let botAccessKey = (process.env.BOT_ACCESS_KEY || '').trim() || generateServerKey();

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
const botSseClients = new Set();
const uiSseClients = new Set();

// Pure Relay Settings (Discord is ONLY for Token expiry & offline alerts)
const settings = {
  tokenAlertsEnabled: true,
  discordWebhook: (process.env.DISCORD_WEBHOOK_URL || '').trim()
};

let lastTokenWarnedExpMs = 0;
let lastOfflineAlertAt = 0;

function decodeJwtMeta(raw) {
  try {
    const tok = String(raw || '').replace(/^Bearer\s+/i, '').trim();
    const parts = tok.split('.');
    if (parts.length !== 3) return { isJwt: false, expMs: null, iatMs: null, minsLeft: null, secsLeft: null, lifetimeMin: null, memberId: false };
    let b64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
    while (b64.length % 4) b64 += '=';
    const pl = JSON.parse(Buffer.from(b64, 'base64').toString('utf8'));
    const expMs = pl.exp ? Number(pl.exp) * 1000 : null;
    const iatMs = pl.iat ? Number(pl.iat) * 1000 : null;
    const secsLeft = expMs ? Math.max(0, Math.floor((expMs - Date.now()) / 1000)) : null;
    const minsLeft = secsLeft !== null ? Math.floor(secsLeft / 60) : null;
    const lifetimeMin = (expMs && iatMs) ? Math.round((expMs - iatMs) / 60000) : null;
    return { isJwt: true, expMs, iatMs, minsLeft, secsLeft, lifetimeMin, memberId: Boolean(pl.memberId) };
  } catch (_) {
    return { isJwt: false, expMs: null, iatMs: null, minsLeft: null, secsLeft: null, lifetimeMin: null, memberId: false };
  }
}

async function sendDiscordEmbed(embed) {
  const url = (settings.discordWebhook || '').trim();
  if (!url || !/^https:\/\/(discord\.com|discordapp\.com)\/api\/webhooks\//i.test(url)) return false;
  const ctrl = new AbortController();
  const tid = setTimeout(() => ctrl.abort(), 7000);
  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: 'NOVA XR Relay', embeds: [embed] }),
      signal: ctrl.signal
    });
    return res.ok;
  } catch (err) {
    console.warn('Discord webhook error:', err.message);
    return false;
  } finally {
    clearTimeout(tid);
  }
}

function checkTokenAlerts() {
  if (!settings.tokenAlertsEnabled || !settings.discordWebhook) return;
  const now = Date.now();
  const meta = xrAuthToken ? decodeJwtMeta(xrAuthToken) : null;
  if (meta && meta.isJwt && meta.secsLeft !== null && meta.secsLeft > 0 && meta.secsLeft <= 900) {
    if (lastTokenWarnedExpMs !== meta.expMs) {
      lastTokenWarnedExpMs = meta.expMs;
      sendDiscordEmbed({
        title: '⚠️ XR Token ໃກ້ໝົດອາຍຸ',
        description: `ເຫຼືອເວລາປະມານ **${meta.minsLeft} ນາທີ**\nກະລຸນາເປີດ/ຣີເຟຣຊ **xrtradings.com** ເພື່ອໃຫ້ Tampermonkey ສົ່ງ Token ໃໝ່.`,
        color: 0xf59e0b,
        timestamp: new Date(now).toISOString()
      }).catch(() => {});
    }
  }
  if ((wsState === 'token_invalid' || (xrAuthToken && wsState !== 'online' && lastWsMessageAt > 0 && now - lastWsMessageAt > 90000)) && now - lastOfflineAlertAt > 600000) {
    lastOfflineAlertAt = now;
    sendDiscordEmbed({
      title: '🔴 NOVA XR Relay ຫຼຸດການເຊື່ອມຕໍ່',
      description: `ສະຖານະ: **${wsState}**\nກະລຸນາກວດ Token ຫຼື ຣີເຟຣຊ **xrtradings.com**.`,
      color: 0xef4444,
      timestamp: new Date(now).toISOString()
    }).catch(() => {});
  }
}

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
    lastTickAgeMs: st.lastTickAt > 0 ? Math.max(0, now - st.lastTickAt) : null,
    dataStale: st.lastTickAt === 0 || (now - st.lastTickAt) > 15000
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
    hasGeminiKey: Boolean(process.env.GEMINI_API_KEY),
    tokenMeta: xrAuthToken ? decodeJwtMeta(xrAuthToken) : null,
    serverTimeMs: now,
    uptimeSec: Math.round(process.uptime()),
    xrTimeOffsetMs,
    sseCount: botSseClients.size + uiSseClients.size,
    lastXrDataAgeSec: lastXrDataAt > 0 ? Math.round((now - lastXrDataAt) / 1000) : null,
    settings: {
      tokenAlertsEnabled: settings.tokenAlertsEnabled,
      hasDiscordWebhook: Boolean(settings.discordWebhook)
    },
    pairs
  };
}

function broadcastSseEvent(eventName, payload) {
  if (botSseClients.size === 0 && uiSseClients.size === 0) return;
  const chunk = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const set of [botSseClients, uiSseClients]) {
    for (const res of set) {
      try {
        if (res.writableEnded || res.destroyed) set.delete(res);
        else res.write(chunk);
      } catch (_) {
        set.delete(res);
      }
    }
  }
}

function kickBotSseClients() {
  for (const res of botSseClients) {
    try {
      res.write(`event: key_revoked\ndata: ${JSON.stringify({ ok: false, error: 'KEY_REQUIRED', message: 'ຂໍ Key sever xr 🔑' })}\n\n`);
      res.end();
    } catch (_) {}
  }
  botSseClients.clear();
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
let lastXrDataAt = 0;
let lastXrDataWarnAt = 0;
let xrTimeOffsetMs = 0;
let xrHasTimeSync = false;

// --- Middleware (CORS + no-store for API) ---
app.use(express.json({ limit: '2mb' }));
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type,Authorization,X-Admin-Secret,X-Server-Key,X-Bot-Key');
  if (req.path.startsWith('/api/')) {
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.setHeader('Pragma', 'no-cache');
    res.setHeader('Expires', '0');
  }
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

function requireAdmin(req, res) {
  if (!ADMIN_SECRET) return true;
  const provided = String(req.body?.secret || req.headers['x-admin-secret'] || '').trim();
  if (provided !== ADMIN_SECRET) {
    res.status(401).json({ ok: false, error: 'Invalid admin secret' });
    return false;
  }
  return true;
}

function extractBotKey(req) {
  const fromQuery = req.query && req.query.key ? String(req.query.key) : '';
  const fromHdr = req.headers['x-server-key'] || req.headers['x-bot-key'] || '';
  const fromAuth = String(req.headers['authorization'] || '').replace(/^Bearer\s+/i, '');
  return (fromQuery || fromHdr || fromAuth || '').trim();
}

function requireBotKey(req, res) {
  const provided = extractBotKey(req);
  if (ADMIN_SECRET && String(req.headers['x-admin-secret'] || '').trim() === ADMIN_SECRET) return true;
  if (!provided || provided !== botAccessKey) {
    res.status(401).json({ ok: false, error: 'KEY_REQUIRED', message: 'ຂໍ Key sever xr 🔑' });
    return false;
  }
  return true;
}

// --- Helpers ---
function clearTimers() {
  if (wsReconnectTimer) { clearTimeout(wsReconnectTimer); wsReconnectTimer = null; }
  if (wsHeartbeatTimer) { clearTimeout(wsHeartbeatTimer); wsHeartbeatTimer = null; }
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
  if (!xrAuthToken) { wsState = 'waiting_token'; return; }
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
    const rows = Array.isArray(json?.data?.charts)
      ? json.data.charts
      : (Array.isArray(json?.data) ? json.data : (Array.isArray(json) ? json : null));
    if (pairCode === 'BTC' && (!rows || rows.length === 0)) {
      console.warn('XR history BTC empty/shape:', { keys: json && typeof json === 'object' ? Object.keys(json) : typeof json });
    }
    return (rows && rows.length > 0) ? rows : null;
  } catch (err) {
    if (pairCode === 'BTC') console.warn('XR history BTC catch:', err && err.message);
    return null;
  } finally {
    clearTimeout(tid);
  }
}

function mergeCandlesIntoPair(p, rows) {
  if (!p || !Array.isArray(rows) || rows.length === 0) return 0;
  const st = state[p.key];
  const map = new Map();
  for (const r of rows) {
    const t = Number(r.time ?? r.timestamp);
    const open = Number(r.open);
    const high = Number(r.high);
    const low = Number(r.low);
    const close = Number(r.close);
    if (!Number.isFinite(t) || !Number.isFinite(open) || !Number.isFinite(high) || !Number.isFinite(low) || !Number.isFinite(close) || close <= 0) continue;
    const tSec = t > 1e12 ? Math.floor(t / 1000) : Math.floor(t);
    const vol = Math.max(0, Number(r.volume) || 0);
    const effVol = vol > 0 ? vol : Math.max(0.0001, (Math.abs(high - low) / Math.max(close, 1e-9)) * 1000);
    const ratio = close >= open ? 0.62 : 0.38;
    map.set(tSec, { time: tSec, open, high, low, close, volume: effVol, buyVol: effVol * ratio, sellVol: effVol * (1 - ratio) });
  }
  const sorted = Array.from(map.values()).sort((a, b) => a.time - b.time).slice(-MAX_CANDLES);
  if (sorted.length === 0) return 0;
  const lastRest = sorted[sorted.length - 1];
  const prevLast = st.candles.length > 0 ? st.candles[st.candles.length - 1] : null;
  const merged = sorted.slice();
  if (prevLast && Number.isFinite(prevLast.time) && Number.isFinite(prevLast.close) && prevLast.close > 0) {
    const dt = prevLast.time - lastRest.time;
    if (dt > 20) {
      merged.push(prevLast);
    } else if (Math.abs(dt) <= 5) {
      // Same live bar as latest REST bar: keep fresher live close/high/low without duplicating
      const updated = { ...lastRest };
      if (st.price > 0) {
        updated.close = st.price;
        updated.high = Math.max(updated.high, prevLast.high, st.price);
        updated.low = Math.min(updated.low, prevLast.low, st.price);
      } else {
        updated.close = prevLast.close;
        updated.high = Math.max(updated.high, prevLast.high);
        updated.low = Math.min(updated.low, prevLast.low);
      }
      merged[merged.length - 1] = updated;
    }
  }
  st.candles = merged.slice(-MAX_CANDLES);
  if (!st.price || !st.lastTickAt || (Date.now() - st.lastTickAt) > 15000) {
    st.price = st.candles[st.candles.length - 1].close;
  }
  return st.candles.length;
}

async function loadHistoryForPair(p) {
  const nowSec = Math.floor(Date.now() / 1000);
  let rows = await fetchXrHistoryForPair(p.xrPair, nowSec - XR_HISTORY_LOOKBACK_SEC, nowSec);
  if (!rows && p.xrPairAlt) rows = await fetchXrHistoryForPair(p.xrPairAlt, nowSec - XR_HISTORY_LOOKBACK_SEC, nowSec);
  if (!rows) rows = await fetchXrHistoryForPair(p.xrPair, nowSec - 3600, nowSec);
  if (!rows && p.xrPairAlt) rows = await fetchXrHistoryForPair(p.xrPairAlt, nowSec - 3600, nowSec);
  if (!rows) return 0;

  const count = mergeCandlesIntoPair(p, rows);
  if (p.xrPair === 'BTC' && count > 0 && !state[p.key]._loggedHist) {
    state[p.key]._loggedHist = true;
    console.log('XR history loaded BTC:', count, 'candles');
  }
  return count;
}

let historyLoading = false;
async function loadAllHistories() {
  if (!xrAuthToken || historyLoading) return;
  historyLoading = true;
  try {
    let loadedPairs = 0;
    for (const p of PAIRS) {
      const cnt = await loadHistoryForPair(p);
      if (cnt >= 30) loadedPairs++;
      await new Promise((r) => setTimeout(r, 150));
    }
    if (loadedPairs > 0 && (botSseClients.size + uiSseClients.size) > 0) {
      broadcastSseEvent('state', buildStateSnapshot());
    }
  } finally {
    historyLoading = false;
  }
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
  lastXrDataAt = nowWall;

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
  // Exact 1:1 XR 30s candle roll: NEVER split mid-bar on small timestamp jitter!
  const isNewCandle = !last || tfReset || timeGap >= 25;
  if (rawTf !== null) st.xrPrevTf = rawTf;

  if (isNewCandle) {
    st.candles.push({ time: exactTimeSec, open, high, low, close, volume: effVol, buyVol, sellVol });
    if (st.candles.length > MAX_CANDLES) st.candles.shift();
  } else {
    // Keep exact XR open/high/low/close for the active bar
    last.open = open;
    last.high = Math.max(high, close);
    last.low = Math.min(low, close);
    last.close = close;
    last.volume = Math.max(last.volume || 0, effVol);
    last.buyVol = buyVol;
    last.sellVol = sellVol;
  }

  if ((botSseClients.size + uiSseClients.size) > 0) {
    const pObj = PAIR_MAP[pairKey];
    if (pObj) {
      broadcastSseEvent('tick', {
        serverTimeMs: nowWall,
        wsState,
        hasToken: Boolean(xrAuthToken),
        pair: computePairSnapshot(pObj, nowWall),
        isNewCandle: Boolean(isNewCandle),
        candle: st.candles.length > 0 ? { ...st.candles[st.candles.length - 1], isNewCandle: Boolean(isNewCandle) } : null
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
  if (!xrAuthToken) { wsState = 'waiting_token'; return; }

  wsState = 'connecting';
  try {
    ws = new WebSocket(XR_WS_URL, {
      headers: {
        'Origin': 'https://xrtradings.com',
        'User-Agent': 'Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36'
      }
    });
  } catch (_) {
    scheduleReconnect();
    return;
  }

  ws.on('open', () => {
    const t = Date.now();
    lastWsMessageAt = t;
    lastXrDataAt = t;
    resetHeartbeat();
  });

  ws.on('message', (data) => {
    const raw = data.toString();
    lastWsMessageAt = Date.now();
    resetHeartbeat();

    if (raw === '2') { try { ws.send('3'); } catch (_) {} return; }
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
      if (state.BTCUSDT && state.BTCUSDT.candles.length < 200) {
        loadAllHistories().catch(() => {});
      }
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
      if (pairKey && parsed[1]) ingestXrPayload(pairKey, parsed[1]);
    }
  });

  ws.on('error', (err) => console.error('WS error:', err.message));
  ws.on('close', () => {
    if (wsHeartbeatTimer) { clearTimeout(wsHeartbeatTimer); wsHeartbeatTimer = null; }
    if (wsState !== 'token_invalid') scheduleReconnect();
  });
}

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

// --- API Routes ---
app.get('/health', (req, res) => {
  const meta = xrAuthToken ? decodeJwtMeta(xrAuthToken) : null;
  res.json({
    ok: true,
    wsState,
    hasToken: Boolean(xrAuthToken),
    hasGeminiKey: Boolean((process.env.GEMINI_API_KEY || '').trim()),
    geminiModel: (process.env.GEMINI_MODEL || 'gemini-3.5-flash-lite').trim(),
    tokenMinsLeft: meta ? meta.minsLeft : null,
    btcCandles: state.BTCUSDT ? state.BTCUSDT.candles.length : 0,
    lastTickAgeSec: lastXrDataAt ? Math.round((Date.now() - lastXrDataAt) / 1000) : null,
    uptimeSec: Math.round(process.uptime())
  });
});

function openSseStream(req, res, targetSet) {
  res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.socket && typeof req.socket.setNoDelay === 'function') req.socket.setNoDelay(true);
  if (typeof res.flushHeaders === 'function') res.flushHeaders();

  targetSet.add(res);
  res.write(`event: state\ndata: ${JSON.stringify(buildStateSnapshot())}\n\n`);

  const keepAlive = setInterval(() => {
    try {
      if (res.writableEnded || res.destroyed) { clearInterval(keepAlive); targetSet.delete(res); }
      else res.write(': ping\n\n');
    } catch (_) {
      clearInterval(keepAlive);
      targetSet.delete(res);
    }
  }, 15000);

  req.on('close', () => { clearInterval(keepAlive); targetSet.delete(res); });
}

app.get('/api/verify-key', (req, res) => {
  const provided = extractBotKey(req);
  if (!provided || provided !== botAccessKey) {
    return res.status(401).json({ ok: false, error: 'KEY_REQUIRED', message: 'Key sever xr ບໍ່ຖືກຕ້ອງ 🔑' });
  }
  res.json({ ok: true, wsState, hasToken: Boolean(xrAuthToken) });
});

app.get('/api/state', (req, res) => {
  if (!requireBotKey(req, res)) return;
  res.json(buildStateSnapshot());
});

app.get('/api/stream', (req, res) => {
  if (!requireBotKey(req, res)) return;
  openSseStream(req, res, botSseClients);
});

app.get('/api/candles', (req, res) => {
  if (!requireBotKey(req, res)) return;
  const rawPair = String(req.query.pair || 'BTCUSDT').trim().toUpperCase();
  const pairObj = PAIR_MAP[rawPair] || PAIRS.find((p) => p.xrPair === rawPair || p.xrPairAlt === rawPair);
  if (!pairObj) return res.status(404).json({ ok: false, error: 'Pair not found' });

  const limit = Math.max(10, Math.min(MAX_CANDLES, Number(req.query.limit) || 240));
  const st = state[pairObj.key];
  res.json({ ok: true, key: pairObj.key, symbol: pairObj.symbol, wsState, price: st.price, candles: st.candles.slice(-limit) });
});

// Internal Relay Monitor UI streams (never expose botAccessKey)
app.get('/api/ui/state', (req, res) => {
  res.json(buildStateSnapshot());
});
app.get('/api/ui/stream', (req, res) => {
  openSseStream(req, res, uiSseClients);
});

app.post('/api/key/get', (req, res) => {
  if (!requireAdmin(req, res)) return;
  res.json({ ok: true, botAccessKey });
});

app.post('/api/key/set', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const mode = String(req.body?.mode || 'custom');
  const nextKey = mode === 'rotate' ? generateServerKey() : String(req.body?.key || '').trim();
  if (!nextKey || nextKey.length < 4) {
    return res.status(400).json({ ok: false, error: 'Key ຕ້ອງຍາວຢ່າງໜ້ອຍ 4 ຕົວອັກສອນ' });
  }
  botAccessKey = nextKey;
  kickBotSseClients();
  console.log('Updated botAccessKey (len:', botAccessKey.length, ')');
  res.json({ ok: true, botAccessKey });
});

app.post('/api/candles/seed', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const b = req.body || {};
  const results = {};
  if (b.pairs && typeof b.pairs === 'object') {
    for (const [rawKey, rows] of Object.entries(b.pairs)) {
      const k = String(rawKey || '').trim().toUpperCase();
      const pairObj = PAIR_MAP[k] || PAIRS.find((p) => p.xrPair === k || p.xrPairAlt === k || p.symbol === k);
      if (pairObj && Array.isArray(rows) && rows.length > 0) {
        results[pairObj.key] = mergeCandlesIntoPair(pairObj, rows);
      }
    }
  } else if (b.pair && Array.isArray(b.candles)) {
    const k = String(b.pair || '').trim().toUpperCase();
    const pairObj = PAIR_MAP[k] || PAIRS.find((p) => p.xrPair === k || p.xrPairAlt === k || p.symbol === k);
    if (!pairObj) return res.status(404).json({ ok: false, error: 'Pair not found' });
    results[pairObj.key] = mergeCandlesIntoPair(pairObj, b.candles);
  } else {
    return res.status(400).json({ ok: false, error: 'Provide { pair, candles } or { pairs }' });
  }
  if (Object.keys(results).length > 0) {
    console.log('Seeded XR candles:', results);
    broadcastSseEvent('state', buildStateSnapshot());
  }
  res.json({ ok: true, seeded: results });
});

app.post('/api/token', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  const nextToken = String(req.body?.token || '').replace(/^Bearer\s+/i, '').trim();
  const meta = decodeJwtMeta(nextToken);

  if (!nextToken) {
    xrAuthToken = '';
    for (const p of PAIRS) { state[p.key].xrAnchorCyclePos = null; state[p.key].xrAnchorWallMs = 0; state[p.key].price = 0; }
    connectXrWebSocket();
    return res.json({ ok: true, hasToken: false, wsState });
  }

  if (nextToken === xrAuthToken && wsState === 'online') {
    return res.json({ ok: true, hasToken: true, wsState, unchanged: true });
  }

  const check = await verifyXrTokenWithHistory(nextToken);
  if (!check.ok && (check.status === 401 || check.status === 403)) {
    console.warn('Rejected invalid XR token:', { len: nextToken.length, minsLeft: meta.minsLeft, status: check.status });
    return res.status(400).json({ ok: false, error: 'XR rejected token', status: check.status });
  }

  console.log('Accepted live XR token:', { len: nextToken.length, minsLeft: meta.minsLeft, status: check.status });
  xrAuthToken = nextToken;
  lastTokenWarnedExpMs = 0;
  wsReconnectAttempts = 0;
  for (const p of PAIRS) { state[p.key].xrAnchorCyclePos = null; state[p.key].xrAnchorWallMs = 0; }
  loadAllHistories();
  connectXrWebSocket();
  res.json({ ok: true, hasToken: true, wsState, tokenMeta: meta });
});

app.post('/api/settings', (req, res) => {
  if (!requireAdmin(req, res)) return;
  const b = req.body || {};
  if (typeof b.tokenAlertsEnabled === 'boolean') settings.tokenAlertsEnabled = b.tokenAlertsEnabled;
  if (typeof b.discordWebhook === 'string') settings.discordWebhook = b.discordWebhook.trim();
  broadcastSseEvent('state', buildStateSnapshot());
  res.json({ ok: true, settings: buildStateSnapshot().settings });
});

app.post('/api/discord/test', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (typeof req.body?.discordWebhook === 'string' && req.body.discordWebhook.trim()) {
    settings.discordWebhook = req.body.discordWebhook.trim();
  }
  const ok = await sendDiscordEmbed({
    title: '🔔 ທົດສອບ NOVA XR Relay (Data Server)',
    description: `ເຊື່ອມຕໍ່ Discord Webhook ສຳເລັດ!\nໃຊ້ສຳລັບແຈ້ງເຕືອນ Token ໃກ້ໝົດອາຍຸ / Server ຫຼຸດເທົ່ານັ້ນ.`,
    color: 0x38bdf8,
    timestamp: new Date().toISOString()
  });
  if (!ok) return res.status(400).json({ ok: false, error: 'ສົ່ງບໍ່ໄດ້ — ກວດລິ້ງ Discord Webhook' });
  res.json({ ok: true });
});

app.post('/api/actions/reload', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  await loadAllHistories();
  res.json({ ok: true });
});

app.post('/api/actions/reconnect', (req, res) => {
  if (!requireAdmin(req, res)) return;
  connectXrWebSocket();
  res.json({ ok: true, wsState });
});


// --- Hybrid Gemini AI Analysis Endpoint (reads GEMINI_API_KEY from Render env only) ---
app.post('/api/ai-analyze', async (req, res) => {
  if (!requireBotKey(req, res)) return;
  try {
    const apiKey = (process.env.GEMINI_API_KEY || '').trim();
    if (!apiKey) {
      return res.status(503).json({ ok: false, error: 'missing_gemini_key', message: 'ຍັງບໍ່ໄດ້ຕັ້ງ GEMINI_API_KEY ເທິງ Render' });
    }

    const {
      mode, trigger, pair, regime, regimeLabel, signal, confidence,
      rsi, bbPos, flowBuyPct, srContext, isHighSwing, streakLoss,
      activeStrategy, topStrategies
    } = req.body || {};

    const isSupervise = mode === 'supervise';
    const topArr = Array.isArray(topStrategies) ? topStrategies.slice(0, 6) : [];
    const allowedIds = topArr.map(s => String(s && s.id ? s.id : '')).filter(Boolean);

    const prompt = isSupervise
      ? [
          `ເຈົ້າເປັນ AI ຜູ້ຄວບຄຸມອັດຕະໂນມັດ ສະເພາະຄູ່ເງິນ ${pair || '-'} ເທົ່ານັ້ນ (ຫ້າມເວົ້າເຖິງຄູ່ອື່ນ).`,
          `ເຫດການກະຕຸ້ນ: ${trigger || 'CHECK'} | ເສຍຕິດກັນ: ${Number(streakLoss) || 0} ໄມ້`,
          `ສະພາວະ: ${regime || '-'} (${regimeLabel || '-'}) | ສັນຍານ: ${signal || '-'} (${confidence || 0}%)`,
          `RSI: ${rsi ?? '-'} | BB%: ${bbPos ?? '-'} | BuyFlow: ${flowBuyPct ?? '-'}% | SR: ${srContext || '-'} | Swingແຮງ: ${isHighSwing ? 'ແມ່ນ' : 'ບໍ່'}`,
          `ເທັກນິກປະຈຸບັນ: ${activeStrategy || '-'}`,
          `ລາຍຊື່ເທັກນິກທີ່ອະນຸຍາດ (ເລືອກ id ໃຫ້ກົງເທົ່ານັ້ນ): ${JSON.stringify(topArr)}`,
          'ຕອບເປັນ JSON object ເທົ່ານັ້ນ ໂດຍມີ fields:',
          '{"action":"KEEP|SWITCH_STRATEGY|TUNE_PARAMS|PAUSE_SWING","selectedStrategyId":"","deferTo5s":false,"confidenceAdj":0,"pauseCandles":0,"reasonLo":"ເຫດຜົນພາສາລາວສັ້ນໆ 1 ແຖວ"}',
          'ກົດ: confidenceAdj ຢູ່ລະຫວ່າງ -12 ຫາ 10, pauseCandles 0 ຫາ 3 (ໃຊ້ >0 ເມື່ອກາຟສະວິງແຮງຫຼືສ່ຽງຫຼາຍເທົ່ານັ້ນ). ຖ້າປ່ຽນເທັກນິກໃຫ້ເລືອກ id ຈາກລາຍຊື່ຂ້າງເທິງ.'
        ].join('\n')
      : [
          'ເຈົ້າເປັນຜູ້ຊ່ວຍວິເຄາະກາຟ 30 ວິນາທີ.',
          'ຕອບສັ້ນໆເປັນພາສາລາວ ບໍ່ເກີນ 4 ແຖວ ບໍ່ຕ້ອງໃຊ້ markdown ຫຼາຍ:',
          `ຄູ່ເງິນ: ${pair || '-'} | ສະພາວະ: ${regimeLabel || '-'} | ສັນຍານ: ${signal || '-'} (${confidence || 0}%)`,
          `RSI: ${rsi ?? '-'} | BB%: ${bbPos ?? '-'} | BuyFlow: ${flowBuyPct ?? '-'}% | SR: ${srContext || '-'} | Swingແຮງ: ${isHighSwing ? 'ແມ່ນ' : 'ບໍ່'}`,
          `Top AI Backtest: ${JSON.stringify(topArr.slice(0, 4))}`,
          'ສະຫຼຸບຄວາມເໝາະສົມ, ຄວາມສ່ຽງ, ແລະ ຄວນລໍຖ້າ 5 ວິ ຫຼື ບໍ່.'
        ].join('\n');

    const preferred = (process.env.GEMINI_MODEL || '').trim();
    const candidates = [preferred, 'gemini-3.5-flash-lite', 'gemini-3.1-flash-lite', 'gemini-3.8-flash']
      .filter((m, i, a) => m && a.indexOf(m) === i);

    let lastStatus = 502;
    let lastError = 'gemini_api_error';
    let usedModel = candidates[0];
    let analysis = '';

    for (const model of candidates) {
      usedModel = model;
      const ctrl = new AbortController();
      const tid = setTimeout(() => ctrl.abort(), 9000);
      let r, d;
      try {
        const genCfg = isSupervise
          ? { temperature: 0.2, maxOutputTokens: 220, responseMimeType: 'application/json' }
          : { temperature: 0.3, maxOutputTokens: 280 };
        r = await fetch(
          `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(apiKey)}`,
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            signal: ctrl.signal,
            body: JSON.stringify({
              contents: [{ parts: [{ text: prompt }] }],
              generationConfig: genCfg
            })
          }
        );
        d = await r.json().catch(() => ({}));
      } catch (fetchErr) {
        lastStatus = 504;
        lastError = fetchErr?.name === 'AbortError' ? 'gemini_timeout' : (fetchErr?.message || 'gemini_fetch_failed');
        continue;
      } finally {
        clearTimeout(tid);
      }

      if (r.ok) {
        analysis = d?.candidates?.[0]?.content?.parts?.[0]?.text || '';
        if (analysis) break;
        lastStatus = 502;
        lastError = 'gemini_empty_response';
        continue;
      }

      lastStatus = r.status;
      lastError = d?.error?.message || `gemini_http_${r.status}`;
      // Retry next model only on 404 (model retired/not found) or 429 (quota) or 503 (overloaded)
      if (![404, 429, 503].includes(r.status)) break;
    }

    if (!analysis) {
      // Never forward upstream Gemini 404 as HTTP 404 (avoid confusion with missing Express route)
      const outStatus = lastStatus === 429 ? 429 : (lastStatus === 401 || lastStatus === 403 ? 502 : 502);
      return res.status(outStatus).json({
        ok: false,
        model: usedModel,
        upstreamStatus: lastStatus,
        error: lastError
      });
    }
    if (isSupervise) {
      let parsed = null;
      try {
        const cleaned = String(analysis).trim().replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '');
        parsed = JSON.parse(cleaned);
      } catch (_) {
        parsed = null;
      }
      if (!parsed || typeof parsed !== 'object') {
        return res.status(502).json({ ok: false, model: usedModel, error: 'invalid_supervisor_json', raw: String(analysis).slice(0, 200) });
      }
      const allowedActions = ['KEEP', 'SWITCH_STRATEGY', 'TUNE_PARAMS', 'PAUSE_SWING'];
      let action = allowedActions.includes(String(parsed.action || '').toUpperCase())
        ? String(parsed.action).toUpperCase()
        : 'KEEP';
      let selectedStrategyId = String(parsed.selectedStrategyId || '').trim();
      if (action === 'SWITCH_STRATEGY' && (!selectedStrategyId || !allowedIds.includes(selectedStrategyId))) {
        action = 'KEEP';
        selectedStrategyId = '';
      }
      const deferTo5s = Boolean(parsed.deferTo5s);
      const confidenceAdj = Math.max(-12, Math.min(10, Math.round(Number(parsed.confidenceAdj) || 0)));
      const pauseCandles = Math.max(0, Math.min(3, Math.round(Number(parsed.pauseCandles) || 0)));
      const reasonLo = String(parsed.reasonLo || '').trim().slice(0, 180) || 'ຄົງແຜນເດີມຕາມສະພາວະຕະຫຼາດ';
      return res.json({
        ok: true,
        mode: 'supervise',
        model: usedModel,
        pair: String(pair || ''),
        command: { action, selectedStrategyId, deferTo5s, confidenceAdj, pauseCandles, reasonLo }
      });
    }
    res.json({ ok: true, model: usedModel, analysis });
  } catch (e) {
    res.status(500).json({ ok: false, error: 'ai_failed' });
  }
});

// --- Clean Pure Data Relay UI (GET /) ---
app.get('/', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html>
<html lang="lo">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
  <title>NOVA XR Relay — Live Data Server</title>
  <style>
    :root{
      --bg:#060a14;--card:#0e1526;--card2:#131d33;--line:#1e2b45;
      --text:#eef2ff;--muted:#8b9bb8;--green:#10b981;--red:#f43f5e;
      --blue:#3b82f6;--sky:#38bdf8;--amber:#f59e0b;
    }
    *{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
    html,body{margin:0;padding:0;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;overflow-x:hidden}
    body{min-height:100vh;padding:12px 12px 28px}
    .wrap{max-width:920px;margin:0 auto}

    .topbar{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:11px 14px;background:var(--card);border:1px solid var(--line);border-radius:16px;margin-bottom:12px;flex-wrap:wrap}
    .brand{display:flex;align-items:center;gap:10px}
    .dot{width:10px;height:10px;border-radius:50%;background:var(--muted);box-shadow:0 0 0 4px rgba(139,155,184,.12);flex-shrink:0}
    .dot.on{background:var(--green);box-shadow:0 0 0 4px rgba(16,185,129,.18),0 0 12px rgba(16,185,129,.65)}
    .dot.err{background:var(--red);box-shadow:0 0 0 4px rgba(244,63,94,.18)}
    .title{font-size:16px;font-weight:800;letter-spacing:.2px}
    .sub{font-size:11px;color:var(--muted);display:flex;align-items:center;gap:6px;margin-top:2px;flex-wrap:wrap}
    .pill{font-size:10.5px;font-weight:700;padding:3px 8px;border-radius:999px;background:var(--card2);border:1px solid var(--line);color:var(--muted);white-space:nowrap}
    .pill.ok{color:#6ee7b7;border-color:rgba(16,185,129,.4);background:rgba(16,185,129,.12)}
    .pill.warn{color:#fcd34d;border-color:rgba(245,158,11,.45);background:rgba(245,158,11,.12)}
    .pill.bad{color:#fda4af;border-color:rgba(244,63,94,.45);background:rgba(244,63,94,.12)}
    .icon-btn{display:inline-flex;align-items:center;gap:6px;padding:7px 12px;border-radius:11px;border:1px solid var(--line);background:var(--card2);color:var(--text);font-size:12px;font-weight:700;cursor:pointer}

    .kpis{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-bottom:12px}
    @media(max-width:420px){.kpis{grid-template-columns:1fr 1fr}.kpi.wide{grid-column:span 2}}
    .kpi{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:11px 13px;min-width:0}
    .kpi-label{font-size:10.5px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.45px}
    .kpi-val{font-size:20px;font-weight:800;font-variant-numeric:tabular-nums;margin-top:2px;line-height:1.15}
    .kpi-sub{font-size:11px;color:var(--muted);margin-top:2px}
    .bar{height:5px;border-radius:999px;background:#1a2540;overflow:hidden;margin-top:6px}
    .bar > i{display:block;height:100%;background:var(--green);transition:width .4s}

    .tabs{display:grid;grid-template-columns:1fr 1fr;gap:6px;background:var(--card);padding:5px;border:1px solid var(--line);border-radius:14px;margin-bottom:12px}
    .tab{border:0;background:transparent;color:var(--muted);font-size:12.5px;font-weight:700;padding:9px 8px;border-radius:10px;cursor:pointer}
    .tab.active{background:var(--card2);color:var(--text);box-shadow:0 4px 12px rgba(0,0,0,.22)}
    .pane{display:none}.pane.active{display:block}

    .panel{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:12px;overflow:hidden}
    table{width:100%;border-collapse:collapse;font-size:13px}
    th{font-size:10.5px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.4px;text-align:left;padding:7px 6px 9px;border-bottom:1px solid var(--line);white-space:nowrap}
    td{padding:10px 6px;border-bottom:1px solid rgba(30,43,69,.65);vertical-align:middle;white-space:nowrap;font-variant-numeric:tabular-nums}
    tr:last-child td{border-bottom:0}
    .r{text-align:right}.c{text-align:center}
    .sym{font-weight:800;font-size:13.5px}
    .price{font-weight:800;font-size:13.5px;transition:color .2s}
    .up{color:#34d399}.dn{color:#fb7185}
    .badge{display:inline-flex;align-items:center;justify-content:center;font-size:10.5px;font-weight:800;padding:3px 8px;border-radius:999px}
    .b-an{background:rgba(56,189,248,.14);color:#7dd3fc;border:1px solid rgba(56,189,248,.3)}
    .b-or{background:rgba(16,185,129,.15);color:#6ee7b7;border:1px solid rgba(16,185,129,.32)}
    .b-wait{background:#182238;color:var(--muted);border:1px solid var(--line)}
    .tmr{font-weight:800;font-size:13px}
    .tmr.hot{color:#fde047}

    .set-grid{display:grid;grid-template-columns:1fr;gap:12px}
    @media(min-width:740px){.set-grid{grid-template-columns:1fr 1fr}}
    .card-hd{margin:0 0 10px;font-size:13.5px;font-weight:800}
    .field{margin-bottom:11px}
    .field label{display:block;font-size:11.5px;font-weight:700;color:var(--muted);margin-bottom:5px}
    input[type="text"],input[type="password"],input[type="url"]{width:100%;padding:11px 12px;border-radius:11px;border:1px solid var(--line);background:#090f1d;color:var(--text);font-size:13px;outline:none}
    input:focus{border-color:var(--blue)}
    .row-sw{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 12px;border-radius:12px;background:var(--card2);border:1px solid var(--line);margin-bottom:10px}
    .sw-t{font-size:13px;font-weight:700}
    .sw-d{font-size:11px;color:var(--muted);margin-top:2px}
    .switch{position:relative;width:44px;height:25px;flex-shrink:0}
    .switch input{opacity:0;width:0;height:0}
    .slider{position:absolute;inset:0;background:#253352;border-radius:999px;cursor:pointer;transition:.2s}
    .slider:before{content:"";position:absolute;width:19px;height:19px;left:3px;top:3px;background:#fff;border-radius:50%;transition:.2s}
    .switch input:checked + .slider{background:var(--green)}
    .switch input:checked + .slider:before{transform:translateX(19px)}
    .btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;padding:10px 14px;border-radius:11px;border:0;font-size:13px;font-weight:800;cursor:pointer;width:100%}
    .btn-primary{background:linear-gradient(135deg,#2563eb,#1d4ed8);color:#fff}
    .btn-sec{background:var(--card2);border:1px solid var(--line);color:var(--text)}
    .btn-row{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:8px}
    .msg{font-size:12px;margin-top:8px;min-height:16px}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="topbar">
      <div class="brand">
        <span id="statusDot" class="dot"></span>
        <div>
          <div class="title">NOVA XR Relay</div>
          <div class="sub">
            <span id="ssePill" class="pill">SSE...</span>
            <span id="wsPill" class="pill">WS: --</span>
          </div>
        </div>
      </div>
      <button class="icon-btn" onclick="openTab('settings')">⚙️ ຕັ້ງຄ່າ</button>
    </div>

    <div class="kpis">
      <div class="kpi wide">
        <div class="kpi-label">XR Token</div>
        <div class="kpi-val" id="kTok">--</div>
        <div class="bar"><i id="kTokBar" style="width:0%"></i></div>
      </div>
      <div class="kpi">
        <div class="kpi-label">ແທ່ງທຽນ (BTC)</div>
        <div class="kpi-val" id="kCandles">0</div>
        <div class="kpi-sub">10 ຄູ່ເງິນສົດ</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">ຜູ້ເຊື່ອມຕໍ່</div>
        <div class="kpi-val" id="kClients">0</div>
        <div class="kpi-sub" id="kAlert">Alerts: --</div>
      </div>
    </div>

    <div class="tabs">
      <button class="tab active" data-tab="market" onclick="openTab('market')">📊 ຕະຫຼາດ (10 ຄູ່)</button>
      <button class="tab" data-tab="settings" onclick="openTab('settings')">⚙️ ຕັ້ງຄ່າ</button>
    </div>

    <div id="pane-market" class="pane active">
      <div class="panel">
        <table>
          <thead>
            <tr>
              <th>Pair</th>
              <th class="r">Price</th>
              <th class="c">Phase</th>
              <th class="r">Timer</th>
              <th class="r">Candles</th>
            </tr>
          </thead>
          <tbody id="marketBody"></tbody>
        </table>
      </div>
    </div>

    <div id="pane-settings" class="pane">
      <div class="set-grid">
        <div class="panel">
          <div class="card-hd">🔑 Key sever xr</div>
          <div class="field">
            <label>ໃຊ້ໄດ້ບໍ່ຈຳກັດຈຳນວນບັອດພ້ອມກັນ</label>
            <input id="inpBotKey" type="password" placeholder="••••••••••••" readonly>
          </div>
          <div class="btn-row">
            <button class="btn btn-primary" id="btnToggleKey" onclick="toggleBotKey()">👁 ສະແດງ / ເຊື່ອງ Key</button>
            <button class="btn btn-sec" onclick="copyBotKey()">📋 ກັອບ Key</button>
          </div>
          <button class="btn btn-sec" style="margin-top:8px" onclick="saveBotKey('rotate')">🔄 ສ້າງ Key sever xr</button>
          <div id="keyMsg" class="msg"></div>
        </div>

        <div class="panel">
          <div class="card-hd">XR Token</div>
          <div class="field">
            <label>ວາງ XR Bearer Token ໃໝ່</label>
            <input id="inpToken" type="text" placeholder="Bearer eyJ...">
          </div>
          <button class="btn btn-primary" onclick="updateToken()">🚀 ອັບເດດ Token</button>
          <div class="btn-row">
            <button class="btn btn-sec" onclick="doAction('reconnect')">🔌 Reconnect WS</button>
            <button class="btn btn-sec" onclick="doAction('reload')">🔄 ໂຫຼດແທ່ງທຽນ</button>
          </div>
          <div id="tokMsg" class="msg"></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const ORDER = ['BTCUSDT','ETHUSDT','BNBUSDT','SOLUSDT','SUIUSDT','XRPUSDT','DOGEUSDT','TRXUSDT','XAUUSD','XAGUSD'];
    let latest = null, lastPrices = {}, sseOk = false, settingsLoaded = false;

    const HIDDEN_ADMIN_KEY = 'Daodao22022011';
    let cachedBotKey = '';
    let keyShown = false;
    function getSecret() {
      return localStorage.getItem('nova_admin_secret') || HIDDEN_ADMIN_KEY;
    }

    function openTab(name) {
      document.querySelectorAll('.tab').forEach(b => b.classList.toggle('active', b.dataset.tab === name));
      document.querySelectorAll('.pane').forEach(p => p.classList.toggle('active', p.id === 'pane-' + name));
    }

    function fmtLeft(sec) {
      if (sec === null || sec === undefined) return '--';
      const h = Math.floor(sec / 3600);
      const m = Math.floor((sec % 3600) / 60);
      return h > 0 ? (h + 'h ' + m + 'm') : (m + 'm');
    }

    function setMsg(id, text, ok) {
      const el = document.getElementById(id);
      el.textContent = text;
      el.style.color = ok ? '#34d399' : '#fb7185';
    }

    function renderAll() {
      if (!latest) return;
      const dot = document.getElementById('statusDot');
      const wsPill = document.getElementById('wsPill');
      const on = latest.wsState === 'online';
      dot.className = 'dot ' + (on ? 'on' : (latest.wsState === 'token_invalid' ? 'err' : ''));
      const age = latest.lastXrDataAgeSec;
      const stale = on && age !== null && age > 15;
      wsPill.textContent = on ? (stale ? ('STALE ' + age + 's') : ('WS: ' + (age !== null ? age + 's' : 'online'))) : ('WS: ' + latest.wsState);
      wsPill.className = 'pill ' + (on && !stale ? 'ok' : (latest.wsState === 'token_invalid' || stale ? 'bad' : 'warn'));

      const tm = latest.tokenMeta;
      const kTok = document.getElementById('kTok');
      const bar = document.getElementById('kTokBar');
      if (latest.hasToken && tm && tm.secsLeft !== null) {
        kTok.textContent = fmtLeft(tm.secsLeft);
        const pct = Math.max(0, Math.min(100, Math.round((tm.secsLeft / 7200) * 100)));
        bar.style.width = pct + '%';
        bar.style.background = tm.secsLeft <= 900 ? 'var(--red)' : (tm.secsLeft <= 1800 ? 'var(--amber)' : 'var(--green)');
      } else {
        kTok.textContent = latest.hasToken ? 'OK' : 'NO';
        bar.style.width = latest.hasToken ? '100%' : '0%';
      }

      const btc = latest.pairs && latest.pairs.BTCUSDT;
      document.getElementById('kCandles').textContent = btc ? (btc.candleCount || 0) : 0;
      document.getElementById('kClients').textContent = latest.sseCount || 0;
      const cfg = latest.settings || {};
      document.getElementById('kAlert').textContent = 'Key: ໃຊ້ໄດ້ບໍ່ຈຳກັດ';

      if (!settingsLoaded) { settingsLoaded = true; }

      document.getElementById('marketBody').innerHTML = ORDER.map(k => {
        const p = latest.pairs && latest.pairs[k];
        if (!p) return '';
        const pr = Number(p.price) || 0;
        const prev = lastPrices[k];
        const cls = (prev !== undefined && pr !== prev) ? (pr > prev ? 'up' : 'dn') : '';
        lastPrices[k] = pr;
        const ph = p.phase === 'ANALYZE'
          ? '<span class="badge b-an">ANALYZE</span>'
          : (p.phase === 'ORDER' ? '<span class="badge b-or">ORDER</span>' : '<span class="badge b-wait">--</span>');
        const rem = p.remainingSec !== null ? (p.remainingSec + 's') : '--';
        const hot = p.phase === 'ANALYZE' && p.remainingSec !== null && p.remainingSec <= 10 ? 'hot' : '';
        return '<tr>'
          + '<td class="sym">' + p.symbol + '</td>'
          + '<td class="r price ' + cls + '">' + (pr > 0 ? pr.toFixed(p.decimals) : '--') + '</td>'
          + '<td class="c">' + ph + '</td>'
          + '<td class="r tmr ' + hot + '">' + rem + '</td>'
          + '<td class="r" style="color:var(--muted)">' + (p.candleCount || 0) + '</td>'
          + '</tr>';
      }).join('');
    }

    async function apiPost(path, body) {
      const res = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...body, secret: getSecret() })
      });
      const data = await res.json().catch(() => ({}));
      return { ok: res.ok, status: res.status, data };
    }

    async function updateToken() {
      const token = document.getElementById('inpToken').value.trim();
      const r = await apiPost('/api/token', { token });
      setMsg('tokMsg', r.ok ? '✅ ອັບເດດ Token ສຳເລັດ' : ('❌ ' + (r.data.error || 'Error ' + r.status)), r.ok);
      if (r.ok) document.getElementById('inpToken').value = '';
    }

    async function doAction(act) {
      const r = await apiPost('/api/actions/' + act, {});
      setMsg('tokMsg', r.ok ? '✅ ດຳເນີນການແລ້ວ' : ('❌ ' + (r.data.error || 'Error')), r.ok);
    }

    async function ensureBotKeyLoaded() {
      if (cachedBotKey) return cachedBotKey;
      const r = await apiPost('/api/key/get', {});
      if (r.ok && r.data.botAccessKey) {
        cachedBotKey = r.data.botAccessKey;
        return cachedBotKey;
      }
      setMsg('keyMsg', '❌ ' + (r.data.error || 'Error ' + r.status), false);
      return '';
    }

    async function toggleBotKey() {
      const inp = document.getElementById('inpBotKey');
      if (!keyShown) {
        const k = await ensureBotKeyLoaded();
        if (!k) return;
        keyShown = true;
        inp.type = 'text';
        inp.value = k;
        setMsg('keyMsg', '✅ ສະແດງ Key ແລ້ວ (ໃຊ້ໄດ້ບໍ່ຈຳກັດບັອດ)', true);
      } else {
        keyShown = false;
        inp.type = 'password';
        setMsg('keyMsg', '🔒 ເຊື່ອງ Key ແລ້ວ', true);
      }
    }

    async function copyBotKey() {
      const k = await ensureBotKeyLoaded();
      if (!k) return;
      try {
        await navigator.clipboard.writeText(k);
        setMsg('keyMsg', '✅ ກັອບ Key ແລ້ວ!', true);
      } catch (_) {
        const inp = document.getElementById('inpBotKey');
        inp.type = 'text'; inp.value = k; keyShown = true;
        inp.select();
        setMsg('keyMsg', 'ກົດກັອບຈາກຊ່ອງຂ້າງເທິງ', true);
      }
    }

    async function saveBotKey(mode) {
      const r = await apiPost('/api/key/set', { mode: mode || 'rotate' });
      if (r.ok && r.data.botAccessKey) {
        cachedBotKey = r.data.botAccessKey;
        const inp = document.getElementById('inpBotKey');
        inp.value = cachedBotKey;
        inp.type = 'text';
        keyShown = true;
        setMsg('keyMsg', '✅ ສ້າງ Key sever xr ໃໝ່ແລ້ວ', true);
      } else {
        setMsg('keyMsg', '❌ ' + (r.data.error || 'Error ' + r.status), false);
      }
    }

    function connectSse() {
      const ssePill = document.getElementById('ssePill');
      const es = new EventSource('/api/ui/stream');
      es.onopen = () => { sseOk = true; ssePill.textContent = '⚡ SSE'; ssePill.className = 'pill ok'; };
      es.addEventListener('state', e => { try { latest = JSON.parse(e.data); renderAll(); } catch (_) {} });
      es.addEventListener('tick', e => {
        try {
          const d = JSON.parse(e.data);
          if (latest && d.pair && latest.pairs) {
            latest.wsState = d.wsState;
            latest.hasToken = d.hasToken;
            latest.pairs[d.pair.key] = d.pair;
            renderAll();
          }
        } catch (_) {}
      });
      es.onerror = () => { sseOk = false; ssePill.textContent = 'POLL'; ssePill.className = 'pill warn'; };
    }

    async function fallbackPoll() {
      try {
        const res = await fetch('/api/ui/state?_t=' + Date.now());
        if (res.ok) { latest = await res.json(); renderAll(); }
      } catch (_) {}
    }

    fallbackPoll();
    connectSse();
    setInterval(() => { if (!sseOk) fallbackPoll(); }, 1500);
  </script>
</body>
</html>`);
});

// --- Background Loops ---
setInterval(() => {
  const now = Date.now();
  if (!xrAuthToken || wsState !== 'online') return;
  if (lastWsMessageAt > 0 && now - lastWsMessageAt > 45000) {
    console.warn('XR WS silent >45s, reconnecting...');
    connectXrWebSocket();
    return;
  }
  if (lastXrDataAt > 0 && now - lastXrDataAt > 20000) {
    if (now - lastXrDataWarnAt > 15000) {
      lastXrDataWarnAt = now;
      console.warn('XR WS data silent >20s (pings only), forcing reconnect...');
    }
    connectXrWebSocket();
  }
}, 10000);

setInterval(() => {
  checkTokenAlerts();
}, 15000);

setInterval(() => {
  if ((botSseClients.size + uiSseClients.size) > 0 && xrAuthToken && wsState === 'online') {
    broadcastSseEvent('state', buildStateSnapshot());
  }
}, 500);

setInterval(() => {
  if (xrAuthToken && wsState === 'online') {
    loadAllHistories().catch(() => {});
  }
}, 30000);

app.listen(PORT, () => {
  console.log(`NOVA XR Relay listening on port ${PORT}`);
  console.log(`Key server xr active (len: ${botAccessKey.length}, env: ${process.env.BOT_ACCESS_KEY ? 'BOT_ACCESS_KEY' : 'auto'})`);
  if (xrAuthToken) {
    loadAllHistories();
    connectXrWebSocket();
  }
});
