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

// --- Automation & Discord Config (in-memory; optionally seeded from env) ---
const settings = {
  autoSignalEnabled: true,
  tokenAlertsEnabled: true,
  discordWebhook: (process.env.DISCORD_WEBHOOK_URL || '').trim(),
  minConfidence: 66,
  lockSec: 10,
  enabledPairs: Object.fromEntries(PAIRS.map((p) => [p.key, true]))
};

const signalStats = {
  wins: 0,
  losses: 0,
  draws: 0,
  streak: 0, // positive = win streak, negative = loss streak
  active: {}, // pairKey -> pending trade object
  history: [], // newest first, max 50
  lastCycleLocked: {} // pairKey -> cycleId string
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

// --- Lightweight Technical Signal Engine (100% official XR candles) ---
function calcEma(values, period) {
  if (!values || values.length < period) return null;
  const k = 2 / (period + 1);
  let ema = values.slice(0, period).reduce((a, b) => a + b, 0) / period;
  for (let i = period; i < values.length; i++) ema = values[i] * k + ema * (1 - k);
  return ema;
}

function calcRsi(values, period = 14) {
  if (!values || values.length < period + 1) return 50;
  let gains = 0;
  let losses = 0;
  for (let i = values.length - period; i < values.length; i++) {
    const d = values[i] - values[i - 1];
    if (d > 0) gains += d;
    else losses -= d;
  }
  if (losses === 0) return gains === 0 ? 50 : 100;
  const rs = gains / losses;
  return 100 - (100 / (1 + rs));
}

function analyzePair(st) {
  const candles = st.candles;
  if (!candles || candles.length < 30 || !st.price) {
    return { side: 'WAIT', confidence: 0, reason: 'ລໍແທ່ງທຽນ' };
  }
  const closes = candles.slice(-80).map((c) => Number(c.close));
  const ema9 = calcEma(closes, 9);
  const ema21 = calcEma(closes, 21);
  const ema12 = calcEma(closes, 12);
  const ema26 = calcEma(closes, 26);
  const rsi = calcRsi(closes, 14);
  const last = candles[candles.length - 1];
  const prev = candles[candles.length - 2];

  let score = 0;
  const tags = [];

  if (ema9 !== null && ema21 !== null) {
    const diffPct = ((ema9 - ema21) / Math.max(ema21, 1e-9)) * 100;
    if (diffPct > 0.01) { score += 1.6; tags.push('EMA↑'); }
    else if (diffPct < -0.01) { score -= 1.6; tags.push('EMA↓'); }
  }

  if (ema12 !== null && ema26 !== null) {
    if (ema12 > ema26) { score += 1.0; tags.push('MACD+'); }
    else if (ema12 < ema26) { score -= 1.0; tags.push('MACD-'); }
  }

  if (rsi >= 55 && rsi <= 72) { score += 1.1; tags.push(`RSI ${Math.round(rsi)}`); }
  else if (rsi <= 45 && rsi >= 28) { score -= 1.1; tags.push(`RSI ${Math.round(rsi)}`); }
  else if (rsi > 75) { score -= 0.7; tags.push('OB'); }
  else if (rsi < 25) { score += 0.7; tags.push('OS'); }

  const body = last.close - last.open;
  const range = Math.max(last.high - last.low, 1e-9);
  if (Math.abs(body) / range >= 0.35) {
    if (body > 0) { score += 0.8; tags.push('Bull'); }
    else { score -= 0.8; tags.push('Bear'); }
  }

  if (prev && last.close > prev.close) score += 0.4;
  else if (prev && last.close < prev.close) score -= 0.4;

  if (st.xrSentiment !== null && Number.isFinite(st.xrSentiment)) {
    if (st.xrSentiment >= 58) { score += 0.9; tags.push(`Sent ${Math.round(st.xrSentiment)}%`); }
    else if (st.xrSentiment <= 42) { score -= 0.9; tags.push(`Sent ${Math.round(st.xrSentiment)}%`); }
  }

  const absScore = Math.abs(score);
  const side = absScore >= 1.2 ? (score > 0 ? 'BUY' : 'SELL') : 'WAIT';
  const confidence = Math.max(45, Math.min(94, Math.round(48 + absScore * 8.2)));
  return {
    side,
    confidence: side === 'WAIT' ? Math.min(54, confidence) : confidence,
    reason: tags.slice(0, 3).join(' · ') || 'Neutral'
  };
}

function getStatsSnapshot() {
  const total = signalStats.wins + signalStats.losses;
  return {
    wins: signalStats.wins,
    losses: signalStats.losses,
    draws: signalStats.draws,
    total,
    winRate: total > 0 ? Math.round((signalStats.wins / total) * 1000) / 10 : 0,
    streak: signalStats.streak,
    activeCount: Object.keys(signalStats.active).length
  };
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
      body: JSON.stringify({
        username: 'NOVA XR Relay',
        embeds: [embed]
      }),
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

function checkAutoSignalsAndAlerts() {
  const now = Date.now();
  const meta = xrAuthToken ? decodeJwtMeta(xrAuthToken) : null;

  // 1) Token expiry / offline Discord alerts
  if (settings.tokenAlertsEnabled && settings.discordWebhook) {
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

  // 2) Auto Signal Engine (lock at ANALYZE remainingSec <= lockSec, resolve when next cycle returns to ANALYZE)
  if (!xrAuthToken || wsState !== 'online') return;

  for (const p of PAIRS) {
    const st = state[p.key];
    if (!st.price || st.xrAnchorCyclePos === null || st.xrAnchorWallMs <= 0) continue;

    const elapsed = Math.max(0, Math.floor((now - st.xrAnchorWallMs) / 1000));
    const cycleSec = (st.xrAnchorCyclePos + elapsed) % 60;
    const isAnalyze = cycleSec < 30;
    const phase = isAnalyze ? 'ANALYZE' : 'ORDER';
    const remainingSec = isAnalyze ? (30 - cycleSec) : (60 - cycleSec);
    const live = analyzePair(st);
    st.signal = live;

    // Resolve any active pending trade once ORDER ends and cycle enters ANALYZE
    const active = signalStats.active[p.key];
    if (active && phase === 'ANALYZE' && (now - active.lockedAt) >= 22000) {
      const exitPrice = st.price;
      let result = 'DRAW';
      if (exitPrice > active.entryPrice) result = active.side === 'BUY' ? 'WIN' : 'LOSS';
      else if (exitPrice < active.entryPrice) result = active.side === 'SELL' ? 'WIN' : 'LOSS';

      if (result === 'WIN') {
        signalStats.wins++;
        signalStats.streak = signalStats.streak >= 0 ? signalStats.streak + 1 : 1;
      } else if (result === 'LOSS') {
        signalStats.losses++;
        signalStats.streak = signalStats.streak <= 0 ? signalStats.streak - 1 : -1;
      } else {
        signalStats.draws++;
      }

      const closed = {
        ...active,
        exitPrice,
        result,
        closedAt: now
      };
      delete signalStats.active[p.key];
      signalStats.history.unshift(closed);
      if (signalStats.history.length > 50) signalStats.history.pop();

      const stats = getStatsSnapshot();
      broadcastSseEvent('signal', { type: 'result', item: closed, stats });

      if (settings.autoSignalEnabled && settings.discordWebhook) {
        const icon = result === 'WIN' ? '✅' : (result === 'LOSS' ? '❌' : '⚪');
        const color = result === 'WIN' ? 0x10b981 : (result === 'LOSS' ? 0xef4444 : 0x64748b);
        sendDiscordEmbed({
          title: `${icon} ${result} · ${p.symbol} (${active.side})`,
          description: `Entry: \`${active.entryPrice.toFixed(p.decimals)}\` → Exit: \`${exitPrice.toFixed(p.decimals)}\`\nWin Rate: **${stats.winRate}%** (${stats.wins}W / ${stats.losses}L)`,
          color,
          timestamp: new Date(now).toISOString()
        }).catch(() => {});
      }
    }

    // Lock new signal when ANALYZE <= lockSec
    if (!settings.autoSignalEnabled || !settings.enabledPairs[p.key]) continue;
    if (signalStats.active[p.key]) continue;
    if (phase !== 'ANALYZE' || remainingSec > settings.lockSec) continue;

    const cycleBucket = Math.floor(now / 50000);
    if (signalStats.lastCycleLocked[p.key] === cycleBucket) continue;
    if (live.side === 'WAIT' || live.confidence < settings.minConfidence) continue;

    signalStats.lastCycleLocked[p.key] = cycleBucket;
    const locked = {
      id: `${p.symbol}-${now}`,
      key: p.key,
      symbol: p.symbol,
      decimals: p.decimals,
      side: live.side,
      confidence: live.confidence,
      reason: live.reason,
      entryPrice: st.price,
      lockedAt: now
    };
    signalStats.active[p.key] = locked;
    broadcastSseEvent('signal', { type: 'lock', item: locked, stats: getStatsSnapshot() });

    if (settings.discordWebhook) {
      const isBuy = locked.side === 'BUY';
      sendDiscordEmbed({
        title: `${isBuy ? '🟢 BUY' : '🔴 SELL'} · ${p.symbol} (${locked.confidence}%)`,
        description: `ລາຄາເຂົ້າ: \`${locked.entryPrice.toFixed(p.decimals)}\`\nເຫດຜົນ: ${locked.reason}\nກົດໃນຮອບ **ORDER** ຖັດໄປ`,
        color: isBuy ? 0x10b981 : 0xef4444,
        timestamp: new Date(now).toISOString()
      }).catch(() => {});
    }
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
    signal: st.signal || { side: 'WAIT', confidence: 0, reason: '' },
    activeTrade: signalStats.active[p.key] || null,
    enabled: Boolean(settings.enabledPairs[p.key])
  };
}

function buildStateSnapshot() {
  const now = Date.now();
  const pairs = {};
  for (const p of PAIRS) pairs[p.key] = computePairSnapshot(p, now);
  const meta = xrAuthToken ? decodeJwtMeta(xrAuthToken) : null;
  return {
    ok: true,
    wsState,
    hasToken: Boolean(xrAuthToken),
    tokenMeta: meta,
    serverTimeMs: now,
    uptimeSec: Math.round(process.uptime()),
    xrTimeOffsetMs,
    sseCount: sseClients.size,
    settings: {
      autoSignalEnabled: settings.autoSignalEnabled,
      tokenAlertsEnabled: settings.tokenAlertsEnabled,
      hasDiscordWebhook: Boolean(settings.discordWebhook),
      minConfidence: settings.minConfidence,
      lockSec: settings.lockSec,
      enabledPairs: settings.enabledPairs
    },
    stats: getStatsSnapshot(),
    activeSignals: Object.values(signalStats.active),
    recentSignals: signalStats.history.slice(0, 25),
    pairs
  };
}

function broadcastSseEvent(eventName, payload) {
  if (sseClients.size === 0) return;
  const chunk = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try {
      if (res.writableEnded || res.destroyed) sseClients.delete(res);
      else res.write(chunk);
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
    candles: [],
    signal: { side: 'WAIT', confidence: 0, reason: '' }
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

// --- Middleware (CORS + no-store for API) ---
app.use(express.json({ limit: '2mb' }));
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

function requireAdmin(req, res) {
  if (!ADMIN_SECRET) return true;
  const provided = String(req.body?.secret || req.headers['x-admin-secret'] || '').trim();
  if (provided !== ADMIN_SECRET) {
    res.status(401).json({ ok: false, error: 'Invalid admin secret' });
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
    const rows = Array.isArray(json?.data?.charts) ? json.data.charts : (Array.isArray(json?.data) ? json.data : (Array.isArray(json) ? json : null));
    if (pairCode === 'BTC' && (!rows || rows.length === 0)) {
      console.warn('XR history BTC empty/shape:', { keys: json && typeof json === 'object' ? Object.keys(json) : typeof json, sample: JSON.stringify(json).slice(0, 180) });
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
  if (sorted.length === 0) {
    if (p.xrPair === 'BTC') console.warn('XR merge BTC 0 rows, sample:', JSON.stringify(rows[0]).slice(0, 160));
    return 0;
  }
  const lastLive = st.candles.slice(-2);
  const merged = new Map();
  for (const c of sorted) merged.set(c.time, c);
  for (const c of lastLive) {
    if (!merged.has(c.time) || c.time >= sorted[sorted.length - 1].time) merged.set(c.time, c);
  }
  st.candles = Array.from(merged.values()).sort((a, b) => a.time - b.time).slice(-MAX_CANDLES);
  if (!st.price) st.price = st.candles[st.candles.length - 1].close;
  st.signal = analyzePair(st);
  return st.candles.length;
}

async function loadHistoryForPair(p) {
  const nowSec = Math.floor(Date.now() / 1000);
  // Try 3h lookback first; if empty, fallback to 1h lookback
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
    if (loadedPairs > 0 && sseClients.size > 0) {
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
    last.open = open; last.high = high; last.low = low; last.close = close;
    last.volume = Math.max(last.volume || 0, effVol);
    last.buyVol = buyVol; last.sellVol = sellVol;
  }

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
    lastWsMessageAt = Date.now();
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
    tokenMinsLeft: meta ? meta.minsLeft : null,
    autoSignalEnabled: settings.autoSignalEnabled,
    lastTickAgeSec: lastWsMessageAt ? Math.round((Date.now() - lastWsMessageAt) / 1000) : null,
    uptimeSec: Math.round(process.uptime())
  });
});

app.get('/api/state', (req, res) => {
  res.json(buildStateSnapshot());
});

app.get('/api/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.socket && typeof req.socket.setNoDelay === 'function') req.socket.setNoDelay(true);
  if (typeof res.flushHeaders === 'function') res.flushHeaders();

  sseClients.add(res);
  res.write(`event: state\ndata: ${JSON.stringify(buildStateSnapshot())}\n\n`);

  const keepAlive = setInterval(() => {
    try {
      if (res.writableEnded || res.destroyed) { clearInterval(keepAlive); sseClients.delete(res); }
      else res.write(': ping\n\n');
    } catch (_) {
      clearInterval(keepAlive);
      sseClients.delete(res);
    }
  }, 15000);

  req.on('close', () => { clearInterval(keepAlive); sseClients.delete(res); });
});

app.get('/api/candles', (req, res) => {
  const rawPair = String(req.query.pair || 'BTCUSDT').trim().toUpperCase();
  const pairObj = PAIR_MAP[rawPair] || PAIRS.find((p) => p.xrPair === rawPair || p.xrPairAlt === rawPair);
  if (!pairObj) return res.status(404).json({ ok: false, error: 'Pair not found' });

  const limit = Math.max(10, Math.min(MAX_CANDLES, Number(req.query.limit) || 240));
  const st = state[pairObj.key];
  res.json({ ok: true, key: pairObj.key, symbol: pairObj.symbol, wsState, price: st.price, candles: st.candles.slice(-limit) });
});

// Seed historical XR candles from Tampermonkey (browser session bypasses Render IP/rate limits)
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

  const countPairs = Object.keys(results).length;
  if (countPairs > 0) {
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

  // Fast reject likely refresh tokens (> 135m lifetime) or 401/403 from XR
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
  if (typeof b.autoSignalEnabled === 'boolean') settings.autoSignalEnabled = b.autoSignalEnabled;
  if (typeof b.tokenAlertsEnabled === 'boolean') settings.tokenAlertsEnabled = b.tokenAlertsEnabled;
  if (typeof b.discordWebhook === 'string') settings.discordWebhook = b.discordWebhook.trim();
  if (Number.isFinite(Number(b.minConfidence))) settings.minConfidence = Math.max(55, Math.min(90, Math.round(Number(b.minConfidence))));
  if (Number.isFinite(Number(b.lockSec))) settings.lockSec = Math.max(5, Math.min(20, Math.round(Number(b.lockSec))));
  if (b.enabledPairs && typeof b.enabledPairs === 'object') {
    for (const p of PAIRS) {
      if (typeof b.enabledPairs[p.key] === 'boolean') settings.enabledPairs[p.key] = b.enabledPairs[p.key];
    }
  }
  broadcastSseEvent('state', buildStateSnapshot());
  res.json({ ok: true, settings: buildStateSnapshot().settings });
});

app.post('/api/discord/test', async (req, res) => {
  if (!requireAdmin(req, res)) return;
  if (typeof req.body?.discordWebhook === 'string' && req.body.discordWebhook.trim()) {
    settings.discordWebhook = req.body.discordWebhook.trim();
  }
  const ok = await sendDiscordEmbed({
    title: '🔔 ທົດສອບ NOVA XR Relay 24/7',
    description: `ເຊື່ອມຕໍ່ Discord Webhook ສຳເລັດ!\nAuto Signal: **${settings.autoSignalEnabled ? 'ON' : 'OFF'}** · WS: **${wsState}**`,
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

app.post('/api/signals/clear', (req, res) => {
  if (!requireAdmin(req, res)) return;
  signalStats.wins = 0; signalStats.losses = 0; signalStats.draws = 0; signalStats.streak = 0;
  signalStats.history = [];
  broadcastSseEvent('state', buildStateSnapshot());
  res.json({ ok: true, stats: getStatsSnapshot() });
});

// --- Modern Responsive Dashboard UI (GET /) ---
app.get('/', (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html>
<html lang="lo">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
  <title>NOVA XR Relay — 24/7 Auto Signal</title>
  <style>
    :root{
      --bg:#060a14;--card:#0e1526;--card2:#131d33;--line:#1e2b45;
      --text:#eef2ff;--muted:#8b9bb8;--green:#10b981;--red:#f43f5e;
      --blue:#3b82f6;--sky:#38bdf8;--amber:#f59e0b;
    }
    *{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
    html,body{margin:0;padding:0;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;overflow-x:hidden}
    body{min-height:100vh;padding:12px 12px 28px}
    .wrap{max-width:1120px;margin:0 auto}

    /* Header */
    .topbar{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:10px 14px;background:var(--card);border:1px solid var(--line);border-radius:16px;margin-bottom:12px;flex-wrap:wrap}
    .brand{display:flex;align-items:center;gap:10px;min-width:0}
    .dot{width:10px;height:10px;border-radius:50%;background:var(--muted);box-shadow:0 0 0 4px rgba(139,155,184,.12);flex-shrink:0}
    .dot.on{background:var(--green);box-shadow:0 0 0 4px rgba(16,185,129,.18),0 0 12px rgba(16,185,129,.65)}
    .dot.err{background:var(--red);box-shadow:0 0 0 4px rgba(244,63,94,.18)}
    .title{font-size:16px;font-weight:800;letter-spacing:.2px;white-space:nowrap}
    .sub{font-size:11px;color:var(--muted);display:flex;align-items:center;gap:6px;flex-wrap:wrap}
    .top-actions{display:flex;align-items:center;gap:8px;flex-shrink:0}
    .pill{font-size:11px;font-weight:700;padding:4px 9px;border-radius:999px;background:var(--card2);border:1px solid var(--line);color:var(--muted);white-space:nowrap}
    .pill.ok{color:#6ee7b7;border-color:rgba(16,185,129,.4);background:rgba(16,185,129,.12)}
    .pill.warn{color:#fcd34d;border-color:rgba(245,158,11,.45);background:rgba(245,158,11,.12)}
    .pill.bad{color:#fda4af;border-color:rgba(244,63,94,.45);background:rgba(244,63,94,.12)}
    .icon-btn{display:inline-flex;align-items:center;gap:6px;padding:7px 12px;border-radius:11px;border:1px solid var(--line);background:var(--card2);color:var(--text);font-size:12px;font-weight:700;cursor:pointer}
    .icon-btn:active{transform:scale(.97)}

    /* KPI Grid */
    .kpis{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin-bottom:12px}
    @media(min-width:760px){.kpis{grid-template-columns:repeat(4,minmax(0,1fr))}}
    .kpi{background:var(--card);border:1px solid var(--line);border-radius:15px;padding:12px 14px;display:flex;flex-direction:column;gap:4px;min-width:0}
    .kpi.clickable{cursor:pointer;transition:border-color .15s}
    .kpi.clickable:hover{border-color:#334873}
    .kpi-label{font-size:11px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.5px}
    .kpi-val{font-size:21px;font-weight:800;font-variant-numeric:tabular-nums;line-height:1.15}
    .kpi-sub{font-size:11px;color:var(--muted)}
    .bar{height:5px;border-radius:999px;background:#1a2540;overflow:hidden;margin-top:4px}
    .bar > i{display:block;height:100%;background:var(--green);transition:width .4s}

    /* Tabs */
    .tabs{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;background:var(--card);padding:5px;border:1px solid var(--line);border-radius:14px;margin-bottom:12px}
    .tab{border:0;background:transparent;color:var(--muted);font-size:12.5px;font-weight:700;padding:9px 8px;border-radius:10px;cursor:pointer;white-space:nowrap}
    .tab.active{background:var(--card2);color:var(--text);box-shadow:0 1px 0 rgba(255,255,255,.04) inset,0 4px 12px rgba(0,0,0,.25)}
    .pane{display:none}.pane.active{display:block}

    /* Panel */
    .panel{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:12px;overflow:hidden}
    .table-wrap{width:100%;overflow-x:auto}
    table{width:100%;border-collapse:collapse;font-size:12.5px;table-layout:auto}
    th{font-size:10px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.35px;text-align:left;padding:7px 5px 9px;border-bottom:1px solid var(--line);white-space:nowrap}
    td{padding:9px 5px;border-bottom:1px solid rgba(30,43,69,.65);vertical-align:middle;white-space:nowrap;font-variant-numeric:tabular-nums}
    .sym-sub{display:block;font-size:10px;font-weight:600;color:var(--muted);margin-top:1px}
    tr:last-child td{border-bottom:0}
    .r{text-align:right}.c{text-align:center}
    .sym{font-weight:800;font-size:13.5px}
    .price{font-weight:800;font-size:13.5px;transition:color .2s}
    .up{color:#34d399}.dn{color:#fb7185}
    .badge{display:inline-flex;align-items:center;justify-content:center;font-size:10px;font-weight:800;padding:3px 6px;border-radius:999px;letter-spacing:.15px}
    .b-an{background:rgba(56,189,248,.14);color:#7dd3fc;border:1px solid rgba(56,189,248,.3)}
    .b-or{background:rgba(16,185,129,.15);color:#6ee7b7;border:1px solid rgba(16,185,129,.32)}
    .b-buy{background:rgba(16,185,129,.16);color:#6ee7b7;border:1px solid rgba(16,185,129,.38)}
    .b-sell{background:rgba(244,63,94,.16);color:#fda4af;border:1px solid rgba(244,63,94,.38)}
    .b-wait{background:#182238;color:var(--muted);border:1px solid var(--line)}
    .tmr{font-weight:800;font-size:13px}
    .tmr.hot{color:#fde047}
    .hide-sm{display:none}
    @media(min-width:640px){.hide-sm{display:table-cell}}

    /* Signal feed */
    .sig-grid{display:grid;grid-template-columns:1fr;gap:12px}
    @media(min-width:860px){.sig-grid{grid-template-columns:340px 1fr}}
    .card-hd{display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px}
    .card-hd h3{margin:0;font-size:13.5px;font-weight:800}
    .item{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:10px 12px;border-radius:12px;background:var(--card2);border:1px solid var(--line);margin-bottom:8px}
    .item:last-child{margin-bottom:0}
    .item-meta{font-size:11px;color:var(--muted);margin-top:2px}
    .empty{padding:24px 12px;text-align:center;color:var(--muted);font-size:13px}

    /* Settings */
    .set-grid{display:grid;grid-template-columns:1fr;gap:12px}
    @media(min-width:820px){.set-grid{grid-template-columns:1fr 1fr}}
    .field{margin-bottom:11px}
    .field label{display:block;font-size:11.5px;font-weight:700;color:var(--muted);margin-bottom:5px}
    input[type="text"],input[type="password"],input[type="url"]{width:100%;padding:11px 12px;border-radius:11px;border:1px solid var(--line);background:#090f1d;color:var(--text);font-size:13px;outline:none}
    input:focus{border-color:var(--blue)}
    input[type="range"]{width:100%;accent-color:var(--blue)}
    .row-sw{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 12px;border-radius:12px;background:var(--card2);border:1px solid var(--line);margin-bottom:8px}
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
    .pair-chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
    .chip{padding:5px 10px;border-radius:999px;border:1px solid var(--line);background:#0b1222;color:var(--muted);font-size:11.5px;font-weight:700;cursor:pointer}
    .chip.on{background:rgba(16,185,129,.14);border-color:rgba(16,185,129,.42);color:#6ee7b7}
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
      <div class="top-actions">
        <button class="icon-btn" onclick="openTab('settings')">⚙️ ຕັ້ງຄ່າ</button>
      </div>
    </div>

    <div class="kpis">
      <div class="kpi">
        <div class="kpi-label">Win Rate</div>
        <div class="kpi-val" id="kWr">0%</div>
        <div class="kpi-sub" id="kWl">0W / 0L</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Streak</div>
        <div class="kpi-val" id="kStreak">0</div>
        <div class="kpi-sub" id="kActive">Active: 0</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">XR Token</div>
        <div class="kpi-val" id="kTok">--</div>
        <div class="bar"><i id="kTokBar" style="width:0%"></i></div>
      </div>
      <div class="kpi clickable" onclick="toggleAutoQuick()">
        <div class="kpi-label">Auto Signal 24/7</div>
        <div class="kpi-val" id="kAuto">ON</div>
        <div class="kpi-sub" id="kAutoSub">ກົດເພື່ອສະຫຼັບ</div>
      </div>
    </div>

    <div class="tabs">
      <button class="tab active" data-tab="market" onclick="openTab('market')">📊 ຕະຫຼາດ</button>
      <button class="tab" data-tab="signals" onclick="openTab('signals')">🎯 ສັນຍານ</button>
      <button class="tab" data-tab="settings" onclick="openTab('settings')">⚙️ ຕັ້ງຄ່າ</button>
    </div>

    <!-- Market Tab -->
    <div id="pane-market" class="pane active">
      <div class="panel">
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Pair</th>
                <th class="r">Price</th>
                <th class="c">Phase</th>
                <th class="r">Timer</th>
                <th class="c">Signal</th>
                <th class="r hide-sm">Candles</th>
              </tr>
            </thead>
            <tbody id="marketBody"></tbody>
          </table>
        </div>
      </div>
    </div>

    <!-- Signals Tab -->
    <div id="pane-signals" class="pane">
      <div class="sig-grid">
        <div class="panel">
          <div class="card-hd"><h3>⏳ ກຳລັງລໍຜົນ</h3><span id="actBadge" class="pill">0</span></div>
          <div id="activeList"><div class="empty">ຍັງບໍ່ມີສັນຍານທີ່ກຳລັງລໍຜົນ</div></div>
        </div>
        <div class="panel">
          <div class="card-hd">
            <h3>🧾 ປະຫວັດລ່າສຸດ</h3>
            <button class="icon-btn" onclick="clearHistory()">🗑️ ລ້າງ</button>
          </div>
          <div id="historyList"><div class="empty">ຍັງບໍ່ມີປະຫວັດສັນຍານ</div></div>
        </div>
      </div>
    </div>

    <!-- Settings Tab -->
    <div id="pane-settings" class="pane">
      <div class="set-grid">
        <div class="panel">
          <div class="card-hd"><h3>🤖 ລະບົບອໍໂຕ້ & Discord</h3></div>
          <div class="row-sw">
            <div><div class="sw-t">Auto Signal 24/7</div><div class="sw-d">ວິເຄາະ + ສົ່ງສັນຍານເຂົ້າ Discord ອັດຕະໂນມັດ</div></div>
            <label class="switch"><input id="swAuto" type="checkbox"><span class="slider"></span></label>
          </div>
          <div class="row-sw">
            <div><div class="sw-t">ແຈ້ງເຕືອນ Token</div><div class="sw-d">ແຈ້ງ Discord ເມື່ອ Token ເຫຼືອ &lt; 15 ນາທີ ຫຼື ຫຼຸດ</div></div>
            <label class="switch"><input id="swTokAlert" type="checkbox"><span class="slider"></span></label>
          </div>
          <div class="field" style="margin-top:10px">
            <label>ຄວາມໝັ້ນໃຈຂັ້ນຕ່ຳ: <span id="lblConf">66%</span></label>
            <input id="rngConf" type="range" min="55" max="90" value="66" oninput="document.getElementById('lblConf').textContent=this.value+'%'">
          </div>
          <div class="field">
            <label>ລັອກສັນຍານຕອນ ANALYZE ເຫຼືອ: <span id="lblLock">10s</span></label>
            <input id="rngLock" type="range" min="5" max="15" value="10" oninput="document.getElementById('lblLock').textContent=this.value+'s'">
          </div>
          <div class="field">
            <label>Discord Webhook URL</label>
            <input id="inpWebhook" type="url" placeholder="https://discord.com/api/webhooks/...">
          </div>
          <div class="field">
            <label>ຄູ່ເງິນທີ່ເປີດ Auto Signal</label>
            <div id="pairChips" class="pair-chips"></div>
          </div>
          <button class="btn btn-primary" onclick="saveSettings()">💾 ບັນທຶກການຕັ້ງຄ່າ</button>
          <div class="btn-row">
            <button class="btn btn-sec" onclick="testDiscord()">🔔 ທົດສອບ Discord</button>
            <button class="btn btn-sec" onclick="doAction('reload')">🔄 ໂຫຼດແທ່ງທຽນ</button>
          </div>
          <div id="setMsg" class="msg"></div>
        </div>

        <div class="panel">
          <div class="card-hd"><h3>🔑 XR Token & Admin Secret</h3></div>
          <div class="field">
            <label>Admin Secret (ບັນທຶກໄວ້ໃນເຄື່ອງນີ້)</label>
            <input id="inpSecret" type="password" placeholder="ໃສ່ Admin Secret...">
          </div>
          <div class="field">
            <label>ວາງ XR Bearer Token ໃໝ່ (ຖ້າຢາກອັບເດດເອງ)</label>
            <input id="inpToken" type="text" placeholder="Bearer eyJ...">
          </div>
          <button class="btn btn-primary" onclick="updateToken()">🚀 ອັບເດດ Token</button>
          <div class="btn-row">
            <button class="btn btn-sec" onclick="doAction('reconnect')">🔌 Reconnect WS</button>
            <button class="btn btn-sec" onclick="openTab('market')">📊 ກັບໄປຕະຫຼາດ</button>
          </div>
          <div id="tokMsg" class="msg"></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    const ORDER = ['BTCUSDT','ETHUSDT','BNBUSDT','SOLUSDT','SUIUSDT','XRPUSDT','DOGEUSDT','TRXUSDT','XAUUSD','XAGUSD'];
    const SYM = {BTCUSDT:'BTC',ETHUSDT:'ETH',BNBUSDT:'BNB',SOLUSDT:'SOL',SUIUSDT:'SUI',XRPUSDT:'XRP',DOGEUSDT:'DOGE',TRXUSDT:'TRX',XAUUSD:'GOLD',XAGUSD:'SILVER'};
    let latest = null, lastPrices = {}, sseOk = false, settingsLoaded = false;

    const secretInput = document.getElementById('inpSecret');
    secretInput.value = localStorage.getItem('nova_admin_secret') || '';
    secretInput.addEventListener('change', () => localStorage.setItem('nova_admin_secret', secretInput.value.trim()));

    function getSecret() {
      const s = secretInput.value.trim();
      if (s) localStorage.setItem('nova_admin_secret', s);
      return s;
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

    function buildPairChips(enabledMap) {
      const box = document.getElementById('pairChips');
      box.innerHTML = ORDER.map(k => {
        const on = enabledMap && enabledMap[k] !== false;
        return '<button type="button" class="chip ' + (on ? 'on' : '') + '" data-k="' + k + '">' + SYM[k] + '</button>';
      }).join('');
      box.querySelectorAll('.chip').forEach(ch => ch.onclick = () => ch.classList.toggle('on'));
    }

    function renderAll() {
      if (!latest) return;
      const dot = document.getElementById('statusDot');
      const wsPill = document.getElementById('wsPill');
      const on = latest.wsState === 'online';
      dot.className = 'dot ' + (on ? 'on' : (latest.wsState === 'token_invalid' ? 'err' : ''));
      wsPill.textContent = 'WS: ' + latest.wsState;
      wsPill.className = 'pill ' + (on ? 'ok' : (latest.wsState === 'token_invalid' ? 'bad' : 'warn'));

      const st = latest.stats || { wins: 0, losses: 0, winRate: 0, streak: 0, activeCount: 0 };
      document.getElementById('kWr').textContent = (st.winRate || 0) + '%';
      document.getElementById('kWl').textContent = st.wins + 'W / ' + st.losses + 'L';
      document.getElementById('kStreak').textContent = st.streak > 0 ? ('W' + st.streak) : (st.streak < 0 ? ('L' + Math.abs(st.streak)) : '0');
      document.getElementById('kStreak').style.color = st.streak > 0 ? '#34d399' : (st.streak < 0 ? '#fb7185' : 'var(--text)');
      document.getElementById('kActive').textContent = 'ລໍຜົນ: ' + (st.activeCount || 0);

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

      const cfg = latest.settings || {};
      document.getElementById('kAuto').textContent = cfg.autoSignalEnabled ? 'ON' : 'OFF';
      document.getElementById('kAuto').style.color = cfg.autoSignalEnabled ? '#34d399' : '#8b9bb8';
      document.getElementById('kAutoSub').textContent = cfg.hasDiscordWebhook ? 'Discord ພ້ອມ' : 'ຍັງບໍ່ໃສ່ Webhook';

      if (!settingsLoaded && latest.settings) {
        settingsLoaded = true;
        document.getElementById('swAuto').checked = Boolean(cfg.autoSignalEnabled);
        document.getElementById('swTokAlert').checked = Boolean(cfg.tokenAlertsEnabled);
        document.getElementById('rngConf').value = cfg.minConfidence || 66;
        document.getElementById('lblConf').textContent = (cfg.minConfidence || 66) + '%';
        document.getElementById('rngLock').value = cfg.lockSec || 10;
        document.getElementById('lblLock').textContent = (cfg.lockSec || 10) + 's';
        buildPairChips(cfg.enabledPairs || {});
      }

      // Market rows
      const tbody = document.getElementById('marketBody');
      tbody.innerHTML = ORDER.map(k => {
        const p = latest.pairs && latest.pairs[k];
        if (!p) return '';
        const pr = Number(p.price) || 0;
        const prev = lastPrices[k];
        const cls = (prev !== undefined && pr !== prev) ? (pr > prev ? 'up' : 'dn') : '';
        lastPrices[k] = pr;
        const ph = p.phase === 'ANALYZE'
          ? '<span class="badge b-an">ANALYZE</span>'
          : (p.phase === 'ORDER' ? '<span class="badge b-or">ORDER</span>' : '<span class="badge b-wait">--</span>');
        const sig = p.signal || { side: 'WAIT', confidence: 0 };
        const sigHtml = sig.side === 'BUY'
          ? '<span class="badge b-buy">BUY ' + sig.confidence + '%</span>'
          : (sig.side === 'SELL' ? '<span class="badge b-sell">SELL ' + sig.confidence + '%</span>' : '<span class="badge b-wait">WAIT</span>');
        const rem = p.remainingSec !== null ? (p.remainingSec + 's') : '--';
        const hot = p.phase === 'ANALYZE' && p.remainingSec !== null && p.remainingSec <= 10 ? 'hot' : '';
        return '<tr>'
          + '<td class="sym">' + p.symbol + '<span class="sym-sub">' + (p.candleCount || 0) + ' ແທ່ງ</span></td>'
          + '<td class="r price ' + cls + '">' + (pr > 0 ? pr.toFixed(p.decimals) : '--') + '</td>'
          + '<td class="c">' + ph + '</td>'
          + '<td class="r tmr ' + hot + '">' + rem + '</td>'
          + '<td class="c">' + sigHtml + '</td>'
          + '<td class="r hide-sm" style="color:var(--muted)">' + (p.candleCount || 0) + '</td>'
          + '</tr>';
      }).join('');

      // Active trades
      const acts = latest.activeSignals || [];
      document.getElementById('actBadge').textContent = acts.length;
      document.getElementById('activeList').innerHTML = acts.length === 0
        ? '<div class="empty">ຍັງບໍ່ມີສັນຍານທີ່ກຳລັງລໍຜົນ</div>'
        : acts.map(a => '<div class="item"><div><strong>' + a.symbol + '</strong> <span class="badge ' + (a.side === 'BUY' ? 'b-buy' : 'b-sell') + '">' + a.side + ' ' + a.confidence + '%</span><div class="item-meta">Entry ' + Number(a.entryPrice).toFixed(a.decimals) + ' · ' + (a.reason || '') + '</div></div><span class="pill warn">ORDER</span></div>').join('');

      // History
      const hist = latest.recentSignals || [];
      document.getElementById('historyList').innerHTML = hist.length === 0
        ? '<div class="empty">ຍັງບໍ່ມີປະຫວັດສັນຍານ</div>'
        : hist.map(h => {
          const b = h.result === 'WIN' ? 'b-or' : (h.result === 'LOSS' ? 'b-sell' : 'b-wait');
          return '<div class="item"><div><strong>' + h.symbol + '</strong> <span class="badge ' + (h.side === 'BUY' ? 'b-buy' : 'b-sell') + '">' + h.side + '</span><div class="item-meta">' + Number(h.entryPrice).toFixed(h.decimals) + ' → ' + Number(h.exitPrice).toFixed(h.decimals) + '</div></div><span class="badge ' + b + '">' + h.result + '</span></div>';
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

    async function saveSettings() {
      const enabledPairs = {};
      document.querySelectorAll('#pairChips .chip').forEach(ch => enabledPairs[ch.dataset.k] = ch.classList.contains('on'));
      const payload = {
        autoSignalEnabled: document.getElementById('swAuto').checked,
        tokenAlertsEnabled: document.getElementById('swTokAlert').checked,
        minConfidence: Number(document.getElementById('rngConf').value),
        lockSec: Number(document.getElementById('rngLock').value),
        enabledPairs
      };
      const wh = document.getElementById('inpWebhook').value.trim();
      if (wh) payload.discordWebhook = wh;
      const r = await apiPost('/api/settings', payload);
      setMsg('setMsg', r.ok ? '✅ ບັນທຶກແລ້ວ' : ('❌ ' + (r.data.error || 'Error ' + r.status)), r.ok);
    }

    async function toggleAutoQuick() {
      if (!latest || !latest.settings) return;
      const r = await apiPost('/api/settings', { autoSignalEnabled: !latest.settings.autoSignalEnabled });
      if (!r.ok) openTab('settings');
    }

    async function testDiscord() {
      const wh = document.getElementById('inpWebhook').value.trim();
      const r = await apiPost('/api/discord/test', wh ? { discordWebhook: wh } : {});
      setMsg('setMsg', r.ok ? '✅ ສົ່ງທົດສອບເຂົ້າ Discord ແລ້ວ' : ('❌ ' + (r.data.error || 'Error ' + r.status)), r.ok);
    }

    async function updateToken() {
      const token = document.getElementById('inpToken').value.trim();
      const r = await apiPost('/api/token', { token });
      setMsg('tokMsg', r.ok ? '✅ ອັບເດດ Token ສຳເລັດ' : ('❌ ' + (r.data.error || 'Error ' + r.status)), r.ok);
      if (r.ok) document.getElementById('inpToken').value = '';
    }

    async function doAction(act) {
      const r = await apiPost('/api/actions/' + act, {});
      setMsg(act === 'reconnect' ? 'tokMsg' : 'setMsg', r.ok ? '✅ ດຳເນີນການແລ້ວ' : ('❌ ' + (r.data.error || 'Error')), r.ok);
    }

    async function clearHistory() {
      await apiPost('/api/signals/clear', {});
    }

    function connectSse() {
      const ssePill = document.getElementById('ssePill');
      const es = new EventSource('/api/stream');
      es.onopen = () => { sseOk = true; ssePill.textContent = '⚡ SSE'; ssePill.className = 'pill ok'; };
      es.addEventListener('state', e => {
        try { latest = JSON.parse(e.data); renderAll(); } catch (_) {}
      });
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
        const res = await fetch('/api/state?_t=' + Date.now());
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
  if (xrAuthToken && wsState === 'online' && lastWsMessageAt > 0 && Date.now() - lastWsMessageAt > 45000) {
    console.warn('XR WS silent >45s, reconnecting...');
    connectXrWebSocket();
  }
}, 15000);

setInterval(() => {
  checkAutoSignalsAndAlerts();
}, 1000);

setInterval(() => {
  if (sseClients.size > 0 && xrAuthToken && wsState === 'online') {
    broadcastSseEvent('state', buildStateSnapshot());
  }
}, 500);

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
