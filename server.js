const express = require('express');
const http = require('http');
const crypto = require('crypto');
const WebSocket = require('ws');
const axios = require('axios');

const { Aggregator, resample } = require('./candles');
const deriv = require('./deriv');
const { startFeed } = deriv;
const { createStrategy } = require('./strategy');

// ---------- Config ----------
const PORT = process.env.PORT || 3000;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;
const WS_TOKEN = process.env.WS_TOKEN;
const ELEVENLABS_API_KEY = process.env.ELEVENLABS_API_KEY;
const ELEVENLABS_VOICE_ID = process.env.ELEVENLABS_VOICE_ID;
const DEDUPE_TTL_MS = 10 * 60 * 1000;
const SIGNAL_COOLDOWN_MS = 15 * 60 * 1000;

for (const [name, val] of Object.entries({ WEBHOOK_SECRET, WS_TOKEN })) {
    if (!val) { console.error(`Missing required env var: ${name}`); process.exit(1); }
}
if (!Number.isFinite(Number(process.env.ATR_THRESHOLD_PIPES))) {
    console.error('Missing or invalid env var: ATR_THRESHOLD_PIPES');
    process.exit(1);
}

const pairLabel = () => process.env.PAIR_LABEL || deriv.SYMBOL;

const app = express();
const server = http.createServer(app);
app.use(express.json({ limit: '10kb' }));

function safeEqual(a, b) {
    const A = Buffer.from(String(a || ''));
    const B = Buffer.from(String(b || ''));
    return A.length === B.length && crypto.timingSafeEqual(A, B);
}

// ---------- Dashboard WebSocket ----------
const wss = new WebSocket.Server({
    server,
    verifyClient: (info, done) => {
        try {
            const url = new URL(info.req.url, 'http://localhost');
            done(safeEqual(url.searchParams.get('token'), WS_TOKEN), 401, 'Unauthorized');
        } catch { done(false, 400, 'Bad request'); }
    }
});

const clients = new Set();
let lastSignalMessage = null;
let feedStatus = 'starting';

function send(ws, obj) {
    try { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
    catch (e) { console.warn('send failed:', e.message); }
}

function broadcast(data) {
    const payload = JSON.stringify(data);
    clients.forEach((c) => {
        try { if (c.readyState === WebSocket.OPEN) c.send(payload); }
        catch (e) { console.warn('broadcast failed:', e.message); }
    });
}

// ---------- Chart support (isolated: errors here never stop signals) ----------
const m1Store = [];

function storeM1(c) {
    try {
        const last = m1Store[m1Store.length - 1];
        if (last && last.t === c.t) m1Store[m1Store.length - 1] = c;
        else m1Store.push(c);
        if (m1Store.length > 1500) m1Store.shift();
    } catch (e) { console.warn('chart store error:', e.message); }
}

function sendCandles(ws, minutes) {
    try {
        const list = resample(m1Store, minutes).slice(-300);
        send(ws, { type: 'candles', minutes, candles: list });
    } catch (e) { console.warn('sendCandles error:', e.message); }
}

wss.on('connection', (ws) => {
    ws.isAlive = true;
    clients.add(ws);
    send(ws, { type: 'status', feed: feedStatus, symbol: deriv.SYMBOL });
    if (lastSignalMessage) send(ws, lastSignalMessage);
    sendCandles(ws, 5);

    ws.on('message', (raw) => {
        try {
            const m = JSON.parse(raw);
            if (m.type === 'getCandles' && [1, 5, 15].includes(Number(m.minutes))) {
                sendCandles(ws, Number(m.minutes));
            }
        } catch { /* ignore bad messages */ }
    });
    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('error', (e) => console.warn('WS error:', e.message));
    ws.on('close', () => clients.delete(ws));
});

setInterval(() => {
    clients.forEach((ws) => {
        if (!ws.isAlive) { clients.delete(ws); return ws.terminate(); }
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

// ---------- Voice (ElevenLabs) ----------
async function generateAudio(text) {
    if (!ELEVENLABS_API_KEY || !ELEVENLABS_VOICE_ID) return null;
    try {
        const r = await axios({
            method: 'post',
            url: `https://api.elevenlabs.io/v1/text-to-speech/${ELEVENLABS_VOICE_ID}`,
            headers: { Accept: 'audio/mpeg', 'xi-api-key': ELEVENLABS_API_KEY, 'Content-Type': 'application/json' },
            data: { text: text.slice(0, 600), model_id: 'eleven_multilingual_v2', voice_settings: { stability: 0.5, similarity_boost: 0.75 } },
            responseType: 'arraybuffer',
            timeout: 8000
        });
        return Buffer.from(r.data).toString('base64');
    } catch (e) {
        console.error('TTS error:', e.message);
        return null;
    }
}

// ---------- Publish a signal ----------
const seen = new Map();
let lastSignalAt = 0;

function isDuplicate(key) {
    const now = Date.now();
    for (const [k, t] of seen) if (now - t > DEDUPE_TTL_MS) seen.delete(k);
    if (seen.has(key)) return true;
    seen.set(key, now);
    return false;
}

async function publishSignal(s) {
    const now = Date.now();
    if (now - lastSignalAt < SIGNAL_COOLDOWN_MS) return;
    const label = pairLabel();
    const key = `${label}|${s.direction}|${s.entry.toFixed(2)}|${s.time}`;
    if (isDuplicate(key)) return;
    lastSignalAt = now;

    const fmt = (n) => Number(n.toFixed(2));
    const rationale =
        `${s.direction} setup on ${label} in the ${s.session.replace('_', ' ').toLowerCase()}. ` +
        `Higher timeframe bias is ${s.bias}. A liquidity sweep was followed by a structure shift, ` +
        `confirmed by an ${s.trigger}. ` +
        `Entry ${fmt(s.entry)}, stop loss ${fmt(s.stop)}, take profit ${fmt(s.target)}, risk-reward ${s.rr.toFixed(2)}.`;

    const timestamp = new Date().toISOString();
    const message = {
        type: 'signal',
        timestamp,
        signal: {
            pair: label,
            direction: s.direction,
            entryZone: fmt(s.entry),
            stopLoss: fmt(s.stop),
            takeProfit: fmt(s.target),
            riskReward: Number(s.rr.toFixed(2)),
            rationale,
            audio: null
        }
    };
    lastSignalMessage = message;
    broadcast(message);
    console.log('Signal:', s.direction, label, fmt(s.entry), 'SL', fmt(s.stop), 'TP', fmt(s.target));

    const audio = await generateAudio(rationale);
    if (audio) broadcast({ type: 'audio', timestamp, audio });
}

// ---------- Live strategy ----------
const m5 = new Aggregator(5);
const h1 = new Aggregator(60);
const h4 = new Aggregator(240);
let h4Store=[];
const strategy = createStrategy();

function feedCandle(m1) {
    h1.add(m1);
    h4.add(m1);
    return m5.add(m1);
}
function onH4History(list) {
  h4Store = list;
  console.log('Loaded ' + list.length + ' real H4 candles');
}

startFeed({
        onH4History: onH4History,
    onStatus: (s) => {
        feedStatus = s;
        console.log('Deriv feed:', s);
        broadcast({ type: 'status', feed: s, symbol: deriv.SYMBOL });
    },
    onHistory: (candles) => {
        candles.forEach((c) => { storeM1(c); feedCandle(c); });
        console.log(`Loaded ${candles.length} history candles. M5: ${m5.candles.length}, H4: ${h4.candles.length}`);
        clients.forEach((ws) => sendCandles(ws, 5));
    },
    onCandle: (m1) => {
        storeM1(m1);
        try { broadcast({ type: 'm1', candle: m1 }); } catch (e) { console.warn('m1 broadcast error:', e.message); }
        const closedM5 = feedCandle(m1);
        if (!closedM5) return;
        const h4Use = h4Store.length >= 7 ? h4Store : h4.candles;
const signal = strategy.onM5Close(m5.candles, h4Use);
                try { broadcast({ type: 'progress', progress: strategy.getProgress() }); } catch (e) { console.warn('progress error:', e.message); }
        if (signal) publishSignal(signal).catch((e) => console.error('publish error:', e));
    }
});

// ---------- Webhook (kept from before) ----------
app.post('/webhook/signal', (req, res) => {
    if (!safeEqual(req.get('x-webhook-secret'), WEBHOOK_SECRET)) return res.sendStatus(401);
    res.status(200).send({ status: 'WEBHOOK_DISABLED', note: 'Signals now come from the built in strategy.' });
});

app.get('/health', (req, res) => {
    res.send({ ok: true, feed: feedStatus, symbol: deriv.SYMBOL, m1Candles: m1Store.length, m5Candles: m5.candles.length, h4Candles: h4.candles.length });
});

// Last line of defence: log unexpected errors instead of crashing
process.on('uncaughtException', (e) => console.error('uncaughtException:', e));
process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e));

server.listen(PORT, () => console.log(`Signal Engine v2 running on port ${PORT}`));
