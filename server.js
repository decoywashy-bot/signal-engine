const express = require('express');
const http = require('http');
const crypto = require('crypto');
const WebSocket = require('ws');
const axios = require('axios');

// ---------- Config (server-side only, never from the request body) ----------
const PORT = process.env.PORT || 3000;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;
const WS_TOKEN = process.env.WS_TOKEN;
const ATR_THRESHOLD_PIPES = Number(process.env.ATR_THRESHOLD_PIPES);
const MIN_RR = Number(process.env.MIN_RR || 2);
const ELEVENLABS_API_KEY = process.env.ELEVENLABS_API_KEY;
const ELEVENLABS_VOICE_ID = process.env.ELEVENLABS_VOICE_ID;
const TTS_TIMEOUT_MS = 8000;
const TTS_MAX_CHARS = 600;
const DEDUPE_TTL_MS = 10 * 60 * 1000;
const SESSIONS = new Set(['LONDON_OPEN', 'NY_OPEN']);

for (const [name, val] of Object.entries({ WEBHOOK_SECRET, WS_TOKEN })) {
    if (!val) {
        console.error(`Missing required env var: ${name}`);
        process.exit(1);
    }
}
if (!Number.isFinite(ATR_THRESHOLD_PIPES)) {
    console.error('Missing or invalid env var: ATR_THRESHOLD_PIPES');
    process.exit(1);
}

const app = express();
const server = http.createServer(app);

app.use(express.json({ limit: '10kb' }));

// ---------- Helpers ----------
class ValidationError extends Error {}

function safeEqual(a, b) {
    const bufA = Buffer.from(String(a || ''));
    const bufB = Buffer.from(String(b || ''));
    return bufA.length === bufB.length && crypto.timingSafeEqual(bufA, bufB);
}

const isNum = (v) => typeof v === 'number' && Number.isFinite(v);

// ---------- WebSocket (authenticated, with heartbeat) ----------
const wss = new WebSocket.Server({
    server,
    verifyClient: (info, done) => {
        try {
            const url = new URL(info.req.url, 'http://localhost');
            done(safeEqual(url.searchParams.get('token'), WS_TOKEN), 401, 'Unauthorized');
        } catch {
            done(false, 400, 'Bad request');
        }
    }
});

const clients = new Set();

wss.on('connection', (ws) => {
    ws.isAlive = true;
    clients.add(ws);
    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('error', (err) => console.warn('WS error:', err.message));
    ws.on('close', () => clients.delete(ws));
});

const heartbeat = setInterval(() => {
    clients.forEach((ws) => {
        if (!ws.isAlive) {
            clients.delete(ws);
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, 30000);
wss.on('close', () => clearInterval(heartbeat));

function broadcast(data) {
    const payload = JSON.stringify(data);
    clients.forEach((client) => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(payload);
        }
    });
}

// ---------- ElevenLabs TTS ----------
async function generateAudio(text) {
    if (!ELEVENLABS_API_KEY || !ELEVENLABS_VOICE_ID) return null;

    try {
        const response = await axios({
            method: 'post',
            url: `https://api.elevenlabs.io/v1/text-to-speech/${ELEVENLABS_VOICE_ID}`,
            headers: {
                'Accept': 'audio/mpeg',
                'xi-api-key': ELEVENLABS_API_KEY,
                'Content-Type': 'application/json'
            },
            data: {
                text: text.slice(0, TTS_MAX_CHARS),
                model_id: 'eleven_multilingual_v2',
                voice_settings: { stability: 0.5, similarity_boost: 0.75 }
            },
            responseType: 'arraybuffer',
            timeout: TTS_TIMEOUT_MS
        });
        return Buffer.from(response.data).toString('base64');
    } catch (error) {
        console.error('TTS Generation Error:', error.message);
        return null;
    }
}

// ---------- Validation ----------
function validateTradeParams(b) {
    if (!SESSIONS.has(b.session)) {
        throw new ValidationError('Outside designated session killzones');
    }

    if (!isNum(b.atr)) throw new ValidationError('Missing or invalid atr');
    if (b.atr > ATR_THRESHOLD_PIPES) {
        throw new ValidationError('ATR exhausted; avoid late entry');
    }

    if (typeof b.pair !== 'string' || !b.pair) throw new ValidationError('Missing pair');
    const direction = String(b.direction || '').toUpperCase();
    if (direction !== 'BUY' && direction !== 'SELL') {
        throw new ValidationError('Direction must be BUY or SELL');
    }

    const entry = Number(b.entryZone);
    const sl = Number(b.stopLoss);
    const tp = Number(b.takeProfit);
    if (![entry, sl, tp].every(Number.isFinite)) {
        throw new ValidationError('Invalid price levels');
    }

    // Levels must be on the correct side of entry for the direction
    const sidesOk = direction === 'BUY'
        ? sl < entry && tp > entry
        : sl > entry && tp < entry;
    if (!sidesOk) throw new ValidationError('Stop loss / take profit on wrong side of entry');

    // Compute R:R server-side instead of trusting the sender
    const rr = Math.abs(tp - entry) / Math.abs(entry - sl);
    if (rr < MIN_RR) {
        throw new ValidationError(`Risk-reward ${rr.toFixed(2)} below minimum 1:${MIN_RR}`);
    }

    return { direction, entry, sl, tp, rr };
}

// ---------- Deduplication (webhook retries) ----------
const seen = new Map();

function isDuplicate(key) {
    const now = Date.now();
    for (const [k, t] of seen) if (now - t > DEDUPE_TTL_MS) seen.delete(k);
    if (seen.has(key)) return true;
    seen.set(key, now);
    return false;
}

// ---------- Webhook ----------
app.post('/webhook/signal', async (req, res) => {
    // Auth: shared secret in header
    if (!safeEqual(req.get('x-webhook-secret'), WEBHOOK_SECRET)) {
        return res.sendStatus(401);
    }

    try {
        const s = req.body || {};
        const { direction, entry, sl, tp, rr } = validateTradeParams(s);

        const dedupeKey = s.id || `${s.pair}|${direction}|${entry}|${sl}|${tp}`;
        if (isDuplicate(dedupeKey)) {
            return res.status(200).send({ status: 'DUPLICATE_IGNORED' });
        }

        // Rationale only states what the payload actually provides
        const parts = [`${direction} setup on ${s.pair}.`];
        if (s.h4Bias) parts.push(`Higher timeframe bias is ${s.h4Bias}.`);
        if (s.liquidityLevel) parts.push(`Liquidity level noted at ${s.liquidityLevel}.`);
        parts.push(`Entry ${entry}, stop loss ${sl}, take profit ${tp}, risk-reward ${rr.toFixed(2)}.`);
        const rationale = parts.join(' ');

        const timestamp = new Date().toISOString();

        // 1. Send the signal immediately, no waiting on TTS
        broadcast({
            type: 'signal',
            timestamp,
            signal: {
                pair: s.pair,
                direction,
                entryZone: entry,
                stopLoss: sl,
                takeProfit: tp,
                riskReward: Number(rr.toFixed(2)),
                rationale,
                audio: null
            }
        });

        res.status(200).send({ status: 'SIGNAL_BROADCASTED', rationale });

        // 2. Push audio as a follow-up when ready
        const audio = await generateAudio(rationale);
        if (audio) broadcast({ type: 'audio', timestamp, audio });

    } catch (error) {
        if (error instanceof ValidationError) {
            console.warn('Signal Filtered:', error.message);
            return res.status(400).send({ status: 'SIGNAL_REJECTED', reason: error.message });
        }
        console.error('Unexpected error:', error);
        if (!res.headersSent) {
            res.status(500).send({ status: 'INTERNAL_ERROR' });
        }
    }
});

server.listen(PORT, () => {
    console.log(`Signal Engine running on port ${PORT}`);
});