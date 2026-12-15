const WebSocket = require('ws');

const ENDPOINT = process.env.DERIV_ENDPOINT || 'wss://api.derivws.com/trading/v1/options/ws/public';
const SYMBOL = process.env.DERIV_SYMBOL || 'XAUUSD';

// Connects to Deriv, loads recent one-minute history, then streams live
// one-minute candles. Calls onCandle(m1) for every CLOSED one-minute candle.
// Reconnects automatically if the connection drops.
function startFeed({ onHistory, onCandle, onStatus }) {
    let ws;
    let pingTimer = null;
    let closedByUs = false;
    let forming = null; // the one-minute candle still being built

    function connect() {
        forming = null;
        ws = new WebSocket(ENDPOINT);

        ws.on('open', () => {
            onStatus && onStatus('connected');
            ws.send(JSON.stringify({
                ticks_history: SYMBOL,
                adjust_start_time: 1,
                count: 1000,
                end: 'latest',
                granularity: 60,
                style: 'candles',
                subscribe: 1
            }));
            pingTimer = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ ping: 1 }));
            }, 30000);
        });

        ws.on('message', (raw) => {
            let msg;
            try { msg = JSON.parse(raw); } catch { return; }

            if (msg.error) {
                console.error('Deriv error:', msg.error.code, msg.error.message);
                onStatus && onStatus('error: ' + msg.error.message);
                return;
            }

            // First reply: history
            if (msg.msg_type === 'candles' && Array.isArray(msg.candles)) {
                const hist = msg.candles.map((c) => ({
                    t: c.epoch, o: +c.open, h: +c.high, l: +c.low, c: +c.close
                }));
                // The last history candle may still be forming, so keep it out
                forming = hist.pop() || null;
                onHistory && onHistory(hist);
                return;
            }

            // Live updates arrive as 'ohlc' messages for the forming candle
            if (msg.msg_type === 'ohlc' && msg.ohlc) {
                const o = msg.ohlc;
                const openTime = Number(o.open_time);
                if (forming && openTime !== forming.t) {
                    // A new minute started, so the previous one is closed
                    onCandle && onCandle(forming);
                }
                forming = { t: openTime, o: +o.open, h: +o.high, l: +o.low, c: +o.close };
            }
        });

        ws.on('close', () => {
            clearInterval(pingTimer);
            onStatus && onStatus('disconnected');
            if (!closedByUs) setTimeout(connect, 5000);
        });

        ws.on('error', (err) => console.warn('Deriv socket error:', err.message));
    }

    connect();

    return { stop() { closedByUs = true; ws && ws.close(); } };
}

module.exports = { startFeed, SYMBOL };