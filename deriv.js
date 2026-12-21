const WebSocket = require('ws');

const ENDPOINT = process.env.DERIV_ENDPOINT || 'wss://api.derivws.com/trading/v1/options/ws/public';
const WANTED = process.env.DERIV_SYMBOL || 'XAUUSD';

// The symbol actually used. It starts as WANTED and is replaced by the real
// Deriv name once the symbol list has been checked.
let SYMBOL = WANTED;

// Connects to Deriv, finds the real name of the wanted symbol, loads recent
// one-minute history, then streams live one-minute candles.
// Calls onCandle(m1) for every CLOSED one-minute candle.
// Reconnects automatically if the connection drops.
function startFeed({ onHistory, onCandle, onStatus, onH4History }) {
    let ws;
    let pingTimer = null;
    let closedByUs = false;
    let forming = null; // the one-minute candle still being built

    function requestHistory() {
        console.log('Requesting candles for symbol:', SYMBOL);
        ws.send(JSON.stringify({
            ticks_history: SYMBOL,
            adjust_start_time: 1,
            count: 5000,
            end: 'latest',
            granularity: 60,
            style: 'candles',
            subscribe: 1
        }));
            ws.send(JSON.stringify({
        ticks_history: SYMBOL,
        adjust_start_time: 1,
        count: 60,
        end: 'latest',
        granularity: 14400,
        style: 'candles',
        req_id: 4444
    }));
    }

    // Looks through Deriv's list for something that matches the wanted name
    function pickSymbol(list) {
        const clean = (s) => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
        const wanted = clean(WANTED);
        const goldWords = ['XAUUSD', 'GOLD'];
        const matches = list.filter((s) => {
            const hay = [s.underlying_symbol, s.underlying_symbol_name, s.symbol, s.display_name].map(clean);
            return hay.some((h) => h === wanted || h.includes(wanted)) ||
                   (wanted === 'XAUUSD' && hay.some((h) => goldWords.some((g) => h.includes(g))));
        });
        console.log('Symbols matching ' + WANTED + ':',
            matches.map((s) => `${s.underlying_symbol || s.symbol} (${s.underlying_symbol_name || s.display_name})`).join(', ') || 'none found');
        return matches.length ? (matches[0].underlying_symbol || matches[0].symbol) : null;
    }

    function connect() {
        forming = null;
        ws = new WebSocket(ENDPOINT);

        ws.on('open', () => {
            onStatus && onStatus('connected');
            // Step 1: ask Deriv which symbols exist
            ws.send(JSON.stringify({ active_symbols: 'brief' }));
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
                // Real H4 candles for bias
    if (msg.req_id === 4444 && Array.isArray(msg.candles)) {
        const h4list = msg.candles.map((c) => ({
            t: c.epoch, o: +c.open, h: +c.high, l: +c.low, c: +c.close
        }));
        console.log('Deriv sent ' + h4list.length + ' H4 candles');
        if (typeof onH4History === 'function') onH4History(h4list);
        return;
    }

            // Step 2: the symbol list arrived, pick the right name, then ask for candles
            if (msg.msg_type === 'active_symbols') {
                const list = Array.isArray(msg.active_symbols) ? msg.active_symbols : [];
                console.log('Deriv returned', list.length, 'symbols');
                const found = pickSymbol(list);
                if (found) SYMBOL = found;
                else console.warn('No match found, trying the name as given:', SYMBOL);
                requestHistory();
                return;
            }

            // Step 3: history
            if (msg.msg_type === 'candles' && Array.isArray(msg.candles)) {
                const hist = msg.candles.map((c) => ({
                    t: c.epoch, o: +c.open, h: +c.high, l: +c.low, c: +c.close
                }));
                // The last history candle may still be forming, so keep it out
                forming = hist.pop() || null;
                onHistory && onHistory(hist);
                return;
            }

            // Step 4: live updates arrive as 'ohlc' messages for the forming candle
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

// server.js reads SYMBOL for labels, so export a getter that stays current
module.exports = {
    startFeed,
    get SYMBOL() { return SYMBOL; }
};
