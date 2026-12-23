// Strategy: H4 bias -> liquidity sweep -> structure shift -> entry trigger.
// All inputs are arrays of closed candles { t, o, h, l, c }, oldest first.

const CFG = {
    swingH4: 3,            // bars each side for H4 swing points
    swingLtf: 3,           // bars each side for M5 minor swings
    sweepLookback: 10,     // M5 bars checked for a prior high or low
    setupExpiryBars: 40,   // M5 bars before a setup is dropped
    stopBuffer: Number(process.env.STOP_BUFFER || 0.3),
    targetRR: Number(process.env.TARGET_RR || 3),
    minRR: Number(process.env.MIN_RR || 2),
    atrLen: 14,
    atrMax: Number(process.env.ATR_THRESHOLD_PIPES || 0)
};

// Killzones in UTC, edit to match your own rules
const KILLZONES = {
    LONDON_OPEN: [7 * 60, 10 * 60],
    NY_OPEN: [12 * 60 + 30, 15 * 60]
};

function sessionOf(epochSeconds) {
    const d = new Date(epochSeconds * 1000);
    const mins = d.getUTCHours() * 60 + d.getUTCMinutes();
    for (const [name, [a, b]] of Object.entries(KILLZONES)) {
        if (mins >= a && mins <= b) return name;
    }
    return null;
}

function atr(candles, len) {
    if (candles.length < len + 1) return null;
    let sum = 0;
    for (let i = candles.length - len; i < candles.length; i++) {
        const c = candles[i], p = candles[i - 1];
        sum += Math.max(c.h - c.l, Math.abs(c.h - p.c), Math.abs(c.l - p.c));
    }
    return sum / len;
}

function lastPivotHigh(candles, n) {
    for (let i = candles.length - n - 1; i >= n; i--) {
        let top = true;
        for (let k = i - n; k <= i + n; k++) if (candles[k].h > candles[i].h) { top = false; break; }
        if (top) return candles[i].h;
    }
    return null;
}

function lastPivotLow(candles, n) {
    for (let i = candles.length - n - 1; i >= n; i--) {
        let bottom = true;
        for (let k = i - n; k <= i + n; k++) if (candles[k].l < candles[i].l) { bottom = false; break; }
        if (bottom) return candles[i].l;
    }
    return null;
}

const bullEngulf = (a, b) => a.c < a.o && b.c > b.o && b.c >= a.o && b.o <= a.c;
const bearEngulf = (a, b) => a.c > a.o && b.c < b.o && b.c <= a.o && b.o >= a.c;

// H4 bias from the midpoint of the last H4 swing range. 1 = up, -1 = down, 0 = unknown
function h4Bias(h4, price) {
    const hi = lastPivotHigh(h4, CFG.swingH4);
    const lo = lastPivotLow(h4, CFG.swingH4);
    if (hi === null || lo === null || hi <= lo) return { bias: 0 };
    const mid = (hi + lo) / 2;
    return { bias: price > mid ? 1 : -1, hi, lo };
}

// One state machine per symbol. Call onM5Close(m5Candles, h4Candles) each time an M5 candle closes.
function createStrategy() {
    let stage = 0;          // 0 idle, 1 sweep seen, 2 shift confirmed
    let dir = 0;            // 1 buy, -1 sell
    let startIndex = 0;     // M5 candle count when the setup began
    let sweepExtreme = null;
    let brokenLevel = null;
    let lastProgress = { percent: 0, steps: [], levels: {} };

    function reset() { stage = 0; dir = 0; sweepExtreme = null; brokenLevel = null; }

    function onM5Close(m5, h4) {
        const n = m5.length;
        if (n < CFG.sweepLookback + 5) return null;
        const bar = m5[n - 1], prev = m5[n - 2];
        const session = sessionOf(bar.t);
        const { bias, hi, lo } = h4Bias(h4, bar.c);
        console.log('M5', new Date(bar.t * 1000).toISOString().slice(11, 16), 'session', session, 'bias', bias, 'stage', stage, 'h4', h4.length);
                       const mins = new Date(bar.t * 1000).getUTCHours() * 60 + new Date(bar.t * 1000).getUTCMinutes();
        const rangeSlice = m5.slice(-30, -6);
        const progLevels = {
            rangeLow: Math.min(...rangeSlice.map((c) => c.l)),
            rangeHigh: Math.max(...rangeSlice.map((c) => c.h))
        };
        if (brokenLevel !== null) progLevels.shiftLevel = brokenLevel;
        const progSteps = [];
        let progPct = 0;
        if (bias) { progPct += 25; progSteps.push('Bias ' + (bias === 1 ? 'BUY' : 'SELL')); }
        if (bias && session) { progPct += 25; progSteps.push('In session window'); }
        if (stage >= 1) { progPct += 25; progSteps.push('Sweep done'); }
        if (stage >= 2) { progPct += 15; progSteps.push('Structure shift'); }
        lastProgress = { percent: progPct, steps: progSteps, levels: progLevels };
        if (!bias) return null;

        if (stage !== 0 && n - startIndex > CFG.setupExpiryBars) reset();

        // Step 1: liquidity sweep against the bias direction of the trade
        if (stage === 0 && session) {
            const window = m5.slice(n - 1 - CFG.sweepLookback, n - 1);
            const priorHigh = Math.max(...window.map((c) => c.h));
            const priorLow = Math.min(...window.map((c) => c.l));
            if (bias === 1 && bar.l < priorLow && bar.c > priorLow) {
                stage = 1; dir = 1; startIndex = n; sweepExtreme = bar.l;
            } else if (bias === -1 && bar.h > priorHigh && bar.c < priorHigh) {
                stage = 1; dir = -1; startIndex = n; sweepExtreme = bar.h;
            }
            return null;
        }

        // Step 2: structure shift, a close beyond the latest minor swing
        if (stage === 1) {
            const minorHigh = lastPivotHigh(m5, CFG.swingLtf);
            const minorLow = lastPivotLow(m5, CFG.swingLtf);
            if (dir === 1 && minorHigh !== null && bar.c > minorHigh) {
                stage = 2; brokenLevel = minorHigh;
            } else if (dir === -1 && minorLow !== null && bar.c < minorLow) {
                stage = 2; brokenLevel = minorLow;
            }
            return null;
        }

        // Step 3: entry trigger, engulfing candle or break and retest
        if (stage === 2 && session && n - 1 > startIndex) {
            const engulf = dir === 1 ? bullEngulf(prev, bar) : bearEngulf(prev, bar);
            const retest = dir === 1
                ? bar.l <= brokenLevel && bar.c > brokenLevel
                : bar.h >= brokenLevel && bar.c < brokenLevel;
            if (!(engulf || retest)) return null;

            // ATR filter, same idea as the Render server
            const a = atr(m5, CFG.atrLen);
            if (CFG.atrMax > 0 && a !== null && a > CFG.atrMax) { reset(); return null; }

            const entry = bar.c;
            const stop = dir === 1 ? sweepExtreme - CFG.stopBuffer : sweepExtreme + CFG.stopBuffer;
            const risk = Math.abs(entry - stop);
            if (risk <= 0) { reset(); return null; }
            const target = dir === 1 ? entry + risk * CFG.targetRR : entry - risk * CFG.targetRR;
            const rr = Math.abs(target - entry) / risk;

            // Server rules: correct side of entry, and minimum reward to risk
            const sidesOk = dir === 1 ? stop < entry && target > entry : stop > entry && target < entry;
            if (!sidesOk || rr < CFG.minRR) { reset(); return null; }

            const signal = {
                direction: dir === 1 ? 'BUY' : 'SELL',
                session,
                entry, stop, target, rr,
                atr: a,
                h4High: hi, h4Low: lo,
                bias: bias === 1 ? 'bullish' : 'bearish',
                trigger: engulf ? 'engulfing candle' : 'break and retest',
                sweepExtreme,
                time: bar.t
            };
            reset();
            return signal;
        }
        return null;
    }

       return { onM5Close, getProgress: () => lastProgress };
}

module.exports = { createStrategy, CFG };
