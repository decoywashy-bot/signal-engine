// Builds higher timeframe candles from one-minute candles.
// A candle: { t: epochSeconds (bucket start), o, h, l, c }

class Aggregator {
    constructor(minutes) {
        this.minutes = minutes;
        this.candles = [];   // closed candles, oldest first
        this.current = null; // candle still forming
    }

    bucket(epoch) {
        const size = this.minutes * 60;
        return epoch - (epoch % size);
    }

    // Feed one closed M1 candle. Returns the newly closed candle on this
    // timeframe, or null if none closed.
    add(m1) {
        const b = this.bucket(m1.t);
        if (!this.current) {
            this.current = { t: b, o: m1.o, h: m1.h, l: m1.l, c: m1.c };
            return null;
        }
        if (b !== this.current.t) {
            const closed = this.current;
            this.candles.push(closed);
            if (this.candles.length > 600) this.candles.shift();
            this.current = { t: b, o: m1.o, h: m1.h, l: m1.l, c: m1.c };
            return closed;
        }
        this.current.h = Math.max(this.current.h, m1.h);
        this.current.l = Math.min(this.current.l, m1.l);
        this.current.c = m1.c;
        return null;
    }
}

// Rebuilds candles of any size from a list of one-minute candles.
function resample(m1List, minutes) {
    const size = minutes * 60;
    const out = [];
    for (const m of m1List) {
        const b = m.t - (m.t % size);
        const last = out[out.length - 1];
        if (last && last.t === b) {
            last.h = Math.max(last.h, m.h);
            last.l = Math.min(last.l, m.l);
            last.c = m.c;
        } else {
            out.push({ t: b, o: m.o, h: m.h, l: m.l, c: m.c });
        }
    }
    return out;
}

module.exports = { Aggregator, resample };
