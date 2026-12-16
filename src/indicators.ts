import { Candle } from './types.js';

export function validateCandle(c: Candle): boolean {
  return (
    Number.isFinite(c.open) && c.open > 0 &&
    Number.isFinite(c.high) && c.high > 0 &&
    Number.isFinite(c.low) && c.low > 0 &&
    Number.isFinite(c.close) && c.close > 0 &&
    Number.isFinite(c.volume) && c.volume >= 0 &&
    c.high >= Math.max(c.open, c.close) &&
    c.low <= Math.min(c.open, c.close) &&
    c.low <= c.high
  );
}

export function calcEma(series: number[], period: number): number[] {
  if (series.length < period || period <= 0) return [];
  const init = series.slice(0, period).reduce((a, b) => a + b, 0) / period;
  const ema: number[] = [init];
  const m = 2.0 / (period + 1);
  for (let i = period; i < series.length; i++) {
    ema.push((series[i] - ema[ema.length - 1]) * m + ema[ema.length - 1]);
  }
  return ema;
}

export function calcEmaFull(values: number[], period: number): number[] {
  if (!values.length) return [];
  const m = 2.0 / (period + 1);
  const out: number[] = [values[0]];
  for (let i = 1; i < values.length; i++) {
    out.push((values[i] - out[out.length - 1]) * m + out[out.length - 1]);
  }
  return out;
}

export function calcAtr(candles: Candle[], period = 14): number {
  if (candles.length < period + 1) return 0;
  const recent = candles.slice(-(period + 1));
  let sum = 0;
  for (let i = 1; i < recent.length; i++) {
    const h = recent[i].high;
    const l = recent[i].low;
    const pc = recent[i - 1].close;
    sum += Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc));
  }
  return sum / period;
}

export function calcAtrSeries(candles: Candle[], period = 14): number[] {
  const n = candles.length;
  const tr = new Array<number>(n).fill(0);
  for (let i = 1; i < n; i++) {
    tr[i] = Math.max(
      candles[i].high - candles[i].low,
      Math.abs(candles[i].high - candles[i - 1].close),
      Math.abs(candles[i].low - candles[i - 1].close),
    );
  }
  const out = new Array<number>(n).fill(0);
  let run = 0;
  for (let i = 1; i < n; i++) {
    run += tr[i];
    if (i > period) run -= tr[i - period];
    if (i >= period) out[i] = run / period;
  }
  return out;
}

export function calcRsi(closes: number[], period = 14): number {
  if (closes.length < period + 1) return 50.0;
  const deltas: number[] = [];
  for (let i = 1; i < closes.length; i++) {
    deltas.push(closes[i] - closes[i - 1]);
  }
  const gains = deltas.map((d) => Math.max(d, 0));
  const losses = deltas.map((d) => Math.abs(Math.min(d, 0)));
  let avgGain = gains.slice(0, period).reduce((a, b) => a + b, 0) / period;
  let avgLoss = losses.slice(0, period).reduce((a, b) => a + b, 0) / period;
  for (let i = period; i < deltas.length; i++) {
    avgGain = (avgGain * (period - 1) + gains[i]) / period;
    avgLoss = (avgLoss * (period - 1) + losses[i]) / period;
  }
  if (avgLoss === 0) return 100.0;
  const rs = avgGain / avgLoss;
  return Math.round((100.0 - 100.0 / (1.0 + rs)) * 100) / 100;
}

export function calcAdx(candles: Candle[], period = 14): number {
  if (candles.length < period * 2) return 20.0;
  const recent = candles.slice(-(period * 3));
  const trList: number[] = [];
  const dmPlus: number[] = [];
  const dmMinus: number[] = [];
  for (let i = 1; i < recent.length; i++) {
    const h = recent[i].high;
    const l = recent[i].low;
    const ph = recent[i - 1].high;
    const pl = recent[i - 1].low;
    const pc = recent[i - 1].close;
    trList.push(Math.max(h - l, Math.abs(h - pc), Math.abs(l - pc)));
    const up = h - ph;
    const down = pl - l;
    dmPlus.push(up > down ? Math.max(up, 0) : 0);
    dmMinus.push(down > up ? Math.max(down, 0) : 0);
  }
  if (trList.length < period) return 20.0;
  let atr = trList.slice(0, period).reduce((a, b) => a + b, 0) / period;
  let dp = dmPlus.slice(0, period).reduce((a, b) => a + b, 0) / period;
  let dm = dmMinus.slice(0, period).reduce((a, b) => a + b, 0) / period;
  const dxList: number[] = [];
  for (let i = period; i < trList.length; i++) {
    atr = (atr * (period - 1) + trList[i]) / period;
    dp = (dp * (period - 1) + dmPlus[i]) / period;
    dm = (dm * (period - 1) + dmMinus[i]) / period;
    if (atr > 0) {
      const diP = (dp / atr) * 100;
      const diM = (dm / atr) * 100;
      const dx = diP + diM > 0 ? (Math.abs(diP - diM) / (diP + diM)) * 100 : 0;
      dxList.push(dx);
    }
  }
  if (!dxList.length) return 20.0;
  const tail = dxList.slice(-period);
  return Math.round((tail.reduce((a, b) => a + b, 0) / tail.length) * 10) / 10;
}

export function extractPivotsAndSR(candles15m: Candle[], price: number) {
  const recent = candles15m.slice(-60);
  const highs: number[] = [];
  const lows: number[] = [];
  for (let i = 2; i < recent.length - 2; i++) {
    const h = recent[i].high;
    const l = recent[i].low;
    if (recent[i - 2].high < h && recent[i - 1].high < h && h > recent[i + 1].high && h > recent[i + 2].high) {
      highs.push(h);
    }
    if (recent[i - 2].low > l && recent[i - 1].low > l && l < recent[i + 1].low && l < recent[i + 2].low) {
      lows.push(l);
    }
  }
  const allLevels = [...highs.slice(-5), ...lows.slice(-5)];
  for (const c of candles15m.slice(-15)) {
    allLevels.push(c.high, c.low);
  }
  allLevels.sort((a, b) => a - b);
  const clusters: number[] = [];
  for (const lvl of allLevels) {
    if (!clusters.length || Math.abs(lvl - clusters[clusters.length - 1]) / Math.max(lvl, 1e-6) > 0.004) {
      clusters.push(lvl);
    }
  }
  return {
    support: clusters.filter((l) => l < price * 0.998),
    resistance: clusters.filter((l) => l > price * 1.002),
  };
}

export function getIstSession(): { name: string; mod: number } {
  // IST is UTC+5:30
  const now = new Date();
  const utcMinutes = now.getUTCHours() * 60 + now.getUTCMinutes();
  const istMinutes = (utcMinutes + 330) % 1440;
  if (istMinutes >= 90 && istMinutes < 390) return { name: 'DEAD_ZONE', mod: -5 };
  if (istMinutes >= 1050 || istMinutes < 90) return { name: 'LONDON_NY_PRIME', mod: 5 };
  return { name: 'ASIA_EUROPE', mod: 0 };
}
