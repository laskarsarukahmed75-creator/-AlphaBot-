import { Config } from './config.js';
import { Candle, Direction } from './types.js';

export interface SmartSLPlan {
  ok: boolean;
  reason: string;
  sl: number;
  tp1: number;
  tp2: number;
  tp3: number;
  risk: number;
  rr: number;
  sl_pct: number;
  anchor_kind: string;
  anchor_level: number;
}

function skip(reason: string, extra: Partial<SmartSLPlan> = {}): SmartSLPlan {
  return {
    ok: false,
    reason,
    sl: 0,
    tp1: 0,
    tp2: 0,
    tp3: 0,
    risk: 0,
    rr: 0,
    sl_pct: 0,
    anchor_kind: '',
    anchor_level: 0,
    ...extra,
  };
}

function pivots(candles: Candle[], left: number, right: number, lookback: number): { highs: number[]; lows: number[] } {
  const seg = candles.slice(-lookback);
  const n = seg.length;
  const highs: number[] = [];
  const lows: number[] = [];
  for (let i = left; i < n - right; i++) {
    const h = seg[i].high;
    const l = seg[i].low;
    let isHigh = true;
    let isLow = true;
    for (let k = 1; k <= left; k++) {
      if (!(h > seg[i - k].high)) isHigh = false;
      if (!(l < seg[i - k].low)) isLow = false;
    }
    for (let k = 1; k <= right; k++) {
      if (!(h >= seg[i + k].high)) isHigh = false;
      if (!(l <= seg[i + k].low)) isLow = false;
    }
    if (isHigh) highs.push(h);
    if (isLow) lows.push(l);
  }
  return { highs, lows };
}

function volumeLevels(candles: Candle[], bins: number, lookback: number): Array<[number, string]> {
  const seg = candles.slice(-lookback);
  if (seg.length < 15 || bins < 5) return [];
  let lo = Infinity;
  let hi = -Infinity;
  for (const c of seg) {
    if (c.low < lo) lo = c.low;
    if (c.high > hi) hi = c.high;
  }
  if (hi <= lo) return [];
  const step = (hi - lo) / bins;
  const vol = new Array<number>(bins).fill(0);
  for (const c of seg) {
    const b0 = Math.max(0, Math.min(bins - 1, Math.floor((c.low - lo) / step)));
    const b1 = Math.max(0, Math.min(bins - 1, Math.floor((c.high - lo) / step)));
    const share = (c.volume || 0) / (b1 - b0 + 1);
    for (let b = b0; b <= b1; b++) vol[b] += share;
  }
  const mean = vol.reduce((a, b) => a + b, 0) / bins;
  let pocIdx = 0;
  for (let b = 1; b < bins; b++) {
    if (vol[b] > vol[pocIdx]) pocIdx = b;
  }
  const out: Array<[number, string]> = [[lo + (pocIdx + 0.5) * step, 'Volume POC']];
  for (let b = 1; b < bins - 1; b++) {
    if (b !== pocIdx && vol[b] >= 1.5 * mean && vol[b] >= vol[b - 1] && vol[b] >= vol[b + 1]) {
      out.push([lo + (b + 0.5) * step, 'Volume HVN']);
    }
  }
  return out;
}

export function planSmartSL(params: {
  direction: Direction;
  entry: number;
  atr?: number;
  c15?: Candle[];
  c5?: Candle[];
  support?: number[];
  resistance?: number[];
  anchor?: number | null;
}): SmartSLPlan {
  const { direction: d, entry, atr = 0, c15, c5, support, resistance, anchor } = params;
  if ((d !== 'BUY' && d !== 'SELL') || entry <= 0) return skip('BAD_INPUT');
  const sign = d === 'BUY' ? 1 : -1;

  const minPct = Config.SL_MIN_PCT;
  const maxPct = Config.SL_MAX_PCT;
  const minD = (entry * minPct) / 100.0;
  const maxD = (entry * maxPct) / 100.0;
  const buf = Math.max(
    Config.SL_WICK_BUFFER_ATR * (atr || 0),
    (entry * Config.SL_WICK_BUFFER_MIN_PCT) / 100.0,
  );

  const left = Config.SL_PIVOT_LEFT;
  const right = Config.SL_PIVOT_RIGHT;
  const raw: Array<[number, string, number]> = []; // [level, kind, priority (lower = stronger structure)]

  if (c15 && c15.length) {
    const { highs, lows } = pivots(c15, left, right, Config.SL_LOOKBACK_15M);
    for (const x of d === 'BUY' ? lows : highs) {
      raw.push([x, d === 'BUY' ? '15m Swing Low' : '15m Swing High', 1]);
    }
    for (const [lvl, kind] of volumeLevels(c15, Config.SL_VP_BINS, Config.SL_VP_LOOKBACK)) {
      raw.push([lvl, kind, 3]);
    }
  }
  if (d === 'BUY' && support) {
    for (const x of support) raw.push([x, 'Support', 1]);
  }
  if (d === 'SELL' && resistance) {
    for (const x of resistance) raw.push([x, 'Resistance', 1]);
  }
  if (anchor && anchor > 0) {
    raw.push([anchor, 'Impulse Origin', 1]);
  }
  if (c5 && c5.length) {
    const { highs, lows } = pivots(c5, left, right, Config.SL_LOOKBACK_5M);
    for (const x of d === 'BUY' ? lows : highs) {
      raw.push([x, d === 'BUY' ? '5m Swing Low' : '5m Swing High', 2]);
    }
  }

  const cands: Array<{ level: number; kind: string; dist: number; hard: boolean; priority: number }> = [];
  for (const [level, kind, priority] of raw) {
    if (level <= 0) continue;
    if ((d === 'BUY' && level >= entry) || (d === 'SELL' && level <= entry)) continue;
    const slI = level - sign * buf;
    const dist = d === 'BUY' ? entry - slI : slI - entry;
    if (dist > 0) {
      cands.push({ level, kind, dist, hard: !kind.startsWith('Volume'), priority });
    }
  }

  if (!cands.length) {
    return skip('NO_STRUCTURE: koi swing/S-R/volume level nahi mila');
  }

  cands.sort((a, b) => a.dist - b.dist);
  const inRange = cands.filter((c) => c.dist >= minD && c.dist <= maxD);
  const tooClose = cands.filter((c) => c.hard && c.dist < minD);

  let near: { level: number; kind: string; dist: number };
  let dist: number;
  let kind: string;

  if (inRange.length) {
    // Prefer 15m Swing / Support / Resistance / Impulse Origin over noisy 5m swings or Volume nodes
    const majorInRange = inRange.filter((c) => c.priority === 1);
    near = majorInRange.length ? majorInRange[0] : inRange[0];
    dist = near.dist;
    kind = near.kind;
  } else if (tooClose.length) {
    near = tooClose[tooClose.length - 1];
    dist = minD;
    kind = `${near.kind} (floor ${minPct.toFixed(2)}%)`;
  } else {
    near = cands[0];
    const pct = (near.dist / entry) * 100.0;
    return skip(`LATE_ENTRY: safe SL ${pct.toFixed(2)}% > ${maxPct.toFixed(2)}% (${near.kind})`, {
      sl_pct: pct,
      anchor_kind: near.kind,
      anchor_level: near.level,
    });
  }

  const sl = entry - sign * dist;
  const tp1 = entry + sign * ((entry * Config.TP1_PCT) / 100.0);
  const tp2 = entry + sign * ((entry * Config.TP2_PCT) / 100.0);
  const tp3 = entry + sign * ((entry * Config.TP3_PCT) / 100.0);
  return {
    ok: true,
    reason: 'OK',
    sl,
    tp1,
    tp2,
    tp3,
    risk: dist,
    rr: Math.abs(tp2 - entry) / dist,
    sl_pct: (dist / entry) * 100.0,
    anchor_kind: kind,
    anchor_level: near.level,
  };
}
