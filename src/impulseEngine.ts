import { Config } from './config.js';
import { Candle, Direction, ImpulseScanResult } from './types.js';

export function htfBiasScore(price: number, ema20_1h: number, ema50_1h: number): number {
  let score = 0;
  score += price > ema20_1h ? 1 : -1;
  score += price > ema50_1h ? 1 : -1;
  score += ema20_1h > ema50_1h ? 1 : -1;
  return score;
}

export function isCounterTrend(direction: Direction, biasScore: number): boolean {
  return (direction === 'BUY' && biasScore <= -2) || (direction === 'SELL' && biasScore >= 2);
}

export function scanCandles(candles: Candle[], atr: number, tf: number): ImpulseScanResult {
  const pm = Config.IMPULSE_PARAMS[tf] ?? Config.IMPULSE_PARAMS[900];
  const lb = Config.IMPULSE_BREAKOUT_LOOKBACK;
  const n = Config.IMPULSE_THRUST_BARS;

  const out: ImpulseScanResult = {
    impulse: false,
    direction: null,
    kind: '',
    strength: 0,
    range_atr: 0,
    body_ratio: 0,
    vol_ratio: 0,
    breakout: false,
    thrust_atr: 0,
    reason: '',
    tf,
  };

  if (atr <= 0 || candles.length < lb + n + 2) {
    out.reason = 'insufficient data';
    return out;
  }

  const last = candles[candles.length - 1];
  const rng = last.high - last.low;
  if (rng <= 0) {
    out.reason = 'flat bar';
    return out;
  }

  const bodyRatio = Math.abs(last.close - last.open) / rng;
  const rangeAtr = rng / atr;
  const pos = (last.close - last.low) / rng;
  const vols = candles.slice(-21, -1).map((c) => c.volume);
  const volMa = vols.length ? vols.reduce((a, b) => a + b, 0) / vols.length : 0;
  const volRatio = volMa > 0 ? last.volume / volMa : 1.0;

  const prior = candles.slice(-(lb + 1), -1);
  const hh = Math.max(...prior.map((c) => c.high));
  const ll = Math.min(...prior.map((c) => c.low));
  const breakUp = last.close > hh;
  const breakDn = last.close < ll;
  const bull = last.close > last.open;
  const bear = last.close < last.open;

  const net = last.close - candles[candles.length - (n + 1)].close;
  const thrustAtr = Math.abs(net) / atr;
  const sameDir = candles
    .slice(-n)
    .filter((c) => (c.close > c.open) === (net > 0)).length;
  const pre = candles.slice(-(lb + n + 1), -n);
  const preHh = Math.max(...pre.map((c) => c.high));
  const preLl = Math.min(...pre.map((c) => c.low));
  const thrustBreak = (net > 0 && last.close > preHh) || (net < 0 && last.close < preLl);

  out.range_atr = Math.round(rangeAtr * 100) / 100;
  out.body_ratio = Math.round(bodyRatio * 100) / 100;
  out.vol_ratio = Math.round(volRatio * 100) / 100;
  out.thrust_atr = Math.round(thrustAtr * 100) / 100;

  let direction: Direction | null = null;
  let kind = '';

  if (rangeAtr >= pm.range_mult && bodyRatio >= pm.body_ratio) {
    if (bull && pos >= 1.0 - pm.close_extreme && (breakUp || volRatio >= pm.vol_mult)) {
      direction = 'BUY';
      kind = 'IMPULSE_BAR';
    } else if (bear && pos <= pm.close_extreme && (breakDn || volRatio >= pm.vol_mult)) {
      direction = 'SELL';
      kind = 'IMPULSE_BAR';
    }
  }

  if (direction === null && thrustAtr >= pm.thrust_mult && sameDir >= n - 1 && thrustBreak) {
    direction = net > 0 ? 'BUY' : 'SELL';
    kind = 'THRUST';
  }

  if (direction === null) {
    out.reason = 'no impulse';
    return out;
  }

  const breakout = direction === 'BUY' ? breakUp : breakDn;
  let s = 35.0;
  s += Math.min(20.0, Math.max(0.0, rangeAtr - pm.range_mult) * 15.0);
  s += Math.min(15.0, Math.max(0.0, volRatio - 1.0) * 10.0);
  s += breakout ? 10.0 : 0.0;
  s += Math.min(10.0, Math.max(0.0, bodyRatio - 0.5) * 30.0);
  s += Math.min(10.0, Math.max(0.0, thrustAtr - pm.thrust_mult * 0.6) * 6.0);

  return {
    ...out,
    impulse: true,
    direction,
    kind,
    strength: Math.round(Math.min(100.0, s) * 10) / 10,
    breakout,
    reason: kind,
    hi: last.high,
    lo: last.low,
    open: last.open,
    close: last.close,
    bar_ts: last.timestamp || 0,
  };
}

export function immediateEntry(
  imp: ImpulseScanResult,
  price: number,
  atr: number,
  recentMoveAtr: number,
): { ok: boolean; reason: string } {
  if (imp.strength < Config.IMPULSE_IMMEDIATE_MIN_STRENGTH) {
    return { ok: false, reason: `strength ${imp.strength} < ${Config.IMPULSE_IMMEDIATE_MIN_STRENGTH}` };
  }
  const chase = atr > 0 ? Math.abs(price - (imp.close ?? price)) / atr : 9.9;
  if (chase > Config.IMPULSE_MAX_CHASE_ATR) {
    return { ok: false, reason: `chase ${chase.toFixed(2)} ATR too far` };
  }
  if (recentMoveAtr > Config.IMPULSE_EXHAUSTION_ATR) {
    return { ok: false, reason: `exhaustion ${recentMoveAtr.toFixed(1)} ATR already moved` };
  }
  return { ok: true, reason: 'immediate' };
}

export function pullbackEntry(
  imp: ImpulseScanResult,
  ext: number,
  price: number,
  lastBar: Candle,
  prevBar: Candle,
): { ok: boolean; reason: string; retrace: number } {
  const d = imp.direction;
  if (!d) return { ok: false, reason: 'no direction', retrace: 0 };
  const origin = d === 'BUY' ? (imp.lo ?? price) : (imp.hi ?? price);
  const leg = d === 'BUY' ? ext - origin : origin - ext;
  if (leg <= 0) return { ok: false, reason: 'no leg', retrace: 0 };
  const retrace = d === 'BUY' ? (ext - price) / leg : (price - ext) / leg;
  if (retrace < Config.IMPULSE_PULLBACK_MIN) {
    return { ok: false, reason: `retrace ${retrace.toFixed(2)} too shallow`, retrace };
  }
  if (retrace > Config.IMPULSE_PULLBACK_MAX) {
    return { ok: false, reason: `retrace ${retrace.toFixed(2)} too deep`, retrace };
  }
  const ok =
    d === 'BUY'
      ? lastBar.close > lastBar.open && lastBar.close > prevBar.high
      : lastBar.close < lastBar.open && lastBar.close < prevBar.low;
  return { ok, reason: ok ? 'pullback trigger' : 'waiting trigger candle', retrace };
}
