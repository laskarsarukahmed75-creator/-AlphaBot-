import { Config } from './config.js';
import { calcAtrSeries, calcEmaFull, validateCandle } from './indicators.js';
import { htfBiasScore, immediateEntry, isCounterTrend, pullbackEntry, scanCandles } from './impulseEngine.js';
import { planSmartSL } from './smartSl.js';
import { Candle, Direction, ImpulseScanResult } from './types.js';

interface SimTrade {
  dir: Direction;
  entry: number;
  sl0: number;
  sl: number;
  tp1: number;
  tp2: number;
  tp3: number;
  risk: number;
  tp1_hit: boolean;
  tp2_hit: boolean;
  tp3_hit: boolean;
  realized_r: number;
  remaining: number;
  i0: number;
  mode: string;
  kind: string;
  strength: number;
  counter: boolean;
  trail_ref: number;
}

interface ClosedSimTrade {
  dir: Direction;
  mode: string;
  kind: string;
  strength: number;
  counter: boolean;
  entry: number;
  exit: number;
  bars: number;
  reason: string;
  r: number;
  tp1: boolean;
  tp2: boolean;
  tp3: boolean;
}

export async function fetchKlinesRest(symbol: string, interval = '15m', days = 180): Promise<Candle[]> {
  const endMs = Date.now();
  let cursor = endMs - days * 24 * 3600 * 1000;
  const raw: unknown[][] = [];

  while (cursor < endMs) {
    try {
      const url = new URL('https://api.binance.com/api/v3/klines');
      url.searchParams.set('symbol', symbol);
      url.searchParams.set('interval', interval);
      url.searchParams.set('startTime', String(cursor));
      url.searchParams.set('limit', '1000');

      const resp = await fetch(url.toString(), {
        headers: { 'User-Agent': 'AlphaBot-Engine/11.0-PRO' },
        signal: AbortSignal.timeout(15000),
      });
      if (!resp.ok) break;
      const batch = (await resp.json()) as unknown[][];
      if (!Array.isArray(batch) || !batch.length) break;
      raw.push(...batch);
      cursor = Number(batch[batch.length - 1][0]) + 1;
      await new Promise((r) => setTimeout(r, 80));
    } catch {
      break;
    }
  }

  const out: Candle[] = [];
  for (let i = 0; i < Math.max(0, raw.length - 1); i++) {
    const d = raw[i];
    const c: Candle = {
      timestamp: Math.floor(Number(d[0]) / 1000),
      open: Number(d[1]),
      high: Number(d[2]),
      low: Number(d[3]),
      close: Number(d[4]),
      volume: Number(d[5]),
      complete: true,
    };
    if (validateCandle(c)) out.push(c);
  }
  return out;
}

export class ImpulseBacktester {
  private costPct: number;
  private riskPct: number;

  constructor(costPct?: number, riskPct?: number) {
    this.costPct = costPct ?? Config.SLIPPAGE_PCT;
    this.riskPct = riskPct ?? Config.RISK_PER_TRADE_PCT;
  }

  runOnCandles(symbol: string, c: Candle[]) {
    const warm = Config.BACKTEST_WARMUP_BARS;
    const n = c.length;
    if (n < warm + 50) {
      return { error: 'Not enough candles', symbol, candles: n };
    }

    const closes = c.map((x) => x.close);
    const atrS = calcAtrSeries(c, 14);
    const e20 = calcEmaFull(closes, 80);
    const e50 = calcEmaFull(closes, 200);
    const windowBars = Math.max(1, Math.floor(Config.IMPULSE_WINDOW_SECONDS / 900));
    const cooldownBars = Math.max(1, Math.floor(Config.FAST_ASSET_COOLDOWN_SECONDS / 900));
    const maxHoldBars = Math.floor(Config.RUNNER_MAX_HOLD_SECONDS / 900);

    const trades: ClosedSimTrade[] = [];
    let trade: SimTrade | null = null;
    let pending: (ImpulseScanResult & { i: number; stage: string; bias: number; counter: boolean }) | null = null;
    let lastExitI = -1e9;
    let i = warm;

    while (i < n - 1) {
      const bar = c[i];
      const atr = atrS[i];

      if (trade !== null) {
        const closed = this.manage(trade, bar, atr, i, maxHoldBars);
        if (closed !== null) {
          trades.push(closed);
          trade = null;
          lastExitI = i;
        }
        i++;
        continue;
      }

      if (atr <= 0) {
        i++;
        continue;
      }

      const info = scanCandles(c.slice(i - 59, i + 1), atr, 900);
      if (info.impulse && info.direction) {
        const bias = htfBiasScore(bar.close, e20[i], e50[i]);
        const counter = isCounterTrend(info.direction, bias);
        const need = counter ? Config.IMPULSE_COUNTER_TREND_MIN_STRENGTH : Config.IMPULSE_MIN_STRENGTH;
        if ((!counter || Config.FAST_ALLOW_COUNTER_TREND) && info.strength >= need) {
          if (!pending || pending.direction !== info.direction || info.strength > pending.strength) {
            pending = { ...info, i, stage: 'NEW', bias, counter };
          }
        }
      }

      if (pending !== null && i - pending.i > windowBars) {
        pending = null;
      }

      if (pending !== null && pending.direction && i - lastExitI >= cooldownBars) {
        const d = pending.direction;
        const origin = d === 'BUY' ? (pending.lo ?? bar.close) : (pending.hi ?? bar.close);
        const price = bar.close;
        if ((d === 'BUY' && price < origin - 0.2 * atr) || (d === 'SELL' && price > origin + 0.2 * atr)) {
          pending = null;
        } else {
          let mode: string | null = null;
          let anchor: number | null = null;

          if (pending.stage === 'NEW') {
            const rm = Math.abs(price - c[i - 6].close) / atr;
            const imm = immediateEntry(pending, price, atr, rm);
            if (imm.ok) {
              mode = 'IMMEDIATE';
              const mid = ((pending.hi ?? price) + (pending.lo ?? price)) / 2.0;
              anchor = d === 'BUY' ? mid - 0.3 * atr : mid + 0.3 * atr;
            } else {
              pending.stage = 'WAIT_PULLBACK';
            }
          }

          if (mode === null && pending.stage === 'WAIT_PULLBACK' && i > pending.i) {
            const seg = c.slice(pending.i + 1, i + 1);
            if (seg.length) {
              let ext: number;
              let pb: number;
              if (d === 'BUY') {
                ext = Math.max(pending.hi ?? price, ...seg.map((x) => x.high));
                pb = Math.min(...seg.map((x) => x.low));
              } else {
                ext = Math.min(pending.lo ?? price, ...seg.map((x) => x.low));
                pb = Math.max(...seg.map((x) => x.high));
              }
              const pbRes = pullbackEntry(pending, ext, price, bar, c[i - 1]);
              if (pbRes.ok) {
                mode = 'PULLBACK';
                anchor = d === 'BUY' ? pb - 0.3 * atr : pb + 0.3 * atr;
              }
            }
          }

          if (mode !== null) {
            const entry = c[i + 1].open;
            const plan = planSmartSL({
              direction: d,
              entry,
              atr,
              c15: c.slice(Math.max(0, i - 130), i + 1),
              anchor,
            });
            if (plan.ok) {
              trade = {
                dir: d,
                entry,
                sl0: plan.sl,
                sl: plan.sl,
                tp1: plan.tp1,
                tp2: plan.tp2,
                tp3: plan.tp3,
                risk: plan.risk,
                tp1_hit: false,
                tp2_hit: false,
                tp3_hit: false,
                realized_r: 0,
                remaining: 1.0,
                i0: i + 1,
                mode,
                kind: pending.kind,
                strength: pending.strength,
                counter: pending.counter,
                trail_ref: entry,
              };
            }
            pending = null;
          }
        }
      }
      i++;
    }

    if (trade !== null) {
      const last = c[c.length - 1];
      trades.push(this.finish(trade, last.close, n - 1, 'EndOfData'));
    }

    return this.summarize(symbol, c, trades);
  }

  private manage(t: SimTrade, bar: Candle, atr: number, i: number, maxHoldBars: number): ClosedSimTrade | null {
    const d = t.dir;
    const sign = d === 'BUY' ? 1 : -1;
    const risk = t.risk;

    if ((d === 'BUY' && bar.low <= t.sl) || (d === 'SELL' && bar.high >= t.sl)) {
      const reason = t.tp1_hit ? 'Trail/BE Exit' : 'SL';
      return this.finish(t, t.sl, i, reason);
    }

    if (!t.tp1_hit && ((d === 'BUY' && bar.high >= t.tp1) || (d === 'SELL' && bar.low <= t.tp1))) {
      t.tp1_hit = true;
      t.realized_r += (0.5 * Math.abs(t.tp1 - t.entry)) / risk;
      t.remaining -= 0.5;
      if (!Config.FIXED_SL_ONLY) t.sl = t.entry;
    }

    if (t.tp1_hit && !t.tp2_hit && ((d === 'BUY' && bar.high >= t.tp2) || (d === 'SELL' && bar.low <= t.tp2))) {
      t.tp2_hit = true;
      t.realized_r += (0.3 * Math.abs(t.tp2 - t.entry)) / risk;
      t.remaining -= 0.3;
      if (!Config.FIXED_SL_ONLY) t.sl = t.tp1;
    }

    // Immediate close on TP3 for remaining 20%
    if (t.tp2_hit && !t.tp3_hit && ((d === 'BUY' && bar.high >= t.tp3) || (d === 'SELL' && bar.low <= t.tp3))) {
      t.tp3_hit = true;
      return this.finish(t, t.tp3, i, 'TP3');
    }

    if (t.tp1_hit && atr > 0 && !Config.FIXED_SL_ONLY) {
      t.trail_ref = d === 'BUY' ? Math.max(t.trail_ref, bar.high) : Math.min(t.trail_ref, bar.low);
      const mult = Config.TRAIL_ATR_MULT_TIGHT;
      const trail = t.trail_ref - sign * mult * atr;
      t.sl = d === 'BUY' ? Math.max(t.sl, trail) : Math.min(t.sl, trail);
    }

    if (i - t.i0 >= maxHoldBars) {
      return this.finish(t, bar.close, i, 'MaxHold');
    }
    return null;
  }

  private finish(t: SimTrade, exitPrice: number, i: number, reason: string): ClosedSimTrade {
    const sign = t.dir === 'BUY' ? 1 : -1;
    const risk = t.risk;
    const remR = t.remaining * ((sign * (exitPrice - t.entry)) / risk);
    const costR = (t.entry * this.costPct) / risk;
    const rTotal = t.realized_r + remR - costR;
    return {
      dir: t.dir,
      mode: t.mode,
      kind: t.kind,
      strength: t.strength,
      counter: t.counter,
      entry: Math.round(t.entry * 10000) / 10000,
      exit: Math.round(exitPrice * 10000) / 10000,
      bars: i - t.i0,
      reason,
      r: Math.round(rTotal * 1000) / 1000,
      tp1: t.tp1_hit,
      tp2: t.tp2_hit,
      tp3: t.tp3_hit,
    };
  }

  private summarize(symbol: string, c: Candle[], trades: ClosedSimTrade[]) {
    const rs = trades.map((t) => t.r);
    const wins = rs.filter((r) => r > 0);
    const losses = rs.filter((r) => r < 0);
    let balance = 1000.0;
    let peak = 1000.0;
    let maxDd = 0.0;
    const curve: number[] = [];
    for (const r of rs) {
      balance *= 1.0 + (r * this.riskPct) / 100.0;
      peak = Math.max(peak, balance);
      maxDd = Math.max(maxDd, ((peak - balance) / peak) * 100.0);
      curve.push(Math.round(balance * 100) / 100);
    }
    const grossW = wins.reduce((a, b) => a + b, 0);
    const grossL = Math.abs(losses.reduce((a, b) => a + b, 0));
    const days = Math.max(1.0, (c[c.length - 1].timestamp - c[0].timestamp) / 86400.0);

    const bucket = (key: 'dir' | 'mode' | 'kind' | 'counter') => {
      const agg: Record<string, { trades: number; net_r: number; wins: number }> = {};
      for (const t of trades) {
        const k = String(t[key]);
        if (!agg[k]) agg[k] = { trades: 0, net_r: 0, wins: 0 };
        agg[k].trades += 1;
        agg[k].net_r = Math.round((agg[k].net_r + t.r) * 1000) / 1000;
        agg[k].wins += t.r > 0 ? 1 : 0;
      }
      return agg;
    };

    const sumR = rs.reduce((a, b) => a + b, 0);
    const summary = {
      symbol,
      days: Math.round(days * 10) / 10,
      candles: c.length,
      trades: trades.length,
      trades_per_month: Math.round((trades.length / (days / 30.0)) * 10) / 10,
      win_rate_pct: trades.length ? Math.round((wins.length / trades.length) * 1000) / 10 : 0.0,
      avg_r: rs.length ? Math.round((sumR / rs.length) * 1000) / 1000 : 0.0,
      profit_factor: grossL > 0 ? Math.round((grossW / grossL) * 100) / 100 : null,
      net_r: Math.round(sumR * 100) / 100,
      final_balance_from_1000: Math.round(balance * 100) / 100,
      max_drawdown_pct: Math.round(maxDd * 100) / 100,
      buy_hold_pct: Math.round(((c[c.length - 1].close / c[0].close - 1.0) * 100.0) * 100) / 100,
      by_direction: bucket('dir'),
      by_mode: bucket('mode'),
      by_kind: bucket('kind'),
      counter_trend: bucket('counter'),
      warning: trades.length < 30 ? 'Sample chhota hai (<30 trades): result par bharosa mat karein.' : '',
    };

    return { summary, equity_tail: curve.slice(-40), last_trades: trades.slice(-25) };
  }

  async run(symbol: string, days = 180) {
    const candles = await fetchKlinesRest(symbol, '15m', days);
    return this.runOnCandles(symbol, candles);
  }
}
