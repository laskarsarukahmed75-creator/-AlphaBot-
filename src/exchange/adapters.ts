import { validateCandle } from '../indicators.js';
import { Candle, SymbolPrecision } from '../types.js';
import {
  decimalsFromStep,
  ExchangeAuthConfig,
  ExchangeProvider,
  getFallbackPrecision,
  RealtimeStreamHandlers,
  StreamStatus,
} from './provider.js';

abstract class RestFallbackStreamBase implements ExchangeProvider {
  abstract readonly name: string;
  protected apiKey: string;
  protected apiSecret: string;
  protected wsEnabled: boolean;
  private pollTimer: NodeJS.Timeout | null = null;
  protected lastTickAt = 0;

  constructor(cfg: ExchangeAuthConfig = {}) {
    this.apiKey = cfg.apiKey ?? '';
    this.apiSecret = cfg.apiSecret ?? '';
    this.wsEnabled = cfg.realtimeWsEnabled ?? true;
  }

  abstract fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>>;
  abstract fetchKlines(symbol: string, interval: string, limit?: number): Promise<Candle[]>;
  abstract fetchLivePrice(symbol: string): Promise<number | null>;
  abstract fetchOrderBookImbalance(symbol: string): Promise<number>;
  abstract fetchRecentCvd(symbol: string): Promise<number>;
  abstract fetchFuturesMetrics(symbol: string): Promise<{ funding: number; oi: number | null }>;

  startRealtimeStream(symbols: string[], handlers: RealtimeStreamHandlers): void {
    this.stopRealtimeStream();
    this.pollTimer = setInterval(() => {
      void Promise.all(
        symbols.map(async (sym) => {
          const price = await this.fetchLivePrice(sym);
          if (price !== null) {
            this.lastTickAt = Date.now();
            handlers.onTick({ symbol: sym, price, ts: this.lastTickAt });
          }
        }),
      );
    }, 1000);
  }

  stopRealtimeStream(): void {
    if (this.pollTimer) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
  }

  getStreamStatus(): StreamStatus {
    return {
      provider: this.name,
      mode: 'REST_FALLBACK',
      connected: false,
      lastTickAt: this.lastTickAt,
      reconnects: 0,
    };
  }
}

export class BybitExchangeProvider extends RestFallbackStreamBase {
  readonly name = 'bybit';

  async fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>> {
    const out: Record<string, SymbolPrecision> = {};
    for (const s of symbols) out[s] = getFallbackPrecision(s);
    try {
      const resp = await fetch('https://api.bybit.com/v5/market/instruments-info?category=linear', {
        signal: AbortSignal.timeout(7000),
      });
      if (!resp.ok) return out;
      const json = (await resp.json()) as {
        result?: {
          list?: Array<{
            symbol: string;
            priceFilter?: { tickSize?: string };
            lotSizeFilter?: { qtyStep?: string; minNotionalValue?: string };
          }>;
        };
      };
      const want = new Set(symbols.map((s) => s.toUpperCase()));
      for (const item of json.result?.list ?? []) {
        const sym = item.symbol?.toUpperCase();
        if (!sym || !want.has(sym)) continue;
        const tick = Number(item.priceFilter?.tickSize ?? out[sym].tickSize);
        const step = Number(item.lotSizeFilter?.qtyStep ?? out[sym].stepSize);
        const minNot = Number(item.lotSizeFilter?.minNotionalValue ?? out[sym].minNotional);
        out[sym] = {
          symbol: sym,
          tickSize: Number.isFinite(tick) && tick > 0 ? tick : out[sym].tickSize,
          stepSize: Number.isFinite(step) && step > 0 ? step : out[sym].stepSize,
          minNotional: Number.isFinite(minNot) && minNot > 0 ? minNot : out[sym].minNotional,
          pricePrecision: decimalsFromStep(item.priceFilter?.tickSize ?? tick),
          quantityPrecision: decimalsFromStep(item.lotSizeFilter?.qtyStep ?? step),
        };
      }
    } catch {
      // fallback
    }
    return out;
  }

  async fetchKlines(symbol: string, interval: string, limit = 160): Promise<Candle[]> {
    const map: Record<string, string> = { '1m': '1', '5m': '5', '15m': '15', '1h': '60', '4h': '240' };
    const iv = map[interval] ?? '15';
    const resp = await fetch(
      `https://api.bybit.com/v5/market/kline?category=linear&symbol=${symbol}&interval=${iv}&limit=${limit}`,
      { signal: AbortSignal.timeout(8000) },
    );
    if (!resp.ok) throw new Error(`Bybit HTTP ${resp.status}`);
    const json = (await resp.json()) as { result?: { list?: string[][] } };
    const list = [...(json.result?.list ?? [])].reverse();
    const out: Candle[] = [];
    for (let i = 0; i < Math.max(0, list.length - 1); i++) {
      const d = list[i];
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

  async fetchLivePrice(symbol: string): Promise<number | null> {
    try {
      const resp = await fetch(`https://api.bybit.com/v5/market/tickers?category=linear&symbol=${symbol}`, {
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return null;
      const json = (await resp.json()) as { result?: { list?: Array<{ lastPrice?: string }> } };
      const p = Number(json.result?.list?.[0]?.lastPrice);
      return Number.isFinite(p) && p > 0 ? p : null;
    } catch {
      return null;
    }
  }

  async fetchOrderBookImbalance(symbol: string): Promise<number> {
    try {
      const resp = await fetch(`https://api.bybit.com/v5/market/orderbook?category=linear&symbol=${symbol}&limit=25`, {
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return 1.0;
      const json = (await resp.json()) as { result?: { b?: [string, string][]; a?: [string, string][] } };
      const bids = (json.result?.b ?? []).reduce((s, [, q]) => s + Number(q), 0);
      const asks = (json.result?.a ?? []).reduce((s, [, q]) => s + Number(q), 0);
      return asks > 0 ? Math.round((bids / asks) * 100) / 100 : 1.0;
    } catch {
      return 1.0;
    }
  }

  async fetchRecentCvd(): Promise<number> {
    return 0;
  }

  async fetchFuturesMetrics(symbol: string): Promise<{ funding: number; oi: number | null }> {
    try {
      const resp = await fetch(`https://api.bybit.com/v5/market/tickers?category=linear&symbol=${symbol}`, {
        signal: AbortSignal.timeout(4000),
      });
      if (!resp.ok) return { funding: 0, oi: null };
      const json = (await resp.json()) as {
        result?: { list?: Array<{ fundingRate?: string; openInterest?: string }> };
      };
      const row = json.result?.list?.[0];
      const funding = Number(row?.fundingRate ?? 0);
      const oi = Number(row?.openInterest ?? 0);
      return {
        funding: Number.isFinite(funding) ? funding : 0,
        oi: Number.isFinite(oi) && oi > 0 ? oi : null,
      };
    } catch {
      return { funding: 0, oi: null };
    }
  }
}

export class OkxExchangeProvider extends RestFallbackStreamBase {
  readonly name = 'okx';

  private toInstId(symbol: string): string {
    if (symbol.includes('-')) return symbol;
    if (symbol.endsWith('USDT')) return `${symbol.slice(0, -4)}-USDT-SWAP`;
    return `${symbol}-SWAP`;
  }

  async fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>> {
    const out: Record<string, SymbolPrecision> = {};
    for (const s of symbols) out[s] = getFallbackPrecision(s);
    try {
      const resp = await fetch('https://www.okx.com/api/v5/public/instruments?instType=SWAP', {
        signal: AbortSignal.timeout(7000),
      });
      if (!resp.ok) return out;
      const json = (await resp.json()) as {
        data?: Array<{ instId: string; tickSz?: string; lotSz?: string; minSz?: string }>;
      };
      const instToSym = new Map(symbols.map((s) => [this.toInstId(s), s]));
      for (const item of json.data ?? []) {
        const sym = instToSym.get(item.instId);
        if (!sym) continue;
        const tick = Number(item.tickSz ?? out[sym].tickSize);
        const step = Number(item.lotSz ?? out[sym].stepSize);
        out[sym] = {
          symbol: sym,
          tickSize: Number.isFinite(tick) && tick > 0 ? tick : out[sym].tickSize,
          stepSize: Number.isFinite(step) && step > 0 ? step : out[sym].stepSize,
          minNotional: out[sym].minNotional,
          pricePrecision: decimalsFromStep(item.tickSz ?? tick),
          quantityPrecision: decimalsFromStep(item.lotSz ?? step),
        };
      }
    } catch {
      // fallback
    }
    return out;
  }

  async fetchKlines(symbol: string, interval: string, limit = 160): Promise<Candle[]> {
    const map: Record<string, string> = { '1m': '1m', '5m': '5m', '15m': '15m', '1h': '1H', '4h': '4H' };
    const instId = this.toInstId(symbol);
    const resp = await fetch(
      `https://www.okx.com/api/v5/market/candles?instId=${instId}&bar=${map[interval] ?? '15m'}&limit=${limit}`,
      { signal: AbortSignal.timeout(8000) },
    );
    if (!resp.ok) throw new Error(`OKX HTTP ${resp.status}`);
    const json = (await resp.json()) as { data?: string[][] };
    const list = [...(json.data ?? [])].reverse();
    const out: Candle[] = [];
    for (let i = 0; i < Math.max(0, list.length - 1); i++) {
      const d = list[i];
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

  async fetchLivePrice(symbol: string): Promise<number | null> {
    try {
      const resp = await fetch(`https://www.okx.com/api/v5/market/ticker?instId=${this.toInstId(symbol)}`, {
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return null;
      const json = (await resp.json()) as { data?: Array<{ last?: string }> };
      const p = Number(json.data?.[0]?.last);
      return Number.isFinite(p) && p > 0 ? p : null;
    } catch {
      return null;
    }
  }

  async fetchOrderBookImbalance(): Promise<number> {
    return 1.0;
  }

  async fetchRecentCvd(): Promise<number> {
    return 0;
  }

  async fetchFuturesMetrics(): Promise<{ funding: number; oi: number | null }> {
    return { funding: 0, oi: null };
  }
}

export class DeltaExchangeProvider extends RestFallbackStreamBase {
  readonly name = 'delta';

  async fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>> {
    const out: Record<string, SymbolPrecision> = {};
    for (const s of symbols) out[s] = getFallbackPrecision(s);
    try {
      const resp = await fetch('https://api.india.delta.exchange/v2/products', {
        signal: AbortSignal.timeout(7000),
      });
      if (!resp.ok) return out;
      const json = (await resp.json()) as {
        result?: Array<{ symbol?: string; tick_size?: string; contract_value?: string }>;
      };
      const want = new Set(symbols.map((s) => s.toUpperCase()));
      for (const item of json.result ?? []) {
        const sym = item.symbol?.toUpperCase();
        if (!sym || !want.has(sym)) continue;
        const tick = Number(item.tick_size ?? out[sym].tickSize);
        out[sym] = {
          ...out[sym],
          tickSize: Number.isFinite(tick) && tick > 0 ? tick : out[sym].tickSize,
          pricePrecision: decimalsFromStep(item.tick_size ?? tick),
        };
      }
    } catch {
      // fallback
    }
    return out;
  }

  async fetchKlines(symbol: string, interval: string, limit = 160): Promise<Candle[]> {
    const secMap: Record<string, number> = { '1m': 60, '5m': 300, '15m': 900, '1h': 3600, '4h': 14400 };
    const end = Math.floor(Date.now() / 1000);
    const start = end - (secMap[interval] ?? 900) * limit;
    const resp = await fetch(
      `https://api.india.delta.exchange/v2/history/candles?resolution=${interval}&symbol=${symbol}&start=${start}&end=${end}`,
      { signal: AbortSignal.timeout(8000) },
    );
    if (!resp.ok) throw new Error(`Delta HTTP ${resp.status}`);
    const json = (await resp.json()) as {
      result?: Array<{ time: number; open: number; high: number; low: number; close: number; volume: number }>;
    };
    return (json.result ?? [])
      .map((d) => ({
        timestamp: Number(d.time),
        open: Number(d.open),
        high: Number(d.high),
        low: Number(d.low),
        close: Number(d.close),
        volume: Number(d.volume ?? 0),
        complete: true,
      }))
      .filter(validateCandle);
  }

  async fetchLivePrice(symbol: string): Promise<number | null> {
    try {
      const resp = await fetch(`https://api.india.delta.exchange/v2/tickers/${symbol}`, {
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return null;
      const json = (await resp.json()) as { result?: { close?: number; mark_price?: string } };
      const p = Number(json.result?.mark_price ?? json.result?.close);
      return Number.isFinite(p) && p > 0 ? p : null;
    } catch {
      return null;
    }
  }

  async fetchOrderBookImbalance(): Promise<number> {
    return 1.0;
  }

  async fetchRecentCvd(): Promise<number> {
    return 0;
  }

  async fetchFuturesMetrics(): Promise<{ funding: number; oi: number | null }> {
    return { funding: 0, oi: null };
  }
}
