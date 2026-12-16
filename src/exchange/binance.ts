import crypto from 'node:crypto';
import WebSocket from 'ws';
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

export class BinanceExchangeProvider implements ExchangeProvider {
  readonly name = 'binance';
  private apiKey: string;
  private apiSecret: string;
  private wsEnabled: boolean;

  private ws: WebSocket | null = null;
  private stopped = false;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private fallbackTimer: NodeJS.Timeout | null = null;
  private flushTimer: NodeJS.Timeout | null = null;
  private reconnectAttempt = 0;
  private useSpotWs = false;

  private connected = false;
  private lastWsTickAt = 0;
  private lastTickAt = 0;
  private reconnects = 0;

  private subscribedSymbols: string[] = [];
  private handlers: RealtimeStreamHandlers | null = null;
  private pendingPrices = new Map<string, { price: number; obImbalance?: number; cvdDelta: number }>();

  constructor(cfg: ExchangeAuthConfig = {}) {
    this.apiKey = cfg.apiKey ?? '';
    this.apiSecret = cfg.apiSecret ?? '';
    this.wsEnabled = cfg.realtimeWsEnabled ?? true;
  }

  private headers(): Record<string, string> {
    const h: Record<string, string> = { 'User-Agent': 'AlphaBot-Engine/11.0-PRO' };
    if (this.apiKey) h['X-MBX-APIKEY'] = this.apiKey;
    return h;
  }

  signQuery(params: Record<string, string | number>): string {
    const qs = new URLSearchParams(
      Object.entries({ ...params, timestamp: Date.now() }).map(([k, v]) => [k, String(v)]),
    ).toString();
    if (!this.apiSecret) return qs;
    const sig = crypto.createHmac('sha256', this.apiSecret).update(qs).digest('hex');
    return `${qs}&signature=${sig}`;
  }

  async fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>> {
    const out: Record<string, SymbolPrecision> = {};
    for (const sym of symbols) {
      out[sym] = getFallbackPrecision(sym);
    }

    const endpoints = [
      'https://fapi.binance.com/fapi/v1/exchangeInfo',
      'https://api.binance.com/api/v3/exchangeInfo',
    ];

    for (const url of endpoints) {
      try {
        const resp = await fetch(url, {
          headers: this.headers(),
          signal: AbortSignal.timeout(7000),
        });
        if (!resp.ok) continue;
        const data = (await resp.json()) as {
          symbols?: Array<{
            symbol: string;
            quantityPrecision?: number;
            pricePrecision?: number;
            filters?: Array<{
              filterType: string;
              tickSize?: string;
              stepSize?: string;
              minNotional?: string;
              notional?: string;
            }>;
          }>;
        };
        if (!Array.isArray(data.symbols)) continue;

        const want = new Set(symbols.map((s) => s.toUpperCase()));
        let matched = 0;
        for (const info of data.symbols) {
          const sym = info.symbol?.toUpperCase();
          if (!sym || !want.has(sym)) continue;
          const filters = info.filters ?? [];
          const priceFilter = filters.find((f) => f.filterType === 'PRICE_FILTER');
          const lotFilter = filters.find((f) => f.filterType === 'LOT_SIZE');
          const notionalFilter = filters.find(
            (f) => f.filterType === 'MIN_NOTIONAL' || f.filterType === 'NOTIONAL',
          );

          const tickSize = Number(priceFilter?.tickSize ?? out[sym].tickSize);
          const stepSize = Number(lotFilter?.stepSize ?? out[sym].stepSize);
          const minNotional = Number(
            notionalFilter?.notional ?? notionalFilter?.minNotional ?? out[sym].minNotional,
          );
          const pricePrecision =
            typeof info.pricePrecision === 'number'
              ? info.pricePrecision
              : decimalsFromStep(priceFilter?.tickSize ?? tickSize);
          const quantityPrecision =
            typeof info.quantityPrecision === 'number'
              ? info.quantityPrecision
              : decimalsFromStep(lotFilter?.stepSize ?? stepSize);

          out[sym] = {
            symbol: sym,
            tickSize: Number.isFinite(tickSize) && tickSize > 0 ? tickSize : out[sym].tickSize,
            stepSize: Number.isFinite(stepSize) && stepSize > 0 ? stepSize : out[sym].stepSize,
            minNotional: Number.isFinite(minNotional) && minNotional > 0 ? minNotional : out[sym].minNotional,
            quantityPrecision,
            pricePrecision,
          };
          matched++;
        }
        if (matched > 0) break;
      } catch {
        // try next endpoint or keep safe fallback
      }
    }

    return out;
  }

  async fetchKlines(symbol: string, interval: string, limit = 160): Promise<Candle[]> {
    const url = `https://api.binance.com/api/v3/klines?symbol=${symbol}&interval=${interval}&limit=${limit}`;
    const resp = await fetch(url, {
      headers: this.headers(),
      signal: AbortSignal.timeout(8000),
    });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const raw = (await resp.json()) as unknown[][];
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

  async fetchLivePrice(symbol: string): Promise<number | null> {
    try {
      const resp = await fetch(`https://api.binance.com/api/v3/ticker/price?symbol=${symbol}`, {
        headers: this.headers(),
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return null;
      const data = (await resp.json()) as { price?: string };
      const p = Number(data.price);
      return Number.isFinite(p) && p > 0 ? p : null;
    } catch {
      return null;
    }
  }

  async fetchOrderBookImbalance(symbol: string): Promise<number> {
    try {
      const resp = await fetch(`https://api.binance.com/api/v3/depth?symbol=${symbol}&limit=20`, {
        headers: this.headers(),
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return 1.0;
      const data = (await resp.json()) as { bids?: [string, string][]; asks?: [string, string][] };
      const bids = (data.bids ?? []).reduce((s, [, q]) => s + Number(q), 0);
      const asks = (data.asks ?? []).reduce((s, [, q]) => s + Number(q), 0);
      if (asks <= 0) return 1.0;
      return Math.round((bids / asks) * 100) / 100;
    } catch {
      return 1.0;
    }
  }

  async fetchRecentCvd(symbol: string): Promise<number> {
    try {
      const resp = await fetch(`https://api.binance.com/api/v3/aggTrades?symbol=${symbol}&limit=200`, {
        headers: this.headers(),
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return 0;
      const trades = (await resp.json()) as Array<{ q: string; m: boolean }>;
      let cvd = 0;
      for (const t of trades) {
        const qty = Number(t.q);
        if (!Number.isFinite(qty)) continue;
        cvd += t.m ? -qty : qty;
      }
      return Math.round(cvd * 100) / 100;
    } catch {
      return 0;
    }
  }

  async fetchFuturesMetrics(symbol: string): Promise<{ funding: number; oi: number | null }> {
    let funding = 0;
    let oi: number | null = null;
    try {
      const [frResp, oiResp] = await Promise.all([
        fetch(`https://fapi.binance.com/fapi/v1/premiumIndex?symbol=${symbol}`, {
          headers: this.headers(),
          signal: AbortSignal.timeout(4000),
        }),
        fetch(`https://fapi.binance.com/fapi/v1/openInterest?symbol=${symbol}`, {
          headers: this.headers(),
          signal: AbortSignal.timeout(4000),
        }),
      ]);
      if (frResp.ok) {
        const d = (await frResp.json()) as { lastFundingRate?: string };
        const f = Number(d.lastFundingRate);
        if (Number.isFinite(f)) funding = f;
      }
      if (oiResp.ok) {
        const d = (await oiResp.json()) as { openInterest?: string };
        const o = Number(d.openInterest);
        if (Number.isFinite(o) && o > 0) oi = o;
      }
    } catch {
      // Futures endpoint may be unavailable in some regions; keep graceful defaults
    }
    return { funding, oi };
  }

  startRealtimeStream(symbols: string[], handlers: RealtimeStreamHandlers): void {
    this.stopRealtimeStream();
    this.stopped = false;
    this.subscribedSymbols = symbols.map((s) => s.toUpperCase());
    this.handlers = handlers;

    // 1-second tick flush loop to emit batched real-time updates cleanly
    this.flushTimer = setInterval(() => {
      if (this.stopped || !this.handlers) return;
      const now = Date.now();
      for (const [sym, item] of this.pendingPrices.entries()) {
        this.handlers.onTick({
          symbol: sym,
          price: item.price,
          obImbalance: item.obImbalance,
          cvdDelta: item.cvdDelta,
          ts: now,
        });
      }
      this.pendingPrices.clear();
    }, 1000);

    // Seamless REST fallback ticker loop when WS is disabled, disconnected, or stale (>6s)
    this.fallbackTimer = setInterval(() => {
      if (this.stopped || !this.handlers) return;
      const wsHealthy = this.wsEnabled && this.connected && Date.now() - this.lastWsTickAt < 6000;
      if (wsHealthy) return;
      void this.pollRestFallback();
    }, 2000);

    if (this.wsEnabled && this.subscribedSymbols.length > 0) {
      this.connectWs();
    }
  }

  private async pollRestFallback() {
    if (!this.handlers || !this.subscribedSymbols.length) return;
    await Promise.all(
      this.subscribedSymbols.map(async (sym) => {
        const price = await this.fetchLivePrice(sym);
        if (price !== null && this.handlers) {
          this.lastTickAt = Date.now();
          this.handlers.onTick({ symbol: sym, price, ts: this.lastTickAt });
        }
      }),
    );
  }

  private connectWs() {
    if (this.stopped || !this.subscribedSymbols.length) return;
    const streams = this.subscribedSymbols.flatMap((s) => {
      const low = s.toLowerCase();
      return this.useSpotWs
        ? [`${low}@aggTrade`, `${low}@bookTicker`]
        : [`${low}@markPrice@1s`, `${low}@aggTrade`, `${low}@bookTicker`];
    });
    const base = this.useSpotWs
      ? 'wss://stream.binance.com:9443/stream'
      : 'wss://fstream.binance.com/stream';
    const url = `${base}?streams=${streams.join('/')}`;

    try {
      const ws = new WebSocket(url, { handshakeTimeout: 6000 });
      this.ws = ws;

      ws.on('open', () => {
        this.connected = true;
        this.reconnectAttempt = 0;
        this.lastWsTickAt = Date.now();
      });

      ws.on('message', (raw) => {
        try {
          const msg = JSON.parse(raw.toString()) as { stream?: string; data?: Record<string, unknown> };
          const d = msg.data;
          if (!d) return;
          const sym = String(d.s ?? '').toUpperCase();
          if (!sym) return;

          const now = Date.now();
          this.lastWsTickAt = now;
          this.lastTickAt = now;

          const existing = this.pendingPrices.get(sym) ?? { price: 0, cvdDelta: 0 };
          if (d.e === 'markPriceUpdate') {
            const p = Number(d.p);
            if (Number.isFinite(p) && p > 0) existing.price = p;
          } else if (d.e === 'aggTrade') {
            const p = Number(d.p);
            const q = Number(d.q);
            const isMaker = Boolean(d.m);
            if (Number.isFinite(p) && p > 0) existing.price = p;
            if (Number.isFinite(q)) existing.cvdDelta += isMaker ? -q : q;
          } else if (d.b !== undefined && d.a !== undefined) {
            const bidP = Number(d.b);
            const askP = Number(d.a);
            const bidQ = Number(d.B);
            const askQ = Number(d.A);
            if (existing.price <= 0 && Number.isFinite(bidP) && Number.isFinite(askP) && bidP > 0 && askP > 0) {
              existing.price = (bidP + askP) / 2;
            }
            if (Number.isFinite(bidQ) && Number.isFinite(askQ) && askQ > 0) {
              existing.obImbalance = Math.round((bidQ / askQ) * 100) / 100;
            }
          }

          if (existing.price > 0) {
            this.pendingPrices.set(sym, existing);
          }
        } catch {
          // ignore malformed frames
        }
      });

      ws.on('error', () => {
        this.connected = false;
      });

      ws.on('close', () => {
        this.connected = false;
        this.ws = null;
        if (!this.stopped) {
          this.useSpotWs = !this.useSpotWs;
          this.scheduleReconnect();
        }
      });
    } catch {
      this.connected = false;
      this.useSpotWs = !this.useSpotWs;
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return;
    this.reconnects += 1;
    const delayMs = Math.min(30_000, 2000 * Math.pow(1.5, Math.min(this.reconnectAttempt, 6)));
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connectWs();
    }, delayMs);
  }

  stopRealtimeStream(): void {
    this.stopped = true;
    this.connected = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.fallbackTimer) {
      clearInterval(this.fallbackTimer);
      this.fallbackTimer = null;
    }
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    if (this.ws) {
      try {
        this.ws.terminate();
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }

  getStreamStatus(): StreamStatus {
    const wsLive = this.wsEnabled && this.connected && Date.now() - this.lastWsTickAt < 6000;
    return {
      provider: this.name,
      mode: wsLive ? '1S_WS_LIVE' : 'REST_FALLBACK',
      connected: this.connected,
      lastTickAt: this.lastTickAt,
      reconnects: this.reconnects,
    };
  }
}
