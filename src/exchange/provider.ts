import { Candle, SymbolPrecision } from '../types.js';

export type StreamMode = '1S_WS_LIVE' | 'REST_FALLBACK';

export interface StreamStatus {
  provider: string;
  mode: StreamMode;
  connected: boolean;
  lastTickAt: number;
  reconnects: number;
}

export interface RealtimeTickEvent {
  symbol: string;
  price: number;
  obImbalance?: number;
  cvdDelta?: number;
  ts: number;
}

export interface RealtimeStreamHandlers {
  onTick: (event: RealtimeTickEvent) => void;
}

export interface ExchangeAuthConfig {
  apiKey?: string;
  apiSecret?: string;
  realtimeWsEnabled?: boolean;
}

export interface ExchangeProvider {
  readonly name: string;
  fetchSymbolPrecisions(symbols: string[]): Promise<Record<string, SymbolPrecision>>;
  fetchKlines(symbol: string, interval: string, limit?: number): Promise<Candle[]>;
  fetchLivePrice(symbol: string): Promise<number | null>;
  fetchOrderBookImbalance(symbol: string): Promise<number>;
  fetchRecentCvd(symbol: string): Promise<number>;
  fetchFuturesMetrics(symbol: string): Promise<{ funding: number; oi: number | null }>;
  startRealtimeStream(symbols: string[], handlers: RealtimeStreamHandlers): void;
  stopRealtimeStream(): void;
  getStreamStatus(): StreamStatus;
}

export function decimalsFromStep(stepStr: string | number): number {
  const s = typeof stepStr === 'number' ? stepStr.toString() : String(stepStr);
  if (s.includes('e-')) {
    const exp = parseInt(s.split('e-')[1], 10);
    return Number.isFinite(exp) ? exp : 4;
  }
  const idx = s.indexOf('.');
  if (idx === -1) return 0;
  const trimmed = s.slice(idx + 1).replace(/0+$/, '');
  return trimmed.length;
}

export function quantizeToStep(value: number, stepSize: number, precision: number): number {
  if (!Number.isFinite(value) || value <= 0) return 0;
  if (!Number.isFinite(stepSize) || stepSize <= 0) {
    return Number(value.toFixed(Math.max(0, Math.min(8, precision))));
  }
  const steps = Math.floor(value / stepSize + 1e-12);
  const quantized = steps * stepSize;
  return Number(quantized.toFixed(Math.max(0, Math.min(8, precision))));
}

export function getFallbackPrecision(symbol: string): SymbolPrecision {
  const upper = symbol.toUpperCase();
  if (upper.startsWith('BTC')) {
    return { symbol: upper, tickSize: 0.1, stepSize: 0.001, minNotional: 10, quantityPrecision: 3, pricePrecision: 1 };
  }
  if (upper.startsWith('ETH')) {
    return { symbol: upper, tickSize: 0.01, stepSize: 0.001, minNotional: 10, quantityPrecision: 3, pricePrecision: 2 };
  }
  if (upper.startsWith('SOL') || upper.startsWith('BNB')) {
    return { symbol: upper, tickSize: 0.01, stepSize: 0.01, minNotional: 10, quantityPrecision: 2, pricePrecision: 2 };
  }
  return { symbol: upper, tickSize: 0.0001, stepSize: 0.1, minNotional: 10, quantityPrecision: 2, pricePrecision: 4 };
}
