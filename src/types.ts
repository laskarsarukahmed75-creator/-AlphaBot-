export type AssetSymbol = string;
export type Direction = 'BUY' | 'SELL';

export interface SymbolPrecision {
  symbol: string;
  tickSize: number;
  stepSize: number;
  minNotional: number;
  quantityPrecision: number;
  pricePrecision: number;
}

export interface Candle {
  timestamp: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  complete: boolean;
}

export interface AssetState {
  price: number;
  trend: 'BULLISH' | 'BEARISH' | 'NEUTRAL';
  htf_trend: 'BULLISH' | 'BEARISH' | 'NEUTRAL';
  volume_ratio: number;
  rsi: number;
  adx: number;
  volatility: number;
  news_sentiment: number;
  neutral_pattern: string;
  absorption_score: number;
  absorption_dir: string;
  oi_quadrant: string;
  funding_rate: number;
  ob_imbalance: number;
  cvd: number;
}

export interface ActiveTrade {
  id: number;
  asset: string;
  direction: Direction;
  entry: number;
  sl: number;
  tp: number;
  tp1: number;
  tp2: number;
  tp3: number;
  tp1_hit: boolean;
  tp2_hit: boolean;
  tp3_hit?: boolean;
  remaining_fraction: number;
  realized_pnl: number;
  entry_time: number;
  health: number;
  regime: string;
  source?: string;
  score?: number;
  signal_token?: string;
  quantity: number;
  entry_qty: number;
  remaining_qty: number;
  notional_usd: number;
  risk_usd: number;
  runner: boolean;
  status?: 'open' | 'closed';
  exit_price?: number;
  pnl?: number;
  close_time?: number;
  exit_reason?: string;
}

export interface PendingSignal {
  asset: string;
  direction: Direction;
  entry: number;
  score: number;
  confidence: string;
  regime: string;
  timestamp: number;
}

export interface ObservationRecord {
  asset: string;
  time: string;
  timestamp: number;
  price: number;
  direction: string;
  score: number;
  status: string;
  reason: string;
  breakdown: Record<string, unknown>;
}

export interface RejectedRecord {
  time: string;
  timestamp: number;
  asset: string;
  price: number;
  score: number;
  reason: string;
  gate: string;
  regime: string;
  status: string;
  direction: string;
}

export interface ImpulseScanResult {
  impulse: boolean;
  direction: Direction | null;
  kind: string;
  strength: number;
  range_atr: number;
  body_ratio: number;
  vol_ratio: number;
  breakout: boolean;
  thrust_atr: number;
  reason: string;
  tf: number;
  hi?: number;
  lo?: number;
  open?: number;
  close?: number;
  bar_ts?: number;
  ts?: number;
  stage?: string;
  bias?: number;
  counter?: boolean;
}

export interface MemoryState {
  first_launch_timestamp: number;
  total_run_seconds: number;
  total_signals_generated: number;
  accepted_signals_count: number;
  rejected_signals_count: number;
  total_trades_closed: number;
  total_wins: number;
  total_losses: number;
  total_pnl: number;
  gross_profit: number;
  gross_loss: number;
  consecutive_losses: number;
  mcb_until_ts: number;
  restart_count: number;
  daily_start_balance: number;
  daily_start_ts: number;
  weekly_start_balance: number;
  weekly_start_ts: number;
  daily_cb_until_ts: number;
  weekly_cb_until_ts: number;
  last_update: number;
}

export type SignalFeedStatus = 'LIVE ACTIVE' | 'TP1 HIT' | 'TP2 HIT' | 'TP3 WON' | 'SL HIT' | 'CLOSED';
export type SignalAlertEventType = 'OPEN' | 'TP1' | 'TP2' | 'TP3' | 'SL' | 'CLOSE';

export interface SignalFeedItem {
  signal_id: string;
  trade_id: number;
  asset: string;
  direction: Direction;
  source: string;
  regime: string;
  score: number;
  entry: number;
  sl: number;
  tp1: number;
  tp2: number;
  tp3: number;
  price_precision: number;
  status: SignalFeedStatus;
  exit_price?: number;
  exit_reason?: string;
  pnl?: number;
  fired_at: number;
  updated_at: number;
  last_event_id: string;
  last_event_type: SignalAlertEventType;
}

export interface SignalAlertEvent {
  event_id: string;
  signal_id: string;
  trade_id: number;
  event_type: SignalAlertEventType;
  asset: string;
  direction: Direction;
  source: string;
  score: number;
  price: number;
  entry: number;
  sl: number;
  tp1: number;
  tp2: number;
  tp3: number;
  price_precision: number;
  ts: number;
  message: string;
}

