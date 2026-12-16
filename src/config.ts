export interface ImpulseParams {
  range_mult: number;
  body_ratio: number;
  close_extreme: number;
  vol_mult: number;
  thrust_mult: number;
}

const envBool = (name: string, def: boolean): boolean => {
  const val = process.env[name];
  if (val === undefined) return def;
  return val.toLowerCase() === 'true';
};

const envFloat = (name: string, def: number): number => {
  const val = process.env[name];
  if (val === undefined || val === '') return def;
  const n = Number(val);
  return Number.isFinite(n) ? n : def;
};

const envInt = (name: string, def: number): number => {
  const val = process.env[name];
  if (val === undefined || val === '') return def;
  const n = parseInt(val, 10);
  return Number.isFinite(n) ? n : def;
};

function parseActiveAssets(raw: string | undefined): string[] {
  const parsed = (raw ?? 'BTCUSDT,ETHUSDT,SOLUSDT')
    .split(',')
    .map((s) => s.trim().toUpperCase())
    .filter((s) => s.length > 0);
  const unique = Array.from(new Set(parsed));
  return unique.length > 0 ? unique : ['BTCUSDT', 'ETHUSDT', 'SOLUSDT'];
}

function buildDisplayNames(assets: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const sym of assets) {
    if (sym.endsWith('USDT') && sym.length > 4) {
      out[sym] = `${sym.slice(0, -4)}/USDT`;
    } else if (sym.endsWith('USDC') && sym.length > 4) {
      out[sym] = `${sym.slice(0, -4)}/USDC`;
    } else if (sym.endsWith('USD') && sym.length > 3) {
      out[sym] = `${sym.slice(0, -3)}/USD`;
    } else {
      out[sym] = sym;
    }
  }
  return out;
}

const ACTIVE_ASSETS = parseActiveAssets(process.env.ACTIVE_ASSETS);

export const Config = {
  PORT: envInt('PORT', 3000),
  OWNER_NAME: 'Saruk Ahmed Laskar',
  VERSION: '11.0-PRO',
  ASSETS: ACTIVE_ASSETS,
  DISPLAY_NAMES: buildDisplayNames(ACTIVE_ASSETS),

  EXCHANGE_PROVIDER: (process.env.EXCHANGE_PROVIDER ?? 'binance').trim().toLowerCase(),
  EXCHANGE_API_KEY: process.env.EXCHANGE_API_KEY ?? '',
  EXCHANGE_API_SECRET: process.env.EXCHANGE_API_SECRET ?? '',
  REALTIME_WS_ENABLED: envBool('REALTIME_WS_ENABLED', true),

  MONGO_URI: process.env.MONGO_URI ?? '',
  MONGO_DB_NAME: process.env.MONGO_DB_NAME ?? 'crypto_bot_v10',

  MAX_CANDLES: 500,
  SCORE_REJECT: 48,
  SCORE_WATCH: 48,
  SCORE_VALID: 58,
  SCORE_HIGH: 68,
  SCORE_EXTREME: 78,
  MIN_SCORE_FOR_SIGNAL: 58,
  DEAD_ZONE_MIN_SCORE: envInt('DEAD_ZONE_MIN_SCORE', 68),
  BLOCK_DEAD_ZONE_FAST: envBool('BLOCK_DEAD_ZONE_FAST', true),
  CHOP_ADX_MIN: envFloat('CHOP_ADX_MIN', 18),

  MAX_SIGNALS_PER_DAY: 20,
  ASSET_COOLDOWN_HOURS: 0.75,

  MCB_MAX_CONSECUTIVE_LOSSES: 3,
  MCB_COOLDOWN_SECONDS: 6 * 3600,
  DAILY_LOSS_LIMIT_PCT: 2.0,
  WEEKLY_LOSS_LIMIT_PCT: 6.0,
  DAILY_LOSS_PAUSE_SECONDS: 12 * 3600,
  WEEKLY_LOSS_PAUSE_SECONDS: 48 * 3600,

  ACCOUNT_BALANCE_USD: envFloat('ACCOUNT_BALANCE_USD', 1000),
  RISK_PER_TRADE_PCT: 0.5,
  MAX_PORTFOLIO_HEAT_PCT: 3.0,
  MAX_LEVERAGE: 10.0,
  SLIPPAGE_PCT: 0.001,

  BACKTEST_SYMBOLS: ACTIVE_ASSETS,
  BACKTEST_INTERVAL: '15m',
  BACKTEST_LOOKBACK_DAYS: 365,
  BACKTEST_INITIAL_BALANCE: 1000.0,
  BACKTEST_WARMUP_BARS: 220,

  EXTREME_FUNDING_RATE: 0.0005,
  OB_BULL_IMBALANCE: 1.25,
  OB_BEAR_IMBALANCE: 0.8,
  ANCHOR_RETEST_TOLERANCE: 0.004,
  ABSORPTION_MIN_SCORE: 35,
  ABSORPTION_EXIT_SCORE: 80,
  ATR_NOISE_MULTIPLIER: 0.35,
  VOLUME_EXPANSION_RATIO: 1.4,
  PARABOLIC_RSI_THRESHOLD: 68,
  OVEREXTENSION_ATR_MULT: 2.2,

  REQUIRE_PATTERN_CONFIRMATION: envBool('REQUIRE_PATTERN_CONFIRMATION', false),
  DASHBOARD_TOKEN: process.env.DASHBOARD_TOKEN ?? '',

  FAST_TRACK_ENABLED: envBool('FAST_TRACK_ENABLED', true),
  FAST_ALLOW_COUNTER_TREND: envBool('FAST_ALLOW_COUNTER_TREND', false),
  FAST_REQUIRE_HTF_ALIGN: envBool('FAST_REQUIRE_HTF_ALIGN', true),
  FAST_ASSET_COOLDOWN_SECONDS: envInt('FAST_ASSET_COOLDOWN_SECONDS', 45 * 60),
  IMPULSE_BREAKOUT_LOOKBACK: 20,
  IMPULSE_THRUST_BARS: 4,
  IMPULSE_PARAMS: {
    300: { range_mult: 2.5, body_ratio: 0.62, close_extreme: 0.25, vol_mult: 1.8, thrust_mult: 3.4 },
    900: { range_mult: 1.6, body_ratio: 0.55, close_extreme: 0.3, vol_mult: 1.3, thrust_mult: 2.6 },
  } as Record<number, ImpulseParams>,
  IMPULSE_MIN_STRENGTH: 64.0,
  IMPULSE_COUNTER_TREND_MIN_STRENGTH: 82.0,
  IMPULSE_IMMEDIATE_MIN_STRENGTH: 70.0,
  IMPULSE_MAX_CHASE_ATR: 0.6,
  IMPULSE_EXHAUSTION_ATR: 4.0,
  IMPULSE_PULLBACK_MIN: 0.2,
  IMPULSE_PULLBACK_MAX: 0.55,
  IMPULSE_WINDOW_SECONDS: 4 * 3600,

  TRAIL_ATR_MULT: 2.2,
  TRAIL_ATR_MULT_TIGHT: 1.5,
  RUNNER_MAX_HOLD_SECONDS: 24 * 3600,

  CONFLUENCE_ENABLED: envBool('CONFLUENCE_ENABLED', true),
  CONFLUENCE_MIN_PASS: envInt('CONFLUENCE_MIN_PASS', 4),
  MAX_OPEN_TRADES: envInt('MAX_OPEN_TRADES', 2),
  MAX_TRADES_PER_ASSET: envInt('MAX_TRADES_PER_ASSET', 1),
  FIXED_SL_ONLY: envBool('FIXED_SL_ONLY', true),

  SL_MIN_PCT: envFloat('SL_MIN_PCT', 0.65),
  SL_MAX_PCT: envFloat('SL_MAX_PCT', 1.5),
  SL_WICK_BUFFER_ATR: envFloat('SL_WICK_BUFFER_ATR', 0.35),
  SL_WICK_BUFFER_MIN_PCT: envFloat('SL_WICK_BUFFER_MIN_PCT', 0.12),
  TP1_PCT: envFloat('TP1_PCT', 1.0),
  TP2_PCT: envFloat('TP2_PCT', 1.65),
  TP3_PCT: envFloat('TP3_PCT', 2.8),
  SL_PIVOT_LEFT: 2,
  SL_PIVOT_RIGHT: 2,
  SL_LOOKBACK_15M: 64,
  SL_LOOKBACK_5M: 72,
  SL_VP_LOOKBACK: 96,
  SL_VP_BINS: 40,

  AUTOPSY_ENABLED: envBool('AUTOPSY_ENABLED', true),
  AUTOPSY_MIN_SAMPLE: envInt('AUTOPSY_MIN_SAMPLE', 10),
  AUTOPSY_GAVE_BACK_R: envFloat('AUTOPSY_GAVE_BACK_R', 0.75),
  AUTOPSY_NO_FOLLOW_R: envFloat('AUTOPSY_NO_FOLLOW_R', 0.25),

  TELEGRAM_BOT_TOKEN: (process.env.TELEGRAM_BOT_TOKEN ?? '').trim(),
  TELEGRAM_CHAT_ID: (process.env.TELEGRAM_CHAT_ID ?? '').trim(),

  ADMIN_EMAIL: (process.env.ADMIN_EMAIL ?? '').trim().toLowerCase(),
  ADMIN_PASSWORD: process.env.ADMIN_PASSWORD ?? '',
  RAZORPAY_KEY_ID: (process.env.RAZORPAY_KEY_ID ?? '').trim(),
  RAZORPAY_KEY_SECRET: (process.env.RAZORPAY_KEY_SECRET ?? '').trim(),
  RAZORPAY_WEBHOOK_SECRET: (process.env.RAZORPAY_WEBHOOK_SECRET ?? '').trim(),
  SUBSCRIPTION_PRICE_INR: Math.max(1, envInt('SUBSCRIPTION_PRICE_INR', 999)),
};
