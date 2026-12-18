# =====================================================================
# app.py - AlphaBot v11.0 PRO
# =====================================================================
# v10 -> v11 (kyun signal nahi aata tha aur kyun loss hota tha, uske hisaab se):
#   FIXED  : Pattern-brain hard gate. Module na mile ya allow_* False ho to har signal REJECT hota tha.
#            Ab sirf bonus/penalty hai (hard gate sirf REQUIRE_PATTERN_CONFIRMATION=true par).
#   FIXED  : 15m+1h EMA-cross ka wait. Tez dump/pump mein EMA cross ghanto baad aata hai.
#            Ab price-vs-EMA + 1h close se "Fast Breakdown/Breakout" direction milti hai.
#   FIXED  : 5m verification bahut tight thi (entry drift 0.35 ATR, OB 0.55/1.85). Tez move = rejection.
#   FIXED  : Chop-zone rule volume expansion ke time bhi signal rok deta tha.
#   FIXED  : Asset cooldown 1h -> 30m, TP3 par poori position band hoti thi (bada trend kat jata tha).
#   FIXED  : log_rejected ke kai calls mein score_breakdown galat column mein jata tha.
#   FIXED  : Quantity pending se pehle fix hoti thi; ab final entry par recompute.
#   FIXED  : Dashboard par bina login Close/Reset (GET) chalta tha. Ab POST + DASHBOARD_TOKEN.
#   FIXED  : Single-thread dashboard server -> ThreadingHTTPServer.
#   NEW    : ImpulseMomentumEngine (5m + 15m): range/ATR, body, volume, breakout, thrust se move turant pakadta hai.
#            Entry: IMMEDIATE (chase limit ke andar) ya PULLBACK (0.20-0.55 retrace + trigger candle).
#   NEW    : Runner trailing (TP1 ke baad ATR trail), TP3 par band nahi, 24h tak chal sakta hai.
#   NEW    : Dashboard: Impulse Radar (kyun signal nahi), Signal Funnel (24h gate-wise rejections), /api/state.
#   NEW    : ImpulseBacktester + /backtest endpoint + CLI:  python app.py --backtest BTCUSDT 180
#   KEPT   : v10 ka OI 4-Quadrant, Funding, OB imbalance, Absorption, Circuit Breakers, Telegram, Mongo/SQLite.
#
# NOTE: Yeh trading signal software hai, profit ki guarantee nahi. Pehle paper-trade karein.
# =====================================================================

import math
from typing import List, Dict, Optional, Tuple, Any, Deque
import os
import time
import json
import logging
import threading
import queue
import requests
import sqlite3
import gc
import html
import hmac
import sys
import urllib.parse
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from collections import deque, defaultdict
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed, wait as futures_wait
try:
    from binance_guard import binance_get, guard as binance_guard      # Binance REST ki sajha rok (circuit breaker)
except Exception:                                                       # file na ho to bhi bot chale (bina rok ke)
    binance_guard = None

    def binance_get(url, session=None, **kwargs):
        return (session.get if session is not None else requests.get)(url, **kwargs)
import pytz
import websocket

try:
    from multi_oi_fetcher import MultiExchangeOIFetcher
    HAS_MULTI_OI = True
except ImportError:
    HAS_MULTI_OI = False

    class MultiExchangeOIFetcher:
        def __init__(self):
            self._cache = {}
            self._last_fetch = {}

        def fetch_composite_oi(self, asset: str) -> dict:
            now = time.time()
            if asset in self._cache and (now - self._last_fetch.get(asset, 0)) < 45:
                return self._cache[asset]
            result = {"binance": None, "bybit": None, "okx": None}
            try:
                r = binance_get(f"https://fapi.binance.com/fapi/v1/openInterest?symbol={asset}", timeout=4)
                if r.status_code == 200:
                    result["binance"] = float(r.json().get("openInterest", 0))
            except Exception:
                pass
            try:
                r2 = requests.get(
                    f"https://api.bybit.com/v5/market/open-interest?category=linear&symbol={asset}&intervalTime=5min&limit=1",
                    timeout=4
                )
                if r2.status_code == 200:
                    lst = r2.json().get("result", {}).get("list", [])
                    if lst:
                        result["bybit"] = float(lst[0].get("openInterest", 0))
            except Exception:
                pass
            self._cache[asset] = result
            self._last_fetch[asset] = now
            return result

try:
    from candle_xray_brain import AdvancedCandleXRay, WickPatternBrain
    HAS_XRAY_BRAIN = True
except ImportError:
    try:
        from candle_xray_brain_v2_2 import AdvancedCandleXRay, WickPatternBrain
        HAS_XRAY_BRAIN = True
    except ImportError:
        HAS_XRAY_BRAIN = False

try:
    from pymongo import MongoClient, ASCENDING, DESCENDING, UpdateOne
    HAS_PYMONGO = True
except ImportError:
    HAS_PYMONGO = False

# v13: Smart SL Brain - saara SL/TP yahin se (purana DynamicStopLoss / build_trade hata diya)
from smart_sl import SmartSLBrain, targets_from_pct

# v14: Trade Autopsy (sirf observe karta hai; import fail ho to bot chalta rahega)
try:
    from trade_autopsy import TradeAutopsy, parse_sl_from_logic
    HAS_AUTOPSY = True
except Exception as _ta_err:
    TradeAutopsy, parse_sl_from_logic = None, None
    HAS_AUTOPSY = False
    print(f"[WARN] trade_autopsy import failed: {_ta_err}")

# v12: Confluence gate (HTF + X-Ray + Volume Profile + CVD + OI). Import fail ho to bot crash nahi hota.
try:
    from confluence_gate import ConfluenceGate, HAS_VP, HAS_INST
    HAS_CONFLUENCE = True
except Exception as _cg_err:
    ConfluenceGate = None
    HAS_CONFLUENCE, HAS_VP, HAS_INST = False, False, False
    print(f"[WARN] confluence_gate import failed: {_cg_err}")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("AlphaBot-v11.0-PRO")
logger.info(f"Modules loaded | HAS_MULTI_OI={HAS_MULTI_OI} | HAS_XRAY_BRAIN={HAS_XRAY_BRAIN} | "
            f"HAS_CONFLUENCE={HAS_CONFLUENCE} | HAS_VP={HAS_VP} | HAS_INST={HAS_INST}")

class Config:
    TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
    ASSETS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    DISPLAY_NAMES = {"BTCUSDT": "BTC/USDT", "ETHUSDT": "ETH/USDT", "SOLUSDT": "SOL/USDT"}

    MONGO_URI = os.getenv("MONGO_URI", "")
    MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "crypto_bot_v10")
    RENDER_URL = os.getenv("RENDER_URL", "https://alphabot-76tj.onrender.com")
    DB_PATH = "trades_v10.db"
    MAX_CANDLES = 500
    # Lambi history (live engines se alag store): live hone se pehle itne din ka 15m/1h/4h data
    HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "90"))
    HISTORY_TIMEOUT_SEC = int(os.getenv("HISTORY_TIMEOUT_SEC", "150"))   # itna wait, baaki background me
    BINANCE_FUTURES_WS_URL = "wss://fstream.binance.com/ws"

    IST = pytz.timezone('Asia/Kolkata')

    # Scoring
    SCORE_REJECT = 45
    SCORE_WATCH = 45
    SCORE_VALID = 54
    SCORE_HIGH = 64
    SCORE_EXTREME = 75

    MIN_SCORE_FOR_SIGNAL = 54
    # SL / TP ab smart_sl.py se (neeche "Smart SL" Config block dekho)

    MAX_SIGNALS_PER_DAY = 20
    ASSET_COOLDOWN_HOURS = 0.5

    # MCB (consecutive loss based)
    MCB_MAX_CONSECUTIVE_LOSSES = 3
    MCB_COOLDOWN_SECONDS = 6 * 3600

    # Daily/Weekly loss circuit breaker
    DAILY_LOSS_LIMIT_PCT = 2.0
    WEEKLY_LOSS_LIMIT_PCT = 6.0
    DAILY_LOSS_PAUSE_SECONDS = 12 * 3600
    WEEKLY_LOSS_PAUSE_SECONDS = 48 * 3600

    # Position Sizing
    ACCOUNT_BALANCE_USD = float(os.getenv("ACCOUNT_BALANCE_USD", "1000"))
    RISK_PER_TRADE_PCT = 0.5
    MAX_PORTFOLIO_HEAT_PCT = 3.0
    MAX_LEVERAGE = 10.0

    # Slippage model
    SLIPPAGE_PCT = 0.001

    # Backtest config
    BACKTEST_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    BACKTEST_INTERVAL = "15m"
    BACKTEST_LOOKBACK_DAYS = 365
    BACKTEST_INITIAL_BALANCE = 1000.0

    # Funding & OrderBook
    EXTREME_FUNDING_RATE = 0.0005
    OB_BULL_IMBALANCE = 1.25
    OB_BEAR_IMBALANCE = 0.80
    FUNDING_POLL_SECONDS = 600

    # Correlation shield
    CORRELATION_BLOCK_MIN_OPEN = 2

    PENDING_VERIFICATION_CANDLES = 1
    VOLUME_DECAY_THRESHOLD = 0.55
    MAX_HOLD_TIME = 14400
    HEALTH_EMERGENCY_THRESHOLD = 55
    TRADE_HEALTH_STALE_MINUTES = 25
    WS_HEALTH_CHECK_TIMEOUT = 1800

    ANCHOR_RETEST_TOLERANCE = 0.004
    ABSORPTION_MIN_SCORE = 35
    CVD_ROC_MIN_NORM = float(os.getenv("CVD_ROC_MIN_NORM", "0.15"))
    CVD_ROC_WINDOW_SEC = int(os.getenv("CVD_ROC_WINDOW_SEC", "900"))
    ABSORPTION_EXIT_SCORE = 80
    REST_FALLBACK_INTERVAL = 30
    ATR_NOISE_MULTIPLIER = 0.30
    CVD_EXHAUSTION_PENALTY = 12
    VOLUME_EXPANSION_RATIO = 1.4
    PARABOLIC_RSI_THRESHOLD = 68
    OVEREXTENSION_ATR_MULT = 2.2

    CVD_PERSIST_SECONDS = 300
    REQUIRE_PATTERN_CONFIRMATION = os.getenv("REQUIRE_PATTERN_CONFIRMATION", "false").lower() == "true"

    # ------------------------------------------------------------------
    # v11 PRO settings (sab kuch environment variable se override ho sakta hai)
    # ------------------------------------------------------------------
    # Dashboard par Close / Reset buttons tabhi chalenge jab yeh token set ho
    DASHBOARD_TOKEN = os.getenv("DASHBOARD_TOKEN", "")

    # Impulse / Momentum Fast-Track (bade move ko jaldi pakadne wala engine)
    FAST_TRACK_ENABLED = os.getenv("FAST_TRACK_ENABLED", "true").lower() == "true"
    FAST_ASSET_COOLDOWN_SECONDS = int(os.getenv("FAST_ASSET_COOLDOWN_SECONDS", str(20 * 60)))
    IMPULSE_BREAKOUT_LOOKBACK = 20
    IMPULSE_THRUST_BARS = 4
    IMPULSE_PARAMS = {
        # range_mult: bar ki range >= X * ATR | body_ratio: body/range | close_extreme: close range ke
        # top/bottom X% mein | vol_mult: volume >= X * 20-bar average | thrust_mult: 4 bar ka net move >= X * ATR
        300: {"range_mult": 2.2, "body_ratio": 0.55, "close_extreme": 0.30, "vol_mult": 1.5, "thrust_mult": 3.0},
        900: {"range_mult": 1.6, "body_ratio": 0.55, "close_extreme": 0.30, "vol_mult": 1.3, "thrust_mult": 2.6},
    }
    IMPULSE_MIN_STRENGTH = 55.0
    IMPULSE_COUNTER_TREND_MIN_STRENGTH = 72.0
    IMPULSE_IMMEDIATE_MIN_STRENGTH = 62.0
    IMPULSE_MAX_CHASE_ATR = 0.7
    IMPULSE_EXHAUSTION_ATR = 4.5
    IMPULSE_PULLBACK_MIN = 0.20
    IMPULSE_PULLBACK_MAX = 0.55
    IMPULSE_WINDOW_SECONDS = 4 * 3600

    # Runner trailing (TP1 ke baad profit ko chalne dena)
    TRAIL_ATR_MULT = 2.2
    TRAIL_ATR_MULT_TIGHT = 1.5
    RUNNER_MAX_HOLD_SECONDS = 24 * 3600

    # 5m verification (pehle bahut tight tha, tez move mein signal maar deta tha)
    PENDING_DRIFT_ATR_MULT = 1.0
    PENDING_OB_MIN = 0.40
    PENDING_OB_MAX = 2.5

    BACKTEST_WARMUP_BARS = 220

    # ---------------- v12: Flow (CVD) / Confluence / Risk ----------------
    BINANCE_FUTURES_WS_MARKET_URL = os.getenv("BINANCE_FUTURES_WS_MARKET_URL", "wss://fstream.binance.com/market")
    CVD_FEED_STALE_SECONDS = float(os.getenv("CVD_FEED_STALE_SECONDS", "60"))
    CVD_FEED_MAX_AGE_SECONDS = float(os.getenv("CVD_FEED_MAX_AGE_SECONDS", "120"))
    CVD_REST_FALLBACK_AFTER_SECONDS = float(os.getenv("CVD_REST_FALLBACK_AFTER_SECONDS", "15"))
    CVD_WINDOW_MINUTES = int(os.getenv("CVD_WINDOW_MINUTES", "15"))
    CVD_DIV_MIN_PRICE_MOVE_PCT = float(os.getenv("CVD_DIV_MIN_PRICE_MOVE_PCT", "0.05"))
    CVD_DIV_MIN_IMBALANCE = float(os.getenv("CVD_DIV_MIN_IMBALANCE", "0.03"))
    CVD_CONFIRM_MIN_IMBALANCE = float(os.getenv("CVD_CONFIRM_MIN_IMBALANCE", "0.01"))
    CVD_REQUIRED = os.getenv("CVD_REQUIRED", "true").lower() == "true"

    CONFLUENCE_ENABLED = os.getenv("CONFLUENCE_ENABLED", "true").lower() == "true"
    CONFLUENCE_FAIL_CLOSED = os.getenv("CONFLUENCE_FAIL_CLOSED", "true").lower() == "true"
    CONFLUENCE_MIN_PASS = int(os.getenv("CONFLUENCE_MIN_PASS", "4"))
    CONFLUENCE_REVERSAL_MIN_PASS = int(os.getenv("CONFLUENCE_REVERSAL_MIN_PASS", "3"))
    HTF_MIN_EMA_SEP = float(os.getenv("HTF_MIN_EMA_SEP", "0.0005"))
    CHOP_ADX_MIN = float(os.getenv("CHOP_ADX_MIN", "18"))
    XRAY_MIN_CONVICTION = int(os.getenv("XRAY_MIN_CONVICTION", "40"))
    VP_TOLERANCE = float(os.getenv("VP_TOLERANCE", "0.003"))
    OI_MIN_CHANGE_PCT = float(os.getenv("OI_MIN_CHANGE_PCT", "0.01"))

    MAX_OPEN_TRADES = int(os.getenv("MAX_OPEN_TRADES", "2"))
    MAX_TRADES_PER_ASSET = int(os.getenv("MAX_TRADES_PER_ASSET", "1"))
    FIXED_SL_ONLY = os.getenv("FIXED_SL_ONLY", "true").lower() == "true"
    REVERSAL_EXIT_ENABLED = os.getenv("REVERSAL_EXIT_ENABLED", "true").lower() == "true"
    REVERSAL_ALERT_COOLDOWN_SECONDS = int(os.getenv("REVERSAL_ALERT_COOLDOWN_SECONDS", "900"))

    # ---------------- v13: Smart SL (smart_sl.py) - sab % mein ----------------
    SL_MIN_PCT = float(os.getenv("SL_MIN_PCT", "0.40"))
    SL_MAX_PCT = float(os.getenv("SL_MAX_PCT", "1.20"))
    SL_WICK_BUFFER_ATR = float(os.getenv("SL_WICK_BUFFER_ATR", "0.20"))
    SL_WICK_BUFFER_MIN_PCT = float(os.getenv("SL_WICK_BUFFER_MIN_PCT", "0.05"))
    TP1_PCT = float(os.getenv("TP1_PCT", "1.00"))
    TP2_PCT = float(os.getenv("TP2_PCT", "1.50"))
    TP3_PCT = float(os.getenv("TP3_PCT", "3.00"))

    # ---------------- Trailing TP/SL ladder (TP1 -> TP7) ----------------
    TRAIL_SL_ENABLED = os.getenv("TRAIL_SL_ENABLED", "true").lower() == "true"
    FINAL_TP_LEVEL = min(7, max(3, int(os.getenv("FINAL_TP_LEVEL", "7"))))   # is TP par trade band
    TP_EXT_STEP_PCT = float(os.getenv("TP_EXT_STEP_PCT", "1.0"))             # TP3 ke baad har level ka gap (% of entry)
    SL_FILL_AT_LEVEL = os.getenv("SL_FILL_AT_LEVEL", "true").lower() == "true"

    # ---------------- v14: Trade Autopsy (trade_autopsy.py) ----------------
    AUTOPSY_ENABLED = os.getenv("AUTOPSY_ENABLED", "true").lower() == "true"
    AUTOPSY_DB_PATH = os.getenv("AUTOPSY_DB_PATH", "trade_autopsy.db")
    AUTOPSY_POST_WINDOW_SEC = int(os.getenv("AUTOPSY_POST_WINDOW_SEC", "7200"))
    AUTOPSY_MIN_SAMPLE = int(os.getenv("AUTOPSY_MIN_SAMPLE", "10"))
    AUTOPSY_GAVE_BACK_R = float(os.getenv("AUTOPSY_GAVE_BACK_R", "0.75"))
    AUTOPSY_NO_FOLLOW_R = float(os.getenv("AUTOPSY_NO_FOLLOW_R", "0.25"))

def plan_log_text(entry, sl, tp1, tp2, tp3, source, anchor=""):
    """Log: trade ke SL/TP kis source se bane (SmartSL / fallback / DB) aur entry se kitne % door."""
    def pct(x):
        return abs(float(x) - float(entry)) / float(entry) * 100.0 if entry else 0.0
    anc = f" [{anchor}]" if anchor else ""
    return (f"src={source}{anc} | SL {pct(sl):.2f}% | TP1 {pct(tp1):.2f}% TP2 {pct(tp2):.2f}% TP3 {pct(tp3):.2f}%")


# =====================================================================
# TRADE MATH (close, TP booking aur dashboard sab isi se hisab karte hain)
# =====================================================================
TP1_BOOK_FRAC, TP2_BOOK_FRAC = 0.50, 0.30


def tp_price(trade, level: int) -> float:
    """TP1-TP3 signal wale; TP4+ TP3 se aage TP_EXT_STEP_PCT ke gap par."""
    entry = float(trade['entry'])
    if level <= 3:
        return float(trade.get(f'tp{level}') or trade.get('tp') or entry)
    sign = 1.0 if trade.get('direction', 'BUY') == 'BUY' else -1.0
    return tp_price(trade, 3) + sign * (level - 3) * entry * Config.TP_EXT_STEP_PCT / 100.0


def locked_sl(trade, level: int) -> float:
    """TP1 -> entry + cost (safe lock), TP2 -> TP1, TP3 -> TP2 ... SL sirf profit ki taraf khisakta hai."""
    sl = float(trade['sl'])
    if not Config.TRAIL_SL_ENABLED or level < 1:
        return sl
    entry = float(trade['entry'])
    buy = trade.get('direction', 'BUY') == 'BUY'
    if level == 1:
        new_sl = entry * (1 + Config.SLIPPAGE_PCT) if buy else entry * (1 - Config.SLIPPAGE_PCT)
    else:
        new_sl = tp_price(trade, level - 1)
    return max(sl, new_sl) if buy else min(sl, new_sl)


def trade_pnl(trade, exit_price: float, qty: float = None) -> Tuple[float, float]:
    """(booked_pnl, total_pnl agar baaki qty exit_price par band ho). Slippage har hisse par ek baar."""
    entry = float(trade.get('entry', 0) or 0)
    if qty is None:
        qty = float(trade.get('quantity', 0) or 0)
    sign = 1.0 if trade.get('direction', 'BUY') == 'BUY' else -1.0
    cost = abs(entry) * Config.SLIPPAGE_PCT
    booked, remaining = 0.0, 1.0
    for hit, level, frac in (('tp1_hit', 1, TP1_BOOK_FRAC), ('tp2_hit', 2, TP2_BOOK_FRAC)):
        if trade.get(hit):
            booked += frac * qty * (sign * (tp_price(trade, level) - entry) - cost)
            remaining -= frac
    return booked, booked + remaining * qty * (sign * (exit_price - entry) - cost)


# =====================================================================
# DATA VALIDATION
# =====================================================================
class DataValidator:
    @staticmethod
    def validate_price(price):
        try:
            return isinstance(price, (int, float)) and price > 0 and math.isfinite(price)
        except Exception:
            return False

    @staticmethod
    def validate_volume(volume):
        try:
            return isinstance(volume, (int, float)) and volume >= 0 and math.isfinite(volume)
        except Exception:
            return False

    @staticmethod
    def validate_candle(candle):
        if not candle:
            return False
        try:
            return (DataValidator.validate_price(candle.get("open")) and
                    DataValidator.validate_price(candle.get("high")) and
                    DataValidator.validate_price(candle.get("low")) and
                    DataValidator.validate_price(candle.get("close")) and
                    candle["high"] >= max(candle["open"], candle["close"]) and
                    candle["low"] <= min(candle["open"], candle["close"]) and
                    candle["low"] <= candle["high"] and
                    DataValidator.validate_volume(candle.get("volume")))
        except Exception:
            return False


# =====================================================================
# DATABASE LAYERS (MongoDB + SQLite)
# =====================================================================
# =====================================================================
# KLINE FETCH (multi-endpoint) - Binance REST ban/418 par bhi history mil sake
# =====================================================================
_KLINE_ENDPOINTS = (
    "https://api.binance.com/api/v3/klines",
    "https://data-api.binance.vision/api/v3/klines",
    "https://api1.binance.com/api/v3/klines",
)
_BINANCE_INTERVAL = {60: "1m", 300: "5m", 900: "15m", 3600: "1h", 14400: "4h"}
_BYBIT_INTERVAL = {60: "1", 300: "5", 900: "15", 3600: "60", 14400: "240"}
_kline_blocked_until = {}


def fetch_klines_multi(asset, tf, limit=300, end_ms=None, only_src=None):
    """(candles, source). Sirf CLOSED candles (purani -> nayi). Pehle Binance endpoints, phir Bybit.
    Har failure status code ke saath log hota hai. Sab fail ho to ([], None)."""
    now = time.time()
    interval = _BINANCE_INTERVAL[tf]

    def _closed(ts):
        return ts + tf <= now

    for url in _KLINE_ENDPOINTS:
        host = url.split("/")[2]
        if only_src == "bybit":
            break
        if now < _kline_blocked_until.get(url, 0):
            continue
        try:
            _p = {"symbol": asset, "interval": interval, "limit": limit}
            if end_ms:
                _p["endTime"] = int(end_ms)
            r = binance_get(url, params=_p, timeout=15)
        except Exception as e:
            logger.warning(f"Kline REST error ({host}) {asset} {interval}: {e}")
            continue
        if getattr(r, "circuit_open", False):      # sajha rok khuli: baaki Binance hosts bhi band
            break
        if r.status_code == 200:
            out = []
            for d in r.json():
                ts = d[0] // 1000
                if _closed(ts):
                    out.append({"timestamp": ts, "open": float(d[1]), "high": float(d[2]), "low": float(d[3]),
                                "close": float(d[4]), "volume": float(d[5]), "complete": True})
            if out:
                return out, host
            if end_ms:                      # peeche ke page me khali = history khatam
                return [], host
        else:
            if r.status_code in (418, 429, 451, 403):
                _kline_blocked_until[url] = now + 600
            logger.warning(f"Kline REST HTTP {r.status_code} ({host}) {asset} {interval}")

    if only_src == "binance":
        return [], None
    # Bybit: rate-limit par HTTP 200 + retCode != 0 + khali list aa sakti hai - isliye retCode check + retry
    for attempt in range(3):
        try:
            _bp = {"category": "linear", "symbol": asset, "interval": _BYBIT_INTERVAL[tf], "limit": limit}
            if end_ms:
                _bp["end"] = int(end_ms)
            r = requests.get("https://api.bybit.com/v5/market/kline", params=_bp, timeout=15)
            if r.status_code != 200:
                logger.warning(f"Kline REST HTTP {r.status_code} (bybit) {asset} {interval} (try {attempt + 1})")
                if r.status_code in (403, 429):
                    time.sleep(2.0 * (attempt + 1))
                    continue
                break
            js = r.json()
            if js.get("retCode", 0) != 0:
                logger.warning(f"Bybit kline retCode={js.get('retCode')} {js.get('retMsg')} "
                               f"{asset} {interval} (try {attempt + 1})")
                time.sleep(1.5 * (attempt + 1))
                continue
            rows = ((js.get("result") or {}).get("list")) or []
            out = []
            for d in reversed(rows):                      # Bybit newest-first deta hai
                ts = int(d[0]) // 1000
                if _closed(ts):
                    out.append({"timestamp": ts, "open": float(d[1]), "high": float(d[2]), "low": float(d[3]),
                                "close": float(d[4]), "volume": float(d[5]), "complete": True})
            if out:
                return out, "bybit"
            if end_ms:                      # peeche ke page me khali = history khatam, retry bekaar
                return [], "bybit"
            logger.warning(f"Bybit kline empty for {asset} {interval} (try {attempt + 1})")
            time.sleep(1.5 * (attempt + 1))
        except Exception as e:
            logger.warning(f"Kline REST error (bybit) {asset} {interval} (try {attempt + 1}): {e}")
            time.sleep(1.5 * (attempt + 1))
    return [], None


def _src_name(host):
    return "binance" if host and "binance" in host else (host or None)


def fetch_klines_history(asset, tf, need, end_ms=None, stop_ts=None, only_src=None, page=1000):
    """(candles, source). `end_ms` se peeche ki taraf page-by-page (1000/page) CLOSED candles.
    stop_ts: jab sabse purani candle <= stop_ts ho jaye ruk jao (delta sync). only_src: "binance"/"bybit" -
    series ka source mix na ho. Har candle par c["source"] laga hota hai."""
    got_all, src = {}, None
    for _ in range(need // page + 4):
        got, s_ = fetch_klines_multi(asset, tf, page, end_ms, only_src)
        if not got:
            break
        src = src or _src_name(s_)
        for c in got:
            got_all[c["timestamp"]] = c
        if len(got_all) >= need:
            break
        oldest = got[0]["timestamp"]
        if stop_ts is not None and oldest <= stop_ts:
            break
        new_end = oldest * 1000 - 1
        if end_ms is not None and new_end >= end_ms:
            break
        end_ms = new_end
        if len(got) < page * 0.5:          # exchange ke paas isse purani history nahi
            break
        time.sleep(0.3)                    # rate-limit se bachav
    out = [got_all[k] for k in sorted(got_all)]
    if stop_ts is None:
        out = out[-need:]
    else:
        out = [c for c in out if c["timestamp"] >= stop_ts]
    for c in out:
        c["source"] = src
    return out, src


class MongoDatabase:
    def __init__(self):
        if not HAS_PYMONGO or not Config.MONGO_URI:
            self.client = None
            self.db = None
            logger.warning("MongoDB not configured; SQLite-only mode.")
            return
        try:
            self.client = MongoClient(Config.MONGO_URI, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)
            self.client.admin.command('ping')
            self.db = self.client[Config.MONGO_DB_NAME]
            self._create_indexes()
            logger.info("✅ MongoDB connected")
        except Exception as e:
            logger.warning(f"MongoDB connection failed: {e}")
            self.client = None
            self.db = None

    def _create_indexes(self):
        if self.db is None:
            return
        try:
            self.db.candles.create_index([("asset", 1), ("timeframe", 1), ("timestamp", 1)], unique=True)
            self.db.trades.create_index([("id", 1)], unique=True)
            self.db.trades.create_index([("status", 1)])
            self.db.observations.create_index([("asset", 1), ("timestamp", -1)])
            self.db.cvd_state.create_index([("symbol", 1)], unique=True)
            self.db.oi_history.create_index([("symbol", 1)], unique=True)
        except Exception:
            pass
        try:
            self.db.candle_history.create_index([("asset", 1), ("timeframe", 1), ("timestamp", 1)], unique=True)
        except Exception:
            pass

    def save_candle(self, asset, timeframe, candle):
        if self.db is None:
            return
        try:
            doc = {**candle, "asset": asset, "timeframe": timeframe}
            self.db.candles.update_one(
                {"asset": asset, "timeframe": timeframe, "timestamp": candle["timestamp"]},
                {"$set": doc}, upsert=True
            )
        except Exception:
            pass

    def load_candles(self, asset, timeframe, limit=400):
        if self.db is None:
            return []
        try:
            cursor = (self.db.candles.find({"asset": asset, "timeframe": timeframe}, {"_id": 0})
                      .sort("timestamp", -1).limit(limit))
            candles = list(cursor)
            candles.reverse()
            return candles
        except Exception:
            return []

    def save_trade_backup(self, trade_data):
        if self.db is None:
            return
        try:
            doc = dict(trade_data)
            doc.pop("_id", None)
            self.db.trades.replace_one({"id": doc["id"]}, doc, upsert=True)
        except Exception:
            pass

    def update_trade_fields(self, trade_id, updates: dict):
        if self.db is None:
            return
        try:
            self.db.trades.update_one({"id": trade_id}, {"$set": updates})
        except Exception:
            pass

    def close_trade_mongo(self, trade_id, exit_price, pnl, exit_reason):
        if self.db is None:
            return
        try:
            self.db.trades.update_one({"id": trade_id}, {"$set": {
                "status": "closed",
                "exit_price": exit_price,
                "pnl": pnl,
                "close_time": int(time.time()),
                "exit_reason": exit_reason
            }})
        except Exception:
            pass

    def get_gross_pnl(self):
        """(gross_profit, gross_loss) poori Mongo history se; data na ho to None."""
        if self.db is None:
            return None
        try:
            gp = gl = 0.0
            found = False
            for t in self.db.trades.find({}, {"_id": 0, "status": 1, "pnl": 1, "booked_pnl": 1}):
                v = t.get("pnl") if t.get("status") == "closed" else t.get("booked_pnl")
                if not v:
                    continue
                found = True
                if v > 0:
                    gp += float(v)
                else:
                    gl += abs(float(v))
            return (gp, gl) if found else None
        except Exception:
            return None

    def get_open_trades(self):
        if self.db is None:
            return []
        try:
            return list(self.db.trades.find({"status": "open"}, {"_id": 0}))
        except Exception:
            return []

    def save_observation(self, obs):
        if self.db is None:
            return
        try:
            self.db.observations.insert_one(dict(obs))
        except Exception:
            pass

    def save_cvd_state(self, symbol: str, cvd_value: float):
        if self.db is None:
            return
        try:
            self.db.cvd_state.update_one(
                {"symbol": symbol},
                {"$set": {"symbol": symbol, "cvd": cvd_value, "ts": int(time.time())}},
                upsert=True
            )
        except Exception:
            pass

    # ---- Lambi candle history (delta sync) : collection `candle_history`, unique (asset, timeframe, timestamp) ----
    def load_candle_history(self, asset, timeframe, since_ts):
        """Sorted (purani->nayi) candles, timestamp >= since_ts. Har doc me 'source'. Mongo na ho to []."""
        if self.db is None:
            return []
        try:
            cur = (self.db.candle_history.find(
                {"asset": asset, "timeframe": timeframe, "timestamp": {"$gte": int(since_ts)}}, {"_id": 0})
                .sort("timestamp", 1))
            return [{"timestamp": int(d["timestamp"]), "open": d["open"], "high": d["high"], "low": d["low"],
                     "close": d["close"], "volume": d["volume"], "complete": True, "source": d.get("source")}
                    for d in cur]
        except Exception as e:
            logger.warning(f"candle_history load error {asset} {timeframe}: {e}")
            return []

    def save_candle_history(self, asset, timeframe, candles):
        """Upsert (naye + pichhli 2 candle ka correction). Chunks me bulk_write."""
        if self.db is None or not candles:
            return
        try:
            ops = [UpdateOne(
                {"asset": asset, "timeframe": timeframe, "timestamp": c["timestamp"]},
                {"$set": {"asset": asset, "timeframe": timeframe, "timestamp": c["timestamp"],
                          "open": c["open"], "high": c["high"], "low": c["low"], "close": c["close"],
                          "volume": c["volume"], "source": c.get("source")}},
                upsert=True) for c in candles]
            for i in range(0, len(ops), 1000):
                self.db.candle_history.bulk_write(ops[i:i + 1000], ordered=False)
        except Exception as e:
            logger.warning(f"candle_history save error {asset} {timeframe}: {e}")

    def log_candle_history_report(self):
        """Startup par: candle_history me kitne docs, kis series me kitne, aur koi TTL index hai ya nahi."""
        if self.db is None:
            logger.info("🗄️ candle_history: Mongo connected nahi - report skip")
            return
        try:
            col = self.db.candle_history
            total = col.count_documents({})
            series = []
            for d in col.aggregate([{"$group": {"_id": {"a": "$asset", "t": "$timeframe"}, "n": {"$sum": 1},
                                                "mn": {"$min": "$timestamp"}, "mx": {"$max": "$timestamp"}}},
                                    {"$sort": {"_id.a": 1, "_id.t": 1}}]):
                iv = _BINANCE_INTERVAL.get(d["_id"]["t"], d["_id"]["t"])
                days = (d["mx"] - d["mn"]) / 86400.0
                series.append(f"{d['_id']['a']}/{iv}={d['n']} ({days:.1f}d)")
            idx = col.index_information()
            ttl = {name: info.get("expireAfterSeconds") for name, info in idx.items()
                   if info.get("expireAfterSeconds") is not None}
            logger.info(f"🗄️ candle_history: {total} docs | {', '.join(series) or 'khali'} | "
                        f"indexes: {', '.join(idx.keys())} | TTL index: {ttl or 'koi nahi'}")
            if ttl:
                logger.warning(
                    f"⚠️ candle_history par TTL index mila {ttl}. Hamare docs me koi Date field nahi, isliye TTL inhe "
                    f"delete nahi kar sakta, par hatana ho to Mongo shell me: "
                    f"db.candle_history.dropIndex('{next(iter(ttl))}')")
        except Exception as e:
            logger.warning(f"candle_history report error: {e}")

    def prune_candle_history(self, asset, timeframe, before_ts):
        if self.db is None:
            return
        try:
            self.db.candle_history.delete_many(
                {"asset": asset, "timeframe": timeframe, "timestamp": {"$lt": int(before_ts)}})
        except Exception:
            pass

    def save_oi_history(self, symbol: str, points, src: str):
        """points = [[ts, oi], ...] (latest 12). Restart ke baad OI warm-up skip karne ke liye."""
        if self.db is None:
            return
        try:
            self.db.oi_history.update_one(
                {"symbol": symbol},
                {"$set": {"symbol": symbol, "points": points, "src": src, "ts": int(time.time())}},
                upsert=True
            )
        except Exception:
            pass

    def load_oi_history(self, symbol: str, max_age: int = 900):
        """([(ts, oi), ...], src) - sirf max_age sec se taaza points; warna ([], None)."""
        if self.db is None:
            return [], None
        try:
            doc = self.db.oi_history.find_one({"symbol": symbol})
            if doc:
                cutoff = time.time() - max_age
                pts = [(float(t), float(v)) for t, v in doc.get("points", []) if float(t) >= cutoff and float(v) > 0]
                return pts, doc.get("src")
        except Exception:
            pass
        return [], None

    def load_cvd_state(self, symbol: str) -> float:
        if self.db is None:
            return 0.0
        try:
            doc = self.db.cvd_state.find_one({"symbol": symbol})
            if doc:
                return float(doc.get("cvd", 0.0))
        except Exception:
            pass
        return 0.0


class TradeDatabase:
    def __init__(self):
        self.local = threading.local()
        self._create_tables()

    def _get_conn(self):
        if not hasattr(self.local, 'conn'):
            self.local.conn = sqlite3.connect(Config.DB_PATH, timeout=15.0, check_same_thread=False)
            self.local.conn.row_factory = sqlite3.Row
            try:
                self.local.conn.execute("PRAGMA journal_mode=WAL;")
                self.local.conn.execute("PRAGMA synchronous=NORMAL;")
            except Exception:
                pass
        return self.local.conn

    def _create_tables(self):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute('''CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY,
                asset TEXT, direction TEXT,
                entry REAL, stop_loss REAL, take_profit REAL,
                tp1 REAL, tp2 REAL, tp3 REAL,
                tp1_hit INTEGER DEFAULT 0, tp2_hit INTEGER DEFAULT 0,
                score INTEGER, confidence TEXT, patterns TEXT, logic TEXT,
                timestamp INTEGER, status TEXT DEFAULT 'open',
                exit_price REAL, pnl REAL, close_time INTEGER,
                volatility REAL, market_regime TEXT, htf_trend TEXT, news_score REAL,
                entry_time INTEGER, exit_reason TEXT,
                session TEXT, sqs_score INTEGER, pattern_name TEXT,
                regime TEXT, dynamic_min_sqs INTEGER,
                signal_type TEXT DEFAULT 'V10_INST',
                signal_token TEXT,
                score_breakdown TEXT,
                quantity REAL DEFAULT 0.0,
                risk_usd REAL DEFAULT 0.0
            )''')
            for col_sql in [
                "ALTER TABLE trades ADD COLUMN tp1 REAL",
                "ALTER TABLE trades ADD COLUMN tp2 REAL",
                "ALTER TABLE trades ADD COLUMN tp3 REAL",
                "ALTER TABLE trades ADD COLUMN tp1_hit INTEGER DEFAULT 0",
                "ALTER TABLE trades ADD COLUMN tp2_hit INTEGER DEFAULT 0",
                "ALTER TABLE trades ADD COLUMN quantity REAL DEFAULT 0.0",
                "ALTER TABLE trades ADD COLUMN risk_usd REAL DEFAULT 0.0",
                "ALTER TABLE trades ADD COLUMN tp_level INTEGER DEFAULT 0",
                "ALTER TABLE trades ADD COLUMN booked_pnl REAL DEFAULT 0.0"
            ]:
                try:
                    cur.execute(col_sql)
                except sqlite3.OperationalError:
                    pass

            cur.execute('''CREATE TABLE IF NOT EXISTS rejected_signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                asset TEXT, price REAL, score INTEGER, reason TEXT,
                timestamp INTEGER, volatility REAL, market_regime TEXT,
                gate_name TEXT, regime TEXT,
                score_breakdown TEXT,
                status TEXT,
                direction TEXT,
                candidate_timestamp INTEGER
            )''')

            cur.execute('''CREATE TABLE IF NOT EXISTS signal_observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                asset TEXT, timestamp INTEGER, direction TEXT,
                score INTEGER, status TEXT, reason TEXT,
                breakdown TEXT, price REAL, volatility REAL
            )''')

            cur.execute('''CREATE TABLE IF NOT EXISTS global_bot_memory (
                id INTEGER PRIMARY KEY CHECK (id=1),
                first_launch_timestamp INTEGER,
                total_run_seconds INTEGER,
                total_signals_generated INTEGER,
                accepted_signals_count INTEGER,
                rejected_signals_count INTEGER,
                total_trades_closed INTEGER,
                total_wins INTEGER,
                total_losses INTEGER,
                total_pnl REAL,
                consecutive_losses INTEGER DEFAULT 0,
                mcb_until_ts INTEGER DEFAULT 0,
                restart_count INTEGER DEFAULT 0,
                daily_start_balance REAL DEFAULT 0.0,
                daily_start_ts INTEGER DEFAULT 0,
                weekly_start_balance REAL DEFAULT 0.0,
                weekly_start_ts INTEGER DEFAULT 0,
                daily_cb_until_ts INTEGER DEFAULT 0,
                weekly_cb_until_ts INTEGER DEFAULT 0,
                last_update INTEGER
            )''')
            for col_sql in [
                "ALTER TABLE global_bot_memory ADD COLUMN consecutive_losses INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN mcb_until_ts INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN restart_count INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN daily_start_balance REAL DEFAULT 0.0",
                "ALTER TABLE global_bot_memory ADD COLUMN daily_start_ts INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN weekly_start_balance REAL DEFAULT 0.0",
                "ALTER TABLE global_bot_memory ADD COLUMN weekly_start_ts INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN daily_cb_until_ts INTEGER DEFAULT 0",
                "ALTER TABLE global_bot_memory ADD COLUMN weekly_cb_until_ts INTEGER DEFAULT 0"
            ]:
                try:
                    cur.execute(col_sql)
                except sqlite3.OperationalError:
                    pass

            cur.execute('''INSERT OR IGNORE INTO global_bot_memory 
                (id, first_launch_timestamp, total_run_seconds, total_signals_generated,
                 accepted_signals_count, rejected_signals_count, total_trades_closed,
                 total_wins, total_losses, total_pnl, consecutive_losses, mcb_until_ts,
                 restart_count, daily_start_balance, daily_start_ts,
                 weekly_start_balance, weekly_start_ts,
                 daily_cb_until_ts, weekly_cb_until_ts, last_update)
                VALUES (1, strftime('%s','now'), 0, 0, 0, 0, 0, 0, 0, 0.0, 0, 0, 0,
                        0.0, 0, 0.0, 0, 0, 0, strftime('%s','now'))''')
            conn.commit()
        finally:
            cur.close()

    def get_memory_state(self):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute("SELECT * FROM global_bot_memory WHERE id=1")
            row = cur.fetchone()
            return dict(row) if row else None
        finally:
            cur.close()

    def update_memory_state(self, updates: dict):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            set_clause = ", ".join([f"{k}=?" for k in updates.keys()])
            values = list(updates.values())
            cur.execute(f"UPDATE global_bot_memory SET {set_clause} WHERE id=1", values)
            conn.commit()
        except Exception:
            pass
        finally:
            cur.close()

    def generate_trade_id(self):
        return int(time.time() * 1000)

    def log_trade(self, trade_id, asset, direction, entry, sl, tp1, tp2, tp3, score, confidence,
                  patterns, logic, volatility, regime, htf_trend, news_score, session, sqs_score,
                  pattern_name, dynamic_min_sqs, quantity=0.0, risk_usd=0.0,
                  signal_type="V10_INST", signal_token=None, score_breakdown=""):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute('''INSERT OR REPLACE INTO trades 
                (id, asset, direction, entry, stop_loss, take_profit, tp1, tp2, tp3, tp1_hit, tp2_hit,
                 score, confidence, patterns, logic, timestamp, volatility, market_regime, htf_trend,
                 news_score, entry_time, status, session, sqs_score, pattern_name, regime,
                 dynamic_min_sqs, signal_type, signal_token, score_breakdown, quantity, risk_usd)
                VALUES (?,?,?,?,?,?,?,?,?,0,0,?,?,?,?,?,?,?,?,?,?,'open',?,?,?,?,?,?,?,?,?,?)''',
                (trade_id, asset, direction, entry, sl, tp3, tp1, tp2, tp3,
                 score, confidence, json.dumps(patterns), logic, int(time.time()), volatility,
                 regime, htf_trend, news_score, int(time.time()), session, sqs_score,
                 pattern_name, regime, dynamic_min_sqs, signal_type, signal_token,
                 score_breakdown, quantity, risk_usd))
            conn.commit()
            return trade_id
        finally:
            cur.close()

    def update_trade_sqlite(self, trade_id, updates: dict):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            set_clause = ", ".join([f"{k}=?" for k in updates.keys()])
            vals = list(updates.values()) + [trade_id]
            cur.execute(f"UPDATE trades SET {set_clause} WHERE id=?", vals)
            conn.commit()
        except Exception:
            pass
        finally:
            cur.close()

    def get_open_trades_sqlite(self):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute("SELECT * FROM trades WHERE status='open'")
            return [dict(r) for r in cur.fetchall()]
        finally:
            cur.close()

    def log_rejected(self, asset, price, score, reason, volatility, regime, gate_name="", dynamic_regime="",
                     score_breakdown="", status="REJECTED", direction="", candidate_ts=None):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute('''INSERT INTO rejected_signals 
                (asset, price, score, reason, timestamp, volatility, market_regime, gate_name, regime, score_breakdown, status, direction, candidate_timestamp)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (asset, price, score, reason, int(time.time()), volatility, regime, gate_name, dynamic_regime,
                 score_breakdown, status, direction, candidate_ts or int(time.time())))
            conn.commit()
        finally:
            cur.close()

    def log_observation(self, asset, price, direction, score, status, reason, breakdown, volatility):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute('''INSERT INTO signal_observations 
                (asset, timestamp, direction, score, status, reason, breakdown, price, volatility)
                VALUES (?,?,?,?,?,?,?,?,?)''',
                (asset, int(time.time()), direction, score, status, reason, json.dumps(breakdown), price, volatility))
            conn.commit()
        finally:
            cur.close()

    def close_trade(self, trade_id, exit_price, pnl, exit_reason=""):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute('''UPDATE trades SET status='closed', exit_price=?, pnl=?, close_time=?, exit_reason=?
                WHERE id=?''', (exit_price, pnl, int(time.time()), exit_reason, trade_id))
            conn.commit()
        finally:
            cur.close()

    def get_performance_metrics(self, mem_fallback: dict = None):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM trades WHERE status='closed' AND pnl IS NOT NULL")
            total = cur.fetchone()[0] or 0
            cur.execute("SELECT COUNT(*) FROM trades WHERE status='closed' AND pnl > 0")
            wins = cur.fetchone()[0] or 0
            cur.execute("SELECT SUM(pnl) FROM trades WHERE status='closed' AND pnl > 0")
            gross_profit = cur.fetchone()[0] or 0.0
            cur.execute("SELECT SUM(pnl) FROM trades WHERE status='closed' AND pnl < 0")
            gross_loss = abs(cur.fetchone()[0] or 0.0)
            # Open trades ka TP1/TP2 par book ho chuka profit/loss
            cur.execute("SELECT SUM(booked_pnl) FROM trades WHERE status='open' AND booked_pnl > 0")
            open_profit = cur.fetchone()[0] or 0.0
            cur.execute("SELECT SUM(booked_pnl) FROM trades WHERE status='open' AND booked_pnl < 0")
            open_loss = abs(cur.fetchone()[0] or 0.0)
            gross_profit += open_profit
            gross_loss += open_loss

            if total == 0 and not (open_profit or open_loss):
                fb = mem_fallback or {}
                fb_closed = int(fb.get("total_trades_closed", 0) or 0)
                fb_wins = int(fb.get("total_wins", 0) or 0)
                fb_losses = int(fb.get("total_losses", 0) or 0)
                fb_wr = (fb_wins / fb_closed) if fb_closed > 0 else 0.0
                return {
                    "total_trades": fb_closed,
                    "winning_trades": fb_wins,
                    "losing_trades": fb_losses if fb_losses else max(0, fb_closed - fb_wins),
                    "win_rate": fb_wr,
                    "profit_factor": 0.0,
                    "total_pnl": float(fb.get("total_pnl", 0.0)),
                    "gross_profit": 0.0, "gross_loss": 0.0,
                    "note": "No closed trades yet in SQLite; using memory counters only."
                }

            total_pnl = gross_profit - gross_loss
            win_rate = wins / total if total else 0.0
            profit_factor = gross_profit / gross_loss if gross_loss > 0 else (gross_profit if gross_profit > 0 else 0.0)
            return {
                "total_trades": total,
                "winning_trades": wins,
                "losing_trades": total - wins,
                "win_rate": win_rate,
                "profit_factor": profit_factor,
                "total_pnl": total_pnl,
                "gross_profit": gross_profit,
                "gross_loss": gross_loss
            }
        finally:
            cur.close()

    def get_recent_signal_timestamps(self, seconds=86400):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cutoff = int(time.time() - seconds)
            cur.execute("SELECT timestamp FROM trades WHERE timestamp >= ?", (cutoff,))
            return [row[0] for row in cur.fetchall()]
        finally:
            cur.close()

    def get_recent_observations(self, limit=25):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            cur.execute("SELECT asset, datetime(timestamp, 'unixepoch') as time, price, direction, score, status, reason FROM signal_observations ORDER BY timestamp DESC LIMIT ?", (limit,))
            return [dict(r) for r in cur.fetchall()]
        except Exception:
            return []
        finally:
            cur.close()

    def get_rejection_funnel(self, hours: int = 24, limit: int = 12) -> dict:
        """Pichhle X ghante mein signals kis gate/reason par ruke: 'bot kyun chup hai' ka seedha jawab."""
        conn = self._get_conn()
        cur = conn.cursor()
        since = int(time.time()) - hours * 3600
        try:
            cur.execute(
                "SELECT COALESCE(NULLIF(gate_name,''),'Engine'), COUNT(*) FROM rejected_signals "
                "WHERE timestamp >= ? GROUP BY 1 ORDER BY 2 DESC LIMIT ?", (since, limit))
            gates = [{"gate": r[0], "count": r[1]} for r in cur.fetchall()]
            cur.execute(
                "SELECT substr(reason,1,52), COUNT(*) FROM rejected_signals "
                "WHERE timestamp >= ? GROUP BY 1 ORDER BY 2 DESC LIMIT ?", (since, limit))
            reasons = [{"reason": r[0], "count": r[1]} for r in cur.fetchall()]
            return {"hours": hours, "gates": gates, "reasons": reasons}
        except Exception as e:
            return {"hours": hours, "gates": [], "reasons": [], "error": str(e)}
        finally:
            cur.close()

    def get_attribution_stats(self):
        conn = self._get_conn()
        cur = conn.cursor()
        try:
            result = {"by_regime": {}, "by_session": {}, "by_tier": {}, "by_asset": {}}

            cur.execute("""SELECT regime, COUNT(*), SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END), SUM(pnl)
                           FROM trades WHERE status='closed' AND pnl IS NOT NULL GROUP BY regime""")
            for r in cur.fetchall():
                result["by_regime"][r[0] or "UNKNOWN"] = {
                    "total": r[1], "wins": r[2] or 0,
                    "wr": (r[2] or 0) / r[1] if r[1] else 0.0,
                    "pnl": float(r[3] or 0.0)
                }

            cur.execute("""SELECT session, COUNT(*), SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END), SUM(pnl)
                           FROM trades WHERE status='closed' AND pnl IS NOT NULL GROUP BY session""")
            for r in cur.fetchall():
                result["by_session"][r[0] or "UNKNOWN"] = {
                    "total": r[1], "wins": r[2] or 0,
                    "wr": (r[2] or 0) / r[1] if r[1] else 0.0,
                    "pnl": float(r[3] or 0.0)
                }

            cur.execute("""SELECT confidence, COUNT(*), SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END), SUM(pnl)
                           FROM trades WHERE status='closed' AND pnl IS NOT NULL GROUP BY confidence""")
            for r in cur.fetchall():
                result["by_tier"][r[0] or "UNKNOWN"] = {
                    "total": r[1], "wins": r[2] or 0,
                    "wr": (r[2] or 0) / r[1] if r[1] else 0.0,
                    "pnl": float(r[3] or 0.0)
                }

            cur.execute("""SELECT asset, COUNT(*), SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END), SUM(pnl)
                           FROM trades WHERE status='closed' AND pnl IS NOT NULL GROUP BY asset""")
            for r in cur.fetchall():
                result["by_asset"][r[0] or "UNKNOWN"] = {
                    "total": r[1], "wins": r[2] or 0,
                    "wr": (r[2] or 0) / r[1] if r[1] else 0.0,
                    "pnl": float(r[3] or 0.0)
                }
            return result
        finally:
            cur.close()
            
    def get_closed_pnl_series(self, limit: int = 200) -> list[float]:
        """Return chronological list of PnL values for recent closed trades."""
        try:
            conn = self._get_conn()
            cur = conn.cursor()
            cur.execute(
                """
                SELECT pnl FROM trades
                WHERE status = 'closed' AND pnl IS NOT NULL
                ORDER BY COALESCE(close_time, timestamp, id) ASC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            )
            rows = cur.fetchall()
            return [float(r["pnl"]) for r in rows if r["pnl"] is not None]
        except Exception:
            return []

# =====================================================================
# PERSISTENT MEMORY (With MCB + Daily/Weekly Loss CB)
# =====================================================================
class PersistentMemoryEngine:
    def __init__(self, mongo_db, sqlite_db):
        self.mongo = mongo_db
        self.sqlite = sqlite_db
        self.use_mongo = mongo_db.db is not None
        self.cache = None
        self.lock = threading.Lock()
        self._load()

    def _load(self):
        with self.lock:
            if self.use_mongo:
                try:
                    doc = self.mongo.db.global_bot_memory.find_one({"_id": "global_state"})
                    if doc:
                        for k, v in self._defaults().items():
                            doc.setdefault(k, v)
                        self.cache = doc
                        logger.info("Memory loaded from MongoDB.")
                        return
                except Exception:
                    pass
            state = self.sqlite.get_memory_state()
            if state:
              merged = {"_id": "global_state", **self._defaults(), **state}
              for k, v in self._defaults().items():
                  if merged.get(k) is None:
                      merged[k] = v
              self.cache = merged
              logger.info("Memory loaded from SQLite fallback.")
              return

            default = self._defaults()
            default["_id"] = "global_state"
            default["first_launch_timestamp"] = int(time.time())
            default["last_update"] = int(time.time())
            self.cache = default
            self._save_to_sqlite(default)

    @staticmethod
    def _defaults():
        return {
            "first_launch_timestamp": int(time.time()),
            "total_run_seconds": 0,
            "total_signals_generated": 0,
            "accepted_signals_count": 0,
            "rejected_signals_count": 0,
            "total_trades_closed": 0,
            "total_wins": 0,
            "total_losses": 0,
            "total_pnl": 0.0,
            "consecutive_losses": 0,
            "mcb_until_ts": 0,
            "restart_count": 0,
            "daily_start_balance": 0.0,
            "daily_start_ts": 0,
            "weekly_start_balance": 0.0,
            "weekly_start_ts": 0,
            "daily_cb_until_ts": 0,
            "weekly_cb_until_ts": 0,
            "last_update": int(time.time())
        }

    def _save_to_sqlite(self, state):
        valid = {"first_launch_timestamp", "total_run_seconds", "total_signals_generated",
                 "accepted_signals_count", "rejected_signals_count", "total_trades_closed",
                 "total_wins", "total_losses", "total_pnl", "consecutive_losses",
                 "mcb_until_ts", "restart_count", "daily_start_balance", "daily_start_ts",
                 "weekly_start_balance", "weekly_start_ts", "daily_cb_until_ts",
                 "weekly_cb_until_ts", "last_update"}
        data = {k: v for k, v in state.items() if k in valid}
        self.sqlite.update_memory_state(data)

    def get_or_create_state(self):
        with self.lock:
            return dict(self.cache)

    def update_state(self, updates: dict, absolute_keys: set = None):
        if absolute_keys is None:
            absolute_keys = {"last_update", "first_launch_timestamp", "consecutive_losses",
                             "mcb_until_ts", "daily_start_balance", "daily_start_ts",
                             "weekly_start_balance", "weekly_start_ts",
                             "daily_cb_until_ts", "weekly_cb_until_ts"}
        with self.lock:
            inc_fields, set_fields = {}, {}
            for k, v in updates.items():
                if k in absolute_keys:
                    self.cache[k] = v
                    set_fields[k] = v
                elif isinstance(v, (int, float)):
                    current_val = self.cache.get(k, 0)
                    if current_val is None:
                        current_val = 0
                    self.cache[k] = current_val + v
                    inc_fields[k] = v
                else:
                    self.cache[k] = v
                    set_fields[k] = v

            now = int(time.time())
            self.cache["last_update"] = now
            set_fields["last_update"] = now

            if self.use_mongo:
                try:
                    doc = {}
                    if inc_fields:
                        doc["$inc"] = inc_fields
                    if set_fields:
                        doc["$set"] = set_fields
                    if doc:
                        self.mongo.db.global_bot_memory.update_one({"_id": "global_state"}, doc, upsert=True)
                except Exception as e:
                    logger.error(f"MongoDB memory update error: {e}")
            self._save_to_sqlite(self.cache)

# =====================================================================
# NEWS SCANNER
# =====================================================================
class CryptoNewsScanner:
    def __init__(self):
        self.last_news = {}
        self.fear_greed = 50

    def fetch_latest(self):
        try:
            resp = requests.get("https://min-api.cryptocompare.com/data/v2/news/?lang=EN&limit=3", timeout=5)
            articles = []
            if resp.status_code == 200:
                data = resp.json()
                if data.get("Data"):
                    for article in data["Data"][:2]:
                        title = article.get("title", "")
                        sentiment = self._analyze_sentiment(title)
                        articles.append({"title": title, "sentiment": sentiment})
                    if articles:
                        self.last_news = articles[0]
            fg_resp = requests.get("https://api.alternative.me/fng/?limit=1", timeout=5)
            if fg_resp.status_code == 200:
                fg_data = fg_resp.json()
                if fg_data.get("data"):
                    self.fear_greed = int(fg_data["data"][0]["value"])
            return {"articles": articles, "fresh": True, "fear_greed": self.fear_greed}
        except Exception:
            return {"articles": [], "fresh": False, "fear_greed": self.fear_greed}

    def _analyze_sentiment(self, text):
        bullish = ["bullish", "breakout", "surge", "buy", "accumulate", "rally", "green", "etf", "approval", "inflow"]
        bearish = ["bearish", "crash", "dump", "sell", "liquidation", "drop", "red", "sec", "hack", "outflow"]
        text = text.lower()
        score = sum(1 for w in bullish if w in text) - sum(1 for w in bearish if w in text)
        return max(-100, min(100, score * 20))


# =====================================================================
# WEBSOCKET & INSTITUTIONAL DATA STREAM
# =====================================================================
import math


class BinanceFuturesStream:
    def __init__(self, mongo_db=None):
        self.symbols = [str(s).lower() for s in Config.ASSETS]
        self.ws = None
        self.running = False
        self.mongo = mongo_db
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "AlphaBot-Engine/11.0-PRO"})
        self.data = {
            "open_interest": {s: 0.0 for s in self.symbols},
            "funding_rate": {s: 0.0 for s in self.symbols},
            "ob_imbalance": {s: 1.0 for s in self.symbols},
            "liquidations": deque(maxlen=200),
            "cvd": {s: 0.0 for s in self.symbols},
            "last_trade": {s: 0.0 for s in self.symbols},
        }
        self._last_agg_trade_time = {s: 0.0 for s in self.symbols}
        self._last_spot_price = {s: None for s in self.symbols}
        self.oi_history = {s: deque(maxlen=12) for s in self.symbols}
        self.cvd_samples = {s: deque(maxlen=240) for s in self.symbols}  # (ts, cvd) har ~30s, ~2 ghante
        self._oi_ts = {s: deque(maxlen=12) for s in self.symbols}      # oi_history ke saath timestamps
        self._oi_src = {s: None for s in self.symbols}                 # "binance" / "bybit" (source badle to history reset)
        self._oi_binance_blocked_until = 0.0
        self._last_oi_warn = 0.0
        self.lock = threading.Lock()
        self.reconnect_count = 0
        self.thread = None
        self.last_ping = time.time()
        self.running_metrics = False
        # v12: live taker-flow state (CVD = 0 fix) - WS aur REST dono isi mein bharte hain
        self.flow_totals = {s: {"buy": 0.0, "sell": 0.0, "trades": 0} for s in self.symbols}
        self.flow_bars = {s: deque(maxlen=720) for s in self.symbols}   # 1-minute bars (~12h)
        self._last_agg_id = {s: None for s in self.symbols}
        self._last_ws_agg_time = {s: 0.0 for s in self.symbols}
        self._started_at = time.time()
        self._last_stale_log = 0.0
        self._last_forced_reconnect = 0.0
        self._rest_applied = 0

    def _sleep_interruptible(self, total_seconds: float, check_metrics: bool = False):
        deadline = time.monotonic() + max(0.0, float(total_seconds))
        while time.monotonic() < deadline:
            if not self.running or (check_metrics and not self.running_metrics):
                return
            time.sleep(min(0.5, deadline - time.monotonic()))

    @staticmethod
    def _safe_float(val, default: float = 0.0) -> float:
        try:
            num = float(val)
            return num if math.isfinite(num) else default
        except (TypeError, ValueError):
            return default

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.running = True
        self.running_metrics = True
        if self.mongo and getattr(self.mongo, "db", None) is not None:
            for s in self.symbols:
                try:
                    restored = self.mongo.load_cvd_state(s)
                    val = self._safe_float(restored, 0.0)
                    if val != 0.0:
                        with self.lock:
                            self.data["cvd"][s] = val
                        logger.info(f"🔁 Restored CVD for {s}: {val:+.2f}")
                except Exception as e:
                    logger.error(f"CVD restore error for {s}: {e}")

        if self.mongo and getattr(self.mongo, "db", None) is not None:
            for s in self.symbols:
                try:
                    pts, src = self.mongo.load_oi_history(s, max_age=900)
                    if pts:
                        with self.lock:
                            self.oi_history[s].clear()
                            self._oi_ts[s].clear()
                            for t, v in pts[-12:]:
                                self._oi_ts[s].append(t)
                                self.oi_history[s].append(v)
                            self._oi_src[s] = src
                            self.data["open_interest"][s] = pts[-1][1]
                        logger.info(f"🔁 Restored OI history for {s}: {len(pts)} pts ({src})")
                except Exception as e:
                    logger.error(f"OI history restore error for {s}: {e}")

        self.thread = threading.Thread(target=self._ws_loop, daemon=True)
        self.thread.start()
        threading.Thread(target=self._health_check, daemon=True).start()
        threading.Thread(target=self._fetch_oi_loop, daemon=True).start()
        threading.Thread(target=self._fetch_metrics_loop, daemon=True).start()
        threading.Thread(target=self._cvd_persist_loop, daemon=True).start()
        threading.Thread(target=self._rest_agg_fallback_loop, daemon=True).start()

    def stop(self):
        self.running = False
        self.running_metrics = False
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass
        try:
            self.session.close()
        except Exception:
            pass

    # ---------------- v12: LIVE TAKER FLOW (CVD FIX) ----------------
    def _apply_agg_trade(self, sym_l, price, qty, is_buyer_maker, ts_ms=None, agg_id=None, source="ws") -> bool:
        """WS aur REST dono yahin se CVD update karte hain.
        Binance aggTrade: m=True => buyer maker => aggressor SELL (taker sell); m=False => taker BUY.
        delta = taker_buy_vol - taker_sell_vol. Har trade (tick) par cumulative CVD + 1-minute bar update."""
        if sym_l not in self.data["cvd"] or qty <= 0.0:
            return False
        now = time.time()
        ts = (float(ts_ms) / 1000.0) if ts_ms else now
        buy = 0.0 if is_buyer_maker else qty
        sell = qty if is_buyer_maker else 0.0
        with self.lock:
            if agg_id is not None:
                try:
                    aid = int(agg_id)
                except (TypeError, ValueError):
                    aid = None
                if aid is not None:
                    last_id = self._last_agg_id.get(sym_l)
                    if last_id is not None and aid <= last_id:
                        return False          # duplicate (WS + REST overlap)
                    self._last_agg_id[sym_l] = aid
            self.data["cvd"][sym_l] = self._safe_float(self.data["cvd"].get(sym_l), 0.0) + (buy - sell)
            if price > 0.0:
                self.data["last_trade"][sym_l] = price
            self._last_agg_trade_time[sym_l] = now
            if source == "ws":
                self._last_ws_agg_time[sym_l] = now
            tot = self.flow_totals[sym_l]
            tot["buy"] += buy
            tot["sell"] += sell
            tot["trades"] += 1
            minute = int(ts // 60) * 60
            bars = self.flow_bars[sym_l]
            if not bars or minute > bars[-1]["t"]:
                bars.append({"t": minute, "buy": 0.0, "sell": 0.0, "o": price, "h": price, "l": price, "c": price})
            bar = bars[-1]
            bar["buy"] += buy
            bar["sell"] += sell
            if price > 0.0:
                bar["c"] = price
                bar["h"] = max(bar["h"], price)
                bar["l"] = min(bar["l"], price)
        return True

    def get_flow_window(self, symbol, minutes: int = 15) -> dict:
        """Pichhle N minute ka taker buy/sell, delta, imbalance (-1..+1) aur futures price change %."""
        sym = str(symbol).lower()
        cutoff = (int(time.time() // 60) * 60) - (max(1, int(minutes)) - 1) * 60
        with self.lock:
            bars = [dict(b) for b in self.flow_bars.get(sym, []) if b["t"] >= cutoff]
        buy = sum(b["buy"] for b in bars)
        sell = sum(b["sell"] for b in bars)
        total = buy + sell
        p0 = bars[0]["o"] if bars else 0.0
        p1 = bars[-1]["c"] if bars else 0.0
        chg = ((p1 - p0) / p0 * 100.0) if p0 > 0 else 0.0
        return {"buy": buy, "sell": sell, "delta": buy - sell, "total": total,
                "imbalance": ((buy - sell) / total) if total > 0 else 0.0,
                "price_start": p0, "price_end": p1, "price_chg_pct": chg, "bars": len(bars)}

    def get_cvd_divergence(self, symbol, minutes: int = 15,
                           min_price_move_pct: float = 0.05, min_imbalance: float = 0.03) -> str:
        """Price UP + CVD DOWN = BEARISH_TRAP | Price DOWN + CVD UP = BULLISH_ABSORPTION | warna NONE."""
        w = self.get_flow_window(symbol, minutes)
        if w["bars"] < 3 or w["total"] <= 0.0:
            return "NONE"
        if w["price_chg_pct"] >= min_price_move_pct and w["imbalance"] <= -min_imbalance:
            return "BEARISH_TRAP"
        if w["price_chg_pct"] <= -min_price_move_pct and w["imbalance"] >= min_imbalance:
            return "BULLISH_ABSORPTION"
        return "NONE"

    def cvd_feed_age(self, symbol) -> float:
        """Last real aggTrade (WS ya REST) ko kitne second hue. Kabhi nahi aaya to inf."""
        t = self._last_agg_trade_time.get(str(symbol).lower(), 0.0)
        return (time.time() - t) if t > 0 else float("inf")

    def _aggtrade_watchdog(self):
        """Ping/pong zinda hote hue bhi aggTrade band ho sakta hai (Binance /market migration) - alag se pakdo."""
        now = time.time()
        if now - self._started_at < Config.CVD_FEED_STALE_SECONDS:
            return
        stale = [s for s in self.symbols if (now - self._last_ws_agg_time.get(s, 0.0)) > Config.CVD_FEED_STALE_SECONDS]
        if not stale:
            return
        if now - self._last_stale_log > 300:
            self._last_stale_log = now
            logger.error(f"🚨 Futures aggTrade silent >{int(Config.CVD_FEED_STALE_SECONDS)}s for {stale} | "
                         f"WS base={Config.BINANCE_FUTURES_WS_MARKET_URL} | REST fallback applied={self._rest_applied}")
        if len(stale) == len(self.symbols) and now - self._last_forced_reconnect > 120:
            self._last_forced_reconnect = now
            if self.ws:
                try:
                    self.ws.close()
                except Exception:
                    pass

    def _rest_agg_fallback_loop(self):
        """WS aggTrade chup ho jaye to REST /fapi/v1/aggTrades se wahi taker flow (m flag ke saath) bharo."""
        while self.running:
            self._sleep_interruptible(3.0)
            if not self.running:
                break
            for sym in self.symbols:
                try:
                    now = time.time()
                    if now - self._last_ws_agg_time.get(sym, 0.0) < Config.CVD_REST_FALLBACK_AFTER_SECONDS:
                        continue
                    for _page in range(3):
                        params = {"symbol": sym.upper(), "limit": 1000}
                        with self.lock:
                            last_id = self._last_agg_id.get(sym)
                        if last_id is not None:
                            params["fromId"] = last_id + 1
                        r = binance_get("https://fapi.binance.com/fapi/v1/aggTrades", session=self.session, params=params, timeout=5)
                        if r.status_code != 200:
                            logger.debug(f"REST aggTrades {sym} HTTP {r.status_code}")
                            break
                        rows = r.json()
                        if not isinstance(rows, list) or not rows:
                            break
                        applied = 0
                        for t in rows:
                            ts = t.get("T")
                            if last_id is None and ts and (now - float(ts) / 1000.0) > 60.0:
                                continue      # pehli baar: purani history mat bharo
                            if self._apply_agg_trade(sym, self._safe_float(t.get("p"), 0.0),
                                                     self._safe_float(t.get("q"), 0.0), bool(t.get("m", False)),
                                                     ts, t.get("a"), "rest"):
                                applied += 1
                        self._rest_applied += applied
                        if len(rows) < 1000:
                            break
                except Exception as e:
                    logger.debug(f"REST agg fallback error {sym}: {e}")

    def record_spot_delta(self, symbol: str, price: float, delta_vol: float):
        """Real spot price movement & volume fallback when futures aggTrade is quiet."""
        sym = str(symbol or "").lower()
        px = self._safe_float(price, 0.0)
        dvol = self._safe_float(delta_vol, 0.0)
        if sym not in self.data["cvd"] or px <= 0.0:
            return
        now = time.time()
        with self.lock:
            self.data["last_trade"][sym] = px
            prev_price = self._last_spot_price.get(sym)
            self._last_spot_price[sym] = px

            if now - self._last_agg_trade_time.get(sym, 0.0) < 10.0:
                return

            if prev_price is not None and dvol > 0.0:
                if px > prev_price:
                    self.data["cvd"][sym] += dvol
                elif px < prev_price:
                    self.data["cvd"][sym] -= dvol

    def _fetch_oi_value(self, symbol):
        """(oi, src). Binance futures pehle; block/fail ho to Bybit fallback (sirf % change chahiye)."""
        now = time.time()
        if now >= self._oi_binance_blocked_until and not (binance_guard is not None and binance_guard.is_open()):
            try:
                r = binance_get("https://fapi.binance.com/fapi/v1/openInterest", session=self.session,
                                     params={"symbol": symbol.upper()}, timeout=5)
                if r.status_code == 200:
                    payload = r.json()
                    raw = payload.get("openInterest") if isinstance(payload, dict) else None
                    if raw is not None:
                        oi = self._safe_float(raw, 0.0)
                        if oi > 0:
                            return oi, "binance"
                else:
                    if r.status_code in (418, 429, 451, 403):
                        self._oi_binance_blocked_until = now + 600   # 10 min baad dobara try
                    if now - self._last_oi_warn > 300:
                        self._last_oi_warn = now
                        logger.warning(f"Binance futures OI HTTP {r.status_code} for {symbol} - Bybit fallback use hoga")
            except Exception as e:
                logger.debug(f"Futures OI poll skipped for {symbol}: {e}")
        try:
            r = self.session.get("https://api.bybit.com/v5/market/tickers",
                                 params={"category": "linear", "symbol": symbol.upper()}, timeout=5)
            if r.status_code == 200:
                items = (r.json().get("result") or {}).get("list") or []
                if items and items[0].get("openInterest") is not None:
                    oi = self._safe_float(items[0]["openInterest"], 0.0)
                    if oi > 0:
                        return oi, "bybit"
        except Exception as e:
            logger.debug(f"Bybit OI fallback skipped for {symbol}: {e}")
        return None, None

    def _fetch_oi_loop(self):
        while self.running and self.running_metrics:
            try:
                for symbol in self.symbols:
                    if not self.running or not self.running_metrics:
                        break
                    try:
                        oi, src = self._fetch_oi_value(symbol)
                        if oi is None:
                            continue
                        with self.lock:
                            if self._oi_src[symbol] not in (None, src):
                                # alag source = alag unit/level; mix karne se jhootha OI jump banega
                                self.oi_history[symbol].clear()
                                self._oi_ts[symbol].clear()
                            self._oi_src[symbol] = src
                            self.data["open_interest"][symbol] = oi
                            self.oi_history[symbol].append(oi)
                            self._oi_ts[symbol].append(time.time())
                            points = [[t, v] for t, v in zip(self._oi_ts[symbol], self.oi_history[symbol])]
                        if self.mongo and getattr(self.mongo, "db", None) is not None:
                            self.mongo.save_oi_history(symbol, points, src)
                    except Exception as e:
                        logger.debug(f"Futures OI poll skipped for {symbol}: {e}")
                with self.lock:
                    _t = time.time()
                    for _s in self.symbols:
                        self.cvd_samples[_s].append((_t, self._safe_float(self.data["cvd"].get(_s), 0.0)))
                self._sleep_interruptible(30.0, check_metrics=True)
            except Exception as e:
                logger.error(f"OI fetch error: {e}")
                self._sleep_interruptible(60.0, check_metrics=True)

    def _fetch_metrics_loop(self):
        last_funding_fetch = 0.0
        last_ob_fetch = 0.0
        while self.running and self.running_metrics:
            try:
                now = time.time()
                do_funding = (now - last_funding_fetch) >= Config.FUNDING_POLL_SECONDS
                do_ob = (now - last_ob_fetch) >= 30.0

                for symbol in self.symbols:
                    if not self.running or not self.running_metrics:
                        break
                    sym_up = symbol.upper()
                    if do_funding:
                        try:
                            r = binance_get(
                                "https://fapi.binance.com/fapi/v1/premiumIndex", session=self.session,
                                params={"symbol": sym_up},
                                timeout=5,
                            )
                            if r.status_code == 200:
                                payload = r.json()
                                fr = self._safe_float(
                                    payload.get("lastFundingRate") if isinstance(payload, dict) else 0.0,
                                    0.0,
                                )
                                with self.lock:
                                    self.data["funding_rate"][symbol] = fr
                        except Exception as e:
                            logger.debug(f"Funding poll skipped for {symbol}: {e}")

                    if do_ob:
                        try:
                            r = binance_get(
                                "https://fapi.binance.com/fapi/v1/depth", session=self.session,
                                params={"symbol": sym_up, "limit": 20},
                                timeout=5,
                            )
                            if r.status_code == 200:
                                raw_ob = r.json()
                                ob = raw_ob if isinstance(raw_ob, dict) else {}
                                bids = sum(self._safe_float(b[1], 0.0) for b in ob.get("bids", []) if len(b) >= 2)
                                asks = sum(self._safe_float(a[1], 0.0) for a in ob.get("asks", []) if len(a) >= 2)
                                ratio = round(bids / max(asks, 1e-6), 2)
                                with self.lock:
                                    self.data["ob_imbalance"][symbol] = ratio
                        except Exception as e:
                            logger.debug(f"OB poll skipped for {symbol}: {e}")

                if do_funding:
                    last_funding_fetch = now
                if do_ob:
                    last_ob_fetch = now
                self._sleep_interruptible(15.0, check_metrics=True)
            except Exception as e:
                logger.error(f"Metrics fetch error: {e}")
                self._sleep_interruptible(30.0, check_metrics=True)

    def _cvd_persist_loop(self):
        while self.running and self.running_metrics:
            self._sleep_interruptible(Config.CVD_PERSIST_SECONDS, check_metrics=True)
            if not self.running or not self.running_metrics:
                break
            if self.mongo and getattr(self.mongo, "db", None) is not None:
                with self.lock:
                    snapshot = dict(self.data["cvd"])
                for sym, val in snapshot.items():
                    try:
                        self.mongo.save_cvd_state(sym, self._safe_float(val, 0.0))
                    except Exception as e:
                        logger.error(f"CVD persist error for {sym}: {e}")

    def _ws_loop(self):
        while self.running:
            try:
                streams = []
                for s in self.symbols:
                    streams.extend([f"{s}@aggTrade", f"{s}@forceOrder"])
                # v12 FIX: Binance legacy /stream URL ab aggTrade/forceOrder push nahi karta (2026-04-23 ke baad).
                # Market streams ke liye /market/stream use karna zaroori hai.
                ws_url = f"{Config.BINANCE_FUTURES_WS_MARKET_URL}/stream?streams={'/'.join(streams)}"
                self.ws = websocket.WebSocketApp(
                    ws_url,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_ping=self._on_ping,
                    on_pong=self._on_pong,
                )
                self.ws.run_forever(ping_interval=20, ping_timeout=10)
                # v12: run_forever clean return par bhi backoff (pehle tight reconnect loop banta tha)
                self._sleep_interruptible(min(30.0, 2.0 ** min(max(self.reconnect_count, 1), 5)))
            except Exception as e:
                logger.error(f"Futures WS Loop Error: {e}")
                self.reconnect_count += 1
                self._sleep_interruptible(5.0)

    def _on_open(self, ws):
        with self.lock:
            self.reconnect_count = 0
            self.last_ping = time.time()
        logger.info("✅ Futures Combined WS connected.")

    def _on_message(self, ws, message):
        now = time.time()
        with self.lock:
            self.last_ping = now
        try:
            raw = json.loads(message)
            data = raw.get("data", raw) if isinstance(raw, dict) else {}
            if not isinstance(data, dict) or "e" not in data:
                return
            e = data["e"]
            if e == "forceOrder":
                order = data.get("o", {})
                symbol = order.get("s")
                if symbol:
                    with self.lock:
                        self.data["liquidations"].append({
                            "symbol": symbol,
                            "side": order.get("S"),
                            "price": self._safe_float(order.get("p"), 0.0),
                            "qty": self._safe_float(order.get("q"), 0.0),
                            "time": now,
                        })
            elif e == "aggTrade":
                symbol = data.get("s")
                if symbol:
                    price = self._safe_float(data.get("p"), 0.0)
                    qty = self._safe_float(data.get("q"), 0.0)
                    is_buyer_maker = bool(data.get("m", False))
                    sym_l = str(symbol).lower()
                    # v12: single entry point - cumulative CVD + per-minute taker buy/sell bars
                    self._apply_agg_trade(sym_l, price, qty, is_buyer_maker, data.get("T"), data.get("a"), "ws")
        except Exception as e:
            logger.debug(f"Futures WS message parse error: {e}")

    def _on_ping(self, ws, data):
        with self.lock:
            self.last_ping = time.time()

    def _on_pong(self, ws, data):
        with self.lock:
            self.last_ping = time.time()

    def _on_error(self, ws, error):
        logger.error(f"Futures WS error: {error}")

    def _on_close(self, ws, close_status_code, close_msg):
        with self.lock:
            self.reconnect_count += 1
        logger.warning("Futures WS closed. Auto-reconnecting...")

    def _health_check(self):
        while self.running:
            self._sleep_interruptible(30.0)
            if not self.running:
                break
            with self.lock:
                age = time.time() - self.last_ping
                timeout = Config.WS_HEALTH_CHECK_TIMEOUT
            if age > timeout:
                if self.ws:
                    try:
                        self.ws.close()
                    except Exception:
                        pass
                with self.lock:
                    self.reconnect_count += 1
            try:
                self._aggtrade_watchdog()
            except Exception as e:
                logger.debug(f"aggTrade watchdog error: {e}")

    def get_open_interest(self, symbol):
        with self.lock:
            return self._safe_float(self.data["open_interest"].get(str(symbol).lower()), 0.0)

    def get_oi_trend(self, symbol):
        with self.lock:
            hist = list(self.oi_history.get(str(symbol).lower(), []))
            return self._safe_float(hist[-1] - hist[0], 0.0) if len(hist) >= 2 else 0.0

    def get_cvd_roc(self, symbol, window_sec=900):
        """(norm, raw). raw = pichhle window_sec me CVD change. norm = raw / coin ka typical window-change
        (scale-free, BTC aur SOL comparable). Data kam ho to (0.0, 0.0) - restart ke ~20 min baad hi chalu."""
        with self.lock:
            smp = list(self.cvd_samples.get(str(symbol).lower(), []))
        if len(smp) < 3:
            return 0.0, 0.0
        diffs, j = [], 0
        for i in range(len(smp)):
            while j + 1 <= i and smp[i][0] - smp[j + 1][0] >= window_sec:
                j += 1
            if smp[i][0] - smp[j][0] >= window_sec:
                diffs.append(smp[i][1] - smp[j][1])
        if len(diffs) < 5:
            return 0.0, 0.0
        raw = diffs[-1]
        typical = sum(abs(d) for d in diffs) / len(diffs)
        if typical <= 1e-9:
            return 0.0, raw
        return max(-5.0, min(5.0, raw / typical)), raw

    def get_funding_rate(self, symbol):
        with self.lock:
            return self._safe_float(self.data["funding_rate"].get(str(symbol).lower()), 0.0)

    def get_ob_imbalance(self, symbol):
        with self.lock:
            return self._safe_float(self.data["ob_imbalance"].get(str(symbol).lower()), 1.0)

    def get_cvd(self, symbol):
        with self.lock:
            return self._safe_float(self.data["cvd"].get(str(symbol).lower()), 0.0)

    def get_liquidations(self, symbol, lookback_seconds=120):
        with self.lock:
            now = time.time()
            return [
                e for e in self.data["liquidations"]
                if str(e.get("symbol", "")).upper() == str(symbol).upper()
                and (now - self._safe_float(e.get("time"), 0.0)) <= lookback_seconds
            ]


class BinancePublicStream:
    def __init__(self, on_price_update, futures_stream: Optional[BinanceFuturesStream] = None):
        self.on_price_update = on_price_update
        self.futures_stream = futures_stream
        self.running = False
        self.reconnect_count = 0
        self.last_ping = time.time()
        self.last_tick_time = time.time()
        self.tick_counter = 0
        self.ws = None
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "AlphaBot-Engine/11.0-PRO"})
        self.lock = threading.Lock()
        self.rest_fallback = False
        self.last_rest_fetch = 0.0
        self._last_kline_state = {}

    def _sleep_interruptible(self, total_seconds: float):
        deadline = time.monotonic() + max(0.0, float(total_seconds))
        while time.monotonic() < deadline:
            if not self.running:
                return
            time.sleep(min(0.5, deadline - time.monotonic()))

    def start(self):
        self.running = True
        threading.Thread(target=self._ws_loop, daemon=True).start()
        threading.Thread(target=self._health_check, daemon=True).start()
        threading.Thread(target=self._rest_fallback_loop, daemon=True).start()

    def stop(self):
        self.running = False
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass
        try:
            self.session.close()
        except Exception:
            pass

    def _ws_loop(self):
        while self.running:
            try:
                streams = [f"{str(a).lower()}@kline_1m" for a in Config.ASSETS]
                ws_url = f"wss://stream.binance.com:9443/stream?streams={'/'.join(streams)}"
                self.ws = websocket.WebSocketApp(
                    ws_url,
                    on_open=self._on_open,
                    on_message=self._on_msg,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_ping=self._on_ping,
                    on_pong=self._on_pong,
                )
                self.ws.run_forever(ping_interval=15, ping_timeout=10)
            except Exception as e:
                logger.error(f"Public WS loop exception: {e}")
                with self.lock:
                    self.reconnect_count += 1
                self._sleep_interruptible(5.0)

    def _on_open(self, ws):
        with self.lock:
            self.last_ping = time.time()
            self.reconnect_count = 0
            self.rest_fallback = False
        logger.info("✅ Public Spot WS connected.")

    def _on_msg(self, ws, msg):
        now = time.time()
        try:
            payload = json.loads(msg) if isinstance(msg, str) else msg
            k = (payload or {}).get("data", {}).get("k") or {}
            symbol = k.get("s")
            if symbol in Config.ASSETS:
                close_price = BinanceFuturesStream._safe_float(k.get("c"), 0.0)
                cum_vol = BinanceFuturesStream._safe_float(k.get("v"), 0.0)
                kline_start = int(k.get("t") or 0) // 1000
                with self.lock:
                    self.last_ping = now
                    self.last_tick_time = now
                    self.tick_counter += 1
                    prev_start, prev_vol = self._last_kline_state.get(symbol, (kline_start, 0.0))
                    prev_vol = BinanceFuturesStream._safe_float(prev_vol, 0.0)
                    delta_vol = cum_vol if kline_start != prev_start else max(0.0, cum_vol - prev_vol)
                    self._last_kline_state[symbol] = (kline_start, cum_vol)
                if self.futures_stream is not None:
                    self.futures_stream.record_spot_delta(symbol, close_price, delta_vol)
                self.on_price_update(symbol, close_price, delta_vol)
        except Exception as e:
            logger.error(f"Public WS msg parse error: {e}")

    def _on_ping(self, ws, data):
        with self.lock:
            self.last_ping = time.time()

    def _on_pong(self, ws, data):
        with self.lock:
            self.last_ping = time.time()

    def _on_error(self, ws, error):
        logger.error(f"Public WS error: {error}")

    def _on_close(self, ws, close_status_code, close_msg):
        with self.lock:
            self.reconnect_count += 1

    def _health_check(self):
        while self.running:
            self._sleep_interruptible(30.0)
            if not self.running:
                break
            with self.lock:
                age = time.time() - self.last_ping
                fallback_active = self.rest_fallback
            if age > 60 and not fallback_active:
                with self.lock:
                    self.rest_fallback = True
                if self.ws:
                    try:
                        self.ws.close()
                    except Exception:
                        pass

    def _rest_fallback_loop(self):
        while self.running:
            self._sleep_interruptible(Config.REST_FALLBACK_INTERVAL)
            if not self.running:
                break
            with self.lock:
                if not self.rest_fallback:
                    continue
                now = time.time()
                if now - self.last_rest_fetch < Config.REST_FALLBACK_INTERVAL:
                    continue
                self.last_rest_fetch = now
            try:
                for symbol in Config.ASSETS:
                    if not self.running:
                        break
                    resp = binance_get(
                        "https://api.binance.com/api/v3/ticker/price", session=self.session,
                        params={"symbol": symbol},
                        timeout=5,
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        price = BinanceFuturesStream._safe_float(
                            data.get("price") if isinstance(data, dict) else 0.0,
                            0.0,
                        )
                        if price > 0.0:
                            if self.futures_stream is not None:
                                self.futures_stream.record_spot_delta(symbol, price, 0.0)
                            self.on_price_update(symbol, price, 0.0)
            except Exception as e:
                logger.error(f"REST fallback error: {e}")

# =====================================================================
# CANDLE TOPOLOGY ENGINE
# =====================================================================
class CandleTopologyEngine:
    def __init__(self):
        self.lock = threading.RLock()
        self.candles = {tf: {asset: [] for asset in Config.ASSETS} for tf in [60, 300, 900, 3600, 14400]}
        self.pivots = {asset: {"high": [], "low": []} for asset in Config.ASSETS}
        self.bos = {asset: {"direction": ""} for asset in Config.ASSETS}
        self.choch = {asset: False for asset in Config.ASSETS}
        self.support_resistance = {asset: {"support": [], "resistance": []} for asset in Config.ASSETS}
        self.last_tick_time = {asset: 0 for asset in Config.ASSETS}
        self.candle_just_closed = {tf: {asset: False for asset in Config.ASSETS} for tf in [60, 300, 900, 3600, 14400]}
        self.history = {asset: deque(maxlen=200) for asset in Config.ASSETS}
        # Lambi history: live candles (MAX_CANDLES) se ALAG, sirf baseline/comparison ke liye
        self.long_history = {tf: {asset: [] for asset in Config.ASSETS} for tf in (900, 3600, 14400)}
        self.baseline = {asset: {} for asset in Config.ASSETS}
        self.volume_ma = {asset: 0.0 for asset in Config.ASSETS}
        self.high_volume_levels = {asset: [] for asset in Config.ASSETS}

    def process_tick(self, asset, price, volume):
        if not DataValidator.validate_price(price) or not DataValidator.validate_volume(volume):
            return
        with self.lock:
            now = int(time.time())
            self.history[asset].append({"price": price, "volume": volume, "time": now})
            for tf in self.candle_just_closed:
                self.candle_just_closed[tf][asset] = False

            for timeframe in [60, 300, 900, 3600, 14400]:
                storage = self.candles[timeframe][asset]
                start = (now // timeframe) * timeframe
                if not storage or storage[-1].get("timestamp") != start:
                    if storage and not storage[-1].get("complete", False):
                        storage[-1]["complete"] = True
                        self.candle_just_closed[timeframe][asset] = True
                        if timeframe == 300:
                            self._detect_high_volume_anchor(asset, storage[-1])
                    candle = {
                        "timestamp": start, "open": price, "high": price, "low": price,
                        "close": price, "volume": volume, "complete": False
                    }
                    if DataValidator.validate_candle(candle):
                        storage.append(candle)
                    if len(storage) > Config.MAX_CANDLES:
                        storage.pop(0)
                else:
                    c = storage[-1]
                    c["high"] = max(c["high"], price)
                    c["low"] = min(c["low"], price)
                    c["close"] = price
                    c["volume"] += volume

            if any(self.candle_just_closed[tf][asset] for tf in [60, 300, 900]):
                self._update_volume_ma(asset)
                self._update_pivots(asset, price)
                self._update_support_resistance(asset, price)
                self._detect_bos_choch(asset)
            self.last_tick_time[asset] = now

    def initialize_structure(self, asset):
        with self.lock:
            c15 = self.get_completed(asset, 900)
            if not c15:
                return
            price = c15[-1]["close"]
            self._update_volume_ma(asset)
            self._update_pivots(asset, price)
            self._update_support_resistance(asset, price)
            self._detect_bos_choch(asset)

    def _detect_high_volume_anchor(self, asset, candle):
        vol_ma = self.volume_ma.get(asset, 0)
        if vol_ma <= 0:
            return
        if candle["volume"] > 2.0 * vol_ma:
            levels = [
                {"price": candle["high"], "type": "high"},
                {"price": candle["low"], "type": "low"}
            ]
            if abs(candle["close"] - candle["open"]) / (candle["high"] - candle["low"] + 1e-6) > 0.5:
                levels.append({"price": candle["close"], "type": "close"})
            for lvl in levels:
                if not any(abs(lvl["price"] - ex["price"]) / ex["price"] < 0.002
                           for ex in self.high_volume_levels[asset]):
                    self.high_volume_levels[asset].append({
                        "price": lvl["price"], "type": lvl["type"], "timestamp": int(time.time())
                    })
            if len(self.high_volume_levels[asset]) > 10:
                self.high_volume_levels[asset] = self.high_volume_levels[asset][-10:]

    def check_anchor_line_retest(self, asset, price, direction=None):
        tolerance = Config.ANCHOR_RETEST_TOLERANCE
        with self.lock:
            for lvl in self.high_volume_levels.get(asset, []):
                level_price = lvl.get("price")
                if not level_price or float(level_price) <= 0:
                    continue
                level_price = float(level_price)
                if abs(price - level_price) / level_price <= tolerance:

                    if direction:
                        if direction == "BUY" and lvl["type"] in ("low", "close"):
                            return True, level_price
                        elif direction == "SELL" and lvl["type"] in ("high", "close"):
                            return True, level_price
                    else:
                        return True, level_price
            return False, None

    def _update_volume_ma(self, asset):
        with self.lock:
            completed = self.get_completed(asset, 300)
            if len(completed) >= 20:
                self.volume_ma[asset] = sum(c["volume"] for c in completed[-20:]) / 20.0
            else:
                self.volume_ma[asset] = 0.0

    def _update_pivots(self, asset, price):
        with self.lock:
            complete = self.get_completed(asset, 900)
            if len(complete) < 10:
                return
            recent = complete[-60:]
            highs, lows = [], []
            for i in range(2, len(recent) - 2):
                if (recent[i-2]["high"] < recent[i]["high"] > recent[i+2]["high"] and
                        recent[i-1]["high"] < recent[i]["high"] > recent[i+1]["high"]):
                    highs.append(recent[i]["high"])
                if (recent[i-2]["low"] > recent[i]["low"] < recent[i+2]["low"] and
                        recent[i-1]["low"] > recent[i]["low"] < recent[i+1]["low"]):
                    lows.append(recent[i]["low"])
            self.pivots[asset]["high"] = highs[-5:] if highs else []
            self.pivots[asset]["low"] = lows[-5:] if lows else []

    def _detect_bos_choch(self, asset):
        with self.lock:
            h, l = self.pivots[asset]["high"], self.pivots[asset]["low"]
            if len(h) >= 2 and len(l) >= 2:
                if h[-1] > h[-2]:
                    self.bos[asset]["direction"] = "UP"
                elif l[-1] < l[-2]:
                    self.bos[asset]["direction"] = "DOWN"
                if len(h) >= 3 and len(l) >= 3:
                    self.choch[asset] = (h[-1] > h[-2] and l[-2] < l[-3]) or (l[-1] < l[-2] and h[-2] > h[-3])

    def _update_support_resistance(self, asset, price):
        with self.lock:
            all_levels = list(self.pivots[asset]["high"]) + list(self.pivots[asset]["low"])
            recent = self.get_completed(asset, 900)[-15:]
            for c in recent:
                all_levels.append(c["high"])
                all_levels.append(c["low"])
            clusters = []
            for level in sorted(all_levels):
                if not clusters or abs(level - clusters[-1]) / max(level, 1e-6) > 0.004:
                    clusters.append(level)
            self.support_resistance[asset]["support"] = [l for l in clusters if l < price * 0.998]
            self.support_resistance[asset]["resistance"] = [l for l in clusters if l > price * 1.002]

    def get_completed(self, asset, tf):
        with self.lock:
            return [c for c in self.candles[tf][asset] if c.get("complete", False)]

    def compute_baseline(self, asset):
        """Lambi history se 'normal kya hai' - abhi ki volatility/volume/range-position uske mukable kahan hai."""
        def _pct_rank(vals, x):
            return 100.0 * sum(1 for v in vals if v <= x) / len(vals) if vals else 0.0

        def _median(v):
            v = sorted(v)
            return v[len(v) // 2] if v else 0.0

        with self.lock:
            h15 = list(self.long_history[900][asset])
            h1h = list(self.long_history[3600][asset])
            h4h = list(self.long_history[14400][asset])
        if len(h15) < 200:
            return {}
        rng = [(c["high"] - c["low"]) / c["close"] * 100.0 for c in h15 if c["close"] > 0]
        vol = [c["volume"] for c in h15]
        # rolling 1-ghante (4 candle) average: single-candle noise se bachne ke liye
        rng4 = [sum(rng[i - 4:i]) / 4.0 for i in range(4, len(rng) + 1)]
        vol4 = [sum(vol[i - 4:i]) / 4.0 for i in range(4, len(vol) + 1)]
        base = {
            "days": round((h15[-1]["timestamp"] - h15[0]["timestamp"]) / 86400.0, 1),
            "n15": len(h15), "n1h": len(h1h), "n4h": len(h4h),
            "range_pct_median": round(_median(rng4), 3),
            "range_pct_now": round(rng4[-1], 3),
            "volatility_pctile": round(_pct_rank(rng4, rng4[-1]), 1),
            "volume_vs_median": round(vol4[-1] / _median(vol4), 2) if _median(vol4) > 0 else 0.0,
            "volume_pctile": round(_pct_rank(vol4, vol4[-1]), 1),
        }
        ref = h1h if len(h1h) >= 24 else h15
        hi, lo, px = max(c["high"] for c in ref), min(c["low"] for c in ref), ref[-1]["close"]
        base["range_pos_pct"] = round((px - lo) / (hi - lo) * 100.0, 1) if hi > lo else 50.0
        if len(h1h) >= 24 * 30:
            base["ret_30d_pct"] = round((px / h1h[-24 * 30]["close"] - 1.0) * 100.0, 2)
        if h1h:
            base["ret_total_pct"] = round((px / h1h[0]["close"] - 1.0) * 100.0, 2)
        return base

    def heal_gaps(self, asset, tf, min_interval=300):
        """Candle gap dikhe to REST (Binance mirrors / Bybit) se missing completed candles merge kar do (5 min throttle)."""
        if tf not in _BINANCE_INTERVAL:
            return
        if not hasattr(self, "_heal_ts"):
            self._heal_ts = {}
        key = (asset, tf)
        now = time.time()
        if now - self._heal_ts.get(key, 0) < min_interval:
            return
        self._heal_ts[key] = now
        try:
            got, src = fetch_klines_multi(asset, tf, 300)
            fetched = {c["timestamp"]: c for c in got if DataValidator.validate_candle(c)}
            if not fetched:
                logger.warning(f"heal_gaps: REST se candles nahi mile {asset} {tf}")
                return
            with self.lock:
                cur = self.candles[tf][asset]
                forming = [c for c in cur if not c.get("complete", False)]
                merged = {c["timestamp"]: c for c in cur if c.get("complete", False)}
                merged.update(fetched)          # REST wali exact candle ko prefer karo
                out = [merged[k] for k in sorted(merged)][-Config.MAX_CANDLES:]
                last_ts = out[-1]["timestamp"] if out else 0
                out += [c for c in forming if c["timestamp"] > last_ts]
                self.candles[tf][asset] = out
            logger.info(f"Healed candle gaps for {asset} ({_BINANCE_INTERVAL[tf]}) via {src}")
        except Exception as e:
            logger.error(f"heal_gaps error {asset} {tf}: {e}")

    def detect_candle_patterns(self, asset, tf=900):
        with self.lock:
            completed = self.get_completed(asset, tf)
            if len(completed) < 2:
                return {}
            last, prev = completed[-1], completed[-2]
            patterns = {}
            total = last["high"] - last["low"]
            body = abs(last["close"] - last["open"])
            if total > 0:
                lower_wick = min(last["open"], last["close"]) - last["low"]
                upper_wick = last["high"] - max(last["open"], last["close"])
                if lower_wick / total > 0.55:
                    patterns["bullish_pinbar"] = 1
                if upper_wick / total > 0.55:
                    patterns["bearish_pinbar"] = 1
                if last["close"] > last["open"] and prev["close"] < prev["open"] and body > abs(prev["close"] - prev["open"]):
                    patterns["bullish_engulfing"] = 1
                if last["close"] < last["open"] and prev["close"] > prev["open"] and body > abs(prev["close"] - prev["open"]):
                    patterns["bearish_engulfing"] = 1
            return patterns

    def get_atr(self, asset, period=14, tf=3600):
        with self.lock:
            complete = self.get_completed(asset, tf)
            if len(complete) < period + 1:
                return 0.0
            recent = complete[-(period + 1):]
            tr_list = []
            for i in range(1, len(recent)):
                high, low = recent[i]["high"], recent[i]["low"]
                prev_close = recent[i-1]["close"]
                tr_list.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))
            return sum(tr_list) / len(tr_list) if tr_list else 0.0

    def detect_liquidity_sweep(self, asset, price):
        with self.lock:
            completed = self.get_completed(asset, 900)
            h, l = self.pivots[asset]["high"], self.pivots[asset]["low"]
            if not completed:
                return ""
            last = completed[-1]
            if l and last["low"] < min(l[-2:]) and last["close"] > min(l[-2:]):
                return "BUY_SWEEP"
            if h and last["high"] > max(h[-2:]) and last["close"] < max(h[-2:]):
                return "SELL_SWEEP"
            return ""

    def _ema(self, series, period):
        if len(series) < period:
            return []
        ema = [sum(series[:period]) / period]
        m = 2.0 / (period + 1)
        for i in range(period, len(series)):
            ema.append((series[i] - ema[-1]) * m + ema[-1])
        return ema

    def get_adx(self, asset, tf, period=14):
        with self.lock:
            complete = self.get_completed(asset, tf)
            if len(complete) < period * 2:
                return 20.0
            recent = complete[-(period * 3):]
            tr_list, dm_plus, dm_minus = [], [], []
            for i in range(1, len(recent)):
                high, low = recent[i]["high"], recent[i]["low"]
                ph, pl, pc = recent[i-1]["high"], recent[i-1]["low"], recent[i-1]["close"]
                tr = max(high - low, abs(high - pc), abs(low - pc))
                tr_list.append(tr)
                up = high - ph
                down = pl - low
                dm_plus.append(max(up, 0) if up > down else 0)
                dm_minus.append(max(down, 0) if down > up else 0)
            atr = sum(tr_list[:period]) / period
            dp = sum(dm_plus[:period]) / period
            dm = sum(dm_minus[:period]) / period
            dx_list = []
            for i in range(period, len(tr_list)):
                atr = (atr * (period - 1) + tr_list[i]) / period
                dp = (dp * (period - 1) + dm_plus[i]) / period
                dm = (dm * (period - 1) + dm_minus[i]) / period
                if atr > 0:
                    di_p = (dp / atr) * 100
                    di_m = (dm / atr) * 100
                    dx = (abs(di_p - di_m) / (di_p + di_m)) * 100 if (di_p + di_m) > 0 else 0
                    dx_list.append(dx)
            return round(sum(dx_list[-period:]) / len(dx_list[-period:]), 1) if dx_list else 20.0

    def detect_fvg(self, asset):
        with self.lock:
            complete = self.get_completed(asset, 900)
            if len(complete) < 5:
                return []
            fvgs = []
            recent = complete[-25:]
            for i in range(2, len(recent)):
                c1, c2, c3 = recent[i-2], recent[i-1], recent[i]
                if c3["low"] > c1["high"] and c2["close"] > c2["open"]:
                    fvgs.append({"type": "bullish", "upper": c3["low"], "lower": c1["high"]})
                if c3["high"] < c1["low"] and c2["close"] < c2["open"]:
                    fvgs.append({"type": "bearish", "upper": c1["low"], "lower": c3["high"]})
            return fvgs[-5:]

    def detect_order_block(self, asset):
        with self.lock:
            complete = self.get_completed(asset, 900)
            if len(complete) < 15:
                return {}
            atr = self.get_atr(asset, period=14, tf=900)
            if atr <= 0:
                return {}
            recent = complete[-20:]
            for i in range(len(recent) - 2, 1, -1):
                c, next_c = recent[i], recent[i+1]
                if (next_c["high"] - next_c["low"]) > 1.3 * atr:
                    if next_c["close"] > next_c["open"] and c["close"] < c["open"]:
                        return {"type": "bullish", "high": c["high"], "low": c["low"]}
                    elif next_c["close"] < next_c["open"] and c["close"] > c["open"]:
                        return {"type": "bearish", "high": c["high"], "low": c["low"]}
            return {}

    def _calc_rsi(self, closes, period=14):
        if len(closes) < period + 1:
            return 50.0
        deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
        gains = [max(d, 0.0) for d in deltas]
        losses = [abs(min(d, 0.0)) for d in deltas]
        avg_gain = sum(gains[:period]) / period
        avg_loss = sum(losses[:period]) / period
        for i in range(period, len(deltas)):
            avg_gain = (avg_gain * (period - 1) + gains[i]) / period
            avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        if avg_loss == 0:
            return 100.0
        rs = avg_gain / avg_loss
        return round(100.0 - (100.0 / (1.0 + rs)), 2)


# =====================================================================
# INDICATOR CACHE & NEUTRAL CANDLE ENGINE
# =====================================================================
class IndicatorCache:
    def __init__(self, topology):
        self.topology = topology
        self.cache = {}
        self.lock = threading.Lock()
        self.cache_ttl = 30

    def get(self, asset, tf, price=None, volume=None, force_refresh=False):
        key = (asset, tf)
        now = time.time()
        with self.lock:
            if key in self.cache and not force_refresh:
                if now - self.cache[key]['timestamp'] < self.cache_ttl:
                    return self.cache[key]['data']
            data = self._compute(asset, tf)
            self.cache[key] = {'data': data, 'timestamp': now}
            return data

    def _compute(self, asset, tf):
        try:
            with self.topology.lock:
                completed = self.topology.get_completed(asset, tf)
                data = {}
                closes = [c['close'] for c in completed[-150:]]
                if len(closes) >= 20:
                    for p in [9, 20, 21, 50]:
                        if len(closes) >= p:
                            ema_list = self.topology._ema(closes, p)
                            if ema_list:
                                data[f'ema_{p}'] = ema_list[-1]
                data['atr'] = self.topology.get_atr(asset, period=14, tf=tf) or 0.0
                data['adx'] = self.topology.get_adx(asset, tf, period=14) or 20.0
                data['rsi'] = self.topology._calc_rsi(closes) if len(closes) >= 15 else 50.0
                return data
        except Exception as e:
            logger.error(f"Indicator cache error: {e}")
            return {}


class NeutralCandleEngine:
    def __init__(self, topology):
        self.topology = topology

    def detect(self, asset, price, tf=900):
        with self.topology.lock:
            completed = self.topology.get_completed(asset, tf)
            if len(completed) < 2:
                return {'pattern': 'None', 'direction': '', 'score': 0, 'reason': 'Insufficient data'}
            c = completed[-1]
            o, cl, h, l = c['open'], c['close'], c['high'], c['low']
            body = abs(cl - o)
            range_ = h - l
            if range_ <= 0:
                return {'pattern': 'None', 'direction': '', 'score': 0, 'reason': 'Zero range'}
            uw = h - max(o, cl)
            lw = min(o, cl) - l
            bp = body / range_
            pattern, direction, score = 'None', '', 0
            if bp <= 0.08:
                if uw > 2.5 * lw and uw > body:
                    pattern, direction, score = 'GravestoneDoji', 'SELL', 8
                elif lw > 2.5 * uw and lw > body:
                    pattern, direction, score = 'DragonflyDoji', 'BUY', 8
                else:
                    pattern, score = 'Doji', 2
            elif bp <= 0.35:
                if uw > lw * 2.0 and uw > body * 1.5:
                    pattern, direction, score = 'ShootingStar', 'SELL', 8
                elif lw > uw * 2.0 and lw > body * 1.5:
                    pattern, direction, score = 'Hammer', 'BUY', 8
                else:
                    pattern, score = 'SpinningTop', 2
            return {'pattern': pattern, 'direction': direction, 'score': score,
                    'reason': f"{pattern} ({direction or 'neutral'})"}


# =====================================================================
# POSITION SIZING ENGINE
# =====================================================================
class PositionSizingEngine:
    """Survival-first position sizer (AlphaBot v11 PRO).

    Core formula:
        max_loss_usd   = effective_allotment * MAX_RISK_PER_TRADE_PCT%       (budget se chhota ho sakta hai)
        risk_per_unit  = |entry - SL| + entry * SLIPPAGE_PCT                  (slippage/fee cost bhi gino)
        risk_qty       = max_loss_usd / risk_per_unit
        cap_qty        = effective_allotment * min(MAX_LEVERAGE, SURVIVAL_MAX_LEVERAGE) / entry
        final_qty      = floor_to_step(min(risk_qty, cap_qty))

    Survival layers (upar se neeche):
        1. Quality slab      - kamzor setup = chhota size
        2. Counter-trend     - HTF ke khilaf = chhota size
        3. High volatility   - ATR% ya ATR/normal-ATR ratio ucha = chhota size
        4. Defense mode      - loss streak ya peak-se-drawdown = chhota size (hysteresis ke saath)
        5. Loss budget       - daily/weekly limit mein jitna bacha hai (open trades ka risk ghatakar) usse zyada
                               loss wala size kabhi nahi
        6. Portfolio heat    - open risk (TP1 ke baad 0) + naya trade <= cap, same-direction cap
    """

    # 1. PER-SYMBOL INR ALLOTMENT & BASE SETTINGS
    INR_ALLOTMENT = {
        "BTC": 500000.0,   # ₹5,00,000
        "ETH": 50000.0,    # ₹50,000
        "SOL": 50000.0,    # ₹50,000
    }
    USD_INR_RATE = float(os.getenv("USD_INR_RATE", "85.0"))
    ALLOTMENT_MODE = os.getenv("ALLOTMENT_MODE", "survival").lower()  # "survival" | "full"
    RISK_PRESET = os.getenv("RISK_PRESET", "balanced").lower()        # conservative | balanced | aggressive

    # 2. SURVIVAL & RISK PARAMETERS
    MAX_RISK_PER_TRADE_PCT = 1.5     # Max loss per trade, effective allotment ka %
    MIN_COMBINED_MULTIPLIER = 0.25   # Floor taaki stacked penalties har trade ko na maar dein

    QUALITY_SLABS = (
        (85.0, 1.00),   # Extreme   -> 100%
        (70.0, 0.85),   # Strong    -> 85%
        (55.0, 0.65),   # Valid     -> 65%
        (0.0,  0.35),   # Weak      -> 35%
    )

    COUNTER_TREND_PENALTY = 0.55
    HIGH_VOL_ATR_PCT = 3.0           # 1h ATR% (absolute) - extreme volatility
    HIGH_VOL_RATIO = 1.8             # 15m ATR / pichhle ~3 din ka normal ATR (relative volatility)
    HIGH_VOL_PENALTY = 0.65

    DEFENSE_LOSS_STREAK = 2
    DEFENSE_DRAWDOWN_PCT = 3.0       # closed-trade equity curve ke PEAK se girawat
    DEFENSE_EXIT_DRAWDOWN_PCT = 1.5  # drawdown isse neeche aaye tabhi defense (drawdown wala) hatega
    DEFENSE_MULT = 0.45
    DEEP_DRAWDOWN_MULT = 0.25        # drawdown >= 2x trigger: aur bhi chhota size

    PORTFOLIO_HEAT_CAP_PCT = 5.0     # open risk + naya trade, total capital ka %
    SAME_DIRECTION_CAP = 2           # TP1 se pehle ke same-direction trades ki limit

    SURVIVAL_MAX_LEVERAGE = float(os.getenv("SURVIVAL_MAX_LEVERAGE", "5"))
    HARD_RISK_CEILING_PCT = 3.0      # "full" mode mein bhi allotment ka itne % se zyada loss nahi
    LOSS_BUDGET_USE = 0.80           # bache hue daily/weekly budget ka sirf 80% ek trade par
    LOSS_BUDGET_MIN_FRACTION = 0.30  # budget se size 30% se neeche girna pade to trade skip

    MIN_NOTIONAL_MAP = {
        "BTCUSDT": 50.0,
        "ETHUSDT": 20.0,
        "SOLUSDT": 20.0,
        "DEFAULT": 10.0,
    }
    QTY_STEP = {
        "BTCUSDT": 0.001,
        "ETHUSDT": 0.001,
        "SOLUSDT": 0.01,
        "DEFAULT": 0.001,
    }

    PRESETS = {
        "conservative": {
            "MAX_RISK_PER_TRADE_PCT": 1.0,
            "DEFENSE_MULT": 0.30,
            "PORTFOLIO_HEAT_CAP_PCT": 3.0,
            "SAME_DIRECTION_CAP": 1,
        },
        "balanced": {
            "MAX_RISK_PER_TRADE_PCT": 1.5,
            "DEFENSE_MULT": 0.45,
            "PORTFOLIO_HEAT_CAP_PCT": 5.0,
            "SAME_DIRECTION_CAP": 2,
        },
        "aggressive": {
            "MAX_RISK_PER_TRADE_PCT": 2.0,
            "DEFENSE_MULT": 0.60,
            "PORTFOLIO_HEAT_CAP_PCT": 8.0,
            "SAME_DIRECTION_CAP": 3,
        },
    }

    def __init__(self, memory_engine):
        self.memory = memory_engine
        self.last_heat_reason = ""
        self._in_dd_defense = False
        self._eq_cache = (0.0, None)
        self._cache_lock = threading.Lock()
        self.INR_ALLOTMENT = dict(self.INR_ALLOTMENT)
        for sym in list(self.INR_ALLOTMENT):
            raw = os.getenv(f"INR_ALLOT_{sym}")
            if raw:
                try:
                    self.INR_ALLOTMENT[sym] = float(raw)
                except ValueError:
                    logger.warning(f"INR_ALLOT_{sym} galat hai ({raw!r}); default use ho raha hai")
        self.preset = "balanced"
        self.apply_preset(self.RISK_PRESET)

    # CAPITAL / PRESET HELPERS
    def apply_preset(self, name: str):
        key = (name or "balanced").lower()
        if key not in self.PRESETS:
            logger.warning(f"Unknown RISK_PRESET {name!r}; 'balanced' use ho raha hai")
            key = "balanced"
        for attr, val in self.PRESETS[key].items():
            setattr(self, attr, val)
        self.preset = key

    @staticmethod
    def _clean_symbol(symbol: str) -> str:
        return (symbol or "").upper().replace("USDT", "").replace("PERP", "").replace("/", "")

    def total_capital_usd(self) -> float:
        """Saari allotments ka jod (USD). Heat, drawdown aur daily/weekly limit isi par naape jaate hain."""
        total = 0.0
        for a in Config.ASSETS:
            total += self.INR_ALLOTMENT.get(self._clean_symbol(a), 0.0) / max(self.USD_INR_RATE, 1e-9)
        return total if total > 0 else float(Config.ACCOUNT_BALANCE_USD or 1.0)

    def sync_config_balance(self):
        """Config.ACCOUNT_BALANCE_USD ko asli capital se milao (circuit-breaker bhi isi par chalte hain).
        Agar user ne ACCOUNT_BALANCE_USD env khud set kiya hai to use nahi chhedte."""
        if os.getenv("ACCOUNT_BALANCE_USD") is None:
            Config.ACCOUNT_BALANCE_USD = round(self.total_capital_usd(), 2)
            logger.info(
                f"💰 Capital synced: ${Config.ACCOUNT_BALANCE_USD:,.2f} "
                f"(~₹{Config.ACCOUNT_BALANCE_USD * self.USD_INR_RATE:,.0f}) | preset={self.preset}"
            )

    def invalidate_cache(self):
        with self._cache_lock:
            self._eq_cache = (0.0, None)

    # MULTIPLIER HELPERS
    def _get_asset_allotment_usd(self, symbol: str = None, account_balance: float = None) -> float:
        clean = self._clean_symbol(symbol) if symbol else ""
        if clean in self.INR_ALLOTMENT:
            return self.INR_ALLOTMENT[clean] / max(self.USD_INR_RATE, 1e-9)
        # Unknown symbol: poora account nahi, sirf barabar hissa (survival)
        base = account_balance or self.total_capital_usd()
        return base / max(len(Config.ASSETS), 1)

    def _quality_multiplier(self, quality_score: float = None) -> float:
        if quality_score is None:
            return 1.0
        score = float(quality_score)
        if 0.0 <= score <= 1.0:
            score *= 100.0
        score = max(0.0, min(100.0, score))
        for threshold, mult in self.QUALITY_SLABS:
            if score >= threshold:
                return mult
        return self.QUALITY_SLABS[-1][1]

    @staticmethod
    def _is_counter_trend(direction: str, htf_trend: str) -> bool:
        if not direction or not htf_trend:
            return False
        d, h = direction.upper(), str(htf_trend).upper()
        if d in ("BUY", "LONG") and ("BEAR" in h or "DOWN" in h or "SELL" in h or "-3" in h):
            return True
        if d in ("SELL", "SHORT") and ("BULL" in h or "UP" in h or "BUY" in h or "+3" in h):
            return True
        return False

    def _is_high_volatility(self, atr: float, entry: float, vol_ratio: float = None) -> bool:
        if atr and entry and entry > 0 and (atr / entry) * 100.0 >= self.HIGH_VOL_ATR_PCT:
            return True
        return bool(vol_ratio) and vol_ratio >= self.HIGH_VOL_RATIO

    @staticmethod
    def vol_ratio_from_candles(candles: List[dict], period: int = 14, base_bars: int = 288) -> float:
        """Abhi ka ATR / pichhle ~3 din (288 x 15m) ka average TR. 1.0 = normal."""
        seg = candles[-(base_bars + 1):]
        if len(seg) < period + 30:
            return 1.0
        tr = [
            max(
                seg[i]["high"] - seg[i]["low"],
                abs(seg[i]["high"] - seg[i - 1]["close"]),
                abs(seg[i]["low"] - seg[i - 1]["close"]),
            )
            for i in range(1, len(seg))
        ]
        cur = sum(tr[-period:]) / period
        base = sum(tr) / len(tr)
        return (cur / base) if base > 0 else 1.0

    def _equity_stats(self, capital: float) -> dict:
        """Closed trades ke PnL se equity curve: peak aur abhi ka drawdown (30 sec cache)."""
        now = time.time()
        with self._cache_lock:
            ts, cached = self._eq_cache
        if cached is not None and now - ts < 30:
            return cached
        stats = {"peak": capital, "current": capital, "drawdown_pct": 0.0, "trades": 0}
        try:
            db = getattr(self.memory, "sqlite", None)
            series = db.get_closed_pnl_series(500) if (db is not None and hasattr(db, "get_closed_pnl_series")) else []
            eq = peak = capital
            for p in series:
                eq += float(p or 0.0)
                peak = max(peak, eq)
            dd = ((peak - eq) / peak * 100.0) if peak > 0 else 0.0
            stats = {"peak": peak, "current": eq, "drawdown_pct": max(0.0, dd), "trades": len(series)}
        except Exception as e:
            logger.error(f"Equity stats error: {e}")
        with self._cache_lock:
            self._eq_cache = (now, stats)
        return stats

    def _get_defense_state(self, account_balance: float = None) -> Tuple[float, str]:
        mult, reasons = 1.0, []
        try:
            mem = self.memory.get_or_create_state() or {}
            consec = int(mem.get("consecutive_losses", 0) or 0)
            capital = account_balance or self.total_capital_usd()
            dd = self._equity_stats(capital)["drawdown_pct"]

            if dd >= self.DEFENSE_DRAWDOWN_PCT:
                self._in_dd_defense = True
            elif dd < self.DEFENSE_EXIT_DRAWDOWN_PCT:
                self._in_dd_defense = False   # hysteresis: poori tarah recover hone par hi hatao

            if consec >= self.DEFENSE_LOSS_STREAK:
                mult = min(mult, self.DEFENSE_MULT)
                reasons.append(f"LossStreak({consec})")
            if self._in_dd_defense:
                m = self.DEEP_DRAWDOWN_MULT if dd >= 2 * self.DEFENSE_DRAWDOWN_PCT else self.DEFENSE_MULT
                mult = min(mult, m)
                reasons.append(f"Drawdown({dd:.1f}%)")
        except Exception as e:
            logger.error(f"Defense mode check error: {e}")
        return mult, "+".join(reasons)

    def _loss_budget_left(self, capital: float, open_risk_usd: float = 0.0) -> Tuple[Optional[float], str]:
        """Daily/weekly loss limit mein bacha hua budget (USD), open trades ka risk ghatakar."""
        try:
            mem = self.memory.get_or_create_state() or {}
            current = capital + float(mem.get("total_pnl", 0.0) or 0.0)
            left, tag = None, ""
            d0 = float(mem.get("daily_start_balance", 0.0) or 0.0)
            if d0 > 0:
                left = d0 * Config.DAILY_LOSS_LIMIT_PCT / 100.0 - max(0.0, d0 - current)
                tag = "Daily"
            w0 = float(mem.get("weekly_start_balance", 0.0) or 0.0)
            if w0 > 0:
                w_left = w0 * Config.WEEKLY_LOSS_LIMIT_PCT / 100.0 - max(0.0, w0 - current)
                if left is None or w_left < left:
                    left, tag = w_left, "Weekly"
            if left is None:
                return None, ""
            return left - max(0.0, open_risk_usd), tag
        except Exception as e:
            logger.error(f"Loss budget error: {e}")
            return None, ""

    def _get_min_notional(self, symbol: str = None) -> float:
        if symbol:
            return self.MIN_NOTIONAL_MAP.get(symbol.upper().replace("/", ""), self.MIN_NOTIONAL_MAP["DEFAULT"])
        return self.MIN_NOTIONAL_MAP["DEFAULT"]

    def _get_step(self, symbol: str = None) -> float:
        if symbol:
            return self.QTY_STEP.get(symbol.upper().replace("/", ""), self.QTY_STEP["DEFAULT"])
        return self.QTY_STEP["DEFAULT"]

    # CORE SIZING CALCULATION
    def calculate(
        self,
        entry: float,
        sl: float,
        account_balance: float = None,
        symbol: str = None,
        quality_score: float = None,
        direction: str = None,
        htf_trend: str = None,
        atr: float = None,
        vol_ratio: float = None,
        open_risk_usd: float = 0.0,
        counter_trend: Optional[bool] = None,
    ) -> dict:
        entry = float(entry or 0.0)
        raw_risk = abs(entry - float(sl or 0.0))
        if entry <= 0 or raw_risk <= 0:
            return self._skip_result("InvalidSL", risk_per_unit=raw_risk, entry=entry)

        # Cost-aware: SL hit hone par slippage/fee bhi lagti hai, size usi hisaab se
        cost_per_unit = entry * Config.SLIPPAGE_PCT
        risk_per_unit = raw_risk + cost_per_unit

        capital = account_balance or self.total_capital_usd()
        base_allotment = self._get_asset_allotment_usd(symbol=symbol, account_balance=capital)

        q_mult = self._quality_multiplier(quality_score)
        is_ct = counter_trend if counter_trend is not None else self._is_counter_trend(direction, htf_trend)
        ct_penalty = self.COUNTER_TREND_PENALTY if is_ct else 1.0
        hv_penalty = self.HIGH_VOL_PENALTY if self._is_high_volatility(atr, entry, vol_ratio) else 1.0
        defense_mult, defense_reason = self._get_defense_state(account_balance=capital)

        raw_combined_mult = q_mult * ct_penalty * hv_penalty * defense_mult
        combined_mult = max(self.MIN_COMBINED_MULTIPLIER, raw_combined_mult)
        effective_allotment = base_allotment * combined_mult

        full_max_loss = effective_allotment * (self.MAX_RISK_PER_TRADE_PCT / 100.0)
        max_loss_usd = full_max_loss

        # Daily / weekly loss budget: ek trade poora stop hit ho to bhi limit na tute
        budget_note = ""
        budget_left, budget_tag = self._loss_budget_left(capital, open_risk_usd)
        extras_common = {
            "base_allotted_usd": round(base_allotment, 2),
            "effective_allotted_usd": round(effective_allotment, 2),
            "combined_multiplier": round(combined_mult, 3),
            "quality_multiplier": q_mult,
            "counter_trend_penalty": ct_penalty,
            "high_vol_penalty": hv_penalty,
            "defense_mult": defense_mult,
            "defense_reason": defense_reason,
        }
        if budget_left is not None:
            allowed = budget_left * self.LOSS_BUDGET_USE
            if allowed <= 0:
                return self._skip_result(
                    f"{budget_tag}LossBudgetExhausted",
                    risk_per_unit=risk_per_unit,
                    entry=entry,
                    extras=extras_common,
                )
            if allowed < full_max_loss:
                if allowed < self.LOSS_BUDGET_MIN_FRACTION * full_max_loss:
                    return self._skip_result(
                        f"{budget_tag}LossBudgetTooLow({allowed:.2f}USD)",
                        risk_per_unit=risk_per_unit,
                        entry=entry,
                        extras=extras_common,
                    )
                max_loss_usd = allowed
                budget_note = f"{budget_tag}Budget"

        risk_based_qty = max_loss_usd / risk_per_unit
        lev_cap = min(float(getattr(Config, "MAX_LEVERAGE", 5.0)), self.SURVIVAL_MAX_LEVERAGE)
        budget_cap_qty = (effective_allotment * lev_cap) / entry
        hard_cap_qty = (base_allotment * self.HARD_RISK_CEILING_PCT / 100.0) / risk_per_unit

        if self.ALLOTMENT_MODE == "full":
            qty = min(budget_cap_qty, hard_cap_qty)
        else:
            qty = min(risk_based_qty, budget_cap_qty)

        step = self._get_step(symbol)
        qty = math.floor(qty / step + 1e-9) * step   # hamesha neeche round: risk kabhi badhe nahi
        qty = round(qty, 8)

        notional = qty * entry
        min_notional = self._get_min_notional(symbol)
        if qty <= 0 or notional < min_notional:
            res = dict(extras_common)
            res.update({
                "max_loss_usd": round(max_loss_usd, 2),
                "risk_based_qty": round(risk_based_qty, 6),
                "budget_cap_qty": round(budget_cap_qty, 6),
            })
            return self._skip_result(
                f"BelowMinNotional({notional:.2f}<{min_notional})",
                risk_per_unit=risk_per_unit,
                entry=entry,
                extras=res,
            )

        final_risk_usd = qty * risk_per_unit
        parts = []
        if q_mult < 1.0:
            parts.append(f"Q×{q_mult}")
        if ct_penalty < 1.0:
            parts.append(f"CT×{ct_penalty}")
        if hv_penalty < 1.0:
            parts.append(f"HV×{hv_penalty}")
        if defense_mult < 1.0:
            parts.append(f"DEF×{defense_mult}({defense_reason})")
        if budget_note:
            parts.append(budget_note)
        if budget_cap_qty < risk_based_qty:
            parts.append(f"Lev≤{lev_cap:g}x")

        result = dict(extras_common)
        result.update({
            "quantity": qty,
            "risk_usd": round(final_risk_usd, 2),
            "risk_inr": round(final_risk_usd * self.USD_INR_RATE, 2),
            "notional": round(notional, 2),
            "notional_inr": round(notional * self.USD_INR_RATE, 2),
            "max_loss_usd": round(max_loss_usd, 2),
            "cost_usd": round(qty * cost_per_unit, 2),
            "risk_pct_of_allotment": round(final_risk_usd / base_allotment * 100.0, 3) if base_allotment > 0 else 0.0,
            "risk_pct_of_capital": round(final_risk_usd / capital * 100.0, 3) if capital > 0 else 0.0,
            "risk_based_qty": round(risk_based_qty, 6),
            "budget_cap_qty": round(budget_cap_qty, 6),
            "lev_cap": lev_cap,
            "leverage_used": round(notional / base_allotment, 2) if base_allotment > 0 else 0.0,
            "size_note": " · ".join(parts),
            "skipped": False,
            "skip_reason": "",
        })
        return result

    @staticmethod
    def _skip_result(reason: str, risk_per_unit: float = 0.0, entry: float = 0.0, extras: dict = None) -> dict:
        base = {
            "quantity": 0.0,
            "risk_usd": 0.0,
            "risk_inr": 0.0,
            "notional": 0.0,
            "max_loss_usd": 0.0,
            "size_note": "",
            "skipped": True,
            "skip_reason": reason,
            "error": reason,
        }
        if extras:
            base.update(extras)
        return base

    # PORTFOLIO HEAT & DIRECTIONAL CONCENTRATION
    @staticmethod
    def open_risk(trades) -> float:
        """Abhi khula asli risk. TP1 ke baad SL entry par hota hai, isliye us trade ka risk 0 maana jata hai."""
        total = 0.0
        for t in trades:
            if t.get("tp1_hit", False):
                continue
            total += float(t.get("risk_usd", 0) or 0)
        return total

    def check_portfolio(
        self,
        active_trades,
        new_direction: str = None,
        new_risk_usd: float = 0.0,
    ) -> Tuple[bool, float, str]:
        trades = list(active_trades.values()) if isinstance(active_trades, dict) else list(active_trades or [])
        capital = self.total_capital_usd()
        open_risk = self.open_risk(trades)
        heat_pct = (open_risk / capital * 100.0) if capital > 0 else 0.0
        heat_after = ((open_risk + max(0.0, new_risk_usd)) / capital * 100.0) if capital > 0 else 0.0

        same_dir_count = 0
        if new_direction:
            nd = new_direction.upper()
            same_dir_count = sum(
                1
                for t in trades
                if str(t.get("direction", "")).upper() == nd and not t.get("tp1_hit", False)
            )

        if heat_after > self.PORTFOLIO_HEAT_CAP_PCT:
            reason = f"HeatCap({heat_after:.2f}%>{self.PORTFOLIO_HEAT_CAP_PCT}%)"
            self.last_heat_reason = reason
            return False, round(heat_pct, 2), reason

        if new_direction and same_dir_count >= self.SAME_DIRECTION_CAP:
            reason = f"SameDirCap({same_dir_count}>={self.SAME_DIRECTION_CAP})"
            self.last_heat_reason = reason
            return False, round(heat_pct, 2), reason

        self.last_heat_reason = ""
        return True, round(heat_pct, 2), ""

    def portfolio_heat_ok(self, active_trades, new_direction: str = None) -> Tuple[bool, float]:
        """Purane 2-tuple callers ke liye wrapper."""
        ok, heat_pct, _ = self.check_portfolio(active_trades, new_direction=new_direction)
        return ok, heat_pct

    # DASHBOARD STATUS
    def status(self, active_trades=None) -> dict:
        capital = self.total_capital_usd()
        trades = list(active_trades.values()) if isinstance(active_trades, dict) else list(active_trades or [])
        open_risk = self.open_risk(trades)
        stats = self._equity_stats(capital)
        defense_mult, defense_reason = self._get_defense_state(account_balance=capital)
        left, tag = self._loss_budget_left(capital, open_risk)
        assets = []
        for a in Config.ASSETS:
            usd = self._get_asset_allotment_usd(a, capital)
            assets.append({
                "asset": a,
                "allotment_inr": round(usd * self.USD_INR_RATE, 0),
                "max_risk_inr_full_size": round(usd * self.MAX_RISK_PER_TRADE_PCT / 100.0 * self.USD_INR_RATE, 0),
            })
        return {
            "preset": self.preset,
            "mode": self.ALLOTMENT_MODE,
            "capital_usd": round(capital, 2),
            "capital_inr": round(capital * self.USD_INR_RATE, 0),
            "open_risk_usd": round(open_risk, 2),
            "heat_pct": round(open_risk / capital * 100.0, 2) if capital > 0 else 0.0,
            "heat_cap_pct": self.PORTFOLIO_HEAT_CAP_PCT,
            "drawdown_pct": round(stats["drawdown_pct"], 2),
            "closed_trades_counted": stats["trades"],
            "defense_mult": defense_mult,
            "defense_reason": defense_reason,
            "loss_budget_left_usd": (round(left, 2) if left is not None else None),
            "loss_budget_scope": tag,
            "max_leverage": min(float(getattr(Config, "MAX_LEVERAGE", 5.0)), self.SURVIVAL_MAX_LEVERAGE),
            "max_risk_per_trade_pct": self.MAX_RISK_PER_TRADE_PCT,
            "assets": assets,
        }
        
# =====================================================================
# INSTITUTIONAL SIGNAL ENGINE
# =====================================================================
class InstitutionalSignalEngine:
    def __init__(self, topology, futures_stream, absorption_meter, neutral_engine):
        self.topology = topology
        self.futures = futures_stream
        self.absorption = absorption_meter
        self.neutral = neutral_engine
        self.multi_oi = MultiExchangeOIFetcher()
        self._cvd_history = {a: deque(maxlen=20) for a in Config.ASSETS}
        self.xray_brain = None
        if HAS_XRAY_BRAIN:
            try:
                _xray = AdvancedCandleXRay(
                    topology=self.topology,
                    futures_stream=self.futures,
                    multi_oi=self.multi_oi,
                )
                self.xray_brain = WickPatternBrain(
                    topology=self.topology,
                    xray=_xray,
                    telegram=globals().get("telegram"),
                    db_path=Config.DB_PATH,
                    mongo_db=getattr(self.futures, "mongo", None),
                )
            except Exception as e:
                logger.error(f"WickPatternBrain init error: {e}")
                self.xray_brain = None

    @staticmethod
    def get_ist_session() -> Tuple[str, int]:
        now_ist = datetime.now(Config.IST)
        m = now_ist.hour * 60 + now_ist.minute
        if 90 <= m < 390:
            return "DEAD_ZONE", -5
        if m >= 1050 or m < 90:
            return "LONDON_NY_PRIME", 5
        return "ASIA_EUROPE", 0

    def get_oi_quadrant(self, asset: str, price_change: float) -> Tuple[str, str]:
        oi_delta = self.futures.get_oi_trend(asset.lower())
        if price_change >= 0 and oi_delta > 0:
            return "NEW_LONGS", "🟢 New Longs"
        elif price_change >= 0 and oi_delta < 0:
            return "SHORT_COVERING", "⚠️ Short Covering"
        elif price_change < 0 and oi_delta > 0:
            return "NEW_SHORTS", "🔴 New Shorts"
        elif price_change < 0 and oi_delta < 0:
            return "LONG_LIQUIDATION", "⚠️ Long Liq"
        return "NEUTRAL", "⚪ Neutral"

    def _detect_regime(self, asset, price, last_15m_vol, c15, rsi_15, ema20_15, atr_15, oi_data):
        result = {"regime": "RANGE", "parabolic": False, "overextended": False,
                  "vol_expansion": False, "oi_expanding": False}
        if len(c15) < 20:
            return result
        vol_ma = sum(c['volume'] for c in c15[-20:]) / 20.0
        result["vol_expansion"] = vol_ma > 0 and last_15m_vol > (vol_ma * Config.VOLUME_EXPANSION_RATIO)
        dist_pct = (abs(price - ema20_15) / ema20_15 * 100) if ema20_15 > 0 else 0
        atr_pct = (atr_15 / price * 100) if price > 0 else 1.0
        result["parabolic"] = (
            result["vol_expansion"] and
            (rsi_15 >= Config.PARABOLIC_RSI_THRESHOLD or rsi_15 <= (100 - Config.PARABOLIC_RSI_THRESHOLD)) and
            dist_pct > (0.8 * atr_pct)
        )
        result["overextended"] = (
            dist_pct > (Config.OVEREXTENSION_ATR_MULT * atr_pct) and
            not result["vol_expansion"]
        )
        valid_oi = [v for v in oi_data.values() if v is not None and v > 0]
        oi_trend = self.futures.get_oi_trend(asset.lower())
        result["oi_expanding"] = len(valid_oi) >= 1 and oi_trend >= 0
        if result["parabolic"] and result["oi_expanding"]:
            result["regime"] = "MOMENTUM"
        elif result["overextended"]:
            result["regime"] = "REVERSAL"
        return result

    def _resolve_direction(self, price, ema20_15, ema50_15, ema20_1h, ema50_1h, last_close_1h, rsi_15, regime):
        """Direction + trend score. EMA-cross ke lag se bachne ke liye price/1h-close wale fast rules bhi hain."""
        bull15 = ema20_15 > ema50_15
        bull1h = ema20_1h > ema50_1h
        if bull15 and bull1h and rsi_15 >= 50:
            return "BUY", 22, ""
        if (not bull15) and (not bull1h) and rsi_15 <= 50:
            return "SELL", 22, ""
        # EMA cross abhi nahi hua par price dono EMA ke paar aur 1h close bhi EMA20 ke paar = asli move
        if price < ema20_15 and price < ema50_15 and last_close_1h < ema20_1h and rsi_15 <= 46:
            return "SELL", 20, "Fast Breakdown (EMA lag bypass)"
        if price > ema20_15 and price > ema50_15 and last_close_1h > ema20_1h and rsi_15 >= 54:
            return "BUY", 20, "Fast Breakout (EMA lag bypass)"
        if bull15 and rsi_15 >= 60 and price > ema20_15:
            return "BUY", 18, "15m Fast Breakout"
        if (not bull15) and rsi_15 <= 40 and price < ema20_15:
            return "SELL", 18, "15m Fast Breakdown"
        if regime["regime"] == "REVERSAL" and (rsi_15 >= 74 or rsi_15 <= 26):
            return ("SELL" if rsi_15 >= 74 else "BUY"), 18, "Extreme RSI Reversal"
        return None

    def evaluate(self, asset: str, price: float, volume: float, btc_state: dict = None):
        oi_data = self.multi_oi.fetch_composite_oi(asset)
        abs_meter = self.absorption.get_meter(asset)
        neutral_info = self.neutral.detect(asset, price, tf=900)
        funding_rate = self.futures.get_funding_rate(asset.lower())
        ob_imbalance = self.futures.get_ob_imbalance(asset.lower())
        session_name, session_mod = self.get_ist_session()

        current_cvd = self.futures.get_cvd(asset.lower())
        self._cvd_history[asset].append(current_cvd)
        cvd_roc, cvd_roc_raw = self.futures.get_cvd_roc(asset.lower(), Config.CVD_ROC_WINDOW_SEC)
        cvd_min = float(getattr(Config, "CVD_ROC_MIN_NORM", 0.15))   # isse chhota = noise, bonus nahi

        breakdown = {"Session": session_name, "CVDRoC": round(cvd_roc, 2), "CVDRoCRaw": round(cvd_roc_raw, 2)}
        with self.topology.lock:
            c15 = self.topology.get_completed(asset, 900)
            if len(c15) < 55:
                return {"status": "NO SETUP", "direction": None, "score": 0,
                        "reason": "Insufficient 15m data", "breakdown": {}}
            c1h = self.topology.get_completed(asset, 3600)
            if len(c1h) < 55:
                return {"status": "NO SETUP", "direction": None, "score": 0,
                        "reason": "Insufficient 1h data", "breakdown": {}}

            closes_15 = [c['close'] for c in c15[-150:]]
            closes_1h = [c['close'] for c in c1h[-150:]]
            last_15m_vol = c15[-1]["volume"]
            price_change_15m = c15[-1]["close"] - c15[-1]["open"]

            ema20_15 = self.topology._ema(closes_15, 20)[-1]
            ema50_15 = self.topology._ema(closes_15, 50)[-1]
            ema20_1h = self.topology._ema(closes_1h, 20)[-1]
            ema50_1h = self.topology._ema(closes_1h, 50)[-1]
            rsi_15 = self.topology._calc_rsi(closes_15, 14)
            atr_15 = self.topology.get_atr(asset, period=14, tf=900) or (price * 0.008)

            regime = self._detect_regime(asset, price, last_15m_vol, c15, rsi_15, ema20_15, atr_15, oi_data)
            breakdown["Regime"] = regime["regime"]

            if (regime["regime"] == "RANGE" and not regime["vol_expansion"]
                    and abs(price - ema20_15) <= (Config.ATR_NOISE_MULTIPLIER * atr_15)):
                return {"status": "NO SETUP", "direction": None, "score": 0,
                        "reason": "Chop Zone: Near EMA20", "breakdown": breakdown}

            resolved = self._resolve_direction(price, ema20_15, ema50_15, ema20_1h, ema50_1h,
                                               closes_1h[-1], rsi_15, regime)
            if resolved is None:
                return {"status": "NO SETUP", "direction": None, "score": 0,
                        "reason": "MTF Trend Conflict", "breakdown": breakdown}
            direction, trend_score, trend_notice = resolved
            if trend_notice:
                breakdown["TrendNotice"] = trend_notice

            trend_score = max(5, min(25, trend_score + (3 if session_mod > 0 else session_mod)))
            breakdown["Trend"] = trend_score

            loc_score, loc_reasons = 0, []
            sr = self.topology.support_resistance[asset]
            nearest_support = max(sr["support"]) if sr["support"] else None
            nearest_resistance = min(sr["resistance"]) if sr["resistance"] else None
            dist_from_ema = (abs(price - ema20_15) / ema20_15 * 100) if ema20_15 > 0 else 0
            atr_pct = (atr_15 / price * 100) if price > 0 else 1.0

            if regime["regime"] == "MOMENTUM":
                loc_score += 16 if dist_from_ema > atr_pct else 12
                loc_reasons.append("MomentumZone")
            elif regime["regime"] == "REVERSAL":
                if direction == "SELL" and nearest_resistance and abs(price - nearest_resistance) <= 1.5 * atr_15:
                    loc_score += 16
                    loc_reasons.append("ResistanceReversal")
                elif direction == "BUY" and nearest_support and abs(price - nearest_support) <= 1.5 * atr_15:
                    loc_score += 16
                    loc_reasons.append("SupportReversal")
            else:
                if direction == "BUY" and nearest_support and abs(price - nearest_support) <= 1.8 * atr_15:
                    loc_score += 12
                    loc_reasons.append("NearSupport")
                elif direction == "SELL" and nearest_resistance and abs(price - nearest_resistance) <= 1.8 * atr_15:
                    loc_score += 12
                    loc_reasons.append("NearResistance")

            ob = self.topology.detect_order_block(asset)
            if ob:
                if direction == "BUY" and ob.get("type") == "bullish" and ob["low"] * 0.995 <= price <= ob["high"] * 1.008:
                    loc_score += 8
                    loc_reasons.append("BullishOB")
                elif direction == "SELL" and ob.get("type") == "bearish" and ob["low"] * 0.992 <= price <= ob["high"] * 1.005:
                    loc_score += 8
                    loc_reasons.append("BearishOB")

            fvgs = self.topology.detect_fvg(asset)
            for fvg in fvgs:
                if direction == "BUY" and fvg["type"] == "bullish" and fvg["lower"] <= price <= fvg["upper"] * 1.005:
                    loc_score += 6
                    loc_reasons.append("BullishFVG")
                    break
                elif direction == "SELL" and fvg["type"] == "bearish" and fvg["lower"] * 0.995 <= price <= fvg["upper"]:
                    loc_score += 6
                    loc_reasons.append("BearishFVG")
                    break

            anchor_ok, _ = self.topology.check_anchor_line_retest(asset, price, direction)
            if anchor_ok:
                loc_score += 6
                loc_reasons.append("HighVolAnchor")

            loc_score = min(loc_score, 25)
            breakdown["Location"] = loc_score
            breakdown["LocationDetails"] = " | ".join(loc_reasons) if loc_reasons else "Standard"

            flow_score, flow_reasons = 0, []
            quad_code, quad_label = self.get_oi_quadrant(asset, price_change_15m)
            breakdown["OIQuadrant"] = quad_code

            if direction == "BUY":
                if quad_code == "NEW_LONGS":
                    flow_score += 10
                    flow_reasons.append("OI:NewLongs")
                elif quad_code == "SHORT_COVERING" and regime["regime"] != "REVERSAL":
                    flow_score -= 6
                    flow_reasons.append("OI:ShortCoverTrap")
            else:
                if quad_code == "NEW_SHORTS":
                    flow_score += 10
                    flow_reasons.append("OI:NewShorts")
                elif quad_code == "LONG_LIQUIDATION" and regime["regime"] != "REVERSAL":
                    flow_score -= 6
                    flow_reasons.append("OI:LongLiqTrap")

            if direction == "BUY":
                if funding_rate > Config.EXTREME_FUNDING_RATE:
                    flow_score -= 8
                    flow_reasons.append("CrowdedLongFunding")
                elif funding_rate < 0:
                    flow_score += 5
                    flow_reasons.append("NegFundingSqueeze")
            else:
                if funding_rate < -Config.EXTREME_FUNDING_RATE:
                    flow_score -= 8
                    flow_reasons.append("CrowdedShortFunding")
                elif funding_rate > Config.EXTREME_FUNDING_RATE:
                    flow_score += 5
                    flow_reasons.append("PosFundingFlush")

            if direction == "BUY" and ob_imbalance >= Config.OB_BULL_IMBALANCE:
                flow_score += 6
                flow_reasons.append(f"OB_BidWall({ob_imbalance}x)")
            elif direction == "SELL" and ob_imbalance <= Config.OB_BEAR_IMBALANCE:
                flow_score += 6
                flow_reasons.append(f"OB_AskWall({ob_imbalance}x)")

            if regime["vol_expansion"]:
                flow_score += 5
                flow_reasons.append("VolExpansion")

            if direction == "BUY" and cvd_roc >= cvd_min:
                flow_score += 5
                flow_reasons.append(f"CVD_ROC+({cvd_roc:.2f}x)")
            elif direction == "SELL" and cvd_roc <= -cvd_min:
                flow_score += 5
                flow_reasons.append(f"CVD_ROC-({cvd_roc:.2f}x)")

            if abs_meter.get("direction") == direction and abs_meter.get("score", 0) >= Config.ABSORPTION_MIN_SCORE:
                flow_score += 4
                flow_reasons.append(f"Absorption({abs_meter['score']})")

            flow_score = max(0, min(flow_score, 30))
            breakdown["VolumeOrderFlow"] = flow_score
            breakdown["VolFlowDetails"] = " | ".join(flow_reasons) if flow_reasons else "Neutral"

            struct_score, struct_reasons = 0, []
            if self.topology.choch.get(asset, False):
                struct_score += 5
                struct_reasons.append("CHoCH")
            bos = self.topology.bos[asset]["direction"]
            if (direction == "BUY" and bos == "UP") or (direction == "SELL" and bos == "DOWN"):
                struct_score += 5
                struct_reasons.append("BOS")

            sweep = self.topology.detect_liquidity_sweep(asset, price)
            if (direction == "BUY" and sweep == "BUY_SWEEP") or (direction == "SELL" and sweep == "SELL_SWEEP"):
                struct_score += 6
                struct_reasons.append(sweep)

            patterns = self.topology.detect_candle_patterns(asset, tf=900)
            if direction == "BUY" and ("bullish_pinbar" in patterns or "bullish_engulfing" in patterns):
                struct_score += 4
                struct_reasons.append("BullishCandle")
            elif direction == "SELL" and ("bearish_pinbar" in patterns or "bearish_engulfing" in patterns):
                struct_score += 4
                struct_reasons.append("BearishCandle")

            if neutral_info.get("direction") == direction:
                struct_score += 3
                struct_reasons.append(neutral_info["pattern"])

            if asset != "BTCUSDT" and btc_state:
                btc_t15 = btc_state.get("trend", "NEUTRAL")
                btc_t1h = btc_state.get("htf_trend", "NEUTRAL")
                if direction == "BUY" and btc_t15 == "BEARISH" and btc_t1h == "BEARISH":
                    struct_score -= 8
                    struct_reasons.append("BTC_BearHeadwind")
                elif direction == "SELL" and btc_t15 == "BULLISH" and btc_t1h == "BULLISH":
                    struct_score -= 8
                    struct_reasons.append("BTC_BullHeadwind")
                elif (direction == "BUY" and btc_t15 == "BULLISH") or (direction == "SELL" and btc_t15 == "BEARISH"):
                    struct_score += 4
                    struct_reasons.append("BTC_KingAligned")

        if dist_from_ema < (2.2 * atr_pct):
            struct_score += 4

        struct_score = max(0, min(struct_score, 20))
        breakdown["CandleStructure"] = struct_score
        breakdown["StructureDetails"] = " | ".join(struct_reasons) if struct_reasons else "None"

        total_score = trend_score + loc_score + flow_score + struct_score
        breakdown["Total"] = total_score
        breakdown["Direction"] = direction
        brain_blocked = False
        p_name = "NONE"
        require_pat = getattr(Config, "REQUIRE_PATTERN_CONFIRMATION", False)
        if self.xray_brain is not None:
            try:
                brain_res = self.xray_brain.evaluate_pattern(
                    asset=asset,
                    price=price,
                    ema20_15=ema20_15,
                    ema50_15=ema50_15,
                    ema20_1h=ema20_1h,
                    ema50_1h=ema50_1h,
                )
            except Exception as e:
                logger.error(f"Pattern brain error: {e}")
                brain_res = {}
            p_name = brain_res.get("pattern", "NONE")
            p_bonus = int(brain_res.get("bonus", 0) or 0)
            if require_pat and p_name in ("NONE", "NORMAL_SCAN", ""):
                brain_blocked = True
            elif direction == "BUY" and brain_res and not brain_res.get("allow_buy", False):
                if require_pat:
                    brain_blocked = True
                else:
                    total_score -= 6
                    breakdown["PatternBrainPenalty"] = -6
            elif direction == "SELL" and brain_res and not brain_res.get("allow_sell", False):
                if require_pat:
                    brain_blocked = True
                else:
                    total_score -= 6
                    breakdown["PatternBrainPenalty"] = -6
            elif p_bonus:
                total_score += p_bonus
                breakdown["PatternBrain"] = p_bonus
        elif require_pat:
            brain_blocked = True
        breakdown["Pattern"] = p_name
        breakdown["Total"] = total_score

        if regime["regime"] == "MOMENTUM":
            te, th, tv = 72, 60, 52
        elif regime["regime"] == "REVERSAL":
            te, th, tv = 78, 66, 58
        else:
            te, th, tv = Config.SCORE_EXTREME, Config.SCORE_HIGH, Config.SCORE_VALID

        if session_name == "DEAD_ZONE":
            tv += 6
            th += 5
        if brain_blocked:
            status = "REJECTED"
        elif total_score >= te:
            status = "EXTREME"
        elif total_score >= th:
            status = "HIGH"
        elif total_score >= tv:
            status = "VALID"
        elif total_score >= Config.SCORE_WATCH:
            status = "WATCH"
        else:
            status = "REJECTED"

        p_tag = f" | Pat:{p_name}" if p_name and p_name != "NONE" else ""
        reason = (f"{session_name} {quad_code}{p_tag} | T:{trend_score} L:{loc_score} "
                  f"F:{flow_score} S:{struct_score} | CVD-ROC:{cvd_roc:+.2f}x (raw {cvd_roc_raw:+.0f})")
        return {
            "status": status, "direction": direction, "score": total_score,
            "reason": reason, "breakdown": breakdown, "patterns": patterns,
            "oi_quadrant": quad_label
        }

# =====================================================================
# SL / TP -> smart_sl.py (SmartSLBrain). Purana DynamicStopLoss yahan se hata diya.
# =====================================================================


# =====================================================================
# 5M PENDING QUEUE
# =====================================================================
class PendingVerificationQueue:
    def __init__(self, topology, futures_stream, memory_engine, correlation_fn):
        self.topology = topology
        self.futures = futures_stream
        self.memory = memory_engine
        self.correlation_fn = correlation_fn
        self.pending = {}
        self.verified = []
        self.rejected_pending = []
        self.lock = threading.Lock()

    def add_signal(self, signal_data):
        with self.lock:
            asset = signal_data['asset']
            completed = self.topology.get_completed(asset, 300)
            if len(completed) < 2:
                return False
            signal_data['base_volume'] = completed[-1]["volume"]
            signal_data['added_5m_ts'] = completed[-1]["timestamp"]
            signal_data['candles_verified'] = 0
            signal_data['start_price'] = signal_data['entry']
            key = f"{asset}_{signal_data['direction']}_{int(time.time())}"
            self.pending[key] = signal_data
            return key

    def check_pending(self, asset):
        to_remove = []
        with self.lock:
            completed = self.topology.get_completed(asset, 300)
            if len(completed) < 2:
                return []
            latest = completed[-1]

            mem = self.memory.get_or_create_state()
            mcb_until = int(mem.get("mcb_until_ts", 0))
            mcb_active = mcb_until > int(time.time())
            daily_cb_until = int(mem.get("daily_cb_until_ts", 0))
            weekly_cb_until = int(mem.get("weekly_cb_until_ts", 0))
            now_ts = int(time.time())
            daily_cb_active = daily_cb_until > now_ts
            weekly_cb_active = weekly_cb_until > now_ts
            cb_active = mcb_active or daily_cb_active or weekly_cb_active

            for key, data in list(self.pending.items()):
                if data['asset'] != asset:
                    continue
                if latest["timestamp"] <= data.get("added_5m_ts", 0):
                    continue

                data['candles_verified'] += 1
                data['added_5m_ts'] = latest["timestamp"]
                limit = data.get('pending_candles', Config.PENDING_VERIFICATION_CANDLES)
                vol_decay = data.get('volume_decay_threshold', Config.VOLUME_DECAY_THRESHOLD)

                if cb_active:
                    data['reject_reason'] = "MCB/CB activated during pending wait"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue

                if data['base_volume'] > 0 and latest["volume"] < data['base_volume'] * (1.0 - vol_decay):
                    data['reject_reason'] = "5m Verify Failed: Volume Decay"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue

                ob_ratio = self.futures.get_ob_imbalance(asset.lower())
                if data['direction'] == 'BUY' and ob_ratio < Config.PENDING_OB_MIN:
                    data['reject_reason'] = f"5m Verify Failed: Ask Wall ({ob_ratio}x)"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue
                elif data['direction'] == 'SELL' and ob_ratio > Config.PENDING_OB_MAX:
                    data['reject_reason'] = f"5m Verify Failed: Bid Wall ({ob_ratio}x)"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue

                close_5m = latest['close']
                atr_5m = self.topology.get_atr(asset, period=14, tf=300) or (data['start_price'] * 0.005)
                max_adverse = 0.85 * atr_5m

                if data['direction'] == 'BUY' and (data['start_price'] - close_5m) > max_adverse:
                    data['reject_reason'] = "5m Verify Failed: Bearish Breakdown"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue
                elif data['direction'] == 'SELL' and (close_5m - data['start_price']) > max_adverse:
                    data['reject_reason'] = "5m Verify Failed: Bullish Breakout"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue

                drift = abs(close_5m - data['start_price'])
                if drift > Config.PENDING_DRIFT_ATR_MULT * atr_5m:
                    data['reject_reason'] = f"5m Verify Failed: Entry Drift {drift:.2f} > {Config.PENDING_DRIFT_ATR_MULT}*ATR5"
                    self.rejected_pending.append(data)
                    to_remove.append(key)
                    continue

                if data['candles_verified'] >= limit:
                    data['entry'] = close_5m
                    self.verified.append(data)
                    to_remove.append(key)

            for key in to_remove:
                self.pending.pop(key, None)
            return to_remove

    def clear_all(self, reason="Circuit Breaker"):
        with self.lock:
            for key, data in list(self.pending.items()):
                data['reject_reason'] = reason
                self.rejected_pending.append(data)
            self.pending.clear()

    def get_verified_signals(self):
        with self.lock:
            ready = self.verified[:]
            self.verified = []
            return ready

    def get_rejected_pending(self):
        with self.lock:
            r = self.rejected_pending[:]
            self.rejected_pending = []
            return r


# =====================================================================
# TRADE HEALTH & ABSORPTION METER
# =====================================================================
class TradeHealthEngine:
    def __init__(self, topology, cache):
        self.topology = topology
        self.cache = cache

    def calculate_health(self, trade):
        try:
            asset = trade['asset']
            direction = trade['direction']
            entry = trade['entry']
            with self.topology.lock:
                current = self.topology.history[asset][-1]['price'] if self.topology.history.get(asset) else entry
                atr = self.topology.get_atr(asset, period=14, tf=3600) or (entry * 0.01)
            unrealized = (current - entry) if direction == "BUY" else (entry - current)
            drawdown_pct = -unrealized / (atr * 2.0) if unrealized < 0 else 0
            health_dd = max(0, 100 - drawdown_pct * 50)
            duration_min = (time.time() - trade.get('entry_time', time.time())) / 60.0
            if duration_min > Config.TRADE_HEALTH_STALE_MINUTES and unrealized <= 0:
                health_time = max(0, 100 - (duration_min - Config.TRADE_HEALTH_STALE_MINUTES) * 1.5)
            else:
                health_time = 100
            ind1h = self.cache.get(asset, 3600, current)
            ema9 = ind1h.get('ema_9', current)
            ema21 = ind1h.get('ema_21', current)
            trend_bull = ema9 > ema21
            health_trend = 100 if ((direction == "BUY" and trend_bull) or (direction == "SELL" and not trend_bull)) else 75
            health = health_dd * 0.5 + health_time * 0.3 + health_trend * 0.2
            return max(0, min(100, int(health)))
        except Exception as e:
            logger.error(f"Health calc error: {e}")
            return 100


class MarketAbsorptionMeter:
    def __init__(self, futures_stream, topology):
        self.futures = futures_stream
        self.topology = topology
        self.meter_state = {a: {"score": 0, "direction": "", "last_update": 0} for a in Config.ASSETS}
        self.lock = threading.Lock()

    def update_meter(self, asset, price):
        sym = asset.lower()
        oi_trend = self.futures.get_oi_trend(sym)
        cvd = self.futures.get_cvd(sym)
        liqs = self.futures.get_liquidations(asset, 120)
        score, direction = 0, ""
        if oi_trend > 0 and cvd > 0:
            score += 45
            direction = "BUY"
        elif oi_trend < 0 and cvd < 0:
            score += 45
            direction = "SELL"
        elif cvd > 0:
            direction = "BUY"
            score += 25
        elif cvd < 0:
            direction = "SELL"
            score += 25
        sell_liqs = sum(1 for l in liqs if l['side'] == 'SELL')
        buy_liqs = sum(1 for l in liqs if l['side'] == 'BUY')
        if direction == "BUY" and sell_liqs > 0:
            score += 25
        elif direction == "SELL" and buy_liqs > 0:
            score += 25
        anchor_ok, _ = self.topology.check_anchor_line_retest(asset, price)
        if anchor_ok:
            score += 20
        score = min(100, max(0, score))
        if score < 30:
            direction = ""
        with self.lock:
            self.meter_state[asset] = {"score": score, "direction": direction, "last_update": int(time.time())}
        return {"score": score, "direction": direction}

    def get_meter(self, asset):
        with self.lock:
            return dict(self.meter_state.get(asset, {"score": 0, "direction": ""}))

    def get_strong_opposite(self, asset, current_direction):
        m = self.get_meter(asset)
        if m["score"] >= Config.ABSORPTION_EXIT_SCORE:
            if current_direction == "BUY" and m["direction"] == "SELL":
                return True
            if current_direction == "SELL" and m["direction"] == "BUY":
                return True
        return False


# =====================================================================
# TELEGRAM PIPELINE
# =====================================================================
class TelegramPipeline:
    def __init__(self, orch=None):
        self.token = Config.TELEGRAM_BOT_TOKEN
        self.chat_id = Config.TELEGRAM_CHAT_ID
        self.orch = orch
        self.queue = queue.Queue()
        threading.Thread(target=self._worker, daemon=True).start()

    def _worker(self):
        while True:
            item = self.queue.get()
            if not self.token or not self.chat_id:
                continue
            try:
                if isinstance(item, dict):
                    requests.post(f"https://api.telegram.org/bot{self.token}/sendMessage", data=item, timeout=10)
                else:
                    requests.post(f"https://api.telegram.org/bot{self.token}/sendMessage",
                                  data={"chat_id": self.chat_id, "text": item, "parse_mode": "HTML"}, timeout=10)
            except Exception as e:
                logger.error(f"Telegram send error: {e}")

    def send_message(self, text):
        self.queue.put(text)

    def fire_signal(self, asset, direction, price, sl, tp1, tp2, tp3, logic, news,
                    score, trade_id, session, rr, regime, signal_token=None, tier="HIGH", quantity=0.0, runner=False):
        tp3_label = (f"🏃 TP3 ({Config.TP3_PCT:.2f}% - 20% Runner)" if runner
                     else f"🚀 TP3 ({Config.TP3_PCT:.2f}% - 20%)")
        dir_emoji = "🟢 LONG / BUY" if direction == "BUY" else "🔴 SHORT / SELL"
        tier_badge = "🔥 EXTREME" if tier == "EXTREME" else ("⚡ HIGH" if tier == "HIGH" else "✅ VALID")
        msg = (
            f"🏛️ <b>ALPHABOT v11.0 PRO SIGNAL</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🪙 <b>{Config.DISPLAY_NAMES.get(asset, asset)}</b> | <b>{regime}</b>\n"
            f"📌 <b>{dir_emoji}</b>\n"
            f"🏆 <b>Quality:</b> {tier_badge} ({score}/100)\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>Entry:</b> <code>{price:.2f}</code>\n"
            f"🛑 <b>SL ({abs(price - sl) / price * 100:.2f}%):</b> <code>{sl:.2f}</code>\n"
            f"🎯 <b>TP1 ({Config.TP1_PCT:.2f}% - 50%):</b> <code>{tp1:.2f}</code>\n"
            f"🎯 <b>TP2 ({Config.TP2_PCT:.2f}% - 30% + Profit Lock):</b> <code>{tp2:.2f}</code>\n"
            f"<b>{tp3_label}:</b> <code>{tp3:.2f}</code>\n"
            f"📦 <b>Qty:</b> <code>{quantity}</code> | <b>RR (TP1):</b> 1:{rr:.2f}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🧠 {html.escape(logic)}\n"
            f"🆔 <code>{signal_token or trade_id}</code>"
        )
        keyboard = {
            "inline_keyboard": [[
                {"text": "❌ Close Trade", "callback_data": f"close_{trade_id}"},
                {"text": "ℹ️ Info", "callback_data": f"info_{trade_id}"}
            ]]
        }
        self.queue.put({
            "chat_id": self.chat_id, "text": msg,
            "parse_mode": "HTML",
            "reply_markup": json.dumps(keyboard)
        })

    def fire_partial_tp(self, trade_id, asset, direction, tp_level, price, new_sl, booked=None):
        msg = (
            f"🎯 <b>{tp_level} – {Config.DISPLAY_NAMES.get(asset, asset)} (#{trade_id})</b>\n"
            f"✅ Price: <code>{price:.2f}</code>\n"
            f"🛡️ SL: <code>{new_sl:.2f}</code>"
        )
        if booked is not None:
            msg += f"\n💰 Booked: <code>{booked:+.2f}</code>"
        self.queue.put(msg)

    def fire_trade_close(self, trade_id, asset, entry, exit_price, pnl, reason, entry_time, qty=0.0):
        hold_min = max(1, int((time.time() - entry_time) / 60))
        pnl_pct = (pnl / (entry * qty)) * 100 if entry and qty else 0
        status = "🟢 PROFIT" if pnl > 0 else "🔴 LOSS" if pnl < 0 else "⚪ BE"
        msg = (
            f"<b>🔒 Trade #{trade_id} Closed – {Config.DISPLAY_NAMES.get(asset, asset)}</b>\n"
            f"📊 {status} | Entry {entry:.2f} → Exit {exit_price:.2f}\n"
            f"💰 PnL: {pnl:+.2f} ({pnl_pct:+.2f}%) | ⏱️ {hold_min}min\n"
            f"📌 {html.escape(reason)}"
        )
        self.queue.put(msg)

    def fire_cb_alert(self, cb_type, minutes_left):
        msg = (
            f"⚠️ <b>CIRCUIT BREAKER TRIPPED ({cb_type})</b>\n"
            f"🛡️ Bot paused for <b>{minutes_left} min</b> to protect capital.\n"
            f"Pending signals have been cancelled."
        )
        self.queue.put(msg)


# =====================================================================
# ACTIVE TRADE LIFECYCLE
# =====================================================================
class ActiveTradeLifecycle:
    def __init__(self, orchestrator):
        self.orch = orchestrator
        self.check_interval = 30

    def monitor_lifecycle(self):
        while True:
            time.sleep(self.check_interval)
            with self.orch.trade_lock:
                if not self.orch.active_trades:
                    continue
                now = int(time.time())
                to_close = []
                for tid, trade in list(self.orch.active_trades.items()):
                    asset = trade['asset']
                    current_price = self.orch.asset_state.get(asset, {}).get("price") or trade['entry']
                    trade_duration = now - trade.get('entry_time', now)
                    health = self.orch.health_engine.calculate_health(trade)
                    trade['health'] = health

                    if self.orch.absorption_meter.get_strong_opposite(asset, trade['direction']):
                        raw = (current_price - trade['entry']) if trade['direction'] == 'BUY' else (trade['entry'] - current_price)
                        if Config.REVERSAL_EXIT_ENABLED:
                            # v12: profit mein = close, loss mein = fixed SL chalne do + sirf warning
                            in_profit, _raw, _est = self.orch._trade_net_profit(trade, current_price)
                            if in_profit:
                                to_close.append((tid, current_price, raw, "Reversal-Absorption (Profit Exit)"))
                                continue
                            self.orch._reversal_warn(trade, current_price, "Absorption")
                        else:
                            to_close.append((tid, current_price, raw, "Reversal-Absorption"))
                            continue

                    if health < Config.HEALTH_EMERGENCY_THRESHOLD and not trade.get('tp1_hit'):
                        raw = (current_price - trade['entry']) if trade['direction'] == 'BUY' else (trade['entry'] - current_price)
                        to_close.append((tid, current_price, raw, f"EmergencyHealth-{health}%"))
                        continue

                    max_hold = Config.RUNNER_MAX_HOLD_SECONDS if (trade.get('runner') or trade.get('tp_level')) else Config.MAX_HOLD_TIME
                    if trade_duration > max_hold:
                        raw = (current_price - trade['entry']) if trade['direction'] == 'BUY' else (trade['entry'] - current_price)
                        to_close.append((tid, current_price, raw, f"MaxHold-{int(max_hold / 3600)}h"))
                        continue

                for tid, price, raw, reason in to_close:
                    self.orch._close_trade(tid, price, raw, reason)
                gc.collect()


# =====================================================================
# BACKTEST ENGINE
# =====================================================================
class BacktestEngine:
    def __init__(self, topology, signal_engine, dynamic_sl, slippage_pct=None):
        self.topology = topology
        self.signal_engine = signal_engine
        self.dynamic_sl = dynamic_sl
        self.slippage = slippage_pct if slippage_pct is not None else Config.SLIPPAGE_PCT

    def fetch_historical(self, symbol: str, interval: str = "15m", days: int = 365) -> List[dict]:
        end_ms = int(time.time() * 1000)
        start_ms = end_ms - (days * 24 * 3600 * 1000)
        url = "https://api.binance.com/api/v3/klines"
        all_klines = []
        cursor = start_ms
        while cursor < end_ms:
            try:
                r = binance_get(url, params={
                    "symbol": symbol, "interval": interval,
                    "startTime": cursor, "limit": 1000
                }, timeout=15)
                if r.status_code != 200:
                    break
                batch = r.json()
                if not batch:
                    break
                all_klines.extend(batch)
                cursor = batch[-1][0] + 1
                time.sleep(0.12)
            except Exception as e:
                logger.error(f"Historical fetch error: {e}")
                break

        candles = []
        for d in all_klines:
            c = {
                "timestamp": d[0] // 1000,
                "open": float(d[1]), "high": float(d[2]),
                "low": float(d[3]), "close": float(d[4]),
                "volume": float(d[5]), "complete": True
            }
            if DataValidator.validate_candle(c):
                candles.append(c)
        return candles

    def run(self, symbol: str, days: int = None) -> dict:
        days = days or Config.BACKTEST_LOOKBACK_DAYS
        logger.info(f"🧪 Backtest starting for {symbol} ({days} days)...")
        candles = self.fetch_historical(symbol, Config.BACKTEST_INTERVAL, days)
        if len(candles) < 100:
            return {"error": "Not enough candles", "symbol": symbol}

        with self.topology.lock:
            self.topology.candles[900][symbol] = candles
            c15 = candles
            self.topology.volume_ma[symbol] = sum(c["volume"] for c in c15[-20:]) / 20.0 if len(c15) >= 20 else 0

        trades = []
        balance = Config.BACKTEST_INITIAL_BALANCE
        peak = balance
        max_dd = 0.0

        step = 4
        for i in range(60, len(candles) - 2, step):
            with self.topology.lock:
                self.topology.candles[900][symbol] = candles[:i+1]
            try:
                price = candles[i]["close"]
                res = self.signal_engine.evaluate(symbol, price, candles[i]["volume"], btc_state=None)
            except Exception:
                continue

            if res.get("status") not in ("VALID", "HIGH", "EXTREME"):
                continue

            direction = res["direction"]
            entry = price
            atr = self.topology.get_atr(symbol, period=14, tf=900) or (price * 0.008)
            _legacy_plan = self.dynamic_sl.calculate(symbol, direction, entry, atr)
            if _legacy_plan is None:
                continue          # SmartSL skip (late entry / no structure)
            sl, tp1, tp2, tp3, risk, rr = _legacy_plan

            tp1_hit = tp2_hit = False
            exit_price, exit_reason = None, None
            for j in range(i + 1, min(i + 96, len(candles))):
                c = candles[j]
                if direction == "BUY":
                    if not tp1_hit and c["high"] >= tp1:
                        tp1_hit = True
                        sl = entry
                    if tp1_hit and not tp2_hit and c["high"] >= tp2:
                        tp2_hit = True
                        sl = tp1
                    if c["low"] <= sl:
                        exit_price, exit_reason = sl * (1 - self.slippage), "SL"
                        break
                    if c["high"] >= tp3:
                        exit_price, exit_reason = tp3 * (1 - self.slippage), "TP3"
                        break
                else:
                    if not tp1_hit and c["low"] <= tp1:
                        tp1_hit = True
                        sl = entry
                    if tp1_hit and not tp2_hit and c["low"] <= tp2:
                        tp2_hit = True
                        sl = tp1
                    if c["high"] >= sl:
                        exit_price, exit_reason = sl * (1 + self.slippage), "SL"
                        break
                    if c["low"] <= tp3:
                        exit_price, exit_reason = tp3 * (1 + self.slippage), "TP3"
                        break

            if exit_price is None:
                exit_price = candles[min(i + 96, len(candles)-1)]["close"]
                exit_reason = "TimeExit"

            rem_move = (exit_price - entry) if direction == "BUY" else (entry - exit_price)
            if tp2_hit:
                move = 0.5 * abs(tp1 - entry) + 0.3 * abs(tp2 - entry) + 0.2 * rem_move
            elif tp1_hit:
                move = 0.5 * abs(tp1 - entry) + 0.5 * rem_move
            else:
                move = rem_move - abs(entry) * self.slippage

            risk_usd = balance * (Config.RISK_PER_TRADE_PCT / 100.0)
            pnl_usd = (move / risk) * risk_usd if risk > 0 else 0
            balance += pnl_usd
            peak = max(peak, balance)
            max_dd = max(max_dd, (peak - balance) / peak * 100 if peak > 0 else 0)

            trades.append({
                "i": i, "direction": direction, "entry": entry, "sl": sl,
                "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "exit": exit_price, "reason": exit_reason,
                "tp1_hit": tp1_hit, "tp2_hit": tp2_hit, "pnl": round(pnl_usd, 4),
                "score": res["score"], "tier": res["status"]
            })

        wins = sum(1 for t in trades if t["pnl"] > 0)
        losses = sum(1 for t in trades if t["pnl"] < 0)
        gross_p = sum(t["pnl"] for t in trades if t["pnl"] > 0)
        gross_l = abs(sum(t["pnl"] for t in trades if t["pnl"] < 0))
        summary = {
            "symbol": symbol,
            "days": days,
            "candles": len(candles),
            "trades": len(trades),
            "wins": wins, "losses": losses,
            "win_rate": round((wins / len(trades) * 100) if trades else 0, 2),
            "profit_factor": round(gross_p / gross_l, 2) if gross_l > 0 else None,
            "total_pnl": round(sum(t["pnl"] for t in trades), 2),
            "final_balance": round(balance, 2),
            "max_drawdown_pct": round(max_dd, 2),
            "avg_pnl": round(sum(t["pnl"] for t in trades) / len(trades), 4) if trades else 0
        }
        logger.info(f"🧪 Backtest complete {symbol}: {summary}")
        return {"summary": summary, "trades": trades[-50:]}


# =====================================================================
# v11: IMPULSE / MOMENTUM FAST-TRACK ENGINE
# =====================================================================
# Problem jo v10 mein tha:
#   * Sirf 15m candle close par evaluate hota tha aur 15m + 1h EMA cross dono ka wait karta tha.
#     Tez dump/pump mein EMA cross ghanto baad aata hai, tab tak 3000-4000 point ka move ho chuka hota hai.
#   * Normal signal ko 5m verification queue mein "entry drift" aur "volume decay" se maar diya jata tha,
#     yaani jitna tez move, utna zyada rejection.
# Yeh engine candles ki shakti (range/ATR, body, volume, breakout, thrust) se move ko shuru hote hi pakadta hai,
# phir ya to turant (chase limit ke andar) ya pehle pullback par entry deta hai.
# Saari detection logic "pure functions" hai: live bot aur backtester dono wahi code use karte hain.
# =====================================================================
class ImpulseMomentumEngine:
    def __init__(self, topology):
        self.topology = topology
        self.lock = threading.RLock()
        self.active: Dict[str, dict] = {}
        self.last_scan: Dict[str, Dict[int, dict]] = {a: {} for a in Config.ASSETS}
        self.notes: Dict[str, Tuple[int, str]] = {}
        self.last_fire: Dict[str, float] = {}

    # ---------------------------- pure helpers ----------------------------
    @staticmethod
    def htf_bias_score(price: float, ema20_1h: float, ema50_1h: float) -> int:
        """-3 (strong bear) se +3 (strong bull). Price ko bhi gino taaki EMA lag se bacha ja sake."""
        score = 0
        score += 1 if price > ema20_1h else -1
        score += 1 if price > ema50_1h else -1
        score += 1 if ema20_1h > ema50_1h else -1
        return score

    @staticmethod
    def is_counter_trend(direction: str, bias_score: int) -> bool:
        return (direction == "BUY" and bias_score <= -2) or (direction == "SELL" and bias_score >= 2)

    @staticmethod
    def scan_candles(candles: List[dict], atr: float, tf: int) -> dict:
        """Aakhri completed candle impulse hai ya nahi. Koi lock/network nahi."""
        pm = Config.IMPULSE_PARAMS.get(tf, Config.IMPULSE_PARAMS[900])
        lb = Config.IMPULSE_BREAKOUT_LOOKBACK
        n = Config.IMPULSE_THRUST_BARS
        out = {
            "impulse": False, "direction": None, "kind": "", "strength": 0.0,
            "range_atr": 0.0, "body_ratio": 0.0, "vol_ratio": 0.0,
            "breakout": False, "thrust_atr": 0.0, "reason": "", "tf": tf,
        }
        if atr <= 0 or len(candles) < lb + n + 2:
            out["reason"] = "insufficient data"
            return out

        last = candles[-1]
        rng = last["high"] - last["low"]
        if rng <= 0:
            out["reason"] = "flat bar"
            return out

        body_ratio = abs(last["close"] - last["open"]) / rng
        range_atr = rng / atr
        pos = (last["close"] - last["low"]) / rng
        vols = [c["volume"] for c in candles[-21:-1]]
        vol_ma = (sum(vols) / len(vols)) if vols else 0.0
        vol_ratio = (last["volume"] / vol_ma) if vol_ma > 0 else 1.0

        prior = candles[-(lb + 1):-1]
        hh = max(c["high"] for c in prior)
        ll = min(c["low"] for c in prior)
        break_up = last["close"] > hh
        break_dn = last["close"] < ll
        bull = last["close"] > last["open"]
        bear = last["close"] < last["open"]

        net = last["close"] - candles[-(n + 1)]["close"]
        thrust_atr = abs(net) / atr
        same_dir = sum(1 for c in candles[-n:] if (c["close"] > c["open"]) == (net > 0))
        pre = candles[-(lb + n + 1):-n]
        pre_hh = max(c["high"] for c in pre)
        pre_ll = min(c["low"] for c in pre)
        thrust_break = (net > 0 and last["close"] > pre_hh) or (net < 0 and last["close"] < pre_ll)

        out.update({"range_atr": round(range_atr, 2), "body_ratio": round(body_ratio, 2),
                    "vol_ratio": round(vol_ratio, 2), "thrust_atr": round(thrust_atr, 2)})

        direction, kind = None, ""
        if range_atr >= pm["range_mult"] and body_ratio >= pm["body_ratio"]:
            if bull and pos >= 1.0 - pm["close_extreme"] and (break_up or vol_ratio >= pm["vol_mult"]):
                direction, kind = "BUY", "IMPULSE_BAR"
            elif bear and pos <= pm["close_extreme"] and (break_dn or vol_ratio >= pm["vol_mult"]):
                direction, kind = "SELL", "IMPULSE_BAR"
        if direction is None and thrust_atr >= pm["thrust_mult"] and same_dir >= n - 1 and thrust_break:
            direction = "BUY" if net > 0 else "SELL"
            kind = "THRUST"

        if direction is None:
            out["reason"] = "no impulse"
            return out

        breakout = break_up if direction == "BUY" else break_dn
        s = 35.0
        s += min(20.0, max(0.0, range_atr - pm["range_mult"]) * 15.0)
        s += min(15.0, max(0.0, vol_ratio - 1.0) * 10.0)
        s += 10.0 if breakout else 0.0
        s += min(10.0, max(0.0, body_ratio - 0.5) * 30.0)
        s += min(10.0, max(0.0, thrust_atr - pm["thrust_mult"] * 0.6) * 6.0)
        out.update({
            "impulse": True, "direction": direction, "kind": kind,
            "strength": round(min(100.0, s), 1), "breakout": breakout, "reason": kind,
            "hi": last["high"], "lo": last["low"], "open": last["open"],
            "close": last["close"], "bar_ts": last.get("timestamp", 0),
        })
        return out

    @staticmethod
    def immediate_entry(imp: dict, price: float, atr: float, recent_move_atr: float) -> Tuple[bool, str]:
        if imp["strength"] < Config.IMPULSE_IMMEDIATE_MIN_STRENGTH:
            return False, f"strength {imp['strength']} < {Config.IMPULSE_IMMEDIATE_MIN_STRENGTH}"
        chase = abs(price - imp["close"]) / atr if atr > 0 else 9.9
        if chase > Config.IMPULSE_MAX_CHASE_ATR:
            return False, f"chase {chase:.2f} ATR too far"
        if recent_move_atr > Config.IMPULSE_EXHAUSTION_ATR:
            return False, f"exhaustion {recent_move_atr:.1f} ATR already moved"
        return True, "immediate"

    @staticmethod
    def pullback_entry(imp: dict, ext: float, price: float, last_bar: dict, prev_bar: dict) -> Tuple[bool, str, float]:
        """Returns (ok, reason, retrace_fraction)."""
        d = imp["direction"]
        origin = imp["lo"] if d == "BUY" else imp["hi"]
        leg = (ext - origin) if d == "BUY" else (origin - ext)
        if leg <= 0:
            return False, "no leg", 0.0
        retrace = ((ext - price) / leg) if d == "BUY" else ((price - ext) / leg)
        if retrace < Config.IMPULSE_PULLBACK_MIN:
            return False, f"retrace {retrace:.2f} too shallow", retrace
        if retrace > Config.IMPULSE_PULLBACK_MAX:
            return False, f"retrace {retrace:.2f} too deep", retrace
        if d == "BUY":
            ok = last_bar["close"] > last_bar["open"] and last_bar["close"] > prev_bar["high"]
        else:
            ok = last_bar["close"] < last_bar["open"] and last_bar["close"] < prev_bar["low"]
        return ok, ("pullback trigger" if ok else "waiting trigger candle"), retrace

    # ----------------------------- live methods -----------------------------
    def _note(self, asset: str, text: str):
        self.notes[asset] = (int(time.time()), text)

    def _bias_score(self, asset: str, price: float) -> int:
        closes = [c["close"] for c in self.topology.get_completed(asset, 3600)][-150:]
        if len(closes) < 55:
            return 0
        e20 = self.topology._ema(closes, 20)
        e50 = self.topology._ema(closes, 50)
        if not e20 or not e50:
            return 0
        return self.htf_bias_score(price, e20[-1], e50[-1])

    def on_candle_close(self, asset: str, tf: int, price: float):
        """Naye completed candle par impulse scan karo aur register karo."""
        try:
            candles = self.topology.get_completed(asset, tf)
            atr = self.topology.get_atr(asset, period=14, tf=tf)
            if len(candles) < 30 or atr <= 0:
                return
            info = self.scan_candles(candles[-80:], atr, tf)
            self.last_scan[asset][tf] = {
                "ts": int(time.time()), "impulse": info["impulse"], "direction": info["direction"],
                "range_atr": info["range_atr"], "body_ratio": info["body_ratio"],
                "vol_ratio": info["vol_ratio"], "thrust_atr": info["thrust_atr"],
                "strength": info["strength"], "kind": info["kind"],
            }
            if not info["impulse"]:
                return

            bias = self._bias_score(asset, price)
            counter = self.is_counter_trend(info["direction"], bias)
            need = Config.IMPULSE_COUNTER_TREND_MIN_STRENGTH if counter else Config.IMPULSE_MIN_STRENGTH
            if info["strength"] < need:
                self._note(asset, f"{info['kind']} {info['direction']} ignored: strength {info['strength']} < {need}"
                                  f"{' (counter-trend)' if counter else ''}")
                return

            with self.lock:
                cur = self.active.get(asset)
                if cur and cur["stage"] != "FIRED" and cur["direction"] == info["direction"] \
                        and cur["strength"] >= info["strength"]:
                    return
                info.update({"ts": time.time(), "stage": "NEW", "bias": bias, "counter": counter,
                             "tf_src": tf, "gate_logged": set(),
                             "end_ts": info.get("bar_ts", 0) + tf})
                self.active[asset] = info
            self._note(asset, f"{info['kind']} {info['direction']} detected on {tf // 60}m | "
                              f"strength {info['strength']} | bias {bias:+d}")
            logger.info(f"⚡ IMPULSE [{asset}] {info['direction']} {info['kind']} {tf // 60}m "
                        f"strength={info['strength']} range/ATR={info['range_atr']} vol={info['vol_ratio']}x bias={bias:+d}")
        except Exception as e:
            logger.error(f"Impulse scan error {asset}: {e}", exc_info=True)

    def decide_entry(self, asset: str, price: float) -> Optional[dict]:
        """None = kuch karna nahi. dict(ok=False) = rok diya (reason ke saath). dict(ok=True) = entry."""
        now = time.time()
        with self.lock:
            imp = self.active.get(asset)
            if not imp or imp["stage"] == "FIRED":
                return None
            if now - imp["ts"] > Config.IMPULSE_WINDOW_SECONDS:
                self.active.pop(asset, None)
                self._note(asset, "Impulse window expired")
                return None

            c5 = self.topology.get_completed(asset, 300)
            c15 = self.topology.get_completed(asset, 900)
            atr = self.topology.get_atr(asset, period=14, tf=900) or (price * 0.006)
            if len(c5) < 3 or atr <= 0:
                return None

            d = imp["direction"]
            origin = imp["lo"] if d == "BUY" else imp["hi"]
            if (d == "BUY" and price < origin - 0.2 * atr) or (d == "SELL" and price > origin + 0.2 * atr):
                self.active.pop(asset, None)
                self._note(asset, "Impulse invalidated (price broke origin)")
                return None

            after = [c for c in c5 if c.get("timestamp", 0) >= imp.get("end_ts", imp.get("bar_ts", 0))]
            if d == "BUY":
                ext = max([imp["hi"]] + [c["high"] for c in after])
                pb_extreme = min([c["low"] for c in after] or [price])
            else:
                ext = min([imp["lo"]] + [c["low"] for c in after])
                pb_extreme = max([c["high"] for c in after] or [price])

            mode, anchor, why = None, None, ""
            if imp["stage"] == "NEW":
                recent_move_atr = abs(price - c15[-7]["close"]) / atr if len(c15) >= 7 else 0.0
                ok, why = self.immediate_entry(imp, price, atr, recent_move_atr)
                if ok:
                    mode = "IMMEDIATE"
                    mid = (imp["hi"] + imp["lo"]) / 2.0
                    anchor = mid - 0.3 * atr if d == "BUY" else mid + 0.3 * atr
                else:
                    imp["stage"] = "WAIT_PULLBACK"
                    self._note(asset, f"{d} impulse: skip chase ({why}) -> waiting pullback")

            if mode is None and imp["stage"] == "WAIT_PULLBACK":
                ok, why, retrace = self.pullback_entry(imp, ext, price, c5[-1], c5[-2])
                if ok:
                    mode = "PULLBACK"
                    anchor = pb_extreme - 0.3 * atr if d == "BUY" else pb_extreme + 0.3 * atr
                else:
                    self._note(asset, f"{d} impulse waiting pullback: {why}")
                    return None

            if mode is None:
                return None

            with self.topology.lock:
                _sr = self.topology.support_resistance.get(asset, {}) or {}
                _sup = list(_sr.get("support", []) or [])
                _res = list(_sr.get("resistance", []) or [])
            _plan = SmartSLBrain.plan_from_data(d, price, atr, c15=c15, c5=c5, support=_sup,
                                                resistance=_res, anchor=anchor, cfg=Config)
            if not _plan.get("ok"):
                self._note(asset, f"{d} {mode}: SmartSL skip - {_plan.get('reason')}")
                return {"ok": False, "reason": f"SmartSL: {_plan.get('reason')}", "gate": "SmartSL", "imp": imp}
            trade = _plan

            return {
                "ok": True, "direction": d, "mode": mode, "entry": price, "atr": atr,
                "strength": imp["strength"], "kind": imp["kind"], "bias": imp["bias"],
                "counter": imp["counter"], "imp": imp, **trade,
            }

    def mark_fired(self, asset: str):
        with self.lock:
            imp = self.active.get(asset)
            if imp:
                imp["stage"] = "FIRED"
            self.last_fire[asset] = time.time()
        self._note(asset, "Signal fired")

    def log_gate_once(self, asset: str, gate: str) -> bool:
        """Ek impulse par ek gate sirf ek baar log ho (spam na ho). True = abhi pehli baar."""
        with self.lock:
            imp = self.active.get(asset)
            if not imp:
                return False
            if gate in imp["gate_logged"]:
                return False
            imp["gate_logged"].add(gate)
            return True

    def radar(self) -> dict:
        out = {}
        with self.lock:
            for a in Config.ASSETS:
                act = self.active.get(a)
                note = self.notes.get(a)
                out[a] = {
                    "scan": {str(tf // 60) + "m": v for tf, v in self.last_scan.get(a, {}).items()},
                    "active": ({"direction": act["direction"], "kind": act["kind"], "stage": act["stage"],
                                "strength": act["strength"], "age_min": int((time.time() - act["ts"]) / 60)}
                               if act else None),
                    "note": ({"age_s": int(time.time() - note[0]), "text": note[1]} if note else None),
                }
        return out


# =====================================================================
# v11: HISTORICAL KLINES + IMPULSE BACKTESTER
# =====================================================================
def fetch_klines_rest(symbol: str, interval: str = "15m", days: int = 180) -> List[dict]:
    end_ms = int(time.time() * 1000)
    cursor = end_ms - days * 24 * 3600 * 1000
    raw = []
    while cursor < end_ms:
        try:
            r = binance_get("https://api.binance.com/api/v3/klines",
                             params={"symbol": symbol, "interval": interval, "startTime": cursor, "limit": 1000},
                             timeout=15)
            if r.status_code != 200:
                break
            batch = r.json()
            if not batch:
                break
            raw.extend(batch)
            cursor = batch[-1][0] + 1
            time.sleep(0.12)
        except Exception as e:
            logger.error(f"Historical fetch error: {e}")
            break
    out = []
    for d in raw[:-1]:
        c = {"timestamp": d[0] // 1000, "open": float(d[1]), "high": float(d[2]),
             "low": float(d[3]), "close": float(d[4]), "volume": float(d[5]), "complete": True}
        if DataValidator.validate_candle(c):
            out.append(c)
    return out


class ImpulseBacktester:
    """15m candles par v11 impulse strategy ka replay.

    Honest limits: sirf price/volume use hota hai (OI, funding, orderbook ka historical data nahi hota),
    pullback 15m bars se approximate hota hai, aur ek bar ke andar SL/TP dono touch hon to SL pehle maana
    jata hai (conservative). Result ko guarantee nahi, sirf strategy ka sanity-check samjhein.
    """

    def __init__(self, cost_pct: Optional[float] = None, risk_pct: Optional[float] = None):
        self.cost_pct = Config.SLIPPAGE_PCT if cost_pct is None else cost_pct
        self.risk_pct = Config.RISK_PER_TRADE_PCT if risk_pct is None else risk_pct

    @staticmethod
    def _atr_series(c: List[dict], period: int = 14) -> List[float]:
        n = len(c)
        tr = [0.0] * n
        for i in range(1, n):
            tr[i] = max(c[i]["high"] - c[i]["low"], abs(c[i]["high"] - c[i - 1]["close"]),
                        abs(c[i]["low"] - c[i - 1]["close"]))
        out = [0.0] * n
        run = 0.0
        for i in range(1, n):
            run += tr[i]
            if i > period:
                run -= tr[i - period]
            if i >= period:
                out[i] = run / period
        return out

    @staticmethod
    def _ema_full(values: List[float], period: int) -> List[float]:
        if not values:
            return []
        m = 2.0 / (period + 1)
        out = [values[0]]
        for v in values[1:]:
            out.append((v - out[-1]) * m + out[-1])
        return out

    def run_on_candles(self, symbol: str, c: List[dict]) -> dict:
        warm = Config.BACKTEST_WARMUP_BARS
        n = len(c)
        if n < warm + 50:
            return {"error": "Not enough candles", "symbol": symbol, "candles": n}

        closes = [x["close"] for x in c]
        atr_s = self._atr_series(c, 14)
        e20 = self._ema_full(closes, 80)    # ~ 1h EMA20 (4 x 20 bars of 15m)
        e50 = self._ema_full(closes, 200)   # ~ 1h EMA50
        window_bars = max(1, int(Config.IMPULSE_WINDOW_SECONDS // 900))
        cooldown_bars = max(1, int(Config.FAST_ASSET_COOLDOWN_SECONDS // 900))
        max_hold_bars = int(Config.RUNNER_MAX_HOLD_SECONDS // 900)

        trades: List[dict] = []
        trade: Optional[dict] = None
        pending: Optional[dict] = None
        last_exit_i = -10 ** 9
        i = warm
        while i < n - 1:
            bar = c[i]
            atr = atr_s[i]

            if trade is not None:
                closed = self._manage(trade, bar, atr, i, max_hold_bars)
                if closed is not None:
                    trades.append(closed)
                    trade = None
                    last_exit_i = i
                i += 1
                continue

            if atr <= 0:
                i += 1
                continue

            info = ImpulseMomentumEngine.scan_candles(c[i - 59:i + 1], atr, 900)
            if info["impulse"]:
                bias = ImpulseMomentumEngine.htf_bias_score(bar["close"], e20[i], e50[i])
                counter = ImpulseMomentumEngine.is_counter_trend(info["direction"], bias)
                need = Config.IMPULSE_COUNTER_TREND_MIN_STRENGTH if counter else Config.IMPULSE_MIN_STRENGTH
                if info["strength"] >= need:
                    if pending is None or pending["direction"] != info["direction"] or info["strength"] > pending["strength"]:
                        info.update({"i": i, "stage": "NEW", "bias": bias, "counter": counter})
                        pending = info

            if pending is not None and i - pending["i"] > window_bars:
                pending = None

            if pending is not None and (i - last_exit_i) >= cooldown_bars:
                d = pending["direction"]
                origin = pending["lo"] if d == "BUY" else pending["hi"]
                price = bar["close"]
                if (d == "BUY" and price < origin - 0.2 * atr) or (d == "SELL" and price > origin + 0.2 * atr):
                    pending = None
                else:
                    mode, anchor = None, None
                    if pending["stage"] == "NEW":
                        rm = abs(price - c[i - 6]["close"]) / atr
                        ok, _ = ImpulseMomentumEngine.immediate_entry(pending, price, atr, rm)
                        if ok:
                            mode = "IMMEDIATE"
                            mid = (pending["hi"] + pending["lo"]) / 2.0
                            anchor = mid - 0.3 * atr if d == "BUY" else mid + 0.3 * atr
                        else:
                            pending["stage"] = "WAIT_PULLBACK"
                    if mode is None and pending["stage"] == "WAIT_PULLBACK" and i > pending["i"]:
                        seg = c[pending["i"] + 1:i + 1]
                        if seg:
                            if d == "BUY":
                                ext = max(pending["hi"], max(x["high"] for x in seg))
                                pb = min(x["low"] for x in seg)
                            else:
                                ext = min(pending["lo"], min(x["low"] for x in seg))
                                pb = max(x["high"] for x in seg)
                            ok, _, _ = ImpulseMomentumEngine.pullback_entry(pending, ext, price, bar, c[i - 1])
                            if ok:
                                mode = "PULLBACK"
                                anchor = pb - 0.3 * atr if d == "BUY" else pb + 0.3 * atr
                    if mode is not None:
                        entry = c[i + 1]["open"]
                        plan = SmartSLBrain.plan_from_data(d, entry, atr, c15=c[max(0, i - 130):i + 1],
                                                           anchor=anchor, cfg=Config)
                        if plan.get("ok"):
                            trade = {
                                "dir": d, "entry": entry, "sl0": plan["sl"], "sl": plan["sl"],
                                "tp1": plan["tp1"], "tp2": plan["tp2"], "tp3": plan["tp3"], "risk": plan["risk"],
                                "tp1_hit": False, "tp2_hit": False, "tp3_hit": False,
                                "realized_r": 0.0, "remaining": 1.0, "i0": i + 1, "mode": mode,
                                "kind": pending["kind"], "strength": pending["strength"],
                                "counter": pending["counter"],
                                "trail_ref": entry,
                            }
                        pending = None
            i += 1

        if trade is not None:
            last = c[-1]
            closed = self._finish(trade, last["close"], n - 1, "EndOfData")
            trades.append(closed)
        return self._summarize(symbol, c, trades)

    def _manage(self, t: dict, bar: dict, atr: float, i: int, max_hold_bars: int) -> Optional[dict]:
        d = t["dir"]
        sign = 1 if d == "BUY" else -1
        risk = t["risk"]
        # 1) stop pehle (conservative)
        if (d == "BUY" and bar["low"] <= t["sl"]) or (d == "SELL" and bar["high"] >= t["sl"]):
            reason = ("Trail/BE Exit" if t["tp1_hit"] else "SL")
            return self._finish(t, t["sl"], i, reason)
        # 2) targets
        if not t["tp1_hit"] and ((d == "BUY" and bar["high"] >= t["tp1"]) or (d == "SELL" and bar["low"] <= t["tp1"])):
            t["tp1_hit"] = True
            t["realized_r"] += 0.5 * abs(t["tp1"] - t["entry"]) / risk
            t["remaining"] -= 0.5
            if not Config.FIXED_SL_ONLY:      # v12: live bot ki tarah initial SL fixed
                t["sl"] = t["entry"]
        if t["tp1_hit"] and not t["tp2_hit"] and ((d == "BUY" and bar["high"] >= t["tp2"]) or (d == "SELL" and bar["low"] <= t["tp2"])):
            t["tp2_hit"] = True
            t["realized_r"] += 0.3 * abs(t["tp2"] - t["entry"]) / risk
            t["remaining"] -= 0.3
            if not Config.FIXED_SL_ONLY:
                t["sl"] = t["tp1"]
        if t["tp2_hit"] and not t["tp3_hit"] and ((d == "BUY" and bar["high"] >= t["tp3"]) or (d == "SELL" and bar["low"] <= t["tp3"])):
            t["tp3_hit"] = True
        # 3) runner trail
        if t["tp1_hit"] and atr > 0 and not Config.FIXED_SL_ONLY:
            t["trail_ref"] = max(t["trail_ref"], bar["high"]) if d == "BUY" else min(t["trail_ref"], bar["low"])
            mult = Config.TRAIL_ATR_MULT_TIGHT if t["tp3_hit"] else Config.TRAIL_ATR_MULT
            trail = t["trail_ref"] - sign * mult * atr
            t["sl"] = max(t["sl"], trail) if d == "BUY" else min(t["sl"], trail)
        if i - t["i0"] >= max_hold_bars:
            return self._finish(t, bar["close"], i, "MaxHold")
        return None

    def _finish(self, t: dict, exit_price: float, i: int, reason: str) -> dict:
        sign = 1 if t["dir"] == "BUY" else -1
        risk = t["risk"]
        rem_r = t["remaining"] * (sign * (exit_price - t["entry"]) / risk)
        cost_r = (t["entry"] * self.cost_pct) / risk
        r_total = t["realized_r"] + rem_r - cost_r
        return {
            "dir": t["dir"], "mode": t["mode"], "kind": t["kind"], "strength": t["strength"],
            "counter": t["counter"], "entry": round(t["entry"], 4), "exit": round(exit_price, 4),
            "bars": i - t["i0"], "reason": reason, "r": round(r_total, 3),
            "tp1": t["tp1_hit"], "tp2": t["tp2_hit"], "tp3": t["tp3_hit"],
        }

    def _summarize(self, symbol: str, c: List[dict], trades: List[dict]) -> dict:
        rs = [t["r"] for t in trades]
        wins = [r for r in rs if r > 0]
        losses = [r for r in rs if r < 0]
        balance, peak, max_dd = 1000.0, 1000.0, 0.0
        curve = []
        for r in rs:
            balance *= (1.0 + r * self.risk_pct / 100.0)
            peak = max(peak, balance)
            max_dd = max(max_dd, (peak - balance) / peak * 100.0)
            curve.append(round(balance, 2))
        gross_w, gross_l = sum(wins), abs(sum(losses))
        days = max(1.0, (c[-1]["timestamp"] - c[0]["timestamp"]) / 86400.0)

        def bucket(key):
            agg = {}
            for t in trades:
                a = agg.setdefault(str(t[key]), {"trades": 0, "net_r": 0.0, "wins": 0})
                a["trades"] += 1
                a["net_r"] = round(a["net_r"] + t["r"], 3)
                a["wins"] += 1 if t["r"] > 0 else 0
            return agg

        summary = {
            "symbol": symbol, "days": round(days, 1), "candles": len(c), "trades": len(trades),
            "trades_per_month": round(len(trades) / (days / 30.0), 1),
            "win_rate_pct": round(len(wins) / len(trades) * 100, 1) if trades else 0.0,
            "avg_r": round(sum(rs) / len(rs), 3) if rs else 0.0,
            "profit_factor": round(gross_w / gross_l, 2) if gross_l > 0 else None,
            "net_r": round(sum(rs), 2),
            "final_balance_from_1000": round(balance, 2),
            "max_drawdown_pct": round(max_dd, 2),
            "buy_hold_pct": round((c[-1]["close"] / c[0]["close"] - 1.0) * 100.0, 2),
            "by_direction": bucket("dir"), "by_mode": bucket("mode"), "by_kind": bucket("kind"),
            "counter_trend": bucket("counter"),
            "warning": ("Sample chhota hai (<30 trades): result par bharosa mat karein."
                        if len(trades) < 30 else ""),
        }
        return {"summary": summary, "equity_tail": curve[-40:], "last_trades": trades[-25:]}

    def run(self, symbol: str, days: int = 180) -> dict:
        logger.info(f"🧪 Impulse backtest start {symbol} {days}d")
        candles = fetch_klines_rest(symbol, "15m", days)
        res = self.run_on_candles(symbol, candles)
        logger.info(f"🧪 Impulse backtest done {symbol}: {res.get('summary', res)}")
        return res


# =====================================================================
# CORE ORCHESTRATOR
# =====================================================================
class AIOrchestrator:
    def __init__(self):
        self.topology = CandleTopologyEngine()
        self.cache = IndicatorCache(self.topology)
        self.news = CryptoNewsScanner()
        self.db = TradeDatabase()
        self.mongo = MongoDatabase()
        self.memory = PersistentMemoryEngine(self.mongo, self.db)

        self.futures_stream = BinanceFuturesStream(mongo_db=self.mongo)
        self.futures_stream.start()

        self.absorption_meter = MarketAbsorptionMeter(self.futures_stream, self.topology)
        self.neutral_engine = NeutralCandleEngine(self.topology)

        self.signal_engine = InstitutionalSignalEngine(
            self.topology, self.futures_stream, self.absorption_meter, self.neutral_engine
        )
        self.pending_queue = PendingVerificationQueue(
            self.topology, self.futures_stream, self.memory, self._correlation_shield_ok
        )
        self.smart_sl = SmartSLBrain(self.topology, cfg=Config)
        self.health_engine = TradeHealthEngine(self.topology, self.cache)
        self.sizing_engine = PositionSizingEngine(self.memory)
        self.sizing_engine.sync_config_balance()
        self.impulse = ImpulseMomentumEngine(self.topology)
        self.backtest_state = {"running": False, "results": {}, "error": ""}

        self.telegram = TelegramPipeline(orch=self)
        if getattr(self.signal_engine, "xray_brain", None) is not None:
            self.signal_engine.xray_brain.telegram = self.telegram

        # v12: Confluence gate + reversal state (safe: fail ho to log hota hai, crash nahi)
        self.confluence = None
        self._last_reversal_warn = {}
        if HAS_CONFLUENCE and Config.CONFLUENCE_ENABLED:
            try:
                self.confluence = ConfluenceGate(
                    topology=self.topology,
                    futures_stream=self.futures_stream,
                    xray=getattr(getattr(self.signal_engine, "xray_brain", None), "xray", None),
                    multi_oi=getattr(self.signal_engine, "multi_oi", None),
                    cfg=Config,
                )
                logger.info(f"✅ ConfluenceGate ready (min {Config.CONFLUENCE_MIN_PASS}/5, CVD+HTF mandatory)")
            except Exception as e:
                logger.error(f"ConfluenceGate init error: {e}", exc_info=True)
                self.confluence = None

        # v14: Trade Autopsy (MFE/MAE + diagnosis). Fail ho to bot bina autopsy ke chalta hai.
        self.autopsy = None
        if HAS_AUTOPSY and Config.AUTOPSY_ENABLED:
            try:
                self.autopsy = TradeAutopsy(db_path=Config.AUTOPSY_DB_PATH,
                                            mongo_db=getattr(self.mongo, "db", None), cfg=Config)
            except Exception as e:
                logger.error(f"TradeAutopsy init error: {e}", exc_info=True)
                self.autopsy = None

        self.active_trades = {}
        self.trade_lock = threading.Lock()
        self.price_queue = queue.Queue(maxsize=2000)
        self.start_time = time.time()

        self.signal_timestamps = deque(maxlen=100)
        self.asset_last_signal = {a: 0 for a in Config.ASSETS}

        self.asset_state = {
            a: {
                "price": 0.0, "trend": "NEUTRAL", "htf_trend": "NEUTRAL",
                "volume_ratio": 1.0, "rsi": 50.0, "adx": 20.0,
                "volatility": 0.01, "news_sentiment": 0,
                "neutral_pattern": "None", "absorption_score": 0,
                "absorption_dir": "", "oi_quadrant": "⚪ Neutral",
                "funding_rate": 0.0, "ob_imbalance": 1.0
            } for a in Config.ASSETS
        }
        self.stream = None
        self._ready = False

        self._restore_state_from_db()
        self._init_daily_weekly_baselines()

        self.lifecycle = ActiveTradeLifecycle(self)
        threading.Thread(target=self.lifecycle.monitor_lifecycle, daemon=True).start()
        threading.Thread(target=self._process_queue, daemon=True).start()
        threading.Thread(target=self._memory_sync_loop, daemon=True).start()
        threading.Thread(target=self._meter_update_loop, daemon=True).start()
        threading.Thread(target=self._status_monitor, daemon=True).start()
        threading.Thread(target=self._attribution_report_loop, daemon=True).start()

    def _init_daily_weekly_baselines(self):
        mem = self.memory.get_or_create_state()
        now = int(time.time())
        updates = {}
        expected = Config.ACCOUNT_BALANCE_USD + float(mem.get("total_pnl", 0.0))
        for bal_key, ts_key in (("daily_start_balance", "daily_start_ts"), ("weekly_start_balance", "weekly_start_ts")):
            val = float(mem.get(bal_key, 0) or 0)
            if expected > 0 and (val <= 0 or abs(val - expected) / expected > 0.30):
                updates[bal_key] = expected
                updates[ts_key] = now
        daily_ts = int(mem.get("daily_start_ts", 0))
        if now - daily_ts > 86400:
            updates["daily_start_ts"] = now
            updates["daily_start_balance"] = Config.ACCOUNT_BALANCE_USD + float(mem.get("total_pnl", 0.0))
        weekly_ts = int(mem.get("weekly_start_ts", 0))
        if now - weekly_ts > 7 * 86400:
            updates["weekly_start_ts"] = now
            updates["weekly_start_balance"] = Config.ACCOUNT_BALANCE_USD + float(mem.get("total_pnl", 0.0))
        if updates:
            self.memory.update_state(updates, absolute_keys=set(updates.keys()))

    def _restore_state_from_db(self):
        open_trades = self.mongo.get_open_trades() or self.db.get_open_trades_sqlite()
        with self.trade_lock:
            for t in open_trades:
                tid = t.get('id')
                if not tid:
                    continue
                entry = float(t.get('entry', 0))
                sl = float(t.get('stop_loss', 0))
                tp = float(t.get('take_profit', 0))
                d = t.get('direction', 'BUY')
                # DB me saved SmartSL targets ko kabhi overwrite nahi karte. Sirf jo missing ho use fallback se bharte
                # hain, aur fallback ATR/R-multiple nahi: seedha entry se TP1/TP2/TP3 = 1.0% / 1.5% / 3.0% (Config).
                _fb1, _fb2, _fb3 = targets_from_pct(d, entry, Config)
                _have = [bool(t.get('tp1')), bool(t.get('tp2')), bool(t.get('tp3') or tp)]
                tp1 = float(t.get('tp1') or _fb1)
                tp2 = float(t.get('tp2') or _fb2)
                tp3 = float(t.get('tp3') or tp or _fb3)
                logger.info(f"♻️ Restored trade {tid} {t.get('asset', '')} {d} | "
                            + plan_log_text(entry, sl, tp1, tp2, tp3, "DB(SmartSL)" if all(_have) else "fallback(1.0/1.5/3.0%)"))
                self.active_trades[tid] = {
                    'id': tid, 'asset': t.get('asset', ''), 'direction': d,
                    'entry': entry, 'sl': sl, 'tp': tp3,
                    'tp1': tp1, 'tp2': tp2, 'tp3': tp3,
                    'tp1_hit': bool(t.get('tp1_hit', False)),
                    'tp2_hit': bool(t.get('tp2_hit', False)),
                    'entry_time': int(t.get('entry_time', int(time.time()))),
                    'health': 100, 'regime': t.get('regime', 'V10_INST'),
                    'signal_token': t.get('signal_token'),
                    'quantity': float(t.get('quantity', 0) or 0),
                    'risk_usd': float(t.get('risk_usd', 0) or 0),
                    'runner': bool(t.get('runner', False)),
                    'booked_pnl': float(t.get('booked_pnl', 0) or 0),
                }
                tr = self.active_trades[tid]
                level = int(t.get('tp_level', 0) or 0) or (2 if tr['tp2_hit'] else 1 if tr['tp1_hit'] else 0)
                tr['tp_level'] = level
                tr['tp3_hit'] = level >= 3
                tr['profit_locked'] = tr['tp2_hit']
                tr['sl'] = locked_sl(tr, level)
                if self.autopsy is not None:
                    self.autopsy.register_restored(self.active_trades[tid])
        timestamps = self.db.get_recent_signal_timestamps(86400)
        self.signal_timestamps = deque(timestamps[-100:], maxlen=100)
        logger.info(f"Restored {len(self.active_trades)} open trades, {len(timestamps)} recent signals")

    def _memory_sync_loop(self):
        last_sync = int(time.time())
        while True:
            time.sleep(60)
            now = int(time.time())
            elapsed = now - last_sync
            if elapsed >= 300:
                self.memory.update_state({"total_run_seconds": elapsed, "last_update": now},
                                         absolute_keys={"last_update"})
                self._init_daily_weekly_baselines()
                last_sync = now

    def _attribution_report_loop(self):
        while True:
            time.sleep(6 * 3600)
            try:
                stats = self.db.get_attribution_stats()
                logger.info(f"📊 ATTRIBUTION: {json.dumps(stats, indent=2)[:800]}")
            except Exception as e:
                logger.error(f"Attribution error: {e}")

    def _meter_update_loop(self):
        while True:
            try:
                for asset in Config.ASSETS:
                    price = self.asset_state[asset]["price"]
                    if price > 0:
                        m = self.absorption_meter.update_meter(asset, price)
                        self.asset_state[asset]["absorption_score"] = m["score"]
                        self.asset_state[asset]["absorption_dir"] = m["direction"]
                        self.asset_state[asset]["funding_rate"] = self.futures_stream.get_funding_rate(asset.lower())
                        self.asset_state[asset]["ob_imbalance"] = self.futures_stream.get_ob_imbalance(asset.lower())
                time.sleep(20)
            except Exception as e:
                logger.error(f"Meter update error: {e}")
                time.sleep(20)

    def _status_monitor(self):
        while True:
            time.sleep(60)
            last_tick = self.stream.last_tick_time if self.stream and hasattr(self.stream, 'last_tick_time') else 0
            age = time.time() - last_tick if last_tick else -1
            logger.info(f"⏱️ STATUS: last tick {age:.0f}s | active: {len(self.active_trades)} | pending: {len(self.pending_queue.pending)}")

    def is_mcb_tripped(self) -> Tuple[bool, int]:
        mem = self.memory.get_or_create_state()
        until_ts = int(mem.get("mcb_until_ts", 0))
        now = int(time.time())
        if until_ts > now:
            return True, (until_ts - now) // 60
        return False, 0

    def is_daily_cb_active(self) -> Tuple[bool, int]:
        mem = self.memory.get_or_create_state()
        until_ts = int(mem.get("daily_cb_until_ts", 0))
        now = int(time.time())
        if until_ts > now:
            return True, (until_ts - now) // 60
        return False, 0

    def is_weekly_cb_active(self) -> Tuple[bool, int]:
        mem = self.memory.get_or_create_state()
        until_ts = int(mem.get("weekly_cb_until_ts", 0))
        now = int(time.time())
        if until_ts > now:
            return True, (until_ts - now) // 60
        return False, 0

    def reset_mcb(self):
        self.memory.update_state({
            "consecutive_losses": 0, "mcb_until_ts": 0,
            "daily_cb_until_ts": 0, "weekly_cb_until_ts": 0
        }, absolute_keys={"consecutive_losses", "mcb_until_ts", "daily_cb_until_ts", "weekly_cb_until_ts"})
        logger.info("⚡ All Circuit Breakers manually reset.")

    def _signal_limit_ok(self):
        now = time.time()
        return sum(1 for ts in self.signal_timestamps if now - ts < 86400) < Config.MAX_SIGNALS_PER_DAY

    def _asset_cooldown_ok(self, asset):
        last = self.asset_last_signal.get(asset, 0)
        return (time.time() - last) >= (Config.ASSET_COOLDOWN_HOURS * 3600)

    def _correlation_shield_ok(self, asset: str, direction: str) -> Tuple[bool, str]:
        same_dir_open = 0
        with self.trade_lock:
            for tid, t in self.active_trades.items():
                if t['asset'] != asset and t['direction'] == direction and not t.get('tp1_hit', False):
                    same_dir_open += 1
        if same_dir_open >= Config.CORRELATION_BLOCK_MIN_OPEN:
            return False, f"Correlation Shield: {same_dir_open} same-direction trades already open"
        return True, ""

    def _handle_price_tick(self, asset, price, volume):
        self.asset_state[asset]["price"] = price
        self.topology.process_tick(asset, price, volume)
        self._autopsy_feed(asset, price)          # v14: MFE/MAE tracking (SL wale tick se pehle)
        self._update_active_trades(asset, price)

        if self.topology.candle_just_closed[60].get(asset, False) or self.topology.candle_just_closed[300].get(asset, False):
            self._update_indicators(asset, price)

        with self.trade_lock:
            has_open_trade = any(t['asset'] == asset for t in self.active_trades.values())

        if self.topology.candle_just_closed[300].get(asset, False):
            if self.pending_queue.pending:
                self.pending_queue.check_pending(asset)
                for rej in self.pending_queue.get_rejected_pending():
                    self.db.log_rejected(
                        asset=rej['asset'], price=price, score=rej['score'],
                        reason=rej.get('reject_reason', '5m Verify Failed'),
                        volatility=self.asset_state[asset]["volatility"],
                        regime=rej.get('regime', 'V10_INST'),
                        gate_name="5mVerification", status="REJECTED",
                        direction=rej['direction'],
                        score_breakdown=rej.get('score_breakdown', '')
                    )
                    self.memory.update_state({"rejected_signals_count": 1})

                verified = self.pending_queue.get_verified_signals()
                for signal in verified:
                    if not has_open_trade:
                        self._send_final_signal(signal)

        if self.topology.candle_just_closed[300].get(asset, False):
            self._run_fast_track(asset, price)
            with self.trade_lock:
                has_open_trade = any(t['asset'] == asset for t in self.active_trades.values())
            if has_open_trade:
                self._reversal_scan(asset, price)   # v12: profit mein = auto exit, loss mein = sirf warning

        if self.topology.candle_just_closed[900].get(asset, False):
            self._update_indicators(asset, price)
            if has_open_trade:
                return

            mcb_active, mcb_min = self.is_mcb_tripped()
            daily_active, daily_min = self.is_daily_cb_active()
            weekly_active, weekly_min = self.is_weekly_cb_active()

            if mcb_active or daily_active or weekly_active:
                cb_tag = "MCB" if mcb_active else ("DailyCB" if daily_active else "WeeklyCB")
                mins = mcb_min or daily_min or weekly_min
                self.db.log_observation(
                    asset=asset, price=price, direction="NONE", score=0,
                    status="REJECTED", reason=f"{cb_tag} active ({mins}m left)",
                    breakdown={"CB": cb_tag}, volatility=self.asset_state[asset]["volatility"]
                )
                return

            btc_state = self.asset_state.get("BTCUSDT", {})
            result = self.signal_engine.evaluate(asset, price, volume, btc_state=btc_state)
            status = result["status"]
            direction = result["direction"]
            score = result["score"]
            reason = result["reason"]
            breakdown = result["breakdown"]
            patterns = result.get("patterns", {})
            if result.get("oi_quadrant"):
                self.asset_state[asset]["oi_quadrant"] = result["oi_quadrant"]

            self.db.log_observation(
                asset=asset, price=price, direction=direction or "NONE",
                score=score, status=status, reason=reason,
                breakdown=breakdown, volatility=self.asset_state[asset]["volatility"]
            )
            self.mongo.save_observation({
                "asset": asset, "timestamp": int(time.time()), "price": price,
                "direction": direction or "NONE", "score": score,
                "status": status, "reason": reason
            })
            logger.info(f"🔍 15m Eval [{asset}] | {status} | {score} | {direction} | {reason}")

            if status in ("NO SETUP", "REJECTED", "WATCH"):
                self.db.log_rejected(
                    asset=asset, price=price, score=score,
                    reason=f"{status}: {reason}",
                    volatility=self.asset_state[asset]["volatility"],
                    regime=breakdown.get("Regime", "V10_INST"),
                    gate_name="Engine", status=status,
                    direction=direction if direction else "",
                    score_breakdown=json.dumps(breakdown)
                )
                self.memory.update_state({"rejected_signals_count": 1})
                return

            if status not in ("VALID", "HIGH", "EXTREME"):
                return

            corr_ok, corr_reason = self._correlation_shield_ok(asset, direction)
            if not corr_ok:
                self.db.log_rejected(asset, price, score, corr_reason,
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "CorrelationShield", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            heat_ok, heat_pct, heat_reason = self._portfolio_check(direction)
            if not heat_ok:
                self.db.log_rejected(asset, price, score, f"Portfolio {heat_reason} (open heat {heat_pct}%)",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "PortfolioHeat", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            if not self._signal_limit_ok():
                self.db.log_rejected(asset, price, score, "Global daily limit reached",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "DailyLimit", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            if not self._asset_cooldown_ok(asset):
                self.db.log_rejected(asset, price, score, f"Asset cooldown ({Config.ASSET_COOLDOWN_HOURS}h)",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "Cooldown", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            gate_ok, gate_reason, gate_name, conf_res = self._entry_gates_v12(asset, direction, price)
            if not gate_ok:
                self.db.log_rejected(asset, price, score, gate_reason,
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     gate_name, score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                logger.info(f"🧱 {gate_name} blocked [{asset}] {direction}: {gate_reason}")
                return
            if conf_res:
                breakdown["Confluence"] = conf_res.get("summary", "")
                reason = f"{reason} | {conf_res.get('summary', '')}"

            sl_plan = self.smart_sl.plan(asset, direction, price)
            if not sl_plan["ok"]:
                self.db.log_rejected(asset, price, score, f"SmartSL: {sl_plan['reason']}",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "SmartSL", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                logger.info(f"🧭 SmartSL skip [{asset}] {direction}: {sl_plan['reason']}")
                return
            sl, tp1, tp2, tp3, risk, rr = (sl_plan[k] for k in ("sl", "tp1", "tp2", "tp3", "risk", "rr"))
            reason = f"{reason} | SL {sl_plan['sl_pct']:.2f}% {sl_plan['anchor_kind']}"

            sizing = self._size_signal(asset, direction, price, sl, score, self.asset_state[asset]["htf_trend"])
            if sizing.get("skipped"):
                self.db.log_rejected(asset, price, score, f"Sizing: {sizing.get('skip_reason')}",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "Sizing", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            heat_ok, heat_pct, heat_reason = self._portfolio_check(direction, new_risk_usd=sizing.get("risk_usd", 0.0))
            if not heat_ok:
                self.db.log_rejected(asset, price, score, f"Portfolio {heat_reason} (open heat {heat_pct}%)",
                                     self.asset_state[asset]["volatility"],
                                     breakdown.get("Regime", "V10_INST"),
                                     "PortfolioHeat", score_breakdown=json.dumps(breakdown),
                                     status="REJECTED", direction=direction)
                self.memory.update_state({"rejected_signals_count": 1})
                return

            trade_id = self.db.generate_trade_id()
            token = f"V10-{asset}-{int(time.time()*1000)}"

            signal = {
                'asset': asset, 'direction': direction, 'entry': price,
                'sl': sl, 'tp1': tp1, 'tp2': tp2, 'tp3': tp3,
                'sqs': score, 'session': breakdown.get("Session", "ALWAYS"),
                'patterns': patterns, 'logic': reason,
                'news': self.news.last_news.get('title', '')[:100],
                'volatility': self.asset_state[asset]["volatility"],
                'regime': breakdown.get("Regime", "V10_INST"),
                'htf_trend': self.asset_state[asset]["htf_trend"],
                'news_score': self.asset_state[asset]["news_sentiment"],
                'score': score, 'confidence': status,
                'pending_candles': Config.PENDING_VERIFICATION_CANDLES,
                'volume_decay_threshold': Config.VOLUME_DECAY_THRESHOLD,
                'dynamic_min_sqs': Config.MIN_SCORE_FOR_SIGNAL,
                'signal_type': 'V10_INST', 'signal_token': token,
                'trade_id': trade_id, 'score_breakdown': json.dumps(breakdown),
                'quantity': sizing["quantity"], 'risk_usd': sizing["risk_usd"],
                'notional': sizing.get("notional", 0.0),
                'size_note': sizing.get("size_note", "")
            }

            self.pending_queue.add_signal(signal)
            self.memory.update_state({"total_signals_generated": 1})
            logger.info(
                f"⏳ Added to 5m Verification Queue: {asset} {direction} @ {price:.2f} | "
                f"Score: {score} ({status}) | Qty: {sizing['quantity']} | Risk: ${sizing['risk_usd']}"
            )

    def _active_snapshot(self):
        with self.trade_lock:
            return {tid: dict(t) for tid, t in self.active_trades.items()}

    def _portfolio_check(self, direction, new_risk_usd=0.0):
        """(ok, heat_pct, reason). Naye trade ka risk bhi heat mein jodkar."""
        return self.sizing_engine.check_portfolio(
            self._active_snapshot(), new_direction=direction, new_risk_usd=new_risk_usd)

    def _size_signal(self, asset, direction, entry, sl, score, htf_trend, counter_trend=None):
        try:
            atr_1h = self.topology.get_atr(asset, period=14, tf=3600)
            candles_15m = self.topology.get_completed(asset, 900) or []
            vol_ratio = PositionSizingEngine.vol_ratio_from_candles(candles_15m)
            open_risk = self.sizing_engine.open_risk(self._active_snapshot().values())
            return self.sizing_engine.calculate(
                entry=entry,
                sl=sl,
                symbol=asset,
                quality_score=score,
                direction=direction,
                htf_trend=htf_trend,
                atr=atr_1h,
                vol_ratio=vol_ratio,
                open_risk_usd=open_risk,
                counter_trend=counter_trend,
            )
        except Exception as e:
            logger.error(f"Sizing error [{asset}]: {e}", exc_info=True)
            return PositionSizingEngine._skip_result(f"SizingError: {e}", entry=entry)

    def _log_fast_reject(self, asset, price, direction, reason, gate, strength, extra=None):
        """Impulse mode par kisi gate ne roka: dashboard funnel ke liye ek baar log karo."""
        if not self.impulse.log_gate_once(asset, gate):
            return
        try:
            self.db.log_rejected(
                asset=asset, price=price, score=int(strength), reason=f"Impulse blocked: {reason}",
                volatility=self.asset_state[asset]["volatility"], regime="IMPULSE",
                gate_name=gate, score_breakdown=json.dumps(extra or {}), status="REJECTED",
                direction=direction or ""
            )
            self.memory.update_state({"rejected_signals_count": 1})
        except Exception as e:
            logger.error(f"Fast reject log error: {e}")

    # ---------------- v14: Trade Autopsy hooks (sirf observe; trade ko kabhi nahi rokte) ----------------
    def _autopsy_feed(self, asset, price):
        if self.autopsy is not None:
            self.autopsy.feed_price(asset, price)

    def _autopsy_open(self, trade_id, signal, price, sl, tp1, tp2, tp3, qty, risk_usd, runner):
        if self.autopsy is None:
            return
        try:
            asset = signal.get('asset', '')
            sl_pct, anchor_kind = parse_sl_from_logic(signal.get('logic', ''))
            conf = {}
            if self.confluence is not None:
                last = self.confluence.last(asset, "entry")
                if last:
                    conf = {"summary": last.get("summary", ""), "ok": last.get("ok"),
                            "age_sec": int(time.time() - last.get("ts", time.time())),
                            "checks": {k: {"ok": v.get("ok"), "detail": str(v.get("detail", ""))[:160]}
                                       for k, v in (last.get("checks") or {}).items()}}
            flow = {}
            try:
                sym = asset.lower()
                w = self.futures_stream.get_flow_window(sym, Config.CVD_WINDOW_MINUTES)
                flow = {"imbalance_pct": round(w["imbalance"] * 100.0, 2), "delta": round(w["delta"], 3),
                        "price_chg_pct": round(w["price_chg_pct"], 3),
                        "cvd_div": self.futures_stream.get_cvd_divergence(sym, Config.CVD_WINDOW_MINUTES)}
            except Exception:
                pass
            ctx = {
                "source": "FAST" if signal.get('fast_track') else "15M",
                "regime": signal.get('regime', ''), "session": signal.get('session', ''),
                "score": signal.get('score', 0), "confidence": signal.get('confidence', ''),
                "htf_trend": signal.get('htf_trend', ''), "signal_type": signal.get('signal_type', ''),
                "sl_pct": sl_pct, "anchor_kind": anchor_kind, "runner": bool(runner),
                "volatility": signal.get('volatility', ''), "confluence": conf, "flow": flow,
            }
            trade = {"id": trade_id, "asset": asset, "direction": signal.get('direction', 'BUY'),
                     "entry": price, "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                     "entry_time": int(time.time()), "quantity": qty, "risk_usd": risk_usd,
                     "regime": signal.get('regime', '')}
            self.autopsy.on_open(trade, ctx)
        except Exception as e:
            logger.error(f"Autopsy open hook error: {e}", exc_info=True)

    def _autopsy_close(self, tid, trade, price, pnl, reason):
        if self.autopsy is not None:
            self.autopsy.on_close(tid, price, pnl, reason, trade=trade)

    # ---------------- v12: capacity + confluence gate / reversal logic ----------------
    def _entry_gates_v12(self, asset, direction, price):
        """(ok, reason, gate_name, details). Pehle capacity (1/coin, max 2 total), phir confluence."""
        with self.trade_lock:
            total_open = len(self.active_trades)
            asset_open = sum(1 for t in self.active_trades.values() if t['asset'] == asset)
        if asset_open >= Config.MAX_TRADES_PER_ASSET:
            return False, f"Max {Config.MAX_TRADES_PER_ASSET} open trade per coin ({asset})", "MaxPerAsset", {}
        if total_open >= Config.MAX_OPEN_TRADES:
            return False, f"Max {Config.MAX_OPEN_TRADES} concurrent trades open", "MaxOpenTrades", {}
        if not Config.CONFLUENCE_ENABLED:
            return True, "confluence disabled", "Confluence", {}
        if self.confluence is None:
            return (not Config.CONFLUENCE_FAIL_CLOSED), "Confluence gate unavailable", "Confluence", {}
        try:
            res = self.confluence.check(asset, direction, price, mode="entry")
            return bool(res.get("ok")), res.get("reason", ""), "Confluence", res
        except Exception as e:
            logger.error(f"Confluence gate error [{asset}]: {e}", exc_info=True)
            return (not Config.CONFLUENCE_FAIL_CLOSED), f"Confluence error: {e}", "Confluence", {}

    def _trade_net_profit(self, trade, price):
        """(in_profit, raw_move, est_net_move). _close_trade wale hi formula se."""
        entry = float(trade.get('entry', 0) or 0)
        raw = (price - entry) if trade.get('direction', 'BUY') == 'BUY' else (entry - price)
        est = trade_pnl(trade, price, qty=1.0)[1]
        return est > 0.0, raw, est

    def _reversal_warn(self, trade, price, source, summary=""):
        """Loss mein chal rahe trade par opposite confirm: SL chalne do, sirf Telegram warning (rate-limited)."""
        tid = trade.get('id')
        now = time.time()
        if now - self._last_reversal_warn.get(tid, 0.0) < Config.REVERSAL_ALERT_COOLDOWN_SECONDS:
            return
        self._last_reversal_warn[tid] = now
        d = trade.get('direction', 'BUY')
        entry = float(trade.get('entry', 0) or 0)
        opp = "SELL" if d == "BUY" else "BUY"
        _, raw, _est = self._trade_net_profit(trade, price)
        pct = (raw / entry * 100.0) if entry else 0.0
        try:
            self.telegram.send_message(
                f"⚠️ <b>REVERSAL WARNING ({trade.get('asset', '')})</b>\n"
                f"Open: <b>{d}</b> @ {entry:.2f} | Now {price:.2f} ({pct:+.2f}%)\n"
                f"Opposite <b>{opp}</b> confirm: {html.escape(str(source))} {html.escape(str(summary))}\n"
                f"🛡️ Trade loss mein hai - <b>fixed SL {float(trade.get('sl', 0)):.2f}</b> chalega, market close nahi kiya."
            )
        except Exception as e:
            logger.error(f"Reversal warn error: {e}")

    def _opposite_signal_source(self, asset, d):
        opp = "SELL" if d == "BUY" else "BUY"
        try:
            if self.absorption_meter.get_strong_opposite(asset, d):
                return "Absorption"
        except Exception:
            pass
        try:
            with self.impulse.lock:
                imp = self.impulse.active.get(asset)
                if (imp and imp.get("direction") == opp and imp.get("stage") != "FIRED"
                        and float(imp.get("strength", 0)) >= Config.IMPULSE_MIN_STRENGTH):
                    return f"Impulse({imp.get('kind')},{int(float(imp.get('strength', 0)))})"
        except Exception:
            pass
        return ""

    def _reversal_scan(self, asset, price):
        """Open trade ke khilaf CONFIRMED opposite signal (source + confluence):
           profit mein (ya TP1 hit + net +ve) = market par close + Telegram; loss mein = fixed SL + sirf warning."""
        if not Config.REVERSAL_EXIT_ENABLED:
            return
        try:
            with self.trade_lock:
                trade = next((dict(t) for t in self.active_trades.values() if t['asset'] == asset), None)
            if not trade:
                return
            d = trade['direction']
            opp = "SELL" if d == "BUY" else "BUY"
            source = self._opposite_signal_source(asset, d)
            conf_ok, summary, inst_rev = True, "", False
            if self.confluence is not None:
                res = self.confluence.check(asset, opp, price, mode="reversal")
                conf_ok = bool(res.get("ok"))
                summary = res.get("summary", "")
                inst_rev = bool(res.get("inst_reversal"))
            if not source and not inst_rev:
                return
            if not conf_ok and not trade.get('profit_locked'):
                return      # TP2 ke baad (80% booked) sirf opposite source kaafi hai
            if not source:
                source = "Institutional"
            in_profit, raw, _est = self._trade_net_profit(trade, price)
            if in_profit:
                try:
                    self.telegram.send_message(
                        f"🔁 <b>REVERSAL PROFIT EXIT ({asset})</b>\n"
                        f"Open <b>{d}</b> @ {trade['entry']:.2f} -> market close @ {price:.2f}\n"
                        f"Opposite <b>{opp}</b> confirmed: {html.escape(source)} {html.escape(summary)}\n"
                        f"💰 Profit book kiya (reversal se pehle)."
                    )
                except Exception as e:
                    logger.error(f"Reversal exit alert error: {e}")
                with self.trade_lock:
                    if trade['id'] in self.active_trades:
                        self._close_trade(trade['id'], price, raw, f"Reversal-ProfitExit ({source})")
            else:
                self._reversal_warn(trade, price, source, summary)
        except Exception as e:
            logger.error(f"Reversal scan error [{asset}]: {e}", exc_info=True)

    def _run_fast_track(self, asset, price):
        """5m candle close par Impulse scan -> entry decision -> gates -> signal (5m queue bypass)."""
        if not Config.FAST_TRACK_ENABLED:
            return
        try:
            self.impulse.on_candle_close(asset, 300, price)
            if self.topology.candle_just_closed[900].get(asset, False):
                self.impulse.on_candle_close(asset, 900, price)

            with self.trade_lock:
                if any(t['asset'] == asset for t in self.active_trades.values()):
                    return

            mcb_active, _ = self.is_mcb_tripped()
            daily_active, _ = self.is_daily_cb_active()
            weekly_active, _ = self.is_weekly_cb_active()
            if mcb_active or daily_active or weekly_active:
                self.impulse._note(asset, "Circuit breaker active: fast-track paused")
                return

            dec = self.impulse.decide_entry(asset, price)
            if not dec:
                return

            direction = dec.get("direction") or (dec.get("imp") or {}).get("direction")
            strength = (dec.get("imp") or {}).get("strength", 0)
            if not dec.get("ok"):
                self._log_fast_reject(asset, price, direction, dec.get("reason", "blocked"),
                                       dec.get("gate", "ImpulseGate"), strength)
                return

            if not self._signal_limit_ok():
                self._log_fast_reject(asset, price, direction, "Global daily limit reached", "DailyLimit", strength)
                return

            since_last = time.time() - self.asset_last_signal.get(asset, 0)
            if since_last < Config.FAST_ASSET_COOLDOWN_SECONDS:
                self._log_fast_reject(asset, price, direction,
                                       f"Asset cooldown ({int(Config.FAST_ASSET_COOLDOWN_SECONDS / 60)}m)",
                                       "Cooldown", strength)
                return

            gate_ok, gate_reason, gate_name, conf_res = self._entry_gates_v12(asset, direction, price)
            if not gate_ok:
                self._log_fast_reject(asset, price, direction, gate_reason, gate_name, strength,
                                      extra={"confluence": conf_res.get("summary", "")} if conf_res else None)
                return

            corr_ok, corr_reason = self._correlation_shield_ok(asset, direction)
            if not corr_ok:
                self._log_fast_reject(asset, price, direction, corr_reason, "CorrelationShield", strength)
                return

            heat_ok, heat_pct, heat_reason = self._portfolio_check(direction)
            if not heat_ok:
                self._log_fast_reject(asset, price, direction,
                                       f"Portfolio {heat_reason} (open heat {heat_pct}%)",
                                       "PortfolioHeat", strength)
                return

            sizing = self._size_signal(asset, direction, price, dec["sl"], strength,
                                       self.asset_state[asset]["htf_trend"], counter_trend=dec.get("counter"))
            if sizing.get("skipped"):
                self._log_fast_reject(asset, price, direction, f"Sizing: {sizing.get('skip_reason')}",
                                       "Sizing", strength)
                return

            heat_ok, heat_pct, heat_reason = self._portfolio_check(direction, new_risk_usd=sizing.get("risk_usd", 0.0))
            if not heat_ok:
                self._log_fast_reject(asset, price, direction,
                                       f"Portfolio {heat_reason} (open heat {heat_pct}%)",
                                       "PortfolioHeat", strength)
                return

            score = int(round(strength))
            tier = "EXTREME" if score >= 80 else ("HIGH" if score >= 65 else "VALID")
            token = f"V11-{asset}-{int(time.time() * 1000)}"
            trade_id = self.db.generate_trade_id()
            logic = (f"{dec['kind']} {dec['mode']} | str:{score} | HTF:{dec['bias']}"
                     f"{' counter-trend' if dec['counter'] else ''} | ATR15:{dec['atr']:.2f}")
            breakdown = {"Regime": "IMPULSE", "Kind": dec["kind"], "Mode": dec["mode"],
                         "Strength": score, "HTFBias": dec["bias"], "CounterTrend": dec["counter"],
                         "Total": score, "Direction": direction}
            if conf_res:
                breakdown["Confluence"] = conf_res.get("summary", "")
                logic = f"{logic} | {conf_res.get('summary', '')}"
            logic = f"{logic} | SL {dec.get('sl_pct', 0.0):.2f}% {dec.get('anchor_kind', '')}"
            signal = {
                'asset': asset, 'direction': direction, 'entry': price,
                'sl': dec['sl'], 'tp1': dec['tp1'], 'tp2': dec['tp2'], 'tp3': dec['tp3'],
                'sqs': score, 'session': InstitutionalSignalEngine.get_ist_session()[0],
                'patterns': {dec['kind']: 1}, 'logic': logic,
                'news': self.news.last_news.get('title', '')[:100],
                'volatility': self.asset_state[asset]["volatility"],
                'regime': "IMPULSE", 'htf_trend': self.asset_state[asset]["htf_trend"],
                'news_score': self.asset_state[asset]["news_sentiment"],
                'score': score, 'confidence': tier,
                'dynamic_min_sqs': int(Config.IMPULSE_MIN_STRENGTH),
                'signal_type': 'V11_IMPULSE', 'signal_token': token, 'trade_id': trade_id,
                'score_breakdown': json.dumps(breakdown),
                'quantity': sizing["quantity"], 'risk_usd': sizing["risk_usd"],
                'risk_inr': sizing.get("risk_inr", 0.0), 'size_note': sizing.get("size_note", ""),
                'notional': sizing.get("notional", 0.0),
                'fast_track': True, 'runner': True,
                'rr': dec.get('rr'), 'anchor_kind': dec.get('anchor_kind', ''),
            }
            self.impulse.mark_fired(asset)
            self.memory.update_state({"total_signals_generated": 1})
            self.db.log_observation(
                asset=asset, price=price, direction=direction, score=score, status="IMPULSE",
                reason=logic, breakdown=breakdown, volatility=self.asset_state[asset]["volatility"]
            )
            logger.info(f"⚡ FAST-TRACK SIGNAL: {asset} {direction} @ {price:.2f} | {logic}")
            self._send_final_signal(signal)
        except Exception as e:
            logger.error(f"Fast-track error [{asset}]: {e}", exc_info=True)

    def run_impulse_backtest(self, symbol: str, days: int) -> bool:
        """Background thread mein backtest (ek samay par sirf ek)."""
        st = self.backtest_state
        if st.get("running"):
            return False
        st.update({"running": True, "symbol": symbol, "days": days,
                   "started": int(time.time()), "finished": 0, "error": ""})

        def _job():
            try:
                st["results"][symbol] = ImpulseBacktester().run(symbol, days)
            except Exception as e:
                st["error"] = str(e)
                logger.error(f"Backtest error: {e}", exc_info=True)
            finally:
                st["running"] = False
                st["finished"] = int(time.time())

        threading.Thread(target=_job, daemon=True).start()
        return True

    def _send_final_signal(self, signal):
        try:
            asset = signal['asset']
            direction = signal['direction']
            price = signal['entry']

            # --- HARD CONTROL LOCK: Reversal Alert + Same-Trend Hold Confirmation (No Greed) ---
            existing_trade = None
            total_open = 0
            with self.trade_lock:
                total_open = len(self.active_trades)
                for t in self.active_trades.values():
                    if t['asset'] == asset:
                        existing_trade = dict(t)
                        break

            if existing_trade is not None:
                open_dir = existing_trade.get('direction', '')
                entry_p = existing_trade.get('entry', 0)
                tp1_p = existing_trade.get('tp1', 0)
                tp2_p = existing_trade.get('tp2', 0)
                tp3_p = existing_trade.get('tp3', 0)
                now_ts = time.time()

                if open_dir and open_dir != direction:
                    # Opposite signal -> Reversal Warning Alert (naya trade open nahi hoga)
                    if not hasattr(self, "_last_reversal_alert"):
                        self._last_reversal_alert = {}
                    if now_ts - self._last_reversal_alert.get(asset, 0) >= 900:
                        self._last_reversal_alert[asset] = now_ts
                        try:
                            self.telegram.send_message(
                                f"⚠️ <b>REVERSAL ALERT ({asset})</b>\n"
                                f"Active Trade: <b>{open_dir}</b> @ {entry_p:.2f}\n"
                                f"Opposite Signal: <b>{direction}</b> @ {price:.2f} (Score: {signal.get('score', 0)})\n"
                                f"🛑 <i>Naya trade open nahi kiya — SL aur TP1/TP2/TP3 par dhyan rakhein.</i>"
                            )
                        except Exception as alert_err:
                            logger.error(f"Reversal alert error: {alert_err}")
                elif open_dir == direction:
                    # Same direction signal -> Hold Motivation Alert (No Greed, koi extra add nahi)
                    if not hasattr(self, "_last_hold_alert"):
                        self._last_hold_alert = {}
                    if now_ts - self._last_hold_alert.get(asset, 0) >= 1800:
                        self._last_hold_alert[asset] = now_ts
                        try:
                            self.telegram.send_message(
                                f"✅ <b>TREND HOLD CONFIRMATION ({asset})</b>\n"
                                f"Active Trade: <b>{open_dir}</b> @ {entry_p:.2f} (Current: {price:.2f})\n"
                                f"Targets: TP1: {tp1_p:.2f} | TP2: {tp2_p:.2f} | TP3: {tp3_p:.2f}\n"
                                f"🧘 <i>Trend abhi bhi aapke side hai — bina greed (laalach) ke apne TP plan par bane rahein. Naya trade add nahi kiya gaya.</i>"
                            )
                        except Exception as hold_err:
                            logger.error(f"Hold alert error: {hold_err}")

                logger.info(f"🛑 Blocked extra trade for {asset} {direction}: active {open_dir} trade running")
                return

            if total_open >= Config.MAX_OPEN_TRADES:
                logger.info(f"🛑 Blocked {asset} {direction}: max {Config.MAX_OPEN_TRADES} active trades already open")
                return

            if signal.get('fast_track'):
                sl, tp1, tp2, tp3 = signal['sl'], signal['tp1'], signal['tp2'], signal['tp3']
                risk = abs(price - sl)
                rr = float(signal.get('rr') or (abs(tp1 - price) / risk if risk > 0 else 0.0))   # rr = TP1 basis
                plan_anchor = signal.get('anchor_kind', '')
            else:
                sl_plan = self.smart_sl.plan(asset, direction, price)
                if not sl_plan["ok"]:
                    self.db.log_rejected(asset, price, signal.get('score', 0),
                                         f"SmartSL(final): {sl_plan['reason']}", signal['volatility'],
                                         signal['regime'], "SmartSL", status="REJECTED", direction=direction)
                    self.memory.update_state({"rejected_signals_count": 1})
                    return
                sl, tp1, tp2, tp3, risk, rr = (sl_plan[k] for k in ("sl", "tp1", "tp2", "tp3", "risk", "rr"))
                plan_anchor = sl_plan.get('anchor_kind', '')
            runner = bool(signal.get('runner'))

            sqs = signal['sqs']
            session = signal['session']
            patterns = signal['patterns']
            logic = signal['logic']
            news = signal['news']
            volatility = signal['volatility']
            regime = signal['regime']
            htf_trend = signal['htf_trend']
            news_score = signal['news_score']
            dm = signal.get('dynamic_min_sqs', 0)
            st = signal.get('signal_type', 'V10_INST')
            token = signal.get('signal_token')
            trade_id = signal.get('trade_id') or self.db.generate_trade_id()
            pattern_name = list(patterns.keys())[0] if patterns else "raw_flow"
            total_score = signal.get('score', 0)
            confidence = signal.get('confidence', 'HIGH')
            breakdown = signal.get('score_breakdown', '')
            qty = signal.get('quantity', 0.0)
            risk_usd = signal.get('risk_usd', 0.0)
            risk_inr = signal.get('risk_inr', risk_usd * self.sizing_engine.USD_INR_RATE)
            size_note = signal.get('size_note', '')
            if not signal.get('fast_track'):
                sizing_now = self._size_signal(asset, direction, price, sl, signal.get('score', 0),
                                               signal.get('htf_trend', ''))
                if sizing_now.get('skipped'):
                    self.db.log_rejected(asset, price, signal.get('score', 0),
                                         f"Sizing(final): {sizing_now.get('skip_reason')}", volatility, regime,
                                         "Sizing", status="REJECTED", direction=direction)
                    self.memory.update_state({"rejected_signals_count": 1})
                    logger.info(f"⏭️ {asset} ({direction}) skipped at final sizing: {sizing_now.get('skip_reason')}")
                    return
                qty = sizing_now.get('quantity', qty)
                risk_usd = sizing_now.get('risk_usd', risk_usd)
                risk_inr = sizing_now.get('risk_inr', risk_inr)
                size_note = sizing_now.get('size_note', size_note)
                heat_ok, heat_pct, heat_reason = self._portfolio_check(direction, new_risk_usd=risk_usd)
                if not heat_ok:
                    self.db.log_rejected(asset, price, signal.get('score', 0),
                                         f"Portfolio(final) {heat_reason} (open heat {heat_pct}%)", volatility, regime,
                                         "PortfolioHeat", status="REJECTED", direction=direction)
                    self.memory.update_state({"rejected_signals_count": 1})
                    return

            self.db.log_trade(trade_id, asset, direction, price, sl, tp1, tp2, tp3, total_score, confidence,
                              list(patterns.keys()), logic, volatility, regime, htf_trend,
                              news_score, session, sqs, pattern_name, dm, qty, risk_usd,
                              st, token, breakdown)

            if self.mongo.db is not None:
                self.mongo.save_trade_backup({
                    'id': trade_id, 'asset': asset, 'direction': direction,
                    'entry': price, 'stop_loss': sl, 'take_profit': tp3,
                    'tp1': tp1, 'tp2': tp2, 'tp3': tp3, 'tp1_hit': False, 'tp2_hit': False,
                    'score': total_score, 'status': 'open', 'signal_type': st,
                    'regime': regime, 'signal_token': token, 'entry_time': int(time.time()),
                    'quantity': qty, 'risk_usd': risk_usd, 'runner': runner
                })

            self.telegram.fire_signal(
                asset=asset, direction=direction, price=price, sl=sl,
                tp1=tp1, tp2=tp2, tp3=tp3, logic=logic, news=news,
                score=total_score, trade_id=trade_id, session=session,
                rr=rr, regime=regime, signal_token=token, tier=confidence, quantity=qty, runner=runner
            )

            self.asset_last_signal[asset] = time.time()
            self.signal_timestamps.append(time.time())

            with self.trade_lock:
                self.active_trades[trade_id] = {
                    'id': trade_id, 'asset': asset, 'direction': direction,
                    'entry': price, 'sl': sl, 'tp': tp3,
                    'tp1': tp1, 'tp2': tp2, 'tp3': tp3,
                    'tp1_hit': False, 'tp2_hit': False,
                    'entry_time': int(time.time()),
                    'health': 100, 'regime': regime, 'signal_token': token,
                    'quantity': qty, 'risk_usd': risk_usd,
                    'runner': runner, 'tp3_hit': False,
                    'tp_level': 0, 'booked_pnl': 0.0
                }
            self._autopsy_open(trade_id, signal, price, sl, tp1, tp2, tp3, qty, risk_usd, runner)

            self.memory.update_state({"accepted_signals_count": 1})
            logger.info(f"🚀 FINAL V10 SIGNAL FIRED: {asset} {direction} @ {price:.2f} | TP1:{tp1:.2f} TP2:{tp2:.2f} TP3:{tp3:.2f}")
            logger.info(f"🎯 Plan {asset} {direction} | "
                        + plan_log_text(price, sl, tp1, tp2, tp3, "SmartSL", plan_anchor)
                        + f" | RR(TP1) {rr:.2f}")
        except Exception as e:
            logger.error(f"Error sending final signal: {e}", exc_info=True)

    def _update_active_trades(self, asset, price):
        with self.trade_lock:
            to_close = []
            for tid, trade in list(self.active_trades.items()):
                if trade['asset'] != asset:
                    continue

                buy = trade['direction'] == 'BUY'
                entry = trade['entry']
                final = Config.FINAL_TP_LEVEL

                # Ek hi tick mein kai level cross hon to sab ek-ek karke lock hote hain
                level = trade.get('tp_level', 0)
                while level < final:
                    target = tp_price(trade, level + 1)
                    if not (price >= target if buy else price <= target):
                        break
                    level += 1
                    self._lock_tp_level(tid, trade, level, price)

                if level >= final:
                    exit_p = tp_price(trade, final) if Config.SL_FILL_AT_LEVEL else price
                    to_close.append((tid, exit_p, f"TP{final} Final Target Hit"))
                elif (price <= trade['sl']) if buy else (price >= trade['sl']):
                    # sl_armed: pehle price SL ke safe side dikha tha. Warna (restart/gap) market price par fill.
                    use_level = Config.SL_FILL_AT_LEVEL and trade.get('sl_armed')
                    exit_p = trade['sl'] if use_level else price
                    reason = (f"Trailing SL Hit (TP{level} locked)"
                              if level and Config.TRAIL_SL_ENABLED else "Stop Loss Hit")
                    to_close.append((tid, exit_p, reason))
                else:
                    trade['sl_armed'] = True

            for tid, exit_p, reason in to_close:
                trade = self.active_trades.get(tid)
                if trade:
                    raw_move = exit_p - trade['entry'] if trade['direction'] == 'BUY' else trade['entry'] - exit_p
                    self._close_trade(tid, exit_p, raw_move, reason)

    def _lock_tp_level(self, tid, trade, level, price):
        """TP level lock: TP1/TP2 par partial profit turant total mein jodo, phir SL trail karo."""
        trade['tp_level'] = level
        booked_now = None
        if level <= 2:
            trade[f'tp{level}_hit'] = True
            if level == 2:
                trade['profit_locked'] = True      # 80% book ho chuka
            booked = trade_pnl(trade, price)[0]
            booked_now = booked - trade.get('booked_pnl', 0.0)
            trade['booked_pnl'] = booked
            self.memory.update_state({"total_pnl": float(booked_now)})
            self.sizing_engine.invalidate_cache()
        elif level == 3:
            trade['tp3_hit'] = True
        trade['sl'] = locked_sl(trade, level)

        fields = {'tp_level': level, 'stop_loss': trade['sl'], 'booked_pnl': trade.get('booked_pnl', 0.0)}
        if level <= 2:
            fields[f'tp{level}_hit'] = True
        self.mongo.update_trade_fields(tid, fields)
        self.db.update_trade_sqlite(tid, fields)

        label = {1: "TP1 (50% Booked)", 2: "TP2 (80% Booked)"}.get(level, f"TP{level} Locked")
        if level < Config.FINAL_TP_LEVEL:
            self.telegram.fire_partial_tp(tid, trade['asset'], trade['direction'], label,
                                          price, trade['sl'], booked_now)

    def _close_trade(self, tid, price, raw_move, reason=""):
        trade = self.active_trades.pop(tid, None)
        if not trade:
            return

        entry_time = trade.get('entry_time', int(time.time()))
        entry = trade.get('entry', 0)
        asset = trade.get('asset', '')
        d = trade.get('direction', 'BUY')
        qty = float(trade.get('quantity', 0.0))
        already_booked = float(trade.get('booked_pnl', 0.0))   # TP hit par total_pnl mein jud chuka
        pnl = trade_pnl(trade, price)[1]                       # poore trade ka PnL

        self.db.close_trade(tid, price, pnl, reason)
        self.mongo.close_trade_mongo(tid, price, pnl, reason)
        self._autopsy_close(tid, trade, price, pnl, reason)
        self.telegram.fire_trade_close(tid, asset, entry, price, pnl, reason, entry_time, qty)
        logger.info(f"🏁 Trade #{tid} ({asset}) closed @ {price:.2f} | Qty: {qty} | PnL: {pnl:+.2f} | Reason: {reason}")

        mem = self.memory.get_or_create_state()
        consec_losses = int(mem.get("consecutive_losses", 0))
        updates = {"total_trades_closed": 1, "total_pnl": float(pnl - already_booked)}

        if pnl > 0:
            updates["total_wins"] = 1
            updates["consecutive_losses"] = 0
        elif pnl < 0:
            updates["total_losses"] = 1
            consec_losses += 1
            updates["consecutive_losses"] = consec_losses

        if consec_losses >= Config.MCB_MAX_CONSECUTIVE_LOSSES:
            until_ts = int(time.time()) + Config.MCB_COOLDOWN_SECONDS
            updates["mcb_until_ts"] = until_ts
            self.pending_queue.clear_all("MCB Activated")
            self.telegram.fire_cb_alert("MCB (3 Consecutive Losses)", Config.MCB_COOLDOWN_SECONDS // 60)

        self.memory.update_state(updates, absolute_keys={"consecutive_losses", "mcb_until_ts"})
        self.sizing_engine.invalidate_cache()

        daily_balance = float(mem.get("daily_start_balance", Config.ACCOUNT_BALANCE_USD))
        weekly_balance = float(mem.get("weekly_start_balance", Config.ACCOUNT_BALANCE_USD))
        current_balance = Config.ACCOUNT_BALANCE_USD + float(mem.get("total_pnl", 0.0)) + pnl - already_booked

        daily_loss_pct = ((daily_balance - current_balance) / daily_balance * 100) if daily_balance > 0 else 0
        weekly_loss_pct = ((weekly_balance - current_balance) / weekly_balance * 100) if weekly_balance > 0 else 0

        if daily_loss_pct >= Config.DAILY_LOSS_LIMIT_PCT:
            until_ts = int(time.time()) + Config.DAILY_LOSS_PAUSE_SECONDS
            self.memory.update_state({"daily_cb_until_ts": until_ts}, absolute_keys={"daily_cb_until_ts"})
            self.pending_queue.clear_all("Daily CB Activated")
            self.telegram.fire_cb_alert("Daily Loss Limit Hit", Config.DAILY_LOSS_PAUSE_SECONDS // 60)

        if weekly_loss_pct >= Config.WEEKLY_LOSS_LIMIT_PCT:
            until_ts = int(time.time()) + Config.WEEKLY_LOSS_PAUSE_SECONDS
            self.memory.update_state({"weekly_cb_until_ts": until_ts}, absolute_keys={"weekly_cb_until_ts"})
            self.pending_queue.clear_all("Weekly CB Activated")
            self.telegram.fire_cb_alert("Weekly Loss Limit Hit", Config.WEEKLY_LOSS_PAUSE_SECONDS // 60)

    def _update_indicators(self, asset, price):
        try:
            with self.topology.lock:
                c15_all = self.topology.get_completed(asset, 900)
                c15 = [c['close'] for c in c15_all][-150:]
                if len(c15) >= 50:
                    e20, e50 = self.topology._ema(c15, 20), self.topology._ema(c15, 50)
                    if e20 and e50:
                        self.asset_state[asset]["trend"] = "BULLISH" if e20[-1] > e50[-1] else "BEARISH"
                self.asset_state[asset]["rsi"] = self.topology._calc_rsi(c15, 14)
                self.asset_state[asset]["adx"] = self.topology.get_adx(asset, 900)
                p_change = c15_all[-1]['close'] - c15_all[-1]['open']
                _, q_label = self.signal_engine.get_oi_quadrant(asset, p_change)
                self.asset_state[asset]["oi_quadrant"] = q_label
                c1h = [c['close'] for c in self.topology.get_completed(asset, 3600)][-150:]
                if len(c1h) >= 50:
                    e20_1h, e50_1h = self.topology._ema(c1h, 20), self.topology._ema(c1h, 50)
                    if e20_1h and e50_1h:
                        self.asset_state[asset]["htf_trend"] = "BULLISH" if e20_1h[-1] > e50_1h[-1] else "BEARISH"
                atr = self.topology.get_atr(asset, period=14, tf=900)
                if atr and price > 0:
                    self.asset_state[asset]["volatility"] = round((atr / price) * 100, 3)
                neut = self.neutral_engine.detect(asset, price, tf=900)
                self.asset_state[asset]["neutral_pattern"] = neut.get("pattern", "None")
                self.asset_state[asset]["funding_rate"] = self.futures_stream.get_funding_rate(asset.lower())
                self.asset_state[asset]["ob_imbalance"] = self.futures_stream.get_ob_imbalance(asset.lower())
        except Exception as e:
            logger.error(f"Indicator update error: {e}")

    def _process_queue(self):
        while True:
            try:
                item = self.price_queue.get(timeout=1)
                if item:
                    self._handle_price_tick(*item)
            except queue.Empty:
                pass
            except Exception as e:
                logger.error(f"Queue processing error: {e}")

    def run(self):
        threading.Thread(target=start_health_server, args=(self,), daemon=True).start()
        threading.Thread(target=self._ping_self_loop, daemon=True).start()
        with ThreadPoolExecutor(max_workers=3) as executor:      # kam parallel = Bybit rate-limit se bachav
            futures = [executor.submit(self._load_and_backfill, asset, tf)
                       for asset in Config.ASSETS for tf in [60, 300, 900, 3600, 14400]]
            for _ in as_completed(futures):
                pass
        logger.info(f"📚 Lambi history load ho rahi hai ({Config.HISTORY_DAYS} din) - uske baad live...")
        self._load_all_long_history()
        for asset in Config.ASSETS:
            self.topology.initialize_structure(asset)
            c15 = self.topology.get_completed(asset, 900)
            if c15:
                self.asset_state[asset]["price"] = c15[-1]["close"]
                self._update_indicators(asset, c15[-1]["close"])

        self._ready = True
        self.stream = BinancePublicStream(self._on_price)
        self.stream.start()
        self.telegram.send_message(
            "<b>AlphaBot v11.0 PRO Online</b>\n"
            "✅ Backtest + Position Sizing + Daily/Weekly CB Active\n"
            "✅ OI 4-Quadrant + Funding + TP1/TP2/TP3 Scale-Out Active\n"
            "⚡ Impulse Fast-Track + Runner Trailing + Impulse Radar Active\n"
            "🧱 v12: Confluence Gate (HTF+XRay+VP+CVD+OI) + Live CVD + Reversal Profit-Exit Active"
        )
        last_news = 0
        while True:
            time.sleep(15)
            if time.time() - last_news > 300:
                news = self.news.fetch_latest()
                if news.get("fresh") and news.get("articles"):
                    for a in Config.ASSETS:
                        self.asset_state[a]["news_sentiment"] = news["articles"][0]["sentiment"]
                last_news = time.time()

    def _load_and_backfill(self, asset, tf):
        interval = _BINANCE_INTERVAL[tf]
        candles, src = fetch_klines_multi(asset, tf, 300)
        candles = [c for c in candles if DataValidator.validate_candle(c)]
        if candles:
            with self.topology.lock:
                self.topology.candles[tf][asset] = candles
            logger.info(f"Backfilled {len(candles)} candles for {asset} ({interval}) via {src}")
            return

        logger.error(f"REST backfill FAILED for {asset} ({interval}) - Mongo fallback try")
        saved = self.mongo.load_candles(asset, tf, limit=300)
        if saved:
            last_ts = int(saved[-1].get("timestamp", 0))
            if time.time() - (last_ts + tf) <= 3 * tf:       # sirf taaza candles; purani + gap se galat signal bante hain
                for c in saved:
                    c.setdefault("complete", True)
                with self.topology.lock:
                    self.topology.candles[tf][asset] = saved
                logger.warning(f"Mongo fallback used for {asset} ({interval}): {len(saved)} candles")
                return
            logger.error(f"Mongo candles stale for {asset} ({interval}) "
                         f"(last {int((time.time() - last_ts) / 60)} min purani) - ignore")
        logger.error(f"No history for {asset} ({interval}); live ticks se build hoga (WARMING_UP rahega)")

    def _load_long_history(self, asset, tf):
        """Delta sync: Mongo se stored history + sirf bacha hua hissa REST se. Source sticky (mix nahi)."""
        label = _BINANCE_INTERVAL[tf]
        try:
            now = time.time()
            need = int(Config.HISTORY_DAYS * 86400 / tf)
            window_start = int(now - Config.HISTORY_DAYS * 86400)
            window_start -= window_start % tf

            stored = self.mongo.load_candle_history(asset, tf, window_start)
            series_src = stored[-1].get("source") if stored else None
            stored = [c for c in stored if c.get("source") == series_src]      # sirf ek hi source ki series
            merged = {c["timestamp"]: c for c in stored}
            n_stored, new_candles, notes = len(merged), {}, []

            def _fetch(**kw):
                got, s_ = fetch_klines_history(asset, tf, only_src=series_src, **kw)
                return got

            if not merged:
                got, s_ = fetch_klines_history(asset, tf, need)
                series_src = s_
                for c in got:
                    new_candles[c["timestamp"]] = c
                notes.append("full")
            else:
                last_ts, first_ts = max(merged), min(merged)
                # 1) aage ka delta: last_ts se 2 candle pehle se ab tak
                if last_ts + 2 * tf <= now:
                    got = _fetch(need=int((now - last_ts) / tf) + 4, stop_ts=last_ts - 2 * tf)
                    if got:
                        for c in got:
                            new_candles[c["timestamp"]] = c
                        notes.append(f"delta+{len([c for c in got if c['timestamp'] > last_ts])}")
                    else:
                        notes.append(f"delta FAIL ({series_src}) - stored data last "
                                     f"{int((now - last_ts) / 60)} min purana")
                # 2) HISTORY_DAYS badhne par peeche ka hissa
                if first_ts > window_start + 2 * tf:
                    got = _fetch(need=int((first_ts - window_start) / tf) + 2, end_ms=first_ts * 1000 - 1)
                    for c in got:
                        new_candles[c["timestamp"]] = c
                    if got:
                        notes.append(f"back+{len(got)}")
                # 3) bich ke gaps (outage) - sirf wahi tukde
                allts = sorted(set(merged) | set(new_candles))
                gaps = [(a_, b_) for a_, b_ in zip(allts, allts[1:]) if b_ - a_ > tf][:20]
                healed = 0
                for a_, b_ in gaps:
                    got = _fetch(need=int((b_ - a_) / tf) + 2, end_ms=b_ * 1000 - 1, stop_ts=a_)
                    for c in got:
                        if c["timestamp"] not in merged:
                            healed += 1
                        new_candles[c["timestamp"]] = c
                if gaps:
                    notes.append(f"gaps {len(gaps)} (healed {healed} candles)")

            merged.update(new_candles)
            candles = [merged[k] for k in sorted(merged) if k >= window_start][-need:]
            candles = [c for c in candles if DataValidator.validate_candle(c)]
            if not candles:
                logger.error(f"Long history FAILED for {asset} ({label})")
                return
            if new_candles:
                for c in new_candles.values():
                    c["source"] = series_src
                self.mongo.save_candle_history(asset, tf, sorted(new_candles.values(), key=lambda x: x["timestamp"]))
            self.mongo.prune_candle_history(asset, tf, window_start)      # retention = HISTORY_DAYS, koi TTL/extra margin nahi
            with self.topology.lock:
                self.topology.long_history[tf][asset] = candles
            logger.info(f"📚 Long history {asset} ({label}): {len(candles)} candles "
                        f"[mongo {n_stored} + new {len(new_candles)}] src={series_src} {' | '.join(notes)}")
            self._log_baseline(asset)
        except Exception as e:
            logger.error(f"Long history error {asset} {tf}: {e}")

    def _log_baseline(self, asset):
        # 15m + 1h dono aa jayein tab hi baseline nikalo (baad wala thread chalata hai)
        with self.topology.lock:
            ok = bool(self.topology.long_history[900][asset]) and bool(self.topology.long_history[3600][asset])
        if not ok:
            return
        b = self.topology.compute_baseline(asset)
        if not b:
            return
        key = (b["n15"], b["n1h"], b["n4h"])
        if self.topology.baseline[asset] and (self.topology.baseline[asset]["n15"],
                                              self.topology.baseline[asset]["n1h"],
                                              self.topology.baseline[asset]["n4h"]) == key:
            return                       # wahi data - dobara log nahi
        self.topology.baseline[asset] = b
        logger.info(
            f"📊 Baseline {asset}: {b['days']}d ({b['n15']} x15m, {b['n1h']} x1h, {b['n4h']} x4h) | "
            f"volatility now {b['range_pct_now']}% vs median {b['range_pct_median']}% (P{b['volatility_pctile']:.0f}) | "
            f"volume {b['volume_vs_median']}x median (P{b['volume_pctile']:.0f}) | "
            f"range pos {b['range_pos_pct']}% | ret_total {b.get('ret_total_pct', 'NA')}%")

    def _load_all_long_history(self):
        self.mongo.log_candle_history_report()
        jobs = [(a, tf) for a in Config.ASSETS for tf in (3600, 14400, 900)]   # 15m sabse bada - aakhir me
        ex = ThreadPoolExecutor(max_workers=3)
        futs = [ex.submit(self._load_long_history, a, tf) for a, tf in jobs]
        done, pending = futures_wait(futs, timeout=Config.HISTORY_TIMEOUT_SEC)
        ex.shutdown(wait=False)       # jo bache wo background me chalte rahenge
        if pending:
            logger.warning(f"Long history: {len(pending)} job abhi baaki (background me chalenge)")
        for a in Config.ASSETS:
            self._log_baseline(a)

    def _on_price(self, asset, price, volume):
        if DataValidator.validate_price(price) and DataValidator.validate_volume(volume):
            try:
                self.price_queue.put_nowait((asset, price, volume))
            except queue.Full:
                try:
                    self.price_queue.get_nowait()
                    self.price_queue.put_nowait((asset, price, volume))
                except Exception:
                    pass

    def _ping_self_loop(self):
        while True:
            time.sleep(300)
            try:
                if Config.RENDER_URL:
                    url = Config.RENDER_URL.strip()
                    if not url.startswith("http"):
                        url = f"https://{url}"
                    requests.get(url, timeout=10)
            except Exception:
                pass

# =====================================================================
# DASHBOARD & HEALTH SERVER
# =====================================================================
def start_health_server(orchestrator):
    port = int(os.environ.get("PORT", 10000))
    owner_name = "Saruk Ahmed Laskar"

    # ═══════════════════════════════════════════════════════════════════
    # 🎨 FOOTER THEME SYSTEM — SIRF YAHAN CHANGE KARO
    # ═══════════════════════════════════════════════════════════════════
    # Preset options: "cyan_glass", "navy", "purple", "teal", "charcoal", "solid"
    # Ya seedha color: "#1a2235", "rgb(26,34,53)", "linear-gradient(...)"
    # ═══════════════════════════════════════════════════════════════════
    FOOTER_THEME = "cyan_glass"

    _FOOTER_PRESETS = {
        "cyan_glass": {
            "bg": "linear-gradient(180deg, rgba(0,212,255,.08) 0%, rgba(0,212,255,.02) 100%)",
            "border": "1px solid rgba(0,212,255,.25)",
            "glow": "0 4px 24px rgba(0,212,255,.08), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #00d4ff 20%, #7c3aed 80%, transparent)",
            "blur": "blur(12px)",
        },
        "navy": {
            "bg": "linear-gradient(180deg, #1a2235 0%, #0f1626 100%)",
            "border": "1px solid #2a3448",
            "glow": "0 4px 20px rgba(0,0,0,.35), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #00d4ff 20%, #7c3aed 80%, transparent)",
            "blur": "none",
        },
        "purple": {
            "bg": "linear-gradient(135deg, #1a0f2e 0%, #0d0518 100%)",
            "border": "1px solid rgba(168,85,247,.3)",
            "glow": "0 4px 24px rgba(168,85,247,.1), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #a855f7 20%, #00d4ff 80%, transparent)",
            "blur": "none",
        },
        "teal": {
            "bg": "linear-gradient(180deg, #0f2027 0%, #0a1418 100%)",
            "border": "1px solid rgba(20,241,149,.2)",
            "glow": "0 4px 24px rgba(20,241,149,.06), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #14f195 20%, #00d4ff 80%, transparent)",
            "blur": "none",
        },
        "charcoal": {
            "bg": "linear-gradient(180deg, #1c1815 0%, #0e0b09 100%)",
            "border": "1px solid rgba(255,184,0,.18)",
            "glow": "0 4px 24px rgba(255,184,0,.06), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #ffb800 20%, #ff3b5c 80%, transparent)",
            "blur": "none",
        },
        "solid": {
            "bg": "#151b28",
            "border": "1px solid #2a3448",
            "glow": "0 4px 20px rgba(0,0,0,.35), inset 0 1px 0 rgba(255,255,255,.03)",
            "topline": "linear-gradient(90deg, transparent, #00d4ff 20%, #7c3aed 80%, transparent)",
            "blur": "none",
        },
    }

    def _resolve_footer_theme(theme):
        if not isinstance(theme, str) or not theme:
            return _FOOTER_PRESETS["cyan_glass"]
        if theme in _FOOTER_PRESETS:
            return _FOOTER_PRESETS[theme]
        low = theme.lower().lstrip()
        if low.startswith(("#", "rgb", "hsl")) or "gradient" in low:
            return {
                "bg": theme,
                "border": "1px solid rgba(255,255,255,.06)",
                "glow": "0 4px 20px rgba(0,0,0,.35), inset 0 1px 0 rgba(255,255,255,.03)",
                "topline": "linear-gradient(90deg, transparent, #00d4ff 20%, #7c3aed 80%, transparent)",
                "blur": "none",
            }
        logger.warning(f"Unknown FOOTER_THEME '{theme}', falling back to cyan_glass")
        return _FOOTER_PRESETS["cyan_glass"]

    _ft = _resolve_footer_theme(FOOTER_THEME)
    FOOTER_BG = _ft["bg"]
    FOOTER_BORDER = _ft["border"]
    FOOTER_GLOW = _ft["glow"]
    FOOTER_TOPLINE = _ft["topline"]
    FOOTER_BLUR = _ft["blur"]
    logger.info(f"🎨 Footer theme: {FOOTER_THEME}")

    # ─── helpers (unchanged logic) ───────────────────────────────────
    def _to_float(val, default: float = 0.0) -> float:
        try:
            num = float(val)
            return num if math.isfinite(num) else default
        except (TypeError, ValueError):
            return default

    def _to_int(val, default: int = 0) -> int:
        try:
            return int(float(val))
        except (TypeError, ValueError):
            return default

    def _token_ok(token: str) -> bool:
        return bool(Config.DASHBOARD_TOKEN) and hmac.compare_digest(
            str(token or ""), Config.DASHBOARD_TOKEN
        )

    def _ctl_form(action, label, extra=None, kind="primary"):
        if not Config.DASHBOARD_TOKEN:
            return "<span class='tok-missing'>⚠️ DASHBOARD_TOKEN set karein</span>"
        hidden = "".join(
            f"<input type='hidden' name='{html.escape(str(k))}' value='{html.escape(str(v))}'>"
            for k, v in (extra or {}).items()
        )
        return (
            f"<form method='post' action='{action}' class='ctl-form'>{hidden}"
            f"<input type='password' name='token' placeholder='••••' class='tok-input'>"
            f"<button class='btn-ctl btn-{kind}' type='submit'>{label}</button></form>"
        )

    def _sparkline(asset: str) -> str:
        try:
            with orchestrator.topology.lock:
                candles = orchestrator.topology.get_completed(asset, 900)
            if len(candles) < 5:
                return ""
            recent = candles[-24:]
            prices = [float(c["close"]) for c in recent]
            p_min, p_max = min(prices), max(prices)
            p_range = (p_max - p_min) or 1.0
            w, h = 220.0, 42.0
            pts = []
            for i, p in enumerate(prices):
                x = i / max(len(prices) - 1, 1) * w
                y = h - ((p - p_min) / p_range) * (h - 4) - 2
                pts.append(f"{x:.1f},{y:.1f}")
            rising = prices[-1] >= prices[0]
            color = "#00e676" if rising else "#ff3b5c"
            glow = "rgba(0,230,118,.35)" if rising else "rgba(255,59,92,.35)"
            pts_str = " ".join(pts)
            return (
                f'<svg class="spark" viewBox="0 0 {int(w)} {int(h)}" '
                f'preserveAspectRatio="none" style="filter:drop-shadow(0 0 6px {glow})">'
                f'<polyline fill="none" stroke="{color}" stroke-width="1.8" '
                f'stroke-linejoin="round" stroke-linecap="round" points="{pts_str}"/></svg>'
            )
        except Exception:
            return ""

    class H(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def _json(self, payload, status=200):
            body = json.dumps(payload, indent=2, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _api_state(self):
            mem = orchestrator.memory.get_or_create_state() or {}
            with orchestrator.trade_lock:
                trades = [dict(t) for t in orchestrator.active_trades.values()]
            mcb = orchestrator.is_mcb_tripped()
            dcb = orchestrator.is_daily_cb_active()
            wcb = orchestrator.is_weekly_cb_active()
            wins = _to_int(mem.get("total_wins"), 0)
            losses = _to_int(mem.get("total_losses"), 0)
            closed_total = max(_to_int(mem.get("total_trades_closed"), 0), wins + losses)
            win_pct = round((wins / closed_total * 100.0), 1) if closed_total > 0 else 0.0
            loss_pct = round((losses / closed_total * 100.0), 1) if closed_total > 0 else 0.0
            return {
                "version": "11.0-PRO",
                "owner": owner_name,
                "uptime_s": max(0, int(time.time() - orchestrator.start_time)),
                "assets": {a: dict(orchestrator.asset_state.get(a, {})) for a in Config.ASSETS},
                "active_trades": trades,
                "pending": len(orchestrator.pending_queue.pending),
                "radar": orchestrator.impulse.radar(),
                "circuit_breakers": {"mcb": mcb, "daily": dcb, "weekly": wcb},
                "performance": {
                    "wins": wins, "losses": losses,
                    "closed_trades": closed_total,
                    "win_pct": win_pct, "loss_pct": loss_pct,
                },
                "memory": {
                    k: mem.get(k)
                    for k in (
                        "accepted_signals_count", "rejected_signals_count",
                        "total_trades_closed", "total_wins", "total_losses", "total_pnl",
                    )
                },
            }

        def do_POST(self):
            try:
                length = _to_int(self.headers.get("Content-Length"), 0)
            except Exception:
                length = 0
            raw = self.rfile.read(min(max(length, 0), 4096)).decode("utf-8", "ignore")
            form = urllib.parse.parse_qs(raw)
            if not _token_ok(form.get("token", [""])[0]):
                msg = "Forbidden: token galat ya DASHBOARD_TOKEN set nahi hai.".encode("utf-8")
                self.send_response(403)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(msg)))
                self.end_headers()
                self.wfile.write(msg)
                return
            path_only = self.path.split("?")[0]
            if path_only == "/reset_mcb":
                orchestrator.reset_mcb()
            elif path_only == "/close_trade":
                try:
                    tid = _to_int(form.get("id", ["0"])[0], 0)
                    with orchestrator.trade_lock:
                        trade = orchestrator.active_trades.get(tid)
                        if trade:
                            curr = _to_float(
                                orchestrator.asset_state.get(trade["asset"], {}).get("price"),
                                _to_float(trade.get("entry"), 0.0),
                            )
                            entry_px = _to_float(trade.get("entry"), curr)
                            raw_move = (curr - entry_px) if trade.get("direction") == "BUY" else (entry_px - curr)
                            orchestrator._close_trade(tid, curr, raw_move, "ManualDashboardClose")
                except Exception as e:
                    logger.error(f"Manual close error: {e}")
            self.send_response(303)
            self.send_header("Location", "/")
            self.end_headers()

        def do_GET(self):
            path_only = self.path.split("?")[0]

            if path_only in ("/reset_mcb", "/close_trade"):
                msg = "Yeh action sirf dashboard form (POST + token) se chalega.".encode("utf-8")
                self.send_response(405)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(msg)))
                self.end_headers()
                self.wfile.write(msg)
                return

            if path_only == "/api/state":
                self._json(self._api_state())
                return

            if path_only == "/api/diagnostics":
                self._json({
                    "funnel_24h": orchestrator.db.get_rejection_funnel(24),
                    "radar": orchestrator.impulse.radar(),
                })
                return

            if path_only in ("/api/autopsy", "/autopsy.csv"):
                if orchestrator.autopsy is None:
                    self._json({"enabled": False, "note": "Trade Autopsy band hai (AUTOPSY_ENABLED / trade_autopsy.py)"}, 404)
                    return
                _q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                _days = _to_float((_q.get("days") or ["0"])[0], 0.0) or None   # 0 / khaali = saara data
                if path_only == "/api/autopsy":
                    self._json(orchestrator.autopsy.summary(_days))
                else:
                    body = orchestrator.autopsy.export_csv(_days).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/csv; charset=utf-8")
                    self.send_header("Content-Disposition", "attachment; filename=trade_autopsy.csv")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                return

            if path_only in ("/backtest", "/backtest/result"):
                q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                if Config.DASHBOARD_TOKEN and not _token_ok(q.get("token", [""])[0]):
                    self._json({"error": "token required (?token=...)"}, 403)
                    return
                if path_only == "/backtest/result":
                    self._json(orchestrator.backtest_state)
                    return
                symbol = q.get("symbol", ["BTCUSDT"])[0].upper()
                if symbol not in Config.BACKTEST_SYMBOLS:
                    self._json({"error": f"symbol must be one of {Config.BACKTEST_SYMBOLS}"}, 400)
                    return
                days = max(30, min(365, _to_int(q.get("days", ["180"])[0], 180)))
                started = orchestrator.run_impulse_backtest(symbol, days)
                self._json({
                    "status": "started" if started else "already_running",
                    "result_url": "/backtest/result",
                })
                return

            if path_only == "/rejections":
                try:
                    conn = orchestrator.db._get_conn()
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT datetime(timestamp, 'unixepoch'), asset, price, score, reason, "
                        "gate_name, regime, status FROM rejected_signals "
                        "ORDER BY timestamp DESC LIMIT 50"
                    )
                    rows = cur.fetchall()
                    data = [
                        {"time": r[0], "asset": r[1], "price": r[2], "score": r[3],
                         "reason": r[4], "gate": r[5], "regime": r[6], "status": r[7]}
                        for r in rows
                    ]
                    self._json(data, 200)
                except Exception as e:
                    self._json({"error": str(e)}, 200)
                return

            if path_only == "/observations":
                try:
                    obs = orchestrator.db.get_recent_observations(50)
                    self._json(obs, 200)
                except Exception as e:
                    self._json({"error": str(e)}, 200)
                return

            if path_only in ("/", "/health"):
                mem = orchestrator.memory.get_or_create_state() or {}
                session_uptime = max(0, int(time.time() - orchestrator.start_time))
                sh, sm = session_uptime // 3600, (session_uptime % 3600) // 60
                uptime_str = f"{sh}h {sm}m"

                accepted_cnt = _to_int(mem.get("accepted_signals_count"), 0)
                rejected_cnt = _to_int(mem.get("rejected_signals_count"), 0)
                wins = _to_int(mem.get("total_wins"), 0)
                losses = _to_int(mem.get("total_losses"), 0)
                closed_total = max(_to_int(mem.get("total_trades_closed"), 0), wins + losses)
                win_pct = (wins / closed_total * 100.0) if closed_total > 0 else 0.0
                loss_pct = (losses / closed_total * 100.0) if closed_total > 0 else 0.0
                total_pnl = _to_float(mem.get("total_pnl"), 0.0)
                gross_profit, gross_loss = 0.0, 0.0
                try:
                    _pm = orchestrator.db.get_performance_metrics(mem)
                    gross_profit = _to_float(_pm.get("gross_profit"), 0.0)
                    gross_loss = abs(_to_float(_pm.get("gross_loss"), 0.0))
                    _mg = orchestrator.mongo.get_gross_pnl()
                    if _mg:
                        gross_profit, gross_loss = _mg
                    if gross_profit or gross_loss:
                        total_pnl = gross_profit - gross_loss   # teeno card ek hi data se
                except Exception as _gp_err:
                    logger.debug(f"gross pnl fetch error: {_gp_err}")
                autopsy_html = ""
                try:
                    if orchestrator.autopsy is not None:
                        autopsy_html = orchestrator.autopsy.render_html()
                except Exception as _ap_err:
                    logger.debug(f"autopsy render error: {_ap_err}")

                session_name, _ = InstitutionalSignalEngine.get_ist_session()
                mcb_active, mcb_min = orchestrator.is_mcb_tripped()
                daily_active, daily_min = orchestrator.is_daily_cb_active()
                weekly_active, weekly_min = orchestrator.is_weekly_cb_active()
                fg_val = getattr(getattr(orchestrator, "news", None), "fear_greed", "N/A")

                with orchestrator.trade_lock:
                    active_count = len(orchestrator.active_trades)
                    active_assets = {t.get("asset") for t in orchestrator.active_trades.values()}
                with orchestrator.pending_queue.lock:
                    pending_count = len(orchestrator.pending_queue.pending)
                    pending_assets = {p.get("asset") for p in orchestrator.pending_queue.pending.values()}

                cb_tripped = mcb_active or daily_active or weekly_active
                reset_form = _ctl_form("/reset_mcb", "↺ Reset", kind="warning")
                if mcb_active:
                    cb_status = f"<span class='pill pill-bad'>🔴 MCB · {mcb_min}m</span> {reset_form}"
                elif daily_active:
                    cb_status = f"<span class='pill pill-bad'>🔴 Daily CB · {daily_min}m</span> {reset_form}"
                elif weekly_active:
                    cb_status = f"<span class='pill pill-bad'>🔴 Weekly CB · {weekly_min}m</span> {reset_form}"
                else:
                    cb_status = "<span class='pill pill-ok'>🟢 CB Normal</span>"

                asset_tints = {
                    "BTCUSDT": "rgba(247,147,26,.10)",
                    "ETHUSDT": "rgba(98,126,234,.10)",
                    "SOLUSDT": "rgba(153,69,255,.10)",
                }
                symbol_glows = {
                    "BTCUSDT": "linear-gradient(135deg,#f7931a,#ffb84d)",
                    "ETHUSDT": "linear-gradient(135deg,#627eea,#8b9dff)",
                    "SOLUSDT": "linear-gradient(135deg,#9945ff,#14f195)",
                }
                asset_cards_html = ""
                non_zero_cvd_assets = 0
                for a in Config.ASSETS:
                    st = orchestrator.asset_state.get(a, {}) or {}
                    price_val = _to_float(st.get("price"), 0.0)
                    cvd_val = _to_float(orchestrator.futures_stream.get_cvd(a.lower()), 0.0)
                    if abs(cvd_val) > 0.0:
                        non_zero_cvd_assets += 1
                    fr_pct = _to_float(st.get("funding_rate"), 0.0) * 100.0
                    ob_rat = _to_float(st.get("ob_imbalance"), 1.0)
                    rsi_val = _to_float(st.get("rsi"), 50.0)
                    adx_val = _to_float(st.get("adx"), 20.0)
                    abs_score = _to_int(st.get("absorption_score"), 0)
                    abs_dir = str(st.get("absorption_dir") or "").upper()
                    t15_txt = str(st.get("trend") or "NEUTRAL")
                    t1h_txt = str(st.get("htf_trend") or "NEUTRAL")
                    oi_q = str(st.get("oi_quadrant") or "⚪ Neutral")

                    t15_cls = "badge badge-bull" if t15_txt == "BULLISH" else (
                        "badge badge-bear" if t15_txt == "BEARISH" else "badge badge-neutral"
                    )
                    t1h_cls = "badge badge-bull" if t1h_txt == "BULLISH" else (
                        "badge badge-bear" if t1h_txt == "BEARISH" else "badge badge-neutral"
                    )
                    t15_ico = "↗" if t15_txt == "BULLISH" else ("↘" if t15_txt == "BEARISH" else "•")
                    t1h_ico = "↗" if t1h_txt == "BULLISH" else ("↘" if t1h_txt == "BEARISH" else "•")
                    cvd_cls = "mono up" if cvd_val >= 0 else "mono down"
                    cvd_arrow = "↗" if cvd_val >= 0 else "↘"

                    bid_pct = (ob_rat / (1.0 + ob_rat)) * 100.0 if ob_rat > 0 else 50.0
                    bid_pct = max(5.0, min(95.0, bid_pct))
                    ask_pct = 100.0 - bid_pct

                    abs_fill = max(0, min(100, abs_score))
                    abs_bar_cls = "abs-buy" if abs_dir == "BUY" else (
                        "abs-sell" if abs_dir == "SELL" else "abs-neutral"
                    )
                    abs_label = f"{abs_score} · {abs_dir or 'N/A'}"

                    tint = asset_tints.get(a, "rgba(0,0,0,0)")
                    sym_glow = symbol_glows.get(a, "linear-gradient(135deg,#00d4ff,#7c3aed)")

                    if a in active_assets:
                        footer_html = "<div class='asset-foot foot-active'>⚡ SIGNAL ACTIVE</div>"
                    elif a in pending_assets:
                        footer_html = "<div class='asset-foot foot-wait'>⏳ VERIFYING 5m…</div>"
                    else:
                        footer_html = "<div class='asset-foot foot-quiet'>💤 QUIET</div>"

                    spark_svg = _sparkline(a)

                    asset_cards_html += f"""
                    <div class="asset-card" style="--tint:{tint}">
                        <div class="asset-head">
                            <div class="asset-sym-wrap">
                                <span class="asset-sym-dot" style="background:{sym_glow}"></span>
                                <span class="asset-sym">{html.escape(str(Config.DISPLAY_NAMES.get(a, a)))}</span>
                            </div>
                            <span class="asset-price">${price_val:,.2f}</span>
                        </div>
                        {spark_svg}
                        <div class="asset-body">
                            <div class="asset-row">
                                <span class="ar-lbl">15m Trend</span>
                                <span class="{t15_cls}">{t15_ico} {html.escape(t15_txt)}</span>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">1h Trend</span>
                                <span class="{t1h_cls}">{t1h_ico} {html.escape(t1h_txt)}</span>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">OI Flow</span>
                                <span class="badge badge-neutral">{html.escape(oi_q)}</span>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">Funding</span>
                                <b class="mono">{fr_pct:+.4f}%</b>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">OrderBook</span>
                                <div class="ob-wrap">
                                    <span class="mono">{ob_rat:.2f}×</span>
                                    <div class="ob-bar" title="Bid {bid_pct:.0f}% / Ask {ask_pct:.0f}%">
                                        <div class="ob-bid" style="width:{bid_pct:.1f}%"></div>
                                        <div class="ob-ask" style="width:{ask_pct:.1f}%"></div>
                                    </div>
                                </div>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">RSI / ADX</span>
                                <b class="mono">{rsi_val:.1f} / {adx_val:.1f}</b>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">CVD</span>
                                <b class="{cvd_cls}">{cvd_arrow} {cvd_val:+,.1f}</b>
                            </div>
                            <div class="asset-row">
                                <span class="ar-lbl">Absorption</span>
                                <div class="abs-wrap">
                                    <div class="abs-bar">
                                        <div class="abs-fill {abs_bar_cls}" style="width:{abs_fill}%"></div>
                                    </div>
                                    <span class="mono abs-lbl">{html.escape(abs_label)}</span>
                                </div>
                            </div>
                        </div>
                        {footer_html}
                    </div>"""

                pending_rows = ""
                with orchestrator.pending_queue.lock:
                    for _, p in orchestrator.pending_queue.pending.items():
                        dir_txt = html.escape(str(p.get("direction") or ""))
                        dir_cls = "up" if dir_txt == "BUY" else "down"
                        pending_rows += (
                            f"<tr>"
                            f"<td><b>{html.escape(str(p.get('asset', '')))}</b></td>"
                            f"<td><span class='{dir_cls} mono'>{dir_txt}</span></td>"
                            f"<td class='mono'>${_to_float(p.get('entry'), 0.0):,.2f}</td>"
                            f"<td class='mono'><b>{html.escape(str(p.get('score', 0)))}</b></td>"
                            f"<td>{html.escape(str(p.get('confidence', '')))}</td>"
                            f"<td><span class='pill pill-warn'>⏳ Waiting 5m + OB…</span></td>"
                            f"</tr>"
                        )
                if not pending_rows:
                    pending_rows = (
                        "<tr><td colspan='6'><div class='empty-state'>"
                        "<div class='empty-ico'>⏳</div>"
                        "<div class='empty-title'>No signals waiting</div>"
                        "<div class='empty-sub'>5m verification queue is empty</div>"
                        "</div></td></tr>"
                    )

                active_rows = ""
                with orchestrator.trade_lock:
                    for tid, trade in orchestrator.active_trades.items():
                        asset_sym = str(trade.get("asset", ""))
                        entry_px = _to_float(trade.get("entry"), 0.0)
                        curr = _to_float(
                            orchestrator.asset_state.get(asset_sym, {}).get("price"), entry_px
                        )
                        direction = str(trade.get("direction") or "BUY")
                        qty = _to_float(trade.get("quantity"), 0.0)
                        booked, pnl = trade_pnl(trade, curr)   # USD, close hone wale hisab jaisa
                        pnl_pct = (pnl / (entry_px * qty) * 100.0) if entry_px and qty else 0.0
                        pnl_cls = "up" if pnl >= 0 else "down"
                        pnl_arrow = "▲" if pnl >= 0 else "▼"
                        dir_cls = "up" if direction == "BUY" else "down"

                        level = _to_int(trade.get("tp_level"), 0)
                        if level >= 2:
                            tp_status = f"<span class='pill pill-ok'>🔒 TP{level} Locked</span>"
                            row_stage = "stage-tp2"
                        elif level == 1:
                            tp_status = "<span class='pill pill-warn'>🛡️ TP1 Hit · BE</span>"
                            row_stage = "stage-tp1"
                        else:
                            tp_status = "<span class='pill pill-accent'>⏳ Waiting TP1</span>"
                            row_stage = "stage-open"
                        if level < Config.FINAL_TP_LEVEL:
                            tp_status += f"<span class='pnl-pct'>Next TP{level + 1}: ${tp_price(trade, level + 1):,.2f}</span>"
                        if booked:
                            tp_status += f"<span class='pnl-pct'>Booked ${booked:+,.2f}</span>"

                        btn = _ctl_form("/close_trade", "× Close", {"id": tid}, kind="danger")
                        active_rows += (
                            f"<tr class='{row_stage}'>"
                            f"<td class='mono'>#{html.escape(str(tid))}</td>"
                            f"<td><b>{html.escape(asset_sym)}</b></td>"
                            f"<td class='{dir_cls} mono'><b>{html.escape(direction)}</b></td>"
                            f"<td class='mono'>${entry_px:,.2f}</td>"
                            f"<td class='mono'>${curr:,.2f}</td>"
                            f"<td class='mono'>${_to_float(trade.get('sl'), 0.0):,.2f}</td>"
                            f"<td class='mono tp-cell'>"
                            f"<span class='tp-num'>${_to_float(trade.get('tp1'), 0.0):,.2f}</span> "
                            f"<span class='tp-sep'>/</span> "
                            f"<span class='tp-num'>${_to_float(trade.get('tp2'), 0.0):,.2f}</span> "
                            f"<span class='tp-sep'>/</span> "
                            f"<span class='tp-num'>${_to_float(trade.get('tp3'), 0.0):,.2f}</span>"
                            f"</td>"
                            f"<td>{tp_status}</td>"
                            f"<td class='{pnl_cls} mono'><b>{pnl_arrow} ${pnl:+,.2f}</b>"
                            f"<span class='pnl-pct'>({pnl_pct:+.2f}%)</span></td>"
                            f"<td>{btn}</td>"
                            f"</tr>"
                        )
                if not active_rows:
                    active_rows = (
                        "<tr><td colspan='10'><div class='empty-state'>"
                        "<div class='empty-ico'>🛌</div>"
                        "<div class='empty-title'>No active trades</div>"
                        "<div class='empty-sub'>Waiting for next signal…</div>"
                        "</div></td></tr>"
                    )

                observations = orchestrator.db.get_recent_observations(15) or []
                obs_rows = ""
                for obs in observations:
                    st_raw = str(obs.get("status") or "NO SETUP")
                    st_pill = (
                        f"<span class='pill pill-bad'>× {html.escape(st_raw)}</span>"
                        if st_raw in ("REJECTED",)
                        else f"<span class='pill pill-muted'>{html.escape(st_raw)}</span>"
                        if st_raw in ("NO SETUP", "WATCH")
                        else f"<span class='pill pill-ok'>✓ {html.escape(st_raw)}</span>"
                        if st_raw == "VALID"
                        else f"<span class='pill pill-accent'>⚡ {html.escape(st_raw)}</span>"
                        if st_raw == "HIGH"
                        else f"<span class='pill pill-extreme'>🔥 {html.escape(st_raw)}</span>"
                        if st_raw == "EXTREME"
                        else f"<span class='pill pill-muted'>{html.escape(st_raw)}</span>"
                    )
                    obs_rows += (
                        f"<tr>"
                        f"<td><b>{html.escape(str(obs.get('asset', '')))}</b></td>"
                        f"<td class='mono dim'>{html.escape(str(obs.get('time', '')))}</td>"
                        f"<td class='mono'>${_to_float(obs.get('price'), 0.0):,.2f}</td>"
                        f"<td>{html.escape(str(obs.get('direction', '')))}</td>"
                        f"<td class='mono'><b>{html.escape(str(obs.get('score', 0)))}</b></td>"
                        f"<td>{st_pill}</td>"
                        f"<td class='reason-cell'>{html.escape(str(obs.get('reason', ''))[:95])}</td>"
                        f"</tr>"
                    )
                if not obs_rows:
                    obs_rows = (
                        "<tr><td colspan='7'><div class='empty-state'>"
                        "<div class='empty-ico'>📡</div>"
                        "<div class='empty-title'>Waiting for next 15m close</div>"
                        "<div class='empty-sub'>Signal evaluations will appear here</div>"
                        "</div></td></tr>"
                    )

                radar = orchestrator.impulse.radar() or {}
                radar_rows = ""
                for a_sym in Config.ASSETS:
                    rr_ = radar.get(a_sym, {}) or {}
                    s5_ = (rr_.get("scan") or {}).get("5m", {}) or {}
                    s15_ = (rr_.get("scan") or {}).get("15m", {}) or {}
                    act_ = rr_.get("active")
                    note_ = rr_.get("note")
                    act_txt = (
                        f"{act_.get('direction')} {act_.get('kind')} [{act_.get('stage')}] "
                        f"str {act_.get('strength')} ({act_.get('age_min')}m)"
                        if isinstance(act_, dict) else "-"
                    )
                    note_txt = html.escape(str(note_.get("text"))) if isinstance(note_, dict) else "-"
                    radar_rows += (
                        f"<tr>"
                        f"<td><b>{html.escape(str(a_sym))}</b></td>"
                        f"<td class='mono'>{html.escape(str(s5_.get('range_atr', '-')))} / "
                        f"{html.escape(str(s5_.get('vol_ratio', '-')))}×</td>"
                        f"<td class='mono'>{html.escape(str(s15_.get('range_atr', '-')))} / "
                        f"{html.escape(str(s15_.get('vol_ratio', '-')))}×</td>"
                        f"<td class='mono'>{html.escape(str(s15_.get('thrust_atr', '-')))}</td>"
                        f"<td>{html.escape(act_txt)}</td>"
                        f"<td class='reason-cell'>{note_txt}</td>"
                        f"</tr>"
                    )
                p15 = Config.IMPULSE_PARAMS[900]
                p5 = Config.IMPULSE_PARAMS[300]

                fun = orchestrator.db.get_rejection_funnel(24) or {}
                gate_rows = "".join(
                    f"<tr><td class='reason-cell'>{html.escape(str(g.get('gate', '')))}</td>"
                    f"<td class='mono'>{_to_int(g.get('count'), 0)}</td></tr>"
                    for g in (fun.get("gates") or [])
                ) or "<tr><td colspan='2' class='dim'>No data yet</td></tr>"
                reason_rows = "".join(
                    f"<tr><td class='reason-cell'>{html.escape(str(r.get('reason', '')))}</td>"
                    f"<td class='mono'>{_to_int(r.get('count'), 0)}</td></tr>"
                    for r in (fun.get("reasons") or [])
                ) or "<tr><td colspan='2' class='dim'>No data yet</td></tr>"

                pnl_cls = "up" if total_pnl >= 0 else "down"
                pnl_arrow = "▲" if total_pnl >= 0 else "▼"
                pnl_glow_cls = "kpi-glow-up" if total_pnl >= 0 else "kpi-glow-down"
                ratio_sum = win_pct + loss_pct
                win_bar_w = (win_pct / ratio_sum * 100.0) if ratio_sum > 0 else 50.0
                loss_bar_w = (loss_pct / ratio_sum * 100.0) if ratio_sum > 0 else 50.0
                cvd_badge_cls = "pill-ok" if non_zero_cvd_assets > 0 else "pill-warn"
                cvd_badge_txt = f"📊 CVD Active: {non_zero_cvd_assets}/{len(Config.ASSETS)}"
                safe_owner = html.escape(owner_name)
                hdr_cb_cls = "cb-tripped" if cb_tripped else ""

                page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta http-equiv="refresh" content="15">
<title>AlphaBot v11.0 PRO · {safe_owner}</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root {{
  --bg-deep:#0a0e1a; --bg-card:#111827; --bg-card-2:#0d1523; --bg-elev:#1a2235;
  --border:#1f2a3d; --border-hi:#2f3d54;
  --accent:#00d4ff; --accent-2:#7c3aed; --accent-dim:rgba(0,212,255,.12);
  --success:#00e676; --success-dim:rgba(0,230,118,.12);
  --danger:#ff3b5c; --danger-dim:rgba(255,59,92,.12);
  --warning:#ffb800; --warning-dim:rgba(255,184,0,.12);
  --extreme:#a855f7; --extreme-dim:rgba(168,85,247,.12);
  --text:#e8eef5; --muted:#8b95a7; --dim:#5a6577;
  --mono:'JetBrains Mono','SF Mono','Courier New',monospace;
  --sans:'Inter','SF Pro Display','Segoe UI',system-ui,-apple-system,sans-serif;
  --sp1:4px; --sp2:8px; --sp3:12px; --sp4:16px; --sp5:24px;
  --r-sm:6px; --r:12px; --r-lg:16px;
  --sh-sm:0 1px 2px rgba(0,0,0,.35);
  --sh-md:0 8px 24px rgba(0,0,0,.35),0 1px 2px rgba(0,0,0,.5),inset 0 1px 0 rgba(255,255,255,.03);
  --sh-lg:0 20px 48px rgba(0,0,0,.5),0 8px 16px rgba(0,0,0,.4),inset 0 1px 0 rgba(255,255,255,.04);
  --ease:cubic-bezier(.4,0,.2,1);
  /* 🎨 Footer theme (auto-injected from FOOTER_THEME) */
  --foot-bg: {FOOTER_BG};
  --foot-border: {FOOTER_BORDER};
  --foot-glow: {FOOTER_GLOW};
  --foot-topline: {FOOTER_TOPLINE};
  --foot-blur: {FOOTER_BLUR};
}}
* {{ box-sizing:border-box; }}
html, body {{ margin:0; padding:0; }}
body {{
  font-family:var(--sans);
  background:radial-gradient(ellipse at top,#0d1626 0%,#0a0e1a 45%,#050710 100%);
  background-attachment:fixed;
  color:var(--text);
  min-height:100vh;
  padding:16px 16px 32px;
  font-size:14px;
  line-height:1.5;
  -webkit-font-smoothing:antialiased;
}}
.mono {{ font-family:var(--mono); font-variant-numeric:tabular-nums; }}
.up {{ color:var(--success); }}
.down {{ color:var(--danger); }}
.dim {{ color:var(--dim); }}
b {{ font-weight:700; }}

.cmd-header {{
  background:linear-gradient(180deg, rgba(26,34,53,.7) 0%, rgba(15,20,32,.95) 100%);
  border:1px solid var(--border);
  border-radius:var(--r-lg);
  padding:var(--sp3) var(--sp5);
  margin-bottom:var(--sp4);
  box-shadow:var(--sh-lg);
  position:relative;
  overflow:hidden;
  transition:border-color .3s var(--ease);
}}
.cmd-header::after {{
  content:''; position:absolute; bottom:0; left:0; right:0; height:1px;
  background:linear-gradient(90deg, transparent, var(--accent) 20%, var(--accent-2) 50%, var(--accent) 80%, transparent);
  opacity:.7;
}}
.cmd-header.cb-tripped {{
  border-color:rgba(255,59,92,.5);
  animation:cb-pulse 2s ease-in-out infinite;
}}
@keyframes cb-pulse {{
  0%,100% {{ box-shadow:var(--sh-lg),0 0 0 rgba(255,59,92,0); }}
  50% {{ box-shadow:var(--sh-lg),0 0 28px rgba(255,59,92,.35); }}
}}
.hdr-row {{ display:flex; align-items:center; justify-content:space-between; gap:var(--sp3); flex-wrap:wrap; }}
.hdr-top {{ margin-bottom:var(--sp3); }}
.brand {{ display:flex; align-items:center; gap:var(--sp3); flex-wrap:wrap; }}
.logo-orb {{
  width:44px; height:44px; border-radius:50%;
  background:radial-gradient(circle at 30% 25%, #00d4ff 0%, #7c3aed 70%, #4a1d8f 100%);
  display:flex; align-items:center; justify-content:center;
  font-size:22px; color:#fff;
  box-shadow:0 0 24px rgba(0,212,255,.4), inset 0 0 12px rgba(255,255,255,.3);
  animation:orb-pulse 3.5s ease-in-out infinite;
  flex-shrink:0;
}}
@keyframes orb-pulse {{
  0%,100% {{ box-shadow:0 0 24px rgba(0,212,255,.4), inset 0 0 12px rgba(255,255,255,.3); }}
  50% {{ box-shadow:0 0 36px rgba(0,212,255,.7), inset 0 0 16px rgba(255,255,255,.5); }}
}}
.brand-txt {{ display:flex; flex-direction:column; }}
.brand-name {{
  font-size:19px; font-weight:800; letter-spacing:-.02em;
  background:linear-gradient(135deg, var(--text) 0%, var(--accent) 100%);
  -webkit-background-clip:text; -webkit-text-fill-color:transparent;
  background-clip:text;
}}
.brand-name .ver {{
  font-family:var(--mono); font-size:11px; font-weight:600;
  padding:2px 7px; margin-left:6px; border-radius:5px;
  background:rgba(0,212,255,.15); color:var(--accent);
  -webkit-text-fill-color:var(--accent);
  border:1px solid rgba(0,212,255,.3);
  vertical-align:middle;
}}
.brand-tag {{ font-size:11.5px; color:var(--muted); letter-spacing:.02em; }}
.owner-chip {{
  display:inline-flex; align-items:center; gap:6px;
  padding:5px 12px;
  border-radius:999px;
  font-size:12px; font-weight:600;
  background:linear-gradient(135deg, rgba(168,85,247,.15), rgba(124,58,237,.15));
  border:1px solid rgba(168,85,247,.35);
  color:#d2a8ff;
  backdrop-filter:blur(10px);
}}
.hdr-right {{ display:flex; align-items:center; gap:var(--sp3); }}
.live-badge {{
  display:inline-flex; align-items:center; gap:8px;
  padding:6px 14px; border-radius:999px;
  font-size:12px; font-weight:700; letter-spacing:.06em;
  background:rgba(0,230,118,.12);
  color:var(--success);
  border:1px solid rgba(0,230,118,.35);
  position:relative;
}}
.live-dot {{
  width:8px; height:8px; border-radius:50%;
  background:var(--success);
  box-shadow:0 0 8px var(--success);
  position:relative;
}}
.live-dot::after {{
  content:''; position:absolute; inset:0; border-radius:50%;
  background:var(--success);
  animation:ping 1.5s cubic-bezier(0,0,.2,1) infinite;
}}
@keyframes ping {{
  0% {{ transform:scale(1); opacity:.7; }}
  80%,100% {{ transform:scale(2.5); opacity:0; }}
}}
.hdr-mid {{
  padding-top:var(--sp3);
  border-top:1px solid var(--border);
  gap:var(--sp4);
  justify-content:flex-start;
}}
.hdr-metric {{
  display:inline-flex; align-items:center; gap:6px;
  font-size:12.5px; color:var(--muted);
}}
.hdr-metric .k {{ font-weight:500; }}
.hdr-metric b {{ color:var(--text); font-family:var(--mono); font-weight:600; }}
.hdr-metric .ico {{ font-size:14px; }}
.hdr-sep {{ width:1px; height:16px; background:var(--border-hi); }}

.pill {{
  display:inline-flex; align-items:center; gap:4px;
  padding:4px 10px; border-radius:999px;
  font-size:11.5px; font-weight:600; letter-spacing:.01em;
  border:1px solid transparent; white-space:nowrap;
}}
.pill-ok {{ background:var(--success-dim); color:var(--success); border-color:rgba(0,230,118,.35); }}
.pill-bad {{ background:var(--danger-dim); color:var(--danger); border-color:rgba(255,59,92,.35); }}
.pill-warn {{ background:var(--warning-dim); color:var(--warning); border-color:rgba(255,184,0,.35); }}
.pill-accent {{ background:var(--accent-dim); color:var(--accent); border-color:rgba(0,212,255,.35); }}
.pill-extreme {{ background:var(--extreme-dim); color:var(--extreme); border-color:rgba(168,85,247,.35); }}
.pill-muted {{ background:rgba(139,149,167,.1); color:var(--muted); border-color:rgba(139,149,167,.25); }}

.kpi-grid {{
  display:grid; grid-template-columns:repeat(auto-fit, minmax(170px, 1fr));
  gap:var(--sp3); margin-bottom:var(--sp4);
}}
.kpi {{
  background:linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-left:3px solid var(--accent);
  border-radius:var(--r);
  padding:var(--sp3) var(--sp4);
  box-shadow:var(--sh-md);
  transition:all .22s var(--ease);
  position:relative;
  overflow:hidden;
}}
.kpi::after {{
  content:''; position:absolute; top:0; left:0; right:0; height:1px;
  background:linear-gradient(90deg, transparent, rgba(255,255,255,.08), transparent);
}}
.kpi:hover {{
  transform:translateY(-2px);
  border-left-width:4px;
  box-shadow:var(--sh-lg);
}}
.kpi.accent-success {{ border-left-color:var(--success); }}
.kpi.accent-danger {{ border-left-color:var(--danger); }}
.kpi.accent-warning {{ border-left-color:var(--warning); }}
.kpi.accent-extreme {{ border-left-color:var(--extreme); }}
.kpi.accent-accent {{ border-left-color:var(--accent); }}
.kpi-head {{ display:flex; align-items:center; gap:8px; margin-bottom:8px; }}
.kpi-icon {{
  width:28px; height:28px; border-radius:8px;
  display:inline-flex; align-items:center; justify-content:center;
  background:rgba(255,255,255,.04);
  border:1px solid var(--border-hi);
  font-size:14px;
}}
.kpi.accent-success .kpi-icon {{ background:var(--success-dim); border-color:rgba(0,230,118,.3); }}
.kpi.accent-danger .kpi-icon {{ background:var(--danger-dim); border-color:rgba(255,59,92,.3); }}
.kpi.accent-warning .kpi-icon {{ background:var(--warning-dim); border-color:rgba(255,184,0,.3); }}
.kpi.accent-extreme .kpi-icon {{ background:var(--extreme-dim); border-color:rgba(168,85,247,.3); }}
.kpi.accent-accent .kpi-icon {{ background:var(--accent-dim); border-color:rgba(0,212,255,.3); }}
.kpi-label {{
  font-size:11.5px; font-weight:600; letter-spacing:.03em;
  color:var(--muted); text-transform:uppercase;
}}
.kpi-val {{
  font-family:var(--mono); font-size:26px; font-weight:700;
  letter-spacing:-.02em; line-height:1.1;
  color:var(--text);
}}
.kpi-val.up {{ color:var(--success); text-shadow:0 0 20px rgba(0,230,118,.25); }}
.kpi-val.down {{ color:var(--danger); text-shadow:0 0 20px rgba(255,59,92,.25); }}
.kpi-sub {{ font-size:11.5px; color:var(--muted); margin-top:4px; font-family:var(--mono); }}
.kpi-glow-up {{ box-shadow:var(--sh-md), inset 0 0 24px rgba(0,230,118,.06); }}
.kpi-glow-down {{ box-shadow:var(--sh-md), inset 0 0 24px rgba(255,59,92,.06); }}

.split-wrap {{
  background:linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  padding:var(--sp3) var(--sp4);
  margin-bottom:var(--sp4);
  box-shadow:var(--sh-sm);
}}
.split-labels {{
  display:flex; justify-content:space-between;
  font-size:12px; font-weight:600;
  margin-bottom:8px; font-family:var(--mono);
}}
.split-track {{
  height:8px; border-radius:999px;
  background:#1a2235; overflow:hidden;
  display:flex;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}}
.split-win {{ background:linear-gradient(90deg,#00b359,#00e676); height:100%; transition:width .5s var(--ease); }}
.split-loss {{ background:linear-gradient(90deg,#ff3b5c,#c81e3f); height:100%; transition:width .5s var(--ease); }}

.cards-grid {{
  display:grid; grid-template-columns:repeat(auto-fit, minmax(300px, 1fr));
  gap:var(--sp3); margin-bottom:var(--sp4);
}}
.asset-card {{
  background:
    radial-gradient(circle at 100% 0%, var(--tint, transparent) 0%, transparent 55%),
    linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  padding:var(--sp4);
  box-shadow:var(--sh-md);
  transition:all .22s var(--ease);
  position:relative;
  overflow:hidden;
}}
.asset-card:hover {{
  transform:translateY(-3px);
  border-color:rgba(0,212,255,.4);
  box-shadow:var(--sh-lg), 0 0 24px rgba(0,212,255,.08);
}}
.asset-head {{
  display:flex; justify-content:space-between; align-items:center;
  margin-bottom:var(--sp2);
}}
.asset-sym-wrap {{ display:flex; align-items:center; gap:8px; }}
.asset-sym-dot {{
  width:14px; height:14px; border-radius:50%;
  box-shadow:0 0 10px currentColor;
}}
.asset-sym {{ font-size:15px; font-weight:700; letter-spacing:-.01em; }}
.asset-price {{
  font-family:var(--mono); font-size:20px; font-weight:700;
  color:var(--text); letter-spacing:-.02em;
}}
.spark {{
  width:100%; height:42px; display:block;
  margin:6px 0 var(--sp3);
}}
.asset-body {{ display:flex; flex-direction:column; gap:8px; }}
.asset-row {{
  display:flex; justify-content:space-between; align-items:center;
  font-size:12.5px; gap:8px;
}}
.ar-lbl {{ color:var(--muted); font-weight:500; flex-shrink:0; }}
.badge {{
  display:inline-flex; align-items:center; gap:4px;
  padding:2px 8px; border-radius:6px;
  font-size:11.5px; font-weight:700;
}}
.badge-bull {{ background:var(--success-dim); color:var(--success); }}
.badge-bear {{ background:var(--danger-dim); color:var(--danger); }}
.badge-neutral {{ background:rgba(139,149,167,.12); color:var(--muted); }}
.ob-wrap {{ display:flex; align-items:center; gap:8px; }}
.ob-bar {{
  width:80px; height:6px; border-radius:999px;
  background:#1a2235; overflow:hidden; display:flex;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}}
.ob-bid {{ background:linear-gradient(90deg,#00b359,#00e676); height:100%; }}
.ob-ask {{ background:linear-gradient(90deg,#c81e3f,#ff3b5c); height:100%; }}
.abs-wrap {{ display:flex; align-items:center; gap:8px; }}
.abs-bar {{
  width:80px; height:6px; border-radius:999px;
  background:#1a2235; overflow:hidden;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}}
.abs-fill {{ height:100%; transition:width .4s var(--ease); }}
.abs-buy {{ background:linear-gradient(90deg,#00b359,#00e676); box-shadow:0 0 8px rgba(0,230,118,.4); }}
.abs-sell {{ background:linear-gradient(90deg,#c81e3f,#ff3b5c); box-shadow:0 0 8px rgba(255,59,92,.4); }}
.abs-neutral {{ background:linear-gradient(90deg,#0891b2,#00d4ff); }}
.abs-lbl {{ font-size:11px; color:var(--muted); }}
.asset-foot {{
  margin-top:var(--sp3); padding:8px var(--sp3);
  border-radius:8px; text-align:center;
  font-size:11.5px; font-weight:700; letter-spacing:.06em;
}}
.foot-active {{
  background:var(--success-dim); color:var(--success);
  border:1px solid rgba(0,230,118,.35);
  animation:foot-pulse 2s ease-in-out infinite;
}}
@keyframes foot-pulse {{
  0%,100% {{ box-shadow:0 0 0 rgba(0,230,118,0); }}
  50% {{ box-shadow:0 0 16px rgba(0,230,118,.3); }}
}}
.foot-wait {{
  background:var(--warning-dim); color:var(--warning);
  border:1px solid rgba(255,184,0,.35);
}}
.foot-quiet {{
  background:rgba(139,149,167,.08); color:var(--dim);
  border:1px solid rgba(139,149,167,.2);
}}

.section-title {{
  display:flex; align-items:center; gap:10px;
  margin:var(--sp5) 0 var(--sp3);
  font-size:15px; font-weight:700;
  letter-spacing:-.01em;
}}
.section-title::before {{
  content:''; width:3px; height:16px; border-radius:2px;
  background:linear-gradient(180deg, var(--accent), var(--accent-2));
}}
.sub-note {{ font-size:12px; color:var(--muted); margin-bottom:var(--sp3); }}

.table-wrap {{
  background:linear-gradient(180deg, #0f172a 0%, #0b1220 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  overflow:hidden;
  box-shadow:var(--sh-md);
  margin-bottom:var(--sp4);
}}
.table-scroll {{ max-height:520px; overflow-y:auto; overflow-x:auto; }}
table {{ border-collapse:collapse; width:100%; font-size:12.5px; }}
thead th {{
  position:sticky; top:0; z-index:10;
  background:linear-gradient(180deg, #1a2332 0%, #131a26 100%);
  color:var(--accent);
  text-transform:uppercase;
  font-size:10.5px; font-weight:700; letter-spacing:.08em;
  padding:10px 10px; text-align:center;
  border-bottom:1px solid var(--border-hi);
}}
tbody td {{
  padding:9px 10px; text-align:center;
  border-bottom:1px solid rgba(31,42,61,.6);
  transition:background .15s var(--ease);
}}
tbody tr:nth-child(even) td {{ background:rgba(255,255,255,.012); }}
tbody tr:hover td {{ background:rgba(0,212,255,.05); }}
tbody tr:first-child td {{ transition:box-shadow .15s var(--ease); }}
tbody tr:hover td:first-child {{ box-shadow:inset 2px 0 0 var(--accent); }}
tr.stage-open td:first-child {{ box-shadow:inset 3px 0 0 var(--accent); }}
tr.stage-tp1 td:first-child {{ box-shadow:inset 3px 0 0 var(--warning); }}
tr.stage-tp2 td:first-child {{ box-shadow:inset 3px 0 0 var(--success); }}
.reason-cell {{ text-align:left; color:var(--muted); font-size:12px; }}
.tp-cell {{ font-size:11.5px; }}
.tp-num {{ color:var(--text); }}
.tp-sep {{ color:var(--dim); margin:0 2px; }}
.pnl-pct {{ font-size:10.5px; color:var(--muted); display:block; }}

.empty-state {{ padding:32px 16px; text-align:center; }}
.empty-ico {{ font-size:32px; margin-bottom:8px; opacity:.7; }}
.empty-title {{ font-size:14px; font-weight:600; color:var(--text); margin-bottom:4px; }}
.empty-sub {{ font-size:12px; color:var(--muted); }}

.ctl-form {{ display:inline-flex; align-items:center; gap:5px; }}
.tok-input {{
  width:56px; padding:4px 6px;
  border-radius:6px;
  border:1px solid var(--border);
  background:#0a0e1a; color:var(--text);
  font-size:11px; font-family:var(--mono);
  transition:all .15s var(--ease);
}}
.tok-input:focus {{
  outline:none; border-color:var(--accent);
  box-shadow:0 0 0 2px rgba(0,212,255,.2);
}}
.tok-missing {{
  font-size:10.5px; color:var(--warning);
  background:var(--warning-dim);
  padding:3px 8px; border-radius:5px;
}}
.btn-ctl {{
  border:0; cursor:pointer;
  padding:4px 10px; border-radius:6px;
  font-size:11px; font-weight:700;
  font-family:var(--sans); letter-spacing:.02em;
  transition:all .15s var(--ease);
}}
.btn-primary {{ background:linear-gradient(135deg,#00d4ff,#0891b2); color:#001018; }}
.btn-primary:hover {{ box-shadow:0 0 16px rgba(0,212,255,.4); transform:translateY(-1px); }}
.btn-primary:active {{ transform:scale(.95); }}
.btn-danger {{
  background:linear-gradient(135deg,#ff3b5c,#c81e3f);
  color:#fff; box-shadow:0 4px 12px rgba(255,59,92,.25);
}}
.btn-danger:hover {{ box-shadow:0 0 20px rgba(255,59,92,.5); transform:translateY(-1px); }}
.btn-danger:active {{ transform:scale(.95); }}
.btn-warning {{ background:linear-gradient(135deg,#ffb800,#d97706); color:#1a1a00; }}
.btn-warning:hover {{ box-shadow:0 0 16px rgba(255,184,0,.4); transform:translateY(-1px); }}
.btn-warning:active {{ transform:scale(.95); }}

.links-dock {{
  display:flex; flex-wrap:wrap; gap:8px;
  padding:var(--sp3);
  background:rgba(17,24,39,.55);
  backdrop-filter:blur(12px);
  border:1px solid var(--border);
  border-radius:var(--r);
  margin:var(--sp4) 0;
}}
.links-dock a {{
  display:inline-flex; align-items:center; gap:6px;
  padding:7px 13px;
  background:rgba(255,255,255,.03);
  border:1px solid var(--border);
  border-radius:8px;
  color:var(--muted);
  text-decoration:none;
  font-size:12px; font-weight:600;
  transition:all .15s var(--ease);
}}
.links-dock a:hover {{
  background:rgba(0,212,255,.08);
  border-color:var(--accent);
  color:var(--text);
  transform:translateY(-1px);
  box-shadow:0 4px 12px rgba(0,212,255,.15);
}}

/* 🎨 FOOTER — fully theme-driven from Python FOOTER_THEME */
.foot {{
  display:flex; justify-content:space-between; align-items:center;
  flex-wrap:wrap; gap:var(--sp3);
  padding:var(--sp4) var(--sp5);
  margin-top:var(--sp4);
  border-radius:var(--r);
  color:var(--muted);
  font-size:12px;
  position:relative;
  overflow:hidden;
  transition:background .3s var(--ease), border-color .3s var(--ease);
  background:var(--foot-bg);
  border:var(--foot-border);
  box-shadow:var(--foot-glow);
  backdrop-filter:var(--foot-blur);
  -webkit-backdrop-filter:var(--foot-blur);
}}
.foot::before {{
  content:''; position:absolute; top:0; left:0; right:0; height:1px;
  background:var(--foot-topline);
  opacity:.85;
}}
.foot b {{ color:var(--text); }}
.refresh-ring {{
  display:inline-block; width:12px; height:12px;
  border:2px solid var(--border-hi);
  border-top-color:var(--accent);
  border-radius:50%;
  animation:spin 15s linear infinite;
  vertical-align:middle;
  margin-right:6px;
}}
@keyframes spin {{ from{{transform:rotate(0)}} to{{transform:rotate(360deg)}} }}

.two-col {{
  display:grid; grid-template-columns:repeat(auto-fit, minmax(320px, 1fr));
  gap:var(--sp3);
}}

@media (max-width: 720px) {{
  body {{ padding:10px; }}
  .cmd-header {{ padding:var(--sp3); }}
  .kpi-grid {{ grid-template-columns:repeat(2, 1fr); gap:8px; }}
  .kpi-val {{ font-size:22px; }}
  .asset-price {{ font-size:17px; }}
  .hdr-mid {{ gap:10px; }}
}}
</style>
</head>
<body>

<header class="cmd-header {hdr_cb_cls}">
  <div class="hdr-row hdr-top">
    <div class="brand">
      <div class="logo-orb">🤖</div>
      <div class="brand-txt">
        <div class="brand-name">AlphaBot<span class="ver">v11.0</span></div>
        <div class="brand-tag">AI Command Deck · SMC + Scale-Out Engine</div>
      </div>
      <span class="owner-chip">👤 {safe_owner}</span>
    </div>
    <div class="hdr-right">
      <span class="live-badge"><span class="live-dot"></span>LIVE</span>
    </div>
  </div>
  <div class="hdr-row hdr-mid">
    <div class="hdr-metric"><span class="ico">⏱️</span><span class="k">Uptime</span><b>{html.escape(uptime_str)}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">🕒</span><span class="k">Session</span><b>{html.escape(session_name)}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">😨</span><span class="k">F&amp;G</span><b>{html.escape(str(fg_val))}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">🛡️</span>{cb_status}</div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric">
      <span class="pill pill-accent">⚡ Active {active_count}</span>
      <span class="pill pill-warn">⏳ Queue {pending_count}</span>
      <span class="pill {cvd_badge_cls}">{html.escape(cvd_badge_txt)}</span>
    </div>
  </div>
</header>

<section class="kpi-grid">
  <div class="kpi accent-success">
    <div class="kpi-head"><div class="kpi-icon">🎯</div><div class="kpi-label">Accepted</div></div>
    <div class="kpi-val up">{accepted_cnt}</div>
    <div class="kpi-sub">Approved setups</div>
  </div>
  <div class="kpi accent-danger">
    <div class="kpi-head"><div class="kpi-icon">🛡️</div><div class="kpi-label">Rejected</div></div>
    <div class="kpi-val down">{rejected_cnt}</div>
    <div class="kpi-sub">Screened out</div>
  </div>
  <div class="kpi accent-success">
    <div class="kpi-head"><div class="kpi-icon">🏆</div><div class="kpi-label">Win Rate</div></div>
    <div class="kpi-val up">{win_pct:.1f}%</div>
    <div class="kpi-sub">{wins} wins</div>
  </div>
  <div class="kpi accent-danger">
    <div class="kpi-head"><div class="kpi-icon">📉</div><div class="kpi-label">Loss Rate</div></div>
    <div class="kpi-val down">{loss_pct:.1f}%</div>
    <div class="kpi-sub">{losses} losses</div>
  </div>
  <div class="kpi accent-accent">
    <div class="kpi-head"><div class="kpi-icon">📊</div><div class="kpi-label">Closed</div></div>
    <div class="kpi-val">{closed_total}</div>
    <div class="kpi-sub">{wins}W · {losses}L</div>
  </div>
  <div class="kpi accent-success kpi-glow-up">
    <div class="kpi-head"><div class="kpi-icon">🟢</div><div class="kpi-label">Gross Profit</div></div>
    <div class="kpi-val up">▲ +${gross_profit:,.2f}</div>
    <div class="kpi-sub">{wins} winning trades</div>
  </div>
  <div class="kpi accent-danger kpi-glow-down">
    <div class="kpi-head"><div class="kpi-icon">🔴</div><div class="kpi-label">Gross Loss</div></div>
    <div class="kpi-val down">▼ -${gross_loss:,.2f}</div>
    <div class="kpi-sub">{losses} losing trades</div>
  </div>
  <div class="kpi accent-extreme {pnl_glow_cls}">
    <div class="kpi-head"><div class="kpi-icon">💰</div><div class="kpi-label">Net PnL</div></div>
    <div class="kpi-val {pnl_cls}">{pnl_arrow} ${total_pnl:+,.2f}</div>
    <div class="kpi-sub">Gross Profit - Gross Loss</div>
  </div>
</section>

<div class="split-wrap">
  <div class="split-labels">
    <span class="up">Profit {win_pct:.1f}% · {wins}W</span>
    <span class="down">Loss {loss_pct:.1f}% · {losses}L</span>
  </div>
  <div class="split-track">
    <div class="split-win" style="width:{win_bar_w:.1f}%"></div>
    <div class="split-loss" style="width:{loss_bar_w:.1f}%"></div>
  </div>
</div>

<h2 class="section-title">🪙 Live Asset Panels</h2>
<div class="cards-grid">{asset_cards_html}</div>

<h2 class="section-title">⚡ Impulse Radar — "Bot chup kyun hai?"</h2>
<div class="sub-note">
  Trigger: 15m range ≥ {p15['range_mult']}× ATR (5m: {p5['range_mult']}×) ·
  body ≥ {p15['body_ratio']} · vol ≥ {p15['vol_mult']}× ya breakout ·
  Thrust: 4-bar net move ≥ {p15['thrust_mult']}× ATR
</div>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>5m Range/ATR · Vol</th><th>15m Range/ATR · Vol</th>
  <th>15m Thrust</th><th>Active Impulse</th><th>Last Decision</th>
</tr></thead>
<tbody>{radar_rows}</tbody>
</table></div></div>

<h2 class="section-title">🧯 Signal Funnel — 24h Gate Analysis</h2>
<div class="two-col">
  <div class="table-wrap"><div class="table-scroll"><table>
    <thead><tr><th>Gate</th><th>Count</th></tr></thead>
    <tbody>{gate_rows}</tbody>
  </table></div></div>
  <div class="table-wrap"><div class="table-scroll"><table>
    <thead><tr><th>Top Reasons</th><th>Count</th></tr></thead>
    <tbody>{reason_rows}</tbody>
  </table></div></div>
</div>

{autopsy_html}

<h2 class="section-title">⏳ 5m Verification Queue · OrderBook Wall Check</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>Direction</th><th>Trigger Price</th><th>Score</th><th>Tier</th><th>Status</th>
</tr></thead>
<tbody>{pending_rows}</tbody>
</table></div></div>

<h2 class="section-title">⚡ Active Trades · 3-Tier Scale-Out</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>ID</th><th>Asset</th><th>Dir</th><th>Entry</th><th>Current</th>
  <th>SL</th><th>TP1 / TP2 / TP3</th><th>Scale-Out</th><th>Unrealized</th><th>Action</th>
</tr></thead>
<tbody>{active_rows}</tbody>
</table></div></div>

<h2 class="section-title">📋 Latest 15m Signal Evaluations</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>Time (UTC)</th><th>Price</th><th>Dir</th><th>Score</th><th>Status</th><th>Institutional Breakdown</th>
</tr></thead>
<tbody>{obs_rows}</tbody>
</table></div></div>

<div class="links-dock">
  <a href="/observations" target="_blank">📄 Observations</a>
  <a href="/rejections" target="_blank">📄 Rejections</a>
  <a href="/api/state" target="_blank">🧩 API State</a>
  <a href="/api/diagnostics" target="_blank">🩺 Diagnostics</a>
  <a href="/backtest?symbol=BTCUSDT&days=180" target="_blank">🧪 Backtest BTC 180d</a>
  <a href="/backtest/result" target="_blank">📈 Result</a>
</div>

<footer class="foot">
  <div>🏛️ <b>AlphaBot v11.0 PRO</b> · SMC + Scale-Out + CB Shield</div>
  <div><span class="refresh-ring"></span>Auto-Refresh · <b>15s</b></div>
  <div>Owner: <b>{safe_owner}</b></div>
</footer>

</body>
</html>"""

                body = page.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self._json({"status": "online", "version": "11.0-PRO"}, 200)

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()

    httpd = ThreadingHTTPServer(("0.0.0.0", port), H)
    httpd.daemon_threads = True
    logger.info(f"🌐 Health & Dashboard server listening on port {port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        logger.info("🛑 Health server stopped by user.")
    finally:
        try:
            httpd.server_close()
        except Exception:
            pass


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "--backtest":
        sym = sys.argv[2].upper() if len(sys.argv) > 2 else "BTCUSDT"
        nd = int(sys.argv[3]) if len(sys.argv) > 3 else 180
        print(json.dumps(ImpulseBacktester().run(sym, nd), indent=2))
    else:
        bot = AIOrchestrator()
        bot.run()
