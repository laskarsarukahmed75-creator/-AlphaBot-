# =====================================================================
# candle_xray_brain.py – Candle X-Ray & Wick Pattern Brain v3.0
# =====================================================================
# Public names, signatures and old return keys are unchanged from v2.2.
# Added: data validation (fail-closed), per-candle CVD from 1m flow bars,
# adaptive per-coin thresholds, estimated POC/VAH/VAL, swing divergence,
# regime detection, restart-safe pattern events and get_pattern_stats().
# NOTE: "conviction" / "signal_quality" are rule scores, NOT win probability.
# =====================================================================

import time
import math
import json
import queue
import sqlite3
import hashlib
import logging
import threading
from datetime import datetime, timezone, timedelta

try:
    import pytz
    _IST = pytz.timezone("Asia/Kolkata")
except ImportError:  # pragma: no cover
    _IST = timezone(timedelta(hours=5, minutes=30))

logger = logging.getLogger("CandleXRayBrain")

STALE_GRACE_SEC = 120      # candle close ke baad itni der tak agla candle na aaye to stale
CVD_MAX_AGE_SEC = 120
HORIZONS = (("outcome_1h", 3600), ("outcome_4h", 14400), ("outcome_12h", 43200))


def _num(x):
    try:
        f = float(x)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _quantile(values, q):
    v = sorted(values)
    if not v:
        return 0.0
    pos = (len(v) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (pos - lo)


def _clamp(x, lo, hi):
    return max(lo, min(hi, x))


def validate_candles(candles, tf, now=None):
    """(clean_candles, issues, fatal). Forming candle aur duplicate hata diye jaate hain."""
    now = time.time() if now is None else now
    issues, by_ts, bad_recent, misaligned = [], {}, False, False
    total = len(candles or [])
    for i, x in enumerate(candles or []):
        try:
            ts = int(x["timestamp"])
            o, h, l, c, v = (_num(x[k]) for k in ("open", "high", "low", "close", "volume"))
        except (KeyError, TypeError, ValueError):
            ts, o, h, l, c, v = None, None, None, None, None, None
        ok = (ts is not None and None not in (o, h, l, c, v) and min(o, h, l, c) > 0 and v >= 0
              and h >= max(o, c, l) and l <= min(o, c, h))
        if not ok:
            issues.append("INVALID_OHLCV")
            bad_recent = bad_recent or i >= total - 22
            continue
        if ts % tf != 0:
            misaligned = True
        if ts + tf > now + 5:
            continue                        # abhi ban raha candle
        if ts in by_ts:
            issues.append("DUPLICATE_CANDLE")
        by_ts[ts] = x                       # latest copy rakho
    clean = [by_ts[k] for k in sorted(by_ts)]
    fatal = bad_recent
    if misaligned:
        issues.append("TIMEFRAME_MISMATCH")
        fatal = True
    if not clean:
        issues.append("NO_CANDLES")
        return clean, sorted(set(issues)), True
    if now - (int(clean[-1]["timestamp"]) + tf) > tf + STALE_GRACE_SEC:
        issues.append("STALE_CANDLES")
        fatal = True
    tail = clean[-22:]
    missing = sum(max(0, (int(b["timestamp"]) - int(a["timestamp"])) // tf - 1) for a, b in zip(tail, tail[1:]))
    if missing:
        issues.append("CANDLE_GAP")
        # Gap ke baad ki latest contiguous candles hi rakho (purani history gap ke paar bekaar hai).
        # Pehle yahan missing > 3 par fatal ho jata tha aur ~22 candles (1h me ~22 ghante) tak
        # DATA_INVALID atka rehta tha. Ab short history ko caller ka WARMING_UP/INCOMPLETE_HISTORY
        # guard sambhalta hai, aur gap heal_gaps() se REST se bhar diya jata hai.
        cut = 0
        for i in range(len(clean) - 1, 0, -1):
            if int(clean[i]["timestamp"]) - int(clean[i - 1]["timestamp"]) != tf:
                cut = i
                break
        clean = clean[cut:]
    return clean, sorted(set(issues)), fatal


class PatternAttributionStore:
    """
    Stores fired pattern events in SQLite (and optional MongoDB) with deduplication
    and backfills 1h / 4h / 12h outcomes, MFE, and MAE objectively.
    """
    def __init__(self, db_path: str = "trades_v7.db", mongo_db=None):
        self.db_path = db_path
        self.mongo = mongo_db
        self.local = threading.local()
        self._lock = threading.Lock()
        self._init_tables()

    def _get_conn(self):
        if not hasattr(self.local, "conn"):
            self.local.conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=10)
            self.local.conn.row_factory = sqlite3.Row
        return self.local.conn

    def _init_tables(self):
        try:
            conn = self._get_conn()
            cur = conn.cursor()
            cur.execute("""
                CREATE TABLE IF NOT EXISTS pattern_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asset TEXT,
                    pattern TEXT,
                    direction TEXT,
                    xray_intent TEXT,
                    conviction INTEGER,
                    price REAL,
                    timestamp INTEGER,
                    fingerprint TEXT,
                    outcome_1h REAL,
                    outcome_4h REAL,
                    outcome_12h REAL,
                    mfe REAL,
                    mae REAL,
                    backfilled INTEGER DEFAULT 0
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS idx_pattern_ts ON pattern_events(asset, timestamp)")
            have = {r[1] for r in cur.execute("PRAGMA table_info(pattern_events)").fetchall()}
            for col, typ in (("event_id", "TEXT"), ("regime", "TEXT"), ("calc_ver", "INTEGER DEFAULT 1"),
                             ("mongo_synced", "INTEGER DEFAULT 0")):
                if col not in have:
                    cur.execute(f"ALTER TABLE pattern_events ADD COLUMN {col} {typ}")
            cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_pattern_event_id ON pattern_events(event_id)")
            conn.commit()
            cur.close()
        except Exception as e:
            logger.error(f"PatternAttributionStore init error: {e}")

    def _mongo_db(self):
        return getattr(self.mongo, "db", None) if self.mongo is not None else None

    def log_event(self, asset: str, pattern: str, direction: str, xray_intent: str,
                  conviction: int, price: float, fingerprint: str = "",
                  candle_ts: int = None, regime: str = "UNKNOWN"):
        """Ek asset + pattern + 15m candle = ek hi event (restart ke baad bhi)."""
        now = int(time.time())
        bucket = int(candle_ts) if candle_ts else now // 900 * 900
        event_id = hashlib.sha1(f"{asset}|{pattern}|{bucket}".encode("utf-8")).hexdigest()[:24]
        try:
            conn = self._get_conn()
            with self._lock:
                cur = conn.execute("""
                    INSERT OR IGNORE INTO pattern_events
                    (asset, pattern, direction, xray_intent, conviction, price, timestamp, fingerprint,
                     backfilled, event_id, regime, calc_ver, mongo_synced)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 3, 0)
                """, (asset, pattern, direction, xray_intent, int(conviction), float(price), now,
                      fingerprint, event_id, regime))
                conn.commit()
            return cur.rowcount == 1
        except Exception as e:
            logger.error(f"log_event SQLite error: {e}")
            return False

    def sync_mongo(self, limit: int = 100) -> int:
        """SQLite -> Mongo. Fail hone par row pending rehti hai aur agli baar dobara jaati hai."""
        db = self._mongo_db()
        if db is None:
            return 0
        done = 0
        try:
            conn = self._get_conn()
            rows = conn.execute("SELECT * FROM pattern_events WHERE mongo_synced=0 AND event_id IS NOT NULL "
                                "ORDER BY timestamp LIMIT ?", (limit,)).fetchall()
            for r in rows:
                doc = {k: r[k] for k in r.keys() if k not in ("id", "mongo_synced")}
                db.pattern_events.update_one({"event_id": doc["event_id"]}, {"$set": doc}, upsert=True)
                db.pattern_state.update_one({"asset": doc["asset"]}, {"$set": {
                    "asset": doc["asset"], "last_pattern": doc["pattern"], "last_direction": doc["direction"],
                    "last_ts": doc["timestamp"], "last_conviction": doc["conviction"],
                    "last_price": doc["price"], "fingerprint": doc["fingerprint"]}}, upsert=True)
                conn.execute("UPDATE pattern_events SET mongo_synced=1 WHERE id=?", (r["id"],))
                conn.commit()
                done += 1
        except Exception as e:
            logger.warning(f"pattern Mongo sync pending (retry later): {e}")
        return done

    def recover_from_mongo(self, limit: int = 2000) -> int:
        """Redeploy par SQLite khali ho to Mongo se events wapas lao."""
        db = self._mongo_db()
        if db is None:
            return 0
        added = 0
        cols = ("asset", "pattern", "direction", "xray_intent", "conviction", "price", "timestamp", "fingerprint",
                "outcome_1h", "outcome_4h", "outcome_12h", "mfe", "mae", "backfilled", "event_id", "regime", "calc_ver")
        try:
            conn = self._get_conn()
            if conn.execute("SELECT COUNT(*) FROM pattern_events").fetchone()[0]:
                return 0
            for i, d in enumerate(db.pattern_events.find({})):
                if i >= limit:
                    break
                cur = conn.execute(f"INSERT OR IGNORE INTO pattern_events ({','.join(cols)}, mongo_synced) "
                                   f"VALUES ({','.join('?' * len(cols))}, 1)", [d.get(c) for c in cols])
                added += cur.rowcount
            conn.commit()
        except Exception as e:
            logger.warning(f"pattern recovery skipped: {e}")
        return added

    def load_persisted_state(self) -> dict:
        state = {}
        if self.mongo is not None and getattr(self.mongo, "db", None) is not None:
            try:
                for doc in self.mongo.db.pattern_state.find({}):
                    a = doc.get("asset")
                    if a:
                        state[a] = doc
                return state
            except Exception:
                pass
        try:
            conn = self._get_conn()
            cur = conn.cursor()
            cur.execute("""
                SELECT asset, pattern, direction, timestamp, conviction, price, fingerprint
                FROM pattern_events
                WHERE id IN (SELECT MAX(id) FROM pattern_events GROUP BY asset)
            """)
            for r in cur.fetchall():
                state[r["asset"]] = {
                    "last_pattern": r["pattern"],
                    "last_direction": r["direction"],
                    "last_ts": r["timestamp"],
                    "last_conviction": r["conviction"],
                    "last_price": r["price"],
                    "fingerprint": r["fingerprint"]
                }
            cur.close()
        except Exception:
            pass
        return state

    def backfill_outcomes(self, topology):
        """
        15m candles se: outcome_H = event ke H ghante baad wale candle ka close.
        MFE/MAE = event ke BAAD shuru hue candles (12h tak). backfilled: 0 pending, 1 done, 2 data gone.
        """
        now = time.time()
        try:
            conn = self._get_conn()
            rows = conn.execute("""
                SELECT id, asset, direction, price, timestamp, outcome_1h, outcome_4h, outcome_12h
                FROM pattern_events WHERE backfilled = 0 AND timestamp <= ?
                ORDER BY timestamp LIMIT 200
            """, (int(now) - 3600,)).fetchall()
            cache = {}
            for r in rows:
                asset, ts, entry = r["asset"], int(r["timestamp"]), float(r["price"] or 0)
                if asset not in cache:
                    with topology.lock:
                        raw = list(topology.get_completed(asset, 900))
                    cache[asset] = validate_candles(raw, 900, now)[0]
                candles = cache[asset]
                if entry <= 0 or (candles and int(candles[0]["timestamp"]) > ts + 900):
                    conn.execute("UPDATE pattern_events SET backfilled=2, mongo_synced=0 WHERE id=?", (r["id"],))
                    continue
                sign = -1.0 if r["direction"] == "SELL" else 1.0
                vals = {}
                for col, secs in HORIZONS:
                    target = ts + secs
                    if r[col] is not None or now < target:
                        continue
                    hit = [c for c in candles if target - 900 < int(c["timestamp"]) + 900 <= target]
                    if hit:
                        vals[col] = round(sign * (float(hit[-1]["close"]) - entry) / entry * 100.0, 3)
                have12 = vals.get("outcome_12h", r["outcome_12h"]) is not None
                window = [c for c in candles if ts <= int(c["timestamp"]) and int(c["timestamp"]) + 900 <= ts + 43200]
                if window:
                    hi = max(float(c["high"]) for c in window)
                    lo = min(float(c["low"]) for c in window)
                    fav = (hi - entry) if sign > 0 else (entry - lo)
                    adv = (entry - lo) if sign > 0 else (hi - entry)
                    vals["mfe"] = round(max(0.0, fav) / entry * 100.0, 3)
                    vals["mae"] = round(max(0.0, adv) / entry * 100.0, 3)
                if have12:
                    vals["backfilled"] = 1
                elif now > ts + 43200 + 86400:
                    vals["backfilled"] = 2          # candles kabhi nahi milenge; queue block na ho
                if vals:
                    sets = ", ".join(f"{k}=?" for k in vals)
                    conn.execute(f"UPDATE pattern_events SET {sets}, mongo_synced=0 WHERE id=?",
                                 (*vals.values(), r["id"]))
            conn.commit()
        except Exception as e:
            logger.error(f"backfill_outcomes error: {e}")

    def get_pattern_stats(self, pattern: str = None, asset: str = None, regime: str = None,
                          horizon: str = "4h", min_samples: int = 1) -> list:
        """
        (pattern, asset, regime) ke hisab se gross result (fees/slippage se pehle, TP/SL ke bina).
        Sirf v3 calculation wale events gine jaate hain.
        """
        col = {"1h": "outcome_1h", "4h": "outcome_4h", "12h": "outcome_12h"}.get(horizon)
        if col is None:
            raise ValueError("horizon must be '1h', '4h' or '12h'")
        where, args = [f"{col} IS NOT NULL", "calc_ver = 3"], []
        for name, value in (("pattern", pattern), ("asset", asset), ("regime", regime)):
            if value:
                where.append(f"{name} = ?")
                args.append(value)
        try:
            rows = self._get_conn().execute(f"""
                SELECT pattern, asset, COALESCE(regime,'UNKNOWN') AS regime, COUNT(*) AS n,
                       SUM({col} > 0) AS wins, AVG({col}) AS avg_ret,
                       SUM(CASE WHEN {col} > 0 THEN {col} ELSE 0 END) AS gp,
                       SUM(CASE WHEN {col} < 0 THEN -{col} ELSE 0 END) AS gl,
                       AVG(mfe) AS mfe, AVG(mae) AS mae
                FROM pattern_events WHERE {' AND '.join(where)}
                GROUP BY pattern, asset, COALESCE(regime,'UNKNOWN') HAVING COUNT(*) >= ?
                ORDER BY n DESC""", (*args, int(min_samples))).fetchall()
        except Exception as e:
            logger.error(f"get_pattern_stats error: {e}")
            return []
        return [{
            "pattern": r["pattern"], "asset": r["asset"], "regime": r["regime"], "samples": r["n"],
            "win_rate": round(100.0 * r["wins"] / r["n"], 1),
            "profit_factor": round(r["gp"] / r["gl"], 2) if r["gl"] > 0 else None,
            "avg_return_pct": round(r["avg_ret"], 3),
            "avg_mfe_pct": round(r["mfe"] or 0.0, 3), "avg_mae_pct": round(r["mae"] or 0.0, 3),
            "low_sample": r["n"] < 30,
        } for r in rows]


class AdvancedCandleXRay:
    """
    Deep Candle X-Ray:
      - Candle-close aligned CVD snapshot delta (seeded at startup)
      - Volume Profile HVN / LVN confluence (with safe low-price bucket step)
      - Price vs CVD & RSI divergence detection
      - Nearest S/R proximity with combined ATR and percentage check
      - 60s TTL result cache keyed on (asset, tf, last_candle_ts)
    """
    def __init__(self, topology, futures_stream=None, multi_oi=None):
        self.topology = topology
        self.futures = futures_stream
        self.multi_oi = multi_oi
        self._candle_cvd_snap = {}
        self._cache = {}
        self._cache_ttl = 60
        self._oi_cache = {}
        self._lock = threading.Lock()
        self.seed_cvd_baselines()

    def _read_raw_cvd(self, asset: str) -> float:
        if not self.futures:
            return 0.0
        for key in (asset.upper(), asset.lower()):
            try:
                val = self.futures.get_cvd(key)
                if val is not None and val != 0:
                    return float(val)
            except Exception:
                pass
        return 0.0

    def seed_cvd_baselines(self):
        if not self.futures:
            return
        assets = list(getattr(self.topology, "candles", {}).get(900, {}).keys())
        for asset in assets:
            val = self._read_raw_cvd(asset)
            for tf in (300, 900, 3600, 14400):
                self._candle_cvd_snap[(asset, tf)] = {"ts": 0, "cvd": val}

    def _flow_delta(self, asset: str, start: int, end: int):
        """[start, end) ka taker buy-sell, futures ke 1m flow bars se. Coverage kam ho to None."""
        bars = getattr(self.futures, "flow_bars", None)
        if bars is None:
            return None
        key = asset.lower()
        lock = getattr(self.futures, "lock", None)
        try:
            if lock:
                with lock:
                    sel = [(b["buy"], b["sell"]) for b in bars.get(key, ()) if start <= b["t"] < end]
            else:
                sel = [(b["buy"], b["sell"]) for b in bars.get(key, ()) if start <= b["t"] < end]
        except Exception:
            return None
        if len(sel) < max(1, int((end - start) // 60 * 0.8)):
            return None
        return float(sum(b - s for b, s in sel))

    def _cvd_stale(self, asset: str) -> bool:
        age = getattr(self.futures, "cvd_feed_age", None)
        try:
            return age is not None and float(age(asset.lower())) > CVD_MAX_AGE_SEC
        except Exception:
            return True

    def _get_candle_cvd_delta(self, asset: str, tf: int, candle_ts: int) -> float:
        if getattr(self.futures, "flow_bars", None) is not None:
            return self._flow_delta(asset, candle_ts, candle_ts + tf) or 0.0
        curr_cvd = self._read_raw_cvd(asset)         # purane feed objects ke liye
        key = (asset, tf)
        with self._lock:
            snap = self._candle_cvd_snap.get(key)
            if snap is None:
                self._candle_cvd_snap[key] = {"ts": candle_ts, "cvd": curr_cvd}
                return 0.0
            if snap["ts"] != candle_ts:
                delta = curr_cvd - snap["cvd"]
                self._candle_cvd_snap[key] = {"ts": candle_ts, "cvd": curr_cvd}
                return delta
            return curr_cvd - snap["cvd"]

    def _get_oi_info(self, asset: str) -> tuple:
        oi_trend = 0.0
        if self.futures:
            for key in (asset.upper(), asset.lower()):
                try:
                    val = self.futures.get_oi_trend(key)
                    if val is not None and val != 0:
                        oi_trend = float(val)
                        break
                except Exception:
                    pass
        valid_ex = 0
        if self.multi_oi:
            with self._lock:
                hit = self._oi_cache.get(asset)
            if hit and time.time() - hit[0] < 60:
                valid_ex = hit[1]
            else:
                try:
                    comp = self.multi_oi.fetch_composite_oi(asset)
                    valid_ex = sum(1 for v in comp.values() if v is not None)
                except Exception:
                    pass
                with self._lock:
                    self._oi_cache[asset] = (time.time(), valid_ex)
        return oi_trend, valid_ex

    def _thresholds(self, candles: list) -> dict:
        """Har coin ke apne pichhle 100 candles se wick / volume / volatility thresholds."""
        hist = candles[-101:-1]
        base = {"wick": 0.42, "vol": 1.25, "vol_break": 1.40, "atr_pct_med": 0.0, "volatility": "NORMAL"}
        if len(hist) < 40:
            return base
        wicks, ranges, vols = [], [], [float(x["volume"]) for x in hist]
        for x in hist:
            o, h, l, c = (float(x[k]) for k in ("open", "high", "low", "close"))
            if h > l:
                wicks.append((min(o, c) - l) / (h - l))
                wicks.append((h - max(o, c)) / (h - l))
            ranges.append((h - l) / c * 100.0)
        med_vol = _quantile(vols, 0.5)
        if wicks:
            base["wick"] = round(_clamp(_quantile(wicks, 0.85), 0.38, 0.52), 3)
        if med_vol > 0:
            mean = sum(vols) / len(vols)
            base["vol"] = round(_clamp(_quantile(vols, 0.75) / mean, 1.15, 1.6), 3)
            base["vol_break"] = round(_clamp(_quantile(vols, 0.82) / mean, 1.3, 1.9), 3)
        med = _quantile(ranges, 0.5)
        recent = sum(ranges[-8:]) / 8.0
        base["atr_pct_med"] = round(med, 3)
        if med > 0:
            base["volatility"] = "HIGH" if recent > 1.5 * med else "LOW" if recent < 0.65 * med else "NORMAL"
        return base

    def _volume_profile(self, candles: list, lookback: int = 96, bins: int = 48) -> dict:
        """OHLCV se ESTIMATED profile: har candle ka volume uski range mein barabar baanta gaya."""
        subset = candles[-lookback:]
        if len(subset) < 10:
            return {}
        lo = min(float(x["low"]) for x in subset)
        hi = max(float(x["high"]) for x in subset)
        if hi <= lo:
            return {}
        step = (hi - lo) / bins
        hist = [0.0] * bins
        for x in subset:
            a = int(_clamp((float(x["low"]) - lo) / step, 0, bins - 1))
            b = int(_clamp((float(x["high"]) - lo) / step, 0, bins - 1))
            share = float(x["volume"]) / (b - a + 1)
            for i in range(a, b + 1):
                hist[i] += share
        total = sum(hist)
        if total <= 0:
            return {}
        poc = max(range(bins), key=hist.__getitem__)
        left = right = poc
        area = hist[poc]
        while area < 0.70 * total:
            below = hist[left - 1] if left > 0 else -1.0
            above = hist[right + 1] if right < bins - 1 else -1.0
            if above >= below:
                right += 1
                area += above
            else:
                left -= 1
                area += below
        return {"poc": lo + (poc + 0.5) * step, "vah": lo + (right + 1) * step, "val": lo + left * step,
                "lo": lo, "step": step, "hist": hist}

    def _volume_profile_strength(self, candles: list, price: float, lookback: int = 96, profile: dict = None) -> float:
        prof = profile if profile is not None else self._volume_profile(candles, lookback)
        if not prof or price <= 0:
            return 1.0
        hist = prof["hist"]
        i = int((price - prof["lo"]) / prof["step"])
        if i == len(hist):
            i -= 1
        if not 0 <= i < len(hist):
            return 0.0
        near = hist[max(0, i - 1):i + 2]
        return (sum(near) / len(near)) / (sum(hist) / len(hist) + 1e-9)

    def _nearest_sr(self, supports: list, resistances: list, price: float) -> tuple:
        valid_s = [float(s) for s in supports if 0 < float(s) <= price * 1.005]
        valid_r = [float(r) for r in resistances if float(r) >= price * 0.995]
        nearest_s = max(valid_s) if valid_s else None
        nearest_r = min(valid_r) if valid_r else None
        return nearest_s, nearest_r

    def _detect_divergence(self, candles: list, cvd_delta: float, asset: str = None, tf: int = 900) -> str:
        """
        Swing-to-swing divergence: pichhla confirmed pivot vs haal ka extreme (last 4 candles).
        Price HH + RSI LH + CVD niche = BEARISH; price LL + RSI HL + CVD upar = BULLISH.
        """
        if len(candles) < 30:
            return "NONE"
        sub = candles[-60:]
        closes = [float(x["close"]) for x in sub]

        def rsi_at(i):
            return self.topology._calc_rsi(closes[:i + 1])

        found = []
        for key, sign, label in (("high", 1.0, "BEARISH_DIV"), ("low", -1.0, "BULLISH_DIV")):
            vals = [sign * float(x[key]) for x in sub]
            n = len(vals)
            now_i = max(range(n - 4, n), key=vals.__getitem__)
            pivots = [i for i in range(16, n - 6)
                      if vals[i] >= max(vals[i - 2:i]) and vals[i] >= max(vals[i + 1:i + 3])]
            if not pivots:
                continue
            prev_i = pivots[-1]
            if vals[now_i] <= vals[prev_i]:
                continue
            if sign * (rsi_at(prev_i) - rsi_at(now_i)) < 2.0:
                continue
            flow = None
            if asset is not None:
                flow = self._flow_delta(asset, int(sub[prev_i]["timestamp"]) + tf, int(sub[now_i]["timestamp"]) + tf)
            if flow is None:
                flow = cvd_delta
            if sign * flow < 0:
                found.append((now_i, label))
        return max(found)[1] if found else "NONE"

    def examine(self, asset: str, tf: int = 900, ema20: float = None, ema50: float = None) -> dict:
        default = {
            "poc": None, "vah": None, "val": None, "thresholds": {}, "signal_quality": "NONE",
            "data_health": {"status": "INVALID", "issues": []}, "risk_flags": [],
            "intent": "NEUTRAL_CHOP",
            "side": "NONE",
            "conviction": 0,
            "is_trap": False,
            "lower_wick_pct": 0.0,
            "upper_wick_pct": 0.0,
            "body_pct": 0.0,
            "vol_ratio": 1.0,
            "vp_strength": 1.0,
            "divergence": "NONE",
            "cvd_delta": 0.0,
            "adx": 20.0,
            "nearest_support": None,
            "nearest_resistance": None,
            "reason": "Insufficient candles"
        }
        try:
            with self.topology.lock:
                raw = list(self.topology.get_completed(asset, tf))
                candles, issues, fatal = validate_candles(raw, tf)
                default["data_health"] = {"status": "INVALID", "issues": issues}
                default["risk_flags"] = list(issues)
                if fatal:
                    return {**default, "reason": "Data invalid: " + ",".join(issues)}
                if len(candles) < 6:
                    default["risk_flags"].append("INCOMPLETE_HISTORY")
                    return default
                c0 = candles[-1]
                c1 = candles[-2]
                sr = self.topology.support_resistance.get(asset, {})
                supports = list(sr.get("support", []))
                resistances = list(sr.get("resistance", []))
                atr = self.topology.get_atr(asset, period=14, tf=tf) or (float(c0["close"]) * 0.008)
                adx_val = float(self.topology.get_adx(asset, tf, period=14) or 20.0)

            candle_ts = int(c0.get("timestamp", 0))
            cache_key = (asset, tf, candle_ts, round(_num(ema20) or 0.0, 4), round(_num(ema50) or 0.0, 4))
            now = time.time()
            with self._lock:
                cached = self._cache.get(cache_key)
                if cached and (now - cached["ts"]) < self._cache_ttl:
                    return dict(cached["data"])

            o, h, l, c, v = float(c0["open"]), float(c0["high"]), float(c0["low"]), float(c0["close"]), float(c0["volume"])
            rng = h - l
            if rng <= 0 or c <= 0:
                return default

            body = abs(c - o)
            upper_wick = h - max(o, c)
            lower_wick = min(o, c) - l

            body_pct = body / rng
            upper_wick_pct = upper_wick / rng
            lower_wick_pct = lower_wick / rng
            close_pos = (c - l) / rng

            prior_vols = [float(x["volume"]) for x in candles[-21:-1]]     # current candle baseline se bahar
            vol_ma = (sum(prior_vols) / len(prior_vols)) if prior_vols else 0.0
            vol_ratio = (v / vol_ma) if vol_ma > 0 else 1.0

            th = self._thresholds(candles)
            flags = list(issues)
            if len(candles) < 50:
                flags.append("INCOMPLETE_HISTORY")
            cvd_delta = self._get_candle_cvd_delta(asset, tf, candle_ts)
            has_flow = getattr(self.futures, "flow_bars", None) is not None
            cvd_ok = bool(self.futures) and not self._cvd_stale(asset) and (
                not has_flow or self._flow_delta(asset, candle_ts, candle_ts + tf) is not None)
            if not cvd_ok:
                cvd_delta = 0.0
                flags.append("CVD_UNAVAILABLE")
            oi_trend, valid_ex = self._get_oi_info(asset)
            if oi_trend == 0:
                flags.append("OI_UNAVAILABLE")
            if th["volatility"] == "HIGH":
                flags.append("HIGH_VOLATILITY")
            profile = self._volume_profile(candles, lookback=96)
            vp_strength = self._volume_profile_strength(candles, c, profile=profile)
            div = self._detect_divergence(candles, cvd_delta, asset if cvd_ok else None, tf) if cvd_ok else "NONE"
            nearest_s, nearest_r = self._nearest_sr(supports, resistances, c)

            max_sr_dist = min(1.2 * atr, c * 0.015)
            max_sr_dist = max(max_sr_dist, c * 0.002)
            near_support = (nearest_s is not None) and (abs(c - nearest_s) <= max_sr_dist)
            near_resistance = (nearest_r is not None) and (abs(c - nearest_r) <= max_sr_dist)

            intent = "NEUTRAL_CHOP"
            side = "NONE"
            conviction = 0
            is_trap = False
            reasons = []

            wick_th, vol_th = th["wick"], th["vol"]
            # Dono taraf ek hi niyam: rejection wick + (ulta CVD ya volume), ya absorption, ya divergence
            bull_trap = c > o and (div == "BEARISH_DIV" or (cvd_delta < 0 and vol_ratio >= vol_th) or
                                   (upper_wick_pct >= wick_th and (cvd_delta < 0 or vol_ratio >= vol_th or not cvd_ok)))
            bear_trap = c < o and (div == "BULLISH_DIV" or (cvd_delta > 0 and vol_ratio >= vol_th) or
                                   (lower_wick_pct >= wick_th and (cvd_delta > 0 or vol_ratio >= vol_th or not cvd_ok)))

            if bull_trap:
                intent = "BUYER_TRAP"
                side = "SELL"
                is_trap = True
                conviction = 40
                reasons.append("BullTrapOrBearDiv")

            elif bear_trap:
                intent = "SELLER_TRAP_ABSORPTION"
                side = "BUY"
                is_trap = True
                conviction = 40
                reasons.append("LowerWickAbsorptionOrBullDiv")

            elif c > o and body_pct >= 0.48 and close_pos >= 0.68 and upper_wick_pct <= 0.24:
                if near_resistance and c < float(c1["high"]) and vp_strength < 1.2:
                    intent = "WEAK_BUY_AT_RES"
                    side = "BUY"
                    conviction = 32
                    reasons.append("WeakAtNearestRes")
                else:
                    intent = "REAL_BUYER"
                    side = "BUY"
                    conviction = 50
                    reasons.append("CleanBullClose")
                    if vol_ratio >= max(1.15, vol_th - 0.05):
                        conviction += 12
                        reasons.append("VolExpansion")
                    if cvd_delta > 0:
                        conviction += 12
                        reasons.append("CVDAligned")
                    if vp_strength >= 1.3:
                        conviction += 10
                        reasons.append("HVNConfluence")
                    if oi_trend > 0:
                        conviction += 8
                        reasons.append("OIConfirm")
                    if ema20 and c > ema20 and float(c1["close"]) <= ema20:
                        conviction += 8
                        reasons.append("EMA20Reclaim")

            elif c < o and body_pct >= 0.48 and close_pos <= 0.32 and lower_wick_pct <= 0.24:
                if near_support and c > float(c1["low"]) and vp_strength < 1.2:
                    intent = "WEAK_SELL_AT_SUP"
                    side = "SELL"
                    conviction = 32
                    reasons.append("WeakAtNearestSup")
                else:
                    intent = "REAL_SELLER"
                    side = "SELL"
                    conviction = 50
                    reasons.append("CleanBearClose")
                    if vol_ratio >= max(1.15, vol_th - 0.05):
                        conviction += 12
                        reasons.append("VolExpansion")
                    if cvd_delta < 0:
                        conviction += 12
                        reasons.append("CVDAligned")
                    if vp_strength >= 1.3:
                        conviction += 10
                        reasons.append("HVNConfluence")
                    if oi_trend > 0:
                        conviction += 8
                        reasons.append("OIConfirm")
                    if ema20 and c < ema20 and float(c1["close"]) >= ema20:
                        conviction += 8
                        reasons.append("EMA20Breakdown")

            elif lower_wick_pct >= wick_th + 0.03:
                intent = "LOWER_WICK_PROBE"
                side = "BUY"
                conviction = 30 + (10 if vp_strength >= 1.3 else 0)
                reasons.append("LowerWickProbe")
            elif upper_wick_pct >= wick_th + 0.03:
                intent = "UPPER_WICK_PROBE"
                side = "SELL"
                conviction = 30 + (10 if vp_strength >= 1.3 else 0)
                reasons.append("UpperWickProbe")

            quality = "NONE" if side == "NONE" else "HIGH" if conviction >= 72 else "MEDIUM" if conviction >= 50 else "LOW"
            if quality == "HIGH" and not cvd_ok:
                quality = "MEDIUM"
            res = {
                "poc": profile.get("poc"), "vah": profile.get("vah"), "val": profile.get("val"),
                "thresholds": th, "signal_quality": quality,
                "data_health": {"status": "DEGRADED" if flags else "OK", "issues": sorted(set(issues)),
                                "cvd_ok": cvd_ok, "oi_exchanges": valid_ex},
                "risk_flags": sorted(set(flags)),
                "intent": intent,
                "side": side,
                "conviction": max(0, min(100, conviction)),
                "is_trap": is_trap,
                "lower_wick_pct": round(lower_wick_pct, 2),
                "upper_wick_pct": round(upper_wick_pct, 2),
                "body_pct": round(body_pct, 2),
                "vol_ratio": round(vol_ratio, 2),
                "vp_strength": round(vp_strength, 2),
                "divergence": div,
                "cvd_delta": round(cvd_delta, 2),
                "adx": round(adx_val, 1),
                "nearest_support": nearest_s,
                "nearest_resistance": nearest_r,
                "reason": " | ".join(reasons) if reasons else "MixedFlow"
            }

            with self._lock:
                if len(self._cache) >= 300:
                    for k in sorted(self._cache, key=lambda k: self._cache[k]["ts"])[:100]:
                        del self._cache[k]
                self._cache[cache_key] = {"ts": now, "data": res}
            return dict(res)
        except Exception as e:
            logger.error(f"AdvancedCandleXRay.examine error for {asset}: {e}")
            return default


class WickPatternBrain:
    """
    v3.0 Pattern Brain: Patterns 1-6 + validation, regime, persistence, stats.
    """
    IST = _IST

    def __init__(self, topology, xray: AdvancedCandleXRay, telegram=None, db_path: str = "trades_v7.db", mongo_db=None):
        self.topology = topology
        self.xray = xray
        self.telegram = telegram
        self.store = PatternAttributionStore(db_path=db_path, mongo_db=mongo_db)
        self.store.recover_from_mongo()
        self.state = self.store.load_persisted_state()
        self.last_pattern_alert = {}
        self.last_asset_alert = {}
        self.last_fingerprint = {}
        self.pattern3_ready = {}
        self.pattern3_ready_ts = {}
        self._last_backfill_ts = 0
        self._backfill_running = False
        self._last_error_alert_ts = 0
        self._lock = threading.Lock()
        self._outbox = queue.Queue(maxsize=100)
        self._sender = None
        self.metrics = {"evaluations": 0, "errors": 0, "data_blocks": 0,
                        "alerts_sent": 0, "alerts_failed": 0, "last_ms": 0.0, "max_ms": 0.0}
        for a, doc in self.state.items():          # restart ke turant baad duplicate alert na jaye
            ts = _num(doc.get("last_ts"))
            if ts:
                self.last_asset_alert[a] = ts

    # ---------------- monitoring ----------------
    def _count(self, key, n=1):
        with self._lock:
            self.metrics[key] += n

    def get_metrics(self) -> dict:
        with self._lock:
            return {**self.metrics, "alert_queue": self._outbox.qsize()}

    def get_pattern_stats(self, pattern: str = None, asset: str = None, regime: str = None,
                          horizon: str = "4h", min_samples: int = 1) -> list:
        return self.store.get_pattern_stats(pattern, asset, regime, horizon, min_samples)

    # ---------------- telegram: queue + retry + backoff ----------------
    def _enqueue(self, msg: str):
        try:
            self._outbox.put_nowait(msg)
        except queue.Full:
            self._count("alerts_failed")
            logger.warning("pattern alert queue full; alert dropped")
            return
        with self._lock:
            if self._sender is None or not self._sender.is_alive():
                self._sender = threading.Thread(target=self._send_loop, daemon=True)
                self._sender.start()

    def _send_loop(self):
        while True:
            msg = self._outbox.get()
            try:
                self._deliver(msg)
            finally:
                self._outbox.task_done()

    def _deliver(self, msg: str, attempts: int = 4, sleep=time.sleep) -> bool:
        delay = 2.0
        for i in range(attempts):
            wait = delay
            try:
                token = getattr(self.telegram, "token", None)
                chat = getattr(self.telegram, "chat_id", None)
                if isinstance(token, str) and token and chat:
                    import requests       # pipeline HTTP status nahi dekhta, isliye seedha bhejte hain
                    r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                                      data={"chat_id": chat, "text": msg, "parse_mode": "HTML"}, timeout=10)
                    if r.status_code == 429:
                        wait = float(r.json().get("parameters", {}).get("retry_after", delay))
                        raise RuntimeError("429 rate limit")
                    if 400 <= r.status_code < 500:
                        logger.error(f"pattern alert rejected: HTTP {r.status_code}")
                        break
                    if r.status_code != 200:
                        raise RuntimeError(f"HTTP {r.status_code}")
                else:
                    self.telegram.send_message(msg)
                self._count("alerts_sent")
                return True
            except Exception as e:
                if type(e).__name__ == "ReadTimeout":
                    break                      # shayad pahunch gaya; duplicate mat bhejo
                logger.warning(f"pattern alert attempt {i + 1}/{attempts} failed: {type(e).__name__}")
                if i < attempts - 1:
                    sleep(min(wait, 60.0))
                    delay *= 2
        self._count("alerts_failed")
        return False

    def _set_pattern3_ready(self, asset: str, ready: bool):
        with self._lock:
            self.pattern3_ready[asset] = bool(ready)
            if ready:
                self.pattern3_ready_ts[asset] = time.time()

    def _get_session_and_adaptive_params(self, atr_pct: float) -> tuple:
        now_ist = datetime.now(self.IST)
        hour = now_ist.hour
        if 2 <= hour <= 7:
            session = "DEAD_ZONE"
            min_conv = 72
        elif 13 <= hour <= 23:
            session = "LONDON_NY_PRIME"
            min_conv = 60
        else:
            session = "ASIA_TRANSITION"
            min_conv = 64

        if atr_pct >= 1.5:
            cooldown = 900
        elif atr_pct <= 0.4:
            cooldown = 5400
        else:
            cooldown = 2700
        return session, min_conv, cooldown

    def _compute_fingerprint(self, candles: list, session: str) -> str:
        raw = f"{session}|" + "|".join(
            f"{round(float(x['high']),2)}:{round(float(x['low']),2)}:{round(float(x['close']),2)}"
            for x in candles[-3:]
        )
        return hashlib.md5(raw.encode("utf-8")).hexdigest()[:12]

    def _notify_telegram(self, asset: str, pattern_code: str, title: str, detail: str,
                         support: float, resistance: float, trigger: float, inv: float,
                         cooldown_sec: int, fingerprint: str):
        if not self.telegram:
            return
        now = time.time()
        pkey = f"{asset}_{pattern_code}"
        with self._lock:                        # check aur set ek saath
            if (self.last_fingerprint.get(pkey) == fingerprint
                    or now - self.last_asset_alert.get(asset, 0) < 900
                    or now - self.last_pattern_alert.get(pkey, 0) < cooldown_sec):
                return
            self.last_asset_alert[asset] = now
            self.last_pattern_alert[pkey] = now
            self.last_fingerprint[pkey] = fingerprint

        sup_str = f"{support:.2f}" if support else "N/A"
        res_str = f"{resistance:.2f}" if resistance else "N/A"
        chart_url = f"https://www.tradingview.com/chart/?symbol=BINANCE:{asset}"

        msg = (
            f"🧠 <b>MARKET PATTERN UPDATE ({asset})</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📌 <b>{title}</b>\n"
            f"🔎 {detail}\n"
            f"🔑 <b>Support:</b> {sup_str} | <b>Resistance:</b> {res_str}\n"
            f"🎯 <b>Trigger:</b> {trigger:.2f} | <b>Invalidation:</b> {inv:.2f}\n"
            f"📊 <a href='{chart_url}'>TradingView Chart Kholein</a>"
        )
        self._enqueue(msg)

    def _alert_brain_error(self, asset: str, err_msg: str):
        now = time.time()
        if now - self._last_error_alert_ts < 1800:
            return
        self._last_error_alert_ts = now
        if self.telegram:
            safe = str(err_msg)[:120].replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            self._enqueue(
                f"⚠️ <b>PATTERN BRAIN FAIL-CLOSED ({asset})</b>\n"
                f"Error: <code>{safe}</code>\n"
                f"Safety: brain BUY/SELL signal off until recovery."
            )

    def _get_4h_trend(self, asset: str) -> str:
        try:
            with self.topology.lock:
                c4h = list(self.topology.get_completed(asset, 14400))
            if len(c4h) < 50:
                return "UNKNOWN"
            closes = [float(x["close"]) for x in c4h[-100:]]
            e20 = self.topology._ema(closes, 20)[-1]
            e50 = self.topology._ema(closes, 50)[-1]
            return "BULL" if e20 > e50 else "BEAR"
        except Exception:
            return "UNKNOWN"

    def _detect_regime(self, c1h: list, c4h: list, x15: dict, htf_4h: str) -> str:
        if len(c1h) < 50:
            return "UNKNOWN"
        closes = [float(x["close"]) for x in c1h[-120:]]
        e20 = self.topology._ema(closes, 20)[-1]
        e50 = self.topology._ema(closes, 50)[-1]
        adx = float(self.topology.get_adx(x15.get("_asset"), 3600) or 20.0)
        trend = "UP" if e20 > e50 else "DOWN"
        if x15.get("divergence") == ("BEARISH_DIV" if trend == "UP" else "BULLISH_DIV"):
            return "REVERSAL_DOWN" if trend == "UP" else "REVERSAL_UP"
        aligned = htf_4h in ("UNKNOWN", "BULL" if trend == "UP" else "BEAR")
        if adx >= 22 and aligned:
            return f"TREND_{trend}"
        if adx < 20:
            rng = [float(x["high"]) - float(x["low"]) for x in c1h[-40:]]
            if sum(rng[-10:]) / 10.0 < 0.8 * sum(rng) / len(rng):
                span = c1h[-10:]
                flow = self.xray._flow_delta(x15.get("_asset"), int(span[0]["timestamp"]),
                                             int(span[-1]["timestamp"]) + 3600)
                if flow is not None and flow > 0:
                    return "ACCUMULATION"
                if flow is not None and flow < 0:
                    return "DISTRIBUTION"
            return "CHOP"
        return "TRANSITION"

    def evaluate_pattern(self, asset: str, price: float, ema20_15: float, ema50_15: float,
                         ema20_1h: float, ema50_1h: float) -> dict:
        started = time.perf_counter()
        ctx = {"regime": "UNKNOWN"}
        res = self._evaluate(asset, price, ema20_15, ema50_15, ema20_1h, ema50_1h, ctx)
        x15 = res.get("xray_15", {})
        flags = set(x15.get("risk_flags", [])) | set(res.get("xray_1h", {}).get("risk_flags", []))
        flags |= set(ctx.get("issues", []))
        if ctx["regime"] in ("CHOP", "UNKNOWN"):
            flags.add(f"REGIME_{ctx['regime']}")
        name = res["pattern"]
        state = ("WARMUP" if name == "WARMING_UP" else "BLOCKED" if name in ("BRAIN_ERROR", "DATA_INVALID")
                 else "DEGRADED" if flags & {"CVD_UNAVAILABLE", "CANDLE_GAP", "INCOMPLETE_HISTORY"} else "ACTIVE")
        res.update({
            "regime": ctx["regime"], "mod_state": state,
            "signal_quality": x15.get("signal_quality", "NONE") if (res["allow_buy"] or res["allow_sell"]) else "NONE",
            "data_health": {"status": "INVALID" if state in ("BLOCKED", "WARMUP") else "DEGRADED" if flags else "OK",
                            "issues": ctx.get("issues", [])},
            "risk_flags": sorted(flags),
        })
        ms = (time.perf_counter() - started) * 1000.0
        with self._lock:
            self.metrics["evaluations"] += 1
            self.metrics["last_ms"] = round(ms, 2)
            self.metrics["max_ms"] = max(self.metrics["max_ms"], round(ms, 2))
        return res

    def _evaluate(self, asset, price, ema20_15, ema50_15, ema20_1h, ema50_1h, ctx) -> dict:
        # Fix 1 (Bug C): safe_default fail-closed (False / False)
        safe_default = {
            "pattern": "BRAIN_ERROR",
            "allow_buy": False,
            "allow_sell": False,
            "bonus": 0,
            "xray_15": {"intent": "NONE", "conviction": 0, "is_trap": False},
            "xray_1h": {"intent": "NONE", "conviction": 0, "is_trap": False},
            "note": "Fallback: brain error, blocking for safety"
        }
        try:
            now = time.time()
            # Bonus A: pattern3_ready timestamp staleness guard (900s = 15m)
            if self.pattern3_ready.get(asset) and (now - self.pattern3_ready_ts.get(asset, 0) > 900):
                self.pattern3_ready[asset] = False

            # Bonus B: Thread-safe backfill with _backfill_running lock
            with self._lock:
                due = (now - self._last_backfill_ts > 300) and not self._backfill_running
                if due:
                    self._last_backfill_ts = now
                    self._backfill_running = True
            if due:

                def _run():
                    try:
                        self.store.backfill_outcomes(self.topology)
                        self.store.sync_mongo()
                    except Exception as e:
                        logger.error(f"pattern maintenance error: {e}")
                    finally:
                        self._backfill_running = False

                threading.Thread(target=_run, daemon=True).start()

            with self.topology.lock:
                raw15 = list(self.topology.get_completed(asset, 900))
                raw1h = list(self.topology.get_completed(asset, 3600))
                raw4h = list(self.topology.get_completed(asset, 14400))

            inputs = [_num(v) for v in (price, ema20_15, ema50_15, ema20_1h, ema50_1h)]
            if any(v is None or v <= 0 for v in inputs):
                ctx["issues"] = ["MISSING_PRICE_OR_EMA"]
                self._count("data_blocks")
                return {**safe_default, "pattern": "DATA_INVALID", "note": "Price/EMA missing or invalid"}
            c15, bad15, fatal15 = validate_candles(raw15, 900, now)
            c1h, bad1h, fatal1h = validate_candles(raw1h, 3600, now)
            c4h, _, fatal4h = validate_candles(raw4h, 14400, now)
            ctx["issues"] = sorted(set(bad15 + bad1h))
            for _tf, _bad in ((900, bad15), (3600, bad1h)):
                if "CANDLE_GAP" in _bad and hasattr(self.topology, "heal_gaps"):
                    threading.Thread(target=self.topology.heal_gaps, args=(asset, _tf), daemon=True).start()
            if (raw15 and fatal15) or (raw1h and fatal1h):
                self._count("data_blocks")
                logger.warning("DATA_INVALID %s 15m=%s 1h=%s", asset, bad15, bad1h)
                return {**safe_default, "pattern": "DATA_INVALID",
                        "note": "Data invalid: " + ",".join(ctx["issues"])}
            atr_15 = self.topology.get_atr(asset, period=14, tf=900) or (price * 0.008)

            if len(c15) < 22 or len(c1h) < 6:
                return {**safe_default, "pattern": "WARMING_UP", "note": "Insufficient candle history"}

            xray_15 = self.xray.examine(asset, tf=900, ema20=ema20_15, ema50=ema50_15)
            xray_1h = self.xray.examine(asset, tf=3600, ema20=ema20_1h, ema50=ema50_1h)

            x15_conv = xray_15["conviction"]
            x15_intent = xray_15["intent"] if (x15_conv >= 45 or xray_15["is_trap"]) else "NEUTRAL_CHOP"
            x15_div = xray_15.get("divergence", "NONE")
            adx_15 = xray_15.get("adx", 20.0)

            atr_pct = (atr_15 / price * 100.0) if price > 0 else 0.8
            session, min_conv_p3, cooldown_sec = self._get_session_and_adaptive_params(atr_pct)
            htf_4h = "UNKNOWN" if fatal4h else self._get_4h_trend(asset)
            ctx["regime"] = self._detect_regime(c1h, c4h, {**xray_15, "_asset": asset}, htf_4h)
            candle_ts = int(c15[-1]["timestamp"])
            wick_th = xray_15.get("thresholds", {}).get("wick", 0.42)
            vol_th = xray_15.get("thresholds", {}).get("vol_break", 1.4)
            htf_1h_bull = ema20_1h > ema50_1h
            htf_1h_bear = ema20_1h < ema50_1h

            last4 = c15[-4:]
            fp = self._compute_fingerprint(last4, session)
            sup = xray_15.get("nearest_support")
            res = xray_15.get("nearest_resistance")

            wick_candle_low = None
            wick_candle_high = None
            double_lower_wick = 0
            double_upper_wick = 0

            for candle in last4[:-1]:
                o_i, h_i, l_i, c_i = float(candle["open"]), float(candle["high"]), float(candle["low"]), float(candle["close"])
                r_i = h_i - l_i
                if r_i <= 0:
                    continue
                lw_i = (min(o_i, c_i) - l_i) / r_i
                uw_i = (h_i - max(o_i, c_i)) / r_i
                if lw_i >= wick_th:
                    if wick_candle_low is None or abs(l_i - wick_candle_low) <= 0.5 * atr_15:
                        double_lower_wick += 1          # same zone hona zaroori
                    else:
                        double_lower_wick = 1
                    wick_candle_low = l_i
                if uw_i >= wick_th:
                    wick_candle_high = h_i
                    double_upper_wick += 1

            c_curr = last4[-1]
            c_prev = last4[-2]
            curr_close = float(c_curr["close"])
            curr_high = float(c_curr["high"])
            curr_low = float(c_curr["low"])
            prev_body_top = max(float(c_prev["open"]), float(c_prev["close"]))
            prev_body_bot = min(float(c_prev["open"]), float(c_prev["close"]))

            ranges_20 = [float(x["high"]) - float(x["low"]) for x in c15[-24:-4]]
            avg_rng_20 = (sum(ranges_20) / len(ranges_20)) if ranges_20 else atr_15
            recent_avg_rng = sum(float(x["high"]) - float(x["low"]) for x in c15[-4:-1]) / 3.0
            was_compressed = (avg_rng_20 > 0) and (recent_avg_rng < 0.55 * avg_rng_20)

            # HARD TRAP BLOCK
            if xray_15["is_trap"] and xray_15["intent"] == "BUYER_TRAP":
                self._set_pattern3_ready(asset, False)
                return {
                    "pattern": "TRAP_BUYER_BLOCK",
                    "allow_buy": False,
                    "allow_sell": (xray_15["divergence"] != "BULLISH_DIV" and htf_4h == "BEAR"),
                    "bonus": 5 if htf_4h == "BEAR" else 0,
                    "xray_15": xray_15,
                    "xray_1h": xray_1h,
                    "note": f"BuyerTrapBlocked ({xray_15['reason']})"
                }

            # Fix 3 (Bug B): PATTERN 1 blocks BUY and blocks SELL on BULLISH_DIV
            if (wick_candle_low is not None and
                    curr_close < wick_candle_low - 0.05 * atr_15 and
                    x15_intent in ("REAL_SELLER", "NEUTRAL_CHOP") and
                    xray_15["divergence"] != "BULLISH_DIV"):
                bonus = 10 + (10 if htf_4h == "BEAR" else 0)
                self.store.log_event(asset, "PATTERN_1_FAKE_WICK", "SELL", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                self._notify_telegram(
                    asset, "PATTERN_1",
                    "Pattern 1: Fake Wick -> Bear Continuation",
                    f"Jis candle mein niche wick thi ({wick_candle_low:.2f}), price ne uska low tod diya hai.",
                    sup, res, trigger=curr_close, inv=float(c_curr["high"]),
                    cooldown_sec=cooldown_sec, fingerprint=fp
                )
                return {
                    "pattern": "PATTERN_1_FAKE_WICK",
                    "allow_buy": False,
                    "allow_sell": (htf_4h != "BULL"),
                    "bonus": bonus,
                    "xray_15": xray_15,
                    "xray_1h": xray_1h,
                    "note": "Pattern 1: Exact wick low broken, downtrend continues"
                }

            # Fix 2 (Bug A): PATTERN 4 checks x15_intent and BULLISH_DIV before SELL
            prior_swing_high = max(float(x["high"]) for x in c15[-10:-2])
            if (float(c_prev["high"]) > prior_swing_high and
                    curr_close < prior_swing_high - 0.05 * atr_15 and
                    xray_15["vol_ratio"] < 1.3 and
                    x15_intent not in ("REAL_BUYER", "SELLER_TRAP_ABSORPTION") and
                    xray_15["divergence"] != "BULLISH_DIV"):
                self._set_pattern3_ready(asset, False)
                self.store.log_event(asset, "PATTERN_4_FAILED_BREAKOUT", "SELL", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                self._notify_telegram(
                    asset, "PATTERN_4",
                    "Pattern 4: Failed Breakout (Bull Trap)",
                    f"Price ne {prior_swing_high:.2f} toda par weak volume par wapas range ke andar close de diya.",
                    sup, res, trigger=curr_low, inv=float(c_prev["high"]),
                    cooldown_sec=cooldown_sec, fingerprint=fp
                )
                return {
                    "pattern": "PATTERN_4_FAILED_BREAKOUT",
                    "allow_buy": False,
                    "allow_sell": True,
                    "bonus": 12,
                    "xray_15": xray_15,
                    "xray_1h": xray_1h,
                    "note": "Pattern 4: Failed breakout verified against buyer absorption/div"
                }

            # Fix 4 (Bug B): PATTERN 2 blocks BUY and blocks SELL on BULLISH_DIV
            if wick_candle_low is not None and htf_1h_bear and curr_close > wick_candle_low and price < ema20_1h:
                if ((x15_intent in ("BUYER_TRAP", "WEAK_BUY_AT_RES", "NEUTRAL_CHOP", "UPPER_WICK_PROBE")
                     or xray_15["divergence"] == "BEARISH_DIV") and
                        xray_15["divergence"] != "BULLISH_DIV"):
                    allow_sell_p2 = (x15_intent == "BUYER_TRAP")
                    self.store.log_event(asset, "PATTERN_2_WEAK_BOUNCE", "SELL", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                    self._notify_telegram(
                        asset, "PATTERN_2",
                        "Pattern 2: Weak Relief Bounce (Fake BUY Risk)",
                        f"Wick ke baad halka bounce hai par 1h EMA20 ({ema20_1h:.2f}) ke neeche kamzori dikh rahi hai.",
                        sup, res, trigger=curr_low, inv=ema20_1h,
                        cooldown_sec=cooldown_sec, fingerprint=fp
                    )
                    return {
                        "pattern": "PATTERN_2_WEAK_BOUNCE",
                        "allow_buy": False,
                        "allow_sell": allow_sell_p2,
                        "bonus": 0,
                        "xray_15": xray_15,
                        "xray_1h": xray_1h,
                        "note": "Pattern 2: Weak bounce below 1h EMA20"
                    }

            # PATTERN 5: Double Wick Rejection at S/R
            if double_lower_wick >= 2 and x15_intent in ("REAL_BUYER", "SELLER_TRAP_ABSORPTION") and x15_div != "BEARISH_DIV":
                self._set_pattern3_ready(asset, True)
                self.store.log_event(asset, "PATTERN_5_DOUBLE_WICK_BUY", "BUY", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                self._notify_telegram(
                    asset, "PATTERN_5_BUY",
                    "Pattern 5: Double Lower-Wick Support Hold",
                    f"Do candles ne ek hi zone se buyers ka strong defense dikhaya hai ({price:.2f}).",
                    sup, res, trigger=curr_high, inv=min(float(c_curr["low"]), float(c_prev["low"])),
                    cooldown_sec=cooldown_sec, fingerprint=fp
                )
                return {
                    "pattern": "PATTERN_5_DOUBLE_WICK_BUY",
                    "allow_buy": True,
                    "allow_sell": False,
                    "bonus": 12 + (8 if htf_4h == "BULL" else 0),
                    "xray_15": xray_15,
                    "xray_1h": xray_1h,
                    "note": "Pattern 5: Double wick support absorption"
                }

            # Fix 5 (Bug D): PATTERN 6 Compression Spring (sets pattern3_ready for both BUY & SELL)
            if was_compressed and xray_15["vol_ratio"] >= vol_th and x15_conv >= min_conv_p3:
                if x15_intent == "REAL_BUYER" and curr_close > prev_body_top and x15_div != "BEARISH_DIV":
                    self._set_pattern3_ready(asset, True)
                    self.store.log_event(asset, "PATTERN_6_COMPRESSION_BUY", "BUY", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                    self._notify_telegram(
                        asset, "PATTERN_6_BUY",
                        "Pattern 6: Compression Spring Breakout UP",
                        f"Tight range ke baad volume explosion ke saath Real Buyer breakout hua hai ({price:.2f}).",
                        sup, res, trigger=curr_close, inv=curr_low,
                        cooldown_sec=cooldown_sec, fingerprint=fp
                    )
                    return {
                        "pattern": "PATTERN_6_COMPRESSION_BUY",
                        "allow_buy": True,
                        "allow_sell": False,
                        "bonus": 15 + (10 if htf_4h == "BULL" else 0),
                        "xray_15": xray_15,
                        "xray_1h": xray_1h,
                        "note": "Pattern 6: Volatility compression spring upward"
                    }
                elif x15_intent == "REAL_SELLER" and curr_close < prev_body_bot and xray_15["divergence"] != "BULLISH_DIV":
                    self._set_pattern3_ready(asset, True)
                    self.store.log_event(asset, "PATTERN_6_COMPRESSION_SELL", "SELL", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                    self._notify_telegram(
                        asset, "PATTERN_6_SELL",
                        "Pattern 6: Compression Spring Breakdown DOWN",
                        f"Tight range ke baad volume explosion ke saath Real Seller breakdown hua hai ({price:.2f}).",
                        sup, res, trigger=curr_close, inv=curr_high,
                        cooldown_sec=cooldown_sec, fingerprint=fp
                    )
                    return {
                        "pattern": "PATTERN_6_COMPRESSION_SELL",
                        "allow_buy": False,
                        "allow_sell": True,
                        "bonus": 15 + (10 if htf_4h == "BEAR" else 0),
                        "xray_15": xray_15,
                        "xray_1h": xray_1h,
                        "note": "Pattern 6: Volatility compression spring downward"
                    }

            # PATTERN 3 BUY (3A Spring vs 3B Trend Continuation)
            higher_low_ok = curr_low > float(c_prev["low"]) and (
                curr_close > prev_body_top or (curr_close > ema20_15 and float(c_prev["close"]) <= ema20_15)
            )
            if higher_low_ok and x15_intent == "REAL_BUYER" and x15_conv >= min_conv_p3:
                if x15_div != "BEARISH_DIV" and (xray_1h["intent"] in ("REAL_BUYER", "SELLER_TRAP_ABSORPTION") or price > ema20_1h):
                    self._set_pattern3_ready(asset, True)
                    if wick_candle_low is not None:
                        p_name = "PATTERN_3A_SPRING_BUY"
                        bonus = 18 + (10 if htf_4h == "BULL" else 0)
                        title = "Pattern 3A: TRUE SPRING BULLISH EXPANSION"
                    else:
                        p_name = "PATTERN_3B_TREND_CONT_BUY"
                        bonus = 12 + (8 if htf_4h == "BULL" else 0)
                        title = "Pattern 3B: Bullish Trend Continuation"
                    self.store.log_event(asset, p_name, "BUY", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                    self._notify_telegram(
                        asset, p_name, title,
                        f"Higher Low + Real Buyer ({x15_conv}%) + ADX:{adx_15:.0f} + {session} ({price:.2f}).",
                        sup, res, trigger=curr_close, inv=curr_low,
                        cooldown_sec=cooldown_sec, fingerprint=fp
                    )
                    return {
                        "pattern": p_name,
                        "allow_buy": True,
                        "allow_sell": False,
                        "bonus": bonus,
                        "xray_15": xray_15,
                        "xray_1h": xray_1h,
                        "note": f"{p_name} ({session}, 4h:{htf_4h}, ADX:{adx_15:.0f})"
                    }

            # Fix 6 (Bug D): PATTERN 3 SELL (sets pattern3_ready[asset] = True + timestamp)
            lower_high_ok = curr_high < float(c_prev["high"]) and (
                curr_close < prev_body_bot or (curr_close < ema20_15 and float(c_prev["close"]) >= ema20_15)
            )
            if lower_high_ok and x15_intent == "REAL_SELLER" and x15_conv >= min_conv_p3:
                if xray_15["divergence"] != "BULLISH_DIV" and (xray_1h["intent"] in ("REAL_SELLER", "BUYER_TRAP") or price < ema20_1h):
                    self._set_pattern3_ready(asset, True)
                    if wick_candle_high is not None:
                        p_name = "PATTERN_3A_SPRING_SELL"
                        bonus = 15 + (10 if htf_4h == "BEAR" else 0)
                        title = "Pattern 3A: UPPER REJECTION BEARISH EXPANSION"
                    else:
                        p_name = "PATTERN_3B_TREND_CONT_SELL"
                        bonus = 12 + (8 if htf_4h == "BEAR" else 0)
                        title = "Pattern 3B: Bearish Trend Continuation"
                    self.store.log_event(asset, p_name, "SELL", x15_intent, x15_conv, price, fp, candle_ts, ctx["regime"])
                    self._notify_telegram(
                        asset, p_name, title,
                        f"Lower High + Real Seller ({x15_conv}%) + ADX:{adx_15:.0f} + {session} ({price:.2f}).",
                        sup, res, trigger=curr_close, inv=curr_high,
                        cooldown_sec=cooldown_sec, fingerprint=fp
                    )
                    return {
                        "pattern": p_name,
                        "allow_buy": False,
                        "allow_sell": True,
                        "bonus": bonus,
                        "xray_15": xray_15,
                        "xray_1h": xray_1h,
                        "note": f"{p_name} ({session}, 4h:{htf_4h}, ADX:{adx_15:.0f})"
                    }

            # NORMAL SCAN
            self._set_pattern3_ready(asset, False)
            allow_buy = (
                x15_intent == "REAL_BUYER"
                and x15_conv >= min_conv_p3
                and x15_div != "BEARISH_DIV"
                and htf_4h == "BULL"
            )
            allow_sell = (
                x15_intent == "REAL_SELLER"
                and x15_conv >= min_conv_p3
                and xray_15["divergence"] != "BULLISH_DIV"
                and htf_4h == "BEAR"
            )

            return {
                "pattern": "NORMAL_SCAN",
                "allow_buy": allow_buy,
                "allow_sell": allow_sell,
                "bonus": 0,
                "xray_15": xray_15,
                "xray_1h": xray_1h,
                "note": f"XRay15:{x15_intent}({x15_conv}) | 4h:{htf_4h} | ADX:{adx_15:.0f} | Div:{x15_div}"
            }
        except Exception as e:
            logger.error(f"WickPatternBrain.evaluate_pattern error for {asset}: {e}")
            self._alert_brain_error(asset, str(e))
            return safe_default
