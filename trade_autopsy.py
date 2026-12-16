# =====================================================================
# trade_autopsy.py - AlphaBot "Trade Autopsy Engine" (plug-and-play)
# =====================================================================
# Sirf OBSERVE karta hai - trade ke kisi decision ko chhuta nahi.
#
# Har trade ke liye record karta hai:
#   * Entry snapshot : source, regime, session, score, confluence checks (HTF/XRAY/VP/CVD/OI),
#                      CVD imbalance, SL%, SL anchor (swing / S-R / volume)
#   * Trade ke dauran: MFE (price kitna favour mein gaya), MAE (kitna against gaya), R-multiples,
#                      TP1 / TP2 tak pahunchne ka time
#   * Close ke baad  : result (R), diagnosis (GAVE_BACK / NO_FOLLOWTHROUGH / SL_HUNTED ...)
#   * Post-close     : SL lagne ke baad price TP1 tak gaya? (SL-hunt pakadne ke liye, default 2 ghante)
#
# Phir summary() data se batata hai: kaunsa asset/direction/session/regime/confluence-check
# paisa bana raha hai aur kaunsa ganwa raha hai, aur insights() mein seedhi salah deta hai.
#
# Storage : alag SQLite file (trade_autopsy.db) + optional Mongo mirror (Render restart par data bachta hai).
# Yeh module app.py ko import nahi karta. Har public method try/except ke andar se call hone ke liye bana hai,
# aur khud bhi andar se exception ko bahar nahi phenkta.
# =====================================================================
import csv
import html as _html
import io
import json
import logging
import re
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

logger = logging.getLogger("TradeAutopsy")

DEFAULTS: Dict[str, float] = {
    "AUTOPSY_POST_WINDOW_SEC": 7200,     # SL ke baad itni der price dekho (SL-hunt check)
    "AUTOPSY_FLUSH_SEC": 60,             # open trades ki MFE/MAE disk par kitne second mein save
    "AUTOPSY_MIN_SAMPLE": 10,            # isse kam closed trades par insights nahi
    "AUTOPSY_SOLID_SAMPLE": 30,          # isse kam par insights "indicative" mark
    "AUTOPSY_SEGMENT_MIN": 5,            # segment (asset/session...) ke liye kam se kam trades
    "AUTOPSY_GAVE_BACK_R": 0.75,         # loser ne itna R profit dekha tha => GAVE_BACK
    "AUTOPSY_NO_FOLLOW_R": 0.25,         # loser ka MFE isse kam => NO_FOLLOWTHROUGH
    "AUTOPSY_NARROW_ESCAPE_R": 0.80,     # winner ka MAE itna => NARROW_ESCAPE
    "AUTOPSY_MAX_ROWS": 20000,
}

CHECKS = ("HTF", "XRAY", "VP", "CVD", "OI")

_COLUMNS = [
    ("trade_id", "TEXT PRIMARY KEY"), ("asset", "TEXT"), ("direction", "TEXT"), ("source", "TEXT"),
    ("regime", "TEXT"), ("session", "TEXT"), ("score", "REAL"), ("confidence", "TEXT"),
    ("htf_trend", "TEXT"), ("signal_type", "TEXT"), ("entry_time", "INTEGER"), ("entry", "REAL"),
    ("sl", "REAL"), ("tp1", "REAL"), ("tp2", "REAL"), ("tp3", "REAL"), ("sl_pct", "REAL"),
    ("anchor_kind", "TEXT"), ("qty", "REAL"), ("risk_usd", "REAL"), ("ctx_json", "TEXT"),
    ("mfe_pct", "REAL DEFAULT 0"), ("mae_pct", "REAL DEFAULT 0"), ("mfe_r", "REAL DEFAULT 0"),
    ("mae_r", "REAL DEFAULT 0"), ("t_mfe_sec", "INTEGER"), ("t_mae_sec", "INTEGER"),
    ("tp1_time_sec", "INTEGER"), ("tp2_time_sec", "INTEGER"), ("last_price", "REAL"),
    ("status", "TEXT DEFAULT 'OPEN'"), ("exit_price", "REAL"), ("exit_time", "INTEGER"),
    ("pnl", "REAL"), ("result_r", "REAL"), ("reason", "TEXT"), ("duration_sec", "INTEGER"),
    ("outcome", "TEXT"), ("diagnosis", "TEXT"), ("tags", "TEXT"), ("restored", "INTEGER DEFAULT 0"),
    ("post_done", "INTEGER DEFAULT 0"), ("post_fav_pct", "REAL"), ("post_hit_tp1", "INTEGER"),
    ("post_hit_tp1_sec", "INTEGER"), ("updated_at", "INTEGER"),
]
_COL_NAMES = [c for c, _ in _COLUMNS]


def _cfg(cfg: Any, name: str) -> float:
    default = DEFAULTS[name]
    if cfg is None:
        return default
    try:
        return float(getattr(cfg, name, default))
    except (TypeError, ValueError):
        return default


def _f(x: Any, default: float = 0.0) -> float:
    try:
        v = float(x)
        return v if v == v else default
    except (TypeError, ValueError):
        return default


def parse_sl_from_logic(logic: str):
    """Signal ke 'logic' text se ' | SL 0.62% 15m Swing Low' nikalta hai -> (sl_pct, anchor_kind)."""
    try:
        m = re.search(r"SL\s+([0-9]+(?:\.[0-9]+)?)%\s*([^|]*)", str(logic or ""))
        if m:
            return float(m.group(1)), m.group(2).strip()
    except Exception:
        pass
    return None, ""


def _pct_move(entry: float, price: float, direction: str) -> float:
    """Entry se price tak % move, trade ki direction ke hisaab se (+ = favour)."""
    if entry <= 0:
        return 0.0
    mv = (price - entry) / entry * 100.0
    return mv if direction == "BUY" else -mv


class TradeAutopsy:
    def __init__(self, db_path: str = "trade_autopsy.db", mongo_db: Any = None, cfg: Any = None):
        self.cfg = cfg
        self.mongo_db = mongo_db
        self.db_path = db_path
        self._lock = threading.RLock()       # in-memory state
        self._dblock = threading.RLock()     # sqlite
        self._open: Dict[str, dict] = {}
        self._post: Dict[str, dict] = {}
        self._cache: Dict[str, Any] = {}
        self._last_flush = 0.0
        self._conn = sqlite3.connect(db_path, check_same_thread=False, timeout=15)
        self._conn.row_factory = sqlite3.Row
        self._init_db()
        self._restore_from_mongo_if_empty()
        self._rehydrate_post_watchers()
        logger.info(f"✅ TradeAutopsy ready | db={db_path} | mongo={'on' if self._mongo_col() is not None else 'off'}")

    # ------------------------------------------------------------------
    # storage
    # ------------------------------------------------------------------
    def _init_db(self):
        with self._dblock:
            try:
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            except Exception:
                pass
            cols = ", ".join(f"{n} {t}" for n, t in _COLUMNS)
            self._conn.execute(f"CREATE TABLE IF NOT EXISTS trade_autopsy ({cols})")
            have = {r[1] for r in self._conn.execute("PRAGMA table_info(trade_autopsy)").fetchall()}
            for n, t in _COLUMNS:           # naye column aaye to purani table mein jod do
                if n not in have:
                    self._conn.execute(f"ALTER TABLE trade_autopsy ADD COLUMN {n} {t.replace('PRIMARY KEY', '')}")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_autopsy_status ON trade_autopsy(status, exit_time)")
            self._conn.commit()
            try:
                max_rows = int(_cfg(self.cfg, "AUTOPSY_MAX_ROWS"))
                n = self._conn.execute("SELECT COUNT(*) FROM trade_autopsy").fetchone()[0]
                if n > max_rows:
                    self._conn.execute(
                        "DELETE FROM trade_autopsy WHERE trade_id IN (SELECT trade_id FROM trade_autopsy "
                        "WHERE status='CLOSED' ORDER BY exit_time ASC LIMIT ?)", (n - max_rows,))
                    self._conn.commit()
            except Exception as e:
                logger.debug(f"autopsy prune error: {e}")

    def _mongo_col(self):
        try:
            if self.mongo_db is not None:
                return self.mongo_db["trade_autopsy"]
        except Exception:
            pass
        return None

    def _row_dict(self, st: dict) -> dict:
        row = {c: st.get(c) for c in _COL_NAMES}
        row["trade_id"] = str(st["trade_id"])
        row["updated_at"] = int(time.time())
        return row

    def _upsert(self, st: dict, mirror: bool = False):
        row = self._row_dict(st)
        cols = ",".join(_COL_NAMES)
        qs = ",".join("?" for _ in _COL_NAMES)
        try:
            with self._dblock:
                self._conn.execute(f"INSERT OR REPLACE INTO trade_autopsy ({cols}) VALUES ({qs})",
                                   [row[c] for c in _COL_NAMES])
                self._conn.commit()
        except Exception as e:
            logger.error(f"autopsy upsert error: {e}")
        if mirror:
            col = self._mongo_col()
            if col is not None:
                try:
                    col.update_one({"_id": row["trade_id"]}, {"$set": row}, upsert=True)
                except Exception as e:
                    logger.debug(f"autopsy mongo mirror error: {e}")

    def _restore_from_mongo_if_empty(self):
        col = self._mongo_col()
        if col is None:
            return
        try:
            with self._dblock:
                n = self._conn.execute("SELECT COUNT(*) FROM trade_autopsy").fetchone()[0]
            if n > 0:
                return
            docs = list(col.find({}).sort("exit_time", -1).limit(5000))
            for d in docs:
                d.pop("_id", None)
                self._upsert({c: d.get(c) for c in _COL_NAMES} | {"trade_id": d.get("trade_id")})
            if docs:
                logger.info(f"Autopsy: {len(docs)} records Mongo se restore hue")
        except Exception as e:
            logger.error(f"autopsy mongo restore error: {e}")

    def _rehydrate_post_watchers(self):
        """Restart ke baad: jin closed trades ka post-window baaki hai unka watcher wapas lagao."""
        try:
            win = int(_cfg(self.cfg, "AUTOPSY_POST_WINDOW_SEC"))
            cutoff = int(time.time()) - win
            with self._dblock:
                rows = self._conn.execute(
                    "SELECT * FROM trade_autopsy WHERE status='CLOSED' AND COALESCE(post_done,0)=0 AND exit_time>=?",
                    (cutoff,)).fetchall()
            for r in rows:
                st = dict(r)
                self._post[str(st["trade_id"])] = {
                    "trade_id": str(st["trade_id"]), "asset": st["asset"], "direction": st["direction"],
                    "entry": _f(st["entry"]), "tp1": _f(st["tp1"]), "exit_time": int(st["exit_time"] or 0),
                    "until": int(st["exit_time"] or 0) + win, "fav_pct": _f(st.get("post_fav_pct")),
                    "hit_tp1": False, "hit_tp1_sec": None,
                }
        except Exception as e:
            logger.error(f"autopsy rehydrate error: {e}")

    # ------------------------------------------------------------------
    # state helpers
    # ------------------------------------------------------------------
    def _new_state(self, trade: dict, ctx: Optional[dict] = None, restored: bool = False) -> dict:
        entry = _f(trade.get("entry"))
        sl = _f(trade.get("sl"))
        ctx = dict(ctx or {})
        sl_pct = ctx.pop("sl_pct", None)
        if sl_pct is None and entry > 0 and sl > 0:
            sl_pct = abs(entry - sl) / entry * 100.0
        st = {
            "trade_id": str(trade.get("id")), "asset": trade.get("asset", ""),
            "direction": str(trade.get("direction", "BUY")).upper(),
            "source": ctx.pop("source", "UNKNOWN"), "regime": ctx.pop("regime", trade.get("regime", "")),
            "session": ctx.pop("session", ""), "score": _f(ctx.pop("score", 0.0)),
            "confidence": ctx.pop("confidence", ""), "htf_trend": ctx.pop("htf_trend", ""),
            "signal_type": ctx.pop("signal_type", ""),
            "entry_time": int(trade.get("entry_time") or time.time()), "entry": entry, "sl": sl,
            "tp1": _f(trade.get("tp1")), "tp2": _f(trade.get("tp2")), "tp3": _f(trade.get("tp3")),
            "sl_pct": sl_pct, "anchor_kind": ctx.pop("anchor_kind", ""),
            "qty": _f(trade.get("quantity")), "risk_usd": _f(trade.get("risk_usd")),
            "mfe_pct": 0.0, "mae_pct": 0.0, "mfe_r": 0.0, "mae_r": 0.0,
            "t_mfe_sec": None, "t_mae_sec": None, "tp1_time_sec": None, "tp2_time_sec": None,
            "last_price": entry, "status": "OPEN", "restored": 1 if restored else 0,
            "post_done": 0, "_flushed": 0.0,
        }
        st["ctx_json"] = json.dumps(ctx, default=str)
        return st

    @staticmethod
    def _risk_pct(st: dict) -> float:
        """Initial risk % (entry se SL) - R-multiples ka base."""
        if st.get("sl_pct"):
            return max(_f(st["sl_pct"]), 1e-6)
        entry, sl = _f(st.get("entry")), _f(st.get("sl"))
        return max(abs(entry - sl) / entry * 100.0, 1e-6) if entry > 0 and sl > 0 else 1.0

    def _apply_price(self, st: dict, price: float, now: float):
        entry, d = st["entry"], st["direction"]
        fav = _pct_move(entry, price, d)
        age = int(now - st["entry_time"])
        st["last_price"] = price
        if fav > st["mfe_pct"]:
            st["mfe_pct"], st["t_mfe_sec"] = fav, age
        if -fav > st["mae_pct"]:
            st["mae_pct"], st["t_mae_sec"] = -fav, age
        rp = self._risk_pct(st)
        st["mfe_r"], st["mae_r"] = st["mfe_pct"] / rp, st["mae_pct"] / rp
        if st["tp1_time_sec"] is None and st["tp1"] > 0 and (
                (d == "BUY" and price >= st["tp1"]) or (d == "SELL" and price <= st["tp1"])):
            st["tp1_time_sec"] = age
        if st["tp2_time_sec"] is None and st["tp2"] > 0 and (
                (d == "BUY" and price >= st["tp2"]) or (d == "SELL" and price <= st["tp2"])):
            st["tp2_time_sec"] = age

    # ------------------------------------------------------------------
    # PUBLIC: lifecycle hooks
    # ------------------------------------------------------------------
    def on_open(self, trade: dict, ctx: Optional[dict] = None):
        try:
            st = self._new_state(trade, ctx)
            with self._lock:
                self._open[st["trade_id"]] = st
            self._upsert(st)
        except Exception as e:
            logger.error(f"autopsy on_open error: {e}", exc_info=True)

    def register_restored(self, trade: dict):
        """Restart ke baad open trade ko wapas track karo (disk se purani MFE/MAE uthake)."""
        try:
            tid = str(trade.get("id"))
            with self._lock:
                if tid in self._open:
                    return
            st = self._new_state(trade, restored=True)
            with self._dblock:
                r = self._conn.execute("SELECT * FROM trade_autopsy WHERE trade_id=? AND status='OPEN'", (tid,)).fetchone()
            if r is not None:
                old = dict(r)
                for k in ("source", "regime", "session", "score", "confidence", "htf_trend", "signal_type",
                          "sl_pct", "anchor_kind", "ctx_json", "mfe_pct", "mae_pct", "mfe_r", "mae_r",
                          "t_mfe_sec", "t_mae_sec", "tp1_time_sec", "tp2_time_sec"):
                    if old.get(k) is not None:
                        st[k] = old[k]
            with self._lock:
                self._open[tid] = st
            self._upsert(st)
        except Exception as e:
            logger.error(f"autopsy register_restored error: {e}")

    def feed_price(self, asset: str, price: float, now: Optional[float] = None):
        """Har tick par bulao. Open trades ki MFE/MAE + post-close watchers update."""
        try:
            now = now or time.time()
            price = _f(price)
            if price <= 0:
                return
            flush_due = False
            finished: List[dict] = []
            with self._lock:
                for st in self._open.values():
                    if st["asset"] == asset:
                        self._apply_price(st, price, now)
                for tid, w in list(self._post.items()):
                    if w["asset"] != asset:
                        continue
                    fav = _pct_move(w["entry"], price, w["direction"])
                    if fav > w["fav_pct"]:
                        w["fav_pct"] = fav
                    if not w["hit_tp1"] and w["tp1"] > 0 and (
                            (w["direction"] == "BUY" and price >= w["tp1"]) or
                            (w["direction"] == "SELL" and price <= w["tp1"])):
                        w["hit_tp1"], w["hit_tp1_sec"] = True, int(now - w["exit_time"])
                    if w["hit_tp1"] or now >= w["until"]:
                        finished.append(self._post.pop(tid))
                if now - self._last_flush >= _cfg(self.cfg, "AUTOPSY_FLUSH_SEC"):
                    self._last_flush = now
                    flush_due = True
                to_flush = [dict(s) for s in self._open.values()] if flush_due else []
            for st in to_flush:
                self._upsert(st)
            for w in finished:
                self._finish_post(w)
        except Exception as e:
            logger.debug(f"autopsy feed error: {e}")

    def on_close(self, trade_id: Any, exit_price: float, pnl: float, reason: str,
                 trade: Optional[dict] = None, now: Optional[float] = None):
        try:
            now = now or time.time()
            tid = str(trade_id)
            with self._lock:
                st = self._open.pop(tid, None)
            if st is None:
                if not trade:
                    return
                st = self._new_state(trade, restored=True)
            exit_price = _f(exit_price, st["last_price"])
            self._apply_price(st, exit_price, now)
            reason = str(reason or "")
            pnl = _f(pnl)
            rp = self._risk_pct(st)
            raw_pct = _pct_move(st["entry"], exit_price, st["direction"])
            raw_r = raw_pct / rp
            if st["risk_usd"] > 0 and abs(pnl) > 1e-12:
                result_r = pnl / st["risk_usd"]
            else:
                result_r = raw_r                     # qty/risk missing ho to price-based R
            if abs(pnl) > 1e-12:
                outcome = "WIN" if pnl > 0 else "LOSS"
            else:
                outcome = "WIN" if raw_pct > 0.02 else ("LOSS" if raw_pct < -0.02 else "BE")
            diagnosis, tags = self._diagnose(outcome, reason, st["mfe_r"], st["mae_r"], st)
            st.update({
                "status": "CLOSED", "exit_price": exit_price, "exit_time": int(now), "pnl": pnl,
                "result_r": result_r, "reason": reason, "duration_sec": int(now - st["entry_time"]),
                "outcome": outcome, "diagnosis": diagnosis, "tags": ",".join(tags),
                "post_done": 0, "post_fav_pct": 0.0,
            })
            self._upsert(st, mirror=True)
            win = int(_cfg(self.cfg, "AUTOPSY_POST_WINDOW_SEC"))
            if win > 0:
                with self._lock:
                    self._post[tid] = {
                        "trade_id": tid, "asset": st["asset"], "direction": st["direction"],
                        "entry": st["entry"], "tp1": st["tp1"], "exit_time": int(now), "until": int(now) + win,
                        "fav_pct": 0.0, "hit_tp1": False, "hit_tp1_sec": None,
                    }
            self._cache.clear()
        except Exception as e:
            logger.error(f"autopsy on_close error: {e}", exc_info=True)

    # ------------------------------------------------------------------
    # diagnosis
    # ------------------------------------------------------------------
    def _diagnose(self, outcome: str, reason: str, mfe_r: float, mae_r: float, st: dict):
        rl = reason.lower()
        gave = _cfg(self.cfg, "AUTOPSY_GAVE_BACK_R")
        nofol = _cfg(self.cfg, "AUTOPSY_NO_FOLLOW_R")
        narrow = _cfg(self.cfg, "AUTOPSY_NARROW_ESCAPE_R")
        tags: List[str] = []
        if st.get("tp1_time_sec") is not None:
            tags.append("TP1_REACHED")
        if st.get("tp2_time_sec") is not None:
            tags.append("TP2_REACHED")
        if "reversal" in rl:
            tags.append("REVERSAL_EXIT")
        if "manual" in rl:
            tags.append("MANUAL_EXIT")
        if "emergency" in rl or "health" in rl:
            tags.append("HEALTH_EXIT")
        if "max hold" in rl or "maxhold" in rl:
            tags.append("TIME_EXIT")
        if outcome == "WIN":
            if "reversal" in rl:
                return "WIN_REVERSAL_EXIT", tags
            if mae_r >= narrow:
                return "WIN_NARROW_ESCAPE", tags
            return "WIN_CLEAN", tags
        if outcome == "BE":
            return "BREAKEVEN", tags
        if "max hold" in rl or "maxhold" in rl:
            return "LOSS_TIMEOUT", tags
        if mfe_r >= gave:
            return "LOSS_GAVE_BACK", tags
        if mfe_r < nofol:
            return "LOSS_NO_FOLLOWTHROUGH", tags
        return "LOSS_NORMAL", tags

    def _finish_post(self, w: dict):
        try:
            tid = w["trade_id"]
            with self._dblock:
                r = self._conn.execute("SELECT * FROM trade_autopsy WHERE trade_id=?", (tid,)).fetchone()
            if r is None:
                return
            st = dict(r)
            tags = [t for t in str(st.get("tags") or "").split(",") if t]
            diag = st.get("diagnosis") or ""
            reason_l = str(st.get("reason") or "").lower()
            if w["hit_tp1"] and st.get("outcome") == "LOSS":
                tags.append(f"WAS_{diag}")
                if "stop loss" in reason_l:
                    diag = "LOSS_SL_HUNTED"          # SL lagne ke baad price TP1 tak gaya
                else:
                    tags.append("EXIT_TOO_EARLY")
            elif w["fav_pct"] >= 0.5 and "reversal" in reason_l:
                tags.append("REVERSAL_EXIT_LEFT_PROFIT")
            st.update({"diagnosis": diag, "tags": ",".join(dict.fromkeys(tags)), "post_done": 1,
                       "post_fav_pct": w["fav_pct"], "post_hit_tp1": 1 if w["hit_tp1"] else 0,
                       "post_hit_tp1_sec": w["hit_tp1_sec"]})
            self._upsert(st, mirror=True)
            self._cache.clear()
        except Exception as e:
            logger.error(f"autopsy finish_post error: {e}")

    # ------------------------------------------------------------------
    # QUERIES
    # ------------------------------------------------------------------
    def _closed_rows(self, days: Optional[float]) -> List[dict]:
        q = "SELECT * FROM trade_autopsy WHERE status='CLOSED'"
        args: list = []
        if days:
            q += " AND exit_time>=?"
            args.append(int(time.time() - days * 86400))
        q += " ORDER BY exit_time DESC"
        with self._dblock:
            return [dict(r) for r in self._conn.execute(q, args).fetchall()]

    def open_live(self) -> List[dict]:
        with self._lock:
            out = []
            for st in self._open.values():
                out.append({k: st.get(k) for k in ("trade_id", "asset", "direction", "entry", "last_price",
                                                  "mfe_pct", "mae_pct", "mfe_r", "mae_r", "entry_time", "source")})
            return out

    @staticmethod
    def _seg_stats(rows: List[dict]) -> dict:
        n = len(rows)
        wins = sum(1 for r in rows if r.get("outcome") == "WIN")
        rs = [_f(r.get("result_r")) for r in rows]
        return {"n": n, "wins": wins, "win_rate": (wins / n * 100.0) if n else 0.0,
                "exp_r": (sum(rs) / n) if n else 0.0, "pnl": sum(_f(r.get("pnl")) for r in rows)}

    def _group(self, rows: List[dict], key_fn) -> Dict[str, dict]:
        buckets: Dict[str, List[dict]] = {}
        for r in rows:
            k = key_fn(r)
            if k in (None, ""):
                continue
            buckets.setdefault(str(k), []).append(r)
        return {k: self._seg_stats(v) for k, v in buckets.items()}

    def summary(self, days: Optional[float] = 30) -> dict:
        ck = f"summary:{days}"
        hit = self._cache.get(ck)
        if hit and time.time() - hit[0] < 10:
            return hit[1]
        rows = self._closed_rows(days)
        n = len(rows)
        wins = [r for r in rows if r.get("outcome") == "WIN"]
        losses = [r for r in rows if r.get("outcome") == "LOSS"]
        avg = lambda xs: (sum(xs) / len(xs)) if xs else 0.0
        win_r = [_f(r.get("result_r")) for r in wins]
        loss_r = [abs(_f(r.get("result_r"))) for r in losses]
        gp, gl = sum(win_r), sum(loss_r)
        avg_win_r, avg_loss_r = avg(win_r), avg(loss_r)
        be_wr = (avg_loss_r / (avg_win_r + avg_loss_r) * 100.0) if (avg_win_r + avg_loss_r) > 0 else 0.0
        diag: Dict[str, int] = {}
        for r in rows:
            diag[r.get("diagnosis") or "?"] = diag.get(r.get("diagnosis") or "?", 0) + 1
        sl_losses = [r for r in losses if "stop loss" in str(r.get("reason") or "").lower()]
        post_known = [r for r in sl_losses if r.get("post_done")]
        hunted = [r for r in post_known if r.get("post_hit_tp1")]

        checks: Dict[str, dict] = {}
        for c in CHECKS:
            p, f_ = [], []
            for r in rows:
                try:
                    ck_ = (json.loads(r.get("ctx_json") or "{}").get("confluence") or {}).get("checks", {}).get(c)
                except Exception:
                    ck_ = None
                if not ck_:
                    continue
                (p if ck_.get("ok") is True else f_).append(r)
            if p or f_:
                checks[c] = {"pass": self._seg_stats(p), "fail": self._seg_stats(f_)}

        summ = {
            "days": days, "n_closed": n, "n_open": len(self._open), "wins": len(wins), "losses": len(losses),
            "win_rate": (len(wins) / n * 100.0) if n else 0.0,
            "avg_win_r": avg_win_r, "avg_loss_r": avg_loss_r,
            "expectancy_r": avg([_f(r.get("result_r")) for r in rows]),
            "profit_factor_r": (gp / gl) if gl > 0 else (999.0 if gp > 0 else 0.0),   # 999 = koi loss nahi
            "breakeven_win_rate": be_wr,
            "total_pnl": sum(_f(r.get("pnl")) for r in rows),
            "avg_mae_r_winners": avg([_f(r.get("mae_r")) for r in wins]),
            "avg_mfe_r_losers": avg([_f(r.get("mfe_r")) for r in losses]),
            "pct_losers_gave_back": (sum(1 for r in losses if r.get("diagnosis") == "LOSS_GAVE_BACK") / len(losses) * 100.0) if losses else 0.0,
            "pct_losers_no_follow": (sum(1 for r in losses if r.get("diagnosis") == "LOSS_NO_FOLLOWTHROUGH") / len(losses) * 100.0) if losses else 0.0,
            "sl_losses": len(sl_losses), "sl_post_known": len(post_known), "sl_hunted": len(hunted),
            "avg_duration_min": avg([_f(r.get("duration_sec")) for r in rows]) / 60.0,
            "diagnosis": dict(sorted(diag.items(), key=lambda kv: -kv[1])),
            "by_asset": self._group(rows, lambda r: r.get("asset")),
            "by_direction": self._group(rows, lambda r: r.get("direction")),
            "by_source": self._group(rows, lambda r: r.get("source")),
            "by_session": self._group(rows, lambda r: r.get("session")),
            "by_regime": self._group(rows, lambda r: r.get("regime")),
            "by_hour_utc": self._group(rows, lambda r: "%02d-%02d" % (time.gmtime(int(r.get("entry_time") or 0)).tm_hour // 4 * 4,
                                                                      time.gmtime(int(r.get("entry_time") or 0)).tm_hour // 4 * 4 + 4)),
            "by_check": checks,
        }
        summ["insights"] = self.insights(summ)
        self._cache[ck] = (time.time(), summ)
        return summ

    def insights(self, s: dict) -> List[str]:
        """Sirf data se nikli salah. Kam sample par 'indicative' likhta hai, bahut kam par kuch nahi."""
        n = s["n_closed"]
        min_n, solid_n = int(_cfg(self.cfg, "AUTOPSY_MIN_SAMPLE")), int(_cfg(self.cfg, "AUTOPSY_SOLID_SAMPLE"))
        seg_min = int(_cfg(self.cfg, "AUTOPSY_SEGMENT_MIN"))
        if n < min_n:
            return [f"⏳ Abhi {n}/{min_n} closed trades - data kam hai, insights {min_n} trades ke baad aayenge."]
        tag = "" if n >= solid_n else " (indicative - sample chhota)"
        out: List[str] = []
        if s["expectancy_r"] < 0:
            out.append(f"🔻 Expectancy {s['expectancy_r']:+.2f}R/trade: win rate {s['win_rate']:.0f}% hai jabki "
                       f"breakeven ke liye ~{s['breakeven_win_rate']:.0f}% chahiye{tag}.")
        else:
            out.append(f"🟢 Expectancy {s['expectancy_r']:+.2f}R/trade (win rate {s['win_rate']:.0f}%, "
                       f"breakeven ~{s['breakeven_win_rate']:.0f}%){tag}.")
        if s["losses"] >= seg_min:
            if s["pct_losers_gave_back"] >= 30:
                out.append(f"💸 {s['pct_losers_gave_back']:.0f}% losers pehle ≥0.75R profit mein the aur wapas SL tak gaye "
                           f"→ TP1 paas laana ya pehle partial book karna test karo{tag}.")
            if s["pct_losers_no_follow"] >= 50:
                out.append(f"🚪 {s['pct_losers_no_follow']:.0f}% losers entry ke baad kabhi 0.25R bhi favour mein nahi gaye "
                           f"→ entry timing/confirmation kamzor hai (gate sakht karo){tag}.")
        if s["sl_post_known"] >= seg_min and s["sl_hunted"] / s["sl_post_known"] >= 0.25:
            out.append(f"🎯 {s['sl_hunted']}/{s['sl_post_known']} SL trades mein SL lagne ke baad price TP1 tak gaya "
                       f"→ SL structure ke aur peeche (SL_WICK_BUFFER_ATR badhao) ya entry confirmation improve karo{tag}.")
        if s["avg_mae_r_winners"] >= 0.6 and s["wins"] >= seg_min:
            out.append(f"⚠️ Winners ka average MAE {s['avg_mae_r_winners']:.2f}R - jeet-te hue bhi SL ke bahut paas jaate hain; "
                       f"entry thodi late/aggressive hai{tag}.")
        segs = []
        for label, key in (("Asset", "by_asset"), ("Direction", "by_direction"), ("Source", "by_source"),
                           ("Session", "by_session"), ("Regime", "by_regime"), ("Time(UTC)", "by_hour_utc")):
            for name, st in s.get(key, {}).items():
                if st["n"] >= seg_min:
                    segs.append((st["exp_r"], label, name, st))
        if segs:
            segs.sort(key=lambda x: x[0])
            w = segs[0]
            if w[0] < -0.2:
                out.append(f"🛑 Sabse kamzor: {w[1]} {w[2]} - {w[3]['n']} trades, win {w[3]['win_rate']:.0f}%, "
                           f"{w[0]:+.2f}R/trade → ise filter/band karne par vichar{tag}.")
            b = segs[-1]
            if b[0] > 0.2:
                out.append(f"✅ Sabse mazboot: {b[1]} {b[2]} - {b[3]['n']} trades, win {b[3]['win_rate']:.0f}%, "
                           f"{b[0]:+.2f}R/trade{tag}.")
        for c, v in s.get("by_check", {}).items():
            p, f_ = v["pass"], v["fail"]
            if p["n"] >= seg_min and f_["n"] >= seg_min and f_["win_rate"] >= p["win_rate"]:
                out.append(f"🔍 Confluence check {c}: pass wale trades ({p['win_rate']:.0f}% win) fail wale "
                           f"({f_['win_rate']:.0f}%) se behtar nahi → ye check abhi value add nahi kar raha{tag}.")
        return out[:7]

    def recent(self, limit: int = 8) -> List[dict]:
        with self._dblock:
            return [dict(r) for r in self._conn.execute(
                "SELECT * FROM trade_autopsy WHERE status='CLOSED' ORDER BY exit_time DESC LIMIT ?", (int(limit),)).fetchall()]

    def export_csv(self, days: Optional[float] = None) -> str:
        rows = self._closed_rows(days)
        buf = io.StringIO()
        cols = [c for c in _COL_NAMES if c != "ctx_json"] + [f"chk_{c}" for c in CHECKS] + ["cvd_imbalance_pct", "confluence"]
        w = csv.writer(buf)
        w.writerow(cols)
        for r in rows:
            try:
                ctx = json.loads(r.get("ctx_json") or "{}")
            except Exception:
                ctx = {}
            conf = ctx.get("confluence") or {}
            chk = conf.get("checks") or {}
            line = [r.get(c) for c in _COL_NAMES if c != "ctx_json"]
            line += [("" if chk.get(c, {}).get("ok") is None else int(bool(chk[c]["ok"]))) if c in chk else "" for c in CHECKS]
            line += [(ctx.get("flow") or {}).get("imbalance_pct", ""), conf.get("summary", "")]
            w.writerow(line)
        return buf.getvalue()

    # ------------------------------------------------------------------
    # DASHBOARD
    # ------------------------------------------------------------------
    def render_html(self, days: Optional[float] = 30) -> str:
        """Dashboard ka 'Trade Autopsy' section (existing CSS classes). Error par chhota note, crash nahi."""
        try:
            s = self.summary(days)
            e = _html.escape
            n = s["n_closed"]

            def box(label, val, sub="", cls="", accent="accent-info"):
                return (f"<div class='kpi {accent}'><div class='kpi-head'><div class='kpi-label'>{e(label)}</div></div>"
                        f"<div class='kpi-val {cls}'>{val}</div><div class='kpi-sub'>{e(sub)}</div></div>")

            exp = s["expectancy_r"]
            pf = s["profit_factor_r"]
            pf_txt = "∞" if pf >= 999.0 else f"{pf:.2f}"
            boxes = "".join([
                box("Closed Trades", f"{n}", f"{s['wins']}W / {s['losses']}L · last {int(days or 0)}d"),
                box("Win Rate", f"{s['win_rate']:.0f}%", f"breakeven ~{s['breakeven_win_rate']:.0f}%",
                    "up" if s["win_rate"] >= s["breakeven_win_rate"] and n else "down"),
                box("Expectancy", f"{exp:+.2f}R", f"avg win {s['avg_win_r']:.2f}R · avg loss {s['avg_loss_r']:.2f}R",
                    "up" if exp >= 0 else "down"),
                box("Profit Factor (R)", pf_txt, "gross win R / gross loss R", "up" if pf >= 1 else "down"),
                box("Winners ka MAE", f"{s['avg_mae_r_winners']:.2f}R", "SL ke kitna paas se jeete"),
                box("Losers ka MFE", f"{s['avg_mfe_r_losers']:.2f}R", "haarne se pehle kitna profit dekha"),
            ])
            diag_chips = "".join(
                f"<span class='pill {'pill-ok' if k.startswith('WIN') else ('pill-bad' if k.startswith('LOSS') else 'pill-muted')}'>"
                f"{e(k)} · {v}</span> " for k, v in s["diagnosis"].items()) or "<span class='dim'>No data yet</span>"
            ins = "".join(f"<li style='margin:6px 0'>{e(x)}</li>" for x in s["insights"])
            rec_rows = "".join(
                "<tr><td class='mono'>{id}</td><td>{a}</td><td>{d}</td><td class='{oc}'>{o}</td>"
                "<td class='mono'>{mfe:.2f}R</td><td class='mono'>{mae:.2f}R</td><td class='mono {rc}'>{res:+.2f}R</td>"
                "<td class='reason-cell'>{dg}</td></tr>".format(
                    id=e(str(r["trade_id"])[-6:]), a=e(str(r["asset"])), d=e(str(r["direction"])),
                    o=e(str(r["outcome"])), oc="up" if r["outcome"] == "WIN" else "down",
                    mfe=_f(r["mfe_r"]), mae=_f(r["mae_r"]), res=_f(r["result_r"]),
                    rc="up" if _f(r["result_r"]) >= 0 else "down", dg=e(str(r["diagnosis"])))
                for r in self.recent(8)) or "<tr><td colspan='8' class='dim'>Abhi koi closed trade nahi</td></tr>"
            live_rows = "".join(
                "<tr><td class='mono'>{id}</td><td>{a}</td><td>{d}</td><td class='mono'>{mfe:.2f}R</td>"
                "<td class='mono'>{mae:.2f}R</td></tr>".format(
                    id=e(str(o["trade_id"])[-6:]), a=e(str(o["asset"])), d=e(str(o["direction"])),
                    mfe=_f(o["mfe_r"]), mae=_f(o["mae_r"]))
                for o in self.open_live()) or "<tr><td colspan='5' class='dim'>Koi open trade nahi</td></tr>"

            def seg_rows(key):
                items = sorted(s.get(key, {}).items(), key=lambda kv: kv[1]["exp_r"])
                return "".join(
                    f"<tr><td>{e(k)}</td><td class='mono'>{v['n']}</td><td class='mono'>{v['win_rate']:.0f}%</td>"
                    f"<td class='mono {'up' if v['exp_r'] >= 0 else 'down'}'>{v['exp_r']:+.2f}R</td></tr>"
                    for k, v in items) or "<tr><td colspan='4' class='dim'>No data yet</td></tr>"

            seg_tables = "".join(
                f"<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>{e(t)}</th><th>N</th><th>Win</th>"
                f"<th>Exp</th></tr></thead><tbody>{seg_rows(k)}</tbody></table></div></div>"
                for t, k in (("Asset", "by_asset"), ("Direction", "by_direction"), ("Session", "by_session"),
                             ("Source", "by_source")))
            return (
                "<h2 class='section-title'>🔬 Trade Autopsy — Loss kahan se aa raha hai?</h2>"
                f"<section class='kpi-grid'>{boxes}</section>"
                f"<div class='table-wrap' style='padding:14px 16px;margin-bottom:12px'>"
                f"<div style='margin-bottom:8px'>{diag_chips}</div>"
                f"<ul style='margin:0;padding-left:18px;font-size:13px;line-height:1.5'>{ins}</ul>"
                f"<div class='dim' style='margin-top:8px;font-size:11px'>Data export: <a href='/autopsy.csv'>/autopsy.csv</a> · "
                f"<a href='/api/autopsy'>/api/autopsy</a></div></div>"
                "<div class='two-col'>"
                "<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>ID</th><th>Asset</th><th>Dir</th>"
                "<th>Result</th><th>MFE</th><th>MAE</th><th>R</th><th>Diagnosis</th></tr></thead>"
                f"<tbody>{rec_rows}</tbody></table></div></div>"
                "<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>Open ID</th><th>Asset</th><th>Dir</th>"
                f"<th>MFE live</th><th>MAE live</th></tr></thead><tbody>{live_rows}</tbody></table></div></div></div>"
                f"<div class='two-col' style='margin-top:12px'>{seg_tables}</div>"
            )
        except Exception as ex:
            logger.error(f"autopsy render error: {ex}", exc_info=True)
            return "<h2 class='section-title'>🔬 Trade Autopsy</h2><div class='dim'>Autopsy abhi load nahi ho paya (log dekho).</div>"
