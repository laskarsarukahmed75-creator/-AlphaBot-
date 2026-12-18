# =====================================================================
# smart_sl.py - AlphaBot "Smart SL Brain" (plug-and-play)
# =====================================================================
# Kaam:
#   1) STRUCTURAL SL: entry ke peeche nazdeek structure dhoondo (kam se kam 0.40% door)
#        - 15m / 5m Swing High-Low (pivot)
#        - Support / Resistance (topology)
#        - Volume Profile POC / HVN
#        - (optional) Impulse origin anchor
#      us structure ke PEECHE wick-buffer lagake SL do.
#      SL hamesha 0.40% - 1.20% ke bheetar (floor / cap).
#   2) SAFE ENTRY FILTER: nazdeek structure 1.20% se door ho (late / FOMO entry)
#      to plan ok=False -> trade SKIP.
#   3) TARGETS (entry se % mein):
#        TP1 1.00% (50% book) | TP2 1.50% (30% book + 80% total booked / profit lock)
#        TP3 3.00% (20% runner)
#   4) RR (saaf basis): `rr` = TP1 basis (|TP1-entry| / risk). Saath me rr_tp1 / rr_tp2 / rr_tp3 aur
#      rr_scaleout (50/30/20 book ke hisaab se weighted, agar poora plan chale). `rr_basis` = "TP1".
#
# Yeh module app.py ko import nahi karta. Sab kuch pure-python hai; sirf
# SmartSLBrain.plan() topology (candles + support/resistance) padhta hai.
# =====================================================================
import logging
import math
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("SmartSL")

# Percent units (0.40 = 0.40%). app.py ke Config mein same naam se override ho sakte hain.
DEFAULTS: Dict[str, float] = {
    "SL_MIN_PCT": 0.40,
    "SL_MAX_PCT": 1.20,
    "SL_WICK_BUFFER_ATR": 0.20,       # structure ke peeche ATR ka itna hissa
    "SL_WICK_BUFFER_MIN_PCT": 0.05,   # ya entry ka kam se kam itna %
    "TP1_PCT": 1.00,
    "TP2_PCT": 1.50,
    "TP3_PCT": 3.00,
    "TP1_BOOK_FRAC": 0.50,            # scale-out: TP1 par 50% | TP2 par 30% | baaki (20%) TP3 runner
    "TP2_BOOK_FRAC": 0.30,            # (app.py ke TP1_BOOK_FRAC / TP2_BOOK_FRAC ke barabar rakhna)
    "SL_PIVOT_LEFT": 2,
    "SL_PIVOT_RIGHT": 2,
    "SL_LOOKBACK_15M": 64,
    "SL_LOOKBACK_5M": 72,
    "SL_VP_LOOKBACK": 96,
    "SL_VP_BINS": 40,
}


def _cfg(cfg: Any, name: str) -> float:
    default = DEFAULTS[name]
    if cfg is None:
        return default
    try:
        return float(getattr(cfg, name, default))
    except (TypeError, ValueError):
        return default


def _finite_pos(x: Any) -> Optional[float]:
    """x ko float me badlo; None / bool / NaN / inf / <=0 / non-numeric ho to None."""
    if x is None or isinstance(x, bool):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if (math.isfinite(v) and v > 0.0) else None


def _clean_levels(levels: Any, entry: float, max_dev_pct: float = 50.0) -> List[float]:
    """support/resistance input sanitize: None, NaN, inf, <=0, bool, text, entry se >max_dev_pct door - sab hata do.
    dict ({"price"/"level"}) aur tuple/list ((price, ...)) entries bhi chalti hain. Duplicate hatate hain."""
    if levels is None:
        return []
    if isinstance(levels, (int, float, str)) and not isinstance(levels, bool):
        levels = [levels]
    try:
        items = list(levels)
    except TypeError:
        return []
    out: List[float] = []
    seen = set()
    for x in items:
        if isinstance(x, dict):
            x = x.get("price", x.get("level"))
        elif isinstance(x, (list, tuple)):
            x = x[0] if x else None
        v = _finite_pos(x)
        if v is None:
            continue
        if entry > 0.0 and abs(v - entry) / entry * 100.0 > max_dev_pct:
            continue
        key = round(v, 8)
        if key in seen:
            continue
        seen.add(key)
        out.append(v)
    return out


def targets_from_pct(direction: str, entry: float, cfg: Any = None) -> Tuple[float, float, float]:
    """Fallback targets: entry se sidha TP1_PCT / TP2_PCT / TP3_PCT (default 1.0 / 1.5 / 3.0%). ATR/R-multiple nahi."""
    sign = 1.0 if str(direction or "").upper() == "BUY" else -1.0
    e = float(entry or 0.0)
    return (e + sign * e * _cfg(cfg, "TP1_PCT") / 100.0,
            e + sign * e * _cfg(cfg, "TP2_PCT") / 100.0,
            e + sign * e * _cfg(cfg, "TP3_PCT") / 100.0)


def _pivots(candles: List[dict], left: int, right: int, lookback: int) -> Tuple[List[float], List[float]]:
    """Swing highs / lows. Pivot tabhi jab uske 'right' bars baad bhi beet chuke hon."""
    seg = candles[-lookback:] if candles else []
    n = len(seg)
    highs: List[float] = []
    lows: List[float] = []
    for i in range(left, n - right):
        h = float(seg[i]["high"])
        l = float(seg[i]["low"])
        if (all(h > float(seg[i - k]["high"]) for k in range(1, left + 1)) and
                all(h >= float(seg[i + k]["high"]) for k in range(1, right + 1))):
            highs.append(h)
        if (all(l < float(seg[i - k]["low"]) for k in range(1, left + 1)) and
                all(l <= float(seg[i + k]["low"]) for k in range(1, right + 1))):
            lows.append(l)
    return highs, lows


def _volume_levels(candles: List[dict], bins: int, lookback: int) -> List[Tuple[float, str]]:
    """Volume-by-price se POC aur HVN (high volume node) levels."""
    seg = candles[-lookback:] if candles else []
    if len(seg) < 15:
        return []
    lo = min(float(c["low"]) for c in seg)
    hi = max(float(c["high"]) for c in seg)
    if hi <= lo or bins < 5:
        return []
    step = (hi - lo) / bins
    vol = [0.0] * bins
    for c in seg:
        l, h, v = float(c["low"]), float(c["high"]), float(c.get("volume", 0.0) or 0.0)
        b0 = max(0, min(bins - 1, int((l - lo) / step)))
        b1 = max(0, min(bins - 1, int((h - lo) / step)))
        share = v / (b1 - b0 + 1)
        for b in range(b0, b1 + 1):
            vol[b] += share
    mean = sum(vol) / bins
    poc_i = max(range(bins), key=vol.__getitem__)
    out: List[Tuple[float, str]] = [(lo + (poc_i + 0.5) * step, "Volume POC")]
    for b in range(1, bins - 1):
        if b != poc_i and vol[b] >= 1.5 * mean and vol[b] >= vol[b - 1] and vol[b] >= vol[b + 1]:
            out.append((lo + (b + 0.5) * step, "Volume HVN"))
    return out


def _skip(reason: str, **extra) -> Dict[str, Any]:
    out = {"ok": False, "reason": reason, "sl": 0.0, "tp1": 0.0, "tp2": 0.0, "tp3": 0.0,
           "risk": 0.0, "rr": 0.0, "rr_basis": "TP1", "rr_tp1": 0.0, "rr_tp2": 0.0, "rr_tp3": 0.0,
           "rr_scaleout": 0.0, "sl_pct": 0.0, "tp1_pct": 0.0, "tp2_pct": 0.0, "tp3_pct": 0.0,
           "anchor_kind": "", "anchor_level": 0.0, "source": "SmartSL"}
    out.update(extra)
    return out


class SmartSLBrain:
    def __init__(self, topology=None, cfg: Any = None):
        self.topology = topology
        self.cfg = cfg

    # ------------------------------------------------------------------
    # CORE (stateless) - backtester bhi isi ko call karta hai
    # ------------------------------------------------------------------
    @staticmethod
    def plan_from_data(direction: str, entry: float, atr: float = 0.0,
                       c15: Optional[List[dict]] = None, c5: Optional[List[dict]] = None,
                       support: Optional[List[float]] = None, resistance: Optional[List[float]] = None,
                       anchor: Optional[float] = None, cfg: Any = None) -> Dict[str, Any]:
        d = str(direction or "").upper()
        entry = _finite_pos(entry) or 0.0
        if d not in ("BUY", "SELL") or entry <= 0.0:
            return _skip("BAD_INPUT")
        sign = 1.0 if d == "BUY" else -1.0
        atr = _finite_pos(atr) or 0.0                              # NaN/inf/negative ATR se SL NaN na bane
        support = _clean_levels(support, entry)
        resistance = _clean_levels(resistance, entry)
        anchor = _finite_pos(anchor)

        min_pct = _cfg(cfg, "SL_MIN_PCT")
        max_pct = _cfg(cfg, "SL_MAX_PCT")
        min_d = entry * min_pct / 100.0
        max_d = entry * max_pct / 100.0
        buf = max(_cfg(cfg, "SL_WICK_BUFFER_ATR") * atr,
                  entry * _cfg(cfg, "SL_WICK_BUFFER_MIN_PCT") / 100.0)

        left, right = int(_cfg(cfg, "SL_PIVOT_LEFT")), int(_cfg(cfg, "SL_PIVOT_RIGHT"))
        raw: List[Tuple[float, str]] = []   # (structure level, kind)

        if c15:
            ph, pl = _pivots(c15, left, right, int(_cfg(cfg, "SL_LOOKBACK_15M")))
            raw += [(x, "15m Swing Low") for x in pl] if d == "BUY" else [(x, "15m Swing High") for x in ph]
            raw += _volume_levels(c15, int(_cfg(cfg, "SL_VP_BINS")), int(_cfg(cfg, "SL_VP_LOOKBACK")))
        if c5:
            ph, pl = _pivots(c5, left, right, int(_cfg(cfg, "SL_LOOKBACK_5M")))
            raw += [(x, "5m Swing Low") for x in pl] if d == "BUY" else [(x, "5m Swing High") for x in ph]
        if d == "BUY" and support:
            raw += [(x, "Support") for x in support]
        if d == "SELL" and resistance:
            raw += [(x, "Resistance") for x in resistance]
        if anchor:
            raw.append((anchor, "Impulse Origin"))

        cands: List[Dict[str, Any]] = []
        for level, kind in raw:
            if level <= 0.0:
                continue
            if (d == "BUY" and level >= entry) or (d == "SELL" and level <= entry):
                continue                                  # structure entry ke galat taraf
            sl_i = level - sign * buf
            dist = (entry - sl_i) if d == "BUY" else (sl_i - entry)
            if dist > 0.0:
                # Volume levels (POC/HVN) bahut paas-paas milte hain: unse sirf "range ke andar" SL banta hai,
                # floor ya late-entry ka faisla sirf hard structure (swing / S-R / anchor) se hota hai.
                cands.append({"level": level, "kind": kind, "dist": dist, "hard": not kind.startswith("Volume")})
        if not cands:
            return _skip("NO_STRUCTURE: koi swing/S-R/volume level nahi mila")

        cands.sort(key=lambda x: x["dist"])
        in_range = [c for c in cands if min_d <= c["dist"] <= max_d]
        hard_in_range = [c for c in in_range if c["hard"]]
        too_close = [c for c in cands if c["hard"] and c["dist"] < min_d]
        if hard_in_range:
            near = hard_in_range[0]         # range ke andar sabse nazdeek HARD structure (swing / S-R / anchor) pehle
            dist, kind = near["dist"], near["kind"]
        elif in_range:
            near = in_range[0]              # range me sirf volume (POC/HVN) level hain
            dist, kind = near["dist"], f"{near['kind']} (soft)"
        elif too_close:
            near = too_close[-1]            # sabse door wala paas ka structure; SL uske peeche floor par
            dist, kind = min_d, f"{near['kind']} (floor {min_pct:.2f}%)"
        else:
            near = cands[0]
            pct = near["dist"] / entry * 100.0
            return _skip(f"LATE_ENTRY: safe SL {pct:.2f}% > {max_pct:.2f}% ({near['kind']})",
                         sl_pct=pct, anchor_kind=near["kind"], anchor_level=near["level"])

        sl = entry - sign * dist
        tp1 = entry + sign * entry * _cfg(cfg, "TP1_PCT") / 100.0
        tp2 = entry + sign * entry * _cfg(cfg, "TP2_PCT") / 100.0
        tp3 = entry + sign * entry * _cfg(cfg, "TP3_PCT") / 100.0
        r1, r2, r3 = abs(tp1 - entry), abs(tp2 - entry), abs(tp3 - entry)
        f1 = min(1.0, max(0.0, _cfg(cfg, "TP1_BOOK_FRAC")))
        f2 = min(1.0 - f1, max(0.0, _cfg(cfg, "TP2_BOOK_FRAC")))
        f3 = 1.0 - f1 - f2
        return {"ok": True, "reason": "OK", "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "risk": dist,
                "rr": r1 / dist, "rr_basis": "TP1",                       # saaf basis: TP1 / risk
                "rr_tp1": r1 / dist, "rr_tp2": r2 / dist, "rr_tp3": r3 / dist,
                "rr_scaleout": (f1 * r1 + f2 * r2 + f3 * r3) / dist,      # poora scale-out chale to
                "sl_pct": dist / entry * 100.0,
                "tp1_pct": r1 / entry * 100.0, "tp2_pct": r2 / entry * 100.0, "tp3_pct": r3 / entry * 100.0,
                "anchor_kind": kind, "anchor_level": near["level"], "source": "SmartSL"}

    # ------------------------------------------------------------------
    # LIVE: topology se candles + S/R padhkar plan
    # ------------------------------------------------------------------
    def plan(self, asset: str, direction: str, entry: float, atr: Optional[float] = None,
             anchor: Optional[float] = None) -> Dict[str, Any]:
        try:
            topo = self.topology
            c15 = c5 = None
            support = resistance = None
            if topo is not None:
                with topo.lock:
                    c15 = list(topo.get_completed(asset, 900))[-130:]
                    c5 = list(topo.get_completed(asset, 300))[-130:]
                    sr = topo.support_resistance.get(asset, {}) or {}
                    support = list(sr.get("support", []) or [])
                    resistance = list(sr.get("resistance", []) or [])
                if not atr:
                    atr = topo.get_atr(asset, period=14, tf=900) or (entry * 0.008)
            return self.plan_from_data(direction, entry, float(atr or 0.0), c15=c15, c5=c5,
                                       support=support, resistance=resistance, anchor=anchor, cfg=self.cfg)
        except Exception as e:
            logger.error(f"SmartSL plan error [{asset}]: {e}", exc_info=True)
            return _skip(f"SMART_SL_ERROR: {e}")

    def calculate(self, asset: str, direction: str, entry: float, atr: Optional[float] = None):
        """Purane tuple format ke liye: (sl, tp1, tp2, tp3, risk, rr) ya skip par None. rr = TP1 basis."""
        p = self.plan(asset, direction, entry, atr)
        if not p["ok"]:
            return None
        return p["sl"], p["tp1"], p["tp2"], p["tp3"], p["risk"], p["rr"]

    def targets_text(self) -> str:
        return (f"TP1 {_cfg(self.cfg, 'TP1_PCT'):.2f}% (50%) | TP2 {_cfg(self.cfg, 'TP2_PCT'):.2f}% (30% + profit lock) | "
                f"TP3 {_cfg(self.cfg, 'TP3_PCT'):.2f}% (20% runner)")
