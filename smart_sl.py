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
#
# Yeh module app.py ko import nahi karta. Sab kuch pure-python hai; sirf
# SmartSLBrain.plan() topology (candles + support/resistance) padhta hai.
# =====================================================================
import logging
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
           "risk": 0.0, "rr": 0.0, "sl_pct": 0.0, "anchor_kind": "", "anchor_level": 0.0}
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
        entry = float(entry or 0.0)
        if d not in ("BUY", "SELL") or entry <= 0.0:
            return _skip("BAD_INPUT")
        sign = 1.0 if d == "BUY" else -1.0

        min_pct = _cfg(cfg, "SL_MIN_PCT")
        max_pct = _cfg(cfg, "SL_MAX_PCT")
        min_d = entry * min_pct / 100.0
        max_d = entry * max_pct / 100.0
        buf = max(_cfg(cfg, "SL_WICK_BUFFER_ATR") * float(atr or 0.0),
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
            raw += [(float(x), "Support") for x in support]
        if d == "SELL" and resistance:
            raw += [(float(x), "Resistance") for x in resistance]
        if anchor:
            raw.append((float(anchor), "Impulse Origin"))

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
        too_close = [c for c in cands if c["hard"] and c["dist"] < min_d]
        if in_range:
            near = in_range[0]
            dist, kind = near["dist"], near["kind"]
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
        return {"ok": True, "reason": "OK", "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "risk": dist, "rr": abs(tp2 - entry) / dist, "sl_pct": dist / entry * 100.0,
                "anchor_kind": kind, "anchor_level": near["level"]}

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
        """Purane tuple format ke liye: (sl, tp1, tp2, tp3, risk, rr) ya skip par None."""
        p = self.plan(asset, direction, entry, atr)
        if not p["ok"]:
            return None
        return p["sl"], p["tp1"], p["tp2"], p["tp3"], p["risk"], p["rr"]

    def targets_text(self) -> str:
        return (f"TP1 {_cfg(self.cfg, 'TP1_PCT'):.2f}% (50%) | TP2 {_cfg(self.cfg, 'TP2_PCT'):.2f}% (30% + profit lock) | "
                f"TP3 {_cfg(self.cfg, 'TP3_PCT'):.2f}% (20% runner)")
