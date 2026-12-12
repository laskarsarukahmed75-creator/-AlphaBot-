# =====================================================================
# confluence_gate.py - AlphaBot v12 Confluence Gate (entry + reversal)
# =====================================================================
# Kaam: koi bhi trade tabhi jab HTF Trend + Candle X-Ray + Volume Profile
#       + CVD + OI mein se kaafi confirmations ek saath mile.
#       CVD aur HTF (entry par) mandatory hain.
# Yeh module app.py ko import nahi karta (circular import nahi). Saare
# andar ke calls try/except mein hain: koi module toot jaye to us check ko
# "unavailable" (None) maana jata hai, bot crash nahi hota.
# =====================================================================
import logging
import threading
import time
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger("ConfluenceGate")

try:
    from volume_profile import VolumeProfileEngine
    HAS_VP = True
except Exception as _vp_err:  # pragma: no cover
    VolumeProfileEngine = None
    HAS_VP = False
    logger.error(f"volume_profile import failed: {_vp_err}")

try:
    from institutional_analyzer import InstitutionalAnalyzer
    HAS_INST = True
except Exception as _ia_err:  # pragma: no cover
    InstitutionalAnalyzer = None
    HAS_INST = False
    logger.error(f"institutional_analyzer import failed: {_ia_err}")


def _cfg(cfg: Any, name: str, default: Any) -> Any:
    return getattr(cfg, name, default) if cfg is not None else default


class OIVelocityAdapter:
    """InstitutionalAnalyzer ko OIFetcher jaisa interface (fetch / get_oi_velocity) deta hai,
    lekin data live BinanceFuturesStream se leta hai (extra thread / socket nahi)."""

    def __init__(self, futures, symbol: str):
        self.futures = futures
        self.sym = str(symbol).lower()

    def fetch(self) -> Optional[float]:
        try:
            v = float(self.futures.get_open_interest(self.sym))
            return v if v > 0 else None
        except Exception:
            return None

    def get_oi_velocity(self) -> float:
        """% change ~3 min (30s poll x 6). Kam history ho to sabse purani value se."""
        try:
            with self.futures.lock:
                hist = list(self.futures.oi_history.get(self.sym, []))
            if len(hist) < 2:
                return 0.0
            past = hist[-7] if len(hist) >= 7 else hist[0]
            if past <= 0:
                return 0.0
            return (hist[-1] - past) / past * 100.0
        except Exception:
            return 0.0


class ConfluenceGate:
    CHECK_ORDER = ("HTF", "XRAY", "VP", "CVD", "OI")

    def __init__(self, topology, futures_stream, xray=None, multi_oi=None, cfg: Any = None):
        self.topology = topology
        self.futures = futures_stream
        self.xray = xray
        self.multi_oi = multi_oi
        self.cfg = cfg
        self._inst: Dict[str, Any] = {}
        self._last: Dict[str, dict] = {}
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _emas(self, asset: str, tf: int) -> Optional[Tuple[float, float, float]]:
        candles = self.topology.get_completed(asset, tf)
        if len(candles) < 55:
            return None
        closes = [float(c["close"]) for c in candles[-150:]]
        e20 = self.topology._ema(closes, 20)
        e50 = self.topology._ema(closes, 50)
        if not e20 or not e50:
            return None
        return e20[-1], e50[-1], closes[-1]

    # ------------------------------------------------------------------
    # 1) HTF trend + chop filter
    # ------------------------------------------------------------------
    def _chk_htf(self, asset: str, d: str, price: float):
        em = self._emas(asset, 3600)
        if em is None:
            return None, "1h data kam"
        e20, e50, _ = em
        sep = (e20 - e50) / e50 if e50 else 0.0
        min_sep = float(_cfg(self.cfg, "HTF_MIN_EMA_SEP", 0.0005))
        if e20 > e50 and sep >= min_sep and price > e50:
            bias = "BULLISH"
        elif e20 < e50 and -sep >= min_sep and price < e50:
            bias = "BEARISH"
        else:
            bias = "NEUTRAL"
        adx = float(self.topology.get_adx(asset, 900, period=14) or 0.0)
        chop = adx < float(_cfg(self.cfg, "CHOP_ADX_MIN", 18.0))
        aligned = (d == "BUY" and bias == "BULLISH") or (d == "SELL" and bias == "BEARISH")
        ok = aligned and not chop
        why = "" if ok else (" CHOP" if chop else " NOT_ALIGNED")
        return ok, f"1h={bias} sep={sep * 100:.2f}% ADX15={adx:.1f}{why}"

    # ------------------------------------------------------------------
    # 2) Candle X-Ray (wick rejection / absorption / body-to-wick)
    # ------------------------------------------------------------------
    def _chk_xray(self, asset: str, d: str, price: float):
        if self.xray is None:
            return None, "X-Ray unavailable"
        em = self._emas(asset, 900)
        e20 = e50 = None
        if em is not None:
            e20, e50 = em[0], em[1]
        x = self.xray.examine(asset, tf=900, ema20=e20, ema50=e50)
        side = x.get("side", "NONE")
        conv = int(x.get("conviction", 0) or 0)
        trap = bool(x.get("is_trap", False))
        div = x.get("divergence", "NONE")
        opp_div = (d == "BUY" and div == "BEARISH_DIV") or (d == "SELL" and div == "BULLISH_DIV")
        min_conv = int(_cfg(self.cfg, "XRAY_MIN_CONVICTION", 40))
        ok = (side == d) and (conv >= min_conv or trap) and not opp_div
        detail = (f"{x.get('intent')} side={side} conv={conv} body={x.get('body_pct')} "
                  f"lw={x.get('lower_wick_pct')} uw={x.get('upper_wick_pct')} div={div}")
        return ok, detail

    # ------------------------------------------------------------------
    # 3) Volume Profile (POC / VAH / VAL)
    # ------------------------------------------------------------------
    def _chk_vp(self, asset: str, d: str, price: float):
        if not HAS_VP:
            return None, "volume_profile unavailable"
        c15 = self.topology.get_completed(asset, 900)[-96:]
        if len(c15) < 15:
            return None, "15m data kam"
        tol = float(_cfg(self.cfg, "VP_TOLERANCE", 0.003))
        setup = VolumeProfileEngine.evaluate_setup(c15, price, d, tolerance=tol)
        vp = setup.get("vp", {})
        poc = float(vp.get("poc", 0.0) or 0.0)
        vah = float(vp.get("vah", 0.0) or 0.0)
        val = float(vp.get("val", 0.0) or 0.0)
        if poc <= 0.0:
            return None, "VP data nahi"
        levels = f"POC={poc:.2f} VAH={vah:.2f} VAL={val:.2f}"
        if int(setup.get("total_score", 0)) > 0:
            return True, f"{','.join(setup.get('tags', []))} {levels}"
        if d == "BUY":
            into_res = vah > 0 and 0 <= (vah - price) / vah <= tol
            ok = price >= poc * (1 - tol) and not into_res
            note = "into-VAH" if into_res else ("above-POC" if price >= poc else "below-POC")
        else:
            into_sup = val > 0 and 0 <= (price - val) / val <= tol
            ok = price <= poc * (1 + tol) and not into_sup
            note = "into-VAL" if into_sup else ("below-POC" if price <= poc else "above-POC")
        return ok, f"{note} {levels}"

    # ------------------------------------------------------------------
    # 4) CVD (live taker flow) + divergence filter
    # ------------------------------------------------------------------
    def _chk_cvd(self, asset: str, d: str, price: float):
        f = self.futures
        sym = asset.lower()
        age = f.cvd_feed_age(sym)
        max_age = float(_cfg(self.cfg, "CVD_FEED_MAX_AGE_SECONDS", 120.0))
        if age > max_age:
            age_txt = "never" if age == float("inf") else f"{age:.0f}s"
            return False, f"CVD feed dead (last aggTrade {age_txt})"
        win_min = int(_cfg(self.cfg, "CVD_WINDOW_MINUTES", 15))
        w = f.get_flow_window(sym, minutes=win_min)
        if w["total"] <= 0:
            return False, "taker flow window empty"
        state = f.get_cvd_divergence(
            sym, minutes=win_min,
            min_price_move_pct=float(_cfg(self.cfg, "CVD_DIV_MIN_PRICE_MOVE_PCT", 0.05)),
            min_imbalance=float(_cfg(self.cfg, "CVD_DIV_MIN_IMBALANCE", 0.03)),
        )
        min_conf = float(_cfg(self.cfg, "CVD_CONFIRM_MIN_IMBALANCE", 0.01))
        imb = w["imbalance"]
        if d == "BUY":
            if state == "BEARISH_TRAP":
                ok = False
            else:
                ok = (imb >= min_conf) or state == "BULLISH_ABSORPTION"
        else:
            if state == "BULLISH_ABSORPTION":
                ok = False
            else:
                ok = (imb <= -min_conf) or state == "BEARISH_TRAP"
        return ok, (f"delta={w['delta']:+.1f} imb={imb * 100:+.1f}% px={w['price_chg_pct']:+.2f}% "
                    f"div={state} ({win_min}m)")

    # ------------------------------------------------------------------
    # 5) Open Interest (price x OI quadrant)
    # ------------------------------------------------------------------
    def _chk_oi(self, asset: str, d: str, price: float):
        f = self.futures
        sym = asset.lower()
        with f.lock:
            hist = list(f.oi_history.get(sym, []))
        if len(hist) < 3 or hist[0] <= 0:
            return None, "OI history kam"
        oi_chg = (hist[-1] - hist[0]) / hist[0] * 100.0
        win_min = max(3, int((len(hist) - 1) * 0.5))
        w = f.get_flow_window(sym, minutes=win_min)
        if w["bars"] < 2:
            return None, "price window kam"
        px = w["price_chg_pct"]
        if abs(oi_chg) < float(_cfg(self.cfg, "OI_MIN_CHANGE_PCT", 0.01)):
            return False, f"OI flat ({oi_chg:+.3f}%)"
        if d == "BUY":
            ok = px > 0 and oi_chg > 0
            tag = "LONG_BUILDUP" if ok else ("SHORT_COVER_WEAK" if px > 0 else "SHORT_BUILDUP")
        else:
            ok = px < 0 and oi_chg > 0
            tag = "SHORT_BUILDUP" if ok else ("LONG_FLUSH_WEAK" if px < 0 else "LONG_BUILDUP")
        extra = ""
        if self.multi_oi is not None:
            try:
                comp = self.multi_oi.fetch_composite_oi(asset)
                extra = f" ex={sum(1 for v in comp.values() if v is not None)}"
            except Exception:
                pass
        return ok, f"{tag} OI={oi_chg:+.3f}% px={px:+.2f}%{extra}"

    # ------------------------------------------------------------------
    # InstitutionalAnalyzer (absorption + CVD exhaustion + OI velocity)
    # ------------------------------------------------------------------
    def _inst_analyze(self, asset: str, price: float):
        if not HAS_INST:
            return None
        an = self._inst.get(asset)
        if an is None:
            an = InstitutionalAnalyzer(symbol=asset)
            an.set_oi_fetcher(OIVelocityAdapter(self.futures, asset))
            self._inst[asset] = an
        sym = asset.lower()
        f = self.futures
        win_min = int(_cfg(self.cfg, "CVD_WINDOW_MINUTES", 15))
        w = f.get_flow_window(sym, minutes=win_min)
        state = f.get_cvd_divergence(sym, minutes=win_min)
        slope = max(-1.0, min(1.0, w["imbalance"] * 5.0))
        adx = float(self.topology.get_adx(asset, 900, period=14) or 0.0)
        an.set_regime("STRONG_TREND" if adx >= 30 else ("GRADUAL_TREND" if adx >= 20 else "CHOP"))
        an.update_absorption_state({"imbalance_ratio_0_5": f.get_ob_imbalance(sym)})
        an.update_cvd_state({"cvd": f.get_cvd(sym), "cvd_slope": slope, "cvd_exhaustion": state != "NONE"})
        confirmed, score, details = an.analyze(price)
        return {"confirmed": bool(confirmed), "score": round(float(score), 1), "details": details}

    # ------------------------------------------------------------------
    # PUBLIC API
    # ------------------------------------------------------------------
    def check(self, asset: str, direction: str, price: float, mode: str = "entry") -> Dict[str, Any]:
        """mode='entry'   : HTF + CVD mandatory, CONFLUENCE_MIN_PASS (default 4/5).
           mode='reversal': CVD mandatory, CONFLUENCE_REVERSAL_MIN_PASS (default 3/5); HTF sirf vote."""
        d = str(direction or "").upper()
        if d not in ("BUY", "SELL"):
            return {"ok": False, "reason": f"bad direction {direction}", "summary": "CONF:bad-dir", "checks": {}}
        entry_mode = (mode == "entry")
        min_pass = int(_cfg(self.cfg, "CONFLUENCE_MIN_PASS", 4)) if entry_mode \
            else int(_cfg(self.cfg, "CONFLUENCE_REVERSAL_MIN_PASS", 3))
        fns = {"HTF": self._chk_htf, "XRAY": self._chk_xray, "VP": self._chk_vp,
               "CVD": self._chk_cvd, "OI": self._chk_oi}
        checks: Dict[str, dict] = {}
        for name in self.CHECK_ORDER:
            try:
                ok, detail = fns[name](asset, d, price)
            except Exception as e:
                ok, detail = None, f"error: {e}"
                logger.error(f"Confluence {name} error [{asset}]: {e}")
            checks[name] = {"ok": ok, "detail": detail}

        passed = sum(1 for c in checks.values() if c["ok"] is True)
        mandatory = []
        if bool(_cfg(self.cfg, "CVD_REQUIRED", True)):
            mandatory.append("CVD")
        if entry_mode:
            mandatory.append("HTF")
        mand_failed = [n for n in mandatory if checks[n]["ok"] is not True]
        ok = passed >= min_pass and not mand_failed

        inst = None
        try:
            inst = self._inst_analyze(asset, price)
        except Exception as e:
            logger.error(f"InstitutionalAnalyzer error [{asset}]: {e}")
        inst_reversal = bool(inst and inst["confirmed"])
        if (not ok) and (not entry_mode) and inst_reversal and checks["CVD"]["ok"] is True:
            ok = True

        marks = " ".join(f"{n}{'✓' if checks[n]['ok'] is True else ('?' if checks[n]['ok'] is None else '✗')}"
                         for n in self.CHECK_ORDER)
        summary = f"CONF {passed}/5 [{marks}]"
        if ok:
            reason = f"Confluence OK {passed}/5"
        else:
            failed = [f"{n}({checks[n]['detail']})" for n in self.CHECK_ORDER if checks[n]["ok"] is not True]
            need = f"need {min_pass}" + (f", mandatory failed: {','.join(mand_failed)}" if mand_failed else "")
            reason = f"Confluence {passed}/5 ({need}) | " + "; ".join(failed)
        res = {"ok": ok, "passed": passed, "required": min_pass, "mandatory_failed": mand_failed,
               "checks": checks, "inst": inst, "inst_reversal": inst_reversal,
               "summary": summary, "reason": reason, "mode": mode, "ts": time.time()}
        with self._lock:
            self._last[f"{asset}:{mode}"] = res
        return res

    def last(self, asset: str, mode: str = "entry") -> Optional[dict]:
        with self._lock:
            return self._last.get(f"{asset}:{mode}")
