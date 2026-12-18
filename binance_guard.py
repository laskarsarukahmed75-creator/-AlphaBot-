"""
Binance REST ke liye SAJHA circuit breaker.

Kisi bhi Binance REST par 418 (IP ban) ya 429 (rate limit) milte hi SAARI Binance REST calls pause ho jati hain
(bina network call ke), taaki ban ke dauran hum Binance ko chhoote na rahein (isse ban lamba hota hai).
Ruk-ne ke baad sirf EK probe request jati hai; fail hui to rok pehle se lambi (1h, 2h, 4h ... max 12h).

Use:  from binance_guard import binance_get
      r = binance_get(url, session=self.session, params=..., timeout=5)   # ya session=None -> requests.get
Rok khuli ho to r.status_code == 418 aur r.circuit_open == True wala fake response milta hai
(purane `if r.status_code == 200` wale code ke liye safe).
"""
import logging
import threading
import time

import requests

log = logging.getLogger("binance_guard")

BASE_418 = 3600        # 418 = IP ban -> kam se kam 1 ghanta
BASE_429 = 300         # 429 = rate limit -> kam se kam 5 min
MAX_BLOCK = 12 * 3600


class _BlockedResponse:
    """Circuit khula hai - network call hui hi nahi."""
    status_code = 418
    text = "binance circuit open"
    headers = {}
    circuit_open = True

    def json(self):
        return {}

    def raise_for_status(self):
        raise requests.exceptions.HTTPError("binance circuit open")


class BinanceGuard:
    def __init__(self):
        self._lock = threading.Lock()
        self.blocked_until = 0.0
        self.strikes = 0
        self._probing = False
        self.last_status = None

    # ---- state ----
    def remaining(self):
        return max(0.0, self.blocked_until - time.time())

    def is_open(self):
        """True = abhi rok chalu hai (probe ka time bhi nahi aaya)."""
        return self.blocked_until > 0 and time.time() < self.blocked_until

    def allow(self):
        with self._lock:
            if self.blocked_until == 0:
                return True                      # closed
            if time.time() < self.blocked_until:
                return False                     # open
            if self._probing:
                return False                     # half-open: ek hi probe
            self._probing = True
            return True

    # ---- results ----
    def trip(self, status, retry_after=None):
        with self._lock:
            self.strikes += 1
            base = BASE_418 if status == 418 else BASE_429
            try:
                ra = float(retry_after) if retry_after is not None else 0.0
            except (TypeError, ValueError):
                ra = 0.0
            dur = min(MAX_BLOCK, max(ra, base * (2 ** (self.strikes - 1))))
            self.blocked_until = time.time() + dur
            self.last_status = status
            self._probing = False
            strikes = self.strikes
        log.warning(f"🚦 Binance REST circuit OPEN {int(dur // 60)} min (HTTP {status}, strike {strikes}) - "
                    f"sab Binance REST pause, Bybit/OKX fallback")

    def success(self):
        with self._lock:
            was_open = self.blocked_until > 0
            self.blocked_until = 0.0
            self.strikes = 0
            self._probing = False
        if was_open:
            log.info("🟢 Binance REST circuit CLOSED - Binance wapas theek")

    def neutral(self):
        with self._lock:
            self._probing = False

    def status(self):
        return {"open": self.is_open(), "remaining_sec": int(self.remaining()),
                "strikes": self.strikes, "last_status": self.last_status}


guard = BinanceGuard()


def binance_get(url, session=None, **kwargs):
    """requests.get / session.get ka wrapper. Exceptions pehle jaisi hi upar jaati hain."""
    if not guard.allow():
        return _BlockedResponse()
    getter = session.get if session is not None else requests.get
    try:
        r = getter(url, **kwargs)
    except Exception:
        guard.neutral()
        raise
    code = r.status_code
    if code in (418, 429):
        guard.trip(code, getattr(r, "headers", {}).get("Retry-After"))
    elif code == 200:
        guard.success()
    else:
        guard.neutral()
    return r
