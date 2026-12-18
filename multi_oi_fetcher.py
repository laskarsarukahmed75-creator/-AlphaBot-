import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Optional, Tuple
import requests
try:
    from binance_guard import binance_get                                  # Binance REST ki sajha rok
except Exception:                                                           # file na ho to bina rok ke chale
    def binance_get(url, session=None, **kwargs):
        return (session.get if session is not None else requests.get)(url, **kwargs)


class MultiExchangeOIFetcher:
    def __init__(self, cache_ttl: float = 20.0, timeout: float = 4.0):
        self.cache_ttl = cache_ttl
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "AlphaBot-Engine"})
        self._executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="oi_fetch")
        self._cache: Dict[Tuple[str, str], Tuple[float, Optional[float]]] = {}
        self._last_valid: Dict[Tuple[str, str], float] = {}

    def _get_cached(self, exchange: str, symbol: str) -> Tuple[bool, Optional[float]]:
        key = (exchange, symbol.upper())
        entry = self._cache.get(key)
        if entry and (time.monotonic() - entry[0]) < self.cache_ttl:
            return True, entry[1]
        return False, None

    def _set_cached(self, exchange: str, symbol: str, value: Optional[float]) -> Optional[float]:
        key = (exchange, symbol.upper())
        self._cache[key] = (time.monotonic(), value)
        if value is not None:
            self._last_valid[key] = value
            return value
        return self._last_valid.get(key)

    def get_binance_oi(self, symbol: str) -> Optional[float]:
        sym = symbol.upper()
        hit, val = self._get_cached("Binance", sym)
        if hit:
            return val
        try:
            url = "https://fapi.binance.com/fapi/v1/openInterest"
            res = binance_get(url, session=self.session, params={"symbol": sym}, timeout=self.timeout)
            if res.status_code == 200:
                data = res.json()
                raw_oi = data.get("openInterest") if isinstance(data, dict) else None
                if raw_oi is not None:
                    return self._set_cached("Binance", sym, float(raw_oi))
        except Exception as e:
            logging.debug(f"Binance OI skipped for {sym}: {e}")
        return self._set_cached("Binance", sym, None)

    def get_bybit_oi(self, symbol: str) -> Optional[float]:
        sym = symbol.upper()
        hit, val = self._get_cached("Bybit", sym)
        if hit:
            return val
        try:
            url = "https://api.bybit.com/v5/market/tickers"
            res = self.session.get(
                url,
                params={"category": "linear", "symbol": sym},
                timeout=self.timeout,
            )
            if res.status_code == 200:
                data = res.json()
                items = data.get("result", {}).get("list", []) if isinstance(data, dict) else []
                if items and isinstance(items[0], dict) and items[0].get("openInterest") is not None:
                    return self._set_cached("Bybit", sym, float(items[0]["openInterest"]))
        except Exception as e:
            logging.debug(f"Bybit OI skipped for {sym}: {e}")
        return self._set_cached("Bybit", sym, None)

    def get_okx_oi(self, symbol: str) -> Optional[float]:
        sym = symbol.upper()
        hit, val = self._get_cached("OKX", sym)
        if hit:
            return val
        try:
            base = sym.replace("USDT", "")
            okx_sym = f"{base}-USDT-SWAP"
            url = "https://www.okx.com/api/v5/public/open-interest"
            res = self.session.get(url, params={"instId": okx_sym}, timeout=self.timeout)
            if res.status_code == 200:
                data = res.json()
                items = data.get("data", []) if isinstance(data, dict) else []
                if items and isinstance(items[0], dict) and items[0].get("oi") is not None:
                    return self._set_cached("OKX", sym, float(items[0]["oi"]))
        except Exception as e:
            logging.debug(f"OKX OI skipped for {sym}: {e}")
        return self._set_cached("OKX", sym, None)

    def fetch_composite_oi(self, symbol: str) -> dict:
        """Fetches OI across exchanges using a reusable thread pool and short cache."""
        fut_binance = self._executor.submit(self.get_binance_oi, symbol)
        fut_bybit = self._executor.submit(self.get_bybit_oi, symbol)
        fut_okx = self._executor.submit(self.get_okx_oi, symbol)
        return {
            "Binance": fut_binance.result(),
            "Bybit": fut_bybit.result(),
            "OKX": fut_okx.result(),
        }

    def shutdown(self):
        self._executor.shutdown(wait=False)
        self.session.close()
