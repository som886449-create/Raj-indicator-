"""Raj Indicator - backend/data_feed.py"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import os
import random
import re
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

log = logging.getLogger("raj.data_feed")

TIMEFRAMES: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1H": 3600,
    "4H": 14400,
    "1D": 86400,
}

HTF_MAP: dict[str, str] = {
    "1m": "15m",
    "5m": "15m",
    "15m": "4H",
    "30m": "4H",
    "1H": "4H",
    "4H": "1D",
    "1D": "1D",
}

SYMBOL_RE = re.compile(r"^[A-Z0-9]{3,12}$")
_FINITE = math.isfinite
_SEPARATORS = re.compile(r"[\s/\\|:_-]+")

SYNTHETIC_SEED_PRICE: dict[str, float] = {
    "XAU/USD": 2350.00,
    "EUR/USD": 1.08500,
    "BTC/USDT": 64000.00,
}
SYNTHETIC_DEFAULT_PRICE = 100.0


def _fold(raw: str) -> str:
    return _SEPARATORS.sub("", str(raw).strip().upper())


def _num(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if _FINITE(out) else None


def _utc_now(now_s: float | None = None) -> datetime:
    return datetime.fromtimestamp(time.time() if now_s is None else now_s, tz=timezone.utc)


def _minutes(hhmm: str) -> int:
    try:
        h, m = hhmm.split(":")
        return int(h) * 60 + int(m)
    except Exception:
        return 0


class FeedError(RuntimeError):
    def __init__(self, code: str, message: str, detail: str | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.detail:
            out["detail"] = self.detail[:280]
        return out


class SymbolNotAllowed(FeedError):
    def __init__(self, symbol: str) -> None:
        super().__init__("symbol.not_allowed", "Symbol is not enabled for this terminal.", f"rejected={symbol[:24]!r}")
        self.symbol = symbol


class TimeframeNotAllowed(FeedError):
    def __init__(self, timeframe: str) -> None:
        super().__init__("timeframe.not_allowed", "Timeframe is not supported.", f"rejected={timeframe[:12]!r}")


class ProviderUnavailable(FeedError):
    def __init__(self, provider: str, reason: str) -> None:
        super().__init__("provider.unavailable", "Market data provider unavailable.", f"{provider}:{reason}")


class SymbolTable:
    def __init__(self, markets: Mapping[str, Mapping[str, Any]]) -> None:
        self._canonical: dict[str, str] = {}
        self._alias: dict[str, str] = {}
        for canonical, spec in markets.items():
            key = _fold(canonical)
            if not SYMBOL_RE.match(key):
                raise FeedError("symbol.bad_config", "Configured symbol is not well formed.", canonical[:24])
            self._canonical[key] = canonical
            self._alias[key] = canonical
            for alias in spec.get("symbol_aliases", []) or []:
                alias_key = _fold(alias)
                if alias_key:
                    self._alias[alias_key] = canonical

    @property
    def canonicals(self) -> tuple[str, ...]:
        return tuple(sorted(set(self._canonical.values())))

    def normalize(self, raw: str) -> str:
        if not isinstance(raw, str) or not raw.strip() or len(raw) > 32:
            raise SymbolNotAllowed(str(raw)[:24])
        key = _fold(raw)
        if not SYMBOL_RE.match(key):
            raise SymbolNotAllowed(raw)
        canonical = self._alias.get(key)
        if canonical is None:
            raise SymbolNotAllowed(raw)
        return canonical

    def provider_key(self, canonical: str) -> str:
        return _fold(canonical)


def resolve_timeframe(raw: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise TimeframeNotAllowed(str(raw)[:12])
    candidate = raw.strip()
    if candidate in TIMEFRAMES:
        return candidate
    low = candidate.lower()
    for label in TIMEFRAMES:
        if label.lower() == low:
            return label
    aliases = {
        "1d": "1D",
        "d1": "1D",
        "4h": "4H",
        "h4": "4H",
        "1h": "1H",
        "h1": "1H",
        "15min": "15m",
        "15": "15m",
        "5": "5m",
        "1": "1m",
        "30": "30m",
    }
    if low in aliases:
        return aliases[low]
    raise TimeframeNotAllowed(raw)


@dataclass(frozen=True)
class ValidationReport:
    candles: tuple[dict[str, Any], ...]
    dropped: int
    reasons: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return self.dropped == 0


def validate_candles(
    rows: Iterable[Mapping[str, Any]],
    *,
    max_bars: int = 600,
    now_ms: int | None = None,
    future_skew_ms: int = 120_000,
) -> ValidationReport:
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    accepted: list[dict[str, Any]] = []
    reasons: list[str] = []
    dropped = 0
    last_t = -1

    for row in rows or ():
        if not isinstance(row, Mapping):
            dropped += 1
            reasons.append("not_mapping")
            continue
        t = _num(row.get("t", row.get("time", row.get("timestamp"))))
        o = _num(row.get("o", row.get("open")))
        h = _num(row.get("h", row.get("high")))
        l = _num(row.get("l", row.get("low")))
        c = _num(row.get("c", row.get("close")))
        v = _num(row.get("v", row.get("volume", 0.0)))
        if None in (t, o, h, l, c) or v is None:
            dropped += 1
            reasons.append("non_finite")
            continue
        ti = int(t)
        if ti <= 0:
            dropped += 1
            reasons.append("bad_timestamp")
            continue
        if ti > now_ms + future_skew_ms:
            dropped += 1
            reasons.append("future_timestamp")
            continue
        if ti <= last_t:
            dropped += 1
            reasons.append("not_ascending")
            continue
        if h < l or o > h or o < l or c > h or c < l:
            dropped += 1
            reasons.append("ohlc_inconsistent")
            continue
        if h == l and v <= 0:
            dropped += 1
            reasons.append("dead_bar")
            continue
        accepted.append(
            {
                "t": ti,
                "o": float(o),
                "h": float(h),
                "l": float(l),
                "c": float(c),
                "v": float(max(v, 0.0)),
            }
        )
        last_t = ti

    if len(accepted) > max_bars:
        accepted = accepted[-max_bars:]
    return ValidationReport(tuple(accepted), dropped, tuple(sorted(set(reasons))))


def market_state(symbol: str, market_cfg: Mapping[str, Any], now_s: float | None = None) -> dict[str, Any]:
    now = _utc_now(now_s)
    session_cfg = market_cfg.get("spread_session_filter", {}) or {}
    model = str(session_cfg.get("session_model", "")).lower()
    if model == "24x7":
        return {"open": True, "session": "24x7", "blocked": None, "reason": None}

    weekday = now.weekday()
    minutes = now.hour * 60 + now.minute
    if weekday == 5 or (weekday == 4 and minutes >= 21 * 60) or (weekday == 6 and minutes < 21 * 60):
        return {"open": False, "session": None, "blocked": None, "reason": "market_weekend"}

    for window in session_cfg.get("blocked_windows_utc", []) or []:
        start, end = _minutes(window.get("start", "00:00")), _minutes(window.get("end", "00:00"))
        inside = start <= minutes < end if start <= end else (minutes >= start or minutes < end)
        if inside:
            return {"open": False, "session": None, "blocked": window.get("reason", "blocked"), "reason": "session_blocked"}

    current = None
    for session in session_cfg.get("sessions_utc", []) or []:
        start, end = _minutes(session.get("start", "00:00")), _minutes(session.get("end", "00:00"))
        inside = start <= minutes < end if start <= end else (minutes >= start or minutes < end)
        if inside:
            current = session.get("name")
            break
    return {"open": True, "session": current, "blocked": None, "reason": None}


def evaluate_freshness(
    last_candle_open_ms: int | None,
    timeframe: str,
    state: Mapping[str, Any],
    *,
    now_s: float | None = None,
    stale_bar_multiple: int = 3,
    grace_s: int = 120,
) -> tuple[bool, str | None]:
    if last_candle_open_ms is None:
        return True, "no_data"
    if not state.get("open", True):
        return False, str(state.get("reason") or "market_closed")
    tf_s = TIMEFRAMES[resolve_timeframe(timeframe)]
    now = time.time() if now_s is None else now_s
    age = now - ((last_candle_open_ms / 1000.0) + tf_s)
    if age > tf_s * max(1, stale_bar_multiple) + grace_s:
        return True, "stale_feed"
    return False, None


@dataclass(frozen=True)
class CandleWindow:
    symbol: str
    timeframe: str
    candles: tuple[dict[str, Any], ...]
    source: str
    fetched_at_ms: int
    degraded: bool = False
    synthetic: bool = False
    stale: bool = False
    stale_reason: str | None = None
    market_open: bool = True
    session: str | None = None
    dropped_rows: int = 0
    fallback_chain: tuple[str, ...] = ()

    @property
    def last_t(self) -> int | None:
        return self.candles[-1]["t"] if self.candles else None

    def to_dict(self, limit: int | None = None) -> dict[str, Any]:
        rows = self.candles if limit is None else self.candles[-max(1, int(limit)):]
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "source": self.source,
            "degraded": self.degraded,
            "synthetic": self.synthetic,
            "stale": self.stale,
            "stale_reason": self.stale_reason,
            "market_open": self.market_open,
            "session": self.session,
            "fetched_at": self.fetched_at_ms,
            "dropped_rows": self.dropped_rows,
            "fallback_chain": list(self.fallback_chain),
            "candles": [dict(c) for c in rows],
        }


class CandleCache:
    def __init__(self, max_keys: int = 24, max_candles: int = 600) -> None:
        self.max_keys = max(1, int(max_keys))
        self.max_candles = max(60, int(max_candles))
        self._entries: "OrderedDict[tuple[str, str], deque]" = OrderedDict()
        self._meta: dict[tuple[str, str], dict[str, Any]] = {}
        self._lock = asyncio.Lock()

    def _key(self, symbol: str, timeframe: str) -> tuple[str, str]:
        return (symbol, resolve_timeframe(timeframe))

    def _touch(self, key: tuple[str, str]) -> deque:
        if key in self._entries:
            self._entries.move_to_end(key)
            return self._entries[key]
        if len(self._entries) >= self.max_keys:
            old_key, _ = self._entries.popitem(last=False)
            self._meta.pop(old_key, None)
            log.info("cache_evict key=%s", old_key)
        buf: deque = deque(maxlen=self.max_candles)
        self._entries[key] = buf
        return buf

    async def merge(
        self,
        symbol: str,
        timeframe: str,
        candles: Sequence[Mapping[str, Any]],
        meta: Mapping[str, Any],
    ) -> CandleWindow:
        key = self._key(symbol, timeframe)
        async with self._lock:
            buf = self._touch(key)
            by_t = {c["t"]: c for c in buf}
            for candle in candles:
                by_t[int(candle["t"])] = dict(candle)
            ordered = [by_t[t] for t in sorted(by_t)][-self.max_candles:]
            buf.clear()
            buf.extend(ordered)
            self._meta[key] = dict(meta)
            meta_out = self._meta[key]
            snapshot = tuple(dict(c) for c in buf)
        return CandleWindow(
            symbol=symbol,
            timeframe=resolve_timeframe(timeframe),
            candles=snapshot,
            source=str(meta_out.get("source", "unknown")),
            fetched_at_ms=int(meta_out.get("fetched_at_ms", int(time.time() * 1000))),
            degraded=bool(meta_out.get("degraded", False)),
            synthetic=bool(meta_out.get("synthetic", False)),
            stale=bool(meta_out.get("stale", False)),
            stale_reason=meta_out.get("stale_reason"),
            market_open=bool(meta_out.get("market_open", True)),
            session=meta_out.get("session"),
            dropped_rows=int(meta_out.get("dropped_rows", 0)),
            fallback_chain=tuple(meta_out.get("fallback_chain", ())),
        )

    async def peek(self, symbol: str, timeframe: str) -> CandleWindow | None:
        key = self._key(symbol, timeframe)
        async with self._lock:
            buf = self._entries.get(key)
            if not buf:
                return None
            meta_out = dict(self._meta.get(key, {}))
            snapshot = tuple(dict(c) for c in buf)
        return CandleWindow(
            symbol=symbol,
            timeframe=resolve_timeframe(timeframe),
            candles=snapshot,
            source=str(meta_out.get("source", "cache")),
            fetched_at_ms=int(meta_out.get("fetched_at_ms", 0)),
            degraded=True,
            synthetic=bool(meta_out.get("synthetic", False)),
            stale=True,
            stale_reason="cache_only",
            market_open=bool(meta_out.get("market_open", True)),
            session=meta_out.get("session"),
            dropped_rows=0,
            fallback_chain=tuple(meta_out.get("fallback_chain", ())),
        )

    def stats(self) -> dict[str, Any]:
        return {
            "keys": len(self._entries),
            "max_keys": self.max_keys,
            "candles_cached": sum(len(b) for b in self._entries.values()),
            "max_candles_per_key": self.max_candles,
        }


def synthetic_candles(
    symbol: str,
    timeframe: str,
    limit: int = 300,
    *,
    anchor_ms: int | None = None,
    fixed_clock: bool = False,
) -> list[dict[str, Any]]:
    tf_s = TIMEFRAMES[resolve_timeframe(timeframe)]
    step_ms = tf_s * 1000
    if anchor_ms is None:
        anchor_ms = 1_700_000_000_000 if fixed_clock else (int(time.time() * 1000) // step_ms * step_ms)
    anchor_ms = int(anchor_ms) // step_ms * step_ms

    seed = int.from_bytes(hashlib.sha256(f"{symbol}|{timeframe}".encode()).digest()[:8], "big")
    rng = random.Random(seed)
    price = SYNTHETIC_SEED_PRICE.get(symbol, SYNTHETIC_DEFAULT_PRICE)
    vol = max(price * 0.0009, 1e-6) * (1.0 + tf_s / 3600.0)

    out: list[dict[str, Any]] = []
    t = anchor_ms - step_ms * (limit - 1)
    for i in range(limit):
        drift = math.sin(i / 9.0) * vol * 0.35
        o = price
        c = max(o + rng.gauss(drift, vol), o * 0.5)
        span = abs(c - o) + abs(rng.gauss(0, vol * 0.6))
        h = max(o, c) + span * rng.random() * 0.6
        l = max(min(o, c) - span * rng.random() * 0.6, 1e-9)
        v = max(10.0, abs(rng.gauss(100.0, 35.0)))
        out.append({"t": int(t), "o": float(o), "h": float(h), "l": float(l), "c": float(c), "v": float(v)})
        price = c
        t += step_ms
    return out


class FeedOrchestrator:
    def __init__(
        self,
        symbols: SymbolTable,
        markets: Mapping[str, Mapping[str, Any]],
        *,
        offline: bool = False,
        max_candles: int = 600,
        timeout_s: float = 8.0,
        stale_bar_multiple: int = 3,
        cache: CandleCache | None = None,
    ) -> None:
        self.symbols = symbols
        self.markets = dict(markets)
        self.offline = bool(offline or os.environ.get("RAJ_OFFLINE", "").strip().lower() in {"1", "true", "yes", "on"})
        self.max_candles = int(max_candles)
        self.timeout_s = float(timeout_s)
        self.stale_bar_multiple = int(stale_bar_multiple)
        self.cache = cache or CandleCache(max_candles=self.max_candles)
        self._client = None

    def status(self) -> dict[str, Any]:
        return {
            "offline": self.offline,
            "providers": ["binance", "cache", "synthetic"],
            "cache": self.cache.stats(),
        }

    async def _fetch_binance_klines(self, canonical: str, tf: str, limit: int) -> list[dict[str, Any]] | None:
        if self.offline or canonical != "BTC/USDT":
            return None
        interval_map = {"1m": "1m", "5m": "5m", "15m": "15m", "30m": "30m", "1H": "1h", "4H": "4h", "1D": "1d"}
        interval = interval_map.get(tf)
        if not interval:
            return None
        try:
            import httpx
        except ImportError:
            return None
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout_s)
        url = "https://api.binance.com/api/v3/klines"
        params = {"symbol": "BTCUSDT", "interval": interval, "limit": min(max(limit, 50), 1000)}
        resp = await self._client.get(url, params=params)
        resp.raise_for_status()
        raw = resp.json()
        if not isinstance(raw, list):
            return None
        return [
            {"t": int(r[0]), "o": float(r[1]), "h": float(r[2]), "l": float(r[3]), "c": float(r[4]), "v": float(r[5])}
            for r in raw
            if isinstance(r, list) and len(r) >= 6
        ]

    async def get(self, symbol: str, timeframe: str, limit: int | None = None) -> CandleWindow:
        canonical = self.symbols.normalize(symbol)
        tf = resolve_timeframe(timeframe)
        bars = min(int(limit) if limit else self.max_candles, self.max_candles)
        market_cfg = self.markets.get(canonical, {})
        state = market_state(canonical, market_cfg)
        now_ms = int(time.time() * 1000)

        chain: list[str] = []
        rows: list[dict[str, Any]] | None = None
        source = "synthetic"
        synthetic = True
        degraded = True

        if not self.offline:
            chain.append("binance")
            try:
                fetched = await self._fetch_binance_klines(canonical, tf, bars)
                if fetched:
                    rows = fetched
                    source = "binance"
                    synthetic = False
                    degraded = False
            except Exception as exc:
                log.warning("feed_fetch_failed symbol=%s tf=%s err=%s", canonical, tf, type(exc).__name__)

        if rows is None:
            cached = await self.cache.peek(canonical, tf)
            if cached and cached.candles:
                chain.append("cache")
                stale, reason = evaluate_freshness(
                    cached.candles[-1]["t"],
                    tf,
                    state,
                    stale_bar_multiple=self.stale_bar_multiple,
                )
                return CandleWindow(
                    symbol=canonical,
                    timeframe=tf,
                    candles=cached.candles[-bars:],
                    source=cached.source,
                    fetched_at_ms=cached.fetched_at_ms,
                    degraded=True,
                    synthetic=cached.synthetic,
                    stale=stale,
                    stale_reason=reason or "cache_fallback",
                    market_open=bool(state.get("open", True)),
                    session=state.get("session"),
                    dropped_rows=0,
                    fallback_chain=tuple(chain),
                )
            chain.append("synthetic")
            rows = synthetic_candles(canonical, tf, limit=bars)

        report = validate_candles(rows, max_bars=self.max_candles, now_ms=now_ms)
        valid_rows = list(report.candles) if report.candles else synthetic_candles(canonical, tf, limit=bars)
        last_t = valid_rows[-1]["t"] if valid_rows else None
        stale, reason = evaluate_freshness(last_t, tf, state, stale_bar_multiple=self.stale_bar_multiple)
                window = await self.cache.merge(
            canonical,
            tf,
            valid_rows,
            {
                "source": source,
                "fetched_at_ms": now_ms,
                "degraded": degraded or stale,
                "synthetic": synthetic,
                "stale": stale,
                "stale_reason": reason,
                "market_open": bool(state.get("open", True)),
                "session": state.get("session"),
                "dropped_rows": report.dropped,
                "fallback_chain": tuple(chain),
            },
        )
        if len(window.candles) > bars:
            return CandleWindow(
                symbol=window.symbol,
                timeframe=window.timeframe,
                candles=window.candles[-bars:],
                source=window.source,
                fetched_at_ms=window.fetched_at_ms,
                degraded=window.degraded,
                synthetic=window.synthetic,
                stale=window.stale,
                stale_reason=window.stale_reason,
                market_open=window.market_open,
                session=window.session,
                dropped_rows=window.dropped_rows,
                fallback_chain=window.fallback_chain,
            )
        return window

    async def get_htf(self, symbol: str, timeframe: str, limit: int = 200) -> CandleWindow:
        htf = HTF_MAP.get(resolve_timeframe(timeframe), "4H")
        return await self.get(symbol, htf, limit=limit)

    async def aclose(self) -> None:
        client = self._client
        self._client = None
        if client is not None and hasattr(client, "aclose"):
            await client.aclose()

                
