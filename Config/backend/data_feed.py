--- /dev/null
+++ b/backend/data_feed.py
@@ -0,0 +1,992 @@
+"""Raj Indicator - backend/data_feed.py
+
+Zero-cost, broker-first candle ingestion for the Raj Indicator terminal.
+
+Design rules (zero-trust + zero-cost):
+  * Every symbol is normalised and whitelisted against ``markets_override`` in
+    structures_config.json. No free-form symbol ever reaches a URL.
+  * Every candle payload is validated (finite, ordered, OHLC-consistent) before
+    it can touch the cache or the structure engine. Malformed rows are dropped,
+    never repaired.
+  * Providers are optional. If a provider is rate-limited, offline, or simply
+    not installed, the orchestrator degrades to cache, then to a DETERMINISTIC
+    synthetic series that is always flagged ``synthetic=True, degraded=True``.
+  * Nothing here places, modifies or closes an order, and nothing here reads a
+    broker order book. Item 21 (resting/clustered pending orders) is an
+    estimate derived from public price action only.
+  * Memory is bounded: rolling deques per (symbol, timeframe) and an LRU cap on
+    the number of cached keys, sized for a Render free-tier 512 MB instance.
+
+Public surface:
+    normalize_symbol() / resolve_timeframe() / validate_candles()
+    market_state() / evaluate_freshness()
+    CandleCache / CandleWindow
+    FeedOrchestrator.get() / .get_htf() / .status() / .aclose()
+    synthetic_candles()  (deterministic, used by tests and offline mode)
+"""
+
+from __future__ import annotations
+
+import asyncio
+import hashlib
+import logging
+import math
+import os
+import random
+import re
+import time
+from collections import OrderedDict, deque
+from dataclasses import dataclass, field
+from datetime import datetime, timezone
+from typing import Any, Awaitable, Callable, Iterable, Mapping, Protocol, Sequence
+
+log = logging.getLogger("raj.data_feed")
+
+# --------------------------------------------------------------------------- #
+# Constants
+# --------------------------------------------------------------------------- #
+
+#: timeframe label -> seconds per bar
+TIMEFRAMES: dict[str, int] = {
+    "1m": 60,
+    "5m": 300,
+    "15m": 900,
+    "30m": 1800,
+    "1H": 3600,
+    "4H": 14400,
+    "1D": 86400,
+}
+
+#: timeframe -> higher timeframe used for HTF bias (confirmation_gate stage 1)
+HTF_MAP: dict[str, str] = {
+    "1m": "15m",
+    "5m": "15m",
+    "15m": "4H",
+    "30m": "4H",
+    "1H": "4H",
+    "4H": "1D",
+    "1D": "1D",
+}
+
+SYMBOL_RE = re.compile(r"^[A-Z0-9]{3,12}$")
+_FINITE = math.isfinite
+
+#: tick/quote seeds for the synthetic fallback (deterministic, not market data)
+SYNTHETIC_SEED_PRICE: dict[str, float] = {
+    "XAU/USD": 2350.00,
+    "EUR/USD": 1.08500,
+    "BTC/USDT": 64000.00,
+}
+SYNTHETIC_DEFAULT_PRICE = 100.0
+
+
+class FeedError(RuntimeError):
+    """Base class for feed failures. Never contains secrets or URLs with keys."""
+
+    def __init__(self, code: str, message: str, detail: str | None = None) -> None:
+        super().__init__(message)
+        self.code = code
+        self.message = message
+        self.detail = detail
+
+    def to_dict(self) -> dict[str, Any]:
+        out: dict[str, Any] = {"code": self.code, "message": self.message}
+        if self.detail:
+            out["detail"] = self.detail[:280]
+        return out
+
+
+class SymbolNotAllowed(FeedError):
+    def __init__(self, symbol: str) -> None:
+        super().__init__(
+            "symbol.not_allowed",
+            "Symbol is not enabled for this terminal.",
+            f"rejected={symbol[:24]!r}",
+        )
+        self.symbol = symbol
+
+
+class TimeframeNotAllowed(FeedError):
+    def __init__(self, timeframe: str) -> None:
+        super().__init__(
+            "timeframe.not_allowed",
+            "Timeframe is not supported.",
+            f"rejected={timeframe[:12]!r}",
+        )
+
+
+class ProviderUnavailable(FeedError):
+    def __init__(self, provider: str, reason: str) -> None:
+        super().__init__("provider.unavailable", "Market data provider unavailable.", f"{provider}:{reason}")
+
+
+# --------------------------------------------------------------------------- #
+# Symbol + timeframe normalisation
+# --------------------------------------------------------------------------- #
+
+_SEPARATORS = re.compile(r"[\s/\\|:_-]+")
+
+
+def _fold(raw: str) -> str:
+    """Uppercase, strip separators. Used only for comparison, never for URLs."""
+    return _SEPARATORS.sub("", str(raw).strip().upper())
+
+
+class SymbolTable:
+    """Canonical symbol whitelist built from markets_override.
+
+    Accepts ``XAU/USD``, ``xauusd``, ``GOLD``, ``XBT/USDT`` and returns the
+    canonical ``XAU/USD`` / ``BTC/USDT`` form. Anything outside the whitelist
+    raises :class:`SymbolNotAllowed`.
+    """
+
+    def __init__(self, markets: Mapping[str, Mapping[str, Any]]) -> None:
+        self._canonical: dict[str, str] = {}
+        self._alias: dict[str, str] = {}
+        for canonical, spec in markets.items():
+            key = _fold(canonical)
+            if not SYMBOL_RE.match(key):
+                raise FeedError("symbol.bad_config", "Configured symbol is not well formed.", canonical[:24])
+            self._canonical[key] = canonical
+            self._alias[key] = canonical
+            for alias in spec.get("symbol_aliases", []) or []:
+                alias_key = _fold(alias)
+                if alias_key:
+                    self._alias[alias_key] = canonical
+
+    @property
+    def canonicals(self) -> tuple[str, ...]:
+        return tuple(sorted(set(self._canonical.values())))
+
+    def normalize(self, raw: str) -> str:
+        if not isinstance(raw, str) or not raw.strip() or len(raw) > 32:
+            raise SymbolNotAllowed(str(raw)[:24])
+        key = _fold(raw)
+        if not SYMBOL_RE.match(key):
+            raise SymbolNotAllowed(raw)
+        canonical = self._alias.get(key)
+        if canonical is None:
+            raise SymbolNotAllowed(raw)
+        return canonical
+
+    def provider_key(self, canonical: str) -> str:
+        """Compact exchange ticker form (no separators), e.g. ``XAUUSD``."""
+        return _fold(canonical)
+
+
+def resolve_timeframe(raw: str) -> str:
+    """Case/format tolerant timeframe resolution -> canonical label."""
+    if not isinstance(raw, str) or not raw.strip():
+        raise TimeframeNotAllowed(str(raw)[:12])
+    candidate = raw.strip()
+    if candidate in TIMEFRAMES:
+        return candidate
+    low = candidate.lower()
+    for label in TIMEFRAMES:
+        if label.lower() == low:
+            return label
+    # 60 -> 1H, 240 -> 4H, 1d -> 1D, d1 -> 1D
+    aliases = {"1d": "1D", "d1": "1D", "4h": "4H", "h4": "4H", "1h": "1H", "h1": "1H",
+               "15min": "15m", "15": "15m", "5": "5m", "1": "1m", "30": "30m"}
+    if low in aliases:
+        return aliases[low]
+    raise TimeframeNotAllowed(raw)
+
+
+# --------------------------------------------------------------------------- #
+# Candle validation
+# --------------------------------------------------------------------------- #
+
+@dataclass(frozen=True)
+class ValidationReport:
+    candles: tuple[dict[str, Any], ...]
+    dropped: int
+    reasons: tuple[str, ...]
+
+    @property
+    def ok(self) -> bool:
+        return self.dropped == 0
+
+
+def _num(value: Any) -> float | None:
+    try:
+        out = float(value)
+    except (TypeError, ValueError):
+        return None
+    return out if _FINITE(out) else None
+
+
+def validate_candles(
+    rows: Iterable[Mapping[str, Any]],
+    *,
+    max_bars: int = 600,
+    now_ms: int | None = None,
+    future_skew_ms: int = 120_000,
+) -> ValidationReport:
+    """Strict OHLCV validation. Returns accepted candles in ascending time order.
+
+    Rejections: non-finite values, high < low, open/close outside [low, high],
+    non-positive or duplicated timestamps, timestamps far in the future, and
+    zero-range bars with zero volume (dead ticks). The last ``max_bars`` rows
+    are kept so memory stays bounded.
+    """
+    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
+    accepted: list[dict[str, Any]] = []
+    reasons: list[str] = []
+    dropped = 0
+    last_t = -1
+
+    for row in rows or ():
+        if not isinstance(row, Mapping):
+            dropped += 1
+            reasons.append("not_mapping")
+            continue
+        t = _num(row.get("t", row.get("time", row.get("timestamp"))))
+        o = _num(row.get("o", row.get("open")))
+        h = _num(row.get("h", row.get("high")))
+        l = _num(row.get("l", row.get("low")))
+        c = _num(row.get("c", row.get("close")))
+        v = _num(row.get("v", row.get("volume", 0.0)))
+        if None in (t, o, h, l, c) or v is None:
+            dropped += 1
+            reasons.append("non_finite")
+            continue
+        ti = int(t)
+        if ti <= 0:
+            dropped += 1
+            reasons.append("bad_timestamp")
+            continue
+        if ti > now_ms + future_skew_ms:
+            dropped += 1
+            reasons.append("future_timestamp")
+            continue
+        if ti <= last_t:
+            dropped += 1
+            reasons.append("not_ascending")
+            continue
+        if h < l or o > h or o < l or c > h or c < l:
+            dropped += 1
+            reasons.append("ohlc_inconsistent")
+            continue
+        if h == l and v <= 0:
+            dropped += 1
+            reasons.append("dead_bar")
+            continue
+        accepted.append({"t": ti, "o": float(o), "h": float(h), "l": float(l), "c": float(c), "v": float(max(v, 0.0))})
+        last_t = ti
+
+    if len(accepted) > max_bars:
+        accepted = accepted[-max_bars:]
+    return ValidationReport(tuple(accepted), dropped, tuple(sorted(set(reasons))))
+
+
+# --------------------------------------------------------------------------- #
+# Market calendar + freshness
+# --------------------------------------------------------------------------- #
+
+def _utc_now(now_s: float | None = None) -> datetime:
+    return datetime.fromtimestamp(time.time() if now_s is None else now_s, tz=timezone.utc)
+
+
+def _minutes(hhmm: str) -> int:
+    try:
+        h, m = hhmm.split(":")
+        return int(h) * 60 + int(m)
+    except Exception:  # pragma: no cover - config is validated upstream
+        return 0
+
+
+def market_state(symbol: str, market_cfg: Mapping[str, Any], now_s: float | None = None) -> dict[str, Any]:
+    """Return {'open', 'session', 'blocked', 'reason'} for a symbol right now.
+
+    FX/metals close over the weekend (Fri 21:00 UTC -> Sun 21:00 UTC) and have
+    provider rollover windows; crypto is 24x7. This only affects freshness
+    reporting and the gate's session filter - it never blocks rendering.
+    """
+    now = _utc_now(now_s)
+    session_cfg = market_cfg.get("spread_session_filter", {}) or {}
+    model = str(session_cfg.get("session_model", "")).lower()
+    if model == "24x7":
+        return {"open": True, "session": "24x7", "blocked": None, "reason": None}
+
+    weekday = now.weekday()  # 0=Mon .. 6=Sun
+    minutes = now.hour * 60 + now.minute
+    if weekday == 5 or (weekday == 4 and minutes >= 21 * 60) or (weekday == 6 and minutes < 21 * 60):
+        return {"open": False, "session": None, "blocked": None, "reason": "market_weekend"}
+
+    for window in session_cfg.get("blocked_windows_utc", []) or []:
+        start, end = _minutes(window.get("start", "00:00")), _minutes(window.get("end", "00:00"))
+        inside = start <= minutes < end if start <= end else (minutes >= start or minutes < end)
+        if inside:
+            return {"open": False, "session": None, "blocked": window.get("reason", "blocked"), "reason": "session_blocked"}
+
+    current = None
+    for session in session_cfg.get("sessions_utc", []) or []:
+        start, end = _minutes(session.get("start", "00:00")), _minutes(session.get("end", "00:00"))
+        inside = start <= minutes < end if start <= end else (minutes >= start or minutes < end)
+        if inside:
+            current = session.get("name")
+            break
+    return {"open": True, "session": current, "blocked": None, "reason": None}
+
+
+def evaluate_freshness(
+    last_candle_open_ms: int | None,
+    timeframe: str,
+    state: Mapping[str, Any],
+    *,
+    now_s: float | None = None,
+    stale_bar_multiple: int = 3,
+    grace_s: int = 120,
+) -> tuple[bool, str | None]:
+    """(stale, reason). Market-closed windows are never reported as stale."""
+    if last_candle_open_ms is None:
+        return True, "no_data"
+    if not state.get("open", True):
+        return False, str(state.get("reason") or "market_closed")
+    tf_s = TIMEFRAMES[resolve_timeframe(timeframe)]
+    now = time.time() if now_s is None else now_s
+    age = now - ((last_candle_open_ms / 1000.0) + tf_s)
+    if age > tf_s * max(1, stale_bar_multiple) + grace_s:
+        return True, "stale_feed"
+    return False, None
+
+
+# --------------------------------------------------------------------------- #
+# Candle window + cache
+# --------------------------------------------------------------------------- #
+
+@dataclass(frozen=True)
+class CandleWindow:
+    symbol: str
+    timeframe: str
+    candles: tuple[dict[str, Any], ...]
+    source: str
+    fetched_at_ms: int
+    degraded: bool = False
+    synthetic: bool = False
+    stale: bool = False
+    stale_reason: str | None = None
+    market_open: bool = True
+    session: str | None = None
+    dropped_rows: int = 0
+    fallback_chain: tuple[str, ...] = ()
+
+    @property
+    def last_t(self) -> int | None:
+        return self.candles[-1]["t"] if self.candles else None
+
+    def to_dict(self, limit: int | None = None) -> dict[str, Any]:
+        rows = self.candles if limit is None else self.candles[-max(1, int(limit)):]
+        return {
+            "symbol": self.symbol,
+            "timeframe": self.timeframe,
+            "source": self.source,
+            "degraded": self.degraded,
+            "synthetic": self.synthetic,
+            "stale": self.stale,
+            "stale_reason": self.stale_reason,
+            "market_open": self.market_open,
+            "session": self.session,
+            "fetched_at": self.fetched_at_ms,
+            "dropped_rows": self.dropped_rows,
+            "fallback_chain": list(self.fallback_chain),
+            "candles": [dict(c) for c in rows],
+        }
+
+
+class CandleCache:
+    """Bounded LRU of rolling deques. Memory-safe for Render free tier."""
+
+    def __init__(self, max_keys: int = 24, max_candles: int = 600) -> None:
+        self.max_keys = max(1, int(max_keys))
+        self.max_candles = max(60, int(max_candles))
+        self._entries: "OrderedDict[tuple[str, str], deque]" = OrderedDict()
+        self._meta: dict[tuple[str, str], dict[str, Any]] = {}
+        self._lock = asyncio.Lock()
+
+    def _key(self, symbol: str, timeframe: str) -> tuple[str, str]:
+        return (symbol, resolve_timeframe(timeframe))
+
+    def _touch(self, key: tuple[str, str]) -> deque:
+        if key in self._entries:
+            self._entries.move_to_end(key)
+            return self._entries[key]
+        if len(self._entries) >= self.max_keys:
+            old_key, _ = self._entries.popitem(last=False)
+            self._meta.pop(old_key, None)
+            log.info("cache_evict key=%s", old_key)
+        buf: deque = deque(maxlen=self.max_candles)
+        self._entries[key] = buf
+        return buf
+
+    async def merge(self, symbol: str, timeframe: str, candles: Sequence[Mapping[str, Any]], meta: Mapping[str, Any]) -> CandleWindow:
+        key = self._key(symbol, timeframe)
+        async with self._lock:
+            buf = self._touch(key)
+            by_t = {c["t"]: c for c in buf}
+            for candle in candles:
+                by_t[int(candle["t"])] = dict(candle)
+            ordered = [by_t[t] for t in sorted(by_t)][-self.max_candles:]
+            buf.clear()
+            buf.extend(ordered)
+            self._meta[key] = dict(meta)
+            meta_out = self._meta[key]
+            snapshot = tuple(dict(c) for c in buf)
+        return CandleWindow(
+            symbol=symbol,
+            timeframe=resolve_timeframe(timeframe),
+            candles=snapshot,
+            source=str(meta_out.get("source", "unknown")),
+            fetched_at_ms=int(meta_out.get("fetched_at_ms", int(time.time() * 1000))),
+            degraded=bool(meta_out.get("degraded", False)),
+            synthetic=bool(meta_out.get("synthetic", False)),
+            stale=bool(meta_out.get("stale", False)),
+            stale_reason=meta_out.get("stale_reason"),
+            market_open=bool(meta_out.get("market_open", True)),
+            session=meta_out.get("session"),
+            dropped_rows=int(meta_out.get("dropped_rows", 0)),
+            fallback_chain=tuple(meta_out.get("fallback_chain", ())),
+        )
+
+    async def peek(self, symbol: str, timeframe: str) -> CandleWindow | None:
+        key = self._key(symbol, timeframe)
+        async with self._lock:
+            buf = self._entries.get(key)
+            if not buf:
+                return None
+            meta_out = dict(self._meta.get(key, {}))
+            snapshot = tuple(dict(c) for c in buf)
+        return CandleWindow(
+            symbol=symbol,
+            timeframe=resolve_timeframe(timeframe),
+            candles=snapshot,
+            source=str(meta_out.get("source", "cache")),
+            fetched_at_ms=int(meta_out.get("fetched_at_ms", 0)),
+            degraded=True,
+            synthetic=bool(meta_out.get("synthetic", False)),
+            stale=True,
+            stale_reason="cache_only",
+            market_open=bool(meta_out.get("market_open", True)),
+            session=meta_out.get("session"),
+            dropped_rows=0,
+            fallback_chain=tuple(meta_out.get("fallback_chain", ())),
+        )
+
+    def stats(self) -> dict[str, Any]:
+        return {
+            "keys": len(self._entries),
+            "max_keys": self.max_keys,
+            "candles_cached": sum(len(b) for b in self._entries.values()),
+            "max_candles_per_key": self.max_candles,
+        }
+
+
+# --------------------------------------------------------------------------- #
+# Deterministic synthetic fallback
+# --------------------------------------------------------------------------- #
+
+def synthetic_candles(
+    symbol: str,
+    timeframe: str,
+    limit: int = 300,
+    *,
+    anchor_ms: int | None = None,
+    fixed_clock: bool = False,
+) -> list[dict[str, Any]]:
+    """Deterministic pseudo-market series used ONLY when no real feed exists.
+
+    Always surfaced with ``synthetic=True`` and ``degraded=True`` so the UI can
+    label it. Never presented as live market data. Deterministic for a given
+    (symbol, timeframe, anchor_ms) so tests are reproducible.
+    """
+    tf_s = TIMEFRAMES[resolve_timeframe(timeframe)]
+    step_ms = tf_s * 1000
+    if anchor_ms is None:
+        if fixed_clock:
+            anchor_ms = 1_700_000_000_000  # deterministic anchor for tests
+        else:
+            anchor_ms = int(time.time() * 1000) // step_ms * step_ms
+    anchor_ms = int(anchor_ms) // step_ms * step_ms
+
+    seed = int.from_bytes(hashlib.sha256(f"{symbol}|{timeframe}".encode()).digest()[:8], "big")
+    rng = random.Random(seed)
+    price = SYNTHETIC_SEED_PRICE.get(symbol, SYNTHETIC_DEFAULT_PRICE)
+    vol = max(price * 0.0009, 1e-6) * (1.0 + tf_s / 3600.0)
+
+    out: list[dict[str, Any]] = []
+    t = anchor_ms - step_ms * (limit - 1)
+    for i in range(limit):
+        drift = math.sin(i / 9.0) * vol * 0.35
+        o = price
+        c = max(o + rng.gauss(drift, vol), o * 0.5)
+        span = abs(c - o) + abs(rng.gauss(0, vol * 0.6))
+        h = max(o, c) + span * rng.random() * 0.6
+        l = max(min(o, c) - span * rng.random() * 0.6, 1e-9)
