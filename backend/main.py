"""Raj Indicator - backend/main.py

FastAPI gateway for the Raj Indicator terminal (broker-first, zero-cost).

Endpoints:
    GET  /api/health                 liveness + feed/cache status (never 500s on a bad feed)
    GET  /api/ready                  readiness; 503 when the config failed validation
    GET  /api/config                 validated structure catalogue (30 items, 5 groups)
    GET  /api/markets                markets_override summary + live session state
    GET  /api/candles                validated candles with provenance flags
    GET  /api/structures             events + mitigation + gate + draw commands
    WS   /ws/structures               hello, then a snapshot per closed candle

Security posture:
    * Symbol and timeframe are validated against a whitelist before any I/O.
    * Error responses use a fixed envelope; stack traces never leave the process.
    * CORS is opt-in through RAJ_CORS_ORIGINS (default: same-origin only).
    * Per-IP token-bucket rate limiting bounds abuse of the free tier.
    * No /__secvibe/* path is ever exposed; such requests get a flat 404.

This service only reads public market data and computes geometry. It has no
order-placement capability and no prop-firm / funded-account / drawdown logic.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Mapping

from fastapi import FastAPI, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from fastapi.middleware.cors import CORSMiddleware
from pathlib import Path
@app.get("/", response_class=HTMLResponse)
async def serve_terminal():
    for p in (Path("terminal.html"), Path(__file__).resolve().parent.parent / "terminal.html"):
        if p.is_file():
            return HTMLResponse(p.read_text(encoding="utf-8", errors="replace"))
    return HTMLResponse("<h3>RAJ INDICATOR Server Live</h3>")



from backend import data_feed
from backend.data_feed import (
    CandleWindow,
    FeedError,
    FeedOrchestrator,
    SymbolNotAllowed,
    SymbolTable,
    TimeframeNotAllowed,
    market_state,
    resolve_timeframe,
    validate_candles,
)
from backend.structure_engine import ConfigError, StructureConfig, analyze, build_snapshot

log = logging.getLogger("raj.main")

SERVICE_NAME = "raj-indicator"
SERVICE_VERSION = "1.0.0"


# --------------------------------------------------------------------------- #
# Settings
# --------------------------------------------------------------------------- #

def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        value = int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, value))


def _env_float(name: str, default: float, lo: float, hi: float) -> float:
    try:
        value = float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, value))


@dataclass(frozen=True)
class Settings:
    host: str
    port: int
    config_path: str
    offline: bool
    max_candles: int
    cache_keys: int
    poll_seconds: float
    ws_max_clients: int
    http_timeout_s: float
    stale_bar_multiple: int
    rate_limit_rpm: int
    cors_origins: tuple[str, ...]
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        origins = tuple(o.strip() for o in os.environ.get("RAJ_CORS_ORIGINS", "").split(",") if o.strip())
        return cls(
            host=os.environ.get("HOST", "0.0.0.0"),
            port=_env_int("PORT", 10000, 1, 65535),  # Render injects PORT
            config_path=os.environ.get("RAJ_CONFIG_PATH", "structures_config.json"),
            offline=os.environ.get("RAJ_OFFLINE", "0").strip().lower() in {"1", "true", "yes", "on"},
            max_candles=_env_int("RAJ_MAX_CANDLES", 600, 60, 1500),
            cache_keys=_env_int("RAJ_CACHE_KEYS", 24, 2, 200),
            poll_seconds=_env_float("RAJ_POLL_SECONDS", 15.0, 2.0, 300.0),
            ws_max_clients=_env_int("RAJ_WS_MAX_CLIENTS", 24, 1, 500),
            http_timeout_s=_env_float("RAJ_HTTP_TIMEOUT", 8.0, 1.0, 30.0),
            stale_bar_multiple=_env_int("RAJ_STALE_BAR_MULTIPLE", 3, 1, 50),
            rate_limit_rpm=_env_int("RAJ_RATE_LIMIT_RPM", 120, 10, 10000),
            cors_origins=origins,
            log_level=os.environ.get("RAJ_LOG_LEVEL", "INFO").upper(),
        )


# --------------------------------------------------------------------------- #
# Rate limiting
# --------------------------------------------------------------------------- #

class TokenBucketLimiter:
    """In-memory per-IP token bucket with bounded key count."""

    def __init__(self, per_minute: int, max_keys: int = 4096) -> None:
        self.capacity = float(max(1, per_minute))
        self.refill_per_s = self.capacity / 60.0
        self.max_keys = max_keys
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = asyncio.Lock()

    async def allow(self, key: str) -> tuple[bool, float]:
        async with self._lock:
            now = time.time()
            tokens, last = self._buckets.get(key, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - last) * self.refill_per_s)
            if len(self._buckets) > self.max_keys:
                cutoff = now - 300
                self._buckets = {k: v for k, v in self._buckets.items() if v[1] >= cutoff}
            if tokens < 1.0:
                self._buckets[key] = (tokens, now)
                return False, (1.0 - tokens) / self.refill_per_s
            self._buckets[key] = (tokens - 1.0, now)
            return True, 0.0


# --------------------------------------------------------------------------- #
# Application state
# --------------------------------------------------------------------------- #

@dataclass
class AppState:
    settings: Settings
    config: StructureConfig | None = None
    config_error: ConfigError | None = None
    feed: FeedOrchestrator | None = None
    symbols: SymbolTable | None = None
    limiter: TokenBucketLimiter | None = None
    started_at: float = field(default_factory=time.time)
    ws_clients: int = 0


def _error(code: str, message: str, status: int, detail: str | None = None) -> JSONResponse:
    body: dict[str, Any] = {"error": {"code": code, "message": message}}
    if detail:
        body["error"]["detail"] = detail[:280]
    return JSONResponse(status_code=status, content=body)


def _client_key(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for", "")
    if forwarded:
        return forwarded.split(",")[0].strip()[:64]
    return (request.client.host if request.client else "unknown")[:64]


# --------------------------------------------------------------------------- #
# Lifespan
# --------------------------------------------------------------------------- #

@contextlib.asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings.from_env()
    logging.basicConfig(level=getattr(logging, settings.log_level, logging.INFO),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    state = AppState(settings=settings, limiter=TokenBucketLimiter(settings.rate_limit_rpm))
    app.state.raj = state

    try:
        state.config = StructureConfig.load(settings.config_path)
        state.symbols = SymbolTable(state.config.markets)
        state.feed = FeedOrchestrator(
            state.symbols,
            state.config.markets,
            offline=settings.offline,
            max_candles=settings.max_candles,
            timeout_s=settings.http_timeout_s,
            stale_bar_multiple=settings.stale_bar_multiple,
            cache=data_feed.CandleCache(max_keys=settings.cache_keys, max_candles=settings.max_candles),
        )
        log.info("config_loaded structures=%d markets=%d offline=%s",
                 len(state.config.specs), len(state.config.markets), settings.offline)
    except ConfigError as exc:
        state.config_error = exc
        log.error("config_invalid code=%s detail=%s", exc.code, exc.detail or "-")
    except FeedError as exc:
        state.config_error = ConfigError("config.market", exc.message, exc.detail)
        log.error("symbol_table_invalid code=%s", exc.code)

    try:
        yield
    finally:
        if state.feed is not None:
            await state.feed.aclose()


app = FastAPI(
    title="Raj Indicator API",
    version=SERVICE_VERSION,
    description="Broker-first, zero-cost multi-market structure terminal. Diagnostic geometry only.",
    lifespan=lifespan,
    docs_url="/api/docs",
    redoc_url=None,
    openapi_url="/api/openapi.json",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=list(Settings.from_env().cors_origins) or [],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["content-type", "accept"],
)


@app.middleware("http")
async def guard_middleware(request: Request, call_next):
    path = request.url.path
    if path.startswith("/__secvibe"):
        return _error("not_found", "Not found.", 404)
    if request.method not in ("GET", "OPTIONS", "HEAD"):
        return _error("method_not_allowed", "Only GET is supported.", 405)
    state: AppState = request.app.state.raj
    if state.limiter is not None and path.startswith("/api/"):
        allowed, retry_after = await state.limiter.allow(_client_key(request))
        if not allowed:
            response = _error("rate_limited", "Too many requests.", 429)
            response.headers["Retry-After"] = str(max(1, int(retry_after)))
            return response
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = "default-src 'none'; frame-ancestors 'none'"
    return response


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    log.exception("unhandled_error path=%s", request.url.path)
    return _error("internal.error", "Internal error.", 500)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

def _state(request: Request) -> AppState:
    return request.app.state.raj


def _require_ready(state: AppState) -> JSONResponse | None:
    if state.config_error is not None or state.config is None or state.feed is None or state.symbols is None:
        detail = state.config_error.code if state.config_error else "config_unavailable"
        return _error("service.not_ready", "Configuration is not valid; structure analysis is disabled.", 503, detail)
    return None


def _parse_bool(raw: str | None) -> bool:
    return str(raw or "").strip().lower() in {"1", "true", "yes", "on"}


# --------------------------------------------------------------------------- #
# HTTP routes
# --------------------------------------------------------------------------- #

@app.get("/api/health")
async def health(request: Request) -> JSONResponse:
    """Liveness probe. Always 200 so Render keeps the service routable."""
    state = _state(request)
    try:
        feed_status = state.feed.status() if state.feed else {"offline": state.settings.offline, "providers": [], "cache": {}}
    except Exception:
        feed_status = {"offline": state.settings.offline, "providers": [], "cache": {}}
    body = {
        "status": "ok" if state.config_error is None else "degraded",
        "service": SERVICE_NAME,
        "version": SERVICE_VERSION,
        "config_ok": state.config_error is None,
        "config_error": state.config_error.to_dict() if state.config_error else None,
        "config_version": state.config.schema_version if state.config else None,
        "structures": len(state.config.specs) if state.config else 0,
        "markets": list(state.config.markets.keys()) if state.config else [],
        "offline": state.settings.offline,
        "uptime_s": round(time.time() - state.started_at, 1),
        "ws_clients": state.ws_clients,
        "feed": feed_status,
        "advisory_only": True,
    }
    return JSONResponse(status_code=200, content=body)




@app.get("/api/ready")
async def ready(request: Request) -> JSONResponse:
    state = _state(request)
    problem = _require_ready(state)
    if problem is not None:
        return problem
    return JSONResponse({"ready": True, "config_version": state.config.schema_version})  # type: ignore[union-attr]


@app.get("/api/config")
async def get_config(request: Request) -> JSONResponse:
    state = _state(request)
    problem = _require_ready(state)
    if problem is not None:
        return problem
    cfg = state.config
    assert cfg is not None
    groups: dict[str, list[dict[str, Any]]] = {}
    for name, specs in cfg.by_group().items():
        groups[name] = [spec.to_dict() for spec in specs]
    return JSONResponse({
        "schema": cfg.schema,
        "schema_version": cfg.schema_version,
        "terminal": {
            "name": cfg.terminal.get("name"),
            "mode": cfg.terminal.get("mode"),
            "cost_model": cfg.terminal.get("cost_model"),
            "excluded_feature_domains": cfg.terminal.get("excluded_feature_domains", []),
            "compliance_note": cfg.terminal.get("compliance_note"),
        },
        "render_contract": cfg.render_contract,
        "confirmation_gate": cfg.gate,
        "groups": groups,
        "structure_ids": [spec.id for spec in cfg.specs],
    })


@app.get("/api/markets")
async def get_markets(request: Request) -> JSONResponse:
    state = _state(request)
    problem = _require_ready(state)
    if problem is not None:
        return problem
    cfg = state.config
    assert cfg is not None
    out = []
    now = time.time()
    for canonical, spec in cfg.markets.items():
        out.append({
            "symbol": canonical,
            "aliases": list(spec.get("symbol_aliases", [])),
            "asset_class": spec.get("asset_class"),
            "price_decimals": spec.get("price_decimals"),
            "tick_size": spec.get("tick_size"),
            "swing_sensitivity": spec.get("swing_sensitivity"),
            "spread_session_filter": spec.get("spread_session_filter"),
            "wick_tolerance": spec.get("wick_tolerance"),
            "state": market_state(canonical, spec, now),
        })
    return JSONResponse({"markets": out})


@app.get("/api/candles")
async def get_candles(
    request: Request,
    symbol: str = Query(..., min_length=3, max_length=24),
    timeframe: str = Query("15m", min_length=1, max_length=6),
    limit: int = Query(0, ge=0, le=1500),
) -> JSONResponse:
    state = _state(request)
    problem = _require_ready(state)
    if problem is not None:
        return problem
    assert state.feed is not None
    try:
        window = await state.feed.get(symbol, timeframe, limit or None)
    except SymbolNotAllowed as exc:
        return _error(exc.code, exc.message, 400, exc.detail)
    except TimeframeNotAllowed as exc:
        return _error(exc.code, exc.message, 400, exc.detail)
    except FeedError as exc:
        return _error(exc.code, exc.message, 503, exc.detail)
    payload = window.to_dict()
    payload["advisory_only"] = True
    return JSONResponse(payload)


@app.get("/api/structures")
async def get_structures(
    request: Request,
    symbol: str = Query(..., min_length=3, max_length=24),
    timeframe: str = Query("15m", min_length=1, max_length=6),
    profile: str = Query("web", pattern="^(web|mobile)$"),
    limit: int = Query(0, ge=0, le=1500),
) -> JSONResponse:
    state = _state(request)
    problem = _require_ready(state)
    if problem is not None:
        return problem
    cfg = state.config
    assert cfg is not None and state.feed is not None
    try:
        window = await state.feed.get(symbol, timeframe, limit or None)
        htf = await state.feed.get_htf(symbol, timeframe, limit=200 if limit == 0 else min(limit, 200))
    except SymbolNotAllowed as exc:
        return _error(exc.code, exc.message, 400, exc.detail)
    except TimeframeNotAllowed as exc:
        return _error(exc.code, exc.message, 400, exc.detail)
    except FeedError as exc:
        return _error(exc.code, exc.message, 503, exc.detail)
    snapshot = build_snapshot(window.to_dict(), cfg, profile=profile, htf_window=htf.to_dict())
    return JSONResponse(snapshot)


# --------------------------------------------------------------------------- #
# WebSocket
# --------------------------------------------------------------------------- #

async def _send(ws: WebSocket, payload: Mapping[str, Any]) -> bool:
    try:
        await ws.send_json(dict(payload))
        return True
    except Exception:  # client gone or serialisation problem
        return False


@app.websocket("/ws/structures")
async def ws_structures(
    websocket: WebSocket,
    symbol: str = Query(..., min_length=3, max_length=24),
    timeframe: str = Query("15m", min_length=1, max_length=6),
    profile: str = Query("web", pattern="^(web|mobile)$"),
) -> None:
    state: AppState = websocket.app.state.raj
    await websocket.accept()

    if state.config is None or state.feed is None or state.symbols is None:
        await _send(websocket, {"v": 1, "type": "error", "error": {"code": "service.not_ready", "message": "Configuration invalid."}})
        await websocket.close(code=1011)
        return

    if state.ws_clients >= state.settings.ws_max_clients:
        await _send(websocket, {"v": 1, "type": "error", "error": {"code": "ws.capacity", "message": "Connection limit reached."}})
        await websocket.close(code=1013)
        return

    try:
        canonical = state.symbols.normalize(symbol)
        tf = resolve_timeframe(timeframe)
    except (SymbolNotAllowed, TimeframeNotAllowed) as exc:
        await _send(websocket, {"v": 1, "type": "error", "error": exc.to_dict()})
        await websocket.close(code=1008)
        return

    state.ws_clients += 1
    seq = 0
    last_sent_t: int | None = None
    try:
        seq += 1
        await _send(websocket, {
            "v": 1, "type": "hello", "seq": seq, "symbol": canonical, "timeframe": tf, "profile": profile,
            "config_version": state.config.schema_version,
            "poll_seconds": state.settings.poll_seconds,
            "advisory_only": True,
            "notice": "Diagnostic geometry only. No order placement. Item 21 is an estimated cluster, not a broker order book.",
        })

        idle_rounds = 0
        while True:
            try:
                window = await state.feed.get(canonical, tf)
                htf = await state.feed.get_htf(canonical, tf, limit=200)
            except FeedError as exc:
                seq += 1
                await _send(websocket, {"v": 1, "type": "error", "seq": seq, "error": exc.to_dict()})
                await asyncio.sleep(state.settings.poll_seconds)
                continue

            snapshot = build_snapshot(window.to_dict(), state.config, profile=profile, htf_window=htf.to_dict())
            current_t = snapshot.get("last_candle_t")
            if current_t != last_sent_t:
                seq += 1
                snapshot["seq"] = seq
                snapshot["ts"] = int(time.time() * 1000)
                await _send(websocket, snapshot)
                last_sent_t = current_t
                idle_rounds = 0
                if not window.market_open:
                    seq += 1
                    await _send(websocket, {"v": 1, "type": "gate", "seq": seq, "gate": snapshot["analysis"]["gate"]})
            else:
                idle_rounds += 1
                if idle_rounds >= 3:
                    seq += 1
                    if not await _send(websocket, {"v": 1, "type": "ping", "seq": seq, "ts": int(time.time() * 1000)}):
                        break
                    idle_rounds = 0
            await asyncio.sleep(state.settings.poll_seconds)
    except WebSocketDisconnect:
        pass
    finally:
        state.ws_clients = max(0, state.ws_clients - 1)
        with contextlib.suppress(Exception):
            await websocket.close()
@app.get("/", response_class=HTMLResponse)
async def serve_terminal() -> HTMLResponse:
    for p in (
        Path("terminal.html"),
        Path("app/src/main/assets/terminal.html"),
        Path("frontend/terminal.html"),
    ):
        if p.exists():
            return HTMLResponse(p.read_text(encoding="utf-8"))
    return HTMLResponse(
        "<h3>RAJ INDICATOR Server Live</h3>"
        "<p>Add terminal.html to repo root to open UI here.</p>"
        "<p><a href='/api/health'>/api/health</a> | <a href='/api/markets'>/api/markets</a></p>"
    )
