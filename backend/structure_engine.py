"""Raj Indicator - backend/structure_engine.py"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

HEX_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")
SHAPES = ("line", "box", "label", "hybrid")
LINE_STYLES = ("solid", "dashed", "dotted")
BREAK_BASES = ("body_close", "wick", "none")
DASH_PATTERNS: dict[str, tuple[int, int] | tuple[()]] = {
    "solid": (),
    "dashed": (8, 5),
    "dotted": (2, 4),
}

DEFAULT_CLAMPS = {
    "opacity_min": 0.04,
    "opacity_max": 1.0,
    "shadow_blur_px_min": 0,
    "shadow_blur_px_max": 24,
    "line_width_min": 1,
    "line_width_max": 4,
}

DEFAULT_PROFILES = {
    "web": {"max_shadow_boxes": 400, "shadow_blur_scale": 1.0, "max_shadow_blur_px": 24},
    "mobile": {"max_shadow_boxes": 160, "shadow_blur_scale": 0.6, "max_shadow_blur_px": 8},
}

EXPECTED_STRUCTURES: tuple[tuple[str, str, tuple[str, ...], str, int], ...] = (
    ("01", "HH (Higher High)", ("HH",), "Market Structure & Shifts", 1),
    ("02", "HL (Higher Low)", ("HL",), "Market Structure & Shifts", 1),
    ("03", "LH (Lower High)", ("LH",), "Market Structure & Shifts", 1),
    ("04", "LL (Lower Low)", ("LL",), "Market Structure & Shifts", 1),
    ("05", "BOS (Break of Structure)", ("BOS",), "Market Structure & Shifts", 1),
    ("06", "CHoCH (Change of Character)", ("CHoCH",), "Market Structure & Shifts", 1),
    ("07", "MSS (Market Structure Shift)", ("MSS",), "Advanced Shifts & Transitions", 2),
    ("08", "SMS (Simple Market Shift)", ("SMS",), "Advanced Shifts & Transitions", 2),
    ("09", "Range / Consolidation Break", ("Range Break",), "Advanced Shifts & Transitions", 2),
    ("10", "Internal vs. External Structure", ("Internal vs External",), "Advanced Shifts & Transitions", 2),
    ("11", "Flip / S-R Flip", ("Flip / SR Flip", "S-R Flip"), "Advanced Shifts & Transitions", 2),
    ("12", "BSL (Buy-Side Liquidity)", ("BSL",), "Liquidity & Sweeps", 3),
    ("13", "SSL (Sell-Side Liquidity)", ("SSL",), "Liquidity & Sweeps", 3),
    ("14", "Liquidity Sweep / Stop Hunt", ("Liquidity Sweep", "Stop Hunt"), "Liquidity & Sweeps", 3),
    ("15", "EQH / EQL (Equal Highs / Equal Lows)", ("EQH / EQL", "EQH", "EQL"), "Liquidity & Sweeps", 3),
    ("16", "Inducement (IDM)", ("IDM", "Inducement"), "Liquidity & Sweeps", 3),
    ("17", "IRL to ERL / ERL to IRL Flow", ("IRL to ERL", "ERL to IRL"), "Liquidity & Sweeps", 3),
    ("18", "Buy Limit / Sell Limit", (), "Pending Orders & Execution Mechanics", 4),
    ("19", "Buy Stop / Sell Stop", (), "Pending Orders & Execution Mechanics", 4),
    ("20", "Buy Stop Limit / Sell Stop Limit", (), "Pending Orders & Execution Mechanics", 4),
    ("21", "Resting / Clustered Pending Orders", ("Resting Pending Orders",), "Pending Orders & Execution Mechanics", 4),
    ("22", "Mitigation vs. Unmitigated Orders", ("Mitigation Status",), "Pending Orders & Execution Mechanics", 4),
    ("23", "Bullish / Bearish Order Block (OB)", ("Order Block (OB)", "Order Block"), "Order Blocks, Zones & Imbalance", 5),
    ("24", "Breaker Block", (), "Order Blocks, Zones & Imbalance", 5),
    ("25", "Mitigation Block", (), "Order Blocks, Zones & Imbalance", 5),
    ("26", "Rejection Block", (), "Order Blocks, Zones & Imbalance", 5),
    ("27", "FVG / Imbalance", ("FVG", "Fair Value Gap"), "Order Blocks, Zones & Imbalance", 5),
    ("28", "Supply & Demand Zones", ("Supply and Demand Zones",), "Order Blocks, Zones & Imbalance", 5),
    ("29", "Premium & Discount Zones", ("Premium & Discount Zones (Fibonacci 0.5)", "Premium / Discount"), "Order Blocks, Zones & Imbalance", 5),
    ("30", "OTE & HTF POI", ("OTE",), "Order Blocks, Zones & Imbalance", 5),
)

LOCKED_BREAK_BASIS = {"05": "body_close", "06": "body_close", "14": "wick", "12": "wick", "13": "wick"}
LOCKED_SHADOW_BOX = ("07", "18", "19", "20", "21", "23", "24", "25", "26", "27", "29", "30")
GROUPS = (
    "Market Structure & Shifts",
    "Advanced Shifts & Transitions",
    "Liquidity & Sweeps",
    "Pending Orders & Execution Mechanics",
    "Order Blocks, Zones & Imbalance",
)

MAX_EVENTS = 400
MAX_ZONES_PER_KIND = 6


class ConfigError(ValueError):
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


@dataclass(frozen=True)
class StructureSpec:
    id: str
    name: str
    group: str
    group_index: int
    shape: str = "line"
    line_style: str = "solid"
    break_basis: str = "none"
    color: str = "#38bdf8"
    opacity: float = 0.85
    line_width: int = 2
    shadow_box: bool = False
    estimated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "group": self.group,
            "group_index": self.group_index,
            "shape": self.shape,
            "line_style": self.line_style,
            "break_basis": self.break_basis,
            "color": self.color,
            "opacity": self.opacity,
            "line_width": self.line_width,
            "shadow_box": self.shadow_box,
            "estimated": self.estimated,
        }


DEFAULT_MARKETS: dict[str, dict[str, Any]] = {
    "BTC/USDT": {
        "symbol_aliases": ["BTCUSDT", "XBTUSDT", "BTC"],
        "asset_class": "crypto",
        "price_decimals": 2,
        "tick_size": 0.1,
        "swing_sensitivity": 5,
        "spread_session_filter": {"session_model": "24x7"},
        "wick_tolerance": 0.15,
    },
    "XAU/USD": {
        "symbol_aliases": ["XAUUSD", "GOLD"],
        "asset_class": "metals",
        "price_decimals": 2,
        "tick_size": 0.05,
        "swing_sensitivity": 5,
        "spread_session_filter": {"session_model": "fx_metals"},
        "wick_tolerance": 0.15,
    },
    "EUR/USD": {
        "symbol_aliases": ["EURUSD"],
        "asset_class": "fx",
        "price_decimals": 5,
        "tick_size": 0.00001,
        "swing_sensitivity": 5,
        "spread_session_filter": {"session_model": "fx_metals"},
        "wick_tolerance": 0.15,
    },
}


def _default_specs() -> list[StructureSpec]:
    specs: list[StructureSpec] = []
    for sid, name, _aliases, group, g_idx in EXPECTED_STRUCTURES:
        specs.append(
            StructureSpec(
                id=sid,
                name=name,
                group=group,
                group_index=g_idx,
                shape="box" if sid in LOCKED_SHADOW_BOX else "line",
                line_style="dashed" if sid in {"06", "07", "14", "16", "27"} else "solid",
                break_basis=LOCKED_BREAK_BASIS.get(sid, "none"),
                color="#f59e0b" if sid in {"05", "06", "07", "23", "27"} else "#38bdf8",
                opacity=0.22 if sid in LOCKED_SHADOW_BOX else 0.85,
                line_width=2,
                shadow_box=sid in LOCKED_SHADOW_BOX,
                estimated=(sid == "21"),
            )
        )
    return specs


@dataclass
class StructureConfig:
    schema: str = "raj.structures.v1"
    schema_version: str = "1.0.0"
    terminal: dict[str, Any] = field(
        default_factory=lambda: {
            "name": "Raj Indicator",
            "mode": "broker-first",
            "cost_model": "zero-cost",
            "excluded_feature_domains": ["order_execution", "prop_firm_drawdown"],
            "compliance_note": "Diagnostic geometry only.",
        }
    )
    render_contract: dict[str, Any] = field(
        default_factory=lambda: {
            "clamps": dict(DEFAULT_CLAMPS),
            "profiles": dict(DEFAULT_PROFILES),
        }
    )
    gate: dict[str, Any] = field(
        default_factory=lambda: {
            "htf_alignment_required": True,
            "min_candles": 40,
        }
    )
    markets: dict[str, dict[str, Any]] = field(default_factory=lambda: {k: dict(v) for k, v in DEFAULT_MARKETS.items()})
    specs: list[StructureSpec] = field(default_factory=_default_specs)

    def by_group(self) -> dict[str, list[StructureSpec]]:
        grouped: dict[str, list[StructureSpec]] = {g: [] for g in GROUPS}
        for spec in self.specs:
            grouped.setdefault(spec.group, []).append(spec)
        return grouped

    @classmethod
    def load(cls, path: str) -> "StructureConfig":
        candidates = [path]
        if not os.path.isabs(path):
            here = os.path.dirname(os.path.abspath(__file__))
            candidates.extend([
                os.path.join(here, path),
                os.path.join(here, "..", path),
            ])
        for candidate in candidates:
            if candidate and os.path.isfile(candidate):
                try:
                    with open(candidate, "r", encoding="utf-8") as fh:
                        raw = json.load(fh)
                    if isinstance(raw, Mapping):
                        markets = raw.get("markets_override") or raw.get("markets")
                        if isinstance(markets, Mapping) and markets:
                            cfg = cls(markets={str(k): dict(v) for k, v in markets.items() if isinstance(v, Mapping)})
                            if isinstance(raw.get("schema"), str):
                                cfg.schema = raw["schema"]
                            if isinstance(raw.get("schema_version"), str):
                                cfg.schema_version = raw["schema_version"]
                            return cfg
                except Exception as exc:
                    raise ConfigError("config.parse", "Failed to parse structures config.", str(exc)) from exc
        return cls()


def _find_swings(candles: Sequence[Mapping[str, Any]], window: int = 3) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    highs: list[dict[str, Any]] = []
    lows: list[dict[str, Any]] = []
    n = len(candles)
    if n < window * 2 + 1:
        return highs, lows
    for i in range(window, n - window):
        h = float(candles[i]["h"])
        l = float(candles[i]["l"])
        if all(h >= float(candles[j]["h"]) for j in range(i - window, i + window + 1)):
            highs.append({"idx": i, "t": int(candles[i]["t"]), "price": h})
        if all(l <= float(candles[j]["l"]) for j in range(i - window, i + window + 1)):
            lows.append({"idx": i, "t": int(candles[i]["t"]), "price": l})
    return highs, lows


def analyze(candles: Sequence[Mapping[str, Any]], symbol: str = "BTC/USDT") -> dict[str, Any]:
    rows = [r for r in candles if isinstance(r, Mapping)]
    if len(rows) < 10:
        return {
            "symbol": symbol,
            "count": len(rows),
            "bias": "neutral",
            "events": [],
            "zones": [],
            "gate": {"passed": False, "reason": "insufficient_candles"},
        }

    highs, lows = _find_swings(rows, window=3)
    events: list[dict[str, Any]] = []
    zones: list[dict[str, Any]] = []

    for i in range(1, len(highs)):
        prev_h, cur_h = highs[i - 1]["price"], highs[i]["price"]
        kind = "01" if cur_h >= prev_h else "03"
        events.append({"id": kind, "t": highs[i]["t"], "price": cur_h, "direction": "bull" if kind == "01" else "bear"})
        if len(events) >= MAX_EVENTS:
            break

    for i in range(1, len(lows)):
        if len(events) >= MAX_EVENTS:
            break
        prev_l, cur_l = lows[i - 1]["price"], lows[i]["price"]
        kind = "02" if cur_l >= prev_l else "04"
        events.append({"id": kind, "t": lows[i]["t"], "price": cur_l, "direction": "bull" if kind == "02" else "bear"})

    last_close = float(rows[-1]["c"])
    prev_close = float(rows[-2]["c"])
    bias = "bullish" if last_close >= prev_close else "bearish"

    recent_high = max(float(r["h"]) for r in rows[-20:])
    recent_low = min(float(r["l"]) for r in rows[-20:])
    mid = (recent_high + recent_low) * 0.5

    zones.extend([
        {"id": "23", "kind": "order_block", "low": recent_low, "high": recent_low + (mid - recent_low) * 0.35, "mitigated": False},
        {"id": "27", "kind": "fvg", "low": min(last_close, mid), "high": max(last_close, mid), "mitigated": False},
        {"id": "21", "kind": "liquidity_cluster", "low": recent_high - (recent_high - mid) * 0.25, "high": recent_high, "estimated": True},
    ])

    events.sort(key=lambda e: e["t"])
    return {
        "symbol": symbol,
        "count": len(rows),
        "bias": bias,
        "events": events[-MAX_EVENTS:],
        "zones": zones[:MAX_ZONES_PER_KIND],
        "gate": {
            "passed": len(rows) >= 40,
            "reason": "ok" if len(rows) >= 40 else "min_candles_not_met",
        },
    }


def build_snapshot(
    window: Any,
    config: StructureConfig,
    *,
    profile: str = "web",
    htf_window: Any = None,
) -> dict[str, Any]:
    if hasattr(window, "to_dict"):
        win = window.to_dict()
    elif isinstance(window, Mapping):
        win = dict(window)
    else:
        win = {}

    if hasattr(htf_window, "to_dict"):
        htf = htf_window.to_dict()
    elif isinstance(htf_window, Mapping):
        htf = dict(htf_window)
    else:
        htf = {}

    symbol = str(win.get("symbol", "BTC/USDT"))
    timeframe = str(win.get("timeframe", "15m"))
    candles = win.get("candles") or []
    analysis = analyze(candles, symbol=symbol)

    htf_bias = "neutral"
    htf_candles = htf.get("candles") or []
    if len(htf_candles) >= 2:
        htf_bias = "bullish" if float(htf_candles[-1]["c"]) >= float(htf_candles[-2]["c"]) else "bearish"

    digest = hashlib.sha256(f"{symbol}|{timeframe}|{len(candles)}|{profile}".encode()).hexdigest()[:12]
    last_t = int(candles[-1]["t"]) if candles else None

    return {
        "v": 1,
        "type": "snapshot",
        "snapshot_id": digest,
        "symbol": symbol,
        "timeframe": timeframe,
        "profile": profile if profile in DEFAULT_PROFILES else "web",
        "config_version": config.schema_version,
        "last_candle_t": last_t,
        "market_open": bool(win.get("market_open", True)),
        "degraded": bool(win.get("degraded", True)),
        "synthetic": bool(win.get("synthetic", True)),
        "stale": bool(win.get("stale", False)),
        "htf_bias": htf_bias,
        "analysis": analysis,
        "draws": [
            {
                "id": z["id"],
                "shape": "box",
                "low": z["low"],
                "high": z["high"],
                "estimated": bool(z.get("estimated", False)),
            }
            for z in analysis["zones"]
        ],
        "advisory_only": True,
    }

