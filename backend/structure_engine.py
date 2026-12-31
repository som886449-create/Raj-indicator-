"""Raj Indicator - backend/structure_engine.py

Deterministic market-structure analysis for the Raj Indicator terminal.

Scope discipline (hard rules, enforced by tests):
  * No prop-firm, no funded-account, no drawdown-challenge, no profit-target
    logic anywhere in this module.
  * The engine is diagnostic only. It emits geometry, mitigation state and an
    alert-gate verdict. It never places, modifies or closes an order, and it
    never reads or implies a broker order book. Item 21 is an ESTIMATE derived
    from public price action and is always flagged ``estimated=True``.
  * Every detector is deterministic: same candles in -> same events out. No
    wall-clock, no randomness, no I/O below the config loader.

Pipeline:
    load_config(path)          strict validation of all 30 structure IDs
    analyze(candles, symbol)   swings -> structure -> liquidity -> zones
                               -> mitigation -> gate -> draw commands
    build_snapshot(...)        JSON-ready payload for HTTP + WebSocket
"""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

# --------------------------------------------------------------------------- #
# Contract constants (mirrors structures_config.json render_contract)
# --------------------------------------------------------------------------- #

HEX_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")

SHAPES = ("line", "box", "label", "hybrid")
LINE_STYLES = ("solid", "dashed", "dotted")
BREAK_BASES = ("body_close", "wick", "none")

DASH_PATTERNS: dict[str, tuple[int, int] | tuple[()]] = {"solid": (), "dashed": (8, 5), "dotted": (2, 4)}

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

#: id -> (shipped name, accepted alternate names, group, group_index)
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

#: items whose break confirmation is locked by the Step 1 contract
LOCKED_BREAK_BASIS = {"05": "body_close", "06": "body_close", "14": "wick", "12": "wick", "13": "wick"}
#: zone items that must render as shadow boxes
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


# --------------------------------------------------------------------------- #
# Errors
