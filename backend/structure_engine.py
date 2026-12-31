--- /dev/null
+++ b/backend/structure_engine.py
@@ -0,0 +1,1936 @@
+"""Raj Indicator - backend/structure_engine.py
+
+Deterministic market-structure analysis for the Raj Indicator terminal.
+
+Scope discipline (hard rules, enforced by tests):
+  * No prop-firm, no funded-account, no drawdown-challenge, no profit-target
+    logic anywhere in this module.
+  * The engine is diagnostic only. It emits geometry, mitigation state and an
+    alert-gate verdict. It never places, modifies or closes an order, and it
+    never reads or implies a broker order book. Item 21 is an ESTIMATE derived
+    from public price action and is always flagged ``estimated=True``.
+  * Every detector is deterministic: same candles in -> same events out. No
+    wall-clock, no randomness, no I/O below the config loader.
+
+Pipeline:
+    load_config(path)          strict validation of all 30 structure IDs
+    analyze(candles, symbol)   swings -> structure -> liquidity -> zones
+                               -> mitigation -> gate -> draw commands
+    build_snapshot(...)        JSON-ready payload for HTTP + WebSocket
+"""
+
+from __future__ import annotations
+
+import json
+import math
+import os
+import re
+from dataclasses import dataclass, field
+from typing import Any, Iterable, Mapping, Sequence
+
+# --------------------------------------------------------------------------- #
+# Contract constants (mirrors structures_config.json render_contract)
+# --------------------------------------------------------------------------- #
+
+HEX_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")
+
+SHAPES = ("line", "box", "label", "hybrid")
+LINE_STYLES = ("solid", "dashed", "dotted")
+BREAK_BASES = ("body_close", "wick", "none")
+
+DASH_PATTERNS: dict[str, tuple[int, int] | tuple[()]] = {"solid": (), "dashed": (8, 5), "dotted": (2, 4)}
+
+DEFAULT_CLAMPS = {
+    "opacity_min": 0.04,
+    "opacity_max": 1.0,
+    "shadow_blur_px_min": 0,
+    "shadow_blur_px_max": 24,
+    "line_width_min": 1,
+    "line_width_max": 4,
+}
+
+DEFAULT_PROFILES = {
+    "web": {"max_shadow_boxes": 400, "shadow_blur_scale": 1.0, "max_shadow_blur_px": 24},
+    "mobile": {"max_shadow_boxes": 160, "shadow_blur_scale": 0.6, "max_shadow_blur_px": 8},
+}
+
+#: id -> (shipped name, accepted alternate names, group, group_index)
+EXPECTED_STRUCTURES: tuple[tuple[str, str, tuple[str, ...], str, int], ...] = (
+    ("01", "HH (Higher High)", ("HH",), "Market Structure & Shifts", 1),
+    ("02", "HL (Higher Low)", ("HL",), "Market Structure & Shifts", 1),
+    ("03", "LH (Lower High)", ("LH",), "Market Structure & Shifts", 1),
+    ("04", "LL (Lower Low)", ("LL",), "Market Structure & Shifts", 1),
+    ("05", "BOS (Break of Structure)", ("BOS",), "Market Structure & Shifts", 1),
+    ("06", "CHoCH (Change of Character)", ("CHoCH",), "Market Structure & Shifts", 1),
+    ("07", "MSS (Market Structure Shift)", ("MSS",), "Advanced Shifts & Transitions", 2),
+    ("08", "SMS (Simple Market Shift)", ("SMS",), "Advanced Shifts & Transitions", 2),
+    ("09", "Range / Consolidation Break", ("Range Break",), "Advanced Shifts & Transitions", 2),
+    ("10", "Internal vs. External Structure", ("Internal vs External",), "Advanced Shifts & Transitions", 2),
+    ("11", "Flip / S-R Flip", ("Flip / SR Flip", "S-R Flip"), "Advanced Shifts & Transitions", 2),
+    ("12", "BSL (Buy-Side Liquidity)", ("BSL",), "Liquidity & Sweeps", 3),
+    ("13", "SSL (Sell-Side Liquidity)", ("SSL",), "Liquidity & Sweeps", 3),
+    ("14", "Liquidity Sweep / Stop Hunt", ("Liquidity Sweep", "Stop Hunt"), "Liquidity & Sweeps", 3),
+    ("15", "EQH / EQL (Equal Highs / Equal Lows)", ("EQH / EQL", "EQH", "EQL"), "Liquidity & Sweeps", 3),
+    ("16", "Inducement (IDM)", ("IDM", "Inducement"), "Liquidity & Sweeps", 3),
+    ("17", "IRL to ERL / ERL to IRL Flow", ("IRL to ERL", "ERL to IRL"), "Liquidity & Sweeps", 3),
+    ("18", "Buy Limit / Sell Limit", (), "Pending Orders & Execution Mechanics", 4),
+    ("19", "Buy Stop / Sell Stop", (), "Pending Orders & Execution Mechanics", 4),
+    ("20", "Buy Stop Limit / Sell Stop Limit", (), "Pending Orders & Execution Mechanics", 4),
+    ("21", "Resting / Clustered Pending Orders", ("Resting Pending Orders",), "Pending Orders & Execution Mechanics", 4),
+    ("22", "Mitigation vs. Unmitigated Orders", ("Mitigation Status",), "Pending Orders & Execution Mechanics", 4),
+    ("23", "Bullish / Bearish Order Block (OB)", ("Order Block (OB)", "Order Block"), "Order Blocks, Zones & Imbalance", 5),
+    ("24", "Breaker Block", (), "Order Blocks, Zones & Imbalance", 5),
+    ("25", "Mitigation Block", (), "Order Blocks, Zones & Imbalance", 5),
+    ("26", "Rejection Block", (), "Order Blocks, Zones & Imbalance", 5),
+    ("27", "FVG / Imbalance", ("FVG", "Fair Value Gap"), "Order Blocks, Zones & Imbalance", 5),
+    ("28", "Supply & Demand Zones", ("Supply and Demand Zones",), "Order Blocks, Zones & Imbalance", 5),
+    ("29", "Premium & Discount Zones", ("Premium & Discount Zones (Fibonacci 0.5)", "Premium / Discount"), "Order Blocks, Zones & Imbalance", 5),
+    ("30", "OTE & HTF POI", ("OTE",), "Order Blocks, Zones & Imbalance", 5),
+)
+
+#: items whose break confirmation is locked by the Step 1 contract
+LOCKED_BREAK_BASIS = {"05": "body_close", "06": "body_close", "14": "wick", "12": "wick", "13": "wick"}
+#: zone items that must render as shadow boxes
+LOCKED_SHADOW_BOX = ("07", "18", "19", "20", "21", "23", "24", "25", "26", "27", "29", "30")
+GROUPS = (
+    "Market Structure & Shifts",
+    "Advanced Shifts & Transitions",
+    "Liquidity & Sweeps",
+    "Pending Orders & Execution Mechanics",
+    "Order Blocks, Zones & Imbalance",
+)
+
+MAX_EVENTS = 400
+MAX_ZONES_PER_KIND = 6
+
+
+# --------------------------------------------------------------------------- #
+# Errors
+# --------------------------------------------------------------------------- #
+
+class ConfigError(RuntimeError):
+    """Raised when structures_config.json violates the Step 1 contract."""
+
+    def __init__(self, code: str, message: str, detail: str | None = None) -> None:
+        super().__init__(f"{code}: {message}")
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
+# --------------------------------------------------------------------------- #
+# Spec objects
+# --------------------------------------------------------------------------- #
+
+def _clamp(value: float, lo: float, hi: float) -> float:
+    return max(lo, min(hi, value))
+
+
+def _norm_text(text: str) -> str:
+    return re.sub(r"\s+", " ", str(text).strip().lower())
+
+
+@dataclass(frozen=True)
+class StructureSpec:
+    id: str
+    name: str
+    group: str
+    group_index: int
+    enabled: bool
+    shape: str
+    shadow_box: bool
+    shadow_blur_px: int
+    color: str
+    secondary_color: str
+    opacity: float
+    stroke_opacity: float
+    line_style: str
+    line_width: int
+    break_basis: str
+    alert_priority: int
+    allow_user_override: bool
+    z_index: int
+    placement: str
+    anchor: str
+    geometry: Mapping[str, Any]
+
+    def to_dict(self) -> dict[str, Any]:
+        return {
+            "id": self.id, "name": self.name, "group": self.group, "group_index": self.group_index,
+            "enabled": self.enabled, "shape": self.shape, "shadow_box": self.shadow_box,
+            "shadow_blur_px": self.shadow_blur_px, "color": self.color, "secondary_color": self.secondary_color,
+            "opacity": self.opacity, "stroke_opacity": self.stroke_opacity, "line_style": self.line_style,
+            "line_width": self.line_width, "break_basis": self.break_basis, "alert_priority": self.alert_priority,
+            "allow_user_override": self.allow_user_override, "z_index": self.z_index,
+            "placement": self.placement, "anchor": self.anchor,
+        }
+
+
+@dataclass(frozen=True)
+class MarketParams:
+    canonical: str
+    alias_applied: bool
+    price_decimals: int
+    tick_size: float
+    atr_period: int
+    atr_multiplier: float
+    fractal_left: int
+    fractal_right: int
+    min_swing_atr: float
+    equal_level_tolerance_atr: float
+    lookback_bars: int
+    min_swing_bars: int
+    max_spread: float
+    sessions: tuple[Mapping[str, Any], ...]
+    blocked_windows: tuple[Mapping[str, Any], ...]
+    session_model: str
+    news_blackout_minutes: int
+    wick_ratio_of_range: float
+    min_wick_price: float
+    sweep_confirm_bars: int
+    body_close_buffer_atr: float
+    body_close_buffer_price: float
+
+    def to_dict(self) -> dict[str, Any]:
+        return {
+            "canonical": self.canonical, "alias_applied": self.alias_applied,
+            "price_decimals": self.price_decimals, "tick_size": self.tick_size,
+            "atr_period": self.atr_period, "atr_multiplier": self.atr_multiplier,
+            "fractal_left": self.fractal_left, "fractal_right": self.fractal_right,
+            "min_swing_atr": self.min_swing_atr,
+            "equal_level_tolerance_atr": self.equal_level_tolerance_atr,
+            "wick_ratio_of_range": self.wick_ratio_of_range, "min_wick_price": self.min_wick_price,
+            "sweep_confirm_bars": self.sweep_confirm_bars,
+            "body_close_buffer_atr": self.body_close_buffer_atr,
+            "body_close_buffer_price": self.body_close_buffer_price,
+        }
+
+
+CONSERVATIVE_PARAMS = {
+    "price_decimals": 5, "tick_size": 0.00001, "lookback_bars": 6, "atr_period": 14, "atr_multiplier": 1.3,
+    "fractal_left": 3, "fractal_right": 3, "min_swing_atr": 0.8, "equal_level_tolerance_atr": 0.07,
+    "max_spread": 0.0, "sessions_utc": (), "blocked_windows_utc": (), "session_model": "",
+    "news_blackout_minutes": 15, "wick_ratio_of_range": 0.35, "min_wick_price": 0.0,
+    "sweep_confirm_bars": 1, "body_close_buffer_atr": 0.05, "body_close_buffer_price": 0.0,
+}
+
+
+# --------------------------------------------------------------------------- #
+# Config
+# --------------------------------------------------------------------------- #
+
+class StructureConfig:
+    """Validated, immutable view over structures_config.json."""
+
+    def __init__(self, raw: Mapping[str, Any]) -> None:
+        self.raw = dict(raw)
+        self.schema: str = str(raw.get("schema", ""))
+        self.schema_version: str = str(raw.get("schema_version", ""))
+        self.render_contract: Mapping[str, Any] = raw.get("render_contract", {}) or {}
+        self.markets: Mapping[str, Mapping[str, Any]] = raw.get("markets_override", {}) or {}
+        self.gate: Mapping[str, Any] = raw.get("confirmation_gate", {}) or {}
+        self.terminal: Mapping[str, Any] = raw.get("terminal", {}) or {}
+        self.specs: tuple[StructureSpec, ...] = ()
+        self._by_id: dict[str, StructureSpec] = {}
+        self._validate()
+        self.specs = tuple(
+            StructureSpec(
+                id=str(item["id"]),
+                name=str(item["name"]),
+                group=str(item["group"]),
+                group_index=int(item.get("group_index", 0)),
+                enabled=bool(item.get("enabled", True)),
+                shape=str(item["shape"]),
+                shadow_box=bool(item.get("shadow_box", False)),
+                shadow_blur_px=int(item.get("shadow_blur_px", 0)),
+                color=str(item["color"]),
+                secondary_color=str(item.get("secondary_color", item["color"])),
+                opacity=float(item["opacity"]),
+                stroke_opacity=float(item.get("stroke_opacity", 1.0)),
+                line_style=str(item["line_style"]),
+                line_width=int(item["line_width"]),
+                break_basis=str(item.get("break_basis", "none")),
+                alert_priority=int(item.get("alert_priority", 5)),
+                allow_user_override=bool(item.get("allow_user_override", True)),
+                z_index=int(item.get("z_index", 10)),
+                placement=str(item.get("placement", "")),
+                anchor=str(item.get("anchor", "")),
+                geometry=dict(item.get("geometry", {}) or {}),
+            )
+            for item in raw.get("structures", [])
+        )
+        self._by_id = {s.id: s for s in self.specs}
+
+    # -- construction ----------------------------------------------------- #
+
+    @classmethod
+    def load(cls, path: str | None = None) -> "StructureConfig":
+        resolved = path or os.environ.get("RAJ_CONFIG_PATH") or "structures_config.json"
+        try:
+            with open(resolved, "r", encoding="utf-8") as handle:
+                raw = json.load(handle)
+        except FileNotFoundError as exc:
+            raise ConfigError("config.io", "structures_config.json was not found.", resolved) from exc
+        except json.JSONDecodeError as exc:
+            raise ConfigError("config.json", "structures_config.json is not valid JSON.", f"line={exc.lineno}") from exc
+        except OSError as exc:
+            raise ConfigError("config.io", "structures_config.json could not be read.", type(exc).__name__) from exc
+        if not isinstance(raw, Mapping):
+            raise ConfigError("config.schema", "Config root must be a JSON object.")
+        return cls(raw)
+
+    # -- accessors -------------------------------------------------------- #
+
+    def spec(self, structure_id: str) -> StructureSpec | None:
+        return self._by_id.get(str(structure_id))
+
+    def by_group(self) -> dict[str, list[StructureSpec]]:
+        out: dict[str, list[StructureSpec]] = {g: [] for g in GROUPS}
+        for spec in self.specs:
+            out.setdefault(spec.group, []).append(spec)
+        return out
+
+    def params_for(self, symbol: str) -> MarketParams:
+        canonical = symbol
+        spec = self.markets.get(canonical)
+        alias_applied = True
+        if spec is None:
+            folded = symbol.replace("/", "").replace("-", "").replace("_", "").upper()
+            for name, candidate in self.markets.items():
+                aliases = {str(a).replace("/", "").replace("-", "").replace("_", "").upper() for a in candidate.get("symbol_aliases", [])}
+                if folded in aliases or name.replace("/", "").upper() == folded:
+                    canonical, spec, alias_applied = name, candidate, True
+                    break
+        if spec is None:
+            base = dict(CONSERVATIVE_PARAMS)
+            return MarketParams(
+                canonical=symbol, alias_applied=False,
+                price_decimals=base["price_decimals"], tick_size=base["tick_size"],
+                atr_period=base["atr_period"], atr_multiplier=base["atr_multiplier"],
+                fractal_left=base["fractal_left"], fractal_right=base["fractal_right"],
+                min_swing_atr=base["min_swing_atr"], equal_level_tolerance_atr=base["equal_level_tolerance_atr"],
+                lookback_bars=base["lookback_bars"], min_swing_bars=base["lookback_bars"],
+                max_spread=base["max_spread"], sessions=(), blocked_windows=(),
+                session_model=base["session_model"], news_blackout_minutes=base["news_blackout_minutes"],
+                wick_ratio_of_range=base["wick_ratio_of_range"], min_wick_price=base["min_wick_price"],
+                sweep_confirm_bars=base["sweep_confirm_bars"],
+                body_close_buffer_atr=base["body_close_buffer_atr"],
+                body_close_buffer_price=base["body_close_buffer_price"],
+            )
+        swing = spec.get("swing_sensitivity", {}) or {}
+        spread = spec.get("spread_session_filter", {}) or {}
+        wick = spec.get("wick_tolerance", {}) or {}
+        return MarketParams(
+            canonical=canonical,
+            alias_applied=alias_applied,
+            price_decimals=int(spec.get("price_decimals", 5)),
+            tick_size=float(spec.get("tick_size", 0.00001)),
+            atr_period=int(swing.get("atr_period", 14)),
+            atr_multiplier=float(swing.get("atr_multiplier", 1.3)),
+            fractal_left=int(swing.get("fractal_left", 3)),
+            fractal_right=int(swing.get("fractal_right", 3)),
+            min_swing_atr=float(swing.get("min_swing_atr", 0.8)),
+            equal_level_tolerance_atr=float(swing.get("equal_level_tolerance_atr", 0.07)),
+            lookback_bars=int(swing.get("lookback_bars", 6)),
+            min_swing_bars=int(swing.get("lookback_bars", 6)),
+            max_spread=float(spread.get("max_spread", 0.0)),
+            sessions=tuple(spread.get("sessions_utc", []) or ()),
+            blocked_windows=tuple(spread.get("blocked_windows_utc", []) or ()),
+            session_model=str(spread.get("session_model", "")),
+            news_blackout_minutes=int(spread.get("news_blackout_minutes", 15)),
+            wick_ratio_of_range=float(wick.get("wick_ratio_of_range", 0.35)),
+            min_wick_price=float(wick.get("min_wick_price", 0.0)),
+            sweep_confirm_bars=int(wick.get("sweep_confirm_bars", 1)),
+            body_close_buffer_atr=float(wick.get("body_close_buffer_atr", 0.05)),
+            body_close_buffer_price=float(wick.get("body_close_buffer_price", 0.0)),
+        )
+
+    def clamps(self) -> dict[str, float]:
+        raw = dict(DEFAULT_CLAMPS)
+        raw.update({k: float(v) for k, v in (self.render_contract.get("clamps", {}) or {}).items() if k in DEFAULT_CLAMPS})
+        return raw
+
+    def profile(self, name: str) -> dict[str, float]:
+        profiles = self.render_contract.get("profiles", {}) or {}
+        base = dict(DEFAULT_PROFILES.get("web", {}))
+        base.update(DEFAULT_PROFILES.get(name, {}))
+        merged = {**base, **{k: v for k, v in (profiles.get(name, {}) or {}).items() if k in base}}
+        return {
+            "max_shadow_boxes": int(merged["max_shadow_boxes"]),
+            "shadow_blur_scale": float(merged["shadow_blur_scale"]),
+            "max_shadow_blur_px": int(merged["max_shadow_blur_px"]),
+        }
+
+    # -- validation ------------------------------------------------------- #
+
+    def _validate(self) -> None:
+        if self.schema != "raj-indicator.structures.config":
+            raise ConfigError("config.schema", "Unexpected config schema.", self.schema[:60] or "missing")
+        if str(self.render_contract.get("contract")) != "renderConfigSpec":
+            raise ConfigError("config.render_contract", "render_contract.contract must be renderConfigSpec.")
+        if list(self.render_contract.get("shape_enum", [])) != list(SHAPES):
+            raise ConfigError("config.render_contract", "render_contract.shape_enum mismatch.")
+        if list(self.render_contract.get("line_style_enum", [])) != list(LINE_STYLES):
+            raise ConfigError("config.render_contract", "render_contract.line_style_enum mismatch.")
+        if list(self.render_contract.get("break_basis_enum", [])) != list(BREAK_BASES):
+            raise ConfigError("config.render_contract", "render_contract.break_basis_enum mismatch.")
+
+        structures = self.raw.get("structures")
+        if not isinstance(structures, list) or len(structures) != len(EXPECTED_STRUCTURES):
+            raise ConfigError(
+                "config.structure_count",
+                "structures must contain exactly 30 entries in the Step 1 order.",
+                f"got={len(structures) if isinstance(structures, list) else 'not_a_list'}",
+            )
+
+        seen: set[str] = set()
+        for index, (entry, expected) in enumerate(zip(structures, EXPECTED_STRUCTURES), start=1):
+            exp_id, exp_name, aliases, exp_group, exp_group_index = expected
+            if not isinstance(entry, Mapping):
+                raise ConfigError("config.structure_shape", "Structure entry must be an object.", f"index={index}")
+       
