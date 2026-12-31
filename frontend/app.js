--- /dev/null
+++ b/frontend/app.js
@@ -0,0 +1,487 @@
+/* ==========================================================================
+   Raj Indicator - frontend application (classic script, no bundler)
+   --------------------------------------------------------------------------
+   Scope: broker-first, zero-cost multi-market structure terminal.
+   No accounts, no email/password login, no prop-firm, no funded-account and
+   no drawdown-challenge screens. The unlock gate is a local UX lock and is
+   NOT an authentication boundary: nothing is verified server-side and no
+   session token exists. The real trust boundary is the backend symbol
+   whitelist, which is fail-closed, and the fact that this app can never
+   place, modify or close an order.
+
+   Security posture
+   - All DOM text is written with textContent / createTextNode. No innerHTML
+     with dynamic data anywhere in this file.
+   - The unlock code is never stored in plaintext; only SHA-256(salt:code).
+   - Every color that reaches a canvas fill/stroke passes a strict
+     /^#[0-9a-fA-F]{6}$/ check, so a poisoned override cannot inject CSS.
+   - Every numeric override is clamped before use.
+   - localStorage / IndexedDB reads are wrapped and schema-checked; a
+     corrupted or foreign payload is discarded, never trusted.
+   ========================================================================== */
+
+(function () {
+  'use strict';
+
+  var RAJ = {};
+  var VERSION = '1.0.0';
+
+  /* ------------------------------------------------------------------ */
+  /* Constants                                                          */
+  /* ------------------------------------------------------------------ */
+
+  var TF_LIST = ['1m', '5m', '15m', '30m', '1H', '4H', '1D'];
+  var TF_SECONDS = {
+    '1m': 60, '5m': 300, '15m': 900, '30m': 1800,
+    '1H': 3600, '4H': 14400, '1D': 86400
+  };
+
+  // Unlock code SHA-256 of "raj-indicator-unlock-v1:<code>". The shipped
+  // code is RAJ. Only the digest is stored here, never the code.
+  var UNLOCK_SALT = 'raj-indicator-unlock-v1';
+  var UNLOCK_DIGEST = '743335f8dd438b8a7bcbab429263905676e7777054c12fe8fc03a6f0cda94c67';
+
+  var LS = {
+    settings: 'raj.v1.settings',
+    overrides: 'raj.v1.overrides',
+    unlock: 'raj.v1.unlock',
+    attempts: 'raj.v1.unlock.attempts',
+    news: 'raj.v1.news'
+  };
+
+  var LIMITS = {
+    opacityMin: 0.04,
+    opacityMax: 1.0,
+    lineWidthMin: 1,
+    lineWidthMax: 4,
+    blurMin: 0,
+    blurMax: 24,
+    priorityMin: 1,
+    priorityMax: 5,
+    maxBars: 1200,
+    maxSnapshotBytes: 240000,
+    maxImageBytes: 4 * 1024 * 1024,
+    maxGalleryItems: 24,
+    maxToastsPerSnapshot: 3,
+    wsBackoffBaseMs: 1000,
+    wsBackoffCapMs: 30000,
+    pollFallbackMs: 15000,
+    restTimeoutMs: 12000,
+    maxUnlockAttempts: 5,
+    unlockLockoutMs: 60000
+  };
+
+  var IMPACT_RANK = { low: 1, medium: 2, high: 3 };
+
+  // Minimal offline catalogue: guarantees the drawer always lists all 30
+  // structures even when the backend and the config file are unreachable.
+  // Colour/shape here are fallbacks only; the shipped config always wins.
+  var FALLBACK_STRUCTURES = [
+    ['01', 'HH (Higher High)', 1, '#00E676', 'label'],
+    ['02', 'HL (Higher Low)', 1, '#26A69A', 'label'],
+    ['03', 'LH (Lower High)', 1, '#EF5350', 'label'],
+    ['04', 'LL (Lower Low)', 1, '#FF1744', 'label'],
+    ['05', 'BOS (Break of Structure)', 1, '#00E676', 'hybrid'],
+    ['06', 'CHoCH (Change of Character)', 1, '#FFD740', 'hybrid'],
+    ['07', 'MSS (Market Structure Shift)', 2, '#FF9100', 'hybrid'],
+    ['08', 'SMS (Simple Market Shift)', 2, '#FFCC80', 'hybrid'],
+    ['09', 'Range / Consolidation Break', 2, '#90A4AE', 'hybrid'],
+    ['10', 'Internal vs. External Structure', 2, '#78909C', 'line'],
+    ['11', 'Flip / S-R Flip', 2, '#29B6F6', 'hybrid'],
+    ['12', 'BSL (Buy-Side Liquidity)', 3, '#00B0FF', 'line'],
+    ['13', 'SSL (Sell-Side Liquidity)', 3, '#FF6D00', 'line'],
+    ['14', 'Liquidity Sweep / Stop Hunt', 3, '#FF4081', 'hybrid'],
+    ['15', 'EQH / EQL', 3, '#E040FB', 'hybrid'],
+    ['16', 'Inducement (IDM)', 3, '#FFD54F', 'hybrid'],
+    ['17', 'IRL to ERL Flow', 3, '#80DEEA', 'line'],
+    ['18', 'Buy Limit / Sell Limit', 4, '#00E676', 'box'],
+    ['19', 'Buy Stop / Sell Stop', 4, '#FFC107', 'box'],
+    ['20', 'Buy Stop Limit / Sell Stop Limit', 4, '#FFAB00', 'box'],
+    ['21', 'Resting / Clustered Pending Orders', 4, '#B0BEC5', 'box'],
+    ['22', 'Mitigation vs. Unmitigated Orders', 4, '#ECEFF1', 'label'],
+    ['23', 'Bullish / Bearish Order Block', 5, '#00C853', 'box'],
+    ['24', 'Breaker Block', 5, '#AA00FF', 'box'],
+    ['25', 'Mitigation Block', 5, '#00BFA5', 'box'],
+    ['26', 'Rejection Block', 5, '#FF6E40', 'box'],
+    ['27', 'FVG / Imbalance', 5, '#FFD600', 'box'],
+    ['28', 'Supply & Demand Zones', 5, '#00E676', 'line'],
+    ['29', 'Premium & Discount Zones', 5, '#64B5F6', 'hybrid'],
+    ['30', 'OTE & HTF POI', 5, '#40C4FF', 'box']
+  ];
+
+  var GROUP_NAMES = {
+    1: 'Market Structure & Shifts',
+    2: 'Advanced Shifts & Transitions',
+    3: 'Liquidity & Sweeps',
+    4: 'Pending Orders & Execution Mechanics',
+    5: 'Order Blocks, Zones & Imbalance'
+  };
+
+  /* ------------------------------------------------------------------ */
+  /* Pure helpers (unit-testable, no DOM)                               */
+  /* ------------------------------------------------------------------ */
+
+  function clamp(n, min, max, fallback) {
+    var v = typeof n === 'number' ? n : parseFloat(n);
+    if (!isFinite(v)) return fallback;
+    return v < min ? min : (v > max ? max : v);
+  }
+
+  function isHexColor(v) {
+    return typeof v === 'string' && /^#[0-9a-fA-F]{6}$/.test(v);
+  }
+
+  function safeColor(v, fallback) {
+    return isHexColor(v) ? v : fallback;
+  }
+
+  function hexToRgba(hex, alpha) {
+    if (!isHexColor(hex)) {
+      // Fail closed: a non-conforming colour never reaches a draw call.
+      hex = '#000000';
+    }
+    var a = clamp(alpha, 0, 1, 1);
+    var r = parseInt(hex.slice(1, 3), 16);
+    var g = parseInt(hex.slice(3, 5), 16);
+    var b = parseInt(hex.slice(5, 7), 16);
+    return 'rgba(' + r + ',' + g + ',' + b + ',' + a + ')';
+  }
+
+  function finiteNum(v, fallback) {
+    var n = typeof v === 'number' ? v : parseFloat(v);
+    return isFinite(n) ? n : fallback;
+  }
+
+  function pad2(n) { return n < 10 ? '0' + n : '' + n; }
+
+  function fmtUtcClock(ms) {
+    var d = new Date(ms);
+    return pad2(d.getUTCHours()) + ':' + pad2(d.getUTCMinutes()) + ':' + pad2(d.getUTCSeconds());
+  }
+
+  function fmtCountdown(ms) {
+    if (!isFinite(ms)) return '--:--';
+    var neg = ms < 0;
+    var total = Math.floor(Math.abs(ms) / 1000);
+    var h = Math.floor(total / 3600);
+    var m = Math.floor((total % 3600) / 60);
+    var s = total % 60;
+    var body = (h > 0 ? pad2(h) + ':' : '') + pad2(m) + ':' + pad2(s);
+    return (neg ? '-' : '') + body;
+  }
+
+  function fmtPrice(v, decimals) {
+    var n = finiteNum(v, NaN);
+    if (!isFinite(n)) return '--';
+    var d = clamp(decimals, 0, 8, 2);
+    return n.toFixed(d);
+  }
+
+  /* --- SHA-256 (WebCrypto when available, pure-JS fallback otherwise) --- */
+
+  var SHA_K = new Uint32Array([
+    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
+    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
+    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
+    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
+    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
+    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
+    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
+    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
+  ]);
+
+  function rotr(x, n) { return (x >>> n) | (x << (32 - n)); }
+
+  function sha256Bytes(bytes) {
+    var H = new Uint32Array([
+      0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
+      0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
+    ]);
+    var l = bytes.length;
+    var total = ((l + 9 + 63) >> 6) << 6;
+    var buf = new Uint8Array(total);
+    buf.set(bytes);
+    buf[l] = 0x80;
+    var dv = new DataView(buf.buffer);
+    var bitLen = l * 8;
+    dv.setUint32(total - 4, bitLen >>> 0);
+    dv.setUint32(total - 8, Math.floor(bitLen / 4294967296));
+
+    var W = new Uint32Array(64);
+    for (var off = 0; off < total; off += 64) {
+      var i;
+      for (i = 0; i < 16; i++) W[i] = dv.getUint32(off + i * 4);
+      for (i = 16; i < 64; i++) {
+        var s0 = rotr(W[i - 15], 7) ^ rotr(W[i - 15], 18) ^ (W[i - 15] >>> 3);
+        var s1 = rotr(W[i - 2], 17) ^ rotr(W[i - 2], 19) ^ (W[i - 2] >>> 10);
+        W[i] = (W[i - 16] + s0 + W[i - 7] + s1) >>> 0;
+      }
+      var a = H[0], b = H[1], c = H[2], d = H[3];
+      var e = H[4], f = H[5], g = H[6], hh = H[7];
+      for (i = 0; i < 64; i++) {
+        var S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
+        var ch = (e & f) ^ (~e & g);
+        var t1 = (hh + S1 + ch + SHA_K[i] + W[i]) >>> 0;
+        var S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
+        var maj = (a & b) ^ (a & c) ^ (b & c);
+        var t2 = (S0 + maj) >>> 0;
+        hh = g; g = f; f = e; e = (d + t1) >>> 0;
+        d = c; c = b; b = a; a = (t1 + t2) >>> 0;
+      }
+      H[0] = (H[0] + a) >>> 0; H[1] = (H[1] + b) >>> 0;
+      H[2] = (H[2] + c) >>> 0; H[3] = (H[3] + d) >>> 0;
+      H[4] = (H[4] + e) >>> 0; H[5] = (H[5] + f) >>> 0;
+      H[6] = (H[6] + g) >>> 0; H[7] = (H[7] + hh) >>> 0;
+    }
+    var out = '';
+    for (var k = 0; k < 8; k++) out += ('00000000' + H[k].toString(16)).slice(-8);
+    return out;
+  }
+
+  function utf8Bytes(str) {
+    var enc = typeof TextEncoder !== 'undefined' ? new TextEncoder() : null;
+    if (enc) return enc.encode(str);
+    var out = [];
+    for (var i = 0; i < str.length; i++) {
+      var c = str.charCodeAt(i);
+      if (c < 0x80) out.push(c);
+      else if (c < 0x800) { out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f)); }
+      else { out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f)); }
+    }
+    return new Uint8Array(out);
+  }
+
+  function sha256HexSync(text) {
+    return sha256Bytes(utf8Bytes(text));
+  }
+
+  function sha256HexAsync(text) {
+    var subtle = (typeof crypto !== 'undefined' && crypto && crypto.subtle) ? crypto.subtle : null;
+    if (!subtle || typeof subtle.digest !== 'function') {
+      return Promise.resolve(sha256HexSync(text));
+    }
+    try {
+      return subtle.digest('SHA-256', utf8Bytes(text)).then(function (buf) {
+        var bytes = new Uint8Array(buf);
+        var out = '';
+        for (var i = 0; i < bytes.length; i++) out += ('0' + bytes[i].toString(16)).slice(-2);
+        return out;
+      }).catch(function () {
+        return sha256HexSync(text);
+      });
+    } catch (e) {
+      return Promise.resolve(sha256HexSync(text));
+    }
+  }
+
+  /* --- storage with shape checks ------------------------------------- */
+
+  function safeStorage() {
+    try {
+      var s = window.localStorage;
+      var probe = '__raj_probe__';
+      s.setItem(probe, '1');
+      s.removeItem(probe);
+      return s;
+    } catch (e) {
+      return null;
+    }
+  }
+
+  var STORE = safeStorage();
+
+  function readJson(key, fallback) {
+    if (!STORE) return fallback;
+    try {
+      var raw = STORE.getItem(key);
+      if (!raw) return fallback;
+      var parsed = JSON.parse(raw);
+      return (parsed && typeof parsed === 'object') ? parsed : fallback;
+    } catch (e) {
+      return fallback;
+    }
+  }
+
+  function writeJson(key, value) {
+    if (!STORE) return false;
+    try {
+      STORE.setItem(key, JSON.stringify(value));
+      return true;
+    } catch (e) {
+      return false;
+    }
+  }
+
+  function removeKey(key) {
+    if (!STORE) return;
+    try { STORE.removeItem(key); } catch (e) { /* ignore */ }
+  }
+
+  /* ------------------------------------------------------------------ */
+  /* Settings                                                           */
+  /* ------------------------------------------------------------------ */
+
+  var DEFAULT_SETTINGS = {
+    backend: '',
+    profile: 'auto',
+    newsUrl: '',
+    sound: false,
+    shadow: true,
+    alertPriority: 2
+  };
+
+  function normalizeSettings(raw) {
+    var src = (raw && typeof raw === 'object') ? raw : {};
+    var out = {};
+    out.backend = typeof src.backend === 'string' ? src.backend.trim().slice(0, 300) : '';
+    out.profile = (src.profile === 'web' || src.profile === 'mobile') ? src.profile : 'auto';
+    out.newsUrl = typeof src.newsUrl === 'string' ? src.newsUrl.trim().slice(0, 300) : '';
+    out.sound = src.sound === true;
+    out.shadow = src.shadow !== false;
+    out.alertPriority = clamp(src.alertPriority, LIMITS.priorityMin, LIMITS.priorityMax, 2);
+    return out;
+  }
+
+  var settings = normalizeSettings(readJson(LS.settings, DEFAULT_SETTINGS));
+
+  function saveSettings(next) {
+    settings = normalizeSettings(next);
+    writeJson(LS.settings, settings);
+    return settings;
+  }
+
+  /* ------------------------------------------------------------------ */
+  /* Override validation (per-structure user customisation)             */
+  /* ------------------------------------------------------------------ */
+
+  var OVERRIDE_FIELDS = ['enabled', 'color', 'secondary_color', 'line_style',
+    'line_width', 'opacity', 'shadow_box', 'shadow_blur_px', 'shape', 'alert_priority'];
+  var SHAPES = ['auto', 'box', 'line'];
+  var LINE_STYLES = ['solid', 'dashed', 'dotted'];
+
+  /**
+   * Sanitise one override record against the shipped structure spec.
+   * Anything invalid, unknown or non-overridable is dropped silently so the
+   * shipped value is used instead. This is the single choke point between
+   * untrusted localStorage content and the renderer.
+   */
+  function sanitizeOverride(spec, raw) {
+    if (!spec || !raw || typeof raw !== 'object') return null;
+    if (spec.allow_user_override === false) return null;
+
+    var out = {};
+    if (typeof raw.enabled === 'boolean') out.enabled = raw.enabled;
+
+    if (raw.color !== undefined) {
+      var c = safeColor(raw.color, null);
+      if (c) out.color = c;
+    }
+    if (raw.secondary_color !== undefined) {
+      var sc = safeColor(raw.secondary_color, null);
+      if (sc) out.secondary_color = sc;
+    }
+    if (raw.line_style !== undefined && LINE_STYLES.indexOf(raw.line_style) >= 0) {
+      out.line_style = raw.line_style;
+    }
+    if (raw.line_width !== undefined) {
+      out.line_width = clamp(raw.line_width, LIMITS.lineWidthMin, LIMITS.lineWidthMax, null);
+      if (out.line_width === null) delete out.line_width;
+    }
+    if (raw.opacity !== undefined) {
+      out.opacity = clamp(raw.opacity, LIMITS.opacityMin, LIMITS.opacityMax, null);
+      if (out.opacity === null) delete out.opacity;
+    }
+    if (typeof raw.shadow_box === 'boolean') out.shadow_box = raw.shadow_box;
+    if (raw.shadow_blur_px !== undefined) {
+      out.shadow_blur_px = Math.round(clamp(raw.shadow_blur_px, LIMITS.blurMin, LIMITS.blurMax, null));
+      if (out.shadow_blur_px === null || !isFinite(out.shadow_blur_px)) delete out.shadow_blur_px;
+    }
+    if (raw.shape !== undefined && SHAPES.indexOf(raw.shape) >= 0) out.shape = raw.shape;
+    if (raw.alert_priority !== undefined) {
+      out.alert_priority = Math.round(clamp(raw.alert_priority, LIMITS.priorityMin, LIMITS.priorityMax, null));
+      if (out.alert_priority === null || !isFinite(out.alert_priority)) delete out.alert_priority;
+    }
+    return Object.keys(out).length ? out : null;
+  }
+
+  /**
+   * Merge a sanitised override onto a backend draw-command style block.
+   * Returns a fresh object; never mutates the input.
+   */
+  function applyOverrideToStyle(spec, style, override) {
+    var base = {
+      color: safeColor(style && style.color, '#90A4AE'),
+      secondary_color: safeColor(style && style.secondary_color, '#546E7A'),
+      opacity: clamp(style && style.opacity, LIMITS.opacityMin, LIMITS.opacityMax, 0.2),
+      stroke_opacity: clamp(style && style.stroke_opacity, 0, 1, 1),
+      line_width: clamp(style && style.line_width, LIMITS.lineWidthMin, LIMITS.lineWidthMax, 1),
+      line_style: (style && LINE_STYLES.indexOf(style.line_style) >= 0) ? style.line_style : 'solid',
+      shadow_box: !!(style && style.shadow_box),
+      shadow_blur_px: Math.round(clamp(style && style.shadow_blur_px, LIMITS.blurMin, LIMITS.blurMax, 0)),
+      alert_priority: Math.round(clamp(style && style.alert_priority, LIMITS.priorityMin, LIMITS.priorityMax, 4)),
+      enabled: !(style && style.enabled === false),
+      shape: (spec && spec.shape) || 'box'
+    };
+    if (!override) return base;
+
+    if (override.color) base.color = override.color;
+    if (override.secondary_color) base.secondary_color = override.secondary_color;
+    if (override.opacity !== undefined) base.opacity = override.opacity;
+    if (override.line_width !== undefined) base.line_width = override.line_width;
+    if (override.line_style) base.line_style = override.line_style;
+    if (override.shadow_box !== undefined) base.shadow_box = override.shadow_box;
+    if (override.shadow_blur_px !== undefined) base.shadow_blur_px = override.shadow_blur_px;
+    if (override.alert_priority !== undefined) base.alert_priority = override.alert_priority;
+    if (override.enabled !== undefined) base.enabled = override.enabled;
+
+    if (override.shape && override.shape !== 'auto') {
+      // Shape override changes how the renderer treats the geometry.
+      if (override.shape === 'line') base.shape = 'line';
+      else if (override.shape === 'box') base.shape = 'box';
+    }
+    return base;
+  }
+
+  function dashFor(lineStyle) {
+    if (lineStyle === 'dashed') return [8, 5];
+    if (lineStyle === 'dotted') return [2, 4];
+    return [];
+  }
+
+  /* ------------------------------------------------------------------ */
+  /* Test hook                                                          */
+  /* ------------------------------------------------------------------ */
+
+  RAJ.__version = VERSION;
+  RAJ.__test = {
+    clamp: clamp,
+    isHexColor: isHexColor,
+    safeColor: safeColor,
+    hexToRgba: hexToRgba,
+    sha256HexSync: sha256HexSync,
+    sha256HexAsync: sha256HexAsync,
+    utf8Bytes: utf8Bytes,
+    normalizeSettings: normalizeSettings,
+    sanitizeOverride: sanitizeOverride,
+    applyOverrideToStyle: applyOverrideToStyle,
+    dashFor: dashFor,
+    fmtCountdown: fmtCountdown,
+    fmtUtcClock: fmtUtcClock,
+    fmtPrice: fmtPrice,
+    TF_LIST: TF_LIST,
+    TF_SECONDS: TF_SECONDS,
+    FALLBACK_STRUCTURES: FALLBACK_STRUCTURES,
+    GROUP_NAMES: GROUP_NAMES,
+    UNLOCK_SALT: UNLOCK_SALT,
+    UNLOCK_DIGEST: UNLOCK_DIGEST,
+    LIMITS: LIMITS,
+    IMPACT_RANK: IMPACT_RANK
+  };
+
+  globalThis.RAJ = RAJ;
+  globalThis.RAJ_INTERNALS = RAJ_INTERNALS_PLACEHOLDER;
+
+  /* __CHUNK_END__ */
+
+})();
+
