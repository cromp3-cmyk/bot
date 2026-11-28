"""
scalp.py - Scalp-Dashboard: Unterseite /scalp zum manuellen Handeln (plus optionalem Autotrade).

Was die Seite kann:
  - Chart je Coin mit den Zeitebenen 10s / 15s / 30s / 1m / 5m / 15m (Kerzen aus dem Binance-WS-Cache, wie der
    Screener - KEIN eigener Binance-Traffic) und darunter der Wellenanker (WaveTrend) mit Signalpunkten.
  - Market-Orders Long/Short/Schliessen mit derselben Groesse wie bei den Bots (margin x leverage aus der Bot-Config).
    Gleiche Richtung = Nachkauf, Gegenrichtung = erst schliessen, dann neu eroeffnen.
  - TP/SL als Linien im Chart (mit der Maus ziehbar) oder per Eingabefeld. Sie werden BOT-SEITIG ueberwacht
    (Kurspruefung jede Sekunde, dann Market-Exit) - es liegen KEINE Stop-Orders auf der Boerse.
  - Autotrade je Coin: bei einem neuen Wellenanker-Signal (auswaehlbar: normal / stark / extrem, Long/Short) auf der
    im Chart gewaehlten Zeitebene wird automatisch eine Market-Order ausgefuehrt, danach TP/SL in Dollar gesetzt.

Sicherheitsregeln:
  - Autotrade startet immer AUS (auch nach einem Neustart) und feuert nie auf ein Signal, das schon vor dem
    Einschalten da war. Hoechstens eine Auto-Order pro Kerze.
  - Ob echt oder Dry-Run gehandelt wird, entscheidet allein cfg["dry_run"] des jeweiligen Bots (wie ueberall).
  - TP/SL/Autotrade-Einstellungen liegen nur im Speicher und sind nach einem Neustart weg. Die Position selbst
    (Bot-State) bleibt natuerlich bestehen - dann ist sie ohne TP/SL, bis du neue setzt.
  - Der Chart zeigt Binance-Kerzen, ausgefuehrt wird auf Lighter: Preise koennen minimal abweichen.
"""

import re
import asyncio
import os
import time
import traceback

from aiohttp import web

from bot_core import debug_log, SYMBOLS, BOTS, execute_entry, execute_exit, execute_reverse, get_redis
import binance_ws
import lighter_candles
from strategies import (
    BINANCE_SYMBOL_MAP, BINANCE_FUTURES_ONLY_SYMBOLS,
    compute_rsi, compute_wavetrend_series, _wa_raw_signals, ms_trend_series,
)
from screener import (
    _resample_1s, _wave_moneyflow, _market_for, _r, SCREENER_STATE,
    WA_N1, WA_N2, WA_SIG, WA_SCALE, WA_Z1, WA_Z3,
    WA_RSI_LEN, WA_RSI_LONG_MAX, WA_RSI_SHORT_MIN,
)

# ============================================================================
# KONFIGURATION
# ============================================================================
TFS = ["5s", "10s", "15s", "30s", "1m", "5m", "15m"]
SECOND_AGG = {"5s": 5, "10s": 10, "15s": 15, "30s": 30}   # aus 1s-Spot-Kerzen zusammengerechnet
MAX_SECOND_TF = 300                               # MTF-Tabelle: Sekunden-Zeitebenen bis 300 s frei waehlbar


def _sec_of(tf):
    """'10s' -> 10 (Sekunden-Zeitebene, aus 1s-Kerzen gebaut), sonst 0. Frei waehlbar (5s, 20s, 45s ...)."""
    m = re.match(r"^(\d{1,3})s$", str(tf or ""))
    if not m:
        return 0
    n = int(m.group(1))
    return n if 1 <= n <= MAX_SECOND_TF else 0
CHART_BARS = 200                                  # Standard-Kerzenzahl (Autotrade, Uebersichten)
CHART_VIEW_BARS = 600                             # so viele Kerzen gehen an den Browser (Chart zum Scrollen/Zoomen)
WARMUP_BARS = 150                                 # zusaetzliche Kerzen fuer das Einschwingen der Indikatoren
MIN_BARS = 60                                     # Autotrade: darunter keine Signale (Indikator noch nicht eingeschwungen)
MIN_CHART_BARS = 30                               # Chart: ab so vielen Kerzen wird schon gezeichnet (mit Hinweis)
TFSTATE_TTL = 5.0                                 # Sekunden, wie lange die Zeitebenen-Uebersicht gecacht wird
SCALP_COINS = [s for s in SYMBOLS]
AUTO_CHECK_EVERY = 1                              # Sekunden zwischen zwei Signalpruefungen des Autotrades

# ============================================================================
# ZUSTAND (nur im Speicher)
# ============================================================================
TPSL = {}        # sym -> {"side": "long"/"short", "tp": float|None, "sl": float|None}
AUTO = {}        # sym -> Autotrade-Einstellungen
AUTO_LOG = []    # neueste zuerst
WA_SOURCES = ("close", "hlc3", "ohlc4", "hl2")
WA_CFG = {"n1": WA_N1, "n2": WA_N2, "z1": WA_Z1, "src": "close",
          "strat": "wa", "candles": "normal", "w2_level": 10.0, "w2_line": "signal", "w2_profit": False,
          "wd_ob": 45.0, "wd_os": -65.0, "wd_pivot": 2, "wd_maxr": 120, "wd_hidden": False, "wd_line": "wt2",
          "zl_len": 70, "zl_mult": 1.2, "zl_entry": "signal", "zl_invert": False,
          "wf_on": False, "wf_zone": 30.0, "wf_bars": 10}   # wf = Wellenanker-Bestaetigung als Zusatzfilter (Long nur nach WT-Kreuzung unter -Zone, Short nur nach Kreuzung ueber +Zone)   # strat "zl" = Zero Lag Trend (AlgoAlpha, wie zerolag.py)   # strat: "wd" = Wellenanker-Divergenz (wie wt_div-Bot/Pine), "wa" = Wellenanker-Signale, "ha" = Heikin-Ashi-Farbwechsel, "w2" = Wellenanker 2 (Level-Durchbruch)
WA_FILE = os.getenv("SCALP_SETTINGS_FILE", "scalp_settings.json")


COIN_CFG = {}   # sym -> eigene Strategie-Einstellungen (alles, was in WA_CFG steht). Coins ohne Eintrag nutzen WA_CFG als Standard.


def _cfg(sym):
    return COIN_CFG.get(sym) or WA_CFG


def _z3(cfg=None):
    return max(WA_Z3, (cfg or WA_CFG)["z1"] + 15.0)


REDIS_KEY = "scalp:settings"   # eigener Schluessel - die Bot-Configs (gridbot:*) bleiben unangetastet


async def _load_wa():
    """Laedt die Wellenanker-Einstellungen: zuerst aus Redis (ueberlebt Neustarts/Deploys), sonst aus der Datei."""
    import json
    raw = None
    try:
        r = await get_redis()
        if r is not None:
            raw = await asyncio.wait_for(r.get(REDIS_KEY), timeout=5)
    except Exception as e:
        debug_log("⚠️ Scalp: Einstellungen aus Redis laden fehlgeschlagen", {"error": str(e)})
    if not raw:
        try:
            with open(WA_FILE) as f:
                raw = f.read()
        except Exception:
            raw = None
    if raw:
        try:
            d = json.loads(raw)
            if "default" in d or "coins" in d:
                if isinstance(d.get("default"), dict):
                    _apply_wa(d["default"])
                for sym, c in (d.get("coins") or {}).items():
                    if sym in BOTS and isinstance(c, dict):
                        COIN_CFG[sym] = _validate_wa(c, WA_CFG)
            else:
                _apply_wa(d)   # altes Format: eine Einstellung fuer alle Coins -> wird zum Standard
            debug_log("✅ Scalp: Strategie-Einstellungen geladen", {"standard": dict(WA_CFG), "eigene_coins": sorted(COIN_CFG)})
        except Exception as e:
            debug_log("⚠️ Scalp: gespeicherte Einstellungen ungueltig", {"error": str(e)})


async def _save_wa():
    """Speichert in Redis (dauerhaft) und zusaetzlich in eine Datei als Notnagel. -> True, wenn Redis geklappt hat."""
    import json
    data = json.dumps({"default": WA_CFG, "coins": COIN_CFG})
    ok = False
    try:
        r = await get_redis()
        if r is not None:
            await asyncio.wait_for(r.set(REDIS_KEY, data), timeout=5)
            ok = True
    except Exception as e:
        debug_log("⚠️ Scalp: Einstellungen in Redis speichern fehlgeschlagen", {"error": str(e)})
    try:
        with open(WA_FILE, "w") as f:
            f.write(data)
    except Exception:
        pass
    return ok


def _apply_wa(d):
    WA_CFG.update(_validate_wa(d, WA_CFG))


def _validate_wa(d, base):
    """Validiert Strategie-Einstellungen auf Basis von `base` und gibt das neue Dict zurueck. Wirft ValueError mit Klartext."""
    new = dict(base)
    try:
        if "n1" in d:
            new["n1"] = int(d["n1"])
        if "n2" in d:
            new["n2"] = int(d["n2"])
        if "z1" in d:
            new["z1"] = float(d["z1"])
    except (TypeError, ValueError):
        raise ValueError("Kanal-/Durchschnitt-Länge und Zone müssen Zahlen sein")
    if "src" in d:
        if d["src"] not in WA_SOURCES:
            raise ValueError("Quelle muss eine von " + ", ".join(WA_SOURCES) + " sein")
        new["src"] = d["src"]
    try:
        if "w2_level" in d:
            new["w2_level"] = float(d["w2_level"])
    except (TypeError, ValueError):
        raise ValueError("Wellenanker 2: Level muss eine Zahl sein")
    if "w2_line" in d:
        if d["w2_line"] not in ("signal", "wave", "both"):
            raise ValueError("Wellenanker 2: Linie = Signallinie, Welle oder Beide")
        new["w2_line"] = d["w2_line"]
    if "w2_profit" in d:
        new["w2_profit"] = d["w2_profit"] in (True, "true", "1", 1)
    if not 0 <= new["w2_level"] <= 30:
        raise ValueError("Wellenanker 2: Level 0 bis 30")
    try:
        if "wd_ob" in d:
            new["wd_ob"] = float(d["wd_ob"])
        if "wd_os" in d:
            new["wd_os"] = float(d["wd_os"])
        if "wd_pivot" in d:
            new["wd_pivot"] = int(d["wd_pivot"])
        if "wd_maxr" in d:
            new["wd_maxr"] = int(d["wd_maxr"])
    except (TypeError, ValueError):
        raise ValueError("Divergenz: Level, Pivot-Länge und Max-Abstand müssen Zahlen sein")
    try:
        if "zl_len" in d:
            new["zl_len"] = int(d["zl_len"])
        if "zl_mult" in d:
            new["zl_mult"] = float(d["zl_mult"])
    except (TypeError, ValueError):
        raise ValueError("Zero Lag: Länge und Faktor müssen Zahlen sein")
    if "zl_entry" in d:
        if d["zl_entry"] not in ("signal", "trend"):
            raise ValueError("Zero Lag: Einstieg = Signal (Linien-Kreuzung) oder Trendwechsel")
        new["zl_entry"] = d["zl_entry"]
    if "zl_invert" in d:
        new["zl_invert"] = d["zl_invert"] in (True, "true", "1", 1)
    if not 2 <= new["zl_len"] <= 500:
        raise ValueError("Zero Lag: Länge 2 bis 500")
    if not 0.1 <= new["zl_mult"] <= 10:
        raise ValueError("Zero Lag: Faktor 0,1 bis 10")
    try:
        if "wf_zone" in d:
            new["wf_zone"] = float(d["wf_zone"])
        if "wf_bars" in d:
            new["wf_bars"] = int(d["wf_bars"])
    except (TypeError, ValueError):
        raise ValueError("Wellenanker-Bestätigung: Zone und Kerzen müssen Zahlen sein")
    if "wf_on" in d:
        new["wf_on"] = d["wf_on"] in (True, "true", "1", 1)
    if not 0 <= new["wf_zone"] <= 90:
        raise ValueError("Wellenanker-Bestätigung: Zone 0 bis 90")
    if not 1 <= new["wf_bars"] <= 200:
        raise ValueError("Wellenanker-Bestätigung: 1 bis 200 Kerzen")
    if "wd_hidden" in d:
        new["wd_hidden"] = d["wd_hidden"] in (True, "true", "1", 1)
    if "wd_line" in d:
        if d["wd_line"] not in ("wt1", "wt2"):
            raise ValueError("Divergenz: Linie = WT1 oder WT2")
        new["wd_line"] = d["wd_line"]
    if not 0 <= new["wd_ob"] <= 100 or not -100 <= new["wd_os"] <= 0:
        raise ValueError("Divergenz: Überkauft 0 bis 100, Überverkauft -100 bis 0")
    if not 1 <= new["wd_pivot"] <= 10:
        raise ValueError("Divergenz: Pivot-Länge 1 bis 10")
    if not 5 <= new["wd_maxr"] <= 500:
        raise ValueError("Divergenz: Max-Abstand 5 bis 500 Kerzen")
    if "candles" in d:
        if d["candles"] not in ("normal", "ha"):
            raise ValueError("Kerzen: normal oder Heikin-Ashi")
        new["candles"] = d["candles"]
    if "strat" in d:
        if d["strat"] == "st":   # alte Supertrend-Einstellung -> jetzt Heikin-Ashi-Wechsel
            d = dict(d, strat="ha")
        if d["strat"] not in ("wa", "ha", "w2", "wx", "wd", "zl"):
            raise ValueError("Strategie muss Wellenanker, Wellenanker 2, Kreuzung zu Kreuzung, Divergenz, Zero Lag oder Heikin-Ashi sein")
        new["strat"] = d["strat"]
    if not 2 <= new["n1"] <= 100:
        raise ValueError("Kanal-Länge: 2 bis 100")
    if not 2 <= new["n2"] <= 200:
        raise ValueError("Durchschnitt-Länge: 2 bis 200")
    if not 5 <= new["z1"] <= 90:
        raise ValueError("Zone: 5 bis 90")
    return new
_locks = {}
_tfstate_cache = {}   # sym -> (ts, {tf: state})
_chipsig_cache = {}   # tf -> (ts, {sym: state})
_mtf_cache = {}       # sym -> (ts, {...})
_trend_cache = {}     # sym -> (ts, {tf: [intern, swing]})
TREND_TTL = 5.0
TREND_ILEN, TREND_SLEN = 4, 50


def _trend_states(sym):
    """Marktstruktur-Trend (BOS/CHoCH) je Zeitebene: {tf: [intern, swing]} mit 1 / -1 / 0 / None. Laeuft im Thread."""
    out = {}
    for t in TFS:
        try:
            raw, _ = _raw_candles(sym, t)
            cs = _prepare(raw, t, 2 * TREND_ILEN + 8)
            if cs is None:
                out[t] = [None, None]
                continue
            h = [x["h"] for x in cs]
            l = [x["l"] for x in cs]
            c = [x["c"] for x in cs]
            itr, swt, _ev = ms_trend_series(h, l, c, TREND_ILEN, TREND_SLEN)
            out[t] = [itr[-1], swt[-1] if len(c) >= 2 * TREND_SLEN + 8 else None]
        except Exception:
            out[t] = [None, None]
    return out
_last_err_log = {}


def _lock(sym):
    lk = _locks.get(sym)
    if lk is None:
        lk = asyncio.Lock()
        _locks[sym] = lk
    return lk


def _auto_cfg(sym):
    a = AUTO.get(sym)
    if a is None:
        a = {"enabled": False, "normal": False, "strong": True, "ext": True, "long": True, "short": True,
             "tp_usd": 8.0, "sl_usd": 4.0, "usd": 0.0, "tf": "1m", "last_ts": None}
        AUTO[sym] = a
    return a


def _log(sym, text, kind="info"):
    AUTO_LOG.insert(0, {"t": time.time(), "coin": sym, "text": text, "kind": kind})
    del AUTO_LOG[40:]
    debug_log(f"🎯 [{sym}] Scalp: {text}")


# ============================================================================
# KERZEN + WELLENANKER
# ============================================================================
def _raw_candles(sym, tf, bars=None):
    """-> (candles|None, reason|None). Abonniert die noetigen Streams im WS-Cache (kein eigener Traffic)."""
    nbars = bars or (CHART_BARS + WARMUP_BARS)
    if _sec_of(tf) and sym in lighter_candles.COINS:
        back = _sec_of(tf) * nbars
        return lighter_candles.get(sym, back), None
    if sym in lighter_candles.COINS:
        return lighter_candles.get_tf(sym, tf, nbars), None
    pair = BINANCE_SYMBOL_MAP.get(sym)
    if not pair:
        return None, "Kein Binance-Paar für diesen Coin – Chart nicht verfügbar"
    if _sec_of(tf):
        if sym in BINANCE_FUTURES_ONLY_SYMBOLS:
            return None, f"{tf} nicht verfügbar (nur Futures, dort gibt es keine 1s-Kerzen)"
        binance_ws.ensure_subscribed("spot", pair, "1s")
        back = _sec_of(tf) * nbars
        return binance_ws.get_cached_candles_ext("spot", pair, "1s", back), None
    market = _market_for(sym)
    binance_ws.ensure_subscribed(market, pair, tf)
    return binance_ws.get_cached_candles_ext(market, pair, tf, nbars), None


def _prepare(raw, tf, min_bars=MIN_BARS):
    if not raw:
        return None
    if _sec_of(tf):
        raw = _resample_1s(raw, _sec_of(tf))
    return raw if len(raw) >= min_bars else None


def _wa_series(cs, cfg):
    o = [x["o"] for x in cs]
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    v = [x["v"] for x in cs]
    n = len(c)
    z1, z3 = cfg["z1"], _z3(cfg)
    wt1, wt2 = compute_wavetrend_series(o, h, l, c, cfg["n1"], cfg["n2"], WA_SIG, cfg["src"], WA_SCALE)
    rsi = compute_rsi(c, WA_RSI_LEN)
    mf = _wave_moneyflow(h, l, c, v)
    events = []
    for i in range(1, n):
        up = wt1[i] > wt2[i] and wt1[i - 1] <= wt2[i - 1]
        dn = wt1[i] < wt2[i] and wt1[i - 1] >= wt2[i - 1]
        if up and wt2[i] < -z1:
            events.append({"kind": "long", "idx": i, "ext": wt2[i] < -z3,
                           "strong": rsi[i] < WA_RSI_LONG_MAX and mf[i] > mf[i - 1]})
        elif dn and wt2[i] > z1:
            events.append({"kind": "short", "idx": i, "ext": wt2[i] > z3,
                           "strong": rsi[i] > WA_RSI_SHORT_MIN and mf[i] < mf[i - 1]})
    return wt1, wt2, events


def _heikin_ashi(cs):
    """Heikin-Ashi-Kerzen (nur Anzeige): Close = (O+H+L+C)/4, Open = Mittel der vorherigen HA-Kerze."""
    out = []
    po = pc = None
    for x in cs:
        c = (x["o"] + x["h"] + x["l"] + x["c"]) / 4
        o = (x["o"] + x["c"]) / 2 if po is None else (po + pc) / 2
        out.append((o, max(x["h"], c, o), min(x["l"], c, o), c))
        po, pc = o, c
    return out


def _ha_series(cs):
    """Heikin-Ashi-Farbwechsel: gruene HA-Kerze (Close >= Open) = Long, rote = Short.
    Signal auf der Kerze, bei der die Farbe wechselt (der Autotrade handelt, sobald sie geschlossen ist).
    -> (ha_kerzen, richtung je Kerze, events)"""
    ha = _heikin_ashi(cs)
    dirs = [1 if k[3] >= k[0] else -1 for k in ha]
    events = [{"kind": "long" if dirs[i] == 1 else "short", "idx": i, "flip": i, "ext": False, "strong": False}
              for i in range(1, len(dirs)) if dirs[i] != dirs[i - 1]]
    return ha, dirs, events


def _w2_series(cs, cfg):
    """Wellenanker 2: Durchbruch der Linie (Signal/Welle/Beide) durch -Level (Long) bzw. +Level (Short).
    -> (wt1, wt2, events, cross_up_flags, cross_dn_flags)"""
    o = [x["o"] for x in cs]
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    wt1, wt2 = compute_wavetrend_series(o, h, l, c, cfg["n1"], cfg["n2"], WA_SIG, cfg["src"], WA_SCALE)
    events, cu, cd = [], [False] * len(c), [False] * len(c)
    mode = "cross" if cfg["strat"] == "wx" else "level"   # wx = Kreuzung zu Kreuzung (jede Linienkreuzung ist ein Signal)
    for i in range(1, len(c)):
        lo, sh, cu[i], cd[i] = _wa_raw_signals(wt1, wt2, i, cfg["w2_level"], mode, cfg["w2_line"])
        if lo or sh:
            events.append({"kind": "long" if lo else "short", "idx": i, "flip": i, "ext": False, "strong": False})
    return wt1, wt2, events, cu, cd


def _wd_series(cs, cfg, pairs=None):
    """Wellenanker-Divergenz (wie Bot wt_div / Pine): Pivots der Welle (WT2 oder WT1), nur extreme (<= Unterverkauft / >= Ueberkauft),
    Vergleich mit dem vorigen gespeicherten Pivot. Signal auf der BESTAETIGUNGS-Kerze (Pivot + rechts).
    Regulaer: Long = Welle hoeher, Kurs tiefer; Short = Welle tiefer, Kurs hoeher. Optional auch versteckte.
    -> (wt1, wt2, events)"""
    from wt_div import wd_divergences
    o = [x["o"] for x in cs]
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    wt1, wt2 = compute_wavetrend_series(o, h, l, c, cfg["n1"], cfg["n2"], WA_SIG, cfg["src"], WA_SCALE)
    p = {"pl": cfg["wd_pivot"], "pr": cfg["wd_pivot"], "minr": 1, "maxr": cfg["wd_maxr"],
         "ob": cfg["wd_ob"], "os": cfg["wd_os"], "regular": True, "hidden": bool(cfg["wd_hidden"])}
    osc = wt1 if cfg["wd_line"] == "wt1" else wt2
    bull, bear = wd_divergences(h, l, osc, p, 0, pairs)
    events = []
    for i in range(len(c)):
        if bull[i]:
            events.append({"kind": "long", "idx": i, "flip": i, "ext": False, "strong": False})
        elif bear[i]:
            events.append({"kind": "short", "idx": i, "flip": i, "ext": False, "strong": False})
    return wt1, wt2, events


def _zl_series(cs, cfg):
    """Zero Lag Trend (wie zerolag.py / AlgoAlpha): -> (arr, events). Einstieg 'signal' = Schluss kreuzt die Zero-Lag-Linie im Trend,
    'trend' = Trendwechsel (Band-Ausbruch). zl_invert dreht Long/Short."""
    from zerolag import zl_build
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    arr = zl_build(h, l, c, {"length": cfg["zl_len"], "mult": cfg["zl_mult"], "invert": bool(cfg["zl_invert"])})
    up, dn = (arr["flip_up"], arr["flip_dn"]) if cfg["zl_entry"] == "trend" else (arr["buy"], arr["sell"])
    events = []
    for i in range(len(c)):
        if up[i]:
            events.append({"kind": "long", "idx": i, "flip": i, "ext": False, "strong": False})
        elif dn[i]:
            events.append({"kind": "short", "idx": i, "flip": i, "ext": False, "strong": False})
    return arr, events


def _wf_filter(cs, cfg, events):
    """Wellenanker-Bestaetigung (Zusatzfilter): ein Signal zaehlt nur, wenn in den letzten wf_bars Kerzen (inkl. der Signalkerze)
    die Welle gekreuzt hat - Long: WT1 kreuzt WT2 nach oben UNTER -wf_zone, Short: WT1 kreuzt WT2 nach unten ÜBER +wf_zone."""
    if not cfg.get("wf_on") or cfg["strat"] in ("wa", "w2", "wx"):
        return events
    o = [x["o"] for x in cs]
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    wt1, wt2 = compute_wavetrend_series(o, h, l, c, cfg["n1"], cfg["n2"], WA_SIG, cfg["src"], WA_SCALE)
    zone, back = cfg["wf_zone"], cfg["wf_bars"]
    last_up = last_dn = -10**9   # Index der letzten qualifizierenden Kreuzung
    ups, dns = [], []
    for i in range(len(c)):
        if i > 0 and wt1[i] is not None and wt2[i] is not None and wt1[i - 1] is not None and wt2[i - 1] is not None:
            if wt1[i] > wt2[i] and wt1[i - 1] <= wt2[i - 1] and wt2[i] < -zone:
                last_up = i
            elif wt1[i] < wt2[i] and wt1[i - 1] >= wt2[i - 1] and wt2[i] > zone:
                last_dn = i
        ups.append(last_up)
        dns.append(last_dn)
    out = []
    for e in events:
        i = e.get("flip", e["idx"])
        last = ups[i] if e["kind"] == "long" else dns[i]
        if i - last <= back:
            out.append(e)
    return out


def _signal_events(cs, cfg):
    """Signale der gewaehlten Strategie (Autotrade nutzt nur diese)."""
    if cfg["strat"] == "zl":
        ev = _zl_series(cs, cfg)[1]
    elif cfg["strat"] == "ha":
        ev = _ha_series(cs)[2]
    elif cfg["strat"] in ("w2", "wx"):
        return _w2_series(cs, cfg)[2]
    elif cfg["strat"] == "wd":
        ev = _wd_series(cs, cfg)[2]
    else:
        return _wa_series(cs, cfg)[2]
    return _wf_filter(cs, cfg, ev)


def _tf_state(cs, cfg):
    if cfg["strat"] == "zl":
        return _zl_series(cs, cfg)[0]["trend"][-1]   # Trendzustand: 1 / -1 / 0 (invertiert siehe zl_invert nur bei Signalen)
    if cfg["strat"] == "ha":
        return _ha_series(cs)[1][-1]
    if cfg["strat"] == "wd":
        evs = _wd_series(cs, cfg)[2]
        return evs[-1]["kind"] == "long" and 1 or -1 if evs else 0   # letzte Divergenz bestimmt die Richtung
    if cfg["strat"] in ("w2", "wx"):
        w1, w2 = _w2_series(cs, cfg)[:2]
        return 1 if w1[-1] > w2[-1] else -1 if w1[-1] < w2[-1] else 0
    o = [x["o"] for x in cs]
    h = [x["h"] for x in cs]
    l = [x["l"] for x in cs]
    c = [x["c"] for x in cs]
    z1 = cfg["z1"]
    wt1, wt2 = compute_wavetrend_series(o, h, l, c, cfg["n1"], cfg["n2"], WA_SIG, cfg["src"], WA_SCALE)
    a, b = wt1[-1], wt2[-1]
    return 1 if (b < -z1 and a > b) else -1 if (b > z1 and a < b) else 0


WVF_PD, WVF_BBL, WVF_MULT, WVF_LB, WVF_PH = 22, 20, 2.0, 50, 0.85   # Standard-Werte von CM_Williams_Vix_Fix


def _wvf_series(cs):
    """Williams Vix Fix wie im Pine-Skript: (wvf[], hot[]). hot = wvf >= oberes Bollinger-Band ODER >= rangeHigh (Perzentil)."""
    n = len(cs)
    c = [x["c"] for x in cs]
    lo = [x["l"] for x in cs]
    wvf = [0.0] * n
    for i in range(n):
        hh = max(c[max(0, i - WVF_PD + 1):i + 1])
        wvf[i] = ((hh - lo[i]) / hh) * 100 if hh else 0.0
    hot = [False] * n
    for i in range(n):
        w = wvf[max(0, i - WVF_BBL + 1):i + 1]
        if len(w) < WVF_BBL:
            continue
        mid = sum(w) / len(w)
        sd = (sum((v - mid) ** 2 for v in w) / len(w)) ** 0.5
        upper = mid + WVF_MULT * sd
        range_high = max(wvf[max(0, i - WVF_LB + 1):i + 1]) * WVF_PH
        hot[i] = wvf[i] >= upper or wvf[i] >= range_high
    return wvf, hot


MTF_FILE = os.getenv("SCALP_MTF_FILE", "scalp_mtf.json")
MTF_REDIS_KEY = "scalp:mtf"
MTF_CFG = {"b1": "5s,10s,30s", "b2": "1m,5m,15m", "b3": "1h,2h,4h",   # je Block bis zu 6 Zeitebenen, kommagetrennt: 5s, 10s, 45s, 1m, 3m, 15m, 1h, 4h, 1d ...
           "full": 15.0, "n1": 10, "n2": 21, "sig": 4, "scale": 1.35}   # Spread in Punkten = 100 % + Wellenanker-Parameter wie im Pine-Skript
MTF_NAMES = ("Micro", "Medium", "Macro")
MTF_NATIVE = ("1m", "3m", "5m", "15m", "30m", "1h", "4h")
_TF_RE = re.compile(r"^(\d{1,3})([smhd])$")


def _tf_ms(tf):
    m = _TF_RE.match(str(tf))
    if not m:
        return 0
    return int(m.group(1)) * {"s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}[m.group(2)]


def _mtf_parse(text):
    """'5s, 10s,30S' -> ['5s','10s','30s'] (ungueltige Eintraege fliegen raus, max. 6). Wirft ValueError bei unbekannter Zeitebene."""
    out = []
    for part in str(text or "").replace(";", ",").split(","):
        t = part.strip().lower()
        if not t:
            continue
        m = _TF_RE.match(t)
        if not m or int(m.group(1)) < 1:
            raise ValueError(f"Zeitebene '{part.strip()}' ungültig – erlaubt: z.B. 5s, 10s, 45s, 1m, 3m, 15m, 1h, 4h, 1d")
        if t.endswith("s") and not _sec_of(t):
            raise ValueError(f"Sekunden-Zeitebene '{t}' zu groß – bis {MAX_SECOND_TF}s (darüber bitte Minuten nehmen)")
        t = f"{int(m.group(1))}{m.group(2)}"
        if t not in out:
            out.append(t)
    return out[:6]


def _mtf_validate(d, base):
    new = dict(base)
    for k in ("b1", "b2", "b3"):
        if k in d:
            new[k] = ",".join(_mtf_parse(d[k]))
    try:
        for k, f in (("full", float), ("scale", float), ("n1", int), ("n2", int), ("sig", int)):
            if k in d and d[k] not in (None, ""):
                new[k] = f(str(d[k]).replace(",", "."))
    except (TypeError, ValueError):
        raise ValueError("Spread, Skalierung, Kanal-/Durchschnitt-/Signal-Länge müssen Zahlen sein")
    if not 0.1 <= new["full"] <= 1000:
        raise ValueError("Spread in Punkten = 100 %: 0,1 bis 1000")
    if not 2 <= new["n1"] <= 100 or not 2 <= new["n2"] <= 200 or not 1 <= new["sig"] <= 50:
        raise ValueError("Kanal 2–100, Durchschnitt 2–200, Signallinie 1–50")
    if not 0.5 <= new["scale"] <= 5:
        raise ValueError("Wellen-Skalierung: 0,5 bis 5")
    return new


async def _load_mtf():
    import json
    raw = None
    try:
        r = await get_redis()
        if r is not None:
            raw = await asyncio.wait_for(r.get(MTF_REDIS_KEY), timeout=5)
    except Exception:
        raw = None
    if not raw:
        try:
            with open(MTF_FILE) as f:
                raw = f.read()
        except Exception:
            raw = None
    if raw:
        try:
            MTF_CFG.update(_mtf_validate(json.loads(raw), MTF_CFG))
        except Exception as e:
            debug_log("⚠️ Scalp: gespeicherte MTF-Tabelle ungültig", {"error": str(e)})


async def _save_mtf():
    import json
    data = json.dumps(MTF_CFG)
    ok = False
    try:
        r = await get_redis()
        if r is not None:
            await asyncio.wait_for(r.set(MTF_REDIS_KEY, data), timeout=5)
            ok = True
    except Exception as e:
        debug_log("⚠️ Scalp: MTF-Tabelle in Redis speichern fehlgeschlagen", {"error": str(e)})
    try:
        with open(MTF_FILE, "w") as f:
            f.write(data)
    except Exception:
        pass
    return ok


def _mtf_raw(sym, tf):
    """Kerzen fuer eine beliebige Zeitebene (Sekunden aus 1s-Kerzen, Minuten/Stunden nativ oder aus der groessten passenden
    Basis zusammengesetzt, Buckets ab 00:00 UTC wie TradingView). None = zu wenig Daten (< 60 Kerzen)."""
    if _sec_of(tf):
        raw, _ = _raw_candles(sym, tf, bars=300)
        return _prepare(raw, tf, 60)
    ms = _tf_ms(tf)
    if not ms:
        return None
    if tf in MTF_NATIVE:
        raw, _ = _raw_candles(sym, tf)
        return raw if raw and len(raw) >= 60 else None
    for base, bms in (("1h", 3_600_000), ("15m", 900_000), ("5m", 300_000), ("1m", 60_000)):
        if ms % bms == 0 and ms > bms:
            raw_src, _ = _raw_candles(sym, base, bars=min(1500, 100 * (ms // bms)))
            if not raw_src:
                return None
            raw, bk = [], None
            for x in raw_src:
                b = x["ts"] // ms
                if b != bk:
                    raw.append(dict(x, ts=b * ms)); bk = b
                else:
                    y = raw[-1]; y["h"] = max(y["h"], x["h"]); y["l"] = min(y["l"], x["l"]); y["c"] = x["c"]; y["v"] = y.get("v", 0) + x.get("v", 0)
            return raw if len(raw) >= 60 else None
    return None


def _mtf_wt(cs, cfg_src):
    c = MTF_CFG
    return compute_wavetrend_series([x["o"] for x in cs], [x["h"] for x in cs], [x["l"] for x in cs], [x["c"] for x in cs],
                                    c["n1"], c["n2"], c["sig"], cfg_src, c["scale"])


def _mtf_states(sym, main_tf="1m"):
    """Wellenanker MTF Spread Trend (Pine-Skript): Spread % = (WT1-WT2)/Spread-Punkte*100, begrenzt auf +-100, je Zeitebene;
    Block-Mittel; TREND % = Mittel der Bloecke. Zeitebenen/Bloecke frei waehlbar (MTF_CFG). Laeuft im Thread.
    Zeitebenen ohne genug Daten -> None und zaehlen im Mittel nicht mit."""
    src = _cfg(sym).get("src", "close")
    spreads = {}
    blocks = []
    for i, key in enumerate(("b1", "b2", "b3")):
        try:
            tfs = _mtf_parse(MTF_CFG[key])
        except ValueError:
            tfs = []
        for tf in tfs:
            if tf in spreads:
                continue
            try:
                cs = _mtf_raw(sym, tf)
                if cs is None:
                    spreads[tf] = None
                    continue
                wt1, wt2 = _mtf_wt(cs, src)
                v = (wt1[-1] - wt2[-1]) / MTF_CFG["full"] * 100
                spreads[tf] = _r(max(-100.0, min(100.0, v)), 1)
            except Exception:
                spreads[tf] = None
        vals = [spreads.get(t) for t in tfs if spreads.get(t) is not None]
        blocks.append({"name": MTF_NAMES[i], "tfs": tfs, "avg": _r(sum(vals) / len(vals), 1) if vals else None, "have": len(vals)})
    avgs = [b["avg"] for b in blocks if b["avg"] is not None]
    wt = None
    try:
        cs = _mtf_raw(sym, main_tf)
        if cs is not None:
            wt1, wt2 = _mtf_wt(cs, src)
            wt = {"tf": main_tf, "wt1": _r(wt1[-1], 1), "wt2": _r(wt2[-1], 1), "d": _r(wt1[-1] - wt2[-1], 1),
                  "dpct": _r((wt1[-1] - wt2[-1]) / MTF_CFG["full"] * 100, 0)}
    except Exception:
        wt = None
    return {"spreads": spreads, "blocks": blocks, "trend": _r(sum(avgs) / len(avgs), 1) if avgs else None, "wt": wt, "cfg": dict(MTF_CFG)}


def _compute_chart(main_raw, tf, other_raws, cfg):
    """Laeuft im Thread. other_raws: {tf: raw} nur fuer die Zeitebenen-Uebersicht (kann leer sein)."""
    cs = _prepare(main_raw, tf, MIN_CHART_BARS)
    states = {}
    for t, raw in other_raws.items():
        c2 = _prepare(raw, t, MIN_CHART_BARS)
        states[t] = None if c2 is None else _tf_state(c2, cfg)
    if cs is None:
        return None, states
    wt1, wt2, events = _wa_series(cs, cfg)
    states[tf] = _tf_state(cs, cfg)
    n = len(cs)
    off = max(0, n - CHART_VIEW_BARS)
    candles, w1, w2 = [], [], []
    ha = _heikin_ashi(cs) if cfg.get("candles") == "ha" else None
    for i in range(off, n):
        x = cs[i]
        t = x["ts"] // 1000
        if ha:
            candles.append({"time": t, "open": ha[i][0], "high": ha[i][1], "low": ha[i][2], "close": ha[i][3]})
        else:
            candles.append({"time": t, "open": x["o"], "high": x["h"], "low": x["l"], "close": x["c"]})
        a, b = _r(wt1[i], 2), _r(wt2[i], 2)
        # Leere Punkte als "Whitespace" mitgeben, damit WT-Reihen und Kerzen gleich viele Eintraege haben
        # (der Wellenanker-Chart folgt dem Preis-Chart ueber den Index)
        w1.append({"time": t, "value": a} if a is not None else {"time": t})
        w2.append({"time": t, "value": b} if b is not None else {"time": t})
    wvf, wvf_hot = _wvf_series(cs)
    vix = [{"time": cs[i]["ts"] // 1000, "value": _r(wvf[i], 3), "hot": bool(wvf_hot[i])} for i in range(off, n)]
    if cfg["strat"] == "ha":
        events = _ha_series(cs)[2]   # Marker/Signale = HA-Farbwechsel, die Welle bleibt nur als Anzeige
    elif cfg["strat"] in ("w2", "wx"):
        events = _w2_series(cs, cfg)[2]   # Marker = Level-Durchbruch
    div_lines, zl_lines = [], []
    if cfg["strat"] == "zl":
        zarr, events = _zl_series(cs, cfg)
        for i in range(off, n):
            z, v = zarr["zlema"][i], zarr["vol"][i]
            if z is not None:
                zl_lines.append({"time": cs[i]["ts"] // 1000, "b": _r(z, 8), "u": None if v is None else _r(z + v, 8), "d": None if v is None else _r(z - v, 8)})
    if cfg["strat"] == "wd":
        pairs = []
        events = _wd_series(cs, cfg, pairs)[2]   # Marker = Divergenz (Bestaetigungs-Kerze)
        div_lines = [{"kind": d["kind"], "hidden": d["hidden"], "t1": cs[d["i1"]]["ts"] // 1000, "t2": cs[d["i2"]]["ts"] // 1000,
                      "w1": _r(d["w1"], 2), "w2": _r(d["w2"], 2), "p1": d["p1"], "p2": d["p2"]}
                     for d in pairs if d["i1"] >= off][-60:]
    if cfg["strat"] in ("ha", "zl", "wd"):
        events = _wf_filter(cs, cfg, events)
    markers = []
    for e in events:
        if e["idx"] >= off:
            x = cs[e["idx"]]
            markers.append({"time": x["ts"] // 1000, "kind": e["kind"], "strong": bool(e["strong"]),
                            "ext": bool(e["ext"]), "price": x["c"], "live": e["idx"] == n - 1})
    a, b = wt1[-1], wt2[-1]
    return {"candles": candles, "wt1": w1, "wt2": w2, "vix": vix, "markers": markers, "div_lines": div_lines, "warm": n >= MIN_BARS, "bars": n, "zl_lines": zl_lines,
            "wt1v": _r(a, 1), "wt2v": _r(b, 1), "diff": _r(a - b, 1),
            "strat": cfg["strat"]}, states


def _auto_eval(raw, tf, last_ts, cfg):
    """Thread: (neuer_merker, event|None). LIVE: wertet die noch laufende Kerze aus und feuert SOFORT, sobald dort ein Signal
    entsteht (nicht erst bei Kerzenschluss). Merker = (Kerzen-ts, Signal): pro Kerze feuert dasselbe Signal nur einmal."""
    cs = _prepare(raw, tf)
    if cs is None or len(cs) < MIN_BARS:
        return None, None
    idx = len(cs) - 1
    ts = cs[idx]["ts"]
    ev = None
    if cfg["strat"] in ("w2", "wx"):
        wt1, wt2, events, cu, cd = _w2_series(cs, cfg)
        kind = None
        for e in reversed(events):
            if e["idx"] == idx:
                kind = e["kind"]
            if e["idx"] <= idx:
                break
        if kind is not None or cu[idx] or cd[idx]:
            ev = {"kind": kind, "strong": False, "ext": False, "price": cs[idx]["c"],
                  "cross_up": cu[idx], "cross_dn": cd[idx]}
    else:
        for e in reversed(_signal_events(cs, cfg)):
            if e.get("flip", e["idx"]) == idx:
                ev = {"kind": e["kind"], "strong": bool(e["strong"]), "ext": bool(e["ext"]), "price": cs[idx]["c"]}
                break
            if e.get("flip", e["idx"]) < idx:
                break
    key = (ts, None if ev is None else (ev["kind"], bool(ev.get("cross_up")), bool(ev.get("cross_dn"))))
    if last_ts is None:
        return key, None   # Basislinie: was schon da ist, zaehlt nicht
    if ev is None or key == last_ts:
        return last_ts, None
    return key, ev


# ============================================================================
# ORDERS
# ============================================================================
def _pos_info(sym):
    st = BOTS[sym]["state"]
    side = st.get("position")
    if side is None:
        return None
    price = st.get("last_price")
    avg = st.get("avg_entry_price")
    size = st.get("total_coin_size")
    if not avg or not size:
        return {"side": side, "size": size, "avg": avg, "pnl": None, "roi": None}
    pnl = None
    roi = None
    if price:
        pnl = (price - avg) * size if side == "long" else (avg - price) * size
        margin = BOTS[sym]["config"].get("margin") or 0
        roi = (pnl / margin * 100) if margin else None
    return {"side": side, "size": size, "avg": avg, "pnl": _r(pnl, 2), "roi": _r(roi, 1)}


def _clear_tpsl(sym):
    TPSL.pop(sym, None)


MAX_SIZE_FACTOR = 20.0   # Schutz vor Tippfehlern: hoechstens das 20-fache der Bot-Standardgroesse


def _size_mult(sym, usd):
    """Gewuenschte Positionsgroesse in USDC -> size_multiplier fuer execute_entry (1.0 = Bot-Standard)."""
    if not usd:
        return 1.0, None
    cfg = BOTS[sym]["config"]
    base = (cfg.get("margin") or 0) * (cfg.get("leverage") or 0)
    if base <= 0:
        return 1.0, None
    mult = float(usd) / base
    if mult > MAX_SIZE_FACTOR:
        return None, f"Größe zu hoch (max. {int(base * MAX_SIZE_FACTOR)} USDC = {int(MAX_SIZE_FACTOR)}× Bot-Größe)"
    return mult, None


async def _place(sym, direction, source, usd=None):
    """Gemeinsame Order-Logik (wie handle_manual_trade). usd = Positionsgroesse in USDC (leer = Bot-Standard).
    -> (ok, fehlertext)"""
    mult, err = _size_mult(sym, usd)
    if err:
        return False, err
    async with _lock(sym):
        st = BOTS[sym]["state"]
        price = st.get("last_price")
        if price is None:
            return False, "kein aktueller Preis bekannt"
        if st["position"] is not None and st["position"] != direction:
            # Gegenrichtung: schneller Wechsel mit EINER Order (Reverse) statt Schliessen + Neueroeffnen
            if await execute_reverse(sym, price, f"{source}-REVERSE", size_multiplier=mult):
                _clear_tpsl(sym)
                return True, None
            return False, "Reverse fehlgeschlagen – siehe Log"
        is_add_on = st["position"] == direction
        ok = await execute_entry(sym, direction, price, is_add_on=is_add_on, size_multiplier=mult)
        if not ok:
            return False, "Order fehlgeschlagen – siehe Log"
        return True, None


async def _close(sym, source):
    async with _lock(sym):
        st = BOTS[sym]["state"]
        if st["position"] is None:
            return False, "keine offene Position"
        price = st.get("last_price")
        if price is None:
            return False, "kein aktueller Preis bekannt"
        await execute_exit(sym, price, source)
        if st["position"] is not None:
            return False, "Schließen fehlgeschlagen – siehe Log"
        _clear_tpsl(sym)
        return True, None


def _set_tpsl_from_usd(sym, tp_usd, sl_usd):
    st = BOTS[sym]["state"]
    side, avg, size = st.get("position"), st.get("avg_entry_price"), st.get("total_coin_size")
    if side is None or not avg or not size:
        return
    d = 1 if side == "long" else -1
    tp = avg + d * tp_usd / size if tp_usd and tp_usd > 0 else None
    sl = avg - d * sl_usd / size if sl_usd and sl_usd > 0 else None
    TPSL[sym] = {"side": side, "tp": tp, "sl": sl}


# ============================================================================
# HINTERGRUND-LOOP: TP/SL-Ueberwachung (jede Sekunde) + Autotrade (alle AUTO_CHECK_EVERY Sekunden)
# ============================================================================
async def _monitor_tpsl():
    for sym in list(TPSL.keys()):
        t = TPSL.get(sym)
        if not t:
            continue
        st = BOTS[sym]["state"]
        if st.get("position") != t["side"]:
            _clear_tpsl(sym)   # Position wurde anderweitig geschlossen/gedreht
            continue
        price = st.get("last_price")
        if price is None:
            continue
        hit = None
        if t["side"] == "long":
            if t["tp"] is not None and price >= t["tp"]:
                hit = "TP"
            elif t["sl"] is not None and price <= t["sl"]:
                hit = "SL"
        else:
            if t["tp"] is not None and price <= t["tp"]:
                hit = "TP"
            elif t["sl"] is not None and price >= t["sl"]:
                hit = "SL"
        if hit:
            ok, err = await _close(sym, f"SCALP-{hit}")
            _log(sym, f"{hit} erreicht @ {price} → " + ("geschlossen" if ok else f"FEHLER: {err}"), "tp" if hit == "TP" else "sl")


async def _run_auto(sym):
    a = _auto_cfg(sym)
    raw, reason = _raw_candles(sym, a["tf"])
    if raw is None:
        return
    ts, ev = await asyncio.to_thread(_auto_eval, raw, a["tf"], a["last_ts"], _cfg(sym))
    if ts is None:
        return
    a["last_ts"] = ts
    if ev is None:
        return
    cfg = _cfg(sym)
    if cfg["strat"] in ("w2", "wx"):
        await _run_auto_w2(sym, a, ev, cfg)
        return
    st_mode = cfg["strat"] in ("ha", "wd", "zl")
    kind_ok = st_mode or (a["normal"] and not ev["strong"] and not ev["ext"]) or (a["strong"] and ev["strong"]) or (a["ext"] and ev["ext"])
    if not kind_ok or not a[ev["kind"]]:
        return
    sig = "DIV" if cfg["strat"] == "wd" else "ZL" if cfg["strat"] == "zl" else "HA" if st_mode else ("◆" if ev["ext"] else "◉" if ev["strong"] else "●")
    st = BOTS[sym]["state"]
    if st.get("position") == ev["kind"]:
        _log(sym, f"{a['tf']} {ev['kind'].capitalize()} {sig} – Position läuft schon in diese Richtung, übersprungen")
        return
    ok, err = await _place(sym, ev["kind"], "SCALP-AUTO", a.get("usd") or None)
    if not ok:
        _log(sym, f"{a['tf']} {ev['kind'].capitalize()} {sig} → FEHLER: {err}", "err")
        return
    _set_tpsl_from_usd(sym, a["tp_usd"], a["sl_usd"])
    dry = BOTS[sym]["config"].get("dry_run")
    _log(sym, f"{a['tf']} {ev['kind'].capitalize()} {sig} → Market {ev['kind']}" + (" (Dry-Run)" if dry else ""), ev["kind"])


async def _run_auto_w2(sym, a, ev, cfg):
    """Wellenanker 2 (strat w2) und Kreuzung-zu-Kreuzung (strat wx): TP = entgegengesetzte Kreuzung der beiden Linien (egal wo); Einstieg = Level-Durchbruch.
    Option 'nicht im Minus schliessen': eine Gegenkreuzung bzw. ein Gegensignal schliesst/dreht die Position nur im Plus."""
    st = BOTS[sym]["state"]
    pos, price, avg = st.get("position"), st.get("last_price"), st.get("avg_entry_price")

    def in_loss():
        return bool(avg and price and ((price < avg) if pos == "long" else (price > avg)))

    if pos and (ev["cross_dn"] if pos == "long" else ev["cross_up"]):
        if cfg["w2_profit"] and in_loss():
            _log(sym, f"{a['tf']} Gegenkreuzung ignoriert – {pos} liegt im Minus (nicht im Minus schließen)")
        elif ev["kind"] and ev["kind"] != pos and a[ev["kind"]]:
            pass  # Gegensignal da -> unten per _place als schneller Reverse (1 Order) statt Schliessen + Neueroeffnen
        else:
            ok, err = await _close(sym, "SCALP-W2-KREUZUNG")
            _log(sym, f"{a['tf']} Gegenkreuzung → Position geschlossen" if ok else f"{a['tf']} Gegenkreuzung → FEHLER: {err}", "tp" if ok else "err")
            pos = st.get("position")
    kind = ev["kind"]
    if not kind or not a[kind]:
        return
    if pos == kind:
        _log(sym, f"{a['tf']} {kind.capitalize()} Signal – Position läuft schon in diese Richtung, übersprungen")
        return
    if pos and cfg["w2_profit"] and in_loss():
        _log(sym, f"{a['tf']} {kind.capitalize()} Signal ignoriert – {pos} liegt im Minus (nicht im Minus schließen)")
        return
    ok, err = await _place(sym, kind, "SCALP-AUTO", a.get("usd") or None)
    if not ok:
        _log(sym, f"{a['tf']} {kind.capitalize()} Signal → FEHLER: {err}", "err")
        return
    _set_tpsl_from_usd(sym, a["tp_usd"], a["sl_usd"])
    dry = BOTS[sym]["config"].get("dry_run")
    _log(sym, f"{a['tf']} {kind.capitalize()} Signal → Market {kind}" + (" (Dry-Run)" if dry else ""), kind)


async def scalp_loop():
    """In main.py's asyncio.gather einhaengen."""
    await _load_wa()
    await _load_mtf()
    await asyncio.sleep(8)
    tick = 0
    while True:
        try:
            await _monitor_tpsl()
        except Exception as e:
            _err_once("tpsl", e)
        if tick % AUTO_CHECK_EVERY == 0:
            for sym, a in list(AUTO.items()):
                if not a.get("enabled"):
                    continue
                try:
                    await _run_auto(sym)
                except Exception as e:
                    _err_once("auto:" + sym, e)
        tick += 1
        await asyncio.sleep(1)


def _err_once(key, e):
    now = time.time()
    if now - _last_err_log.get(key, 0) > 300:
        _last_err_log[key] = now
        debug_log(f"⚠️ Scalp-Loop Fehler ({key})", {"error": str(e), "traceback": traceback.format_exc()})


# ============================================================================
# WEB: API
# ============================================================================
def _coin_arg(request):
    sym = request.query.get("coin", "").upper()
    return sym if sym in BOTS else None


async def handle_scalp_chart(request):
    sym = _coin_arg(request)
    tf = request.query.get("tf", "1m")
    if sym is None or tf not in TFS:
        return web.json_response({"error": "unknown coin/tf"}, status=400)
    main_raw, reason = _raw_candles(sym, tf, CHART_VIEW_BARS + WARMUP_BARS)
    if reason:
        return web.json_response({"ok": False, "reason": reason, "tfstates": {}})
    cached = _tfstate_cache.get(sym)
    other = {}
    if cached is None or time.time() - cached[0] > TFSTATE_TTL:
        for t in TFS:
            if t != tf:
                raw, _ = _raw_candles(sym, t)
                other[t] = raw
    data, states = await asyncio.to_thread(_compute_chart, main_raw, tf, other, _cfg(sym))
    if other:
        _tfstate_cache[sym] = (time.time(), {k: v for k, v in states.items() if k != tf})
    elif cached:
        states = dict(cached[1], **states)
    if data is None:
        return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen werden aufgebaut)", "tfstates": states})
    mc = _mtf_cache.get(sym)
    if mc is None or time.time() - mc[0] > TREND_TTL or mc[2] != tf:
        mc = (time.time(), await asyncio.to_thread(_mtf_states, sym, tf), tf)
        _mtf_cache[sym] = mc
    tc = _trend_cache.get(sym)
    if tc is None or time.time() - tc[0] > TREND_TTL:
        tc = (time.time(), await asyncio.to_thread(_trend_states, sym))
        _trend_cache[sym] = tc
    data.update({"ok": True, "mtf": mc[1], "trend": tc[1], "tfstates": states, "tf": tf, "coin": sym, "wa": dict(_cfg(sym), z3=_z3(_cfg(sym)), own=sym in COIN_CFG)})
    return web.json_response(data)


def _all_sigs(tf):
    """Wellenanker-Zustand (1 long / -1 short / 0 keiner / None keine Daten) aller Coins fuer EINE Zeitebene. Laeuft im Thread."""
    out = {}
    for s in SCALP_COINS:
        try:
            raw, _ = _raw_candles(s, tf, 120)
            cs = _prepare(raw, tf, MIN_CHART_BARS)
            out[s] = None if cs is None else _tf_state(cs, _cfg(s))
        except Exception:
            out[s] = None
    return out


async def handle_scalp_status(request):
    sym = _coin_arg(request)
    tfq = request.query.get("tf", "")
    sigs = {}
    if tfq in TFS:
        ent = _chipsig_cache.get(tfq)
        if ent is None or time.time() - ent[0] > 5:
            ent = (time.time(), await asyncio.to_thread(_all_sigs, tfq))
            _chipsig_cache[tfq] = ent
        sigs = ent[1]
    coins = []
    for s in SCALP_COINS:
        st = BOTS[s]["state"]
        sc = SCREENER_STATE.get("coins", {}).get(s) or {}
        coins.append({"coin": s, "price": st.get("last_price"), "chg24": sc.get("chg24"), "pos": st.get("position"),
                      "auto": bool(AUTO.get(s, {}).get("enabled")), "sig": sigs.get(s),
                      "binance": s in BINANCE_SYMBOL_MAP or s in lighter_candles.COINS})
    out = {"coins": coins, "log": AUTO_LOG[:12]}
    if sym:
        cfg = BOTS[sym]["config"]
        st = BOTS[sym]["state"]
        t = TPSL.get(sym)
        a = dict(_auto_cfg(sym))
        a.pop("last_ts", None)
        out["coin"] = {
            "symbol": sym, "price": st.get("last_price"), "margin": cfg.get("margin"), "leverage": cfg.get("leverage"),
            "notional": (cfg.get("margin") or 0) * (cfg.get("leverage") or 0), "dry_run": bool(cfg.get("dry_run")),
            "position": _pos_info(sym), "tp": t["tp"] if t else None, "sl": t["sl"] if t else None, "auto": a,
        }
    return web.json_response(out)


async def _body(request):
    try:
        return await request.json()
    except Exception:
        return {}


_BG_TASKS = set()


def _bg(coro, sym, label):
    """Fuehrt die Order im Hintergrund aus: die Seite bekommt SOFORT eine Antwort (die Market-Order geht trotzdem direkt raus,
    nur das Warten auf die Fill-Bestaetigung der Boerse (bis ~6 s) blockiert den Klick nicht mehr). Fehler stehen im Autotrade-Log."""
    async def run():
        try:
            ok, err = await coro
            if not ok:
                _log(sym, f"{label} → FEHLER: {err}", "err")
        except Exception as e:
            _log(sym, f"{label} → FEHLER: {e}", "err")
            debug_log(f"⚠️ [{sym}] Scalp {label} fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
    t = asyncio.create_task(run())
    _BG_TASKS.add(t)
    t.add_done_callback(_BG_TASKS.discard)


async def handle_scalp_order(request):
    b = await _body(request)
    sym = str(b.get("coin", "")).upper()
    direction = b.get("direction")
    if sym not in BOTS or direction not in ("long", "short"):
        return web.json_response({"error": "coin/direction ungültig"}, status=400)
    try:
        usd = float(b.get("usd")) if b.get("usd") not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Größe ist keine Zahl"}, status=400)
    if usd is not None and usd <= 0:
        usd = None
    _m, e0 = _size_mult(sym, usd)
    if e0:
        return web.json_response({"error": e0}, status=400)
    if BOTS[sym]["state"].get("last_price") is None:
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    _bg(_place(sym, direction, "SCALP", usd), sym, f"Manuell {direction.capitalize()}")
    return web.json_response({"success": True, "pending": True})


async def handle_scalp_close(request):
    b = await _body(request)
    sym = str(b.get("coin", "")).upper()
    if sym not in BOTS:
        return web.json_response({"error": "coin ungültig"}, status=400)
    if BOTS[sym]["state"].get("position") is None:
        return web.json_response({"error": "keine offene Position"}, status=400)
    if BOTS[sym]["state"].get("last_price") is None:
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    _bg(_close(sym, "SCALP-MANUAL"), sym, "Manuell schließen")
    return web.json_response({"success": True, "pending": True})


async def handle_scalp_reverse(request):
    """Reverse: laufende Position schliessen und SOFORT in die Gegenrichtung mit gleicher Positionsgroesse (USDC) eroeffnen."""
    b = await _body(request)
    sym = str(b.get("coin", "")).upper()
    if sym not in BOTS:
        return web.json_response({"error": "coin ungültig"}, status=400)
    st = BOTS[sym]["state"]
    side, size, price = st.get("position"), st.get("total_coin_size"), st.get("last_price")
    if side is None or not size or not price:
        return web.json_response({"error": "keine offene Position zum Umkehren"}, status=400)
    target = "short" if side == "long" else "long"
    usd = float(size) * float(price)
    _bg(_place(sym, target, "SCALP-REVERSE", usd), sym, f"Reverse {side} → {target}")   # _place schliesst die Gegenposition und eroeffnet neu
    _log(sym, f"Reverse: {side} → {target} ({usd:,.0f} USDC)", target)
    return web.json_response({"success": True, "direction": target})


async def handle_scalp_tpsl(request):
    b = await _body(request)
    sym = str(b.get("coin", "")).upper()
    if sym not in BOTS:
        return web.json_response({"error": "coin ungültig"}, status=400)
    st = BOTS[sym]["state"]
    side, price = st.get("position"), st.get("last_price")
    if side is None:
        return web.json_response({"error": "keine offene Position – TP/SL gelten nur für eine offene Position"}, status=400)
    if price is None:
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    vals = {}
    for k in ("tp", "sl"):
        v = b.get(k)
        if v is None or v == "":
            vals[k] = None
            continue
        try:
            vals[k] = float(v)
        except (TypeError, ValueError):
            return web.json_response({"error": f"{k.upper()} ist keine Zahl"}, status=400)
        if vals[k] <= 0:
            return web.json_response({"error": f"{k.upper()} muss > 0 sein"}, status=400)
    d = 1 if side == "long" else -1
    if vals["tp"] is not None and (vals["tp"] - price) * d <= 0:
        return web.json_response({"error": "TP liegt auf der falschen Seite des aktuellen Kurses (würde sofort auslösen)"}, status=400)
    if vals["sl"] is not None and (price - vals["sl"]) * d <= 0:
        return web.json_response({"error": "SL liegt auf der falschen Seite des aktuellen Kurses (würde sofort auslösen)"}, status=400)
    if vals["tp"] is None and vals["sl"] is None:
        _clear_tpsl(sym)
    else:
        TPSL[sym] = {"side": side, "tp": vals["tp"], "sl": vals["sl"]}
    return web.json_response({"success": True})


async def handle_scalp_auto(request):
    b = await _body(request)
    if isinstance(b.get("wa"), dict):
        # Wellenanker-Einstellungen laufen ueber diese (schon immer vorhandene) Route - so braucht es dafuer keine
        # zusaetzliche Route in main.py
        return await _wa_update(b["wa"], str(b.get("coin", "")).upper())
    sym = str(b.get("coin", "")).upper()
    if sym not in BOTS:
        return web.json_response({"error": "coin ungültig"}, status=400)
    a = _auto_cfg(sym)
    new = dict(a)
    for k in ("normal", "strong", "ext", "long", "short", "enabled"):
        if k in b:
            new[k] = bool(b[k])
    for k in ("tp_usd", "sl_usd", "usd"):
        if k in b:
            try:
                new[k] = max(0.0, float(b[k]))
            except (TypeError, ValueError):
                return web.json_response({"error": f"{k} ist keine Zahl"}, status=400)
    if "tf" in b:
        if b["tf"] not in TFS:
            return web.json_response({"error": "tf ungültig"}, status=400)
        new["tf"] = b["tf"]
    if new["usd"]:
        _, serr = _size_mult(sym, new["usd"])
        if serr:
            return web.json_response({"error": serr}, status=400)
    if new["enabled"] and _cfg(sym)["strat"] == "wa" and not (new["normal"] or new["strong"] or new["ext"]):
        return web.json_response({"error": "Mindestens eine Signalart wählen (normal / stark / extrem)"}, status=400)
    if new["enabled"] and not (new["long"] or new["short"]):
        return web.json_response({"error": "Mindestens eine Richtung wählen (Long / Short)"}, status=400)
    if new["enabled"] and new["tf"] in SECOND_AGG and sym in BINANCE_FUTURES_ONLY_SYMBOLS and sym not in lighter_candles.COINS:
        return web.json_response({"error": f"{new['tf']} gibt es für {sym} nicht"}, status=400)
    if new["enabled"] and sym not in BINANCE_SYMBOL_MAP and sym not in lighter_candles.COINS:
        return web.json_response({"error": f"{sym} hat kein Binance-Paar – keine Signale möglich"}, status=400)
    if (not a["enabled"] and new["enabled"]) or new["tf"] != a["tf"]:
        new["last_ts"] = None   # neue Basislinie: nur Signale NACH jetzt zaehlen
    was = a["enabled"]
    a.update(new)
    if a["enabled"] != was:
        dry = BOTS[sym]["config"].get("dry_run")
        _log(sym, f"Autotrade {'AN' if a['enabled'] else 'AUS'} ({a['tf']})" + (" – Dry-Run" if dry and a["enabled"] else (" – LIVE!" if a["enabled"] else "")))
    return web.json_response({"success": True})


async def handle_scalp_mtf(request):
    """MTF-Spread-Tabelle: Zeitebenen je Block (frei waehlbar, auch Sekunden), Spread-Punkte und Wellenanker-Parameter speichern."""
    b = await _body(request)
    try:
        new = _mtf_validate(b, MTF_CFG)
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)
    MTF_CFG.update(new)
    saved = await _save_mtf()
    _mtf_cache.clear()
    return web.json_response({"success": True, "persistent": saved, "cfg": dict(MTF_CFG)})


async def handle_scalp_wa(request):
    b = await _body(request)
    return await _wa_update(b, str(b.get("coin", "")).upper())


async def _wa_update(b, sym):
    """Strategie-Einstellungen EINES Coins speichern (jeder Coin hat seine eigenen)."""
    if sym not in BOTS:
        return web.json_response({"error": "coin ungültig"}, status=400)
    try:
        COIN_CFG[sym] = _validate_wa(b, _cfg(sym))
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)
    saved = await _save_wa()
    c = COIN_CFG[sym]
    _tfstate_cache.pop(sym, None); _chipsig_cache.clear()
    a = AUTO.get(sym)
    if a:
        a["last_ts"] = None   # neue Basislinie: Signale mit den neuen Einstellungen zaehlen erst ab jetzt
    _log(sym, f"Strategie: {'Zero Lag Trend (Länge ' + str(c['zl_len']) + ', Faktor ' + format(c['zl_mult'], 'g') + ', Einstieg ' + c['zl_entry'] + (', invertiert' if c['zl_invert'] else '') + ')' if c['strat'] == 'zl' else ''}{'Wellenanker-Divergenz (' + c['wd_line'].upper() + ', Pivot ' + str(c['wd_pivot']) + ', ' + format(c['wd_os'], 'g') + '/' + format(c['wd_ob'], 'g') + ', max ' + str(c['wd_maxr']) + (', + versteckte' if c['wd_hidden'] else '') + ')' if c['strat'] == 'wd' else 'Heikin-Ashi-Wechsel' if c['strat'] == 'ha' else 'Kreuzung zu Kreuzung' + (', nicht im Minus schließen' if c['w2_profit'] else '') if c['strat'] == 'wx' else 'Wellenanker 2 (Level ±' + format(c['w2_level'], 'g') + ', ' + c['w2_line'] + ', TP Gegenkreuzung' + (', nicht im Minus schließen' if c['w2_profit'] else '') + ')' if c['strat'] == 'w2' else 'Wellenanker'} · Kerzen {c['candles']}{' · WA-Bestätigung: Kreuzung ' + format(c['wf_zone'], 'g') + ' innerhalb ' + str(c['wf_bars']) + ' Kerzen' if c['wf_on'] and c['strat'] not in ('wa', 'w2', 'wx') else ''} · Wellenanker: Kanal {c['n1']}, Durchschnitt {c['n2']}, Zone ±{c['z1']:g}, Quelle {c['src']}")
    return web.json_response({"success": True, "persistent": saved, "wa": dict(c, z3=_z3(c), own=True)})


async def handle_scalp_index(request):
    return web.Response(text=SCALP_HTML, content_type="text/html")


# ============================================================================
# WEB: Seite
# ============================================================================
SCALP_HTML = r"""<!DOCTYPE html>
<html lang="de"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="theme-color" content="#07080b"><meta name="apple-mobile-web-app-capable" content="yes">
<title>Scalp Dashboard</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@500;600;700&family=JetBrains+Mono:wght@500;700&display=swap">
<script src="https://cdn.jsdelivr.net/npm/klinecharts@9.8.10/dist/umd/klinecharts.min.js"></script>
<script>window.klinecharts||document.write('<script src="https://unpkg.com/klinecharts@9.8.10/dist/umd/klinecharts.min.js"><\/script>')</script>
<style>
:root{--g:#1fcf6e;--r:#f0354b;--y:#f5b83d;--mut:#7d8696;--bd:#242932}
*{box-sizing:border-box}
body{margin:0;background:#07080b;color:#e9ecf1;font-family:'Inter',sans-serif}
a{color:var(--mut);text-decoration:none}a:hover{color:#fff}
button{font-family:inherit;cursor:pointer}
.wrap{max-width:1600px;margin:0 auto;padding:20px 24px 32px;display:flex;flex-direction:column;gap:16px}
.row{display:flex;flex-wrap:wrap;align-items:center;gap:12px}
.card{background:linear-gradient(180deg,#171a21,#12151b);border:1px solid var(--bd);border-radius:16px;padding:16px;display:flex;flex-direction:column;gap:12px}
.mono{font-family:'JetBrains Mono',monospace}
.lab{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--mut)}
.chips{display:flex;flex-wrap:wrap;gap:8px}
.chip{flex:0 0 auto;min-width:96px;min-height:56px;display:flex;flex-direction:column;gap:3px;padding:8px 14px;text-align:left;border-radius:12px;border:1px solid var(--bd);background:#12151b;color:#e9ecf1}
.chip.on{box-shadow:0 0 0 2px #3b82f6;background:rgba(59,130,246,.12)}
.chip.off{opacity:.45}
.chip.sl{border-color:var(--g);background:rgba(31,207,110,.16)}
.chip.ss{border-color:var(--r);background:rgba(240,53,75,.16)}
.chip .t{display:flex;justify-content:space-between;align-items:center;gap:8px;font-size:14px;font-weight:700}
.dot{display:block;width:8px;height:8px;border-radius:50%;background:#3a4150}
.tfbar{display:flex;gap:4px;padding:4px;background:#0d1015;border:1px solid #1f242c;border-radius:12px}
.tfbar button{min-width:44px;min-height:36px;padding:0 12px;border:0;border-radius:9px;background:transparent;color:var(--mut);font-size:12px;font-weight:600}
.tfbar button.on{background:#2a303a;color:#fff}
#chart{height:760px;position:relative;touch-action:none}
.cwrap{position:relative;border-top:1px solid #1f242c;border-bottom:1px solid #1f242c}
#cmsg{position:absolute;inset:0;display:none;align-items:center;justify-content:center;text-align:center;padding:20px;color:var(--mut);font-size:13px;background:rgba(18,21,27,.85);z-index:5}
.grid2{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.cell{display:flex;flex-direction:column;gap:3px;padding:9px 12px;background:#0d1015;border-radius:10px}
.cell b{font-family:'JetBrains Mono',monospace;font-size:14px}
.btn{min-height:56px;border:0;border-radius:12px;font-size:15px;font-weight:700}
.btn.long{background:linear-gradient(180deg,#22d27a,#16a85a);color:#07080b;box-shadow:0 0 16px rgba(31,207,110,.3)}
.btn.short{background:linear-gradient(180deg,#f2475b,#c42a40);color:#fff;box-shadow:0 0 16px rgba(240,53,75,.3)}
.btn.ghost{min-height:44px;border:1px solid var(--r);background:transparent;color:var(--r);font-size:13px}
.btn:disabled{opacity:.4;cursor:not-allowed}
.pill{font-size:11px;font-weight:700;padding:5px 12px;border-radius:20px}
.pill.g{background:rgba(31,207,110,.14);color:var(--g)}.pill.r{background:rgba(240,53,75,.14);color:var(--r)}.pill.y{background:rgba(245,184,61,.14);color:var(--y)}.pill.n{background:#1d2128;color:var(--mut)}
.inp{color-scheme:dark;flex:1;min-width:0;min-height:44px;padding:0 12px;border-radius:10px;border:1px solid #2a303a;background:#0d1015;color:#fff;font-family:'JetBrains Mono',monospace;font-size:14px;font-weight:700}
.inp.tp{border-color:var(--g)}.inp.sl{border-color:var(--r)}
.q{display:flex;gap:6px}.q button{flex:1;min-height:36px;border:1px solid #2a303a;border-radius:9px;background:#1d2128;color:#cfd5e0;font-size:12px;font-weight:600}
.chk{min-height:36px;display:flex;align-items:center;gap:6px;padding:0 12px;border-radius:9px;background:#0d1015;border:1px solid #2a303a;font-size:12px;font-weight:600;color:var(--mut);cursor:pointer;user-select:none}
.chk.on{background:rgba(31,207,110,.12);border-color:var(--g);color:#fff}
.chk.on.s{background:rgba(240,53,75,.12);border-color:var(--r)}
.chk input{display:none}
.sw{display:flex;align-items:center;gap:8px;padding:4px 6px 4px 12px;border-radius:20px;background:#1d2128;color:var(--mut);font-size:11px;font-weight:700;border:0}
.sw i{display:block;width:36px;height:20px;border-radius:10px;background:#3a4150;position:relative}
.sw i b{position:absolute;left:2px;top:2px;width:16px;height:16px;border-radius:50%;background:#07080b}
.sw.on{background:rgba(31,207,110,.14);color:var(--g)}.sw.on i{background:var(--g)}.sw.on i b{left:auto;right:2px}
.tfs{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px}
.tfs div{display:flex;flex-direction:column;align-items:center;gap:3px;padding:8px 0;background:#0d1015;border-radius:9px;font-size:10px;font-weight:700}
.feed{display:flex;justify-content:space-between;align-items:center;gap:8px;padding:8px 10px;background:#0d1015;border-radius:9px;font-size:11px}
.wafld{display:flex;flex-direction:column;gap:4px;flex:1 1 110px;min-width:100px}.wafld .inp{min-height:38px;font-size:13px;width:100%}
.small{font-size:11px;color:var(--mut);line-height:1.5}
#toast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%);padding:10px 18px;border-radius:10px;background:#1d2128;border:1px solid #3a4150;color:#fff;font-size:13px;display:none;z-index:50;max-width:90vw}
#toast.bad{border-color:var(--r)}
.main{display:flex;flex-wrap:wrap;gap:16px;align-items:flex-start}
.cfgbox{border:1px solid var(--bd);border-radius:12px;background:#0d1015;padding:0 10px}
.cfgbox summary{min-height:44px;display:flex;align-items:center;font-size:13px;font-weight:700;cursor:pointer;list-style:none;color:#cfd5e0}
.cfgbox summary::-webkit-details-marker{display:none}
.cfgbox summary::after{content:"▾";margin-left:auto;color:var(--mut)}
.cfgbox[open] summary::after{content:"▴"}
.cfgbox>.row{padding-bottom:10px}
#mbar{display:none}
.lay-h{display:none;align-items:center;justify-content:center;gap:6px;margin:-6px -6px 4px;padding:6px;border-radius:10px;background:#1d2430;color:#9fb3d1;font-size:11px;font-weight:700;cursor:grab;touch-action:none;user-select:none}
body.laying .lay-h{display:flex}
body.laying .right>.card,body.laying .left{outline:1px dashed #3b82f6}
.right>.card.dragging{opacity:.55;outline:2px solid #3b82f6;position:relative;z-index:5}
.main.flip{flex-direction:row-reverse}
@media (max-width:760px){
 html{-webkit-text-size-adjust:100%}
 body{padding-bottom:calc(112px + env(safe-area-inset-bottom))}
 .wrap{padding:10px 10px 16px;gap:10px}
 .wrap>.row{gap:6px}
 .wrap h1{font-size:16px!important}
 nav.row{gap:14px!important;font-size:12px!important;overflow-x:auto;flex-wrap:nowrap!important;white-space:nowrap;width:100%}
 .chips{flex-wrap:nowrap;overflow-x:auto;gap:6px;padding-bottom:2px;-webkit-overflow-scrolling:touch;scrollbar-width:none}
 .chips::-webkit-scrollbar{display:none}
 .chip{min-width:84px;min-height:46px;padding:6px 10px}
 .chip .t{font-size:13px}
 .main{gap:10px}
 .left,.right{flex:1 1 100%;max-width:100%}
 .card{padding:12px;border-radius:14px;gap:10px}
 #chart{height:min(78vh,620px)}
 .tfbar{width:100%;overflow-x:auto}.tfbar button{flex:1 0 auto;min-width:44px;min-height:40px;padding:0 10px}
 .inp,.wafld .inp,select.inp{font-size:16px;min-height:44px}
 .wafld{flex:1 1 44%!important;min-width:0}
 .wafld[style*="flex:0 0"]{flex:1 1 44%!important}
 .btn{min-height:52px}
 .q button{min-height:42px}
 .chk{min-height:42px}
 .cell b{font-size:13px}
 #toast{bottom:calc(120px + env(safe-area-inset-bottom))}
 #mbar{display:block;position:fixed;left:0;right:0;bottom:0;z-index:40;padding:8px 10px calc(8px + env(safe-area-inset-bottom));background:rgba(10,12,16,.96);backdrop-filter:blur(10px);-webkit-backdrop-filter:blur(10px);border-top:1px solid var(--bd)}
 #mbar .mtop{display:flex;align-items:center;gap:10px;font-size:13px;font-weight:700;padding:0 2px 6px}
 #mbar .mtop #mpnl{flex:1}#mbar .mtop #mcoin{color:var(--mut);font-size:12px}
 #mbar .mbtns{display:flex;gap:8px}
 #mbar .btn{flex:1;min-height:50px;font-size:15px;padding:0}
 #mbar .btn.rev{flex:0 0 56px;background:#6d3fd6;color:#fff;font-size:20px}
 #mbar .btn.cls{flex:0 0 56px;background:#1d2128;color:#cfd5e0;border:1px solid #3a4150;font-size:18px}
 #mbar .btn:disabled{opacity:.35}
}
.left{flex:999 1 640px;min-width:0}.right{flex:1 1 340px;max-width:420px;min-width:0;display:flex;flex-direction:column;gap:14px}
</style></head><body>
<div id="mbar"><div class="mtop"><span id="mpill" class="pill n">FLAT</span><span id="mpnl" class="mono">–</span><span id="mcoin" class="mono"></span></div><div class="mbtns"><button class="btn long" id="mLong">Long</button><button class="btn short" id="mShort">Short</button><button class="btn rev" id="mRev">⇄</button><button class="btn cls" id="mClose">✕</button></div></div>
<div class="wrap">
 <div class="row" style="justify-content:space-between">
  <div class="row"><h1 style="margin:0;font-size:18px">Scalp Dashboard</h1><span id="badge" class="pill n">…</span></div>
  <nav class="row" style="gap:18px;font-size:13px"><a href="#" id="layBtn">✥ Layout</a><a href="#" id="layFlip" style="display:none">⇄ Spalten tauschen</a><a href="#" id="layReset" style="display:none">↺ Zurücksetzen</a><a href="/">Bot-Dashboard</a><a href="/screener">Coin Screener</a></nav>
 </div>
 <div class="chips" id="chips"></div>
 <div class="main">
  <div class="card left">
   <div class="row" style="justify-content:space-between">
    <div class="row" style="align-items:baseline"><span id="cname" style="font-size:22px;font-weight:700">–</span><span id="cprice" class="mono" style="font-size:20px;font-weight:700">–</span></div>
    <div class="tfbar" id="tfbar"></div>
   </div>
   <details id="cfgbox" class="cfgbox"><summary>⚙ Einstellungen · Strategie &amp; Wellenanker</summary>
   <div class="row" style="gap:8px;padding-bottom:6px">
    <label class="wafld" style="flex:0 0 210px"><span class="lab">Strategie (Signale)</span><select class="inp" id="st-strat"><option value="wa">Wellenanker</option><option value="w2">Wellenanker 2 (Level)</option><option value="wx">Kreuzung zu Kreuzung</option><option value="wd">Wellenanker Divergenz</option><option value="zl">Zero Lag Trend</option><option value="ha">Heikin-Ashi Wechsel</option></select></label>
    <label class="wafld zlf" style="flex:0 0 120px"><span class="lab">ZL Länge</span><input class="inp" id="zl-len" type="number" step="1" min="2" max="500"></label>
    <label class="wafld zlf" style="flex:0 0 120px"><span class="lab">ZL Band-Faktor</span><input class="inp" id="zl-mult" type="number" step="0.1" min="0.1" max="10"></label>
    <label class="wafld zlf" style="flex:0 0 190px"><span class="lab">ZL Einstieg</span><select class="inp" id="zl-entry"><option value="signal">Linien-Kreuzung (Pfeil)</option><option value="trend">Trendwechsel (Band)</option></select></label>
    <label class="wafld zlf" style="flex:0 0 150px"><span class="lab">ZL Signale drehen</span><select class="inp" id="zl-invert"><option value="false">Aus</option><option value="true">An</option></select></label>
    <label class="wafld wff" style="flex:0 0 190px"><span class="lab">WA-Bestätigung</span><select class="inp" id="wf-on"><option value="false">Aus</option><option value="true">An (Kreuzung nötig)</option></select></label>
    <label class="wafld wff" style="flex:0 0 120px"><span class="lab">WA Zone ±</span><input class="inp" id="wf-zone" type="number" step="1" min="0" max="90"></label>
    <label class="wafld wff" style="flex:0 0 150px"><span class="lab">WA max. Kerzen zurück</span><input class="inp" id="wf-bars" type="number" step="1" min="1" max="200"></label>
    <label class="wafld w2f w2lf" style="flex:0 0 130px"><span class="lab">Level ± (0–30)</span><input class="inp" id="w2-level" type="number" step="0.5" min="0" max="30"></label>
    <label class="wafld w2f w2lf" style="flex:0 0 150px"><span class="lab">Linie</span><select class="inp" id="w2-line"><option value="signal">Signallinie</option><option value="wave">Welle</option><option value="both">Beide</option></select></label>
    <label class="wafld w2f" style="flex:0 0 200px"><span class="lab">Nicht im Minus schließen</span><select class="inp" id="w2-profit"><option value="false">Aus</option><option value="true">An</option></select></label>
    <label class="wafld wdf" style="flex:0 0 130px"><span class="lab">Überverkauft (≤)</span><input class="inp" id="wd-os" type="number" step="1" min="-100" max="0"></label>
    <label class="wafld wdf" style="flex:0 0 130px"><span class="lab">Überkauft (≥)</span><input class="inp" id="wd-ob" type="number" step="1" min="0" max="100"></label>
    <label class="wafld wdf" style="flex:0 0 120px"><span class="lab">Pivot-Länge</span><input class="inp" id="wd-pivot" type="number" step="1" min="1" max="10"></label>
    <label class="wafld wdf" style="flex:0 0 140px"><span class="lab">Max. Abstand (Kerzen)</span><input class="inp" id="wd-maxr" type="number" step="1" min="5" max="500"></label>
    <label class="wafld wdf" style="flex:0 0 120px"><span class="lab">Linie</span><select class="inp" id="wd-line"><option value="wt2">WT2</option><option value="wt1">WT1</option></select></label>
    <label class="wafld wdf" style="flex:0 0 170px"><span class="lab">Versteckte Divergenz</span><select class="inp" id="wd-hidden"><option value="false">Aus</option><option value="true">An</option></select></label>
    <label class="wafld" style="flex:0 0 150px"><span class="lab">Kerzen</span><select class="inp" id="st-candles"><option value="normal">Normal</option><option value="ha">Heikin-Ashi</option></select></label>
   </div>
   <div class="row" style="gap:8px">
    <label class="wafld"><span class="lab">Kanal-Länge</span><input class="inp" id="wa-n1" type="number" step="1" min="2" max="100"></label>
    <label class="wafld"><span class="lab">Durchschnitt-Länge</span><input class="inp" id="wa-n2" type="number" step="1" min="2" max="200"></label>
    <label class="wafld zonef"><span class="lab">Zone ±</span><input class="inp" id="wa-z1" type="number" step="1" min="5" max="90"></label>
    <label class="wafld"><span class="lab">Quelle der Welle</span><select class="inp" id="wa-src"><option value="close">close</option><option value="hlc3">hlc3 (H+L+C)/3</option><option value="ohlc4">ohlc4</option><option value="hl2">hl2 (H+L)/2</option></select></label>
   </div>
   </details>
   <div class="cwrap"><div id="chart"></div><div id="cmsg"></div></div>
   <div class="row" style="justify-content:space-between;padding-top:6px">
    <div class="row" style="gap:10px;align-items:baseline"><b style="font-size:13px">Wellenanker</b><span class="lab" id="wazones">WaveTrend</span></div>
    <div class="row mono" style="gap:14px;font-size:12px;font-weight:700"><span id="wt1v" style="color:#7FB5F0">WT1 –</span><span id="wt2v" style="color:#2F7BFF">WT2 –</span><span id="wdv" style="color:#aab2c0">Δ –</span></div>
   </div>
   <div class="row" style="justify-content:space-between;padding-top:6px">
    <div class="row" style="gap:10px;align-items:baseline"><b style="font-size:13px">Williams Vix Fix</b><span class="lab">grün = Panik-Extrem (Bollinger oben / 85%-Perzentil)</span></div>
    <span id="vixv" class="mono" style="font-size:12px;font-weight:700;color:#aab2c0">–</span>
   </div>
   <div class="row small" style="gap:16px"><span>▲▼ Long/Short-Signal</span><span id="leg1">◉ stark (RSI + Geldfluss)</span><span id="leg2">◆ extrem (±75)</span><span>TP/SL-Linie mit Finger/Maus ziehen</span></div>
   <div class="small">Chart = Binance-Kerzen (HYPE: Lighter-Kerzen). Orders, TP/SL und Kurs oben = Lighter. TP/SL überwacht der Bot (Kurs-Check jede Sekunde) – es liegen keine Stop-Orders auf der Börse.</div>
  </div>
  <div class="right">
   <div class="card">
    <div class="row" style="justify-content:space-between"><b style="font-size:13px" id="posT">Position</b><span id="posPill" class="pill n">FLAT</span></div>
    <div class="grid2">
     <div class="cell"><span class="lab">Größe</span><b id="pSize">–</b></div>
     <div class="cell"><span class="lab">Einstieg Ø</span><b id="pAvg">–</b></div>
     <div class="cell"><span class="lab">Kurs</span><b id="pPrice">–</b></div>
     <div class="cell"><span class="lab">Gewinn / Verlust</span><b id="pPnl">–</b></div>
    </div>
    <div class="row" style="gap:8px;flex-wrap:nowrap"><button class="btn ghost" id="bClose" style="flex:1">Position schließen</button><button class="btn ghost" id="bRev" style="flex:1" title="Position schließen und sofort in Gegenrichtung mit gleicher Größe öffnen">⇄ Reverse</button></div>
   </div>
   <div class="card">
    <b style="font-size:13px">Order · Market</b>
    <div class="row" style="flex-wrap:nowrap"><button class="btn long" id="bLong" style="flex:1">Long / Buy</button><button class="btn short" id="bShort" style="flex:1">Short / Sell</button></div>
    <div style="display:flex;flex-direction:column;gap:6px"><span class="lab">Größe (USDC, Positionswert)</span>
     <div class="row" style="flex-wrap:nowrap;gap:8px"><input class="inp" id="o-usd" type="number" step="10" min="0" placeholder="Bot-Größe"><span class="mono small" style="white-space:nowrap">USDC</span></div>
     <div class="q"><button data-s="1">1×</button><button data-s="2">2×</button><button data-s="5">5×</button></div></div>
    <div style="font-size:12px;color:#aab2c0;line-height:1.5" id="sizeTxt">Größe wie bei den Bots</div>
    <div class="small">Gleiche Richtung = Nachkauf (Ø-Einstieg wird angepasst). Gegenrichtung = erst schließen, dann neu eröffnen.</div>
   </div>
   <div class="card" id="autoCard">
    <div class="row" style="justify-content:space-between;flex-wrap:nowrap"><b style="font-size:13px" id="autoT">Autotrade</b><button class="sw" id="autoSw">AUS<i><b></b></i></button></div>
    <div><div class="lab" style="margin-bottom:6px" id="siglab">Einstieg bei Signal</div>
     <div class="row" style="gap:6px" id="sigrow"><label class="chk" id="c-normal"><input type="checkbox" id="a-normal">● normal</label><label class="chk" id="c-strong"><input type="checkbox" id="a-strong">◉ stark</label><label class="chk" id="c-ext"><input type="checkbox" id="a-ext">◆ extrem</label></div></div>
    <div class="row" style="gap:6px"><label class="chk" id="c-long"><input type="checkbox" id="a-long">Long</label><label class="chk s" id="c-short"><input type="checkbox" id="a-short">Short</label></div>
    <div class="grid2">
     <div class="cell"><span class="lab">Zeitebene</span><b id="aTf" style="font-size:13px">folgt Chart</b></div>
     <div class="cell"><span class="lab">Gegensignal</span><b style="font-size:13px">schließen + neu</b></div>
     <div class="cell" style="grid-column:span 2"><span class="lab">Größe (USDC, leer = Bot-Größe)</span><input class="inp" id="a-usd" type="number" step="10" min="0" style="min-height:30px;padding:0;border:0;background:transparent;font-size:13px"></div>
     <div class="cell"><span class="lab" style="color:var(--g)">Auto-TP ($)</span><input class="inp tp" id="a-tp" type="number" step="1" min="0" style="min-height:30px;padding:0;border:0;background:transparent;font-size:13px"></div>
     <div class="cell"><span class="lab" style="color:var(--r)">Auto-SL ($)</span><input class="inp sl" id="a-sl" type="number" step="1" min="0" style="min-height:30px;padding:0;border:0;background:transparent;font-size:13px"></div>
    </div>
    <div id="alog" style="display:flex;flex-direction:column;gap:6px"></div>
    <div class="small">Gilt nur für den gewählten Coin. Je Kerze höchstens eine Auto-Order, Signale vor dem Einschalten zählen nicht. Läuft die Position schon in Signalrichtung, wird nicht nachgekauft. Beim Neustart des Bots ist Autotrade wieder AUS.</div>
   </div>
   <div class="card">
    <div class="row" style="justify-content:space-between"><b style="font-size:13px">Take-Profit / Stop-Loss</b><span class="pill n" id="tpPill">keine</span></div>
    <div style="display:flex;flex-direction:column;gap:6px"><span class="lab" style="color:var(--g)">Take-Profit</span>
     <div class="row" style="flex-wrap:nowrap;gap:8px"><input class="inp tp" id="tp-in" type="number" step="any" placeholder="Preis"><span class="mono" id="tpPnl" style="font-size:12px;font-weight:700;color:var(--g);white-space:nowrap"></span></div>
     <div class="q"><button data-k="tp" data-u="5">+$5</button><button data-k="tp" data-u="10">+$10</button><button data-k="tp" data-u="20">+$20</button></div></div>
    <div style="display:flex;flex-direction:column;gap:6px"><span class="lab" style="color:var(--r)">Stop-Loss</span>
     <div class="row" style="flex-wrap:nowrap;gap:8px"><input class="inp sl" id="sl-in" type="number" step="any" placeholder="Preis"><span class="mono" id="slPnl" style="font-size:12px;font-weight:700;color:var(--r);white-space:nowrap"></span></div>
     <div class="q"><button data-k="sl" data-u="3">−$3</button><button data-k="sl" data-u="5">−$5</button><button data-k="sl" data-u="10">−$10</button></div></div>
    <div class="small">Eingabe und Linien im Chart gehören zusammen. Beim Erreichen schließt der Bot per Market-Order. Leeres Feld = entfernen.</div>
   </div>
   <div class="card"><b style="font-size:13px">Wellenanker je Zeitebene</b><div class="tfs" id="tfs"></div></div>
   <div class="card"><b style="font-size:13px">Trend (Marktstruktur) je Zeitebene</b><div class="small" style="margin:4px 0 8px">oben intern · unten swing</div><div class="tfs" id="trendbox"></div></div>
   <div class="card"><b style="font-size:13px">Wellenanker MTF Spread Trend</b><div class="small" style="margin:4px 0 8px">Spread % je Zeitebene = (WT1−WT2) / Spread-Punkte · 100, begrenzt auf ±100 · wie im TradingView-Indikator</div><div id="mtfbox" style="display:flex;flex-direction:column;gap:6px"></div>
    <details id="mtfcfg" style="margin-top:10px"><summary style="cursor:pointer;font-size:12px;color:var(--mut)">⚙️ Zeitebenen &amp; Spread anpassen (Sekunden frei wählbar)</summary>
     <div class="small" style="margin:8px 0">Je Block bis zu 6 Zeitebenen, mit Komma getrennt – z. B. <span class="mono">5s,10s,30s</span> · <span class="mono">1m,5m,15m</span> · <span class="mono">1h,2h,4h</span>. Erlaubt: Sekunden (1s–300s), Minuten (m), Stunden (h), Tage (d). Sehr hohe Zeitebenen brauchen genug Kerzen-Historie, sonst zeigt die Zeile „–".</div>
     <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:8px">
      <label class="wafld"><span class="lab">Micro (Block 1)</span><input class="inp" id="mtf-b1" type="text" autocomplete="off"></label>
      <label class="wafld"><span class="lab">Medium (Block 2)</span><input class="inp" id="mtf-b2" type="text" autocomplete="off"></label>
      <label class="wafld"><span class="lab">Macro (Block 3)</span><input class="inp" id="mtf-b3" type="text" autocomplete="off"></label>
      <label class="wafld"><span class="lab">Spread in Punkten = 100 %</span><input class="inp" id="mtf-full" type="text" inputmode="decimal"></label>
      <label class="wafld"><span class="lab">Kanal-Länge</span><input class="inp" id="mtf-n1" type="number" step="1" min="2" max="100"></label>
      <label class="wafld"><span class="lab">Durchschnitt-Länge</span><input class="inp" id="mtf-n2" type="number" step="1" min="2" max="200"></label>
      <label class="wafld"><span class="lab">Signallinie</span><input class="inp" id="mtf-sig" type="number" step="1" min="1" max="50"></label>
      <label class="wafld"><span class="lab">Wellen-Skalierung</span><input class="inp" id="mtf-scale" type="text" inputmode="decimal"></label>
     </div>
     <button class="btn ghost" id="mtf-save" style="margin-top:10px;width:100%">Tabelle speichern</button>
    </details></div>
   <div class="card"><b style="font-size:13px">Letzte Signale</b><div id="feed" style="display:flex;flex-direction:column;gap:8px"></div></div>
  </div>
 </div>
</div>
<div id="toast"></div>
<script>
const G='#1fcf6e',R='#f0354b',TFS=['5s','10s','15s','30s','1m','5m','15m'];
const $=id=>document.getElementById(id);
function ls(k,v){try{if(v===undefined)return localStorage.getItem(k);localStorage.setItem(k,v)}catch(e){return null}}

/* ---------- Layout: Kacheln verschieben ---------- */
(function(){
 const right=document.querySelector('.right'),main=document.querySelector('.main');
 if(!right||!main)return;
 const cards=Array.from(right.children).filter(c=>c.classList.contains('card'));
 cards.forEach((c,i)=>{c.dataset.k=i;const h=document.createElement('div');h.className='lay-h';h.textContent='⠿ zum Verschieben ziehen';c.insertBefore(h,c.firstChild)});
 function applyOrder(){
  let o=[];try{o=JSON.parse(ls('scalp_layout')||'[]')}catch(e){}
  if(Array.isArray(o)){o.forEach(k=>{const c=cards.find(x=>x.dataset.k==k);if(c)right.appendChild(c)});
   cards.filter(c=>!o.includes(+c.dataset.k)&&!o.includes(String(c.dataset.k))).forEach(c=>right.appendChild(c))}
  main.classList.toggle('flip',ls('scalp_flip')==='1');
 }
 function save(){ls('scalp_layout',JSON.stringify(Array.from(right.children).filter(c=>c.dataset&&c.dataset.k!==undefined).map(c=>+c.dataset.k)))}
 applyOrder();
 $('layBtn').onclick=e=>{e.preventDefault();const on=document.body.classList.toggle('laying');$('layBtn').textContent=on?'✓ Fertig':'✥ Layout';$('layFlip').style.display=$('layReset').style.display=on?'':'none'};
 $('layFlip').onclick=e=>{e.preventDefault();ls('scalp_flip',main.classList.toggle('flip')?'1':'0')};
 $('layReset').onclick=e=>{e.preventDefault();ls('scalp_layout','[]');ls('scalp_flip','0');cards.forEach(c=>right.appendChild(c));main.classList.remove('flip')};
 let drag=null;
 right.addEventListener('pointerdown',e=>{const h=e.target.closest('.lay-h');if(!h||!document.body.classList.contains('laying'))return;
  drag=h.parentElement;drag.classList.add('dragging');h.setPointerCapture(e.pointerId);e.preventDefault()});
 right.addEventListener('pointermove',e=>{if(!drag)return;
  const sibs=Array.from(right.children).filter(c=>c!==drag&&c.dataset&&c.dataset.k!==undefined);
  for(const c of sibs){const r=c.getBoundingClientRect();
   if(e.clientY>=r.top&&e.clientY<=r.bottom){if(e.clientY<r.top+r.height/2)right.insertBefore(drag,c);else right.insertBefore(drag,c.nextSibling);break}}});
 const end=()=>{if(!drag)return;drag.classList.remove('dragging');drag=null;save()};
 right.addEventListener('pointerup',end);right.addEventListener('pointercancel',end);
})();
let waKey='',lastT=0,coin=null,tf=TFS.includes(ls('scalp_tf'))?ls('scalp_tf'):'1m',ST=null,loadedKey=null,lastChart=null;
const tzoff=-new Date().getTimezoneOffset()*60;
function fmtP(p){if(p==null||isNaN(p))return '–';const d=p>=1000?1:p>=10?2:p>=1?3:5;return Number(p).toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d})}
function digits(p){return p>=1000?1:p>=10?2:p>=1?3:5}
function sg(v){return(v>=0?'+$':'−$')+Math.abs(v).toFixed(2)}
function toast(m,bad){const t=$('toast');t.textContent=m;t.className=bad?'bad':'';t.style.display='block';clearTimeout(toast._t);toast._t=setTimeout(()=>t.style.display='none',4500)}
async function api(path,body){const r=await fetch(path,body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:undefined);let j={};try{j=await r.json()}catch(e){}if(!r.ok)throw new Error(j.error||('HTTP '+r.status));return j}

/* ---------- Chart (KLineChart): Preis + Wellenanker + Williams Vix Fix in EINEM Chart ---------- */
const NOP=()=>{};
const KL=window.klinecharts||{registerIndicator:NOP,registerOverlay:NOP,init:()=>new Proxy({},{get:()=>()=>null})};
if(!window.klinecharts)setTimeout(()=>{const m=$('cmsg');if(m){m.textContent='Chart-Bibliothek konnte nicht geladen werden (Adblocker/Netz?) – Trading-Buttons funktionieren trotzdem.';m.style.display='flex'}},300);
const TZ=(()=>{try{return Intl.DateTimeFormat().resolvedOptions().timeZone||'UTC'}catch(e){return 'UTC'}})();
let WTD={},VXD={},CND={},lastTsMs=0,mkIds=new Set(),dvSig='',zonesSpec=null,zonesOn=false;
const dim='rgba(255,255,255,.045)';
KL.registerIndicator({name:'WA_WT',shortName:'Wellenanker',precision:2,calcParams:[],
 figures:[{key:'wt1',title:'WT1: ',type:'line'},{key:'wt2',title:'WT2: ',type:'line'}],
 calc:list=>list.map(k=>{const w=WTD[k.timestamp];return w?{wt1:w[0],wt2:w[1]}:{}})});
KL.registerIndicator({name:'WA_VIX',shortName:'Williams Vix Fix',precision:2,calcParams:[],
 figures:[{key:'v',title:'VIX: ',type:'bar',baseValue:0,styles:d=>{const c=d&&d.current&&d.current.indicatorData;return{color:c&&c.hot?G:'#59606d'}}}],
 calc:list=>list.map(k=>{const v=VXD[k.timestamp];return v?{v:v[0],hot:v[1]}:{}})});
let ZLD={};
KL.registerIndicator({name:'ZL',shortName:'Zero Lag',precision:4,calcParams:[],
 figures:[{key:'b',title:'ZL: ',type:'line'},{key:'u',title:'oben: ',type:'line'},{key:'d',title:'unten: ',type:'line'}],
 calc:list=>list.map(k=>{const z=ZLD[k.timestamp];return z?{b:z[0],u:z[1],d:z[2]}:{}})});
KL.registerOverlay({name:'lvl',totalStep:2,lock:true,needDefaultPointFigure:false,needDefaultXAxisFigure:false,needDefaultYAxisFigure:true,
 createPointFigures:({coordinates,bounding,overlay})=>{
  const c=coordinates[0],e=overlay.extendData||{};if(!c)return[];
  const f=[{type:'line',attrs:{coordinates:[{x:0,y:c.y},{x:bounding.width,y:c.y}]},styles:{style:'dashed',dashedValue:[5,4],color:e.color||'#888',size:1},ignoreEvent:true}];
  if(e.title)f.push({type:'text',attrs:{x:bounding.width-80,y:c.y-3,text:e.title,align:'right',baseline:'bottom'},styles:{style:'fill',color:e.color||'#888',size:11,weight:'bold',backgroundColor:'transparent',borderSize:0,paddingLeft:0,paddingRight:0,paddingTop:0,paddingBottom:0},ignoreEvent:true});
  return f}});
KL.registerOverlay({name:'sigMark',totalStep:2,lock:true,needDefaultPointFigure:false,needDefaultXAxisFigure:false,needDefaultYAxisFigure:false,
 createPointFigures:({coordinates,overlay})=>{
  const c=coordinates[0],e=overlay.extendData||{};if(!c)return[];const l=e.kind==='long';
  return[{type:'text',attrs:{x:c.x,y:c.y+(l?15:-15),text:(l?'▲':'▼')+(e.ext?'◆':e.strong?'◉':''),align:'center',baseline:'middle'},styles:{style:'fill',color:l?G:R,size:13,weight:'bold',backgroundColor:'transparent',borderSize:0,paddingLeft:0,paddingRight:0,paddingTop:0,paddingBottom:0},ignoreEvent:true}]}});
KL.registerOverlay({name:'sigDot',totalStep:2,lock:true,needDefaultPointFigure:false,needDefaultXAxisFigure:false,needDefaultYAxisFigure:false,
 createPointFigures:({coordinates,overlay})=>{
  const c=coordinates[0],e=overlay.extendData||{};if(!c)return[];
  return[{type:'circle',attrs:{x:c.x,y:c.y,r:e.strong?5:3},styles:{style:'fill',color:e.kind==='long'?G:R},ignoreEvent:true}]}});
KL.registerOverlay({name:'zoneLine',totalStep:2,lock:true,needDefaultPointFigure:false,needDefaultXAxisFigure:false,needDefaultYAxisFigure:true,
 createPointFigures:({coordinates,bounding,overlay})=>{
  const c=coordinates[0],e=overlay.extendData||{};if(!c)return[];
  return[{type:'line',attrs:{coordinates:[{x:0,y:c.y},{x:bounding.width,y:c.y}]},styles:{style:e.dash?'dashed':'solid',dashedValue:[4,4],color:e.color,size:1},ignoreEvent:true}]}});
const chartEl=$('chart');
chartEl.style.background='#12151b';
const kc=KL.init(chartEl,{styles:{
 grid:{horizontal:{color:dim},vertical:{color:'rgba(255,255,255,0.04)'}},
 candle:{bar:{upColor:G,downColor:R,noChangeColor:'#888',upBorderColor:G,downBorderColor:R,noChangeBorderColor:'#888',upWickColor:G,downWickColor:R,noChangeWickColor:'#888'},
  priceMark:{last:{upColor:G,downColor:R,noChangeColor:'#888'}},tooltip:{showRule:'always'}},
 indicator:{lastValueMark:{show:false}},
 xAxis:{axisLine:{color:'#1f242c'},tickLine:{color:'#1f242c'},tickText:{color:'#7d8696',size:10}},
 yAxis:{axisLine:{color:'#1f242c'},tickLine:{color:'#1f242c'},tickText:{color:'#7d8696',size:10}},
 separator:{color:'#1f242c',activeBackgroundColor:'rgba(59,130,246,.25)'},
 crosshair:{horizontal:{line:{color:'#59606d'}},vertical:{line:{color:'#59606d'}}}}});
try{kc.setTimezone(TZ);kc.setOffsetRightDistance(70);kc.setPriceVolumePrecision(2,0);}catch(e){console.error(e)}
try{kc.createIndicator({name:'WA_WT',styles:{lines:[{color:'#7FB5F0',size:2,style:'solid',smooth:false,dashedValue:[2,2]},{color:'#2F7BFF',size:2,style:'solid',smooth:false,dashedValue:[2,2]}]}},false,{id:'wa_pane',height:150});}catch(e){console.error(e)}
try{kc.createIndicator({name:'ZL',visible:false,styles:{lines:[{color:'#f5b83d',size:2,style:'solid',smooth:false,dashedValue:[2,2]},{color:'rgba(31,207,110,.7)',size:1,style:'dashed',smooth:false,dashedValue:[4,4]},{color:'rgba(240,53,75,.7)',size:1,style:'dashed',smooth:false,dashedValue:[4,4]}]}},true,{id:'candle_pane'});}catch(e){console.error(e)}
try{kc.createIndicator('WA_VIX',false,{id:'vix_pane',height:100});}catch(e){console.error(e)}
function setZones(z1,z3,lvl){
 zonesSpec=lvl?[[z1,'rgba(240,53,75,.8)',1],[0,'#3a4150',0],[-z1,'rgba(31,207,110,.8)',1]]:[[z3,'rgba(255,255,255,.3)',1],[z1,'rgba(240,53,75,.6)',1],[0,'#3a4150',0],[-z1,'rgba(31,207,110,.6)',1],[-z3,'rgba(255,255,255,.3)',1]];
 zonesOn=false;
 $('wazones').textContent=lvl?'WaveTrend · Level ±'+z1:'WaveTrend · Zonen ±'+z1+' / ±'+z3;
}
function drawZones(){
 if(zonesOn||!zonesSpec||!lastTsMs)return;zonesOn=true;
 try{kc.removeOverlay({groupId:'zones'})}catch(e){}
 zonesSpec.forEach(a=>kc.createOverlay({name:'zoneLine',groupId:'zones',lock:true,points:[{timestamp:lastTsMs,value:a[0]}],extendData:{color:a[1],dash:a[2]}},'wa_pane'));
}
setZones(36,75);
function resetChart(){
 try{kc.removeOverlay({groupId:'mk'});kc.removeOverlay({groupId:'dv'})}catch(e){}
 mkIds=new Set();dvSig='';WTD={};VXD={};CND={};ZLD={};lastTsMs=0;zonesOn=false;
 try{kc.applyNewData([])}catch(e){}
}

/* ---------- Linien (Einstieg / TP / SL) + Ziehen ---------- */
const lines={entry:null,tp:null,sl:null},vals={tp:null,sl:null};let drag=null;
function setLine(kind,price,opts){try{setLine0(kind,price,opts)}catch(e){console.error(e)}}
function setLine0(kind,price,opts){
 const id='L_'+kind;
 if(price==null){if(lines[kind]){try{kc.removeOverlay({id})}catch(e){}lines[kind]=null}return}
 const pts=[{timestamp:lastTsMs||Date.now(),value:price}],ext={color:opts.color,title:opts.title||''};
 if(lines[kind])kc.overrideOverlay({id,points:pts,extendData:ext});
 else{kc.createOverlay({id,name:'lvl',lock:true,zLevel:5,points:pts,extendData:ext},'candle_pane');lines[kind]=id}
}
function pnlAt(p){const pos=ST&&ST.coin&&ST.coin.position;if(!pos||!pos.avg||!pos.size)return null;return(pos.side==='long'?p-pos.avg:pos.avg-p)*pos.size}
function lineTitle(kind,p){const v=pnlAt(p);return(kind==='tp'?'TP ':'SL ')+(v==null?'':sg(v))}
function pxY(v){try{const r=kc.convertToPixel({value:v},{paneId:'candle_pane'});return r&&r.y!=null?r.y:null}catch(e){return null}}
function nearLine(y){for(const k of['tp','sl']){if(lines[k]&&vals[k]!=null){const yy=pxY(vals[k]);if(yy!=null&&Math.abs(yy-y)<=10)return k}}return null}
function yOf(ev){const t=ev.touches&&ev.touches[0]?ev.touches[0]:ev;return t.clientY-chartEl.getBoundingClientRect().top}
['mousedown','touchstart','pointerdown'].forEach(n=>chartEl.addEventListener(n,ev=>{
 const k=nearLine(yOf(ev));if(!k)return;
 if(n==='pointerdown'){drag=k;try{chartEl.setPointerCapture(ev.pointerId)}catch(e){}}
 ev.stopPropagation();if(ev.cancelable)ev.preventDefault()},{capture:true,passive:false}));
chartEl.addEventListener('pointermove',ev=>{
 if(!drag){chartEl.style.cursor=nearLine(yOf(ev))?'ns-resize':'';return}
 let p=null;try{const r=kc.convertFromPixel({y:yOf(ev)},{paneId:'candle_pane'});p=r&&r.value}catch(e){}
 if(p==null||!(p>0))return;
 vals[drag]=p;setLine(drag,p,{color:drag==='tp'?G:R,title:lineTitle(drag,p)});$(drag+'-in').value=p.toFixed(digits(p));updTpslPnl();
});
async function endDrag(ev){if(!drag)return;drag=null;await saveTpsl()}
chartEl.addEventListener('pointerup',endDrag);chartEl.addEventListener('pointercancel',endDrag);

function updTpslPnl(){
 $('tpPnl').textContent=vals.tp!=null&&pnlAt(vals.tp)!=null?sg(pnlAt(vals.tp)):'';
 $('slPnl').textContent=vals.sl!=null&&pnlAt(vals.sl)!=null?sg(pnlAt(vals.sl)):'';
 $('tpPill').textContent=(vals.tp!=null||vals.sl!=null)?'Bot überwacht':'keine';$('tpPill').className='pill '+((vals.tp!=null||vals.sl!=null)?'g':'n');
}
async function saveTpsl(){
 try{await api('/api/scalp/tpsl',{coin,tp:vals.tp,sl:vals.sl})}catch(e){toast(e.message,true)}
 await pollStatusOnce();
}
['tp','sl'].forEach(k=>{$(k+'-in').addEventListener('change',async()=>{const t=$(k+'-in').value.trim().replace(',','.');vals[k]=t===''?null:parseFloat(t);if(vals[k]!=null&&isNaN(vals[k]))vals[k]=null;await saveTpsl()})});
document.querySelectorAll('.q button[data-k]').forEach(b=>b.addEventListener('click',async()=>{
 const pos=ST&&ST.coin&&ST.coin.position;if(!pos||!pos.avg||!pos.size){toast('Keine offene Position',true);return}
 const d=pos.side==='long'?1:-1,u=parseFloat(b.dataset.u),off=u/pos.size;
 vals[b.dataset.k]=b.dataset.k==='tp'?pos.avg+d*off:pos.avg-d*off;await saveTpsl()}));

/* ---------- Chart-Daten ---------- */
function setDivLines(list){const sig=JSON.stringify(list);if(sig===dvSig)return;dvSig=sig;
 try{kc.removeOverlay({groupId:'dv'})}catch(e){}
 list.forEach(dv=>{const st={line:{color:dv.kind==='long'?G:R,size:2,style:dv.hidden?'dashed':'solid',dashedValue:[4,4]}};
  const base={name:'segment',groupId:'dv',lock:true,needDefaultPointFigure:false,needDefaultXAxisFigure:false,needDefaultYAxisFigure:false,styles:st};
  kc.createOverlay(Object.assign({points:[{timestamp:dv.t1*1000,value:dv.p1},{timestamp:dv.t2*1000,value:dv.p2}]},base),'candle_pane');
  kc.createOverlay(Object.assign({points:[{timestamp:dv.t1*1000,value:dv.w1},{timestamp:dv.t2*1000,value:dv.w2}]},base),'wa_pane')})}
function syncMarkers(list,strat){
 const want=new Map();
 list.forEach(m=>{const c=CND[m.time*1000];const ts=m.time*1000,l=m.kind==='long';
  want.set('m|'+ts+'|'+m.kind+'|'+(m.ext?2:m.strong?1:0),{name:'sigMark',pane:'candle_pane',ts,v:c?(l?c.low:c.high):m.price,ext:m});
  const w=WTD[ts];if(strat!=='ha'&&strat!=='zl'&&w)want.set('d|'+ts+'|'+m.kind+'|'+(m.strong?1:0),{name:'sigDot',pane:'wa_pane',ts,v:w[1],ext:m})});
 mkIds.forEach(id=>{if(!want.has(id)){try{kc.removeOverlay({id})}catch(e){}mkIds.delete(id)}});
 want.forEach((o,id)=>{if(mkIds.has(id))return;
  kc.createOverlay({id,name:o.name,groupId:'mk',lock:true,points:[{timestamp:o.ts,value:o.v}],extendData:{kind:o.ext.kind,strong:o.ext.strong,ext:o.ext.ext}},o.pane);mkIds.add(id)})}
function applyChart(d,key){
 renderTfStates(d.tfstates||{});renderTrend(d.trend||{});renderMtf(d.mtf);
 if(d.wa){
  const k=d.wa.n1+'|'+d.wa.n2+'|'+d.wa.z1+'|'+d.wa.src+'|'+d.wa.strat+'|'+d.wa.candles+'|'+d.wa.w2_level+'|'+d.wa.w2_line+'|'+d.wa.w2_profit+'|'+d.wa.wd_os+'|'+d.wa.wd_ob+'|'+d.wa.wd_pivot+'|'+d.wa.wd_maxr+'|'+d.wa.wd_line+'|'+d.wa.wd_hidden+'|'+d.wa.zl_len+'|'+d.wa.zl_mult+'|'+d.wa.zl_entry+'|'+d.wa.zl_invert+'|'+d.wa.wf_on+'|'+d.wa.wf_zone+'|'+d.wa.wf_bars;
  if(k!==waKey){if(waKey!=='')loadedKey=null;waKey=k;applyMode(d.wa.strat);if(d.wa.strat==='w2')setZones(d.wa.w2_level,d.wa.w2_level,true);else setZones(d.wa.z1,d.wa.z3);if(!waBusy())fillWa(d.wa)}
 }
 const msg=$('cmsg');
 if(!d.ok){msg.textContent=d.reason||'keine Daten';msg.style.display='flex';return}
 msg.style.display='none';
 const cd=d.candles.map(c=>({timestamp:c.time*1000,open:c.open,high:c.high,low:c.low,close:c.close,volume:0}));
 if(!cd.length)return;
 if(d.vix&&d.vix.length){const l=d.vix[d.vix.length-1];$('vixv').textContent=l.value.toFixed(2)+(l.hot?' · PANIK':'');$('vixv').style.color=l.hot?G:'#aab2c0'}
 const full=loadedKey!==key||cd[0].timestamp>lastTsMs;
 if(full){resetChart()}
 cd.forEach(c=>{CND[c.timestamp]=c});
 d.wt1.forEach((p,i)=>{const q=d.wt2[i];if(p.value!=null&&q&&q.value!=null)WTD[p.time*1000]=[p.value,q.value]});
 (d.vix||[]).forEach(p=>{VXD[p.time*1000]=[p.value,!!p.hot]});
 (d.zl_lines||[]).forEach(p=>{ZLD[p.time*1000]=[p.b,p.u,p.d]});
 if(full){
  const dg=digits(cd[cd.length-1].close);kc.setPriceVolumePrecision(dg,0);
  kc.applyNewData(cd);loadedKey=key;
 }else{
  cd.forEach(c=>{if(c.timestamp>=lastTsMs)kc.updateData(c)});
  kc.overrideIndicator({name:'WA_WT'});kc.overrideIndicator({name:'WA_VIX'});kc.overrideIndicator({name:'ZL'});
 }
 lastTsMs=cd[cd.length-1].timestamp;
 try{kc.overrideIndicator({name:'ZL',visible:d.strat==='zl'},'candle_pane')}catch(e){}
 drawZones();
 setDivLines(d.div_lines||[]);
 syncMarkers(d.markers||[],d.strat);
 $('wt1v').textContent='WT1 '+(d.wt1v>0?'+':'')+d.wt1v;$('wt2v').textContent='WT2 '+(d.wt2v>0?'+':'')+d.wt2v;$('wdv').textContent='Δ '+(d.diff>0?'+':'')+d.diff+(d.warm?'':'  ⚠ nur '+d.bars+' Kerzen Historie – Indikator noch ungenau');
 const f=d.markers.slice(-5).reverse();
 $('feed').innerHTML=f.length?f.map(m=>{const l=m.kind==='long',t=new Date(m.time*1000).toLocaleTimeString('de-DE',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
  return '<div class="feed"><span class="mono" style="color:var(--mut)">'+t+' · '+d.tf+'</span><span class="pill '+(l?'g':'r')+'" style="padding:3px 10px">'+(l?'Long':'Short')+' '+(d.strat==='ha'?'HA':d.strat==='zl'?'ZL':d.strat==='wd'?'DIV':m.ext?'◆':m.strong?'◉':'●')+'</span><span class="mono" style="color:#cfd5e0">'+fmtP(m.price)+'</span></div>'}).join(''):'<div class="small">Noch keine Signale im sichtbaren Bereich.</div>';
}
function renderTfStates(s){
 $('tfs').innerHTML=TFS.map(t=>{const v=s[t];const txt=v===undefined||v===null?'…':v===1?'LONG':v===-1?'SHORT':'ABWARTEN';const c=v===1?G:v===-1?R:'#7d8696';
  return '<div><span style="letter-spacing:.08em;color:var(--mut)">'+t+'</span><span style="color:'+c+'">'+txt+'</span></div>'}).join('');
}
const MTF_IDS=['mtf-b1','mtf-b2','mtf-b3','mtf-full','mtf-n1','mtf-n2','mtf-sig','mtf-scale'];
function mtfBusy(){return MTF_IDS.some(i=>document.activeElement===$(i))}
function fillMtf(c){if(!c||mtfBusy())return;$('mtf-b1').value=c.b1;$('mtf-b2').value=c.b2;$('mtf-b3').value=c.b3;$('mtf-full').value=c.full;$('mtf-n1').value=c.n1;$('mtf-n2').value=c.n2;$('mtf-sig').value=c.sig;$('mtf-scale').value=c.scale}
async function saveMtf(){
 const body={b1:$('mtf-b1').value,b2:$('mtf-b2').value,b3:$('mtf-b3').value,full:$('mtf-full').value,n1:$('mtf-n1').value,n2:$('mtf-n2').value,sig:$('mtf-sig').value,scale:$('mtf-scale').value};
 try{const r=await api('/api/scalp/mtf',body);toast(r.persistent?'Tabelle gespeichert':'Übernommen, aber NICHT dauerhaft gespeichert (kein Redis erreichbar) – nach Neustart weg',!r.persistent);fillMtf(r.cfg);loadChart()}
 catch(e){toast(e.message,true)}
}
$('mtf-save').addEventListener('click',saveMtf);
function renderMtf(m){
 if(!m){$('mtfbox').innerHTML='';return}
 fillMtf(m.cfg);
 const col=v=>v==null?'#7d8696':v>0?G:R,fm=v=>v==null?'–':(v>0?'+':'')+v.toFixed(v%1?1:0)+'%';
 const bgc=v=>v==null?'#0d1015':v>0?'rgba(31,207,110,.14)':'rgba(240,53,75,.14)';
 const row=(a,b,c,bg)=>'<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:6px 10px;background:'+(bg||'#0d1015')+';border-radius:8px;font-size:11px;font-weight:700"><span style="color:var(--mut)">'+a+'</span>'+b+c+'</div>';
 const head='<div style="display:flex;justify-content:space-between;padding:2px 10px;font-size:10px;letter-spacing:.08em;color:var(--mut)"><span>ZEITEBENE</span><span>SPREAD %</span></div>';
 let h=head;
 (m.blocks||[]).forEach(b=>{
  b.tfs.forEach(t=>{const v=(m.spreads||{})[t];h+=row(t,'<span class="mono" style="color:'+col(v)+'">'+fm(v)+'</span>','',bgc(v))});
  h+=row(b.name+' Ø'+(b.tfs.length&&b.have<b.tfs.length?' <span style="font-weight:400">('+b.have+'/'+b.tfs.length+')</span>':''),'<span class="mono" style="color:'+col(b.avg)+'">'+fm(b.avg)+'</span>','','#171c24')});
 h+=row('TREND % (Ø der Blöcke)','<span class="mono" style="color:'+col(m.trend)+';font-size:13px">'+fm(m.trend)+'</span>','','#1d2430');
 if(m.wt){h+=row('WT1 / WT2 ('+m.wt.tf+')','<span class="mono">'+m.wt.wt1+' / '+m.wt.wt2+'</span>','','#171c24');
  h+=row('Δ WT1−WT2','<span class="mono" style="color:'+col(m.wt.d)+'">'+(m.wt.d>0?'+':'')+m.wt.d+' / '+fm(m.wt.dpct)+'</span>','','#171c24')}
 $('mtfbox').innerHTML=h;
}
function renderTrend(s){
 const cell=v=>v===1?'<span style="color:'+G+'">▲ BULL</span>':v===-1?'<span style="color:'+R+'">▼ BEAR</span>':'<span style="color:#7d8696">–</span>';
 $('trendbox').innerHTML=TFS.map(t=>{const v=s[t]||[null,null];
  return '<div><span style="letter-spacing:.08em;color:var(--mut)">'+t+'</span>'+cell(v[0])+cell(v[1])+'</div>'}).join('');
}
async function loadChart(){
 if(!coin)return;const key=coin+'|'+tf;
 try{const d=await api('/api/scalp/chart?coin='+coin+'&tf='+tf);if(key!==coin+'|'+tf)return;applyChart(d,key)}catch(e){}
}
async function pollChart(){await loadChart();setTimeout(pollChart,1000)}

/* ---------- Status ---------- */
let chipsSig='';
$('chips').addEventListener('click',ev=>{const b=ev.target.closest('.chip');if(b)switchCoin(b.dataset.c)});
function renderChips(list){
 /* Buttons bleiben bestehen (sonst gehen Klicks verloren, weil sie jede Sekunde neu gebaut wuerden) - nur der Inhalt wird aktualisiert */
 const sig=list.map(c=>c.coin).join(',');
 if(sig!==chipsSig){chipsSig=sig;$('chips').innerHTML=list.map(c=>'<button class="chip" data-c="'+c.coin+'"></button>').join('')}
 const bs=$('chips').children;
 list.forEach((c,i)=>{const b=bs[i];if(!b)return;b.className='chip'+(c.coin===coin?' on':'')+(c.binance?'':' off')+(c.sig===1?' sl':c.sig===-1?' ss':'');b.innerHTML=chipHtml(c)});
}
function chipHtml(c){
 return (c=>{const up=c.chg24==null?'':(c.chg24>=0?'+':'')+c.chg24.toFixed(2)+'%',col=c.chg24==null?'var(--mut)':c.chg24>=0?G:R;
  const dot=c.pos==='long'?G:c.pos==='short'?R:'#3a4150';
  return '<span class="t">'+c.coin+'<span class="dot" style="background:'+dot+'"></span></span><span class="mono" style="font-size:11px;color:#aab2c0">'+fmtP(c.price)+'</span><span class="mono" style="font-size:11px;font-weight:700;color:'+col+'">'+(up||(c.auto?'AUTO':'&nbsp;'))+'</span>'})(c);
}
function setChk(id,v){$('a-'+id).checked=!!v;$('c-'+id).classList.toggle('on',!!v)}
function renderStatus(s){
 renderChips(s.coins);
 const c=s.coin;if(!c)return;
 $('cname').textContent=c.symbol;$('cprice').textContent=fmtP(c.price);$('pPrice').textContent=fmtP(c.price);
 const b=$('badge');b.textContent=c.dry_run?'DRY-RUN':'LIVE';b.className='pill '+(c.dry_run?'y':'r');
 $('sizeTxt').innerHTML='Bot-Größe: <b style="color:#fff">'+c.margin+' USDC × '+c.leverage+'x = '+Number(c.notional).toLocaleString('en-US')+' USDC</b> (leer lassen = diese Größe)';window.__notional=c.notional;
 $('posT').textContent='Position · '+c.symbol;
 const p=c.position;
 if(p){const l=p.side==='long';$('posPill').textContent=l?'LONG':'SHORT';$('posPill').className='pill '+(l?'g':'r');
  $('pSize').textContent=(p.size!=null?Number(p.size).toFixed(4):'–')+' '+c.symbol;$('pAvg').textContent=fmtP(p.avg);
  const pn=p.pnl;$('pPnl').textContent=pn==null?'–':sg(pn)+(p.roi!=null?' ('+(p.roi>=0?'+':'−')+Math.abs(p.roi).toFixed(1)+'%)':'');$('pPnl').style.color=pn==null?'#fff':pn>=0?G:R}
 else{$('posPill').textContent='FLAT';$('posPill').className='pill n';['pSize','pAvg','pPnl'].forEach(i=>{$(i).textContent='–';$(i).style.color='#fff'})}
 $('bClose').disabled=!p;$('bRev').disabled=!p;
 /* Linien */
 if(!drag){
  setLine('entry',p&&p.avg?p.avg:null,{color:'rgba(233,236,241,.7)',title:p?(p.side==='long'?'LONG ':'SHORT ')+(p.pnl!=null?sg(p.pnl):''):''});
  vals.tp=c.tp;vals.sl=c.sl;
  setLine('tp',c.tp,{color:G,title:c.tp!=null?lineTitle('tp',c.tp):''});setLine('sl',c.sl,{color:R,title:c.sl!=null?lineTitle('sl',c.sl):''});
  {const ref=c.tp!=null?c.tp:c.sl;if(ref!=null){const st=Math.pow(10,-digits(ref)).toFixed(digits(ref));$('tp-in').step=st;$('sl-in').step=st}}
  if(document.activeElement!==$('tp-in'))$('tp-in').value=c.tp!=null?c.tp.toFixed(digits(c.tp)):'';
  if(document.activeElement!==$('sl-in'))$('sl-in').value=c.sl!=null?c.sl.toFixed(digits(c.sl)):'';
  updTpslPnl();
 }
 /* Autotrade */
 const a=c.auto;$('autoSw').className='sw'+(a.enabled?' on':'');$('autoSw').firstChild.textContent=a.enabled?'AN':'AUS';
 $('autoCard').style.borderColor=a.enabled?G:'';$('autoCard').style.boxShadow=a.enabled?'0 0 18px rgba(31,207,110,.12)':'';
 $('autoT').textContent='Autotrade · '+c.symbol;$('aTf').textContent='folgt Chart · '+(a.enabled?a.tf:tf);
 ['normal','strong','ext','long','short'].forEach(k=>{if(!autoDirty)setChk(k,a[k])});
 if(document.activeElement!==$('a-usd')&&!autoDirty)$('a-usd').value=a.usd||'';if(document.activeElement!==$('a-tp')&&!autoDirty)$('a-tp').value=a.tp_usd;if(document.activeElement!==$('a-sl')&&!autoDirty)$('a-sl').value=a.sl_usd;
 const lg=(s.log||[]).slice(0,4);
 $('alog').innerHTML=lg.length?lg.map(e=>{const t=new Date(e.t*1000).toLocaleTimeString('de-DE',{hour:'2-digit',minute:'2-digit'});return '<div class="feed" style="justify-content:flex-start;gap:8px"><span class="mono" style="color:var(--mut)">'+t+'</span><span>'+e.coin+' · '+e.text+'</span></div>'}).join(''):'';
}
let autoDirty=false;
async function pollStatusOnce(){
 try{const s=await api('/api/scalp/status?tf='+tf+(coin?('&coin='+coin):''));if(!coin&&s.coins.length){coin=ls('scalp_coin')&&s.coins.some(c=>c.coin===ls('scalp_coin'))?ls('scalp_coin'):s.coins[0].coin;return pollStatusOnce()}ST=s;renderStatus(s)}catch(e){}
}
async function pollStatus(){await pollStatusOnce();setTimeout(pollStatus,1000)}

/* ---------- Wellenanker-Einstellungen ---------- */
const WA_IDS=['wd-os','wd-ob','wd-pivot','wd-maxr','wd-line','wd-hidden','wa-n1','wa-n2','wa-z1','wa-src','zl-len','zl-mult','zl-entry','zl-invert','wf-on','wf-zone','wf-bars','st-strat','st-candles','w2-level','w2-line','w2-profit'];
function applyMode(s){document.querySelectorAll('.wff').forEach(e=>e.style.display=(s==='wa'||s==='w2'||s==='wx')?'none':'');const st=s==='ha'||s==='w2'||s==='wx'||s==='wd'||s==='zl';document.querySelectorAll('.zlf').forEach(e=>e.style.display=s==='zl'?'':'none');document.querySelectorAll('.wdf').forEach(e=>e.style.display=s==='wd'?'':'none');document.querySelectorAll('.w2f').forEach(e=>e.style.display=(s==='w2'||s==='wx')?'':'none');document.querySelectorAll('.w2lf').forEach(e=>{if(s==='wx')e.style.display='none'});document.querySelectorAll('.zonef').forEach(e=>e.style.display=(s==='w2'||s==='wx'||s==='wd'||s==='zl')?'none':'');$('sigrow').style.display=st?'none':'';$('siglab').textContent=s==='zl'?'Einstieg bei Zero Lag Trend (Linien-Kreuzung im Trend bzw. Trendwechsel, Einstellung oben)':s==='wd'?'Einstieg bei Wellenanker-Divergenz (Bestätigungs-Kerze): Long = Kurs tiefer, Welle höher · Short = Kurs höher, Welle tiefer':s==='ha'?'Einstieg bei Heikin-Ashi-Farbwechsel (grün = Long, rot = Short)':s==='w2'?'Einstieg bei Level-Durchbruch · TP bei Gegenkreuzung der Linien':s==='wx'?'Jede Kreuzung der beiden Linien = Wechsel (Long ↔ Short), egal wo':'Einstieg bei Signal';['leg1','leg2'].forEach(i=>$(i).style.display=st?'none':'')}
function waBusy(){return WA_IDS.some(i=>document.activeElement===$(i))}
function fillWa(w){$('wa-n1').value=w.n1;$('wa-n2').value=w.n2;$('wa-z1').value=w.z1;$('wa-src').value=w.src;$('st-strat').value=w.strat||'wa';$('st-candles').value=w.candles||'normal';$('w2-level').value=w.w2_level;$('w2-line').value=w.w2_line||'signal';$('w2-profit').value=String(!!w.w2_profit);$('wd-os').value=w.wd_os;$('wd-ob').value=w.wd_ob;$('wd-pivot').value=w.wd_pivot;$('wd-maxr').value=w.wd_maxr;$('wd-line').value=w.wd_line||'wt2';$('wd-hidden').value=String(!!w.wd_hidden);$('zl-len').value=w.zl_len;$('zl-mult').value=w.zl_mult;$('zl-entry').value=w.zl_entry||'signal';$('zl-invert').value=String(!!w.zl_invert);$('wf-on').value=String(!!w.wf_on);$('wf-zone').value=w.wf_zone;$('wf-bars').value=w.wf_bars}
async function saveWa(){
 const body={n1:$('wa-n1').value,n2:$('wa-n2').value,z1:String($('wa-z1').value).replace(',','.'),src:$('wa-src').value,strat:$('st-strat').value,candles:$('st-candles').value,w2_level:String($('w2-level').value).replace(',','.'),w2_line:$('w2-line').value,w2_profit:$('w2-profit').value,wd_os:String($('wd-os').value).replace(',','.'),wd_ob:String($('wd-ob').value).replace(',','.'),wd_pivot:$('wd-pivot').value,wd_maxr:$('wd-maxr').value,wd_line:$('wd-line').value,wd_hidden:$('wd-hidden').value,zl_len:$('zl-len').value,zl_mult:String($('zl-mult').value).replace(',','.'),zl_entry:$('zl-entry').value,zl_invert:$('zl-invert').value,wf_on:$('wf-on').value,wf_zone:String($('wf-zone').value).replace(',','.'),wf_bars:$('wf-bars').value};
 try{const r=await api('/api/scalp/auto',{coin,wa:body});toast(r.persistent?'Einstellungen für '+coin+' gespeichert (Autotrade startet mit neuer Basislinie)':'Übernommen, aber NICHT dauerhaft gespeichert (kein Redis erreichbar) – nach Neustart weg',!r.persistent);loadedKey=null;waKey='';loadChart()}
 catch(e){toast(e.message,true)}
}
WA_IDS.forEach(i=>$(i).addEventListener('change',saveWa));

/* ---------- Handy: Einstellungen einklappen + feste Leiste unten ---------- */
(function(){const d=$('cfgbox');if(d)d.open=window.innerWidth>760;
 const map={mLong:'bLong',mShort:'bShort',mRev:'bRev',mClose:'bClose'};
 Object.keys(map).forEach(k=>$(k).addEventListener('click',()=>{const t=$(map[k]);if(!t.disabled)t.click()}));
 function sync(){try{$('mpill').textContent=$('posPill').textContent;$('mpill').className=$('posPill').className;
  const pnl=$('pPnl').textContent;$('mpnl').textContent=pnl&&pnl!=='–'?'P/L '+pnl:'';$('mpnl').style.color=getComputedStyle($('pPnl')).color;
  $('mcoin').textContent=$('cname').textContent+' '+$('cprice').textContent;
  $('mRev').disabled=$('bRev').disabled;$('mClose').disabled=$('bClose').disabled}catch(e){}}
 setInterval(sync,600);sync()})();

/* ---------- Aktionen ---------- */
function switchCoin(c){if(c===coin)return;coin=c;ls('scalp_coin',c);loadedKey=null;ST=null;['entry','tp','sl'].forEach(k=>setLine(k,null));resetChart();autoDirty=false;$('cname').textContent=c;pollStatusOnce();loadChart()}
function renderTfBar(){$('tfbar').innerHTML=TFS.map(t=>'<button data-t="'+t+'" class="'+(t===tf?'on':'')+'">'+t+'</button>').join('');
 document.querySelectorAll('#tfbar button').forEach(b=>b.addEventListener('click',async()=>{tf=b.dataset.t;ls('scalp_tf',tf);loadedKey=null;renderTfBar();loadChart();
  if(ST&&ST.coin&&ST.coin.auto.enabled){try{await api('/api/scalp/auto',{coin,tf});toast('Autotrade folgt jetzt '+tf+' (neue Basislinie)')}catch(e){toast(e.message,true)}pollStatusOnce()}}))}
async function order(dir){
 const c=ST&&ST.coin;if(!c)return;
 const usd=parseFloat($('o-usd').value.replace(',','.'))||null;
 const bs=[$('bLong'),$('bShort')];bs.forEach(b=>b.disabled=true);toast('Market-Order gesendet …');
 try{await api('/api/scalp/order',{coin,direction:dir,usd});toast((dir==='long'?'Long':'Short')+' Market-Order gesendet'+(c.dry_run?' (Dry-Run)':'')+' – Position erscheint nach der Börsen-Bestätigung')}catch(e){toast(e.message,true)}
 bs.forEach(b=>b.disabled=false);pollStatusOnce();
}
$('bLong').addEventListener('click',()=>order('long'));$('bShort').addEventListener('click',()=>order('short'));
$('bRev').addEventListener('click',async()=>{$('bRev').disabled=true;try{const r=await api('/api/scalp/reverse',{coin});toast('Reverse → '+(r.direction==='long'?'Long':'Short'))}catch(e){toast(e.message,true)}pollStatusOnce()});
$('bClose').addEventListener('click',async()=>{$('bClose').disabled=true;toast('Schließen gesendet …');try{await api('/api/scalp/close',{coin});toast('Schließen als Market-Order gesendet')}catch(e){toast(e.message,true)}pollStatusOnce()});
async function autoSend(extra){
 const body=Object.assign({coin,tf,normal:$('a-normal').checked,strong:$('a-strong').checked,ext:$('a-ext').checked,long:$('a-long').checked,short:$('a-short').checked,
  usd:parseFloat($('a-usd').value.replace(',','.'))||0,tp_usd:parseFloat($('a-tp').value.replace(',','.'))||0,sl_usd:parseFloat($('a-sl').value.replace(',','.'))||0},extra||{});
 try{await api('/api/scalp/auto',body)}catch(e){toast(e.message,true)}
 autoDirty=false;pollStatusOnce();
}
['normal','strong','ext','long','short'].forEach(k=>$('a-'+k).addEventListener('change',()=>{$('c-'+k).classList.toggle('on',$('a-'+k).checked);autoDirty=true;autoSend()}));
['a-tp','a-sl','a-usd'].forEach(i=>$(i).addEventListener('change',()=>{autoDirty=true;autoSend()}));
$('autoSw').addEventListener('click',()=>{
 const c=ST&&ST.coin;if(!c)return;const turnOn=!c.auto.enabled;
 if(turnOn&&!c.dry_run&&!confirm('Autotrade LIVE einschalten?\n\nBei jedem passenden Signal ('+tf+') wird auf '+coin+' automatisch eine ECHTE Market-Order ausgeführt ('+c.notional+' USDC).')){return}
 autoSend({enabled:turnOn});
});
document.querySelectorAll('.q button[data-s]').forEach(b=>b.addEventListener('click',()=>{const n=window.__notional||0;if(n)$('o-usd').value=Math.round(n*parseFloat(b.dataset.s))}));
document.querySelectorAll('.inp').forEach(i=>i.addEventListener('focus',()=>setTimeout(()=>i.select(),0)));
renderTfBar();renderTfStates({});pollStatus();pollChart();
</script></body></html>
"""
