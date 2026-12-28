"""
greenblock.py - eigene Strategie "Green Block EMA" (entry_mode "green_block", Config-Praefix gb_*).

Optional Wellenanker-Filter (gb_wf_*): Welle ueber 0 -> nur Short erlaubt, unter 0 -> nur Long, sonst kein Trade.
Block-Stufe waehlbar (gb_level): "green" = Einheit/10, "yellow" = Einheit/100; Gelb handelt NUR im Wechsel-Modus
(kein TP), mit optionalem festem $-SL und "SL auf Einstieg ab X $ Gewinn" (gb_be_trigger_usd).

Nachbau des Pine-Indikators "Green Block EMA Signale": Der Kurs ist von gruenen Bloecken umgeben (Stufen im Abstand von
einer "Einheit" = 10^(floor(log10(Preis)) + Feinheit) / 10; je Einheit zwei Bloecke bei 0,2 und 0,8). Eine EMA (Standard 9) erzeugt
das Signal, sobald sie die OBERE Linie eines Blocks von unten nach oben kreuzt (BUY) bzw. die UNTERE Linie eines Blocks von oben
nach unten (SELL). Signale nur auf GESCHLOSSENEN Kerzen (kein Repaint). Optional "nur abwechselnd Buy / Sell".

Der Bot handelt im Wechsel-Modus (gb_exit_mode: flip = Gegensignal dreht die Position in einer Order, sltp_only = nur SL/TP).
Dazu: fester $-SL, Break-Even bei Gewinn ($), Ein-TP oder Teil-TPs (TP1/TP2/TP3 mit Prozent, SL auf Einstieg nach TP1, SL auf TP1 nach TP2).
"""

import asyncio
import itertools
import math
import random
import re
import time
import traceback

from bot_core import BOTS, debug_log, execute_entry, execute_exit, execute_reverse, execute_partial_exit
from strategies import (
    SUB_MINUTE_RESOLUTIONS, get_seconds_candles, fetch_candles_binance_multi,
    summarize_backtest_trades, _fetch_cached_mo7_backtest_candles, BACKTEST_MAX_CANDLES, _bt_close_trade,
)

EXIT_MODES = ("flip", "sltp_only")


def _res_seconds(res):
    if res in SUB_MINUTE_RESOLUTIONS:
        return SUB_MINUTE_RESOLUTIONS[res]
    try:
        n, u = int(res[:-1]), res[-1]
        return n * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}.get(u, 60)
    except (ValueError, TypeError, IndexError):
        return 60


def _poll_delay(res, st):
    per = _res_seconds(res)
    if st.get("position") is not None or per <= 60:
        return 1.0
    into = time.time() % per
    if into < 6:
        return 1.0
    return max(1.0, min(5.0, per - into - 0.5))


def _fl(cfg, key, default):
    v = cfg.get(key, default)
    try:
        return float(default if v in (None, "") else v)
    except (TypeError, ValueError):
        return float(default)


def _gb_params(cfg):
    em = cfg.get("gb_exit_mode", "flip")
    mode = cfg.get("gb_direction_mode", "both")
    yellow = cfg.get("gb_level", "green") == "yellow"
    p = {
        # Block-Stufe: gruen = Preis-Zehnerpotenz / 10, gelb = / 100 (10x feiner)
        "level": "yellow" if yellow else "green", "div": 100.0 if yellow else 10.0,
        "invert": bool(cfg.get("gb_invert", False)),   # Signal umdrehen: BUY -> SHORT, SELL -> LONG
        # Wellenanker-Filter: Welle ueber 0 -> nur SHORT erlaubt, unter 0 -> nur LONG erlaubt, sonst kein Trade
        "wf_on": bool(cfg.get("gb_wf_on", False)), "wf_tf": str(cfg.get("gb_wf_tf", "") or ""),
        "wf_line": "wt1" if cfg.get("gb_wf_line", "wt2") == "wt1" else "wt2",
        "wf_n1": max(1, min(100, int(_fl(cfg, "gb_wf_n1", 10)))), "wf_n2": max(1, min(200, int(_fl(cfg, "gb_wf_n2", 21)))),
        "wf_sig": max(1, min(50, int(_fl(cfg, "gb_wf_sig", 4)))), "wf_scale": max(0.1, min(5.0, _fl(cfg, "gb_wf_scale", 1.35))),
        "ema": max(1, min(500, int(_fl(cfg, "gb_ema_len", 9)))),
        # "Immer im Trade": jedes Kreuzen zaehlt als Signal (sonst bliebe man nach einem SL-Wechsel gegen den Trend stehen, weil gleiche Signale unterdrueckt werden)
        "only_flip": bool(cfg.get("gb_only_flip", True)) and cfg.get("gb_always_in", "off") not in ("sl", "all"),
        "instant": bool(cfg.get("gb_instant", True)),
        "real_entry": bool(cfg.get("gb_real_entry", True)),
        "fine": max(-2, min(2, int(_fl(cfg, "gb_fine_shift", 0)))),
        "width": max(0.1, min(5.0, _fl(cfg, "gb_width", 1.0))),
        "exit_mode": em if em in EXIT_MODES else "flip",
        "direction": mode if mode in ("both", "long_only", "short_only") else "both",
        "sl_usd": max(0.0, _fl(cfg, "gb_sl_usd", 0.0)), "tp_usd": max(0.0, _fl(cfg, "gb_tp_usd", 0.0)),
        "tp_mode": cfg.get("gb_tp_mode", "single") if cfg.get("gb_tp_mode", "single") in ("single", "partial", "zones") else "single",
        "tp1_usd": max(0.0, _fl(cfg, "gb_tp1_usd", 5.0)), "tp2_usd": max(0.0, _fl(cfg, "gb_tp2_usd", 10.0)), "tp3_usd": max(0.0, _fl(cfg, "gb_tp3_usd", 15.0)),
        "tp1_pct": max(1.0, min(100.0, _fl(cfg, "gb_tp1_pct", 33))), "tp2_pct": max(1.0, min(100.0, _fl(cfg, "gb_tp2_pct", 33))),
        "be_usd": max(0.0, _fl(cfg, "gb_be_trigger_usd", 0.0)),
        "be_plus": max(0.0, _fl(cfg, "gb_be_plus_usd", 0.0)),
        "always": cfg.get("gb_always_in", "off") if cfg.get("gb_always_in", "off") in ("off", "sl", "all") else "off",
        "sl_fill": bool(cfg.get("gb_sl_fill", True)), "sl_line": bool(cfg.get("gb_sl_line", False)), "sl_line_buf": max(0.0, _fl(cfg, "gb_sl_line_buf_usd", 0.0)),
        "be": bool(cfg.get("gb_be_after_tp1", True)), "sl_to_tp1": bool(cfg.get("gb_sl_to_tp1_on_tp2", True)),
    }
    if yellow:
        # Gelb: NUR Wechsel-Modus (Gegensignal dreht die Position), keine TPs. Erlaubt bleiben fester $-SL und
        # "SL auf Einstieg ab X $ Gewinn" (gb_be_trigger_usd, optional mit Aufschlag gb_be_plus_usd).
        p.update({"exit_mode": "flip", "tp_mode": "single", "tp_usd": 0.0})
    return p


def _gb_warm(p):
    return p["ema"] * 3 + 5


# ============================================================================
# SIGNALE (rein, ohne Netzwerk) - 1:1 die Pine-Logik
# ============================================================================
def _ema(vals, n):
    """Pine ta.ema: Startwert = erster Wert, danach alpha = 2/(n+1)."""
    a = 2.0 / (n + 1)
    out, prev = [], None
    for v in vals:
        prev = v if prev is None else a * v + (1 - a) * prev
        out.append(prev)
    return out


def _unit(price, fine, div=10.0):
    return math.pow(10, math.floor(math.log10(price)) + fine) / div


GB_TF_LIST = ('1m', '3m', '5m', '15m', '30m', '1h', '100m', '110m', '120m', '130m', '140m', '150m', '160m', '170m', '180m', '190m', '200m', '210m', '220m', '230m', '4h')   # Zeiteinheiten fuer den Zeiteinheiten-Test (100-230 Min. in 10er-Schritten, 4h = 240)
WF_RES_OK = GB_TF_LIST


def _wf_res(p, resolution):
    """Zeitrahmen des Wellenankers: eigener Wert, sonst der der Strategie (Sekunden-Zeitrahmen -> 1m)."""
    if p["wf_tf"] in WF_RES_OK:
        return p["wf_tf"]
    return "1m" if resolution in SUB_MINUTE_RESOLUTIONS else resolution


def _wf_warm(p):
    return p["wf_n1"] * 2 + p["wf_n2"] * 3 + p["wf_sig"] + 5


def _wt_series(c, p):
    """WaveTrend wie im Wellenanker (LazyBear): esa = EMA(Preis, n1), d = EMA(|Preis-esa|, n1), ci = (Preis-esa)/(0,015*d),
    wt1 = EMA(ci, n2) * Skalierung, wt2 = SMA(wt1, Signal). Gibt die gewaehlte Linie (wf_line) je Kerze zurueck."""
    n = len(c)
    esa = _ema(c, p["wf_n1"])
    d = _ema([abs(c[i] - esa[i]) for i in range(n)], p["wf_n1"])
    ci = [(c[i] - esa[i]) / (0.015 * d[i]) if d[i] > 0 else 0.0 for i in range(n)]
    wt1 = [v * p["wf_scale"] for v in _ema(ci, p["wf_n2"])]
    if p["wf_line"] == "wt1":
        return wt1
    out, run, sig = [], 0.0, p["wf_sig"]
    for i in range(n):
        run += wt1[i]
        if i >= sig:
            run -= wt1[i - sig]
        out.append(run / min(i + 1, sig))
    return out


def _wf_dir_ok(direction, v):
    """Ueber Null nur Short, unter Null nur Long; ohne Wert (oder genau 0) kein Trade."""
    if v is None:
        return False
    return (direction == "short" and v > 0) or (direction == "long" and v < 0)


def _wf_ok(direction, st, p):
    return (not p["wf_on"]) or _wf_dir_ok(direction, st.get("gb_wf_val"))


async def _gb_wf_refresh(symbol, st, cfg, p, resolution):
    """Live: Wellenanker-Wert der letzten ABGESCHLOSSENEN Kerze holen (gedrosselt) und in st["gb_wf_val"] ablegen."""
    now = time.time()
    if now < st.get("gb_wf_next", 0.0):
        return
    wres = _wf_res(p, resolution)
    st["gb_wf_next"] = now + max(5.0, min(30.0, _res_seconds(wres) / 6.0))
    data = await fetch_candles_binance_multi(symbol, wres, count_back=max(300, _wf_warm(p) * 4), market_type=cfg.get("binance_market_type", "spot"))
    if not data:
        return
    ts, closes = data[0][:-1], data[4][:-1]      # laufende Kerze nie auswerten
    if len(closes) < _wf_warm(p) + 2:
        return
    if (now * 1000 - ts[-1]) / 1000 > 3 * _res_seconds(wres) + 300:
        if st.get("gb_wf_val") is not None:
            debug_log(f"⚠️ [{symbol}] Green Block: Wellenanker-Kerzen veraltet ({wres}) - Filter sperrt bis neue Daten da sind.")
        st["gb_wf_val"] = None
        return
    vals = await asyncio.to_thread(_wt_series, closes, p)
    st["gb_wf_val"], st["gb_wf_ts"] = vals[-1], ts[-1]


def _wf_map(ts, wts, wcl, wres, p):
    """Je Strategie-Kerze (Beginn ts[i]) der Wellenanker-Wert der letzten dann ABGESCHLOSSENEN Wellenanker-Kerze (kein Vorgriff)."""
    vals = _wt_series(wcl, p)
    wms, warm = _res_seconds(wres) * 1000, _wf_warm(p)
    out, j = [None] * len(ts), -1
    for i, t in enumerate(ts):
        while j + 1 < len(wts) and wts[j + 1] + wms <= t:
            j += 1
        out[i] = vals[j] if j >= warm else None
    return out


async def _gb_wf_values(symbol, cfg, candles, p, resolution, days, max_candles):
    """Backtest: je Strategie-Kerze der Wellenanker-Wert der letzten zu Kerzenbeginn schon ABGESCHLOSSENEN Wellenanker-Kerze
    (kein Vorgriff). -> (liste, fehler)."""
    ts = candles[0]
    wres = _wf_res(p, resolution)
    if wres == resolution:
        wc = candles
    else:
        wc, err = await _fetch_cached_mo7_backtest_candles(symbol, wres, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
        if err:
            return None, f"Wellenanker-Kerzen ({wres}): {err}"
    wts, wcl = wc[0], wc[4]
    if len(wcl) < _wf_warm(p) + 2:
        return None, f"Zu wenig Kerzen für den Wellenanker-Filter ({wres})."
    return await asyncio.to_thread(_wf_map, ts, wts, wcl, wres, p), None


def _cross(prev, e, p):
    """Kreuzt die EMA (prev -> e) die obere Linie eines Blocks nach oben (up) bzw. die untere Linie nach unten (down)?"""
    unit = _unit(prev, p["fine"], p["div"])
    half = 0.02 * unit * p["width"]
    up = down = False
    for off in (0.2, 0.8):
        top = (math.ceil((e - half) / unit - off) - 1 + off) * unit + half
        if prev <= top and e > top:
            up = True
        bottom = (math.floor((e + half) / unit - off) + 1 + off) * unit - half
        if prev >= bottom and e < bottom:
            down = True
    return up, down


def _gb_line(ema, i, direction, p):
    """Die Blocklinie, die die EMA bei Kerze i gekreuzt hat (BUY: obere Linie nach oben, SELL: untere Linie nach unten) - oder None."""
    if i < 1:
        return None
    prev, e = ema[i - 1], ema[i]
    unit = _unit(prev, p["fine"], p["div"])
    half = 0.02 * unit * p["width"]
    if direction == "long":
        c = [(math.ceil((e - half) / unit - off) - 1 + off) * unit + half for off in (0.2, 0.8)]
        c = [x for x in c if prev <= x < e]
        return max(c) if c else None
    c = [(math.floor((e + half) / unit - off) + 1 + off) * unit - half for off in (0.2, 0.8)]
    c = [x for x in c if e < x <= prev]
    return min(c) if c else None


def gb_signals(c, p):
    """-> (buy[], sell[], ema[]). BUY: EMA kreuzt die obere Blocklinie nach oben; SELL: untere Blocklinie nach unten.
    Auswertung mit dem SCHLUSSKURS jeder Kerze (so auch live, wenn die letzte Kerze der aktuelle Preis ist -> Sofort-Signal)."""
    n = len(c)
    ema = _ema(c, p["ema"])
    warm = _gb_warm(p)
    buy, sell = [False] * n, [False] * n
    direction = 0
    for i in range(n):
        e = ema[i]
        prev = ema[i - 1] if i > 0 else e
        if i < warm or prev <= 0 or e <= 0:
            continue
        up, down = _cross(prev, e, p)
        b = up and (not p["only_flip"] or direction != 1)
        s = down and (not p["only_flip"] or direction != -1)
        if b and s:
            continue
        if b:
            buy[i], direction = True, 1
        elif s:
            sell[i], direction = True, -1
    return buy, sell, ema


def gb_signals_instant(h, l, c, p):
    """Backtest-Naeherung fuer "sofort ausloesen": Innerhalb der Kerze wird die EMA mit dem Hoch bzw. Tief gerechnet; kreuzt sie dabei
    eine Blocklinie, gilt das Signal sofort - zum Kurs, bei dem die EMA genau die Linie erreicht (begrenzt auf Tief..Hoch der Kerze).
    -> (buy[], sell[], px[]). Kann eine Kerze beides, entscheidet der Schlusskurs (Normalfall: nur eines)."""
    n = len(c)
    a = 2.0 / (p["ema"] + 1)
    ema = _ema(c, p["ema"])
    warm = _gb_warm(p)
    buy, sell, px, lines_out = [False] * n, [False] * n, [None] * n, [None] * n
    direction = 0
    for i in range(n):
        prev = ema[i - 1] if i > 0 else ema[i]
        if i < warm or prev <= 0:
            continue
        e_hi, e_lo = a * h[i] + (1 - a) * prev, a * l[i] + (1 - a) * prev
        up, _d1 = _cross(prev, e_hi, p)
        _u2, down = _cross(prev, e_lo, p)
        if up and down:
            up, down = _cross(prev, ema[i], p)
        b = up and (not p["only_flip"] or direction != 1)
        s = down and (not p["only_flip"] or direction != -1)
        if not (b or s):
            continue
        unit = _unit(prev, p["fine"], p["div"])
        half = 0.02 * unit * p["width"]
        e = e_hi if b else e_lo
        if b:
            lines = [(math.ceil((e - half) / unit - off) - 1 + off) * unit + half for off in (0.2, 0.8)]
            line = max(x for x in lines if prev <= x < e)
        else:
            lines = [(math.floor((e + half) / unit - off) + 1 + off) * unit - half for off in (0.2, 0.8)]
            line = min(x for x in lines if e < x <= prev)
        price = (line - (1 - a) * prev) / a      # Kurs, bei dem die EMA die Linie gerade erreicht
        price = min(h[i], max(l[i], price))
        lines_out[i] = line
        if b:
            buy[i], direction, px[i] = True, 1, price
        else:
            sell[i], direction, px[i] = True, -1, price
    return buy, sell, px, lines_out


# ============================================================================
# SL / TP
# ============================================================================
def _gb_be_px(direction, entry, size, p):
    """Break-Even-Preis: Einstieg, auf Wunsch um gb_be_plus_usd ($) ins Plus verschoben."""
    if p["be_plus"] > 0 and size and size > 0:
        return entry + (1 if direction == "long" else -1) * p["be_plus"] / size
    return entry


def _gb_levels(direction, entry, size, p, line=None):
    if not size or size <= 0:
        return None, None
    sgn = 1 if direction == "long" else -1
    sl = entry - sgn * p["sl_usd"] / size if p["sl_usd"] > 0 else None
    if p["sl_line"] and line is not None:
        s_ = line - sgn * p["sl_line_buf"] / size    # Long: unter der oberen Linie, Short: ueber der unteren Linie
        if p.get("sl_fill"):    # SL relativ zum ECHTEN Einstieg: der geplante Abstand Linie -> SL gilt ab dem tatsaechlichen Fill (Luecke/Slippage verschieben den SL mit)
            s_ = entry - sgn * p["sl_line_buf"] / size
        if (direction == "long" and s_ < entry) or (direction == "short" and s_ > entry):
            sl = s_
    tp = entry + sgn * p["tp_usd"] / size if (p["tp_usd"] > 0 and p["tp_mode"] == "single") else None
    return sl, tp


def _gb_zone_centers(price, fine, div=10.0):
    """Mitten der gruenen Bloecke (Stufen bei 0,2 und 0,8 je Einheit) rund um den Preis, aufsteigend."""
    unit = _unit(price, fine, div)
    k0 = math.floor(price / unit)
    return sorted((k0 + k + off) * unit for k in range(-3, 5) for off in (0.2, 0.8))


def _gb_zone_targets(direction, entry, fine, div=10.0):
    """Zonen-Ziele: TP1 = Mitte der naechsten Luecke zwischen zwei Zonen in Handelsrichtung (vor dem Preis), TP2 = Mitte der Luecke danach.
    -> (tp1, tp2)."""
    z = _gb_zone_centers(entry, fine, div)
    mids = [(z[i] + z[i + 1]) / 2.0 for i in range(len(z) - 1)]
    if direction == "long":
        ahead = [m for m in mids if m > entry]
        return ahead[0], ahead[1]
    ahead = [m for m in reversed(mids) if m < entry]
    return ahead[0], ahead[1]


def _gb_ladder(direction, entry, size, p):
    """Teil-TP-Leiter -> [(Preis, Prozent), ...]. Eine Stufe zaehlt nur, wenn ihr $-Wert > 0 UND groesser als die vorige aktive Stufe ist.
    Die LETZTE Stufe schliesst immer den Rest (100 %)."""
    if p["tp_mode"] == "zones":
        if not size or size <= 0:
            return []
        t1, t2 = _gb_zone_targets(direction, entry, p["fine"], p["div"])
        return [(t1, p["tp1_pct"]), (t2, p["tp2_pct"])]   # beide Teilverkaeufe; der Rest laeuft mit SL auf TP1 bis Gegensignal/SL
    if p["tp_mode"] != "partial" or not size or size <= 0:
        return []
    sgn = 1 if direction == "long" else -1
    out, prev = [], 0.0
    for usd, pct in ((p["tp1_usd"], p["tp1_pct"]), (p["tp2_usd"], p["tp2_pct"]), (p["tp3_usd"], 100.0)):
        if usd > prev:
            out.append([entry + sgn * usd / size, pct])
            prev = usd
    if out:
        out[-1][1] = 100.0
    return [(px, pc) for px, pc in out]


def _better(direction, cur, new):
    """Ist der neue Stop enger (in Gewinnrichtung) als der aktuelle? Ein Stop wird nie zurueckgenommen."""
    if new is None:
        return False
    if cur is None:
        return True
    return new > cur if direction == "long" else new < cur


def _allowed(target, p):
    return not ((target == "long" and p["direction"] == "short_only") or (target == "short" and p["direction"] == "long_only"))


def _gb_reset_state(st):
    st["gb_sl_price"] = None
    st["gb_tp_price"] = None
    st["gb_tps"] = []
    st["gb_tp_pcts"] = []
    st["gb_tp_done"] = 0
    st["gb_be"] = False
    st["gb_runner"] = False


def _set_levels(st, cfg, target, price, line=None):
    entry = st.get("avg_entry_price") or price
    size = st.get("total_coin_size") or 0
    p = _gb_params(cfg)
    st["gb_sl_price"], st["gb_tp_price"] = _gb_levels(target, entry, size, p, line)
    lad = _gb_ladder(target, entry, size, p)
    st["gb_tps"], st["gb_tp_pcts"], st["gb_tp_done"], st["gb_be"] = [x[0] for x in lad], [x[1] for x in lad], 0, False
    st["gb_runner"] = p["tp_mode"] == "zones"


async def _gb_reenter(symbol, closed_dir, price, kind):
    """"Immer im Trade": nach einem Ausstieg ueber SL/Break-Even (kind="sl") bzw. TP (kind="tp") sofort in die Gegenrichtung einsteigen."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    p = _gb_params(cfg)
    if p["always"] == "off" or (p["always"] == "sl" and kind != "sl") or not cfg.get("bot_active") or st["position"] is not None:
        return False
    opp = "short" if closed_dir == "long" else "long"
    if not _allowed(opp, p) or not _wf_ok(opp, st, p):
        return False
    debug_log(f"⚡ [{symbol}] Green Block immer im Trade: {closed_dir.upper()} beendet -> sofort {opp.upper()} @ {price}")
    await execute_entry(symbol, opp, price, is_add_on=False)
    if st["position"] is not None:
        _gb_reset_state(st)
        _set_levels(st, cfg, opp, price)
        st["gb_sl_cooldown_until"] = 0.0
        return True
    return False


async def check_gb_sl_tp(symbol, price):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    pos = st["position"]
    if pos is None or price is None:
        return
    p = _gb_params(cfg)
    sl, tp = st.get("gb_sl_price"), st.get("gb_tp_price")
    if sl is not None and ((pos == "long" and price <= sl) or (pos == "short" and price >= sl)):
        prot = st.get("gb_be")
        reason = "SL-TP1" if prot == "tp1" else "BREAKEVEN" if prot else "SL"
        debug_log(f"🚪 [{symbol}] Green Block {reason}: {pos.upper()} @ {price} (Ziel war {round(sl, 6)})")
        await execute_exit(symbol, price, reason)
        if st["position"] is None:
            if not prot:
                st["gb_sl_cooldown_until"] = time.time() + cfg.get("gb_sl_cooldown_seconds", 30)
            _gb_reset_state(st)
            await _gb_reenter(symbol, pos, price, "sl")
        return
    if p["be_usd"] > 0 and not st.get("gb_be") and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0:
        entry_, size_ = st["avg_entry_price"], st["total_coin_size"]
        pnl_ = ((price - entry_) if pos == "long" else (entry_ - price)) * size_
        be_px = _gb_be_px(pos, entry_, size_, p)
        if pnl_ >= p["be_usd"] and _better(pos, st.get("gb_sl_price"), be_px):
            st["gb_sl_price"], st["gb_be"] = be_px, "be"
            debug_log(f"📡 [{symbol}] Green Block: {round(pnl_, 2)} $ Gewinn erreicht (Ziel {p['be_usd']:g} $) - SL auf Break-Even {round(be_px, 6)}" + (f" (+{p['be_plus']:g} $)" if p["be_plus"] > 0 else ""))
    tps = st.get("gb_tps") or []
    if tps:
        pcts = st.get("gb_tp_pcts") or []
        done = int(st.get("gb_tp_done") or 0)
        while done < len(tps) and ((pos == "long" and price >= tps[done]) or (pos == "short" and price <= tps[done])):
            pct = pcts[done] if done < len(pcts) else 100.0
            runner = bool(st.get("gb_runner"))
            if (done == len(tps) - 1 and not runner) or pct >= 99.5:
                debug_log(f"🎯 [{symbol}] Green Block TP{done + 1} (Rest): {pos.upper()} @ {price}")
                await execute_exit(symbol, price, f"TP{done + 1}")
                if st["position"] is None:
                    _gb_reset_state(st)
                    await _gb_reenter(symbol, pos, price, "tp")
                return
            if not await execute_partial_exit(symbol, price, pct / 100.0, f"TP{done + 1}"):
                return
            done += 1
            st["gb_tp_done"] = done
            debug_log(f"📡 [{symbol}] Green Block TP{done} erreicht - {pct:g}% geschlossen")
            be_px = _gb_be_px(pos, st["avg_entry_price"], st.get("total_coin_size") or 0, p) if st.get("avg_entry_price") else None
            if done == 1 and p["be"] and be_px is not None and _better(pos, st.get("gb_sl_price"), be_px):
                st["gb_sl_price"], st["gb_be"] = be_px, "be"
                debug_log(f"📡 [{symbol}] Green Block TP1 erreicht - SL auf Break-Even")
            elif done == 2 and p["sl_to_tp1"] and _better(pos, st.get("gb_sl_price"), tps[0]):
                st["gb_sl_price"], st["gb_be"] = tps[0], "tp1"
                debug_log(f"📡 [{symbol}] Green Block TP2 erreicht - SL auf TP1")
        return
    if tp is not None and ((pos == "long" and price >= tp) or (pos == "short" and price <= tp)):
        debug_log(f"🎯 [{symbol}] Green Block TP: {pos.upper()} @ {price} (Ziel war {round(tp, 6)})")
        await execute_exit(symbol, price, "TP")
        if st["position"] is None:
            _gb_reset_state(st)
            await _gb_reenter(symbol, pos, price, "tp")


async def check_gb_signal(symbol, buy_i, sell_i, price, line=None):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    if not cfg["bot_active"] or price is None:
        return
    p = _gb_params(cfg)
    pos = st["position"]
    tri = None if (buy_i and sell_i) else "long" if buy_i else "short" if sell_i else None
    if tri is None:
        return
    sig_lbl = "BUY" if tri == "long" else "SELL"
    if p["invert"]:
        tri = "short" if tri == "long" else "long"   # invertiert: BUY-Signal -> SHORT, SELL-Signal -> LONG
        line = None                                   # die Trigger-Linie passt nicht zur umgedrehten Richtung
    if pos is None:
        if not _allowed(tri, p) or time.time() < st.get("gb_sl_cooldown_until", 0.0):
            return
        if not _wf_ok(tri, st, p):
            wv = st.get("gb_wf_val")
            debug_log(f"⛔ [{symbol}] Green Block Wellenanker-Filter: {sig_lbl}-Signal ({tri.upper()}) nicht erlaubt - Wellenanker {round(wv, 2) if wv is not None else 'n/a'} (über 0 nur Short, unter 0 nur Long)")
            return
        debug_log(f"📡 [{symbol}] Green Block Einstieg: {sig_lbl}-Signal{' (invertiert)' if p['invert'] else ''} -> {tri.upper()} @ {price}")
        await execute_entry(symbol, tri, price, is_add_on=False)
        if st["position"] is not None:
            _gb_reset_state(st)
            _set_levels(st, cfg, tri, price, line)
        return
    if tri == pos or p["exit_mode"] == "sltp_only":
        return
    if _allowed(tri, p) and _wf_ok(tri, st, p):
        debug_log(f"🔄 [{symbol}] Green Block Flip: {pos.upper()} -> {tri.upper()} @ {price}")
        if await execute_reverse(symbol, price, "GB-FLIP", size_multiplier=1.0):
            _gb_reset_state(st)
            _set_levels(st, cfg, tri, price, line)
    else:
        debug_log(f"🚪 [{symbol}] Green Block Gegensignal (Richtung bzw. Wellenanker-Filter gesperrt): {pos.upper()} schließen @ {price}")
        await execute_exit(symbol, price, "GB-EXIT-DIR")
        if st["position"] is None:
            _gb_reset_state(st)


async def gb_poll_loop(symbol):
    """Green Block live: wertet NUR abgeschlossene Kerzen aus; SL/TP laufend gegen den Live-Preis."""
    b = BOTS[symbol]
    last_processed_ts = None
    last_heartbeat = 0.0
    cache_ts, cache_c = None, None      # zuletzt geholte GESCHLOSSENE Kerzen (fuer die Sofort-Auswertung zwischen den Kerzenschluessen)
    handled = set()                     # (Kerzen-Zeit, Richtung): ein Sofort-Signal pro Kerze und Richtung
    while True:
        try:
            cfg = b["config"]
            if cfg["entry_mode"] == "ema_angle":      # eigene Strategie "EMA Winkel"
                await ea_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "block_ema":      # eigene Strategie "Block EMA Staffel" (blockema.py)
                from blockema import bk_step
                await bk_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "ema_target":  # eigene Strategie "EMA Target" (ema_target.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from ema_target import et_step
                await et_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "tmo_scalper":  # eigene Strategie "TMO Scalper" (tmo_scalper.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from tmo_scalper import tm_step
                await tm_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "winkel3":  # eigene Strategie "Winkel 3" (winkel3.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from winkel3 import w3_step
                await w3_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "liq_scalp":  # eigene Strategie "Liquidity Scalping" (liq_scalp.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from liq_scalp import ls_step
                await ls_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "winkel_kombi":  # eigene Strategie "Winkel Kombi" (winkel_kombi.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from winkel_kombi import wk_step
                await wk_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "mf_winkel":  # eigene Strategie "MF Winkel" (mf_winkel.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from mf_winkel import mw_step
                await mw_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "phenomenon":  # eigene Strategie "PHENOMENON V1" (phenomenon.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from phenomenon import ph_step
                await ph_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "recovery_zones":  # eigene Strategie "Strong Recovery Zones" (recoveryzones.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from recoveryzones import rz_step
                await rz_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "hoss_kombi":     # eigene Strategie "Hoss Kombi" (hosskombi.py; Positionsverwaltung aus der EMA-Winkel-Engine)
                from hosskombi import hk_step
                await hk_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "green_grid":     # eigene Strategie "Green Block Grid" (live: Kurs-Beruehrung der Zonen)
                await gg_step(symbol)
                await asyncio.sleep(1.0)
                continue
            if cfg["entry_mode"] == "green_block" and cfg["bot_active"] and b["state"].get("session_started"):
                resolution = cfg.get("gb_resolution", "5m")
                p = _gb_params(cfg)
                res_s = _res_seconds(resolution)
                min_needed = _gb_warm(p) + 2
                needed_bars = min(1000, max(300, p["ema"] * 6, min_needed * 2))
                st = b["state"]
                if p["wf_on"]:
                    await _gb_wf_refresh(symbol, st, cfg, p, resolution)
                closed_ts = None
                _need_fetch = True
                if resolution in SUB_MINUTE_RESOLUTIONS:
                    local = get_seconds_candles(st, SUB_MINUTE_RESOLUTIONS[resolution], needed_bars)
                    if local:
                        closed_ts, closed_o, closed_h, closed_l, closed_c = local
                        sec_len = SUB_MINUTE_RESOLUTIONS[resolution]
                        if closed_ts and closed_ts[-1] + sec_len * 1000 > time.time() * 1000:   # laufende Kerze nie auswerten
                            closed_ts, closed_c = closed_ts[:-1], closed_c[:-1]
                else:
                    _need_fetch = last_processed_ts is None or (time.time() % res_s) < 6 or res_s <= 60
                    data = await fetch_candles_binance_multi(symbol, resolution, count_back=needed_bars, market_type=cfg.get("binance_market_type", "spot")) if _need_fetch else None
                    if data:
                        timestamps, opens, highs, lows, closes = data[:5]
                        closed_ts, closed_c = timestamps[:-1], closes[:-1]

                now = time.time()
                due_heartbeat = now - last_heartbeat > 300
                if st["position"] is not None and st["last_price"] is not None:
                    await check_gb_sl_tp(symbol, st["last_price"])

                if closed_ts and len(closed_c) > min_needed:
                    age = (now * 1000 - closed_ts[-1]) / 1000
                    if age > 300 + res_s:
                        debug_log(f"⚠️ [{symbol}] Green Block: letzte Kerze wirkt veraltet ({round(age)}s alt, Auflösung {resolution}) - überspringe Durchlauf.")
                        closed_ts = None
                    elif st["last_price"] is not None and closed_c[-1] and abs(closed_c[-1] - st["last_price"]) / st["last_price"] * 100 > 2.0:
                        debug_log(f"⚠️ [{symbol}] Green Block: Kerzendaten unplausibel (Kerze {closed_c[-1]} vs. Live {st['last_price']}) - überspringe Durchlauf.")
                        closed_ts = None

                if closed_ts and len(closed_c) > min_needed:
                    cache_ts, cache_c = closed_ts, closed_c
                if p["instant"] and cache_ts:
                    lp = st["last_price"]
                    fresh = (now * 1000 - cache_ts[-1]) / 1000 <= 2 * res_s + 300
                    if lp is not None and fresh and len(cache_c) > min_needed:
                        ibuy, isell, _e = await asyncio.to_thread(gb_signals, cache_c + [lp], p)
                        tri_i = None if (ibuy[-1] and isell[-1]) else "long" if ibuy[-1] else "short" if isell[-1] else None
                        key = (cache_ts[-1] + res_s * 1000, tri_i)   # Zeit der LAUFENDEN Kerze (so wie sie spaeter beim Schluss heisst)
                        if tri_i is not None and key not in handled:
                            handled.add(key)
                            if len(handled) > 50:
                                handled = {k for k in handled if k[0] > cache_ts[-1]}
                            debug_log(f"⚡ [{symbol}] Green Block Sofort-Signal ({'BUY' if tri_i == 'long' else 'SELL'}) @ {lp} - EMA kreuzt die Blocklinie während der laufenden Kerze")
                            await check_gb_signal(symbol, tri_i == "long", tri_i == "short", lp, _gb_line(_e, len(_e) - 1, tri_i, p))

                if closed_ts and len(closed_c) > min_needed and (last_processed_ts is None or closed_ts[-1] > last_processed_ts):
                    buy, sell, ema = await asyncio.to_thread(gb_signals, closed_c, p)
                    if due_heartbeat:
                        last_heartbeat = now
                        debug_log(f"💓 [{symbol}] Green Block aktiv ({'GELB' if p['level'] == 'yellow' else 'GRÜN'}): {resolution}, EMA {p['ema']}, Ausstieg={p['exit_mode']}, "
                                  f"SL=${p['sl_usd']} TP=${p['tp_usd']} BE=${p['be_usd']}, Preis={closed_c[-1]}, EMA={round(ema[-1], 6)}"
                                  + (f", Wellenanker({p['wf_line']})={round(st['gb_wf_val'], 2) if st.get('gb_wf_val') is not None else 'n/a'}" if p["wf_on"] else ""))
                    if last_processed_ts is None:
                        new_indices, first_run = [len(closed_ts) - 1], True
                    else:
                        new_indices, first_run = [i for i in range(len(closed_ts)) if closed_ts[i] > last_processed_ts], False
                    for idx in new_indices:
                        price_i = st["last_price"] if (idx == len(closed_ts) - 1 and st["last_price"] is not None) else closed_c[idx]
                        last_processed_ts = closed_ts[idx]
                        if first_run:
                            continue   # erste Kerze nach dem Start nur merken (kein Einstieg auf ein altes Signal)
                        tri_c = None if (buy[idx] and sell[idx]) else "long" if buy[idx] else "short" if sell[idx] else None
                        if p["instant"] and tri_c is not None and (closed_ts[idx], tri_c) in handled:
                            continue   # schon beim Kreuzen sofort gehandelt
                        await check_gb_signal(symbol, buy[idx], sell[idx], price_i, _gb_line(ema, idx, tri_c, p) if tri_c else None)
                elif due_heartbeat and not closed_ts and (resolution in SUB_MINUTE_RESOLUTIONS or _need_fetch):
                    last_heartbeat = now
                    debug_log(f"⏳ [{symbol}] Green Block wartet: keine Kerzen erhalten (Auflösung {resolution})")
                if time.time() - last_heartbeat > 300:   # Lebenszeichen auch zwischen Kerzenschluessen (bei langen Zeitrahmen sonst stundenlang still)
                    last_heartbeat = time.time()
                    wv = st.get("gb_wf_val")
                    debug_log(f"🟢 [{symbol}] Green Block läuft ({'GELB' if p['level'] == 'yellow' else 'GRÜN'}{', invertiert' if p['invert'] else ''}): {resolution}, EMA {p['ema']}, "
                              f"Position={st['position'] or 'flach'}, Preis={st.get('last_price')}"
                              + (f", Wellenanker({p['wf_line']})={round(wv, 2) if wv is not None else 'n/a'}" if p["wf_on"] else "") + " - wartet auf das nächste Signal")
            elif cfg["entry_mode"] == "green_block" and time.time() - last_heartbeat > 300:
                last_heartbeat = time.time()
                why = "Bot nicht gestartet (bot_active aus)" if not cfg["bot_active"] else "nach Neustart/Deploy noch nicht per Start-Knopf gestartet (session_started fehlt)"
                debug_log(f"⏸️ [{symbol}] Green Block pausiert: {why} - Stop und dann Start druecken")
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] Green Block-Abfrage fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        await asyncio.sleep(_poll_delay(b["config"].get("gb_resolution", "5m"), b["state"]))


# ============================================================================
# BACKTEST
# ============================================================================
def _gb_simulate(candles, cfg, buy, sell, start_i, p, entry_px=None, lines=None, wf=None):
    """Backtest-Gegenstueck zu check_gb_signal / check_gb_sl_tp: Einstieg/Flip zum Schlusskurs der Signalkerze, SL/TP ab der
    naechsten Kerze ueber Hoch/Tief (SL gewinnt bei Gleichzeitigkeit), Cooldown nach SL."""
    ts, h, l, c = candles[0], candles[2], candles[3], candles[4]
    n = len(c)
    margin, leverage = cfg["margin"], cfg["leverage"]
    cooldown_ms = cfg.get("gb_sl_cooldown_seconds", 30) * 1000
    position, trades, cool_until = None, [], None

    def allowed(d_, i_):   # Richtungsmodus + Wellenanker-Filter (wf[i] = Wert der zuletzt abgeschlossenen Wellenanker-Kerze)
        return _allowed(d_, p) and (not p["wf_on"] or (wf is not None and _wf_dir_ok(d_, wf[i_])))

    def open_pos(direction, price, i):
        size = (margin * leverage) / price
        sl, tp = _gb_levels(direction, price, size, p, lines[i] if (lines and not p["invert"]) else None)
        return {"dir": direction, "entry": price, "size": size, "entry_i": i, "sl": sl, "tp": tp,
                "tps": _gb_ladder(direction, price, size, p), "done": 0, "prot": False}

    for i in range(max(start_i, 1), n):
        if position is not None and position["entry_i"] < i:
            d, e, sl, tp = position["dir"], position["entry"], position["sl"], position["tp"]
            if sl is not None and ((d == "long" and l[i] <= sl) or (d == "short" and h[i] >= sl)):
                prot = position["prot"]
                _bt_close_trade(trades, d, e, sl, position["size"], i, position["entry_i"], "SL-TP1" if prot == "tp1" else "BREAKEVEN" if prot else "SL", ts=ts)
                position = None
                opp = "short" if d == "long" else "long"
                if p["always"] in ("sl", "all") and allowed(opp, i):
                    position = open_pos(opp, sl, i)
                elif not prot:
                    cool_until = ts[i] + cooldown_ms
            elif position["tps"]:
                lad = position["tps"]
                while position is not None and position["done"] < len(lad):
                    px, pct = lad[position["done"]]
                    if not ((d == "long" and h[i] >= px) or (d == "short" and l[i] <= px)):
                        break
                    k = position["done"]
                    if (k == len(lad) - 1 and p["tp_mode"] != "zones") or pct >= 99.5:
                        _bt_close_trade(trades, d, e, px, position["size"], i, position["entry_i"], f"TP{k + 1}", ts=ts)
                        position = None
                        opp = "short" if d == "long" else "long"
                        if p["always"] == "all" and allowed(opp, i):
                            position = open_pos(opp, px, i)
                        break
                    cs = position["size"] * pct / 100.0
                    _bt_close_trade(trades, d, e, px, cs, i, position["entry_i"], f"TP{k + 1}", ts=ts)
                    position["size"] -= cs
                    position["done"] = k + 1
                    if k == 0 and p["be"] and _better(d, position["sl"], _gb_be_px(d, e, position["size"], p)):
                        position["sl"], position["prot"] = _gb_be_px(d, e, position["size"], p), "be"
                    elif k == 1 and p["sl_to_tp1"] and _better(d, position["sl"], lad[0][0]):
                        position["sl"], position["prot"] = lad[0][0], "tp1"
            elif tp is not None and ((d == "long" and h[i] >= tp) or (d == "short" and l[i] <= tp)):
                _bt_close_trade(trades, d, e, tp, position["size"], i, position["entry_i"], "TP", ts=ts)
                position = None
                opp = "short" if d == "long" else "long"
                if p["always"] == "all" and allowed(opp, i):
                    position = open_pos(opp, tp, i)
            if position is not None and position["entry_i"] < i and p["be_usd"] > 0 and not position["prot"]:
                move = p["be_usd"] / position["size"]
                if (d == "long" and h[i] - position["entry"] >= move) or (d == "short" and position["entry"] - l[i] >= move):
                    position["sl"], position["prot"] = _gb_be_px(d, position["entry"], position["size"], p), "be"
        tri = None if (buy[i] and sell[i]) else "long" if buy[i] else "short" if sell[i] else None
        if tri is None:
            continue
        if p["invert"]:
            tri = "short" if tri == "long" else "long"
        price = entry_px[i] if (entry_px is not None and entry_px[i] is not None) else c[i]
        if position is None:
            if not allowed(tri, i) or (cool_until is not None and ts[i] < cool_until):
                continue
            position = open_pos(tri, price, i)
            continue
        if tri == position["dir"] or p["exit_mode"] == "sltp_only":
            continue
        ok = allowed(tri, i)
        _bt_close_trade(trades, position["dir"], position["entry"], price, position["size"], i, position["entry_i"], "GB-FLIP" if ok else "GB-EXIT-DIR", ts=ts)
        position = open_pos(tri, price, i) if ok else None
    if position is not None:
        _bt_close_trade(trades, position["dir"], position["entry"], c[n - 1], position["size"], n - 1, position["entry_i"], "END-OF-BACKTEST", ts=ts)
    return trades


async def run_gb_backtest(symbol, cfg, days, exclude_top_n=1):
    max_candles = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = cfg.get("gb_resolution", "5m")
    if resolution in SUB_MINUTE_RESOLUTIONS:
        max_candles = min(max_candles, 5000)
    p = _gb_params(cfg)
    candles, err = await _fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    warm = _gb_warm(p)
    if not candles or len(candles[4]) < warm + 50:
        return {"error": f"Zu wenig historische Kerzen für einen aussagekräftigen Backtest erhalten (mind. ~{warm + 50} nötig)."}
    ts = candles[0]
    wf = None
    if p["wf_on"]:
        wf, werr = await _gb_wf_values(symbol, cfg, candles, p, resolution, days, max_candles)
        if werr:
            return {"error": werr}
    if p["instant"]:
        buy, sell, px, lines = await asyncio.to_thread(gb_signals_instant, candles[2], candles[3], candles[4], p)
        if p["real_entry"]:      # Kurslücke: Kerze eröffnet schon jenseits der Linie -> Füllung zum Eröffnungskurs (wie Stop-Order), nicht an der Linie
            o_ = candles[1]
            px = [(None if px[k] is None else (max(px[k], o_[k]) if buy[k] else min(px[k], o_[k]) if sell[k] else px[k])) for k in range(len(px))]
    else:
        buy, sell, _ema_arr = await asyncio.to_thread(gb_signals, candles[4], p)
        lines = [(_gb_line(_ema_arr, i, "long" if buy[i] else "short", p) if (buy[i] or sell[i]) else None) for i in range(len(buy))]
        px = None
    trades = _gb_simulate(candles, cfg, buy, sell, warm, p, px, lines, wf)
    stats = summarize_backtest_trades(trades, exclude_top_n)
    usable_days = (ts[-1] - ts[warm]) / 86_400_000 if warm < len(ts) else 0
    result = {
        "symbol": symbol, "entry_mode": "green_block", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round(usable_days, 1),
        "candles_processed": len(ts) - warm, "candle_cap": max_candles, "cache_used": False,
        "note": f"Stufe: {'gelb (nur Wechsel)' if p['level'] == 'yellow' else 'grün'}{'; INVERTIERT (BUY-Signal = Short, SELL-Signal = Long)' if p['invert'] else ''}{'; Wellenanker-Filter an (' + p['wf_line'] + ', über 0 nur Short, unter 0 nur Long)' if p['wf_on'] else ''}; Signal: {'sofort (Naeherung ueber Hoch/Tief der Kerze)' if p['instant'] else 'bei Kerzenschluss'}; Ausstieg: {p['exit_mode']}; die ersten {warm} Kerzen dienen nur dem Einlaufen der EMA.",
        "signals_buy": sum(buy[warm:]), "signals_sell": sum(sell[warm:]),
        "stats": stats,
        "stats_long": summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }
    try:
        result["chart"], result["chart_trades"] = bt_chart_for(candles, trades, p)
    except Exception as e:      # der Chart ist nur Beigabe - ein Fehler darf den Backtest nicht kippen
        debug_log(f"⚠️ Backtest-Chart nicht erstellt: {e}")
    return result


def bt_chart_for(candles, trades, p, label_ema=True, max_bars=5000):
    """Chart-Daten fuer einen EMA-Block-Backtest: Kerzen (letzte max_bars), EMA-Linie, gruene Zonen im Kursbereich - und die Backtest-Trades
    als Einstiegs-/Ausstiegs-Zeilen (chart_trades), damit der Chart nach einem Backtest NUR die Backtest-Trades zeigt (nicht die Live-Trades)."""
    ts, o, h, l, c = candles[0], candles[1], candles[2], candles[3], candles[4]
    n = len(c)
    off = max(0, n - max_bars)
    ema = _ema(c, p["ema"])
    cs = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, n)]
    boxes = []
    lo_, hi_ = min(l[off:]), max(h[off:])
    if hi_ > 0:
        unit = _unit(hi_, p["fine"], p["div"])
        half = 0.02 * unit * abs(p["width"])
        t1, t2 = ts[off] // 1000, ts[n - 1] // 1000
        k0, k1 = math.floor(lo_ / unit) - 1, math.ceil(hi_ / unit) + 1
        if k1 - k0 <= 400:
            for k in range(k0, k1 + 1):
                for offs in (0.2, 0.8):
                    lvl = (k + offs) * unit
                    if lo_ - unit <= lvl <= hi_ + unit and lvl > 0:
                        boxes.append({"kind": "long", "state": "open", "armed": False, "t1": t1, "t2": t2, "top": lvl + half, "bottom": lvl - half})
    rows, seen = [], set()
    for t in trades:
        et, xi = t.get("entry_ts"), t.get("i")
        if et is None or not isinstance(xi, int) or not (0 <= xi < n):
            continue
        key = (et, t["dir"])
        if key not in seen:
            seen.add(key)
            rows.append({"dir": t["dir"], "exit": None, "entry_ts": et, "row_ts": et, "reason": "BUY" if t["dir"] == "long" else "SELL"})
        rows.append({"dir": t["dir"], "exit": t.get("exit"), "entry_ts": et, "exit_ts": ts[xi], "pnl": t.get("pnl", 0.0), "reason": t.get("reason")})
    chart = {"candles": cs, "wt1": [], "wt2": [], "markers": [], "levels": [], "boxes": boxes,
             "gb_lines": ([{"key": "gb_ema", "label": f"EMA {p['ema']}", "data": [{"time": ts[i] // 1000, "value": round(ema[i], 8)} for i in range(off, n)]}] if (label_ema and p["ema"] > 1) else []),
             "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": n}
    return chart, rows


# ============================================================================
# MONTE-CARLO: Kombinationen der AUSGEWAEHLTEN Werte (Raster, wenn der ganze Raum in die Durchlaeufe passt, sonst Zufall)
# ============================================================================
GB_MC_PARAMS = {   # Kurzschluessel (= Schluessel in _gb_params) -> (Config-Schluessel, Typ, Nachkommastellen)
    "ema": ("gb_ema_len", int, 0), "width": ("gb_width", float, 1),
    "sl_usd": ("gb_sl_usd", float, 2), "sl_line_buf": ("gb_sl_line_buf_usd", float, 2),
    "be_usd": ("gb_be_trigger_usd", float, 2), "be_plus": ("gb_be_plus_usd", float, 2),
    "tp_usd": ("gb_tp_usd", float, 2), "tp1_usd": ("gb_tp1_usd", float, 2), "tp2_usd": ("gb_tp2_usd", float, 2), "tp3_usd": ("gb_tp3_usd", float, 2),
    "tp1_pct": ("gb_tp1_pct", float, 0), "tp2_pct": ("gb_tp2_pct", float, 0),
}
GB_MC_MAX_RUNS = 1000
GB_MC_MIN_RELIABLE_TRADES = 5
GB_MC_TEST_FRACTION = 0.3
GB_MC_MAX_CANDLES = 80_000
GB_MC_TIME_BUDGET = 70
_GB_MC_ZERO_OK = ("sl_usd", "sl_line_buf", "be_usd", "be_plus", "tp_usd", "tp1_usd", "tp2_usd", "tp3_usd")


def _gb_mc_compute(candles, cfg, combos, base_p, start_i, exclude_top_n, deadline, wf=None):
    ts, h, l, c = candles[0], candles[2], candles[3], candles[4]
    n = len(c)
    split_ts = ts[start_i + int((n - start_i) * (1 - GB_MC_TEST_FRACTION))]
    sig_cache = {}

    def run_one(over):
        p = dict(base_p, **over)
        key = (p["ema"], p["width"])
        if key not in sig_cache:   # Signale haengen nur von EMA und Blockbreite ab, nicht von SL/TP
            if p["instant"]:
                _r = gb_signals_instant(h, l, c, p)
                if p.get("real_entry") and len(candles) > 1:
                    _o = candles[1]
                    _r = (_r[0], _r[1], [(None if _r[2][k] is None else (max(_r[2][k], _o[k]) if _r[0][k] else min(_r[2][k], _o[k]) if _r[1][k] else _r[2][k])) for k in range(len(_r[2]))], _r[3])
                sig_cache[key] = _r
            else:
                b_, s_, e_ = gb_signals(c, p)
                sig_cache[key] = (b_, s_, None, [(_gb_line(e_, i, "long" if b_[i] else "short", p) if (b_[i] or s_[i]) else None) for i in range(n)])
        buy, sell, px, lines = sig_cache[key]
        trades = _gb_simulate(candles, cfg, buy, sell, start_i, p, px, lines, wf)
        st = summarize_backtest_trades(trades, exclude_top_n)
        tr = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], exclude_top_n)
        te = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], exclude_top_n)
        row = {GB_MC_PARAMS[k][0]: p[k] for k in GB_MC_PARAMS}
        row.update({"trades": st["trades"], "win_rate_pct": st["win_rate_pct"], "total_pnl_usd": st["total_pnl_usd"],
                    "total_pnl_excl_top_n_usd": st["total_pnl_excl_top_n_usd"], "max_drawdown_usd": st["max_drawdown_usd"],
                    "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
        return row

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
        if len(sig_cache) > 40:
            sig_cache.clear()
    return out, run_one({})


def _gb_mc_valid(eff):
    if eff["tp_mode"] == "partial":
        return (eff["tp1_usd"] > 0 and (eff["tp2_usd"] == 0 or eff["tp2_usd"] > eff["tp1_usd"])
                and (eff["tp3_usd"] == 0 or eff["tp3_usd"] > max(eff["tp1_usd"], eff["tp2_usd"])))
    return True


async def run_gb_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    """vary: {'ema': (3, 12), 'width': (1, 4), ...}. Passt der ganze Raum (ganze Zahlen / Schritt 10^-Nachkommastellen) in 'runs',
    wird JEDE Kombination getestet (Raster), sonst zufaellig gezogen. Die aktuellen Einstellungen laufen IMMER als Referenz mit.
    Training (erste 70 %) / Test (letzte 30 %): 'robust' = in beiden im Plus."""
    base_p = _gb_params(cfg)
    resolution = cfg.get("gb_resolution", "5m")
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b) in vary.items():
            if k not in GB_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = GB_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b)))
            if (k in _GB_MC_ZERO_OK and lo < 0) or (k not in _GB_MC_ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (SL, TP, Break-Even und Abstände dürfen 0 sein)."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    if base_p["tp_mode"] != "partial" and any(k in ranges for k in ("tp1_usd", "tp2_usd", "tp3_usd", "tp1_pct", "tp2_pct")):
        return {"error": "TP1/TP2/TP3 wirken nur bei „Teil-TPs“. Bitte oben umstellen (oder die Haken entfernen)."}
    if base_p["tp_mode"] == "zones" and "tp_usd" in ranges:
        return {"error": "Der einzelne Take-Profit wirkt im Modus „Zonen“ nicht."}
    if base_p["tp_mode"] == "partial" and "tp_usd" in ranges:
        return {"error": "Der einzelne Take-Profit wirkt im Modus „Teil-TPs“ nicht - bitte stattdessen TP1/TP2/TP3 variieren."}
    if "sl_line_buf" in ranges and not base_p["sl_line"]:
        return {"error": "„Abstand zur Linie“ wirkt nur, wenn oben „SL an der Trigger-Linie“ auf An steht."}
    max_candles = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    if resolution in SUB_MINUTE_RESOLUTIONS:
        max_candles = min(max_candles, 5000)
    p_max = dict(base_p, **{k: ranges[k][1] for k in ranges if k in base_p})
    candles, err = await _fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    n = len(candles[4]) if candles else 0
    note = ""
    if n > GB_MC_MAX_CANDLES:
        candles = tuple(x[-GB_MC_MAX_CANDLES:] for x in candles)
        note = f"Hinweis: aus Speichergründen wurden nur die jüngsten {GB_MC_MAX_CANDLES} von {n} Kerzen getestet."
        n = GB_MC_MAX_CANDLES
    ts = candles[0]
    start_i = _gb_warm(p_max)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n} erhalten, die EMA braucht ~{start_i} Kerzen Einlaufzeit, danach sollten noch mind. 300 zum Testen übrig sein. Mehr Tage wählen."}
    runs = max(1, min(GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes = {}
    space = 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = GB_MC_PARAMS[k][1], GB_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = 10 ** -dec
            vals = [round(lo + i * step, dec) for i in range(int(round((hi - lo) / step)) + 1)] if dec > 0 else [float(x) for x in range(int(lo), int(hi) + 1)]
        axes[k] = vals
        space *= len(vals)
    base_key = tuple(base_p[k] for k in keys)
    combos = []
    if space <= runs + 1:
        for tup in itertools.product(*(axes[k] for k in keys)):
            if tup != base_key and _gb_mc_valid(dict(base_p, **dict(zip(keys, tup)))):
                combos.append(dict(zip(keys, tup)))
        note = (f"Raster: alle {space} Kombinationen werden getestet. " + note).strip()
    else:
        rng = random.Random(seed)
        seen = {base_key}
        for _ in range(runs * 30):
            if len(combos) >= runs:
                break
            over = {k: rng.choice(axes[k]) for k in keys}
            key = tuple(over[k] for k in keys)
            if key not in seen and _gb_mc_valid(dict(base_p, **over)):
                seen.add(key)
                combos.append(over)
        note = (f"Zufall: {len(combos)} von {space} möglichen Kombinationen gezogen (mehr Durchläufe = dichter). " + note).strip()
    wf = None
    if base_p["wf_on"]:
        wf, werr = await _gb_wf_values(symbol, cfg, candles, base_p, resolution, days, max_candles)
        if werr:
            return {"error": werr}
    deadline = time.time() + GB_MC_TIME_BUDGET
    results, baseline = await asyncio.to_thread(_gb_mc_compute, candles, cfg, combos, base_p, start_i, exclude_top_n, deadline, wf)
    reliable = [r for r in results if r["trades"] >= GB_MC_MIN_RELIABLE_TRADES]
    robust = [r for r in reliable if r["pnl_train"] > 0 and r["pnl_test"] > 0 and r["trades_test"] >= 3]
    best = sorted(results, key=lambda r: (r["trades"] >= GB_MC_MIN_RELIABLE_TRADES, r["total_pnl_usd"]), reverse=True)
    robust_sorted = sorted(robust, key=lambda r: r["pnl_test"], reverse=True)
    worst = sorted(results, key=lambda r: r["total_pnl_usd"])
    lowdd = []
    for r in reliable:
        dd = abs(r["max_drawdown_usd"] or 0)
        if r["total_pnl_usd"] <= 0 or (max_dd_usd > 0 and dd > max_dd_usd):
            continue
        lowdd.append(dict(r, pnl_dd_ratio=round(r["total_pnl_usd"] / dd, 2) if dd > 0 else 999.0))
    lowdd.sort(key=lambda r: (r["pnl_dd_ratio"], r["pnl_test"]), reverse=True)
    pnls = sorted(r["total_pnl_usd"] for r in reliable)
    usable_days = (ts[-1] - ts[start_i]) / 86_400_000
    if len(results) < len(combos):
        note += f" Zeitlimit erreicht: nur {len(results)} von {len(combos)} Kombinationen geschafft - Zeitraum verkürzen."
    return {
        "symbol": symbol, "resolution": resolution, "exit_mode": base_p["exit_mode"],
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round(usable_days, 1),
        "candles_processed": n, "min_reliable_trades": GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(GB_MC_TEST_FRACTION * 100),
        "varied": [GB_MC_PARAMS[k][0] for k in GB_MC_PARAMS if k in ranges], "note": note,
        "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": robust_sorted[:30], "results": best[:30], "worst_results": worst[:20],
    }


# ============================================================================
# MONTE-CARLO DER ZEITEINHEITEN: gleiche Einstellungen, jede gewaehlte Zeiteinheit im selben Zeitfenster
# ============================================================================
GB_TF_TIME_BUDGET = 90


def _agg_minutes(c1, k):
    """1m-Kerzen -> k-Minuten-Kerzen (an der Epoche ausgerichtet, nur vollstaendige Kerzen). -> (ts, o, h, l, c)"""
    ts, o, h, l, c = c1[0], c1[1], c1[2], c1[3], c1[4]
    if k <= 1:
        return (list(ts), list(o), list(h), list(l), list(c))
    bucket = k * 60000
    ot, oo, oh, ol, oc, cnt = [], [], [], [], [], []
    cur = None
    for i in range(len(ts)):
        b = ts[i] // bucket
        if b != cur:
            cur = b
            ot.append(b * bucket); oo.append(o[i]); oh.append(h[i]); ol.append(l[i]); oc.append(c[i]); cnt.append(1)
        else:
            if h[i] > oh[-1]:
                oh[-1] = h[i]
            if l[i] < ol[-1]:
                ol[-1] = l[i]
            oc[-1] = c[i]
            cnt[-1] += 1
    keep = [j for j in range(len(ot)) if cnt[j] == k]
    return tuple([x[j] for j in keep] for x in (ot, oo, oh, ol, oc))


def _gb_tf_one(c1, res, k, cfg, base_p, window_start, split_ts, exclude_top_n):
    c = _agg_minutes(c1, k)
    ts, h, l, cl = c[0], c[2], c[3], c[4]
    p = dict(base_p)
    start_i = next((i for i, t in enumerate(ts) if t >= window_start), len(ts))
    if len(cl) < _gb_warm(p) + 20 or len(cl) - start_i < 20:
        return None
    if p["instant"]:
        buy, sell, px, lines = gb_signals_instant(h, l, cl, p)
    else:
        buy, sell, e_ = gb_signals(cl, p)
        px = None
        lines = [(_gb_line(e_, i, "long" if buy[i] else "short", p) if (buy[i] or sell[i]) else None) for i in range(len(buy))]
    wf = None
    if p["wf_on"]:
        wres = _wf_res(p, res)
        wk = max(1, int(round(_res_seconds(wres) / 60)))
        wc = c if wk == k else _agg_minutes(c1, wk)
        wf = _wf_map(ts, wc[0], wc[4], wres, p)
    trades = _gb_simulate(c, cfg, buy, sell, start_i, p, px, lines, wf)
    stt = summarize_backtest_trades(trades, exclude_top_n)
    tr = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], exclude_top_n)
    te = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], exclude_top_n)
    dd = abs(stt["max_drawdown_usd"] or 0)
    return {"resolution": res, "minutes": k, "candles": len(cl) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
            "total_pnl_usd": stt["total_pnl_usd"], "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"],
            "max_drawdown_usd": stt["max_drawdown_usd"], "pnl_dd_ratio": round(stt["total_pnl_usd"] / dd, 2) if dd > 0 else None,
            "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"],
            "robust": 1 if (tr["total_pnl_usd"] > 0 and te["total_pnl_usd"] > 0 and te["trades"] >= 3) else 0}


async def run_gb_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    """Testet die aktuellen Einstellungen (EMA, Blockstufe, SL/BE/TP, Wellenanker-Filter ...) auf JEDER gewaehlten Zeiteinheit.
    Die Kerzen werden aus EINER 1m-Abfrage gebildet; alle Zeiteinheiten handeln im selben Zeitfenster (die EMA laeuft vorher ein,
    gemessen an der laengsten Zeiteinheit). Training = erste 70 %, Test = letzte 30 % des Fensters."""
    base_p = _gb_params(cfg)
    wanted = set(resolutions or [])
    tfs = [r for r in GB_TF_LIST if r in wanted]
    if not tfs:
        return {"error": "Bitte mindestens eine Zeiteinheit auswählen."}
    max_c = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    max_days = max(1, max_c // 1440)
    eff_days = min(days, max_days)
    c1, err = await _fetch_cached_mo7_backtest_candles(symbol, "1m", eff_days, max_c, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    if not c1 or len(c1[4]) < 500:
        return {"error": "Zu wenig 1m-Kerzen erhalten."}
    c1 = tuple(x[:-1] for x in c1[:5])           # laufende Kerze weglassen
    ts1 = c1[0]
    mins = {r: max(1, int(round(_res_seconds(r) / 60))) for r in tfs}
    warm_min = 0
    for r in tfs:
        w = _gb_warm(base_p) * mins[r]
        if base_p["wf_on"]:
            w = max(w, _wf_warm(base_p) * max(1, int(round(_res_seconds(_wf_res(base_p, r)) / 60))))
        warm_min = max(warm_min, w)
    window_start = ts1[0] + warm_min * 60000
    usable_days = (ts1[-1] - window_start) / 86_400_000
    if usable_days < 1:
        return {"error": f"Zu kurzer Zeitraum: die EMA braucht auf der langsamsten Zeiteinheit ~{round(warm_min / 1440, 1)} Tage Einlaufzeit. Mehr Tage wählen (mind. ~{int(warm_min / 1440) + 3}) oder die langsamen Zeiteinheiten abwählen."}
    split_ts = window_start + (ts1[-1] - window_start) * (1 - GB_MC_TEST_FRACTION)
    deadline = time.time() + GB_TF_TIME_BUDGET
    rows, skipped = [], []
    for r in tfs:
        if time.time() > deadline:
            skipped.append(r)
            continue
        row = await asyncio.to_thread(_gb_tf_one, c1, r, mins[r], cfg, base_p, window_start, split_ts, exclude_top_n)
        if row is None:
            skipped.append(r)
        else:
            row["current"] = 1 if r == cfg.get("gb_resolution") else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note = f"Alle Zeiteinheiten werden aus 1m-Kerzen gebildet (an der Uhrzeit ausgerichtet) und handeln im selben Fenster. Ausstieg {base_p['exit_mode']}, Stufe {base_p['level']}" \
           + (", invertiert" if base_p["invert"] else "") + (", Wellenanker-Filter an" if base_p["wf_on"] else "") + "."
    if eff_days < days:
        note += f" Hinweis: wegen der Kerzen-Obergrenze nur {eff_days} statt {days} Tage geladen."
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": base_p["exit_mode"], "requested_days": days, "days_loaded": round((ts1[-1] - ts1[0]) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(GB_MC_TEST_FRACTION * 100),
            "note": note, "results": rows, "robust_count": sum(r["robust"] for r in rows)}



# ============================================================================
# GREEN BLOCK GRID (entry_mode "green_grid", Config-Praefix gg_*) - eigene Strategie
# ============================================================================
# Zonen = die gruenen (oder gelben) Bloecke (je Einheit bei 0,2 und 0,8). Beruehrt der Kurs eine Zone, wird gekauft
# (Long ODER Short). Bei weiteren, noch unbenutzten Zonen im Minus wird nachgekauft. Beruehrt der Kurs spaeter wieder
# eine Zone UND die Gesamtposition ist im Plus, wird ALLES verkauft; sonst wird auf die naechste Zone gewartet.
GG_DIRECTIONS = ("both", "long_only", "short_only")


def _gg_params(cfg):
    yellow = cfg.get("gg_level", "green") == "yellow"
    d = cfg.get("gg_direction", "both")
    return {
        "level": "yellow" if yellow else "green", "div": 100.0 if yellow else 10.0,
        "fine": max(-2, min(2, int(_fl(cfg, "gg_fine_shift", 0)))),
        "width": max(0.01, min(5.0, _fl(cfg, "gg_width", 0.1))),
        "direction": d if d in GG_DIRECTIONS else "both",
        "max_entries": max(1, min(50, int(_fl(cfg, "gg_max_entries", 5)))),
        "min_profit": max(0.0, _fl(cfg, "gg_min_profit_usd", 0.0)),
        "sl_usd": max(0.0, _fl(cfg, "gg_sl_usd", 0.0)),
    }


def _gg_reset_state(st):
    st["gg_used"] = []


def _gg_zones(a, b, p):
    """Zonen (lo, hi, level), in die der Kurs auf dem Weg a -> b NEU eintritt (a liegt noch nicht im Band), in Laufrichtung geordnet."""
    if a == b or min(a, b) <= 0:
        return []
    lo_p, hi_p = (a, b) if a < b else (b, a)
    unit = _unit((a + b) / 2.0, p["fine"], p["div"])
    half = 0.02 * unit * p["width"]
    k0, k1 = math.floor(lo_p / unit) - 1, math.floor(hi_p / unit) + 1
    if k1 - k0 > 400:   # Sicherung bei riesigen Luecken: nur die Zonen nahe am Endpunkt
        if b >= a:
            k0 = k1 - 400
        else:
            k1 = k0 + 400
    out = []
    for k in range(k0, k1 + 1):
        for off in (0.2, 0.8):
            lvl = (k + off) * unit
            if lvl <= 0:
                continue
            lo_z, hi_z = lvl - half, lvl + half
            if hi_z < lo_p or lo_z > hi_p or (lo_z <= a <= hi_z):
                continue
            out.append((lo_z, hi_z, lvl))
    out.sort(key=lambda z: z[2], reverse=(b < a))
    return out


def _gg_entry_dir(p, approach):
    """Richtung des Erst-Kaufs: Long-/Short-Modus fest, bei "both": von oben in die Zone gefallen -> Long, von unten angestiegen -> Short."""
    if p["direction"] == "long_only":
        return "long"
    if p["direction"] == "short_only":
        return "short"
    return "long" if approach == "down" else "short"


def _gg_pnl(direction, avg, size, price):
    return ((price - avg) if direction == "long" else (avg - price)) * size


async def _gg_handle_touch(symbol, level, approach, price, p):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    pos = st["position"]
    key = round(level, 8)
    used = st.get("gg_used")
    if used is None:
        used = st["gg_used"] = []
    if pos is None:
        d = _gg_entry_dir(p, approach)
        debug_log(f"📡 [{symbol}] Green Block Grid: Zone {round(level, 6)} berührt ({'von oben' if approach == 'down' else 'von unten'}) -> {d.upper()} @ {price}")
        await execute_entry(symbol, d, price, is_add_on=False)
        if st["position"] is not None:
            st["gg_used"] = [key]
        return
    avg, size = st.get("avg_entry_price"), st.get("total_coin_size") or 0
    if not avg or size <= 0:
        return
    pnl = _gg_pnl(pos, avg, size, price)
    if pnl > 0 and pnl >= p["min_profit"]:
        debug_log(f"🎯 [{symbol}] Green Block Grid: Zone {round(level, 6)} berührt, Position im Plus ({round(pnl, 2)} $) -> alles verkaufen @ {price}")
        await execute_exit(symbol, price, "GG-TP")
        if st["position"] is None:
            st["gg_used"] = []
        return
    if pnl < 0 and key not in used and len(used) < p["max_entries"]:
        debug_log(f"📡 [{symbol}] Green Block Grid: Zone {round(level, 6)} berührt, Position im Minus ({round(pnl, 2)} $) -> Nachkauf {len(used) + 1}/{p['max_entries']} ({pos.upper()}) @ {price}")
        before = st.get("entry_count")
        await execute_entry(symbol, pos, price, is_add_on=True)
        if st.get("entry_count") != before:
            used.append(key)
        return
    why = "Zone schon benutzt" if key in used else "Maximum an Käufen erreicht" if pnl < 0 else "noch nicht im Plus"
    debug_log(f"⏳ [{symbol}] Green Block Grid: Zone {round(level, 6)} berührt - {why} (PnL {round(pnl, 2)} $) -> warte auf die nächste Zone")


async def gg_step(symbol):
    """Ein Live-Durchlauf (ca. jede Sekunde): Kurs-Segment seit dem letzten Durchlauf auf Zonen-Beruehrungen pruefen."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    p = _gg_params(cfg)
    price = st.get("last_price")
    now = time.time()
    prev = st.get("gg_prev")
    st["gg_prev"] = price
    if not cfg["bot_active"] or not st.get("session_started"):
        if now - st.get("gg_hb", 0.0) > 300:
            st["gg_hb"] = now
            why = "Bot nicht gestartet (bot_active aus)" if not cfg["bot_active"] else "nach Neustart/Deploy noch nicht per Start-Knopf gestartet (session_started fehlt)"
            debug_log(f"⏸️ [{symbol}] Green Block Grid pausiert: {why} - Stop und dann Start druecken")
        return
    if price is None:
        return
    pos = st["position"]
    if pos is None and st.get("gg_used"):
        st["gg_used"] = []
    avg, size = st.get("avg_entry_price"), st.get("total_coin_size") or 0
    if pos is not None and p["sl_usd"] > 0 and avg and size > 0 and _gg_pnl(pos, avg, size, price) <= -p["sl_usd"]:
        debug_log(f"🚪 [{symbol}] Green Block Grid Notausstieg: Verlust {round(_gg_pnl(pos, avg, size, price), 2)} $ >= {p['sl_usd']:g} $ @ {price}")
        await execute_exit(symbol, price, "GG-SL")
        if st["position"] is None:
            st["gg_used"] = []
        return
    if prev is not None and prev != price:
        zones = _gg_zones(prev, price, p)
        if zones:
            lo_z, hi_z, lvl = zones[-1]      # bei Spruengen ueber mehrere Zonen zaehlt die zuletzt erreichte (am aktuellen Kurs)
            await _gg_handle_touch(symbol, lvl, "up" if price > prev else "down", price, p)
    if now - st.get("gg_hb", 0.0) > 300:
        st["gg_hb"] = now
        unit = _unit(price, p["fine"], p["div"])
        k = math.floor(price / unit)
        lv = sorted((k + kk + off) * unit for kk in (-1, 0, 1, 2) for off in (0.2, 0.8))
        below = max((x for x in lv if x < price), default=None)
        above = min((x for x in lv if x > price), default=None)
        debug_log(f"🟢 [{symbol}] Green Block Grid läuft ({'GELB' if p['level'] == 'yellow' else 'GRÜN'}, {p['direction']}): Position={pos or 'flach'}"
                  f" ({len(st.get('gg_used') or [])}/{p['max_entries']} Käufe), Preis={price}, nächste Zone unten={round(below, 6) if below else '-'} oben={round(above, 6) if above else '-'}")


def _gg_simulate(candles, cfg, p):
    """Backtest: Kerzenverlauf Open -> Tief -> Hoch -> Close (bullisch) bzw. Open -> Hoch -> Tief -> Close (baerisch), Fills am Zonenrand.
    Gibt (trades, counts, rows) zurueck: trades = geschlossene Positionen (fuer die Statistik), rows = Zeitleiste aus
    EINSTIEG-/NACHKAUF-Zeilen und den geschlossenen Positionen (fuer die Tabelle im Dashboard)."""
    ts, o, h, l, c = candles[0], candles[1], candles[2], candles[3], candles[4]
    n = len(c)
    notional = cfg["margin"] * cfg["leverage"]
    trades, rows, pos = [], [], None
    counts = {"long": 0, "short": 0, "adds": 0}
    prev_close = o[0]

    def stats_of(pos_):
        size_ = sum(e[1] for e in pos_["entries"])
        return size_, sum(e[0] * e[1] for e in pos_["entries"]) / size_

    def track(pos_, price):
        # echter Verlauf des offenen PnL mit dem JEWEILS aktuellen Durchschnitt und der aktuellen Groesse
        size_, avg_ = stats_of(pos_)
        v = _gg_pnl(pos_["dir"], avg_, size_, price)
        pos_["mae"], pos_["mfe"] = min(pos_["mae"], v), max(pos_["mfe"], v)

    def close(pos_, avg_, px, size_, i_, reason):
        track(pos_, px)
        _bt_close_trade(trades, pos_["dir"], avg_, px, size_, i_, pos_["entry_i"], reason, ts=ts)
        t = trades[-1]
        t["mae_usd"], t["mfe_usd"] = round(pos_["mae"], 2), round(pos_["mfe"], 2)
        t["entries"] = len(pos_["entries"])
        rows.append(t)

    for i in range(n):
        path = [prev_close, o[i]] + ([l[i], h[i]] if c[i] >= o[i] else [h[i], l[i]]) + [c[i]]
        for a_, b_ in zip(path, path[1:]):
            if a_ == b_:
                continue
            for lo_z, hi_z, lvl in _gg_zones(a_, b_, p):
                ref = lo_z if b_ > a_ else hi_z
                key = round(lvl, 8)
                if pos is None:
                    d = _gg_entry_dir(p, "up" if b_ > a_ else "down")
                    pos = {"dir": d, "entries": [(ref, notional / ref)], "used": {key}, "entry_i": i, "mae": 0.0, "mfe": 0.0}
                    counts[d] += 1
                    rows.append({"dir": d, "entry": round(ref, 8), "entry_ts": ts[i], "row_ts": ts[i], "exit_ts": None, "exit": None,
                                 "reason": "EINSTIEG", "pnl": None})
                    continue
                size, avg = stats_of(pos)
                track(pos, ref)
                pnl = _gg_pnl(pos["dir"], avg, size, ref)
                if pnl > 0 and pnl >= p["min_profit"]:
                    close(pos, avg, ref, size, i, "GG-TP")
                    pos = None
                elif pnl < 0 and key not in pos["used"] and len(pos["entries"]) < p["max_entries"]:
                    pos["entries"].append((ref, notional / ref))
                    pos["used"].add(key)
                    counts["adds"] += 1
                    rows.append({"dir": pos["dir"], "entry": round(ref, 8), "entry_ts": ts[pos["entry_i"]], "row_ts": ts[i], "exit_ts": None,
                                 "exit": None, "reason": f"NACHKAUF {len(pos['entries'])}", "pnl": None})
            if pos is not None:
                track(pos, b_)
                if p["sl_usd"] > 0:
                    size, avg = stats_of(pos)
                    if _gg_pnl(pos["dir"], avg, size, b_) <= -p["sl_usd"]:
                        sgn = 1 if pos["dir"] == "long" else -1
                        close(pos, avg, avg - sgn * p["sl_usd"] / size, size, i, "GG-SL")
                        pos = None
        prev_close = c[i]
    if pos is not None:
        size, avg = stats_of(pos)
        close(pos, avg, c[n - 1], size, n - 1, "END-OF-BACKTEST")
    return trades, counts, rows


async def run_gg_backtest(symbol, cfg, days, exclude_top_n=1):
    max_candles = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = cfg.get("gg_resolution", "1m")
    if resolution in SUB_MINUTE_RESOLUTIONS:
        resolution = "1m"
    p = _gg_params(cfg)
    candles, err = await _fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    if not candles or len(candles[4]) < 50:
        return {"error": "Zu wenig historische Kerzen für einen aussagekräftigen Backtest erhalten."}
    ts = candles[0]
    trades, counts, rows = await asyncio.to_thread(_gg_simulate, candles, cfg, p)
    stats = summarize_backtest_trades(trades, exclude_top_n)
    return {
        "symbol": symbol, "entry_mode": "green_grid", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1),
        "candles_processed": len(ts), "candle_cap": max_candles, "cache_used": False,
        "note": f"Zonen: {'gelb' if p['level'] == 'yellow' else 'grün'}, Breite-Faktor {p['width']:g}, Richtung {p['direction']}, max. {p['max_entries']} Käufe; "
                f"Zonenberührung aus dem Kerzenverlauf (Open→Tief→Hoch→Close bzw. Open→Hoch→Tief→Close), Fills am Zonenrand; {counts['adds']} Nachkäufe. "
                f"Alles wird verkauft, sobald eine Zone berührt wird UND die Position im Plus ist; eine am Ende noch offene Position wird zum letzten Kurs gezählt (END-OF-BACKTEST).",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": rows,
    }


def gg_chart_payload(ts, o, h, l, c, cfg, max_bars=1000):
    p = _gg_params(cfg)
    n = len(c)
    if n < 5:
        return None
    off = max(0, n - max_bars)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, n)]
    boxes, last = [], c[n - 1]
    if last > 0:
        unit = _unit(last, p["fine"], p["div"])
        half = 0.02 * unit * p["width"]
        kc = math.floor(last / unit)
        max_dst = last * GB_CHART_RANGE_PCT / 100.0
        nn = min(math.ceil(max_dst / unit), 8)
        t1, t2 = ts[off] // 1000, ts[n - 1] // 1000
        for i in range(-nn, nn + 1):
            for offs in (0.2, 0.8):
                lvl = (kc + i + offs) * unit
                if lvl > 0 and abs(lvl - last) <= max_dst:
                    boxes.append({"kind": "long", "state": "open", "armed": False, "t1": t1, "t2": t2, "top": lvl + half, "bottom": lvl - half})
    return {"candles": candles, "wt1": [], "wt2": [], "markers": [], "levels": [], "boxes": boxes, "gb_lines": [],
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": n}



# ============================================================================
# EMA WINKEL (entry_mode "ema_angle", Config-Praefix ea_*) - eigene Strategie, aus dem Pine-Indikator "EMA Winkel Indikator"
# ============================================================================
# Steigung der EMA ueber X Kerzen, in ATR gemessen, als Winkel in Grad. LONG wenn der Winkel die Schwelle (z.B. 75 Grad) von unten kreuzt,
# SHORT wenn er -Schwelle von oben kreuzt. Schnelle Wechsel ("Sofort": schon waehrend der laufenden Kerze), fester SL, Break-Even,
# Ein-TP oder Teil-TPs (TP1/TP2/TP3, SL auf Einstieg nach TP1, SL auf TP1 nach TP2), "Immer im Trade", Monte-Carlo (Werte + Zeiteinheiten).
EA_RES_OK = GB_TF_LIST


def _ea_res_ok(res):
    """Erlaubt sind die Sekunden-Zeitrahmen des Bots (5s..45s), beliebige Minuten (z.B. 8m, 24m, 110m) und Stunden (1h, 4h)."""
    if not isinstance(res, str):
        return False
    if res in SUB_MINUTE_RESOLUTIONS or re.fullmatch(r"\d{1,4}[mh]", res) is not None:
        return True
    m = re.fullmatch(r"(\d{2,4})s", res)       # halbe Minuten (90s = 1,5 min, 150s = 2,5 min ...): aus 1s-Kerzen gebaut
    return m is not None and int(m.group(1)) >= 60 and int(m.group(1)) % 30 == 0


def _et_be_plus_engine(cfg):
    """EMA Target: 'SL nach TP1 auf Einstieg + X $' (X wie TP1 $ auf die GANZE Position gerechnet). Die Engine rechnet den Aufschlag auf die
    Restposition -> umrechnen. X wird auf max. 90 % von TP1 $ begrenzt (sonst laege der SL jenseits des Kurses und loest sofort aus)."""
    try:
        plus = max(0.0, float(cfg.get("et_be_plus_usd", 0) or 0))
        tp1 = max(0.0, float(cfg.get("et_tp1_usd", 0) or 0))
        pct = max(1.0, min(100.0, float(cfg.get("et_tp1_pct", 50) or 50)))
    except (TypeError, ValueError):
        return 0.0
    if tp1 <= 0 or pct >= 99.5:
        return 0.0
    return min(plus, tp1 * 0.9) * (1.0 - pct / 100.0)


def _mw_be_plus_engine(cfg):
    """MF Winkel: 'SL nach TP1 auf Einstieg + X $' (wie EMA Target, X wie TP1 $ auf die GANZE Position, max. 90 % von TP1 $)."""
    try:
        plus = max(0.0, float(cfg.get("mw_be_plus_usd", 0) or 0))
        tp1 = max(0.0, float(cfg.get("mw_tp1_usd", 0) or 0))
        pct = max(1.0, min(100.0, float(cfg.get("mw_tp1_pct", 50) or 50)))
    except (TypeError, ValueError):
        return 0.0
    if tp1 <= 0 or pct >= 99.5:
        return 0.0
    return min(plus, tp1 * 0.9) * (1.0 - pct / 100.0)


def _ea_cfg(cfg):
    """Hoss Kombi hat eigene Einstellungen (hk_*) und nur das, was im Pine-Script steht: Signal bei Kerzenschluss, kein Umdrehen, kein Heikin Ashi,
    kein Immer-im-Trade, kein Winkel-Ausstieg, kein eigenes Break-Even. Fuer die gemeinsame Engine wird das hier auf ea_* abgebildet."""
    if cfg.get("entry_mode") == "recovery_zones":      # Strong Recovery Zones: Signal bei Kerzenschluss, Gegensignal wechselt, SL/TP in $ (rz_*)
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("rz_resolution", "5m"), "ea_alternate": cfg.get("rz_alternate", "false"), "ea_sl_usd": 0 if str(cfg.get("rz_sl_mode", "usd")) == "zone" else cfg.get("rz_sl_usd", 0),
            "ea_tp_usd": 0 if str(cfg.get("rz_zone_tp", "true")).lower() in ("1", "true", "yes", "on") else cfg.get("rz_tp_usd", 0),
            "ea_tp1_pct": cfg.get("rz_tp1_pct", 50), "ea_be_plus_usd_rz": cfg.get("rz_be_plus_usd", 0),
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_mode": "flip", "ea_direction": "both", "ea_exit_deg": 0,
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": cfg.get("rz_be_plus_usd", 0), "ea_be_deg": 0, "ea_be_half": "false", "ea_be_after_tp1": "true", "ea_tp_mode": "single",
        })
        return c
    if cfg.get("entry_mode") == "ema_target":        # EMA Target: EMA-Kreuzung = Signal, Gegenkreuzung dreht; nur TP1 (Teilverkauf) -> SL auf Einstieg
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("et_resolution", "5m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("et_sl_usd", 0), "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": _et_be_plus_engine(cfg), "ea_be_after_tp1": "true", "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "flip", "ea_direction": cfg.get("et_direction", "both"),
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") == "tmo_scalper":       # TMO Scalper: jedes Signal in Richtung kauft (Aufstocken), das erste Gegensignal schliesst und dreht; ab X $ Gewinn SL auf den Einstieg
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("tm_resolution", "1m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("tm_sl_usd", 0), "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": cfg.get("tm_be_usd", 0), "ea_be_plus_usd": 0, "ea_be_after_tp1": "false", "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "flip", "ea_direction": cfg.get("tm_direction", "both"),
            "ea_stack": cfg.get("tm_stack", "true"), "ea_max_entries": cfg.get("tm_max_entries", 5),
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") == "liq_scalp":         # Liquidity Scalping: SL/TP/TP1 als Preise aus dem Signal (liq_scalp.py), kein Wechsel, Aufstocken bis max. Einstiege
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("ls_resolution", "5m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("ls_sl_usd", 0) if str(cfg.get("ls_sl_mode", "swing")) == "fixed" else 0, "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": 0, "ea_be_after_tp1": cfg.get("ls_be", "true"), "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "sltp_only" if str(cfg.get("ls_opp", "close")) == "ignore" else "flip", "ea_direction": "both",
            "ea_stack": "true" if int(float(cfg.get("ls_max_entries", 3) or 1)) > 1 else "false", "ea_max_entries": cfg.get("ls_max_entries", 3),
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false", "ea_trail_usd": 0, "ea_stall_bars": cfg.get("ls_stall_bars", 0),
        })
        return c
    if cfg.get("entry_mode") == "winkel3":           # Winkel 3: alle 3 Winkel ueber/unter der Schwelle -> Einstieg; ein Winkel wechselt die Farbe -> Ausstieg (kein Wechsel); optional fester SL
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("w3_resolution", "5m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("w3_sl_usd", 0), "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": 0, "ea_be_after_tp1": "false", "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "flip" if str(cfg.get("w3_mode", "exit")) == "flip" else "angle", "ea_exit_deg": cfg.get("w3_exit_deg", 0), "ea_direction": cfg.get("w3_direction", "both"), "ea_stack": "false", "ea_max_entries": 1,
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") == "winkel_kombi":      # Winkel Kombi: alle aktiven Winkel gruen = BUY, alle rot = SELL (Wechsel); optional TP1 (Teilprofit) -> SL auf Einstieg; optionaler fester SL
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("wk_resolution", "5m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("wk_sl_usd", 0), "ea_trail_usd": cfg.get("wk_trail_usd", 0), "ea_stall_bars": cfg.get("wk_stall_bars", 0), "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": 0, "ea_be_after_tp1": "true", "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "flip", "ea_direction": "both", "ea_stack": "false", "ea_max_entries": 1,
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") == "mf_winkel":         # MF Winkel: Signal eroeffnet, Gegensignal schliesst und dreht; TP1 (Teilprofit) -> SL auf Einstieg (+ Puffer); optional fester SL
        c = dict(cfg)
        c.update({
            "ea_resolution": cfg.get("mw_resolution", "5m"), "ea_alternate": "false", "ea_sl_usd": cfg.get("mw_sl_usd", 0), "ea_tp_usd": 0, "ea_tp_mode": "single",
            "ea_be_trigger_usd": 0, "ea_be_plus_usd": _mw_be_plus_engine(cfg), "ea_be_after_tp1": "true", "ea_sl_to_tp1_on_tp2": "false",
            "ea_exit_mode": "flip", "ea_direction": cfg.get("mw_direction", "both"), "ea_stack": "false", "ea_max_entries": 1,
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") == "phenomenon":        # PHENOMENON V1: Signal bei Kerzenschluss, Wechsel (flip) oder nur Signal mit SL/TP in $ (ph_*)
        c = dict(cfg)
        tm = str(cfg.get("ph_tp_mode", "single"))
        c.update({
            "ea_resolution": cfg.get("ph_resolution", "5m"), "ea_alternate": cfg.get("ph_alternate", "false"),
            "ea_sl_usd": cfg.get("ph_sl_usd", 0), "ea_tp_usd": cfg.get("ph_tp_usd", 0), "ea_tp_mode": tm if tm in ("single", "partial") else "single",
            "ea_tp1_usd": cfg.get("ph_tp1_usd", 5), "ea_tp2_usd": cfg.get("ph_tp2_usd", 10), "ea_tp3_usd": cfg.get("ph_tp3_usd", 15),
            "ea_tp1_pct": cfg.get("ph_tp1_pct", 33), "ea_tp2_pct": cfg.get("ph_tp2_pct", 33),
            "ea_be_trigger_usd": cfg.get("ph_be_usd", 0), "ea_be_plus_usd": cfg.get("ph_be_plus_usd", 0), "ea_be_after_tp1": "true", "ea_sl_to_tp1_on_tp2": "true",
            "ea_exit_mode": "sltp_only" if str(cfg.get("ph_exit", "flip")) == "signal" else "flip", "ea_direction": cfg.get("ph_direction", "both"),
            "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false", "ea_always_in": "off", "ea_exit_deg": 0, "ea_be_deg": 0, "ea_be_half": "false",
        })
        return c
    if cfg.get("entry_mode") != "hoss_kombi":
        return cfg
    c = dict(cfg)
    c.update({
        "ea_resolution": cfg.get("hk_resolution", "5m"), "ea_ema_len": cfg.get("hk_ema_len", 9), "ea_lookback": cfg.get("hk_lookback", 3),
        "ea_factor": cfg.get("hk_factor", 10), "ea_entry_deg": cfg.get("hk_entry_deg", 75), "ea_alternate": cfg.get("hk_alternate", "true"),
        "ea_sl_usd": cfg.get("hk_sl_usd", 0) if str(cfg.get("hk_sl_mode", "usd")) != "band" else 0, "ea_atr_len": 14, "ea_instant": "false", "ea_invert": "false", "ea_heikin": "false",
        "ea_always_in": "off", "ea_exit_mode": "flip", "ea_direction": "both", "ea_exit_deg": 0, "ea_be_trigger_usd": 0, "ea_be_plus_usd": 0,
        "ea_be_deg": 0, "ea_be_half": cfg.get("hk_be_half", "false"), "ea_be_after_tp1": "true", "ea_sl_to_tp1_on_tp2": "true", "ea_tp_usd": 0, "ea_tp_mode": "single",
    })
    return c


def _ea_params(cfg):
    cfg = _ea_cfg(cfg)
    ex = cfg.get("ea_exit_mode", "flip")
    d = cfg.get("ea_direction", "both")
    tm = cfg.get("ea_tp_mode", "single")
    al = cfg.get("ea_always_in", "off")
    hk = cfg.get("entry_mode") == "hoss_kombi"        # Hoss Kombi: TP1 = VWAP-Mittellinie, TP2 = gegenueberliegendes Band (statt $-TPs)
    return {
        "hk": hk,
        "stack": str(cfg.get("ea_stack", "false")).lower() in ("1", "true", "yes", "on"), "max_entries": max(1, min(50, int(_fl(cfg, "ea_max_entries", 5)))),
        "opp_close": cfg.get("entry_mode") == "liq_scalp" and str(cfg.get("ls_opp", "close")) == "close",     # Liquidity Scalping: Gegensignal schliesst nur (kein Gegen-Einstieg)
        "min_gap": int(float(cfg.get("ls_min_gap", 10) or 0)) if cfg.get("entry_mode") == "liq_scalp" else 0,
        "ls_sl_mode": str(cfg.get("ls_sl_mode", "swing")) if cfg.get("entry_mode") == "liq_scalp" else None,
        "ls_add_sl": str(cfg.get("ls_add_sl", "new")),
        "keep_levels": cfg.get("entry_mode") == "liq_scalp",       # Liquidity Scalping: Nachkaeufe aendern SL/TP/TP1 des ersten Einstiegs nicht
        "keep_rest": cfg.get("entry_mode") in ("ema_target", "mf_winkel", "winkel_kombi"),     # EMA Target: ein einzelner Teil-TP schliesst NICHT den Rest
        "nm": "Hoss Kombi" if hk else "Liquidity Scalping" if cfg.get("entry_mode") == "liq_scalp" else "EMA Target" if cfg.get("entry_mode") == "ema_target" else "TMO Scalper" if cfg.get("entry_mode") == "tmo_scalper" else "MF Winkel" if cfg.get("entry_mode") == "mf_winkel" else "Winkel 3" if cfg.get("entry_mode") == "winkel3" else "Winkel Kombi" if cfg.get("entry_mode") == "winkel_kombi" else "PHENOMENON" if cfg.get("entry_mode") == "phenomenon" else "Recovery Zones" if cfg.get("entry_mode") == "recovery_zones" else "EMA Winkel",
        "ema": max(1, min(500, int(_fl(cfg, "ea_ema_len", 9)))),
        "lookback": max(1, min(100, int(_fl(cfg, "ea_lookback", 3)))),
        "factor": max(0.1, _fl(cfg, "ea_factor", 10.0)),
        "deg": max(1.0, min(89.0, _fl(cfg, "ea_entry_deg", 75.0))),
        "exit_deg": max(-89.0, min(89.0, _fl(cfg, "ea_exit_deg", 0.0))),
        "atr": max(1, min(200, int(_fl(cfg, "ea_atr_len", 14)))),
        "exit_mode": ex if ex in ("flip", "angle", "sltp_only") else "flip",
        "exit_ema": (cfg.get("entry_mode") == "ema_target" and str(cfg.get("et_exit", "off")).lower() in ("1", "true", "yes", "on") and _fl(cfg, "et_exit_fast", 7) != _fl(cfg, "et_exit_slow", 13))
                    or (cfg.get("entry_mode") == "winkel_kombi" and str(cfg.get("wk_ema_exit", "false")).lower() in ("1", "true", "yes", "on")),
        "direction": d if d in ("both", "long", "short") else "both",
        "invert": str(cfg.get("ea_invert", "false")).lower() in ("1", "true", "yes", "on"),
        "alternate": str(cfg.get("ea_alternate", "true")).lower() in ("1", "true", "yes", "on"),
        "instant": str(cfg.get("ea_instant", "true")).lower() in ("1", "true", "yes", "on"),
        "ha": str(cfg.get("ea_heikin", "false")).lower() in ("1", "true", "yes", "on"),
        "always": al if al in ("off", "sl", "all") else "off",
        "trail_usd": max(0.0, _fl(cfg, "ea_trail_usd", 0.0)),
        "stall_bars": max(0, int(_fl(cfg, "ea_stall_bars", 0))),
        "sl_usd": max(0.0, _fl(cfg, "ea_sl_usd", 0.0)), "tp_usd": 0.0 if hk else max(0.0, _fl(cfg, "ea_tp_usd", 0.0)),
        "tp_mode": "single" if hk else (tm if tm in ("single", "partial") else "single"),
        "tp1_usd": max(0.0, _fl(cfg, "ea_tp1_usd", 5.0)), "tp2_usd": max(0.0, _fl(cfg, "ea_tp2_usd", 10.0)), "tp3_usd": max(0.0, _fl(cfg, "ea_tp3_usd", 15.0)),
        "tp1_pct": max(1.0, min(100.0, _fl(cfg, "ea_tp1_pct", 33))), "tp2_pct": max(1.0, min(100.0, _fl(cfg, "ea_tp2_pct", 33))),
        "be_deg": max(0.0, min(89.0, _fl(cfg, "ea_be_deg", 0.0))), "be_half": str(cfg.get("ea_be_half", "false")).lower() in ("1", "true", "yes", "on"), "be_usd": max(0.0, _fl(cfg, "ea_be_trigger_usd", 0.0)), "be_plus": max(0.0, _fl(cfg, "ea_be_plus_usd", 0.0)),
        "be": str(cfg.get("ea_be_after_tp1", "true")).lower() in ("1", "true", "yes", "on"),
        "sl_to_tp1": str(cfg.get("ea_sl_to_tp1_on_tp2", "true")).lower() in ("1", "true", "yes", "on"),
        "sl_line": False, "sl_line_buf": 0.0, "fine": 0, "div": 10.0,        # damit _gb_levels/_gb_ladder wiederverwendet werden koennen
    }


def _ea_warm(p):
    return max(p["atr"], p["lookback"]) + p["ema"] * 3 + 5


def _ha(o, h, l, c):
    """Heikin-Ashi-Kerzen: close=(O+H+L+C)/4, open=(Open_vorher+Close_vorher)/2 (erste Kerze (O+C)/2), high/low = Extrem aus Hoch/Tief, HA-Open, HA-Close."""
    n = len(c)
    ho, hh, hl, hc = [0.0] * n, [0.0] * n, [0.0] * n, [0.0] * n
    for i in range(n):
        hc[i] = (o[i] + h[i] + l[i] + c[i]) / 4.0
        ho[i] = (o[i] + c[i]) / 2.0 if i == 0 else (ho[i - 1] + hc[i - 1]) / 2.0
        hh[i] = max(h[i], ho[i], hc[i])
        hl[i] = min(l[i], ho[i], hc[i])
    return ho, hh, hl, hc


def ea_series(h, l, c, p, o=None):
    """Winkel in Grad je Kerze (None solange nicht berechenbar), EMA und ATR. Pine: ta.ema (Start = erster Wert), ta.atr = RMA(TR).
    Mit p["ha"] und uebergebenem Open o werden EMA/ATR/Winkel auf Heikin-Ashi-Kerzen gerechnet."""
    if p.get("ha") and o is not None:
        _o, h, l, c = _ha(o, h, l, c)
    n = len(c)
    ema = _ema(c, p["ema"])
    tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, n)]
    atr, k = [None] * n, p["atr"]
    if n >= k:
        atr[k - 1] = sum(tr[:k]) / k
        for i in range(k, n):
            atr[i] = (atr[i - 1] * (k - 1) + tr[i]) / k
    ang = [None] * n
    lb = p["lookback"]
    for i in range(lb, n):
        a = atr[i]
        if a is None or a <= 0:
            continue
        ang[i] = math.degrees(math.atan((ema[i] - ema[i - lb]) / lb / a * p["factor"]))
    return ang, ema, atr


def ea_signals(h, l, c, p, o=None):
    """Signale auf Kerzenschluss: buy/sell (Kreuzung +/-Schwelle) und Winkel-Ausstiege xl/xs."""
    n = len(c)
    ang, ema, atr = ea_series(h, l, c, p, o)
    buy, sell, xl, xs = [False] * n, [False] * n, [False] * n, [False] * n
    for i in range(max(1, _ea_warm(p)), n):
        a0, a1 = ang[i - 1], ang[i]
        if a0 is None or a1 is None:
            continue
        buy[i] = a0 <= p["deg"] < a1
        sell[i] = a0 >= -p["deg"] > a1
        xl[i] = a0 >= p["exit_deg"] > a1
        xs[i] = a0 <= -p["exit_deg"] < a1
    return buy, sell, xl, xs, ang, ema


def _ea_hyp(p, ema_prev, atr_prev, ema_lb, c_prev, o_i, price, ha_o=None):
    """Winkel, falls die LAUFENDE Kerze (Open o_i) jetzt bei 'price' schliessen wuerde (Hoch/Tief nur aus Open und Preis - vorsichtig).
    Mit ha_o (Heikin-Ashi-Open der laufenden Kerze) wird die Heikin-Ashi-Kerze daraus gebildet; c_prev ist dann der HA-Schlusskurs der Vorkerze."""
    a = 2.0 / (p["ema"] + 1)
    hi, lo = max(o_i, price), min(o_i, price)
    close = price
    if ha_o is not None:
        close = (o_i + hi + lo + price) / 4.0
        hi, lo = max(hi, ha_o, close), min(lo, ha_o, close)
    e = a * close + (1 - a) * ema_prev
    tr = max(hi - lo, abs(hi - c_prev), abs(lo - c_prev))
    k = p["atr"]
    at = (atr_prev * (k - 1) + tr) / k
    if at <= 0:
        return None
    return math.degrees(math.atan((e - ema_lb) / p["lookback"] / at * p["factor"]))


def _ea_thr_cross(p, ema, atr, c, ang, i, o_i, bound_px, thr, up, ha_o=None):
    """Kurs, bei dem die laufende Kerze i den Winkel ueber thr (up=True) bzw. unter thr (up=False) bringt; None = keine Kreuzung.
    bound_px = aeusserster Kurs der Kerze in diese Richtung (Hoch bzw. Tief) bzw. der Live-Preis."""
    prev = ang[i - 1] if i >= 1 else None
    if prev is None or i - p["lookback"] < 0 or atr[i - 1] is None:
        return None
    args = (p, ema[i - 1], atr[i - 1], ema[i - p["lookback"]], c[i - 1], o_i)
    if up:
        if prev > thr:
            return None
        f = _ea_hyp(*args, bound_px, ha_o)
        if f is None or f <= thr:
            return None
        near = min(o_i, c[i - 1])
        f0 = _ea_hyp(*args, near, ha_o)
        if f0 is not None and f0 > thr:
            return near
        lo_b, hi_b = near, bound_px
        for _ in range(40):
            mid = (lo_b + hi_b) / 2
            fm = _ea_hyp(*args, mid, ha_o)
            if fm is not None and fm > thr:
                hi_b = mid
            else:
                lo_b = mid
        return hi_b
    if prev < thr:
        return None
    f = _ea_hyp(*args, bound_px, ha_o)
    if f is None or f >= thr:
        return None
    near = max(o_i, c[i - 1])
    f0 = _ea_hyp(*args, near, ha_o)
    if f0 is not None and f0 < thr:
        return near
    lo_b, hi_b = bound_px, near
    for _ in range(40):
        mid = (lo_b + hi_b) / 2
        fm = _ea_hyp(*args, mid, ha_o)
        if fm is not None and fm < thr:
            lo_b = mid
        else:
            hi_b = mid
    return lo_b


def _ea_cross_price(p, direction, ema, atr, c, ang, i, o_i, bound_px, ha_o=None):
    """Einstiegs-Kreuzung: long = Winkel ueber +Schwelle, short = Winkel unter -Schwelle."""
    if direction == "long":
        return _ea_thr_cross(p, ema, atr, c, ang, i, o_i, bound_px, p["deg"], True, ha_o)
    return _ea_thr_cross(p, ema, atr, c, ang, i, o_i, bound_px, -p["deg"], False, ha_o)


def _ea_exit_cross(p, kind, ema, atr, c, ang, i, o_i, bound_px, ha_o=None):
    """Ausstiegs-Kreuzung: kind "fall" (xl: Winkel faellt unter die Ausstiegs-Schwelle) oder "rise" (xs: Winkel steigt ueber minus Ausstiegs-Schwelle)."""
    if kind == "fall":
        return _ea_thr_cross(p, ema, atr, c, ang, i, o_i, bound_px, p["exit_deg"], False, ha_o)
    return _ea_thr_cross(p, ema, atr, c, ang, i, o_i, bound_px, -p["exit_deg"], True, ha_o)


def ea_signals_instant(o, h, l, c, p):
    """Sofort-Signale fuer den Backtest: je Kerze der Kurs, bei dem der Winkel waehrend der Kerze die Schwelle kreuzt (Einstieg UND Winkel-Ausstieg)."""
    n = len(c)
    ha = bool(p.get("ha"))
    if ha:
        ho, hh, hl, hc = _ha(o, h, l, c)
        ang, ema, atr = ea_series(hh, hl, hc, p)
        cc = hc
    else:
        ho = None
        ang, ema, atr = ea_series(h, l, c, p)
        cc = c
    buy, sell, px = [False] * n, [False] * n, [None] * n
    xl, xs, xl_px, xs_px = [False] * n, [False] * n, [None] * n, [None] * n

    def _cl(v, i):      # Kreuzungskurs liegt immer innerhalb der echten Kerze
        return v if (v is None or not ha) else min(max(v, l[i]), h[i])

    for i in range(max(1, _ea_warm(p)), n):
        hao = ho[i] if ha else None
        up = _ea_cross_price(p, "long", ema, atr, cc, ang, i, o[i], h[i], hao)
        dn = _ea_cross_price(p, "short", ema, atr, cc, ang, i, o[i], l[i], hao)
        up, dn = _cl(up, i), _cl(dn, i)
        if up is not None and dn is not None:       # beides in einer Kerze: was zuerst kommt (bullisch Open->Tief->Hoch)
            if c[i] >= o[i]:
                up = None
            else:
                dn = None
        if up is not None:
            buy[i], px[i] = True, up
        elif dn is not None:
            sell[i], px[i] = True, dn
        fx = _cl(_ea_exit_cross(p, "fall", ema, atr, cc, ang, i, o[i], l[i], hao), i)
        rx = _cl(_ea_exit_cross(p, "rise", ema, atr, cc, ang, i, o[i], h[i], hao), i)
        if fx is not None:
            xl[i], xl_px[i] = True, fx
        if rx is not None:
            xs[i], xs_px[i] = True, rx
    return buy, sell, px, xl, xs, xl_px, xs_px, ang, ema


def ea_be_flags(o, h, l, c, p):
    """Break-Even-Winkel: je Kerze, ob der Winkel unter die BE-Schwelle faellt (bl: Long normal) bzw. ueber minus die BE-Schwelle steigt (bs: Short normal)."""
    n = len(c)
    ha = bool(p.get("ha"))
    if ha:
        ho, hh, hl, hc = _ha(o, h, l, c)
        ang, ema, atr = ea_series(hh, hl, hc, p)
        cc = hc
    else:
        ho = None
        ang, ema, atr = ea_series(h, l, c, p)
        cc = c
    thr = p["be_deg"]
    bl, bs = [False] * n, [False] * n
    for i in range(max(1, _ea_warm(p)), n):
        if p["instant"]:
            hao = ho[i] if ha else None
            bl[i] = _ea_thr_cross(p, ema, atr, cc, ang, i, o[i], l[i], thr, False, hao) is not None
            bs[i] = _ea_thr_cross(p, ema, atr, cc, ang, i, o[i], h[i], -thr, True, hao) is not None
        else:
            a0, a1 = ang[i - 1], ang[i]
            if a0 is None or a1 is None:
                continue
            bl[i] = a0 >= thr > a1
            bs[i] = a0 <= -thr < a1
    return bl, bs


def _ea_allowed(direction, p):
    return p["direction"] == "both" or p["direction"] == direction


def _ea_angle_exit(direction, xl_i, xs_i, invert):
    """Winkel-Ausstieg: normal endet ein Long, wenn der Winkel zurueckfaellt (xl), ein Short, wenn er zurueckkommt (xs); invertiert umgekehrt."""
    return bool(xl_i) if ((direction == "long") != invert) else bool(xs_i)


def _ea_clear_levels(st):
    st["ea_sl_price"] = None
    st["ea_tp_price"] = None
    st["ea_tps"] = []
    st["ea_tp_pcts"] = []
    st["ea_tp_done"] = 0
    st["ea_be"] = False
    st["ea_be_armed"] = False
    st["ea_half_px"] = None


def _ea_reset_state(st):
    _ea_clear_levels(st)
    st["ea_sig_dir"] = None
    st["ea_last_ts"] = None
    st["ea_handled"] = []


def _ea_set_levels(st, cfg, target, price):
    entry = st.get("avg_entry_price") or price
    size = st.get("total_coin_size") or 0
    p = _ea_params(cfg)
    st["ea_sl_price"], st["ea_tp_price"] = _gb_levels(target, entry, size, p)
    st["ea_trail_dist"], st["ea_trail_best"] = None, entry
    if p.get("trail_usd", 0) > 0 and size > 0:          # Trailing-SL: Abstand = trail_usd $ Verlust auf die ganze Position, folgt dem besten Kurs
        st["ea_trail_dist"] = p["trail_usd"] / size
        t0 = entry - st["ea_trail_dist"] if target == "long" else entry + st["ea_trail_dist"]
        if _better(target, st["ea_sl_price"], t0):
            st["ea_sl_price"] = t0
        debug_log(f"🛡️ Trailing-SL: Abstand {round(st['ea_trail_dist'], 6)} ({p['trail_usd']:g} $ auf die Position), Start-SL {round(st['ea_sl_price'], 6)}")
    lad = _gb_ladder(target, entry, size, p)
    if cfg.get("entry_mode") == "ema_target":
        from ema_target import et_ladder
        lad = et_ladder(target, entry, size, cfg)
        if lad:
            debug_log(f"🎯 EMA Target: TP1 {round(lad[0][0], 6)} ({lad[0][1]:g}% Teilverkauf), danach SL auf Einstieg - Rest läuft bis zur Gegenkreuzung")
        else:
            debug_log("🎯 EMA Target: kein TP1 (Wert 0) - Ausstieg über die Gegenkreuzung")
        if st.get("ea_sl_price") is not None:
            debug_log(f"🛡️ EMA Target: fester SL {round(st['ea_sl_price'], 6)} (gilt bis TP1)")
    if cfg.get("entry_mode") == "mf_winkel":
        from mf_winkel import mw_ladder
        lad = mw_ladder(target, entry, size, cfg)
        if lad:
            debug_log(f"🎯 MF Winkel: TP1 {round(lad[0][0], 6)} ({lad[0][1]:g}% Teilverkauf), danach SL auf Einstieg - Rest läuft bis zum Gegensignal")
        else:
            debug_log("🎯 MF Winkel: kein TP1 (Wert 0) - Ausstieg über das Gegensignal")
        if st.get("ea_sl_price") is not None:
            debug_log(f"🛡️ MF Winkel: fester SL {round(st['ea_sl_price'], 6)} (gilt bis TP1)")
    if cfg.get("entry_mode") == "winkel_kombi":
        from winkel_kombi import wk_ladder
        lad = wk_ladder(target, entry, size, cfg)
        if lad:
            debug_log(f"🎯 Winkel Kombi: TP1 {round(lad[0][0], 6)} ({lad[0][1]:g}% Teilverkauf), danach SL auf Einstieg - Rest läuft bis zum Gegensignal")
        else:
            debug_log("🎯 Winkel Kombi: kein TP1 (Wert 0) - Ausstieg über das Gegensignal")
        if st.get("ea_sl_price") is not None:
            debug_log(f"🛡️ Winkel Kombi: fester SL {round(st['ea_sl_price'], 6)} (gilt bis TP1)")
        from winkel_kombi import wk_stall_arm
        wk_stall_arm(st, cfg)
    if cfg.get("entry_mode") == "recovery_zones":
        from recoveryzones import rz_ladder, rz_zone_tp_on, rp_tp1, rz_sl_zone_on, rz_zone_sl, rp_sl_buf
        if rz_sl_zone_on(cfg):
            sl_z = rz_zone_sl(target, entry, st.get("rz_sl_ref"), rp_sl_buf(cfg))
            if sl_z is not None:
                st["ea_sl_price"] = sl_z
                debug_log(f"🛡️ Recovery Zones SL hinter dem Sweep/der Zone: {round(sl_z, 6)}")
            else:
                debug_log("🛡️ Recovery Zones: Zonen-SL liegt hinter dem Einstieg - kein SL für diesen Trade")
        if rz_zone_tp_on(cfg):
            lad = rz_ladder(target, entry, st.get("rz_target"), rp_tp1(cfg))
            st["ea_tp_price"] = None
            if lad:
                debug_log("🎯 Recovery Zones TP: TP1 " + str(round(lad[0][0], 6)) + f" ({lad[0][1]:g}%, halber Weg zur Gegenzone), TP2 " + str(round(lad[1][0], 6)) + " (Rand der Gegenzone) - SL auf Einstieg nach TP1")
            else:
                debug_log("🎯 Recovery Zones: keine Gegenzone in Sicht - kein TP (Ausstieg über SL oder Gegensignal)")
    if cfg.get("entry_mode") == "liq_scalp":
        from liq_scalp import ls_apply_levels
        lad = ls_apply_levels(st, cfg, target, entry)
    if p["hk"]:
        from hosskombi import hk_ladder, hk_params, hk_band_sl
        if hk_params(cfg)["sl_mode"] == "band":
            sl_b = hk_band_sl(target, entry, st.get("hk_bands"), hk_params(cfg))
            if sl_b is not None:
                st["ea_sl_price"] = sl_b
                debug_log(f"🛡️ Hoss Kombi SL außerhalb des äußeren Bandes (Dev 3): {round(sl_b, 6)}")
        lad = hk_ladder(target, entry, st.get("hk_bands"), hk_params(cfg))
        if p["be_half"]:
            from hosskombi import hk_half_trigger
            st["ea_half_px"] = hk_half_trigger(target, entry, st.get("hk_bands"))
            if st["ea_half_px"] is not None:
                debug_log(f"🎯 Hoss Kombi: Break-Even, sobald der Kurs {round(st['ea_half_px'], 6)} erreicht (halber Weg zur Mittellinie)")
        if lad:
            debug_log("🎯 Hoss Kombi TP-Leiter: " + ", ".join(f"TP{k + 1} {round(px, 6)} ({pc:g}%)" for k, (px, pc) in enumerate(lad)) + " - SL auf Einstieg nach TP1" if len(lad) > 1 else "🎯 Hoss Kombi: nur ein TP-Ziel vor dem Kurs: " + str(round(lad[0][0], 6)))
    st["ea_tps"], st["ea_tp_pcts"], st["ea_tp_done"], st["ea_be"] = [x[0] for x in lad], [x[1] for x in lad], 0, False


async def _ea_reenter(symbol, closed_dir, price, kind):
    """"Immer im Trade": nach SL/Break-Even (kind="sl") bzw. TP (kind="tp") sofort in die Gegenrichtung."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    p = _ea_params(cfg)
    if p["always"] == "off" or (p["always"] == "sl" and kind != "sl") or not cfg.get("bot_active") or st["position"] is not None:
        return
    opp = "short" if closed_dir == "long" else "long"
    if not _ea_allowed(opp, p):
        return
    debug_log(f"⚡ [{symbol}] EMA Winkel immer im Trade: {closed_dir.upper()} beendet -> sofort {opp.upper()} @ {price}")
    await execute_entry(symbol, opp, price, is_add_on=False)
    if st["position"] is not None:
        _ea_clear_levels(st)
        _ea_set_levels(st, cfg, opp, price)


async def _ea_sl_tp(symbol, price):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    pos = st["position"]
    if pos is None or price is None:
        return
    p = _ea_params(cfg)
    nm = p['nm']
    if st.get("ea_trail_dist"):
        best_ = st.get("ea_trail_best") or price
        best_ = max(best_, price) if pos == "long" else min(best_, price)
        st["ea_trail_best"] = best_
        cand_ = best_ - st["ea_trail_dist"] if pos == "long" else best_ + st["ea_trail_dist"]
        if _better(pos, st.get("ea_sl_price"), cand_):
            st["ea_sl_price"] = cand_
    sl, tp = st.get("ea_sl_price"), st.get("ea_tp_price")
    if sl is not None and ((pos == "long" and price <= sl) or (pos == "short" and price >= sl)):
        prot = st.get("ea_be")
        reason = "SL-TP1" if prot == "tp1" else "BREAKEVEN" if prot else "SL"
        debug_log(f"🚪 [{symbol}] {nm} {reason}: {pos.upper()} @ {price} (Ziel war {round(sl, 6)})")
        await execute_exit(symbol, price, f"EA-{reason}")
        if st["position"] is None:
            _ea_clear_levels(st)
            await _ea_reenter(symbol, pos, price, "sl")
        return
    half_ = st.get("ea_half_px")
    if half_ is not None and not st.get("ea_be") and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0 and \
            ((pos == "long" and price >= half_) or (pos == "short" and price <= half_)):
        be_px = _gb_be_px(pos, st["avg_entry_price"], st["total_coin_size"], p)
        st["ea_half_px"] = None
        if _better(pos, st.get("ea_sl_price"), be_px):
            st["ea_sl_price"], st["ea_be"] = be_px, "be"
            debug_log(f"📡 [{symbol}] Hoss Kombi: halber Weg zur Mittellinie erreicht ({half_:.6g}) - SL auf Break-Even {round(be_px, 6)}")
    if p["be_usd"] > 0 and not st.get("ea_be") and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0:
        entry_, size_ = st["avg_entry_price"], st["total_coin_size"]
        pnl_ = ((price - entry_) if pos == "long" else (entry_ - price)) * size_
        be_px = _gb_be_px(pos, entry_, size_, p)
        if pnl_ >= p["be_usd"] and _better(pos, st.get("ea_sl_price"), be_px):
            st["ea_sl_price"], st["ea_be"] = be_px, "be"
            debug_log(f"📡 [{symbol}] {nm}: {round(pnl_, 2)} $ Gewinn erreicht (Ziel {p['be_usd']:g} $) - SL auf Break-Even {round(be_px, 6)}")
    tps = st.get("ea_tps") or []
    if tps:
        pcts = st.get("ea_tp_pcts") or []
        done = int(st.get("ea_tp_done") or 0)
        while done < len(tps) and ((pos == "long" and price >= tps[done]) or (pos == "short" and price <= tps[done])):
            pct = pcts[done] if done < len(pcts) else 100.0
            if (done == len(tps) - 1 and not p.get("keep_rest")) or pct >= 99.5:
                debug_log(f"🎯 [{symbol}] {nm} TP{done + 1} (Rest): {pos.upper()} @ {price}")
                await execute_exit(symbol, price, f"EA-TP{done + 1}")
                if st["position"] is None:
                    _ea_clear_levels(st)
                    await _ea_reenter(symbol, pos, price, "tp")
                return
            if not await execute_partial_exit(symbol, price, pct / 100.0, f"EA-TP{done + 1}"):
                return
            done += 1
            st["ea_tp_done"] = done
            debug_log(f"📡 [{symbol}] {nm} TP{done} erreicht - {pct:g}% geschlossen")
            be_px = _gb_be_px(pos, st["avg_entry_price"], st.get("total_coin_size") or 0, p) if st.get("avg_entry_price") else None
            if done == 1 and p["be"] and be_px is not None and _better(pos, st.get("ea_sl_price"), be_px):
                st["ea_sl_price"], st["ea_be"] = be_px, "be"
                debug_log(f"📡 [{symbol}] {nm} TP1 erreicht - SL auf Break-Even")
            elif done == 2 and p["sl_to_tp1"] and _better(pos, st.get("ea_sl_price"), tps[0]):
                st["ea_sl_price"], st["ea_be"] = tps[0], "tp1"
                debug_log(f"📡 [{symbol}] {nm} TP2 erreicht - SL auf TP1")
        return
    if tp is not None and ((pos == "long" and price >= tp) or (pos == "short" and price <= tp)):
        debug_log(f"🎯 [{symbol}] {nm} TP: {pos.upper()} @ {price} (Ziel war {round(tp, 6)})")
        await execute_exit(symbol, price, "EA-TP")
        if st["position"] is None:
            _ea_clear_levels(st)
            await _ea_reenter(symbol, pos, price, "tp")


async def _ea_signal(symbol, tri, xl_i, xs_i, price, ang_val, how="Kerzenschluss"):
    """tri = "long"/"short"/None (Signal VOR dem Umdrehen). xl_i/xs_i: Winkel-Ausstieg (nur Kerzenschluss)."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    if not cfg["bot_active"] or price is None:
        return
    p = _ea_params(cfg)
    nm = p['nm']
    pos = st["position"]
    lbl = f"{round(ang_val, 1)}°" if ang_val is not None else "?"
    if tri is not None:                 # wie im Pine-Script: "Immer nur Wechsel" - ein gleiches Signal wie das letzte wird ignoriert
        if p["alternate"] and st.get("ea_sig_dir") == tri:
            debug_log(f"⏭️ [{symbol}] {nm}: {tri.upper()}-Signal ({lbl}) ignoriert - das letzte Signal war schon {tri.upper()} (nur Wechsel)")
            tri = None
        else:
            st["ea_sig_dir"] = tri
    if tri is not None:
        sig = "LONG" if tri == "long" else "SHORT"
        if p["invert"]:
            tri = "short" if tri == "long" else "long"
        if pos is None:
            if not _ea_allowed(tri, p):
                return
            debug_log(f"📡 [{symbol}] {nm} Einstieg ({how}): {sig}-Signal ({lbl}){' (invertiert)' if p['invert'] else ''} -> {tri.upper()} @ {price}")
            await execute_entry(symbol, tri, price, is_add_on=False)
            if st["position"] is not None:
                _ea_clear_levels(st)
                _ea_set_levels(st, cfg, tri, price)
                st["ea_n"] = 1
            return
        if tri == pos and p["stack"]:            # TMO Scalper: jedes weitere Signal in dieselbe Richtung kauft nach (bis max. Einstiege)
            n_ = int(st.get("ea_n") or 1)
            if n_ >= p["max_entries"]:
                debug_log(f"⏭️ [{symbol}] {nm}: weiteres {tri.upper()}-Signal ignoriert - schon {n_} von max. {p['max_entries']} Einstiegen")
                return
            debug_log(f"➕ [{symbol}] {nm} Nachkauf {n_ + 1}/{p['max_entries']} ({how}): {tri.upper()} @ {price}")
            await execute_entry(symbol, tri, price, is_add_on=True)
            if st["position"] is not None:
                st["ea_n"] = n_ + 1
                if st.get("ea_be") and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0:
                    nb_ = _gb_be_px(tri, st["avg_entry_price"], st["total_coin_size"], p)      # SL liegt schon auf dem Einstieg -> auf den neuen Durchschnitt nachziehen
                    if _better(tri, st.get("ea_sl_price"), nb_):
                        st["ea_sl_price"] = nb_
                elif p.get("keep_levels"):
                    from liq_scalp import ls_add_levels
                    ls_add_levels(st, cfg, tri, p)
                else:
                    _ea_set_levels(st, cfg, tri, price)
            return
        if tri == pos or p["exit_mode"] != "flip":
            return
        if _ea_allowed(tri, p) and not p.get("opp_close"):
            debug_log(f"🔄 [{symbol}] {nm} Wechsel ({how}): {pos.upper()} -> {tri.upper()} ({lbl}) @ {price}")
            if await execute_reverse(symbol, price, "EA-FLIP", size_multiplier=1.0):
                _ea_clear_levels(st)
                _ea_set_levels(st, cfg, tri, price)
                st["ea_n"] = 1
        else:
            debug_log(f"🚪 [{symbol}] {nm} Gegensignal{'' if p.get('opp_close') else ' (Richtung gesperrt)'}: {pos.upper()} schließen @ {price}")
            await execute_exit(symbol, price, "EA-GEGENSIGNAL" if p.get("opp_close") else "EA-EXIT-DIR")
            if st["position"] is None:
                _ea_clear_levels(st)
        return
    if pos is not None and (p["exit_mode"] == "angle" or p.get("exit_ema")):
        if _ea_angle_exit(pos, xl_i, xs_i, p["invert"]):
            if p.get("exit_ema") and nm == "Winkel Kombi":
                debug_log(f"🚪 [{symbol}] {nm} Ausstieg ({how}): Kerze schließt auf der falschen Seite der EMA -> {pos.upper()} schließen @ {price}")
            elif p.get("exit_ema"):
                debug_log(f"🚪 [{symbol}] {nm} Ausstieg ({how}): Ausstiegs-EMAs kreuzen gegen die Position -> {pos.upper()} schließen @ {price}")
            else:
                debug_log(f"🚪 [{symbol}] {nm} Ausstieg: Winkel {lbl} kreuzt {p['exit_deg']:g}° -> {pos.upper()} schließen @ {price}")
            await execute_exit(symbol, price, "EA-EMA-EXIT" if p.get("exit_ema") else "EA-ANGLE")
            if st["position"] is None:
                _ea_clear_levels(st)


_EA_CACHE = {}


async def ea_step(symbol):
    """Live-Durchlauf (ca. jede Sekunde): SL/TP gegen den Live-Preis, Sofort-Signal auf der laufenden Kerze, Auswertung neu geschlossener Kerzen."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if not cfg["bot_active"] or not st.get("session_started"):
        if now - st.get("ea_hb", 0.0) > 300:
            st["ea_hb"] = now
            why = "Bot nicht gestartet (bot_active aus)" if not cfg["bot_active"] else "nach Neustart/Deploy noch nicht per Start-Knopf gestartet (session_started fehlt)"
            debug_log(f"⏸️ [{symbol}] EMA Winkel pausiert: {why} - Stop und dann Start druecken")
        st["ea_last_ts"] = None     # nach einer Pause kein Einstieg auf ein altes Signal
        _EA_CACHE.pop(symbol, None)
        return
    p = _ea_params(cfg)
    resolution = _ea_cfg(cfg).get("ea_resolution", "5m")
    if not _ea_res_ok(resolution):
        resolution = "5m"
    hk = cfg.get("entry_mode") == "hoss_kombi"        # Hoss Kombi: Signal nur, wenn vorher scharf (Wolke / OBV-RSI / Wellenanker)
    if hk and resolution in SUB_MINUTE_RESOLUTIONS:   # die Scharfschaltung braucht Volumen -> erst ab 1 Minute
        resolution = "1m"
    res_s = _res_seconds(resolution)
    price = st.get("last_price")
    if st["position"] is not None:
        await _ea_sl_tp(symbol, price)
    last = st.get("ea_last_ts")
    cache = _EA_CACHE.get(symbol)
    if hk:      # Hoss Kombi holt Kerzen per HTTP: hoechstens alle 4 s (und nur kurz nach Kerzenschluss / beim Start)
        do_fetch = cache is None or last is None or ((res_s <= 60 or (now % res_s) < 8) and now - st.get("hk_fetch_t", 0.0) >= 4)
    else:
        do_fetch = cache is None or last is None or res_s <= 60 or (now % res_s) < 6
    if do_fetch:
        need = min(1000, max(300, _ea_warm(p) * 3))
        data = None
        if hk:
            from hosskombi import hk_fetch_vol, hk_warm, hk_params
            need = hk_warm(hk_params(cfg)) + 40       # nur so viele Kerzen wie noetig (bei Zeitrahmen wie 110m werden sie aus 1m gebaut)
            data = await hk_fetch_vol(symbol, resolution, need, res_s, cfg.get("binance_market_type", "spot"))
            st["hk_fetch_t"] = now
        elif resolution in SUB_MINUTE_RESOLUTIONS:        # Sekunden-Kerzen baut der Bot selbst aus den Live-Preisen
            sec_len = SUB_MINUTE_RESOLUTIONS[resolution]
            local = get_seconds_candles(st, sec_len, need)
            if local and local[0]:
                lts, lo_, lh, ll, lc = local[:5]
                if lts[-1] + sec_len * 1000 > now * 1000:           # die letzte ist die laufende Kerze
                    data = (lts, lo_, lh, ll, lc)
                else:                                              # alle geschlossen: laufende Kerze fehlt noch -> kuenstlich mit dem Live-Preis
                    nxt = lts[-1] + sec_len * 1000
                    px0 = price if price is not None else lc[-1]
                    data = (lts + [nxt], lo_ + [px0], lh + [px0], ll + [px0], lc + [px0])
        else:
            data = await fetch_candles_binance_multi(symbol, resolution, count_back=need, market_type=cfg.get("binance_market_type", "spot"))
        if data and len(data[4]) > _ea_warm(p) + 3:
            ts, o, h, l, c = (x[:-1] for x in data[:5])
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], p["ema"], p["lookback"], p["factor"], p["atr"], p["deg"], p["exit_deg"], p["ha"], hk,
                       tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("hk_"))) if hk else None)
                if cache is None or cache.get("key") != key:
                    prep = await asyncio.to_thread(ea_signals, h, l, c, p, o)
                    ang_full, ema_full, atr_full = await asyncio.to_thread(ea_series, h, l, c, p, o)
                    ha_o_run = None
                    c_ind = c
                    if p["ha"]:
                        _ho, _hh, _hl, _hc = _ha(o, h, l, c)
                        c_ind = _hc
                        ha_o_run = (_ho[-1] + _hc[-1]) / 2.0     # HA-Open der laufenden Kerze
                    arm_l = arm_s = None
                    if hk:
                        from hosskombi import hk_arming
                        arm_l, arm_s, hk_info, hk_bands = await asyncio.to_thread(hk_arming, o, h, l, c, [x for x in data[5][:-1]], cfg)
                        st["hk_info"] = hk_info
                        from hosskombi import hk_bands_at, hk_params as _hkp
                        st["hk_bands"] = hk_bands_at(hk_bands, len(c) - 1, _hkp(cfg))
                    cache = {"key": key, "ts": ts, "o": o, "h": h, "l": l, "c": c, "run_open": data[1][-1], "sig": prep,
                             "ema": ema_full, "atr": atr_full, "ang": ang_full, "c_ind": c_ind, "ha_o": ha_o_run,
                             "arm_l": arm_l, "arm_s": arm_s}
                    _EA_CACHE[symbol] = cache
                else:
                    cache["run_open"] = data[1][-1]
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    buy, sell, xl, xs, ang, _ema_ = cache["sig"]
    handled = st.setdefault("ea_handled", [])
    run_ts = ts[-1] + res_s * 1000
    # --- Sofort-Signal auf der laufenden Kerze
    if p["instant"] and price is not None and (now * 1000 - ts[-1]) / 1000 <= 2 * res_s + 300:
        i = len(c)
        arrs = (cache["ema"] + [None], cache["atr"] + [None], cache["c_ind"], cache["ang"] + [None])
        tri_i = None
        for d_ in ("long", "short"):
            if _ea_cross_price(p, d_, arrs[0], arrs[1], arrs[2], arrs[3], i, cache["run_open"], price, cache["ha_o"]) is not None:
                if hk and not (cache["arm_l"] if d_ == "long" else cache["arm_s"])[-1]:
                    continue        # Hoss Kombi: Signal zaehlt nur, wenn zuletzt (letzte geschlossene Kerze) scharf
                tri_i = d_
                break
        if tri_i is not None and [run_ts, tri_i] not in handled:
            handled.append([run_ts, tri_i])
            del handled[:-20]
            if last is not None:        # direkt nach dem Start nur merken, nicht handeln
                debug_log(f"⚡ [{symbol}] EMA Winkel Sofort-Signal ({'LONG' if tri_i == 'long' else 'SHORT'}) @ {price} - Winkel kreuzt die Schwelle während der laufenden Kerze")
                await _ea_signal(symbol, tri_i, False, False, price, None, "Sofort")
    # --- Sofort-Ausstieg (Winkel-Ausstieg) auf der laufenden Kerze
    if p["instant"] and p["exit_mode"] == "angle" and st["position"] is not None and price is not None and (now * 1000 - ts[-1]) / 1000 <= 2 * res_s + 300:
        i = len(c)
        arrs = (cache["ema"] + [None], cache["atr"] + [None], cache["c_ind"], cache["ang"] + [None])
        fall = (st["position"] == "long") != p["invert"]
        kind = "fall" if fall else "rise"
        if _ea_exit_cross(p, kind, arrs[0], arrs[1], arrs[2], arrs[3], i, cache["run_open"], price, cache["ha_o"]) is not None and [run_ts, "exit-" + kind] not in handled:
            handled.append([run_ts, "exit-" + kind])
            del handled[:-20]
            if last is not None:
                debug_log(f"⚡ [{symbol}] EMA Winkel Sofort-Ausstieg: Winkel kreuzt {p['exit_deg']:g}° während der laufenden Kerze -> {st['position'].upper()} schließen @ {price}")
                await execute_exit(symbol, price, "EA-ANGLE")
                if st["position"] is None:
                    _ea_clear_levels(st)
    # --- Break-Even, wenn der Winkel unter die BE-Schwelle faellt
    if p["be_deg"] > 0 and st["position"] is not None and price is not None:
        pos_ = st["position"]
        i = len(c)
        if p["instant"] and (now * 1000 - ts[-1]) / 1000 <= 2 * res_s + 300 and i - p["lookback"] >= 0:
            ang_now = _ea_hyp(p, cache["ema"][i - 1], cache["atr"][i - 1], cache["ema"][i - p["lookback"]], cache["c_ind"][i - 1], cache["run_open"], price, cache["ha_o"]) if cache["atr"][i - 1] else None
        else:
            ang_now = ang[-1]
        prev_a = st.get("ea_ang_prev")
        st["ea_ang_prev"] = ang_now
        fall = (pos_ == "long") != p["invert"]
        thr_ = p["be_deg"] if fall else -p["be_deg"]
        if prev_a is not None and ang_now is not None and ((fall and prev_a >= thr_ > ang_now) or (not fall and prev_a <= thr_ < ang_now)):
            if not st.get("ea_be_armed"):
                st["ea_be_armed"] = True
                debug_log(f"📡 [{symbol}] EMA Winkel: Winkel {round(ang_now, 1)}° kreuzt {thr_:g}° - Break-Even vorgemerkt (wird gesetzt, sobald die Position im Plus ist)")
        if st.get("ea_be_armed") and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0:
            be_px = _gb_be_px(pos_, st["avg_entry_price"], st["total_coin_size"], p)
            if (pos_ == "long" and price > be_px) or (pos_ == "short" and price < be_px):     # nur im Plus
                st["ea_be_armed"] = False
                if _better(pos_, st.get("ea_sl_price"), be_px):
                    st["ea_sl_price"], st["ea_be"] = be_px, "be"
                    debug_log(f"📡 [{symbol}] EMA Winkel: Position im Plus und Winkel unter Schwelle - SL auf Break-Even {round(be_px, 6)}")
    else:
        st["ea_ang_prev"] = None
    # --- neu geschlossene Kerzen
    if last is not None and ts[-1] <= last:
        if now - st.get("ea_hb", 0.0) > 300:
            st["ea_hb"] = now
            debug_log(f"🟢 [{symbol}] {'Hoss Kombi' if hk else 'EMA Winkel'} läuft ({resolution}, EMA {p['ema']}, Schwelle ±{p['deg']:g}°{', invertiert' if p['invert'] else ''}{', Sofort' if p['instant'] else ''}): "
                      f"Position={st['position'] or 'flach'}, Winkel={round(ang[-1], 1) if ang[-1] is not None else 'n/a'}°, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["ea_last_ts"] = ts[-1]
    if first:
        st["ea_hb"] = now
        if hk and st.get("hk_info"):
            inf = st["hk_info"]
            debug_log(f"🧩 [{symbol}] Hoss Kombi Scharfschaltung jetzt - LONG: Wolke {'✔' if inf['long']['cloud'] else '✖'} OBV-RSI {'✔' if inf['long']['rsi'] else '✖'} Welle {'✔' if inf['long']['wave'] else '✖'} | "
                      f"SHORT: Wolke {'✔' if inf['short']['cloud'] else '✖'} OBV-RSI {'✔' if inf['short']['rsi'] else '✖'} Welle {'✔' if inf['short']['wave'] else '✖'}")
        debug_log(f"🟢 [{symbol}] {'Hoss Kombi' if hk else 'EMA Winkel'} gestartet ({resolution}, EMA {p['ema']}, Schwelle ±{p['deg']:g}°{', Sofort' if p['instant'] else ''}): "
                  f"Winkel jetzt {round(ang[-1], 1) if ang[-1] is not None else 'n/a'}°, wartet auf die nächste Kreuzung")
        return
    for i in new_idx:
        tri_c = None if (buy[i] and sell[i]) else "long" if buy[i] else "short" if sell[i] else None
        if hk and tri_c is not None and not (cache["arm_l"] if tri_c == "long" else cache["arm_s"])[i]:
            debug_log(f"⏭️ [{symbol}] Hoss Kombi: {tri_c.upper()}-Signal ({round(ang[i], 1)}°) nicht scharf - ignoriert (Wolke/OBV-RSI/Wellenanker nicht alle erfüllt)")
            tri_c = None
        if p["instant"] and tri_c is not None and [ts[i], tri_c] in handled:
            continue        # schon beim Kreuzen sofort gehandelt (Kerzenzeit = Zeit der damals laufenden Kerze)
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        if p["instant"] and (([ts[i], "exit-fall"] in handled and xl[i]) or ([ts[i], "exit-rise"] in handled and xs[i])):
            xl_i, xs_i = False, False       # Winkel-Ausstieg wurde schon sofort ausgefuehrt
        else:
            xl_i, xs_i = xl[i], xs[i]
        await _ea_signal(symbol, tri_c, xl_i, xs_i, px, ang[i])


def _ea_simulate(candles, cfg, p, sig=None, start_i=None, lv_fn=None, half_fn=None, sl_fn=None):
    """Backtest-Gegenstueck zu _ea_signal/_ea_sl_tp: Einstieg/Wechsel zum Schlusskurs (bzw. Sofort-Kreuzungskurs), SL/TP ab der naechsten
    Kerze ueber Hoch/Tief (SL gewinnt bei Gleichzeitigkeit)."""
    ts, o, h, l, c = candles[0], candles[1], candles[2], candles[3], candles[4]
    n = len(c)
    margin, leverage = cfg["margin"], cfg["leverage"]
    if sig is None:
        if p["instant"]:
            sig = ea_signals_instant(o, h, l, c, p)[:7]
        else:
            b_, s_, xl_, xs_, _a, _e = ea_signals(h, l, c, p, o)
            sig = (b_, s_, None, xl_, xs_, None, None)
    buy, sell, entry_px, xl, xs, xl_px, xs_px = sig
    be_l, be_s = ea_be_flags(o, h, l, c, p) if p["be_deg"] > 0 else (None, None)
    if start_i is None:
        start_i = _ea_warm(p)
    position, trades, counts, last_sig = None, [], {"long": 0, "short": 0}, None

    def open_pos(direction, price, i):
        size = (margin * leverage) / price
        sl, tp = _gb_levels(direction, price, size, p)
        if sl_fn:
            sl_b = sl_fn(direction, price, i)
            if sl_b is not None:
                sl = sl_b
        counts[direction] += 1
        tdist = (p["trail_usd"] / size) if p.get("trail_usd", 0) > 0 and size > 0 else None
        if tdist:
            t0 = price - tdist if direction == "long" else price + tdist
            if _better(direction, sl, t0):
                sl = t0
        return {"dir": direction, "entry": price, "size": size, "entry_i": i, "sl": sl, "tp": tp, "n": 1, "tdist": tdist, "best": price,
                "tps": (lv_fn(direction, price, i) if lv_fn else _gb_ladder(direction, price, size, p)), "done": 0, "prot": False,
                "half": (half_fn(direction, price, i) if half_fn else None)}

    def _bt_close_x(trades_, *a_, **k_):           # aufgestockte Positionen (TMO Scalper): Anzahl Einstiege + Nachkaeufe an den Trade haengen
        n0_ = len(trades_)
        _bt_close_trade(trades_, *a_, **k_)
        if position is not None and position.get("n", 1) > 1 and len(trades_) > n0_:
            t_ = trades_[-1]
            t_["entries"] = position["n"]
            t_["adds"] = list(position.get("adds") or [])
            t_["reason"] = f'{t_.get("reason", "")} ×{position["n"]} Einstiege'

    for i in range(max(start_i, 1), n):
        if position is not None and position["entry_i"] < i:
            d, e, sl, tp = position["dir"], position["entry"], position["sl"], position["tp"]
            if sl is not None and ((d == "long" and l[i] <= sl) or (d == "short" and h[i] >= sl)):
                prot = position["prot"]
                _bt_close_x(trades, d, e, sl, position["size"], i, position["entry_i"], "EA-SL-TP1" if prot == "tp1" else "EA-BREAKEVEN" if prot else "EA-SL", ts=ts)
                position = None
                opp = "short" if d == "long" else "long"
                if p["always"] in ("sl", "all") and _ea_allowed(opp, p):
                    position = open_pos(opp, sl, i)
            elif position["tps"]:
                lad = position["tps"]
                while position is not None and position["done"] < len(lad):
                    px, pct = lad[position["done"]]
                    if not ((d == "long" and h[i] >= px) or (d == "short" and l[i] <= px)):
                        break
                    k = position["done"]
                    if (k == len(lad) - 1 and not p.get("keep_rest")) or pct >= 99.5:
                        _bt_close_x(trades, d, e, px, position["size"], i, position["entry_i"], f"EA-TP{k + 1}", ts=ts)
                        position = None
                        opp = "short" if d == "long" else "long"
                        if p["always"] == "all" and _ea_allowed(opp, p):
                            position = open_pos(opp, px, i)
                        break
                    cs = position["size"] * pct / 100.0
                    _bt_close_x(trades, d, e, px, cs, i, position["entry_i"], f"EA-TP{k + 1}", ts=ts)
                    position["size"] -= cs
                    position["done"] = k + 1
                    if k == 0 and p["be"] and _better(d, position["sl"], _gb_be_px(d, e, position["size"], p)):
                        position["sl"], position["prot"] = _gb_be_px(d, e, position["size"], p), "be"
                    elif k == 1 and p["sl_to_tp1"] and _better(d, position["sl"], lad[0][0]):
                        position["sl"], position["prot"] = lad[0][0], "tp1"
            elif tp is not None and ((d == "long" and h[i] >= tp) or (d == "short" and l[i] <= tp)):
                _bt_close_x(trades, d, e, tp, position["size"], i, position["entry_i"], "EA-TP", ts=ts)
                position = None
                opp = "short" if d == "long" else "long"
                if p["always"] == "all" and _ea_allowed(opp, p):
                    position = open_pos(opp, tp, i)
            if position is not None and position["entry_i"] < i and position.get("tdist"):         # Trailing-SL: folgt dem besten Kurs, wirkt ab der naechsten Kerze
                position["best"] = max(position["best"], h[i]) if d == "long" else min(position["best"], l[i])
                cand_ = position["best"] - position["tdist"] if d == "long" else position["best"] + position["tdist"]
                if _better(d, position["sl"], cand_):
                    position["sl"] = cand_
            if position is not None and position["entry_i"] < i and p["be_usd"] > 0 and not position["prot"]:
                move = p["be_usd"] / position["size"]
                if (d == "long" and h[i] - position["entry"] >= move) or (d == "short" and position["entry"] - l[i] >= move):
                    position["sl"], position["prot"] = _gb_be_px(d, position["entry"], position["size"], p), "be"
            if position is not None and position["entry_i"] < i and position.get("half") is not None and not position["prot"]:
                hf = position["half"]       # halber Weg zur Mittellinie beruehrt -> SL auf Break-Even (ab der naechsten Kerze)
                if (d == "long" and h[i] >= hf) or (d == "short" and l[i] <= hf):
                    position["half"] = None
                    nb_ = _gb_be_px(d, position["entry"], position["size"], p)
                    if _better(d, position["sl"], nb_):
                        position["sl"], position["prot"] = nb_, "be"
            if position is not None and position["entry_i"] < i and be_l is not None:
                if (be_l[i] if (d == "long") != p["invert"] else be_s[i]):      # Winkel faellt unter die BE-Schwelle -> vormerken
                    position["be_armed"] = True
                if position.get("be_armed"):        # SL auf Break-Even erst, wenn die Position im Plus ist (Schlusskurs), wirkt ab der naechsten Kerze
                    nb = _gb_be_px(d, position["entry"], position["size"], p)
                    if (d == "long" and c[i] > nb) or (d == "short" and c[i] < nb):
                        position["be_armed"] = False
                        if _better(d, position["sl"], nb):
                            position["sl"], position["prot"] = nb, "be"
        if position is not None and p.get("stall_bars", 0) > 0 and i - position["entry_i"] == p["stall_bars"] and position["done"] == 0:
            d_, e_ = position["dir"], position["entry"]          # Zeit-Stopp: nach N Kerzen nicht ueber dem Einstieg (in Richtung) -> zum Schlusskurs raus
            if (c[i] <= e_) if d_ == "long" else (c[i] >= e_):
                _bt_close_x(trades, d_, e_, c[i], position["size"], i, position["entry_i"], "EA-ZEIT", ts=ts)
                position = None
        tri = None if (buy[i] and sell[i]) else "long" if buy[i] else "short" if sell[i] else None
        price = entry_px[i] if (entry_px is not None and entry_px[i] is not None and tri is not None) else c[i]
        if tri is not None:             # "Immer nur Wechsel" wie im Pine-Script
            if p["alternate"] and tri == last_sig:
                tri = None
            else:
                last_sig = tri
        if tri is None:
            if position is not None and (p["exit_mode"] == "angle" or p.get("exit_ema")) and position["entry_i"] < i:
                if _ea_angle_exit(position["dir"], xl[i], xs[i], p["invert"]):
                    fall = (position["dir"] == "long") != p["invert"]
                    xpx = (xl_px[i] if fall else xs_px[i]) if xl_px is not None else None
                    _bt_close_x(trades, position["dir"], position["entry"], xpx if xpx is not None else c[i], position["size"], i, position["entry_i"], "EA-EMA-EXIT" if p.get("exit_ema") else "EA-ANGLE", ts=ts)
                    position = None
            continue
        if p["invert"]:
            tri = "short" if tri == "long" else "long"
        if position is None:
            if _ea_allowed(tri, p):
                position = open_pos(tri, price, i)
            continue
        if tri == position["dir"] and p.get("stack"):        # Aufstocken: jedes weitere Signal in dieselbe Richtung kauft nach (gewichteter Durchschnitt)
            if position["n"] < p["max_entries"] and i - position.get("last_i", position["entry_i"]) >= p.get("min_gap", 0):      # Mindestabstand in Kerzen zwischen zwei Einstiegen
                position["last_i"] = i
                add = (margin * leverage) / price
                position["entry"] = (position["entry"] * position["size"] + price * add) / (position["size"] + add)
                position["size"] += add
                position["n"] += 1
                position.setdefault("adds", []).append({"i": i, "price": price})
                counts[tri] += 1
                if position["prot"]:
                    nb_ = _gb_be_px(tri, position["entry"], position["size"], p)
                    if _better(tri, position["sl"], nb_):
                        position["sl"] = nb_
                elif p.get("keep_levels"):          # Liquidity Scalping: SL beim Nachkauf neu setzen (TP/TP1 bleiben die des ersten Einstiegs)
                    if p.get("ls_sl_mode") == "fixed":
                        position["sl"] = _gb_levels(tri, position["entry"], position["size"], p)[0]      # fester $-Wert bezieht sich auf die ganze aufgestockte Position
                    elif p.get("ls_sl_mode") == "swing" and p.get("ls_add_sl") == "new" and sl_fn is not None:
                        nsl_ = sl_fn(tri, price, i)
                        if nsl_ is not None:
                            position["sl"] = nsl_
                else:
                    position["sl"] = _gb_levels(tri, position["entry"], position["size"], p)[0]      # fester SL bezieht sich auf die ganze (aufgestockte) Position
            continue
        if tri == position["dir"] or p["exit_mode"] != "flip":
            continue
        ok = _ea_allowed(tri, p) and not p.get("opp_close")
        _bt_close_x(trades, position["dir"], position["entry"], price, position["size"], i, position["entry_i"], "EA-FLIP" if ok else "EA-GEGENSIGNAL" if p.get("opp_close") else "EA-EXIT-DIR", ts=ts)
        position = open_pos(tri, price, i) if ok else None
    if position is not None:
        _bt_close_x(trades, position["dir"], position["entry"], c[n - 1], position["size"], n - 1, position["entry_i"], "END-OF-BACKTEST", ts=ts)
    return trades, counts


async def run_ea_backtest(symbol, cfg, days, exclude_top_n=1):
    max_candles = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = _ea_cfg(cfg).get("ea_resolution", "5m")
    if not _ea_res_ok(resolution):
        resolution = "5m"
    if resolution in SUB_MINUTE_RESOLUTIONS:
        max_candles = min(max_candles, 5000)
    p = _ea_params(cfg)
    hk = cfg.get("entry_mode") == "hoss_kombi"
    hk_txt = ""
    hk_txt_short = ""
    if hk:
        from hosskombi import hk_fetch_vol, hk_arming, hk_filter_sig, hk_warm, hk_params
        if resolution in SUB_MINUTE_RESOLUTIONS:
            resolution = "1m"
        res_s_ = _res_seconds(resolution)
        want = int(min(max_candles, max(1, days * 86400 // res_s_)))
        vd = await hk_fetch_vol(symbol, resolution, want, res_s_, cfg.get("binance_market_type", "spot"))
        if not vd:
            return {"error": "Keine Kerzen mit Volumen erhalten (Hoss Kombi braucht Volumen, Quelle: Binance)."}
        if len(vd[4]) - 1 < want * 0.95:
            hk_txt_short = f"ACHTUNG: nur {len(vd[4]) - 1} von {want} gewünschten Kerzen erhalten. "
        else:
            hk_txt_short = ""
        candles = tuple(x[:-1] for x in vd)         # die (laufende) letzte Kerze weglassen
    else:
        candles, err = await _fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
        if err:
            return {"error": err}
    if not candles or len(candles[4]) < _ea_warm(p) + 50:
        return {"error": "Zu wenig historische Kerzen für einen aussagekräftigen Backtest erhalten."}
    ts = candles[0]
    sig_ = None
    bands_box = []
    lv_fn = None
    half_fn = None
    if hk:
        o_, h_, l_, c_, v_ = candles[1], candles[2], candles[3], candles[4], candles[5]
        if len(c_) < hk_warm(hk_params(cfg)) + 50:
            return {"error": "Zu wenig historische Kerzen für die Scharfschaltung (Wolke/OBV-RSI/Wellenanker) erhalten."}

        def _hk_sig():
            if p["instant"]:
                raw = ea_signals_instant(o_, h_, l_, c_, p)[:7]
            else:
                b0, s0, xl0, xs0, _a0, _e0 = ea_signals(h_, l_, c_, p, o_)
                raw = (b0, s0, None, xl0, xs0, None, None)
            al, as_, info, bands_ = hk_arming(o_, h_, l_, c_, v_, cfg)
            bands_box.append(bands_)
            n_raw = (sum(1 for x in raw[0] if x), sum(1 for x in raw[1] if x))
            fs = hk_filter_sig(raw, al, as_, p["instant"])
            return fs, n_raw, (sum(1 for x in fs[0] if x), sum(1 for x in fs[1] if x))
        sig_, n_raw, n_arm = await asyncio.to_thread(_hk_sig)
        _hp = hk_params(cfg)
        _sh = 1 if p["instant"] else 0

        def lv_fn(direction, price, i):
            from hosskombi import hk_bands_at, hk_ladder
            return hk_ladder(direction, price, hk_bands_at(bands_box[0], i - _sh, _hp), _hp)

        def half_fn(direction, price, i):
            if not _hp["be_half"]:
                return None
            from hosskombi import hk_bands_at, hk_half_trigger
            return hk_half_trigger(direction, price, hk_bands_at(bands_box[0], i - _sh, _hp))
        hk_txt = (hk_txt_short + f"HOSS KOMBI: nur scharfe Signale (Wolke {'an' if hk_params(cfg)['cloud_on'] else 'aus'}, OBV-RSI {'an' if hk_params(cfg)['rsi_on'] else 'aus'}, "
                  f"Wellenanker {'an' if hk_params(cfg)['wave_on'] else 'aus'}): von {n_raw[0]} Long-/{n_raw[1]} Short-Kreuzungen waren {n_arm[0]}/{n_arm[1]} scharf. ")
    trades, counts = await asyncio.to_thread(_ea_simulate, candles, cfg, p, sig_, None, lv_fn, half_fn)
    stats = summarize_backtest_trades(trades, exclude_top_n)
    tp_txt = f"TP1 ${p['tp1_usd']:g}/TP2 ${p['tp2_usd']:g}/TP3 ${p['tp3_usd']:g}" if p["tp_mode"] == "partial" else f"TP ${p['tp_usd']:g}"
    if hk:
        tp_txt = f"TP1 = {'Band um die VWAP-Mittellinie ±' + format(hk_params(cfg)['mid_pct'], 'g') + ' % (Long: unterer, Short: oberer Rand)' if hk_params(cfg)['mid_pct'] > 0 else 'VWAP-Mittellinie'} ({hk_params(cfg)['tp1_pct']:g} %), danach SL auf Einstieg, TP2 = gegenüberliegendes Band (Dev {hk_params(cfg)['tp_band']}){', Break-Even auf halbem Weg zum TP1' if hk_params(cfg)['be_half'] else ''}"
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1),
        "candles_processed": len(ts), "candle_cap": max_candles, "cache_used": False,
        "note": f"{hk_txt}EMA {p['ema']}, Winkel über {p['lookback']} Kerzen (Skalierung {p['factor']:g}, ATR {p['atr']}), Signal ab ±{p['deg']:g}°, "
                f"{'Heikin-Ashi-Kerzen, ' if p['ha'] else ''}{'Sofort (während der Kerze, Näherung aus Open/Hoch/Tief)' if p['instant'] else 'Kerzenschluss'}, Ausstieg={p['exit_mode']}"
                f"{', INVERTIERT' if p['invert'] else ''}, Richtung {p['direction']}, SL ${p['sl_usd']:g}, {tp_txt}, Break-Even ab ${p['be_usd']:g}{f", Break-Even wenn Winkel unter {p['be_deg']:g}° fällt" if p['be_deg'] > 0 else ""}, immer im Trade={p['always']}. "
                f"SL/TP intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst).",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ---- Monte-Carlo (Werte) und Zeiteinheiten-Test -------------------------------------------------------------
EA_MC_PARAMS = {
    "ema": ("ea_ema_len", int, 0), "lookback": ("ea_lookback", int, 0), "factor": ("ea_factor", float, 1), "deg": ("ea_entry_deg", float, 0),
    "sl_usd": ("ea_sl_usd", float, 2), "be_usd": ("ea_be_trigger_usd", float, 2), "tp_usd": ("ea_tp_usd", float, 2),
    "tp1_usd": ("ea_tp1_usd", float, 2), "tp2_usd": ("ea_tp2_usd", float, 2), "tp3_usd": ("ea_tp3_usd", float, 2),
    "tp1_pct": ("ea_tp1_pct", float, 0), "tp2_pct": ("ea_tp2_pct", float, 0),
}
_EA_MC_ZERO_OK = ("sl_usd", "be_usd", "tp_usd", "tp1_usd", "tp2_usd", "tp3_usd")


def _ea_split_rows(trades, split_ts, exclude_top_n):
    stt = summarize_backtest_trades(trades, exclude_top_n)
    tr = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], exclude_top_n)
    te = summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], exclude_top_n)
    return stt, tr, te


def _ea_mc_compute(candles, cfg, combos, base_p, start_i, exclude_top_n, deadline):
    ts, o, h, l, c = candles[0], candles[1], candles[2], candles[3], candles[4]
    n = len(c)
    split_ts = ts[start_i + int((n - start_i) * (1 - GB_MC_TEST_FRACTION))]
    sig_cache = {}

    def run_one(over):
        p = dict(base_p, **over)
        key = (p["ema"], p["lookback"], p["factor"], p["deg"], p["atr"], p["exit_deg"], p["instant"], p["ha"])
        if key not in sig_cache:     # Signale haengen nur von den Winkel-Werten ab, nicht von SL/TP
            if p["instant"]:
                sig_cache[key] = ea_signals_instant(o, h, l, c, p)[:7]
            else:
                b_, s_, xl_, xs_, _a, _e = ea_signals(h, l, c, p, o)
                sig_cache[key] = (b_, s_, None, xl_, xs_, None, None)
        trades, _cnt = _ea_simulate(candles, cfg, p, sig_cache[key], start_i)
        stt, tr, te = _ea_split_rows(trades, split_ts, exclude_top_n)
        row = {EA_MC_PARAMS[k][0]: p[k] for k in EA_MC_PARAMS}
        row.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                    "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                    "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
        return row

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
        if len(sig_cache) > 40:
            sig_cache.clear()
    return out, run_one({})


def _ea_mc_valid(eff):
    if eff["tp_mode"] == "partial":
        return (eff["tp1_usd"] > 0 and (eff["tp2_usd"] == 0 or eff["tp2_usd"] > eff["tp1_usd"])
                and (eff["tp3_usd"] == 0 or eff["tp3_usd"] > max(eff["tp1_usd"], eff["tp2_usd"])))
    return True


async def run_ea_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    """Wie run_gb_montecarlo: Raster (wenn der Raum in 'runs' passt) sonst Zufall; Training (70 %) / Test (30 %); die aktuellen Einstellungen laufen als Referenz mit."""
    base_p = _ea_params(cfg)
    resolution = cfg.get("ea_resolution", "5m")
    if not _ea_res_ok(resolution):
        resolution = "5m"
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b) in vary.items():
            if k not in EA_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = EA_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b)))
            if (k in _EA_MC_ZERO_OK and lo < 0) or (k not in _EA_MC_ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (SL, TP und Break-Even dürfen 0 sein)."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    if base_p["tp_mode"] != "partial" and any(k in ranges for k in ("tp1_usd", "tp2_usd", "tp3_usd", "tp1_pct", "tp2_pct")):
        return {"error": "TP1/TP2/TP3 wirken nur bei „Teil-TPs“. Bitte oben umstellen (oder die Haken entfernen)."}
    if base_p["tp_mode"] == "partial" and "tp_usd" in ranges:
        return {"error": "Der einzelne Take-Profit wirkt im Modus „Teil-TPs“ nicht - bitte stattdessen TP1/TP2/TP3 variieren."}
    max_candles = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    if resolution in SUB_MINUTE_RESOLUTIONS:
        max_candles = min(max_candles, 5000)
    p_max = dict(base_p, **{k: ranges[k][1] for k in ranges if k in base_p})
    candles, err = await _fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    n = len(candles[4]) if candles else 0
    note = ""
    if n > GB_MC_MAX_CANDLES:
        candles = tuple(x[-GB_MC_MAX_CANDLES:] for x in candles)
        note = f"Hinweis: aus Speichergründen wurden nur die jüngsten {GB_MC_MAX_CANDLES} von {n} Kerzen getestet."
        n = GB_MC_MAX_CANDLES
    ts = candles[0]
    start_i = _ea_warm(p_max)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n} erhalten, der Winkel braucht ~{start_i} Kerzen Einlaufzeit, danach sollten noch mind. 300 zum Testen übrig sein. Mehr Tage wählen."}
    runs = max(1, min(GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = EA_MC_PARAMS[k][1], EA_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = 10 ** -dec
            vals = [round(lo + i * step, dec) for i in range(int(round((hi - lo) / step)) + 1)] if dec > 0 else [float(x) for x in range(int(lo), int(hi) + 1)]
        axes[k] = vals
        space *= len(vals)
    base_key = tuple(base_p[k] for k in keys)
    combos = []
    if space <= runs + 1:
        for tup in itertools.product(*(axes[k] for k in keys)):
            if tup != base_key and _ea_mc_valid(dict(base_p, **dict(zip(keys, tup)))):
                combos.append(dict(zip(keys, tup)))
        note = (f"Raster: alle {space} Kombinationen werden getestet. " + note).strip()
    else:
        rng = random.Random(seed)
        seen = {base_key}
        for _ in range(runs * 30):
            if len(combos) >= runs:
                break
            over = {k: rng.choice(axes[k]) for k in keys}
            key = tuple(over[k] for k in keys)
            if key not in seen and _ea_mc_valid(dict(base_p, **over)):
                seen.add(key)
                combos.append(over)
        note = (f"Zufall: {len(combos)} von {space} möglichen Kombinationen gezogen (mehr Durchläufe = dichter). " + note).strip()
    deadline = time.time() + GB_MC_TIME_BUDGET
    results, baseline = await asyncio.to_thread(_ea_mc_compute, candles, cfg, combos, base_p, start_i, exclude_top_n, deadline)
    reliable = [r for r in results if r["trades"] >= GB_MC_MIN_RELIABLE_TRADES]
    robust = [r for r in reliable if r["pnl_train"] > 0 and r["pnl_test"] > 0 and r["trades_test"] >= 3]
    best = sorted(results, key=lambda r: (r["trades"] >= GB_MC_MIN_RELIABLE_TRADES, r["total_pnl_usd"]), reverse=True)
    robust_sorted = sorted(robust, key=lambda r: r["pnl_test"], reverse=True)
    worst = sorted(results, key=lambda r: r["total_pnl_usd"])
    lowdd = []
    for r in reliable:
        dd = abs(r["max_drawdown_usd"] or 0)
        if r["total_pnl_usd"] <= 0 or (max_dd_usd > 0 and dd > max_dd_usd):
            continue
        lowdd.append(dict(r, pnl_dd_ratio=round(r["total_pnl_usd"] / dd, 2) if dd > 0 else 999.0))
    lowdd.sort(key=lambda r: (r["pnl_dd_ratio"], r["pnl_test"]), reverse=True)
    pnls = sorted(r["total_pnl_usd"] for r in reliable)
    if len(results) < len(combos):
        note += f" Zeitlimit erreicht: nur {len(results)} von {len(combos)} Kombinationen geschafft - Zeitraum verkürzen."
    return {
        "symbol": symbol, "resolution": resolution, "exit_mode": base_p["exit_mode"],
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(GB_MC_TEST_FRACTION * 100),
        "varied": [EA_MC_PARAMS[k][0] for k in EA_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": robust_sorted[:30], "results": best[:30], "worst_results": worst[:20],
    }


def _ea_tf_one(c1, res, k, cfg, base_p, window_start, split_ts, exclude_top_n):
    c = _agg_minutes(c1, k)
    ts = c[0]
    start_i = next((i for i, t in enumerate(ts) if t >= window_start), len(ts))
    if len(c[4]) < _ea_warm(base_p) + 20 or len(c[4]) - start_i < 20:
        return None
    trades, _cnt = _ea_simulate(c, cfg, dict(base_p), None, start_i)
    stt, tr, te = _ea_split_rows(trades, split_ts, exclude_top_n)
    dd = abs(stt["max_drawdown_usd"] or 0)
    return {"resolution": res, "minutes": k, "candles": len(c[4]) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
            "total_pnl_usd": stt["total_pnl_usd"], "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"],
            "max_drawdown_usd": stt["max_drawdown_usd"], "pnl_dd_ratio": round(stt["total_pnl_usd"] / dd, 2) if dd > 0 else None,
            "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"],
            "robust": 1 if (tr["total_pnl_usd"] > 0 and te["total_pnl_usd"] > 0 and te["trades"] >= 3) else 0}


async def run_ea_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    """Die aktuellen Einstellungen auf JEDER gewaehlten Zeiteinheit (alle aus EINER 1m-Abfrage, im selben Zeitfenster; Training 70 % / Test 30 %)."""
    base_p = _ea_params(cfg)
    wanted = set(resolutions or [])
    tfs = [r for r in GB_TF_LIST if r in wanted and r not in SUB_MINUTE_RESOLUTIONS]
    if not tfs:
        return {"error": "Bitte mindestens eine Zeiteinheit auswählen."}
    max_c = BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    eff_days = min(days, max(1, max_c // 1440))
    c1, err = await _fetch_cached_mo7_backtest_candles(symbol, "1m", eff_days, max_c, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    if not c1 or len(c1[4]) < 500:
        return {"error": "Zu wenig 1m-Kerzen erhalten."}
    c1 = tuple(x[:-1] for x in c1[:5])
    ts1 = c1[0]
    mins = {r: max(1, int(round(_res_seconds(r) / 60))) for r in tfs}
    warm_min = max(_ea_warm(base_p) * mins[r] for r in tfs)
    window_start = ts1[0] + warm_min * 60000
    usable_days = (ts1[-1] - window_start) / 86_400_000
    if usable_days < 1:
        return {"error": f"Zu kurzer Zeitraum: der Winkel braucht auf der langsamsten Zeiteinheit ~{round(warm_min / 1440, 1)} Tage Einlaufzeit. Mehr Tage wählen (mind. ~{int(warm_min / 1440) + 3}) oder die langsamen Zeiteinheiten abwählen."}
    split_ts = window_start + (ts1[-1] - window_start) * (1 - GB_MC_TEST_FRACTION)
    deadline = time.time() + GB_TF_TIME_BUDGET
    rows, skipped = [], []
    for r in tfs:
        if time.time() > deadline:
            skipped.append(r)
            continue
        row = await asyncio.to_thread(_ea_tf_one, c1, r, mins[r], cfg, base_p, window_start, split_ts, exclude_top_n)
        if row is None:
            skipped.append(r)
        else:
            row["current"] = 1 if r == cfg.get("ea_resolution") else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note = f"Alle Zeiteinheiten werden aus 1m-Kerzen gebildet (an der Uhrzeit ausgerichtet) und handeln im selben Fenster. EMA {base_p['ema']}, Schwelle ±{base_p['deg']:g}°, Ausstieg {base_p['exit_mode']}" \
           + (", invertiert" if base_p["invert"] else "") + (", Sofort-Signal" if base_p["instant"] else "") + "."
    if eff_days < days:
        note += f" Hinweis: wegen der Kerzen-Obergrenze nur {eff_days} statt {days} Tage geladen."
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": base_p["exit_mode"], "requested_days": days, "days_loaded": round((ts1[-1] - ts1[0]) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(GB_MC_TEST_FRACTION * 100),
            "note": note, "results": rows, "robust_count": sum(r["robust"] for r in rows)}


def ea_chart_payload(ts, o, h, l, c, cfg, max_bars=1000):
    p = _ea_params(cfg)
    n = len(c)
    if n < _ea_warm(p) + 5:
        return None
    m = n - 1
    buy, sell, xl, xs, ang, ema = ea_signals(h[:m], l[:m], c[:m], p, o[:m])
    off = max(0, n - max_bars)
    if p["ha"]:     # im Chart dann auch die Heikin-Ashi-Kerzen zeigen
        _ho, _hh, _hl, _hc = _ha(o, h, l, c)
        candles = [{"time": ts[i] // 1000, "open": _ho[i], "high": _hh[i], "low": _hl[i], "close": _hc[i]} for i in range(off, n)]
    else:
        candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, n)]
    markers, last_sig = [], None
    for i in range(0, m):
        d_ = "long" if buy[i] else "short" if sell[i] else None
        if d_ is None or (p["alternate"] and d_ == last_sig):
            continue
        last_sig = d_
        if i >= off:
            markers.append({"time": ts[i] // 1000, "kind": d_, "price": c[i], "text": f"{d_.upper()} {round(ang[i])}°"})
    ema_line = [{"time": ts[i] // 1000, "value": round(ema[i], 8)} for i in range(off, m)]
    return {"candles": candles, "wt1": [], "wt2": [], "markers": markers, "levels": [], "boxes": [],
            "gb_lines": [{"key": "ea_ema", "label": f"EMA {p['ema']}", "data": ema_line}],
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": n}


# ============================================================================
# CHART (Bot-Dashboard): Kerzen + EMA-Linie + gruene Bloecke + BUY/SELL-Pfeile
# ============================================================================
GB_CHART_RANGE_PCT = 15.0   # wie im Pine-Skript: Bloecke nur im Umkreis von 15 % um den Kurs
GB_CHART_MAX_UNITS = 6      # je Seite max. 6 Einheiten (= bis zu 26 Bloecke), damit der Chart schnell bleibt


def gb_chart_payload(ts, o, h, l, c, cfg, max_bars=1000):
    p = _gb_params(cfg)
    n = len(c)
    if n < _gb_warm(p) + 5:
        return None
    # Sofort-Modus: die laufende Kerze zaehlt mit (ihr "Schluss" ist der Live-Preis), sonst nur geschlossene Kerzen
    m = n if p["instant"] else n - 1
    buy, sell, ema = gb_signals(c[:m], p)
    off = max(0, n - max_bars)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, n)]
    markers = []
    for i in range(off, m):
        if buy[i]:
            markers.append({"time": ts[i] // 1000, "kind": "long", "price": c[i], "text": "BUY"})
        elif sell[i]:
            markers.append({"time": ts[i] // 1000, "kind": "short", "price": c[i], "text": "SELL"})
    ema_line = [{"time": ts[i] // 1000, "value": round(ema[i], 8)} for i in range(off, m)]
    # gruene Bloecke um den aktuellen Kurs (wie im Pine-Skript, ueber die ganze Breite)
    boxes = []
    last = c[n - 1]
    if last > 0:
        unit = _unit(last, p["fine"], p["div"])
        half = 0.02 * unit * p["width"]
        kc = math.floor(last / unit)
        max_dst = last * GB_CHART_RANGE_PCT / 100.0
        nn = min(math.ceil(max_dst / unit), GB_CHART_MAX_UNITS)
        t1, t2 = ts[off] // 1000, ts[n - 1] // 1000
        for i in range(-nn, nn + 1):
            for offs in (0.2, 0.8):
                lvl = (kc + i + offs) * unit
                if lvl > 0 and abs(lvl - last) <= max_dst:
                    boxes.append({"kind": "long", "state": "open", "armed": False, "t1": t1, "t2": t2, "top": lvl + half, "bottom": lvl - half})
    return {"candles": candles, "wt1": [], "wt2": [], "markers": markers, "levels": [], "boxes": boxes,
            "gb_lines": [{"key": "gb_ema", "label": f"EMA {p['ema']}", "data": ema_line}],
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": n}
