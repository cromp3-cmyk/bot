"""
Winkel Kombi - eigene Strategie nach dem Hintergrund-Signal "Hintergrund (Winkel)" im Wellenanker-Pine-Skript.

Pine:  alleGruen = alle angehakten Winkel > minDeg,  alleRot = alle angehakten Winkel < -minDeg
       BUY  = alleGruen und das letzte Signal war nicht BUY      SELL = alleRot und das letzte Signal war nicht SELL
       -> das naechste Signal kommt erst beim Wechsel zur anderen Farbe (strikt abwechselnd, die Position dreht dann direkt).
Die vier Winkel (Moneyflow, Wellenanker wt1, Stochastic, 9-EMA) werden einzeln ausgewaehlt, die Winkel-Berechnung kommt aus winkel3.py /
mf_winkel.py (gleiche Formel wie im Skript). Einstellbar sind nur: Zeitrahmen (ab 5 Sek), die 4 Winkel-Werte (Winkel ueber X Kerzen,
Skalierung, Glaettung, Hintergrund erst ab Grad), die Auswahl der Winkel, optional TP1 (Teilverkauf, danach SL auf Einstieg), fester SL und
optional "Schneller Wechsel" (Position dreht schon, wenn der ERSTE Winkel die Farbe wechselt).
Die Positionsverwaltung laeuft ueber die gemeinsame EMA-Winkel-Engine aus greenblock.py (exit_mode "flip").
"""
import asyncio
import datetime
import itertools
import math
import random
import time

import mf_winkel as M
import winkel3 as W

WK_STEP = {"deg": 2.0, "tp1_usd": 0.5, "sl_usd": 0.5, "trail_usd": 0.5}
WK_MC_PARAMS = {
    "lookback": ("wk_lookback", int, 0), "factor": ("wk_factor", float, 1), "smooth": ("wk_smooth", int, 0), "deg": ("wk_deg", float, 0),
    "tp1_usd": ("wk_tp1_usd", float, 2), "sl_usd": ("wk_sl_usd", float, 2), "trail_usd": ("wk_trail_usd", float, 2), "combo": ("wk_combo", str, 0),
}
_ANG = ("mf", "wa", "st", "ema", "sq")
_BASE = ("mf", "wa", "st", "ema")
_SQ_NAME = "Squeeze Momentum"


def _combos(use_sq):
    """Alle Kombinationen: 15 ohne, 31 mit dem Squeeze-Momentum-Winkel."""
    a = _ANG if use_sq else _BASE
    return ["+".join(c_) for r_ in range(len(a), 0, -1) for c_ in itertools.combinations(a, r_)]


COMBOS = _combos(False)
_ZERO_OK = ("deg", "tp1_usd", "sl_usd", "trail_usd")


def _g():
    return M._g()


def _keys(p):
    """Aktive Winkel (Reihenfolge wie im Pine-Dashboard, Squeeze zuletzt)."""
    return [k for k in _BASE if p["use_" + k]] + (["sq"] if p.get("use_sq") else [])


def _wbase(p):
    """Parameter nur fuer die drei Basis-Winkel aus winkel3.py (Moneyflow, Wellenanker, Stochastic); EMA und Squeeze rechnet dieses Modul selbst.
    Ist keiner der drei gewaehlt, laeuft Stochastic als Platzhalter mit (wird nicht gezaehlt)."""
    q = dict(p, use_ema=False)
    real = any(p["use_" + k] for k in ("mf", "wa", "st"))
    if not real:
        q["use_st"] = True
    return q, real


def _warm(p):
    q, _real = _wbase(p)
    ws = [W.w3_warm(q)]
    if p.get("use_ema"):
        ws.append(p["ema_len"] * 8 + 14 + 110 + p["lookback"] + 6 * p["smooth"])
    if p.get("use_sq"):
        ws.append(2 * p["sq_len"] + 13 + 110 + p["lookback"] + 6 * p["smooth"])
    return max(ws)


def _ema_angle(bg, p, cache):
    """Pine: f_winkel(ta.ema(close, 9)) - Winkel der EMA auf dem Schlusskurs."""
    n_, lb, fa, sm = p["ema_len"], p["lookback"], p["factor"], p["smooth"]
    k2 = ("e", "g", n_, lb, fa, sm)
    if cache is not None and k2 in cache:
        return cache[k2]
    a = 2.0 / (n_ + 1)
    m, prev = [], None
    for v in bg[4]:
        prev = v if prev is None else a * v + (1 - a) * prev
        m.append(prev)
    atr, first = M._atr_series(m, 1)
    w = M._w_series(m, atr, first, 1, lb, fa)
    al = 2.0 / (sm + 1.0)
    wg, prev = [0.0] * len(w), None
    for i, x in enumerate(w):
        prev = x if prev is None else al * x + (1 - al) * prev
        wg[i] = prev
    if cache is not None:
        cache[k2] = wg
    return wg


def _counts(p, n1):
    return _warm(p) + n1 + 5


def _atxt(sg, p, i):
    nm = dict(W._NAMES, ema="EMA", sq="Squeeze")
    return ", ".join(f"{nm[k]} {a_[i]:.0f}°" for k, a_ in zip(_keys(p), sg["act"]))


def _sq_angle(bg, p, cache):
    """LazyBear Squeeze Momentum: val = linreg(close - avg(avg(highest(high,L), lowest(low,L)), sma(close,L)), L, 0); Winkel wie Pine f_winkel."""
    L, lb, fa, sm = p["sq_len"], p["lookback"], p["factor"], p["smooth"]
    k1 = ("q", "m", L)
    if cache is not None and k1 in cache:
        m = cache[k1]
    else:
        h, l, c = bg[2], bg[3], bg[4]
        n = len(c)
        x = [0.0] * n
        for i in range(L - 1, n):
            hh = max(h[i - L + 1:i + 1])
            ll = min(l[i - L + 1:i + 1])
            sc = sum(c[i - L + 1:i + 1]) / L
            x[i] = c[i] - ((hh + ll) / 2.0 + sc) / 2.0
        sj = L * (L - 1) / 2.0
        sjj = (L - 1) * L * (2 * L - 1) / 6.0
        den = L * sjj - sj * sj
        m = [0.0] * n
        for i in range(2 * L - 2, n):
            w_ = x[i - L + 1:i + 1]
            sy = sum(w_)
            sjy = sum(j * y for j, y in enumerate(w_))
            sl = (L * sjy - sj * sy) / den
            m[i] = (sy - sl * sj) / L + sl * (L - 1)
        if cache is not None:
            cache[k1] = m
    Lv = 2 * L - 1
    k2 = ("q", "g", L, lb, fa, sm)
    if cache is not None and k2 in cache:
        return cache[k2]
    atr, first = M._atr_series(m, Lv)
    w = M._w_series(m, atr, first, Lv, lb, fa)
    al = 2.0 / (sm + 1.0)
    wg, prev = [0.0] * len(w), None
    for i, x_ in enumerate(w):
        prev = x_ if prev is None else al * x_ + (1 - al) * prev
        wg[i] = prev
    if cache is not None:
        cache[k2] = wg
    return wg


def _w3c(cfg):
    """wk_*-Einstellungen als w3_*-Einstellungen (die Winkel-Berechnung aus winkel3.py wird wiederverwendet; alles andere = Pine-Standard)."""
    return {
        "w3_resolution": cfg.get("wk_resolution", "5m"), "w3_lookback": cfg.get("wk_lookback", 3), "w3_factor": cfg.get("wk_factor", 2.0),
        "w3_smooth": cfg.get("wk_smooth", 5), "w3_deg": cfg.get("wk_deg", 0), "w3_mode": "flip", "w3_direction": "both",
        "w3_use_mf": cfg.get("wk_use_mf", "true"), "w3_use_wa": cfg.get("wk_use_wa", "true"), "w3_use_st": cfg.get("wk_use_st", "true"), "w3_use_ema": cfg.get("wk_use_ema", "true"),
        "w3_sl_usd": cfg.get("wk_sl_usd", 0), "binance_market_type": cfg.get("binance_market_type", "spot"),
    }


def wk_params(cfg):
    p = W.w3_params(_w3c(cfg))
    p["tp1_usd"] = max(0.0, M._f(cfg, "wk_tp1_usd", 0.0))
    p["tp1_pct"] = max(1.0, min(100.0, M._f(cfg, "wk_tp1_pct", 50.0)))
    p["trail_usd"] = max(0.0, M._f(cfg, "wk_trail_usd", 0.0))
    p["use_sq"] = M._on(cfg, "wk_use_sq", "false")
    p["sq_len"] = max(2, min(200, int(M._f(cfg, "wk_sq_len", 20))))
    for k_ in _BASE:        # alle Winkel-Schalter selbst setzen (unabhaengig davon, wie alt/neu winkel3.py ist)
        p["use_" + k_] = M._on(cfg, "wk_use_" + k_, "true")
    p["ema_len"] = 9
    if not any(p["use_" + k_] for k_ in _ANG[:4]) and not p["use_sq"]:      # mindestens ein Winkel: sonst die drei Pine-Standard-Winkel
        p["use_mf"] = p["use_wa"] = p["use_st"] = True
    p["stall"] = max(0, int(M._f(cfg, "wk_stall_bars", 0)))
    p["ema_exit"] = M._on(cfg, "wk_ema_exit", "false")
    p["xema_len"] = max(1, min(500, int(M._f(cfg, "wk_xema_len", 9))))
    p["heikin"] = M._on(cfg, "wk_heikin", "false")
    p["fast"] = M._on(cfg, "wk_fast", "false")
    p["instant"] = M._on(cfg, "wk_instant", "false")
    p["direction"] = "both"
    return p


def wk_ladder(direction, entry, size, cfg):
    """TP1 als Teilverkauf: Preis, bei dem die Position wk_tp1_usd $ im Gewinn ist -> [(Preis, Prozent)] oder []."""
    p = wk_params(cfg)
    if p["tp1_usd"] <= 0 or not size or size <= 0 or not entry:
        return []
    sgn = 1 if direction == "long" else -1
    return [(entry + sgn * p["tp1_usd"] / size, p["tp1_pct"])]


def heikin_ashi(bg):
    """Heikin-Ashi-Kerzen (ts, o, h, l, c, v): c = (o+h+l+c)/4, o = Mittel aus Open und Close der Vor-Kerze (erste: (o+c)/2), h/l = Extrem aus h/l, o, c. Volumen bleibt."""
    ts, o, h, l, c = bg[0], bg[1], bg[2], bg[3], bg[4]
    n = len(c)
    ho, hh, hl, hc = [0.0] * n, [0.0] * n, [0.0] * n, [0.0] * n
    for i in range(n):
        hc[i] = (o[i] + h[i] + l[i] + c[i]) / 4.0
        ho[i] = (o[i] + c[i]) / 2.0 if i == 0 else (ho[i - 1] + hc[i - 1]) / 2.0
        hh[i] = max(h[i], ho[i], hc[i])
        hl[i] = min(l[i], ho[i], hc[i])
    return (ts, ho, hh, hl, hc) + tuple(bg[5:])


def _wk_core(bg, p, cache=None):
    """Pine-Hintergrund-Signal; mit 'Schneller Wechsel' dreht die Position schon, wenn der erste Winkel die Nulllinie (Farbe) wechselt.
    Mit Heikin Ashi werden alle Winkel auf Heikin-Ashi-Kerzen gerechnet (wie ein Heikin-Ashi-Chart in TradingView), gehandelt wird zu den echten Preisen."""
    src = heikin_ashi(bg) if p.get("heikin") else bg
    q, real = _wbase(p)
    sg = W.w3_signals(src, q, cache)
    if p.get("use_ema") or p.get("use_sq"):          # EMA- und/oder Squeeze-Winkel kommen dazu: Signal-Logik wie in w3_signals (flip), nur mit allen aktiven Winkeln
        act = list(sg["act"]) if real else []         # sg["act"] = aktive Basis-Winkel in der Reihenfolge Moneyflow, Wellenanker, Stochastic
        if p.get("use_ema"):
            act.append(_ema_angle(src, p, cache))
        if p.get("use_sq"):
            act.append(_sq_angle(src, p, cache))
        n = len(bg[0])
        w, d = _warm(p), p["deg"]
        buy, sell, last = [False] * n, [False] * n, 0
        for i in range(w + 1, n):
            v = [a_[i] for a_ in act]
            if all(y > d for y in v) and last != 1:
                buy[i], last = True, 1
            elif all(y < -d for y in v) and last != -1:
                sell[i], last = True, -1
        sg = dict(sg, act=act, buy=buy, sell=sell, start=min(w + 1, n))
    if not p["fast"]:
        return sg
    act = sg["act"]
    n = len(bg[0])
    w = _warm(p)
    d = p["deg"]
    buy, sell, last = [False] * n, [False] * n, 0
    for i in range(w + 1, n):
        v = [a_[i] for a_ in act]
        pv = [a_[i - 1] for a_ in act]
        up = any(x <= 0 < y for x, y in zip(pv, v))          # ein Winkel wird gruen
        dn = any(x >= 0 > y for x, y in zip(pv, v))          # ein Winkel wird rot
        go_b = all(y > d for y in v) or (up and not dn)
        go_s = all(y < -d for y in v) or (dn and not up)
        if go_b and go_s:
            continue
        if go_b and last != 1:
            buy[i], last = True, 1
        elif go_s and last != -1:
            sell[i], last = True, -1
    out = dict(sg)
    out["buy"], out["sell"] = buy, sell
    return out


def _ema(vals, n):
    k = 2.0 / (n + 1)
    out, e = [], None
    for v in vals:
        e = v if e is None else e + k * (v - e)
        out.append(e)
    return out


def wk_signals(bg, p, cache=None):
    """Signale + optional EMA-Ausstieg: Long raus, wenn eine Kerze UNTER der EMA schliesst, Short raus, wenn sie DARUEBER schliesst
    (gleiche Kerzen wie die Winkel, bei Heikin Ashi also Heikin-Ashi-Kerzen)."""
    sg = _wk_core(bg, p, cache)
    n = len(bg[0])
    if p.get("ema_exit"):
        cl = (heikin_ashi(bg) if p.get("heikin") else bg)[4]
        e = _ema(cl, p["xema_len"])
        w = _warm(p)
        sg = dict(sg)
        sg["xl"] = [i >= w and cl[i] < e[i] for i in range(n)]
        sg["xs"] = [i >= w and cl[i] > e[i] for i in range(n)]
    return sg


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("wk_")))


def _utc(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%d.%m. %H:%M:%S")


def _txt(p):
    return " + ".join((f"Squeeze Momentum (LazyBear, Länge {p['sq_len']}; Winkel des Momentum-Histogramms)" if k == "sq" else f"EMA {p['ema_len']} (Winkel der EMA auf dem Schlusskurs)" if k == "ema" else W._note_one(k, p)) for k in _keys(p))


async def wk_step(symbol):
    """Live (ca. jede Sekunde): SL/TP1 gegen den Live-Preis, bei jeder neuen geschlossenen Kerze das Signal auswerten."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and M._on(cfg, "wk_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] Winkel Kombi startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] Winkel Kombi nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("wk_hb", 0.0) > 300:
            st["wk_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] Winkel Kombi pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["wk_last_ts"] = None
        st["wk_dir"] = None
        st["wk_last_sig"] = None
        st["wk_inst_init"] = False
        _CACHE.pop(symbol, None)
        return
    p = wk_params(cfg)
    rs = M._tfs(p["tf"])
    price = st.get("last_price")
    if st["position"] is not None:
        await _stall_check(symbol, st, price, now)
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    if p["instant"]:
        await _instant_step(symbol, st, cfg, p, rs, price, now)
        return
    last = st.get("wk_last_ts")
    cache = _CACHE.get(symbol)
    ft = st.setdefault("wk_ft", 0.0)
    g = cache["g"] if cache else None
    due = int(now // rs) * rs * 1000
    stale = g is None or g[0][-1] + rs * 1000 < due
    if stale and (g is None or now - ft >= 4):
        st["wk_ft"] = now
        gx = await M._fetch(symbol, cfg, p["tf"], _counts(p, 300))
        if gx and len(gx[4]) > _warm(p) + 3:
            g = gx
    if g is None:
        return
    ts, c = g[0], g[4]
    age = (now * 1000 - ts[-1]) / 1000 - rs
    plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
    if age > 300 + rs or not plausible:
        return
    key = (ts[-1], _key(cfg))
    if cache is None or cache.get("key") != key:
        sg = await asyncio.to_thread(wk_signals, g, p, None)
        cache = {"key": key, "g": g, "sg": sg}
        _CACHE[symbol] = cache
    sg = cache["sg"]
    if last is not None and ts[-1] <= last:
        if now - st.get("wk_hb", 0.0) > 300:
            st["wk_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Winkel Kombi läuft ({p['tf']}): {_atxt(sg, p, -1)}, Position={st['position'] or 'flach'}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["wk_last_ts"] = ts[-1]
    if first:
        st["wk_hb"] = now
        lj = next((j for j in range(len(ts) - 1, -1, -1) if sg["buy"][j] or sg["sell"][j]), None)
        st["wk_last_sig"] = None if lj is None else ("long" if sg["buy"][lj] else "short")      # Richtung des zuletzt gelaufenen Signals: danach darf nur das GEGENsignal kommen
        G.debug_log(f"🟢 [{symbol}] Winkel Kombi gestartet ({p['tf']}, ab ±{p['deg']:g}°{', schneller Wechsel' if p['fast'] else ''}): wartet auf das nächste Signal (letztes Signal: {st['wk_last_sig'] or 'keins'})")
        return
    if rs >= 60 or now - st.get("wk_cl", 0.0) >= 60:         # Pruefzeile: die Winkel der gerade abgeschlossenen Kerze (zum Vergleich mit dem TradingView-Dashboard)
        st["wk_cl"] = now
        G.debug_log(f"📐 [{symbol}] Winkel Kombi {p['tf']}-Kerze {_utc(ts[-1])} UTC (Schlusskurs {c[-1]}): {_atxt(sg, p, -1)}")
    for i in new_idx:
        tri = "long" if sg["buy"][i] else "short" if sg["sell"][i] else None
        if tri is None:
            if p["ema_exit"] and st["position"] is not None and ts[i] + rs * 1000 > st.get("wk_entry_at", 0.0) * 1000:
                await G._ea_signal(symbol, None, sg["xl"][i], sg["xs"][i], price if (i == len(ts) - 1 and price is not None) else c[i], None, "Winkel Kombi")
            continue
        if tri == st.get("wk_last_sig"):                      # nach BUY nur SELL, nach SELL nur BUY - gleiche Richtung nie noch einmal
            G.debug_log(f"⛔ [{symbol}] Winkel Kombi: {tri.upper()}-Signal ignoriert (letztes Signal war schon {tri.upper()})")
            continue
        st["wk_last_sig"] = tri
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        pj = next((j for j in range(i - 1, -1, -1) if sg["buy"][j] or sg["sell"][j]), None)
        prev = f"davor letztes Signal: {'BUY' if sg['buy'][pj] else 'SELL'} {_utc(ts[pj])} UTC" if pj is not None else "davor kein Signal im Datenfenster"
        G.debug_log(f"🧩 [{symbol}] Winkel Kombi: {'alle aktiven Winkel grün' if tri == 'long' else 'alle aktiven Winkel rot'} -> {tri.upper()} @ {px} ({_atxt(sg, p, i)}) | ab ±{p['deg']:g}°, Heikin {'an' if p.get('heikin') else 'aus'}, {len(ts)} Kerzen, {prev}")
        await G._ea_signal(symbol, tri, False, False, px, min(a_[i] for a_ in sg["act"]) if tri == "long" else max(a_[i] for a_ in sg["act"]), "Winkel Kombi")


def wk_stall_arm(st, cfg):
    """Zeit-Stopp live: nach N Kerzen (ab der Kerzengrenze des Einstiegs) wird geprueft, ob der Kurs in Richtung der Position ueber dem Einstieg liegt."""
    st["wk_entry_at"] = time.time()
    n = max(0, int(M._f(cfg, "wk_stall_bars", 0)))
    if n <= 0:
        st["wk_stall_at"] = None
        return
    rs = M._tfs(W.w3_params(_w3c(cfg))["tf"])
    st["wk_stall_at"] = (int(time.time() // rs) + n) * rs
    _g().debug_log(f"⏱️ Winkel Kombi: Zeit-Stopp - nach {n} Kerzen wird geprüft, ob der Kurs über dem Einstieg liegt, sonst raus")


async def _stall_check(symbol, st, price, now):
    at = st.get("wk_stall_at")
    if at is None:
        return
    G = _g()
    pos = st["position"]
    if pos is None:
        st["wk_stall_at"] = None
        return
    if now < at or price is None:
        return
    st["wk_stall_at"] = None
    e = st.get("avg_entry_price")
    if e and not int(st.get("ea_tp_done") or 0) and not st.get("ea_be") and ((price <= e) if pos == "long" else (price >= e)):
        G.debug_log(f"⏱️ [{symbol}] Winkel Kombi Zeit-Stopp: {pos.upper()} @ {price} liegt nach der eingestellten Kerzenzahl nicht über dem Einstieg {round(e, 6)} - Ausstieg")
        await G.execute_exit(symbol, price, "EA-ZEIT")
        if st["position"] is None:
            G._ea_clear_levels(st)


def _inst_eval(act, p, i, wk_dir):
    """Signal auf der LAUFENDEN Kerze i (aktuelle Winkelwerte): 'long' / 'short' / None. wk_dir = Richtung des letzten Signals (1 / -1 / None)."""
    d = p["deg"]
    v = [a_[i] for a_ in act]
    go_b = all(y > d for y in v)
    go_s = all(y < -d for y in v)
    if p["fast"]:
        pv = [a_[i - 1] for a_ in act]
        up = any(x <= 0 < y for x, y in zip(pv, v))
        dn = any(x >= 0 > y for x, y in zip(pv, v))
        go_b = go_b or (up and not dn)
        go_s = go_s or (dn and not up)
    if go_b and go_s:
        return None
    if go_b and wk_dir != 1:
        return "long"
    if go_s and wk_dir != -1:
        return "short"
    return None


async def _instant_step(symbol, st, cfg, p, rs, price, now):
    """'Signal schon in der Kerze': alle ~2 s werden die Winkel der LAUFENDEN Kerze berechnet; sobald die Bedingung erfuellt ist, wird sofort gehandelt
    (nicht erst bei Kerzenschluss). Pro Richtung nur einmal (wk_dir), das Gegensignal dreht die Position."""
    G = _g()
    if now - st.get("wk_it", 0.0) < 2.0:
        return
    st["wk_it"] = now
    from hosskombi import hk_fetch_vol
    lv = await hk_fetch_vol(symbol, p["tf"], _counts(p, 300), rs, cfg.get("binance_market_type", "spot"))
    if not lv or len(lv) < 6:
        return
    g = tuple(list(x) for x in lv[:6])
    n = len(g[4])
    if n < _warm(p) + 3:
        return
    c = g[4]
    age = (now * 1000 - g[0][-1]) / 1000
    plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
    if age > rs + 300 or not plausible:
        return
    sg = await asyncio.to_thread(wk_signals, g, p, None)
    act = sg["act"]
    i = n - 1
    if not st.get("wk_inst_init"):
        v = [a_[i] for a_ in act]
        lj = next((j for j in range(n - 1, -1, -1) if sg["buy"][j] or sg["sell"][j]), None)
        st["wk_dir"] = (1 if sg["buy"][lj] else -1) if lj is not None else (1 if all(y > p["deg"] for y in v) else -1 if all(y < -p["deg"] for y in v) else None)
        st["wk_inst_init"] = True
        st["wk_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Winkel Kombi gestartet ({p['tf']}, ab ±{p['deg']:g}°{', schneller Wechsel' if p['fast'] else ''}, Signal schon in der Kerze): wartet auf das nächste Signal")
        return
    if p["ema_exit"] and st["position"] is not None and n >= 2:        # EMA-Ausstieg: die zuletzt ABGESCHLOSSENE Kerze (n-2) einmal pruefen, wenn sie nach dem Einstieg geschlossen hat
        k = n - 2
        if g[0][k] > st.get("wk_xema_ts", 0) and g[0][k] + rs * 1000 > st.get("wk_entry_at", 0.0) * 1000:
            st["wk_xema_ts"] = g[0][k]
            await G._ea_signal(symbol, None, sg["xl"][k], sg["xs"][k], price if price is not None else c[k], None, "Winkel Kombi")
            if st["position"] is None:
                return
    tri = _inst_eval(act, p, i, st.get("wk_dir"))
    if tri is None:
        if now - st.get("wk_hb", 0.0) > 300:
            st["wk_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Winkel Kombi läuft ({p['tf']}, in der Kerze): {_atxt(sg, p, i)}, Position={st['position'] or 'flach'}")
        return
    st["wk_dir"] = 1 if tri == "long" else -1
    px = price if price is not None else c[i]
    G.debug_log(f"🧩 [{symbol}] Winkel Kombi (in der Kerze): {'alle aktiven Winkel grün' if tri == 'long' else 'alle aktiven Winkel rot'} -> {tri.upper()} @ {px} ({_atxt(sg, p, i)})")
    await G._ea_signal(symbol, tri, False, False, px, min(a_[i] for a_ in act) if tri == "long" else max(a_[i] for a_ in act), "Winkel Kombi")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
def _sim(bg, cfg, sg, start_i):
    G = _g()
    n = len(bg[4])
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    return G._ea_simulate(tuple(bg[:5]), cfg, G._ea_params(cfg), (sg["buy"], sg["sell"], None, sg["xl"], sg["xs"], None, None), start_i,
                          lambda d, px, i: wk_ladder(d, px, (margin * lev) / px, cfg))


def _rules(p):
    return (f"Winkel Kombi (wie das Hintergrund-Signal im Pine-Skript): BUY, sobald alle aktiven Winkel über +{p['deg']:g}° liegen, SELL, sobald alle unter -{p['deg']:g}° liegen; "
            f"das nächste Signal kommt erst beim Wechsel zur anderen Farbe, die Position dreht dann direkt. "
            + ("Signal schon in der Kerze (live): der Backtest rechnet mit abgeschlossenen Kerzen, live wird sofort in der laufenden Kerze gehandelt, daher kann live häufiger und früher gehandelt werden. " if p["instant"] else "")
            + ("Heikin-Ashi-Kerzen: Die Winkel werden auf Heikin-Ashi-Kerzen gerechnet, Ein- und Ausstiege laufen zu den echten Kursen. " if p["heikin"] else "")
            + ("Schneller Wechsel an: die Position dreht schon, wenn der erste aktive Winkel die Farbe (Nulllinie) wechselt. " if p["fast"] else "")
            + (f"TP1 bei {p['tp1_usd']:g} $ Gewinn ({p['tp1_pct']:g} % Teilverkauf), danach SL des Rests auf den Einstieg. " if p["tp1_usd"] > 0 else "Kein TP1. ")
            + (f"Fester SL bei {p['sl_usd']:g} $ Verlust (gilt bis TP1). " if p["sl_usd"] > 0 else "Kein fester SL. ")
            + (f"Zeit-Stopp: Liegt der Kurs {p['stall']} Kerzen nach dem Einstieg nicht über dem Einstieg (Long) bzw. nicht darunter (Short), wird zum Schlusskurs ausgestiegen; danach wartet der Bot auf das Gegensignal. " if p["stall"] > 0 else "")
            + (f"EMA-Ausstieg: Schließt eine Kerze nach dem Einstieg unter der EMA {p['xema_len']} (Long) bzw. darüber (Short), wird zum Schlusskurs ausgestiegen; danach wartet der Bot auf das Gegensignal. " if p["ema_exit"] else "")
            + (f"Trailing-SL: folgt dem besten Kurs im Abstand von {p['trail_usd']:g} $ (auf die ganze Position), wird nie zurückgenommen. " if p["trail_usd"] > 0 else ""))


async def run_wk_backtest(symbol, cfg, days, exclude_top_n=1):
    G = _g()
    p = wk_params(cfg)
    bg, _b4, err, note0 = await M._load(symbol, W._mwc(_w3c(cfg)), p, days)
    if err:
        return {"error": err}
    sg = await asyncio.to_thread(wk_signals, bg, p, None)
    if sg["start"] >= len(bg[4]) - 60:
        return {"error": "Zu wenig Kerzen: die Indikatoren sind im Zeitraum nicht eingelaufen. Mehr Tage wählen."}
    start_i = sg["start"]
    trades, counts = await asyncio.to_thread(_sim, bg, cfg, sg, start_i)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    ts = bg[0]
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": p["tf"], "requested_days": days, "actual_days_covered": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": len(bg[4]), "candle_cap": G.BACKTEST_MAX_CANDLES.get("green_block", 100_000), "cache_used": False,
        "note": f"{note0}WINKEL KOMBI: Zeitrahmen {p['tf']}. Aktive Winkel: {_txt(p)}; Winkel über {p['lookback']} Kerzen, Skalierung {p['factor']:g}, Glättung {p['smooth']}. "
                + _rules(p) + f"{counts['long']} Long-/{counts['short']} Short-Einstiege. Die ersten {start_i} Kerzen sind Einlaufzeit und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"], "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard)
# ----------------------------------------------------------------------------
def _visual(ts, h, l, c, sg, start_i, cfg, p):
    """Positionen nachzeichnen. Nur: BUY, SELL, SL (fester oder Trailing-SL, auch SL auf Einstieg nach TP1) und TP1. -> ([], Marker)"""
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    marks = []
    pos = None
    m = len(c)
    for i in range(max(start_i, 1), m):
        if pos is not None and i > pos["i"]:
            d1 = pos["d"]
            if pos["sl"] is not None and ((l[i] <= pos["sl"]) if d1 == 1 else (h[i] >= pos["sl"])):
                marks.append({"time": ts[i] // 1000, "kind": "bk_sl", "dir": pos["name"], "price": pos["sl"], "text": "SL"})
                pos = None
            else:
                if not pos["hit"] and pos["tp1"] is not None and ((h[i] >= pos["tp1"]) if d1 == 1 else (l[i] <= pos["tp1"])):
                    marks.append({"time": ts[i] // 1000, "kind": "bk_tp", "dir": pos["name"], "price": pos["tp1"], "text": f"TP1 {p['tp1_pct']:g}%"})
                    if p["tp1_pct"] >= 99.5:
                        pos = None
                    else:
                        pos["hit"] = True
                        if pos["sl"] is None or (pos["e"] > pos["sl"] if d1 == 1 else pos["e"] < pos["sl"]):
                            pos["sl"] = pos["e"]
                if pos is not None and pos["td"]:
                    pos["best"] = max(pos["best"], h[i]) if d1 == 1 else min(pos["best"], l[i])
                    cand = pos["best"] - d1 * pos["td"]
                    if pos["sl"] is None or (cand > pos["sl"] if d1 == 1 else cand < pos["sl"]):
                        pos["sl"] = cand
        if pos is not None and p["ema_exit"] and i > pos["i"] and (sg["xl"][i] if pos["d"] == 1 else sg["xs"][i]):
            marks.append({"time": ts[i] // 1000, "kind": "bk_sl", "dir": pos["name"], "price": c[i], "text": "EMA"})
            pos = None
        if pos is not None and p["stall"] > 0 and i - pos["i"] == p["stall"] and not pos["hit"] and ((c[i] <= pos["e"]) if pos["d"] == 1 else (c[i] >= pos["e"])):
            marks.append({"time": ts[i] // 1000, "kind": "bk_sl", "dir": pos["name"], "price": c[i], "text": "ZEIT"})
            pos = None
        if sg["buy"][i] or sg["sell"][i]:
            name = "long" if sg["buy"][i] else "short"
            if pos is not None and pos["name"] == name:
                continue
            pos = None
            size = (margin * lev) / c[i]
            d1 = 1 if name == "long" else -1
            sl = (c[i] - d1 * p["sl_usd"] / size) if p["sl_usd"] > 0 else None
            td = (p["trail_usd"] / size) if p["trail_usd"] > 0 else None
            if td and (sl is None or (c[i] - d1 * td > sl if d1 == 1 else c[i] - d1 * td < sl)):
                sl = c[i] - d1 * td
            pos = {"name": name, "d": d1, "e": c[i], "i": i, "hit": False, "sl": sl, "td": td, "best": c[i],
                   "tp1": (c[i] + d1 * p["tp1_usd"] / size) if p["tp1_usd"] > 0 else None}
            marks.append({"time": ts[i] // 1000, "kind": name, "price": c[i], "text": "BUY" if name == "long" else "SELL"})
    return [], marks


async def wk_chart_payload(symbol, cfg, tf):
    if tf in M.TF_OPTS:
        cfg = dict(cfg, wk_resolution=tf)
    p = wk_params(cfg)
    bg = await M._fetch(symbol, cfg, p["tf"], _counts(p, 500 if p["tf"] in M.SEC_TF else 1000))
    if not bg or len(bg[4]) < _warm(p) + 5:
        return None
    sg = await asyncio.to_thread(wk_signals, bg, p, None)
    ts, o, h, l, c = bg[:5]
    m = len(c)
    boxes, marks = _visual(ts, h, l, c, sg, sg["start"], cfg, p)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    s0 = sg["start"]
    mn = [min(a_[i] for a_ in sg["act"]) for i in range(m)]
    mx = [max(a_[i] for a_ in sg["act"]) for i in range(m)]
    return {"lb_trades": [t_ for t_ in boxes if t_["t1"] >= t_first][-40:], "candles": candles,
            "wt1": [{"time": ts[i] // 1000, "value": round(mn[i], 3)} for i in range(s0, m)],      # kleinster der aktiven Winkel (BUY: alle > Schwelle)
            "wt2": [{"time": ts[i] // 1000, "value": round(mx[i], 3)} for i in range(s0, m)],      # groesster der aktiven Winkel (SELL: alle < -Schwelle)
            "markers": sorted(marks, key=lambda x_: x_["time"])[-300:], "levels": [], "boxes": [], "gb_lines": [],
            "entry_mode": "gb", "wt1v": round(mn[-1], 1), "wt2v": round(mx[-1], 1), "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo
# ----------------------------------------------------------------------------
def _apply(cfg, over):
    c2 = dict(cfg)
    for k, v in over.items():
        if k == "combo":
            for a_ in _ANG:
                c2["wk_use_" + a_] = "true" if a_ in str(v).split("+") else "false"
        else:
            c2[WK_MC_PARAMS[k][0]] = v
    return c2


def _row(over, stt, tr, te):
    out = {WK_MC_PARAMS[k][0]: over.get(k) for k in WK_MC_PARAMS}
    if "combo" in over:
        out["wk_combo"] = over["combo"]
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _mc_compute(bg, cfg, combos, start_i, top_n, deadline):
    G = _g()
    ts = bg[0]
    n = len(ts)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    calc_cache = {}

    def run_one(over):
        c2 = _apply(cfg, over)
        p = wk_params(c2)
        sg = wk_signals(bg, p, calc_cache)
        if len(calc_cache) > 60:
            calc_cache.clear()
        trades, _cnt = _sim(bg, c2, sg, start_i)
        stt, tr, te = M._split(trades, split_ts, top_n)
        return _row(over, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
    return out, run_one({})


async def run_wk_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in WK_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            if k == "combo":
                ranges[k] = (0, 0)
                continue
            typ = WK_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (Grad, TP1 $ und SL $ dürfen 0 sein)."}
            if k in ("lookback", "smooth") and hi > 100:
                return {"error": "Winkel über X Kerzen / Glättung dürfen höchstens 100 sein."}
            if k == "deg" and hi > 89:
                return {"error": "Winkel dürfen höchstens 89° sein."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = wk_params(cfg)
    wcfg = dict(cfg, **({"wk_use_mf": "true", "wk_use_wa": "true", "wk_use_st": "true", "wk_use_ema": "true", "wk_use_sq": "true" if bp["use_sq"] else "false"} if "combo" in ranges else {}), wk_lookback=int(ranges["lookback"][1]) if "lookback" in ranges else bp["lookback"],
                wk_smooth=int(ranges["smooth"][1]) if "smooth" in ranges else bp["smooth"])
    wp = wk_params(wcfg)
    bg, _b4, err, note = await M._load(symbol, W._mwc(_w3c(wcfg)), wp, days)
    if err:
        return {"error": err}
    n = len(bg[4])
    if n > G.GB_MC_MAX_CANDLES:
        return {"error": f"Zu viele Kerzen ({n}) für den Test - kürzeren Zeitraum oder größeren Zeitrahmen wählen."}
    start_i = min(_warm(wp) + 1, n)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n}, nötig ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen oder kleineren Zeitrahmen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = WK_MC_PARAMS[k][1], WK_MC_PARAMS[k][2]
        if k == "combo":
            vals = _combos(bp["use_sq"])
        elif typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = WK_STEP.get(k, 10 ** -dec)
            vals = [round(lo + i * step, max(dec, 1)) for i in range(int(math.floor((hi - lo) / step + 1e-9)) + 1)]
        axes[k] = vals
        space *= len(vals)
    combos = []
    if space <= runs + 1:
        for tup in itertools.product(*(axes[k] for k in keys)):
            combos.append(dict(zip(keys, tup)))
        note = (f"Raster: alle {space} Kombinationen werden getestet. " + note).strip()
    else:
        rng = random.Random(seed)
        seen = set()
        for _ in range(runs * 30):
            if len(combos) >= runs:
                break
            o_ = {k: rng.choice(axes[k]) for k in keys}
            key = tuple(o_[k] for k in keys)
            if key not in seen:
                seen.add(key)
                combos.append(o_)
        note = (f"Zufall: {len(combos)} von {space} möglichen Kombinationen gezogen. " + note).strip()
    deadline = time.time() + G.GB_MC_TIME_BUDGET
    results, baseline = await asyncio.to_thread(_mc_compute, bg, cfg, combos, start_i, exclude_top_n, deadline)
    reliable = [r for r in results if r["trades"] >= G.GB_MC_MIN_RELIABLE_TRADES]
    robust = [r for r in reliable if r["pnl_train"] > 0 and r["pnl_test"] > 0 and r["trades_test"] >= 3]
    best = sorted(results, key=lambda r: (r["trades"] >= G.GB_MC_MIN_RELIABLE_TRADES, r["total_pnl_usd"]), reverse=True)
    worst = sorted(results, key=lambda r: r["total_pnl_usd"])
    lowdd = []
    for r in reliable:
        dd = abs(r["max_drawdown_usd"] or 0)
        if r["total_pnl_usd"] <= 0 or (max_dd_usd > 0 and dd > max_dd_usd):
            continue
        lowdd.append(dict(r, pnl_dd_ratio=round(r["total_pnl_usd"] / dd, 2) if dd > 0 else 999.0))
    lowdd.sort(key=lambda r: (r["pnl_dd_ratio"], r["pnl_test"]), reverse=True)
    pnls = sorted(r["total_pnl_usd"] for r in reliable)
    ts = bg[0]
    if len(results) < len(combos):
        note += f" Zeitlimit erreicht: nur {len(results)} von {len(combos)} Kombinationen geschafft - Zeitraum verkürzen."
    return {
        "symbol": symbol, "resolution": bp["tf"], "exit_mode": "flip",
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [WK_MC_PARAMS[k][0] for k in WK_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }
