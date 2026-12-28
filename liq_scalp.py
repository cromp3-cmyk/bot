"""
Liquidity Scalping - eigene Strategie nach dem Pine-Skript "Liquidity Scalping Indikator".

Pine (nur bestaetigte Kerzen, nur wenn keine Position laeuft):
  blau  = EMA(hoechstes Hoch der letzten N Kerzen [1 Kerze zurueck], Glaettung)      rot = EMA(tiefstes Tief ..., Glaettung)
  Major = dasselbe mit der langen Kerzenzahl (lila "VOLL"-Markierung)                eq = Mitte der Range (hoechstes Hoch + tiefstes Tief) / 2
  Histogramm 0-100 (Volumen-Delta gegen die Kursbewegung, Z-Wert -> 50 + 15 z), gruen ueber 65, rot unter 35
  BUY  = Schluss UNTER der roten Linie  + Histogramm gruen + (Discount: Schluss unter eq)
  SELL = Schluss UEBER der blauen Linie + Histogramm rot   + (Premium: Schluss ueber eq)
  SL   = tiefstes Tief der letzten 3 Kerzen - ATR(14) x Puffer (Short: hoechstes Hoch + ATR x Puffer)
Abweichungen / Ergaenzungen (laut Wunsch des Nutzers):
  * TP auf der GEGENUEBERLIEGENDEN Seite: Long -> blaue Linie, Short -> rote Linie (Standard). Optional wie im Pine: weiter entfernt von Linie und CRV.
  * TP1 (Teilverkauf) in der Mitte zwischen Einstieg und TP, danach SL auf den Einstieg.
  * Mehrere Einstiege in dieselbe Richtung (Standard max. 3): SL/TP/TP1 bleiben die des ERSTEN Einstiegs, nur der Durchschnittseinstieg wandert.
  * Alle Zeitrahmen (5 Sek ... 4 Std).
Histogramm-Quelle wie im Pine: Auto (Coinbase-Premium, wenn der Coin auf Coinbase gehandelt wird, sonst Volumen-Delta) / Coinbase-Premium / Volumen-Delta.
Die Positionsverwaltung laeuft ueber die gemeinsame EMA-Winkel-Engine aus greenblock.py (exit_mode "sltp_only": kein Wechsel, Ausstieg nur ueber SL/TP).
"""
import asyncio
import itertools
import math
import random
import time
from collections import deque

import mf_winkel as M

NAN = float("nan")
LS_MC_PARAMS = {
    "line_len": ("ls_line_len", int, 0), "smooth": ("ls_smooth", int, 0), "green": ("ls_green", float, 0), "red": ("ls_red", float, 0),
    "sl_buf": ("ls_sl_buf", float, 1), "sl_usd": ("ls_sl_usd", float, 2), "rr": ("ls_rr", float, 1), "tp1_pct": ("ls_tp1_pct", float, 0), "max_entries": ("ls_max_entries", int, 0),
}
LS_STEP = {"sl_usd": 0.5, "sl_buf": 0.1, "rr": 0.5, "green": 5.0, "red": 5.0, "tp1_pct": 10.0}
_ZERO_OK = ("sl_buf", "tp1_pct", "sl_usd")
_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _g():
    return M._g()


# ----------------------------------------------------------------------------
# Einstellungen
# ----------------------------------------------------------------------------
def ls_params(cfg):
    d = str(cfg.get("ls_direction", "both"))
    tm = str(cfg.get("ls_tp_mode", "line"))
    sm = str(cfg.get("ls_sl_mode", "swing"))
    op = str(cfg.get("ls_opp", "close"))
    return {
        "tf": M._tf(cfg, "ls_resolution", "5m"),
        "direction": d if d in ("both", "long", "short") else "both",
        "line_len": max(2, min(2000, int(M._f(cfg, "ls_line_len", 48)))),
        "major_len": max(10, min(5000, int(M._f(cfg, "ls_major_len", 288)))),
        "range_len": max(50, min(5000, int(M._f(cfg, "ls_range_len", 1000)))),
        "smooth": max(1, min(50, int(M._f(cfg, "ls_smooth", 8)))),
        "use_pd": M._on(cfg, "ls_use_pd", "true"),
        "norm_len": max(20, min(2000, int(M._f(cfg, "ls_norm_len", 288)))),
        "green": M._f(cfg, "ls_green", 65.0), "red": M._f(cfg, "ls_red", 35.0),
        "rr": max(0.5, M._f(cfg, "ls_rr", 3.0)), "sl_buf": max(0.0, M._f(cfg, "ls_sl_buf", 0.2)),
        "sl_mode": sm if sm in ("swing", "fixed", "off") else "swing", "sl_usd": max(0.0, M._f(cfg, "ls_sl_usd", 0.0)),
        "add_sl": "keep" if str(cfg.get("ls_add_sl", "new")) == "keep" else "new",
        "full_mode": str(cfg.get("ls_full_mode", "all")) if str(cfg.get("ls_full_mode", "all")) in ("all", "full", "normal") else "all",
        "stall": max(0, min(5000, int(M._f(cfg, "ls_stall_bars", 0)))),
        "hist_src": str(cfg.get("ls_hist_src", "auto")) if str(cfg.get("ls_hist_src", "auto")) in ("auto", "premium", "delta") else "auto",
        "opp": op if op in ("ignore", "close", "flip") else "close",
        "tp_mode": tm if tm in ("line", "pine", "off") else "line",
        "tp1_pct": max(0.0, min(99.0, M._f(cfg, "ls_tp1_pct", 50.0))),       # Teilverkauf in % (0 = kein TP1)
        "tp1_at": max(1.0, min(99.0, M._f(cfg, "ls_tp1_at", 50.0))),         # TP1 liegt bei X % des Weges Einstieg -> TP (50 = Mitte)
        "be": M._on(cfg, "ls_be", "true"),
        "max_entries": max(1, min(20, int(M._f(cfg, "ls_max_entries", 3)))), "min_gap": max(0, min(5000, int(M._f(cfg, "ls_min_gap", 10)))),
    }


def ls_warm(p):
    w = max(2 * p["norm_len"] + 55, p["major_len"] + 6 * p["smooth"] + 2, p["line_len"] + 6 * p["smooth"] + 2, 40)
    if p["use_pd"]:
        w = max(w, p["range_len"] + 2)
    return w


def _counts(p, n1):
    return ls_warm(p) + n1 + 5


# ----------------------------------------------------------------------------
# Coinbase-Premium (Pine: (Coinbase USD - Binance USDT) / Binance * 100, je Kerze der Schlusskurs)
# ----------------------------------------------------------------------------
_CB = {"prods": None, "t": 0.0, "rows": {}, "bad": {}}
_CB_URL = "https://api.exchange.coinbase.com"
_CB_GRAN = (60, 300, 900, 3600, 21600, 86400)


def _cb_base(symbol):
    """Binance-Symbol -> (Coinbase-Basiswaehrung, Faktor); 1000PEPE -> (PEPE, 1000)."""
    s = str(symbol).upper().replace(".P", "").replace("-", "").replace("_", "").replace("/", "")
    for q in ("USDT", "USDC", "BUSD", "USD", "PERP"):
        if s.endswith(q) and len(s) > len(q):
            s = s[:-len(q)]
            break
    mult = 1
    for pre, m in (("1000000", 1_000_000), ("1000", 1000)):
        if s.startswith(pre) and len(s) > len(pre):
            s, mult = s[len(pre):], m
            break
    return s, mult


def _cb_gran(rs):
    g = 60
    for x in _CB_GRAN:
        if x <= rs and rs % x == 0:
            g = x
    return g


async def _cb_products():
    """Alle online gehandelten USD-Maerkte bei Coinbase (6 h Zwischenspeicher) -> Menge der Basiswaehrungen oder None."""
    import aiohttp
    now = time.time()
    if _CB["prods"] is not None and now - _CB["t"] < 6 * 3600:
        return _CB["prods"]
    if _CB["prods"] is None and now - _CB.get("fail", 0.0) < 120:
        return None
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.get(_CB_URL + "/products", timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    raise RuntimeError(r.status)
                data = await r.json()
        _CB["prods"] = {d["base_currency"].upper() for d in data if str(d.get("quote_currency", "")).upper() == "USD" and str(d.get("status", "online")) == "online" and not d.get("trading_disabled")}
        _CB["t"] = now
    except Exception:
        _CB["fail"] = now
        return _CB["prods"]          # alte Liste weiter benutzen, falls vorhanden
    return _CB["prods"]


async def _cb_fetch(prod, g, start_ms, end_ms):
    """Coinbase-Kerzen (Schlusskurse) fuer start..end -> dict {Startzeit_ms: close}; None bei Fehler. Zwischenspeicher: danach nur neue Kerzen."""
    import aiohttp
    from datetime import datetime, timezone
    step = g * 1000
    key = (prod, g)
    c = _CB["rows"].get(key)
    req_lo = start_ms
    if c and min(c["lo"], c.get("rlo", c["lo"])) <= start_ms + step and c["hi"] >= end_ms - 6 * 3600_000:
        start_ms = max(start_ms, c["hi"] - 3 * step)
    starts = list(range(int(start_ms // step * step), int(end_ms), 300 * step))
    if len(starts) > 700:
        return None
    rows = {}
    iso = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    async def one(sess, s0):
        params = {"granularity": g, "start": iso(s0), "end": iso(min(s0 + 300 * step - 1000, int(end_ms)))}
        for attempt in range(4):
            try:
                async with sess.get(f"{_CB_URL}/products/{prod}/candles", params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                    if r.status == 429:
                        await asyncio.sleep(1.0 + attempt)
                        continue
                    if r.status != 200:
                        return None
                    return await r.json()
            except Exception:
                await asyncio.sleep(0.5)
        return None

    try:
        async with aiohttp.ClientSession(headers={"User-Agent": "lighter-bot"}) as sess:
            for b in range(0, len(starts), 4):
                res = await asyncio.gather(*[one(sess, s0) for s0 in starts[b:b + 4]])
                for data in res:
                    if data is None or not isinstance(data, list):
                        return None
                    for k in data:
                        rows[int(k[0]) * 1000] = float(k[4])
                if len(starts) > 8:
                    await asyncio.sleep(0.25)
    except Exception:
        return None
    if not rows:
        return c["d"] if c else None          # keine neuen Handelsminuten: Zwischenspeicher reicht
    if c is None:
        c = _CB["rows"][key] = {"d": {}, "lo": min(rows), "hi": max(rows)}
    c["d"].update(rows)
    c["rlo"] = min(c.get("rlo", req_lo), req_lo)
    c["lo"], c["hi"] = min(c["lo"], min(rows)), max(c["hi"], max(rows))
    if len(c["d"]) > 250_000:
        for t in sorted(c["d"])[:len(c["d"]) - 200_000]:
            del c["d"][t]
        c["lo"] = min(c["d"])
    return c["d"]


async def cb_premium(symbol, ts, closes, rs):
    """Coinbase-Premium in % je Kerze (Liste, NaN wo keine Daten) oder None, wenn der Coin dort nicht gehandelt wird bzw. die Daten fehlen."""
    import bisect
    base, mult = _cb_base(symbol)
    prods = await _cb_products()
    if not prods or base not in prods:
        return None
    if time.time() - _CB["bad"].get(base, 0.0) < 600:
        return None
    g = _cb_gran(rs)
    prod = base + "-USD"
    d = await _cb_fetch(prod, g, ts[0] + rs * 1000 - g * 1000 - 2 * g * 1000, ts[-1] + rs * 1000)
    if not d:
        _CB["bad"][base] = time.time()
        return None
    keys = sorted(d)
    out = [NAN] * len(ts)
    for i in range(len(ts)):
        j = bisect.bisect_right(keys, ts[i] + (rs - g) * 1000) - 1
        bn = closes[i]
        if j >= 0 and bn and bn > 0:
            out[i] = (d[keys[j]] * mult - bn) / bn * 100.0
    ok = sorted(x for x in out if x == x)
    if len(ok) < max(30, len(ts) * 0.5) or abs(ok[len(ok) // 2]) > 5.0:       # kaum Daten oder unplausibel (z.B. anderer Preismassstab)
        _CB["bad"][base] = time.time()
        return None
    return out


async def with_premium(symbol, cfg, p, bg):
    """bg um die Premium-Reihe erweitern (7. Element) -> (bg, Quelle 'Coinbase-Premium' | 'Volumen-Delta')."""
    bg = tuple(bg[:6])
    if p["hist_src"] == "delta":
        return bg + (None,), "Volumen-Delta"
    try:
        prem = await cb_premium(symbol, bg[0], bg[4], M._tfs(p["tf"]))
    except Exception:
        prem = None
    return bg + (prem,), ("Coinbase-Premium" if prem is not None else "Volumen-Delta")



# ----------------------------------------------------------------------------
# Indikator (Pine 1:1, mit Zwischenspeicher fuer den Monte Carlo)
# ----------------------------------------------------------------------------
def _rext(x, L, mx):
    """ta.highest / ta.lowest ueber L Kerzen (inkl. aktueller); davor NaN."""
    n = len(x)
    out = [NAN] * n
    dq = deque()
    for i in range(n):
        v = x[i]
        while dq and ((x[dq[-1]] <= v) if mx else (x[dq[-1]] >= v)):
            dq.pop()
        dq.append(i)
        if dq[0] <= i - L:
            dq.popleft()
        if i >= L - 1:
            out[i] = x[dq[0]]
    return out


def _sh1(a):
    return [NAN] + a[:-1]


def _ema_na(x, n):
    """ta.ema: der erste gueltige Wert startet die Reihe."""
    al = 2.0 / (n + 1)
    out = [NAN] * len(x)
    prev = None
    for i, v in enumerate(x):
        if v != v:
            continue
        prev = v if prev is None else al * v + (1 - al) * prev
        out[i] = prev
    return out


def _roll_ms(x, L):
    """ta.sma und ta.stdev (Population) ueber L Kerzen; NaN, solange ein NaN im Fenster liegt."""
    n = len(x)
    mean, std = [NAN] * n, [NAN] * n
    off = next((v for v in x if v == v), 0.0)
    s, q, k = [0.0] * (n + 1), [0.0] * (n + 1), [0] * (n + 1)
    for i, v in enumerate(x):
        ok = v == v
        y = (v - off) if ok else 0.0
        s[i + 1] = s[i] + y
        q[i + 1] = q[i] + y * y
        k[i + 1] = k[i] + (1 if ok else 0)
    for i in range(L - 1, n):
        if k[i + 1] - k[i + 1 - L] == L:
            m = (s[i + 1] - s[i + 1 - L]) / L
            var = (q[i + 1] - q[i + 1 - L]) / L - m * m
            mean[i] = m + off
            std[i] = math.sqrt(var) if var > 0 else 0.0
    return mean, std


def _hist(bg, norm, src="delta"):
    """Histogramm-Score 0-100 (Pine: Coinbase-Premium oder Volumen-Delta; Auto: Premium, sobald es Daten gibt)."""
    h, l, c, v = bg[2], bg[3], bg[4], bg[5]
    n = len(c)
    delta = [0.0] * n
    for i in range(n):
        rng = h[i] - l[i]
        delta[i] = v[i] * (2 * c[i] - h[i] - l[i]) / rng if rng > 0 else 0.0
    ps, pv = [0.0] * (n + 1), [0.0] * (n + 1)
    for i in range(n):
        ps[i + 1] = ps[i] + delta[i]
        pv[i + 1] = pv[i] + v[i]
    drat = [0.0] * n
    for i in range(19, n):
        sv = pv[i + 1] - pv[i - 19]
        drat[i] = (ps[i + 1] - ps[i - 19]) / sv if sv > 0 else 0.0
    chg = [NAN] * n
    for i in range(20, n):
        chg[i] = c[i] - c[i - 20]
    md, sd = _roll_ms(drat, norm)
    mc, sc = _roll_ms(chg, norm)
    raw = [NAN] * n
    for i in range(n):
        if sd[i] == sd[i] and sc[i] == sc[i] and sd[i] > 0 and sc[i] > 0:
            raw[i] = (drat[i] - md[i]) / sd[i] - (chg[i] - mc[i]) / sc[i]
    prem = bg[6] if len(bg) > 6 else None
    if prem is not None and src != "delta":
        has = False
        for i in range(n):
            if prem[i] == prem[i]:
                has = True
            if src == "premium" or has:         # Auto: ab der ersten Premium-Kerze (Pine: hasCb)
                raw[i] = prem[i]
    fast = _ema_na(raw, 5)
    avg, dev = _roll_ms(raw, norm)
    score = [NAN] * n
    for i in range(n):
        if fast[i] == fast[i] and avg[i] == avg[i] and dev[i] == dev[i] and dev[i] > 0:
            score[i] = max(0.0, min(100.0, 50.0 + (fast[i] - avg[i]) / dev[i] * 15.0))
    return score


def _atr14(bg):
    h, l, c = bg[2], bg[3], bg[4]
    n = len(c)
    tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, n)]
    out = [NAN] * n
    if n >= 14:
        out[13] = sum(tr[:14]) / 14.0
        for i in range(14, n):
            out[i] = (out[i - 1] * 13.0 + tr[i]) / 14.0
    return out


def _cached(cache, key, fn):
    if cache is not None and key in cache:
        return cache[key]
    val = fn()
    if cache is not None:
        cache[key] = val
    return val


def _fm_ok(mode, full):
    """Filter lila (VOLL) / rot-blau: all = jedes Signal, full = nur wenn die Kerze auch jenseits der lila Linie schliesst, normal = nur ohne lila."""
    return mode == "all" or (mode == "full" and full) or (mode == "normal" and not full)


def ls_signals(bg, p, cache=None):
    """BUY/SELL je Kerze + SL/TP-Stand der Signalkerze. Einstieg zum Schlusskurs der Signalkerze (die Engine handelt ab der naechsten Kerze SL/TP)."""
    h, l, c = bg[2], bg[3], bg[4]
    n = len(c)
    sm = p["smooth"]
    k_hi = _cached(cache, ("hi", p["line_len"]), lambda: _sh1(_rext(h, p["line_len"], True)))
    k_lo = _cached(cache, ("lo", p["line_len"]), lambda: _sh1(_rext(l, p["line_len"], False)))
    blue = _cached(cache, ("blue", p["line_len"], sm), lambda: _ema_na(k_hi, sm))
    red = _cached(cache, ("red", p["line_len"], sm), lambda: _ema_na(k_lo, sm))
    mh = _cached(cache, ("mh", p["major_len"], sm), lambda: _ema_na(_sh1(_rext(h, p["major_len"], True)), sm))
    ml = _cached(cache, ("ml", p["major_len"], sm), lambda: _ema_na(_sh1(_rext(l, p["major_len"], False)), sm))
    rh = _cached(cache, ("rh", p["range_len"]), lambda: _sh1(_rext(h, p["range_len"], True)))
    rl = _cached(cache, ("rl", p["range_len"]), lambda: _sh1(_rext(l, p["range_len"], False)))
    score = _cached(cache, ("score", p["norm_len"], p["hist_src"]), lambda: _hist(bg, p["norm_len"], p["hist_src"]))
    atr = _cached(cache, ("atr",), lambda: _atr14(bg))
    sw_lo = _cached(cache, ("swlo",), lambda: _rext(l, 3, False))
    sw_hi = _cached(cache, ("swhi",), lambda: _rext(h, 3, True))
    eq = [(rh[i] + rl[i]) / 2.0 for i in range(n)]
    start = ls_warm(p)
    buy, sell = [False] * n, [False] * n
    full = [False] * n
    lv = [None] * n
    gl, rd = p["green"], p["red"]
    allow_l, allow_s = p["direction"] != "short", p["direction"] != "long"
    for i in range(min(start, n), n):
        s_, a_ = score[i], atr[i]
        if s_ != s_ or a_ != a_:
            continue
        px = c[i]
        if allow_l and red[i] == red[i] and px < red[i] and s_ > gl and (not p["use_pd"] or (eq[i] == eq[i] and px < eq[i])):
            sl = sw_lo[i] - a_ * p["sl_buf"]
            line = blue[i]
            tp = line if p["tp_mode"] != "pine" else max(line, px + (px - sl) * p["rr"]) if line == line else px + (px - sl) * p["rr"]
            fl = ml[i] == ml[i] and px < ml[i]
            if (sl < px or (p["sl_mode"] != "swing" and p["tp_mode"] != "pine")) and tp == tp and tp > px and _fm_ok(p["full_mode"], fl):
                buy[i] = True
                lv[i] = (sl, tp)
                full[i] = fl
        elif allow_s and blue[i] == blue[i] and px > blue[i] and s_ < rd and (not p["use_pd"] or (eq[i] == eq[i] and px > eq[i])):
            sl = sw_hi[i] + a_ * p["sl_buf"]
            line = red[i]
            tp = line if p["tp_mode"] != "pine" else min(line, px - (sl - px) * p["rr"]) if line == line else px - (sl - px) * p["rr"]
            fl = mh[i] == mh[i] and px > mh[i]
            if (sl > px or (p["sl_mode"] != "swing" and p["tp_mode"] != "pine")) and tp == tp and tp < px and _fm_ok(p["full_mode"], fl):
                sell[i] = True
                lv[i] = (sl, tp)
                full[i] = fl
    return {"buy": buy, "sell": sell, "lv": lv, "full": full, "blue": blue, "red": red, "mh": mh, "ml": ml, "rh": rh, "rl": rl, "eq": eq,
            "score": score, "atr": atr, "start": start}


def ls_ladder(direction, entry, sl, tp, p):
    """[(Preis, Prozent)]: TP1 (Teilverkauf) in der Mitte zwischen Einstieg und TP, dann der Rest am TP."""
    if not entry or tp is None or p["tp_mode"] == "off":          # TP aus: weder TP noch TP1 (TP1 liegt auf dem Weg zum TP)
        return []
    lad = []
    if p["tp1_pct"] > 0:
        tp1 = entry + (tp - entry) * p["tp1_at"] / 100.0
        if (tp1 > entry and tp1 < tp) if direction == "long" else (tp1 < entry and tp1 > tp):
            lad.append((tp1, p["tp1_pct"]))
    lad.append((tp, 100.0))
    return lad


def ls_add_levels(st, cfg, target, p_ea):
    """Live, nach einem Nachkauf: SL neu setzen. Fest ($): gilt fuer die ganze aufgestockte Position (Durchschnittseinstieg x Gesamtgroesse).
    Swing: je nach Einstellung der SL des neuen Signals oder der alte SL. TP/TP1 bleiben die des ersten Einstiegs."""
    G = _g()
    p = ls_params(cfg)
    if p["sl_mode"] == "fixed" and p["sl_usd"] > 0 and st.get("avg_entry_price") and (st.get("total_coin_size") or 0) > 0:
        st["ea_sl_price"] = G._gb_levels(target, st["avg_entry_price"], st["total_coin_size"], p_ea)[0]
        G.debug_log(f"🛡️ Liquidity Scalping: SL nach Nachkauf auf die ganze Position neu gesetzt: {round(st['ea_sl_price'], 6)} ({p['sl_usd']:g} $ Verlust)")
    elif p["sl_mode"] == "swing" and p["add_sl"] == "new" and st.get("ls_add_sl") is not None:
        st["ea_sl_price"] = st["ls_add_sl"]
        G.debug_log(f"🛡️ Liquidity Scalping: SL nach Nachkauf vom neuen Signal übernommen: {round(st['ea_sl_price'], 6)}")
    elif p["sl_mode"] != "off":
        G.debug_log(f"🛡️ Liquidity Scalping: SL bleibt nach Nachkauf bei {round(st['ea_sl_price'], 6) if st.get('ea_sl_price') else '-'} (SL des ersten Einstiegs)")
    else:
        G.debug_log("🛡️ Liquidity Scalping: SL ist aus")


def ls_stall_arm(st, cfg, p):
    """Zeit-Stopp live: N Kerzen nach dem (ersten) Einstieg wird geprueft, ob der Kurs in Richtung der Position ueber dem Einstieg liegt."""
    if p["stall"] <= 0:
        st["ls_stall_at"] = None
        return
    rs = M._tfs(p["tf"])
    st["ls_stall_at"] = (int(time.time() // rs) + p["stall"]) * rs
    _g().debug_log(f"⏱️ Liquidity Scalping: Zeit-Stopp - nach {p['stall']} Kerzen wird geprüft, ob der Kurs in Richtung der Position über dem Einstieg liegt, sonst raus")


async def _stall_check(symbol, st, price, now):
    at = st.get("ls_stall_at")
    if at is None:
        return
    G = _g()
    pos = st["position"]
    if pos is None:
        st["ls_stall_at"] = None
        return
    if now < at or price is None:
        return
    st["ls_stall_at"] = None
    e = st.get("avg_entry_price")
    if e and not int(st.get("ea_tp_done") or 0) and not st.get("ea_be") and ((price <= e) if pos == "long" else (price >= e)):
        G.debug_log(f"⏱️ [{symbol}] Liquidity Scalping Zeit-Stopp: {pos.upper()} @ {price} liegt nach der eingestellten Kerzenzahl nicht in Richtung der Position über dem Einstieg {round(e, 6)} - Ausstieg")
        await G.execute_exit(symbol, price, "EA-ZEIT")
        if st["position"] is None:
            G._ea_clear_levels(st)


def ls_apply_levels(st, cfg, target, entry):
    """Live: SL und TP-Leiter des Signals setzen (kommen aus st["ls_lv"], gesetzt im Moment des Signals). Gibt die Leiter zurueck."""
    G = _g()
    p = ls_params(cfg)
    lv = st.get("ls_lv") or {}
    if lv.get("dir") != target or lv.get("tp") is None:
        G.debug_log("⚠️ Liquidity Scalping: keine SL/TP-Werte zum Signal gefunden - Position läuft ohne SL/TP")
        return []
    st["ea_tp_price"] = None
    ls_stall_arm(st, cfg, p)
    if p["sl_mode"] == "swing":
        st["ea_sl_price"] = lv["sl"]
    elif p["sl_mode"] == "off":
        st["ea_sl_price"] = None
    lad = ls_ladder(target, entry, lv["sl"], lv["tp"], p)
    G.debug_log(f"🛡️ Liquidity Scalping: SL {round(lv['sl'], 6)} (Swing ± ATR × Puffer)" if p["sl_mode"] == "swing" else
                f"🛡️ Liquidity Scalping: fester SL {round(st['ea_sl_price'], 6)} ({p['sl_usd']:g} $ Verlust)" if p["sl_mode"] == "fixed" and st.get("ea_sl_price") else "🛡️ Liquidity Scalping: SL ist aus")
    G.debug_log("🎯 Liquidity Scalping: " + ", ".join(f"{'TP1' if (k == 0 and len(lad) > 1) else 'TP'} {round(px, 6)} ({pc:g}%)" for k, (px, pc) in enumerate(lad))
                + (" - nach TP1 SL auf den Einstieg" if len(lad) > 1 and p["be"] else ""))
    return lad


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
def _key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("ls_")))


async def ls_step(symbol):
    """Live (ca. jede Sekunde): SL/TP gegen den Live-Preis; bei jeder neuen geschlossenen Kerze das Signal auswerten."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and M._on(cfg, "ls_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] Liquidity Scalping startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] Liquidity Scalping nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("ls_hb", 0.0) > 300:
            st["ls_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] Liquidity Scalping pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["ls_last_ts"] = None
        _CACHE.pop(symbol, None)
        return
    p = ls_params(cfg)
    rs = M._tfs(p["tf"])
    price = st.get("last_price")
    if st["position"] is not None:
        await _stall_check(symbol, st, price, now)
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("ls_last_ts")
    cache = _CACHE.get(symbol)
    due = int(now // rs) * rs * 1000
    stale = cache is None or cache["ts"][-1] + rs * 1000 < due
    if stale and now - st.get("ls_ft", 0.0) >= 4:
        st["ls_ft"] = now
        bg = await M._fetch(symbol, cfg, p["tf"], _counts(p, 40))
        if bg and len(bg[4]) > ls_warm(p) + 3:
            bg, hsrc = await with_premium(symbol, cfg, p, bg)
            if hsrc != st.get("ls_hsrc"):
                st["ls_hsrc"] = hsrc
                G.debug_log(f"📊 [{symbol}] Liquidity Scalping: Histogramm-Quelle = {hsrc}")
            ts, c = bg[0], bg[4]
            age = (now * 1000 - ts[-1]) / 1000 - rs
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + rs and plausible:
                key = (ts[-1], _key(cfg))
                if cache is None or cache.get("key") != key:
                    sg = await asyncio.to_thread(ls_signals, bg, p, None)
                    cache = {"key": key, "ts": ts, "c": c, "sg": sg}
                    _CACHE[symbol] = cache
    if cache is None:
        return
    ts, c, sg = cache["ts"], cache["c"], cache["sg"]
    if last is not None and ts[-1] <= last:
        if now - st.get("ls_hb", 0.0) > 300:
            st["ls_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Liquidity Scalping läuft ({p['tf']}): Position={st['position'] or 'flach'}, Preis={price}, Histogramm={sg['score'][-1]:.0f}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["ls_last_ts"] = ts[-1]
    if first:
        st["ls_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Liquidity Scalping gestartet ({p['tf']}, max. {p['max_entries']} Einstiege, TP {'AUS' if p['tp_mode'] == 'off' else 'auf der Gegenlinie' if p['tp_mode'] == 'line' else 'wie im Pine (Linie/CRV)'}"
                    f"{', TP1 in der Mitte' if p['tp1_pct'] > 0 else ''}): wartet auf das nächste Signal")
        return
    for i in new_idx:
        tri = "long" if sg["buy"][i] else "short" if sg["sell"][i] else None
        if tri is None or sg["lv"][i] is None:
            continue
        sl_, tp_ = sg["lv"][i]
        if st["position"] is None or st["position"] != tri:          # nur der ERSTE Einstieg (bzw. der Gegen-Einstieg beim Drehen) setzt SL/TP; Nachkaeufe behalten sie
            st["ls_lv"] = {"dir": tri, "sl": sl_, "tp": tp_}
        if st["position"] == tri and ts[i] - (st.get("ls_last_in_ts") or 0) < p["min_gap"] * rs * 1000:
            continue            # Nachkauf zu früh: zwischen zwei Einstiegen müssen mindestens N Kerzen liegen
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        st["ls_add_sl"] = sl_            # SL des neuen Signals (fuer Nachkaeufe)
        before = (st["position"], st.get("ea_n"))
        G.debug_log(f"🧩 [{symbol}] Liquidity Scalping: {tri.upper()}-Signal{' (VOLL)' if sg['full'][i] else ''} @ {px} | SL {round(sl_, 6)} | TP {round(tp_, 6)}")
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")
        if st["position"] is not None and (st["position"], st.get("ea_n")) != before:
            st["ls_last_in_ts"] = ts[i]


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
def _sim(bg, cfg, sg, start_i, p=None):
    G = _g()
    p = p or ls_params(cfg)
    n = len(bg[4])
    none_ = [False] * n

    def lv_fn(direction, px, i):
        v = sg["lv"][i]
        return ls_ladder(direction, px, v[0], v[1], p) if v else []

    def sl_fn(direction, px, i):
        v = sg["lv"][i]
        return v[0] if (v and p["sl_mode"] == "swing") else None
    return G._ea_simulate(tuple(bg[:5]), cfg, G._ea_params(cfg), (sg["buy"], sg["sell"], None, none_, none_, None, None), start_i, lv_fn, None, sl_fn)


def _rules(p):
    return (f"Liquidity Scalping (wie im Pine-Skript): BUY, wenn eine Kerze UNTER der roten Linie ({p['line_len']} Kerzen, geglättet {p['smooth']}) schließt und das Histogramm grün ist (Score über {p['green']:g}"
            + (", nur im Discount unter der Range-Mitte" if p["use_pd"] else "") + "); SELL spiegelbildlich über der blauen Linie bei rotem Histogramm (unter " + f"{p['red']:g}"
            + (", nur im Premium" if p["use_pd"] else "") + "). "
            + (f"SL = Swing der letzten 3 Kerzen ∓ ATR(14) × {p['sl_buf']:g}. " if p["sl_mode"] == "swing" else f"Fester SL: {p['sl_usd']:g} $ Verlust (auf den ersten Einstieg gerechnet, bleibt bei Nachkäufen). " if p["sl_mode"] == "fixed" and p["sl_usd"] > 0 else "KEIN SL (ausgeschaltet). ")
            + ("TP ist AUS (kein TP, auch kein TP1): Ausstieg nur über SL" + (" oder Gegensignal. " if p["opp"] != "ignore" else " - ACHTUNG: bei Gegensignal 'ignorieren' und SL aus läuft die Position nie zu Ende! " if p["sl_mode"] == "off" else ". ") if p["tp_mode"] == "off" else "TP = die Linie auf der Gegenseite (Long: blaue, Short: rote Linie) zum Zeitpunkt des Signals. " if p["tp_mode"] == "line" else f"TP wie im Pine: die weiter entfernte von Gegenlinie und CRV {p['rr']:g}. ")
            + ("" if p["tp_mode"] == "off" else f"TP1 ({p['tp1_pct']:g} % Teilverkauf) bei {p['tp1_at']:g} % des Weges zum TP" + (", danach SL auf den Einstieg. " if p["be"] else ". ") if p["tp1_pct"] > 0 else "Kein TP1. ")
            + (f"Bis zu {p['max_entries']} Einstiege in dieselbe Richtung (mindestens {p['min_gap']} Kerzen Abstand): jedes weitere Signal kauft nach (TP/TP1 bleiben die des ersten Einstiegs, der Durchschnittseinstieg wandert; "
               + ("der feste SL wird auf die ganze Position neu gerechnet). " if p["sl_mode"] == "fixed" else "der SL kommt vom neuen Signal). " if p["add_sl"] == "new" and p["sl_mode"] == "swing" else "der SL bleibt der des ersten Einstiegs). ") if p["max_entries"] > 1 else "Ein Einstieg je Position. ")
            + {"all": "", "full": "Gehandelt werden nur LILA Signale (VOLL: die Kerze schließt auch jenseits der lila Major-Linie). ", "normal": "Gehandelt werden nur rot/blaue Signale ohne lila (VOLL wird übersprungen). "}[p["full_mode"]]
            + (f"Zeit-Stopp: Liegt der Kurs {p['stall']} Kerzen nach dem ersten Einstieg nicht in Richtung der Position über dem Einstieg (und TP1 ist noch nicht erreicht), wird zum Schlusskurs ausgestiegen. " if p["stall"] > 0 else "")
            + {"ignore": "Ein Gegensignal während einer Position wird ignoriert, Ausstieg nur über SL/TP.",
               "close": "Ein Gegensignal schließt die Position (auch im Minus), ohne in die Gegenrichtung einzusteigen.",
               "flip": "Ein Gegensignal schließt die Position (auch im Minus) und dreht sie sofort in die Gegenrichtung."}[p["opp"]])


async def _load(symbol, cfg, p, days):
    from hosskombi import hk_fetch_vol
    G = _g()
    max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    rs = M._tfs(p["tf"])
    w = ls_warm(p)
    note = ""
    if p["tf"] in M.SEC_TF and days > M.SEC_DAYS:
        days = M.SEC_DAYS
        note = f"Bei Sekunden-Zeitrahmen ({p['tf']}) auf {M.SEC_DAYS} Tage begrenzt (1-Sekunden-Daten von Binance-Spot, sehr viele Daten). "
    want = int(days * 86400 / rs) + w + 5
    if want > max_c:
        want = max_c
        note += f"Auf {max_c} Kerzen begrenzt (≈ {max_c * rs / 86400:.0f} Tage inkl. Einlaufzeit). "
    vd = await hk_fetch_vol(symbol, p["tf"], want, rs, cfg.get("binance_market_type", "spot"))
    if not vd:
        return None, "Keine Kerzen mit Volumen erhalten (Liquidity Scalping braucht Volumen, Quelle: Binance).", ""
    bg = tuple(list(x)[:-1] for x in vd[:6])
    bg, hsrc = await with_premium(symbol, cfg, p, bg)
    note += f"Histogramm-Quelle: {hsrc}" + (" (Coinbase-Daten für diesen Coin nicht verfügbar)" if hsrc == "Volumen-Delta" and p["hist_src"] != "delta" else "") + ". "
    if len(bg[4]) < w + 60:
        return None, f"Zu wenig Kerzen für die Einlaufzeit (nötig ≥ {w + 60}, erhalten {len(bg[4])}). Mehr Tage oder einen kleineren Zeitrahmen wählen.", ""
    if len(bg[4]) < want * 0.95:
        note += f"ACHTUNG: nur {len(bg[4])} von {want} gewünschten Kerzen erhalten. "
    return bg, None, note


async def run_ls_backtest(symbol, cfg, days, exclude_top_n=1):
    G = _g()
    p = ls_params(cfg)
    bg, err, note0 = await _load(symbol, cfg, p, days)
    if err:
        return {"error": err}
    sg = await asyncio.to_thread(ls_signals, bg, p, None)
    start_i = sg["start"]
    if start_i >= len(bg[4]) - 60:
        return {"error": "Zu wenig Kerzen: der Indikator ist im Zeitraum nicht eingelaufen. Mehr Tage wählen."}
    trades, counts = await asyncio.to_thread(_sim, bg, cfg, sg, start_i, p)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    ts = bg[0]
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": p["tf"], "requested_days": days, "actual_days_covered": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": len(bg[4]), "candle_cap": G.BACKTEST_MAX_CANDLES.get("green_block", 100_000), "cache_used": False,
        "note": f"{note0}LIQUIDITY SCALPING: Zeitrahmen {p['tf']}. " + _rules(p) + f" {counts['long']} Long-/{counts['short']} Short-Einstiege (inkl. Nachkäufe). Die ersten {start_i} Kerzen sind Einlaufzeit und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"], "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard): Kerzen, blaue/rote/lila Linien, Range, Histogramm, BUY/SELL, Nachkaeufe, SL, TP1, TP
# ----------------------------------------------------------------------------
def _marks(ts, sg, trades, p, t_first):
    marks = []
    seen = set()
    for t in trades:
        d = t["dir"]
        e_ts = t.get("entry_ts")
        if e_ts and (e_ts // 1000) >= t_first:
            marks.append({"time": e_ts // 1000, "kind": d, "price": t["entry"], "text": ("BUY" if d == "long" else "SELL")})
        for a_ in (t.get("adds") or []):
            k_ = (a_["i"], d)
            if k_ in seen or ts[a_["i"]] // 1000 < t_first:
                continue
            seen.add(k_)
            marks.append({"time": ts[a_["i"]] // 1000, "kind": d, "price": a_["price"], "text": "+"})
        x_ts = ts[t["i"]] if t.get("i") is not None and t["i"] < len(ts) else None     # Ausstiegskerze (Index "i" des Trades)
        if not x_ts or (x_ts // 1000) < t_first:
            continue
        r = str(t.get("reason", ""))
        if r.startswith("EA-SL") or r.startswith("EA-BREAKEVEN"):
            txt = "SL = Einstieg" if r.startswith("EA-BREAKEVEN") else "SL"
            marks.append({"time": x_ts // 1000, "kind": "bk_sl", "dir": d, "price": t["exit"], "text": txt})
        elif r.startswith("EA-GEGENSIGNAL") or r.startswith("EA-FLIP"):
            marks.append({"time": x_ts // 1000, "kind": "exit_x", "dir": d, "price": t["exit"], "text": "Gegensignal"})
        elif r.startswith("EA-ZEIT"):
            marks.append({"time": x_ts // 1000, "kind": "exit_x", "dir": d, "price": t["exit"], "text": "Zeit-Stopp"})
        elif r.startswith("EA-TP"):
            has1 = p["tp1_pct"] > 0
            is_tp1 = has1 and r.startswith("EA-TP1")
            marks.append({"time": x_ts // 1000, "kind": "bk_tp", "dir": d, "price": t["exit"], "text": f"TP1 {p['tp1_pct']:g}%" if is_tp1 else "TP"})
    return marks


async def ls_chart_payload(symbol, cfg, tf):
    if tf in M.TF_OPTS:
        cfg = dict(cfg, ls_resolution=tf)
    p = ls_params(cfg)
    bg = await M._fetch(symbol, cfg, p["tf"], _counts(p, 500 if p["tf"] in M.SEC_TF else 1000))
    if not bg or len(bg[4]) < ls_warm(p) + 5:
        return None
    bg, _hs = await with_premium(symbol, cfg, p, bg)
    sg = await asyncio.to_thread(ls_signals, bg, p, None)
    ts, o, h, l, c = bg[:5]
    m = len(c)
    s0 = sg["start"]
    trades, _cnt = await asyncio.to_thread(_sim, bg, cfg, sg, s0, p)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    marks = _marks(ts, sg, trades, p, t_first)
    for i in range(s0, m):          # lila "VOLL"-Markierung wie im Pine (Schluss auch jenseits der Major-Linie)
        if sg["full"][i]:
            marks.append({"time": ts[i] // 1000, "kind": "exit_x", "dir": "long" if sg["buy"][i] else "short", "price": c[i], "text": "VOLL"})

    def line(key, label, vals):
        return {"key": key, "label": label, "data": [{"time": ts[i] // 1000, "value": round(vals[i], 8)} for i in range(s0, m) if vals[i] == vals[i]]}
    lines = [line("ls_blue", "Liquidity: blaue Linie (Short-Einstieg / Long-TP)", sg["blue"]), line("ls_red", "Liquidity: rote Linie (Long-Einstieg / Short-TP)", sg["red"]),
             line("ls_mh", "Liquidity: Major High", sg["mh"]), line("ls_ml", "Liquidity: Major Low", sg["ml"])]
    if p["use_pd"]:
        lines.append(line("ls_eq", "Liquidity: Range-Mitte (Premium/Discount)", sg["eq"]))
    sc = sg["score"]
    return {"candles": candles, "lb_trades": [],
            "wt1": [{"time": ts[i] // 1000, "value": round(sc[i], 2)} for i in range(s0, m) if sc[i] == sc[i]],        # Histogramm 0-100
            "wt2": [{"time": ts[i] // 1000, "value": 50} for i in range(s0, m)],
            "markers": sorted(marks, key=lambda x_: x_["time"])[-400:], "levels": [], "boxes": [], "gb_lines": lines,
            "entry_mode": "gb", "wt1v": round(sc[-1], 1) if sc[-1] == sc[-1] else 0, "wt2v": 50, "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo
# ----------------------------------------------------------------------------
def _apply(cfg, over):
    c2 = dict(cfg)
    for k, v in over.items():
        c2[LS_MC_PARAMS[k][0]] = v
    return c2


def _row(over, stt, tr, te):
    out = {LS_MC_PARAMS[k][0]: over.get(k) for k in LS_MC_PARAMS}
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _mc_compute(bg, cfg, combos, start_i, top_n, deadline):
    G = _g()
    ts = bg[0]
    n = len(ts)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    cache = {}

    def run_one(over):
        c2 = _apply(cfg, over)
        p = ls_params(c2)
        sg = ls_signals(bg, p, cache)
        if len(cache) > 80:
            for k_ in [k_ for k_ in cache if k_[0] in ("hi", "lo", "blue", "red", "mh", "ml")]:
                cache.pop(k_, None)
        trades, _cnt = _sim(bg, c2, sg, max(start_i, sg["start"]), p)
        stt, tr, te = M._split(trades, split_ts, top_n)
        return _row(over, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
    return out, run_one({})


async def run_ls_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in LS_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = LS_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (Puffer und TP1 % dürfen 0 sein)."}
            if k == "line_len" and (lo < 2 or hi > 500):
                return {"error": "Linien-Kerzen: zwischen 2 und 500."}
            if k == "smooth" and hi > 50:
                return {"error": "Glättung höchstens 50."}
            if k == "max_entries" and hi > 20:
                return {"error": "Max. Einstiege höchstens 20."}
            if k in ("green", "red") and hi > 100:
                return {"error": "Histogramm-Schwellen zwischen 0 und 100."}
            if k == "tp1_pct" and hi > 99:
                return {"error": "TP1 Teilverkauf höchstens 99 %."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = ls_params(cfg)
    wcfg = dict(cfg, ls_line_len=int(ranges["line_len"][1]) if "line_len" in ranges else bp["line_len"],
                ls_smooth=int(ranges["smooth"][1]) if "smooth" in ranges else bp["smooth"])
    wp = ls_params(wcfg)
    bg, err, note = await _load(symbol, cfg, wp, days)
    if err:
        return {"error": err}
    n = len(bg[4])
    if n > G.GB_MC_MAX_CANDLES:
        return {"error": f"Zu viele Kerzen ({n}) für den Test - kürzeren Zeitraum oder größeren Zeitrahmen wählen."}
    start_i = min(ls_warm(wp) + 1, n)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n}, nötig ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen oder kleineren Zeitrahmen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = LS_MC_PARAMS[k][1], LS_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = LS_STEP.get(k, 10 ** -dec)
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
        "symbol": symbol, "resolution": bp["tf"], "exit_mode": "sltp_only",
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [LS_MC_PARAMS[k][0] for k in LS_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }
