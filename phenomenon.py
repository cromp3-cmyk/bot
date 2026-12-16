"""
PHENOMENON V1 - eigene Strategie (Port des gleichnamigen Pine-Scripts).

Signal (nur bei Kerzenschluss, wie im Pine):
  BUY : bullische RSI-Divergenz (Punkt 1 = RSI-Tief <= unteres Level, Punkt 2 = hoeheres RSI-Tief bei tieferem Kurs-Tief)
        und danach kreuzt der RSI nach oben durch das obere Level (60).
  SELL: bearische Divergenz (Punkt 1 = RSI-Hoch >= oberes Level, Punkt 2 = tieferes RSI-Hoch bei hoeherem Kurs-Hoch)
        und danach kreuzt der RSI nach unten durch das untere Level (40).
Positionsverwaltung (Einstieg zum Schlusskurs, Wechsel, SL/TP in $, Teil-TPs, Break-Even) kommt aus der gemeinsamen EMA-Winkel-Engine
(greenblock._ea_simulate / _ea_signal / _ea_sl_tp). Einstellungen: ph_* (ph_exit = flip | signal).
"""
import time
import random
import itertools
import asyncio

GB = None


def _g():
    global GB
    if GB is None:
        import greenblock
        GB = greenblock
    return GB


def _f(cfg, k, d):
    try:
        v = cfg.get(k, d)
        return float(d if v in (None, "") else v)
    except (TypeError, ValueError):
        return float(d)


def _b(cfg, k, d):
    return str(cfg.get(k, d)).lower() in ("1", "true", "yes", "on")


def ph_params(cfg):
    return {
        "rsi_len": max(1, min(200, int(_f(cfg, "ph_rsi_len", 12)))),
        "lvl_low": _f(cfg, "ph_lvl_low", 40.0), "lvl_high": _f(cfg, "ph_lvl_high", 60.0),
        "req_both": _b(cfg, "ph_req_both", "false"),
        "piv_left": max(1, min(50, int(_f(cfg, "ph_piv_left", 3)))), "piv_right": max(1, min(50, int(_f(cfg, "ph_piv_right", 2)))),
        "max_gap": max(2, int(_f(cfg, "ph_max_gap", 100))), "max_wait": max(1, int(_f(cfg, "ph_max_wait", 60))),
        "big_pt": max(0.0, _f(cfg, "ph_big_pt", 5.0)),
    }


def ph_warm(p):
    return p["rsi_len"] * 5 + p["piv_left"] + p["piv_right"] + 20


def _rsi(c, n):
    """ta.rsi: Wilder-Glaettung (RMA, Startwert = einfacher Schnitt der ersten n Aenderungen)."""
    m = len(c)
    out = [None] * m
    if m <= n:
        return out
    ag = al = 0.0
    for i in range(1, n + 1):
        d = c[i] - c[i - 1]
        ag += max(d, 0.0)
        al += max(-d, 0.0)
    ag /= n
    al /= n
    out[n] = 100.0 if al == 0 else 0.0 if ag == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(n + 1, m):
        d = c[i] - c[i - 1]
        ag = (ag * (n - 1) + max(d, 0.0)) / n
        al = (al * (n - 1) + max(-d, 0.0)) / n
        out[i] = 100.0 if al == 0 else 0.0 if ag == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    return out


def ph_signals(h, l, c, p):
    """-> (buy, sell, rsi). Bar-fuer-Bar-Nachbau der Pine-Zustandsmaschine; Signal auf der Kerze, deren Schluss es bestaetigt."""
    n = len(c)
    R = _rsi(c, p["rsi_len"])
    L, Rr = p["piv_left"], p["piv_right"]
    win = 2 * Rr + 1
    lo_, hi_ = p["lvl_low"], p["lvl_high"]
    buy, sell = [False] * n, [False] * n
    # Bullish-/Bearish-Zustand
    bP1Bar = bP1K = bP1Px = bMin = None
    bPend, bPendBar, bPendK = False, None, None
    sP1Bar = sP1K = sP1Px = sMax = None
    sPend, sPendBar, sPendK = False, None, None
    last_up = last_dn = None      # Index der letzten Kreuzung (fuer barssince)
    for i in range(n):
        r = R[i]
        r1 = R[i - 1] if i > 0 else None
        cu = r is not None and r1 is not None and r > hi_ and r1 <= hi_
        cd = r is not None and r1 is not None and r < lo_ and r1 >= lo_
        if cu:
            last_up = i
        if cd:
            last_dn = i
        since_up = (i - last_up) if last_up is not None else None
        since_dn = (i - last_dn) if last_dn is not None else None
        # Pivots auf dem RSI (Mitte = i - Rr, links L, rechts Rr)
        plR = phR = None
        ci = i - Rr
        if ci - L >= 0 and R[ci] is not None and all(R[j] is not None for j in range(ci - L, i + 1)):
            x = R[ci]
            if all(R[j] >= x for j in range(ci - L, ci)) and all(R[j] > x for j in range(ci + 1, i + 1)):
                plR = x
            if all(R[j] <= x for j in range(ci - L, ci)) and all(R[j] < x for j in range(ci + 1, i + 1)):
                phR = x
        if i >= win - 1:
            pxLow = min(l[i - win + 1:i + 1])
            pxHigh = max(h[i - win + 1:i + 1])
        else:
            pxLow = pxHigh = None
        pBar = i - Rr
        # ---- bullish ----
        if plR is not None and pxLow is not None:
            gap = 0 if bP1Bar is None else pBar - bP1Bar
            noBig = bMin is None or plR <= bMin + p["big_pt"]
            p2 = (not p["req_both"]) or plR <= lo_
            isDiv = bP1Bar is not None and gap <= p["max_gap"] and plR > bP1K and pxLow < bP1Px and noBig and p2
            if isDiv:
                bPend, bPendBar, bPendK = True, pBar, plR
                bMin = plR if bMin is None else min(bMin, plR)
            elif bP1Bar is None or plR <= bP1K or gap > p["max_gap"]:
                bMin = None
                if plR <= lo_:
                    bP1Bar, bP1K, bP1Px = pBar, plR, pxLow
                else:
                    bP1Bar = None
            else:
                bMin = plR if bMin is None else min(bMin, plR)
        if bPend and (i - bPendBar > p["max_wait"] or (r is not None and r < bPendK)):
            bPend = False
        if bPend and i > bPendBar:
            late = since_up is not None and since_up < Rr
            if cu or (late and i - bPendBar <= Rr):
                buy[i] = True
                bPend = False
        # ---- bearish ----
        if phR is not None and pxHigh is not None:
            gap = 0 if sP1Bar is None else pBar - sP1Bar
            noBig = sMax is None or phR >= sMax - p["big_pt"]
            p2 = (not p["req_both"]) or phR >= hi_
            isDiv = sP1Bar is not None and gap <= p["max_gap"] and phR < sP1K and pxHigh > sP1Px and noBig and p2
            if isDiv:
                sPend, sPendBar, sPendK = True, pBar, phR
                sMax = phR if sMax is None else max(sMax, phR)
            elif sP1Bar is None or phR >= sP1K or gap > p["max_gap"]:
                sMax = None
                if phR >= hi_:
                    sP1Bar, sP1K, sP1Px = pBar, phR, pxHigh
                else:
                    sP1Bar = None
            else:
                sMax = phR if sMax is None else max(sMax, phR)
        if sPend and (i - sPendBar > p["max_wait"] or (r is not None and r > sPendK)):
            sPend = False
        if sPend and i > sPendBar:
            late = since_dn is not None and since_dn < Rr
            if cd or (late and i - sPendBar <= Rr):
                sell[i] = True
                sPend = False
    return buy, sell, R


def ph_sig_tuple(h, l, c, p):
    b, s, _r = ph_signals(h, l, c, p)
    n = len(c)
    return (b, s, None, [False] * n, [False] * n, None, None)


# ----------------------------------------------------------------------------
# Kerzen holen
# ----------------------------------------------------------------------------
async def _fetch(symbol, cfg, res, n):
    G = _g()
    from hosskombi import hk_fetch_vol
    lv = await hk_fetch_vol(symbol, res, n, G._res_seconds(res), cfg.get("binance_market_type", "spot"))
    if not lv:
        return None
    return tuple(list(x)[:-1] for x in lv)       # laufende Kerze entfernen


def _res(cfg):
    G = _g()
    r = cfg.get("ph_resolution", "5m")
    return r if G._ea_res_ok(r) else "5m"


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
async def run_ph_backtest(symbol, cfg, days, exclude_top_n=1):
    G = _g()
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    pp = ph_params(cfg)
    p = G._ea_params(cfg)
    want = int(min(max_candles, max(1, days * 86400 // res_s)))
    sec_txt = ""
    if res_s < 60 and want > 20000:
        want = 20000
        sec_txt = f"Bei Sekunden-Zeitrahmen ist der Backtest auf {want} Kerzen (≈ {want * res_s / 86400:.1f} Tage) begrenzt. "
    got = await _fetch(symbol, cfg, resolution, want)
    if not got or len(got[4]) < ph_warm(pp) + 50:
        return {"error": "Zu wenig Kerzen erhalten (Quelle: Binance)."}
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    n = len(c)
    sig = await asyncio.to_thread(ph_sig_tuple, h, l, c, pp)
    trades, counts = await asyncio.to_thread(G._ea_simulate, (ts, o, h, l, c), cfg, p, sig, ph_warm(pp))
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    short_txt = sec_txt + (f"ACHTUNG: nur {n} von {want} gewünschten Kerzen erhalten. " if n < want * 0.95 else "")
    ex = "Gegensignal wechselt die Position" if p["exit_mode"] == "flip" else "nur Signal-Einstiege, Ausstieg nur über SL/TP"
    tp_txt = (f"TP1 {p['tp1_usd']:g} $/TP2 {p['tp2_usd']:g} $/TP3 {p['tp3_usd']:g} $ (Teilprofit)" if p["tp_mode"] == "partial"
              else (f"TP {p['tp_usd']:g} $" if p["tp_usd"] > 0 else "kein TP"))
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}PHENOMENON V1: RSI {pp['rsi_len']}, Level {pp['lvl_low']:g}/{pp['lvl_high']:g}, Pivots {pp['piv_left']}/{pp['piv_right']}. "
                f"Signal auf Kerzenschluss, Einstieg zum Schlusskurs, {ex}, SL {p['sl_usd']:g} $ ({'aus' if p['sl_usd'] <= 0 else 'an'}), {tp_txt}. "
                f"{sum(sig[0])} Buy-/{sum(sig[1])} Sell-Signale. SL/TP intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst). "
                "Pivot-Gleichstand (gleiche RSI-Werte) kann im Detail von TradingView abweichen.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart
# ----------------------------------------------------------------------------
async def ph_chart_payload(symbol, cfg, tf):
    G = _g()
    pp = ph_params(cfg)
    p = G._ea_params(cfg)
    got = await _fetch(symbol, cfg, tf, 1000)
    if not got or len(got[4]) < ph_warm(pp) + 5:
        return None
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    m = len(c)
    buy, sell, R = await asyncio.to_thread(ph_signals, h, l, c, pp)
    alt = p["alternate"]
    markers, trades_vis, last_sig = [], [], None
    sig_idx = [i for i in range(m) if buy[i] or sell[i]]
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    for k_, i in enumerate(sig_idx):
        dname = "long" if buy[i] else "short"
        if alt and dname == last_sig:
            continue
        last_sig = dname
        d1 = 1 if dname == "long" else -1
        markers.append({"time": ts[i] // 1000, "kind": dname, "price": c[i], "text": ("▲ BUY" if d1 == 1 else "▼ SELL") + f" RSI {R[i]:.0f}" if R[i] is not None else ("▲ BUY" if d1 == 1 else "▼ SELL")})
        entry = c[i]
        sl, tp = G._gb_levels(dname, entry, (margin * lev) / entry, p)
        lad = G._gb_ladder(dname, entry, (margin * lev) / entry, p) or []
        tp1 = lad[0][0] if lad else tp
        tp2 = lad[1][0] if len(lad) > 1 else None
        nxt = sig_idx[k_ + 1] if k_ + 1 < len(sig_idx) else m - 1
        end = m - 1
        for j in range(i + 1, m):
            hit_sl = sl is not None and ((l[j] <= sl) if d1 == 1 else (h[j] >= sl))
            last_tp = tp2 if tp2 is not None else tp1
            hit_tp = last_tp is not None and ((h[j] >= last_tp) if d1 == 1 else (l[j] <= last_tp))
            if hit_sl or hit_tp or (p["exit_mode"] == "flip" and j >= nxt):
                end = j
                break
        trades_vis.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": sl, "tp": tp1, "tp2": tp2, "kind": dname, "result": ""})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    lb = [t_ for t_ in trades_vis if t_["t1"] >= t_first][-40:]
    return {"lb_trades": lb, "candles": candles, "wt1": [], "wt2": [], "markers": markers[-300:], "levels": [], "boxes": [], "gb_lines": [],
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": m}


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_PH_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _ph_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("ph_")))


async def ph_step(symbol):
    """Live (ca. jede Sekunde): SL/TP gegen den Live-Preis; bei jeder neuen geschlossenen Kerze werden die Signale neu berechnet und ausgewertet."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and _b(cfg, "ph_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] PHENOMENON startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] PHENOMENON nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("ph_hb", 0.0) > 300:
            st["ph_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] PHENOMENON pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["ph_last_ts"] = None
        _PH_CACHE.pop(symbol, None)
        return
    pp = ph_params(cfg)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("ph_last_ts")
    cache = _PH_CACHE.get(symbol)
    if cache is None or last is None or ((res_s <= 60 or (now % res_s) < 8) and now - st.get("ph_fetch_t", 0.0) >= 4):
        got = await _fetch(symbol, cfg, resolution, max(ph_warm(pp) * 4, 400))
        st["ph_fetch_t"] = now
        if got and len(got[4]) > ph_warm(pp) + 3:
            ts, h, l, c = got[0], got[2], got[3], got[4]
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], _ph_key(cfg))
                if cache is None or cache.get("key") != key:
                    buy, sell, R = await asyncio.to_thread(ph_signals, h, l, c, pp)
                    cache = {"key": key, "ts": ts, "c": c, "buy": buy, "sell": sell, "rsi": R}
                    _PH_CACHE[symbol] = cache
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    if last is not None and ts[-1] <= last:
        if now - st.get("ph_hb", 0.0) > 300:
            st["ph_hb"] = now
            G.debug_log(f"🟢 [{symbol}] PHENOMENON läuft ({resolution}): Position={st['position'] or 'flach'}, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["ph_last_ts"] = ts[-1]
    if first:
        st["ph_hb"] = now
        G.debug_log(f"🟢 [{symbol}] PHENOMENON gestartet ({resolution}): wartet auf Divergenz + RSI-Kreuzung")
        return
    for i in new_idx:
        tri = "long" if cache["buy"][i] else "short" if cache["sell"][i] else None
        if tri is None:
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        G.debug_log(f"🧩 [{symbol}] PHENOMENON: {tri.upper()}-Signal @ {px} (RSI {cache['rsi'][i]:.1f})")
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")


# ----------------------------------------------------------------------------
# Monte Carlo (Werte) + Zeiteinheiten
# ----------------------------------------------------------------------------
# key: (cfg-Name, Typ, Nachkommastellen, wirkt auf Signale?)
PH_MC_PARAMS = {
    "rsi": ("ph_rsi_len", int, 0, True), "low": ("ph_lvl_low", float, 0, True), "high": ("ph_lvl_high", float, 0, True),
    "pl": ("ph_piv_left", int, 0, True), "pr": ("ph_piv_right", int, 0, True), "gap": ("ph_max_gap", int, 0, True),
    "wait": ("ph_max_wait", int, 0, True), "big": ("ph_big_pt", float, 1, True),
    "sl_usd": ("ph_sl_usd", float, 2, False), "tp_usd": ("ph_tp_usd", float, 2, False), "be_usd": ("ph_be_usd", float, 2, False),
    "tp1_usd": ("ph_tp1_usd", float, 2, False), "tp2_usd": ("ph_tp2_usd", float, 2, False), "tp3_usd": ("ph_tp3_usd", float, 2, False),
}
_ZERO_OK = ("sl_usd", "tp_usd", "be_usd", "tp1_usd", "tp2_usd", "tp3_usd", "big", "wait")
_SIG_KEYS = ("rsi", "low", "high", "pl", "pr", "gap", "wait", "big")
_EA_NAME = {"sl_usd": "sl_usd", "tp_usd": "tp_usd", "be_usd": "be_usd", "tp1_usd": "tp1_usd", "tp2_usd": "tp2_usd", "tp3_usd": "tp3_usd"}


def _eff(cfg, base_p, over):
    """cfg-Kopie mit den Zufallswerten, dazu die aufgeloesten Params."""
    G = _g()
    c2 = dict(cfg)
    for k, v in over.items():
        c2[PH_MC_PARAMS[k][0]] = v
    return c2, G._ea_params(c2), ph_params(c2)


def _split(trades, split_ts, top_n):
    G = _g()
    stt = G.summarize_backtest_trades(trades, top_n)
    tr = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], top_n)
    te = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], top_n)
    return stt, tr, te


def _row(over, cfg, stt, tr, te):
    out = {PH_MC_PARAMS[k][0]: over.get(k) for k in PH_MC_PARAMS}
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _mc_compute(candles, cfg, combos, keys, start_i, top_n, deadline):
    G = _g()
    ts, h, l, c = candles[0], candles[2], candles[3], candles[4]
    n = len(c)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    cache = {}

    def run_one(over):
        c2, p, pp = _eff(cfg, None, over)
        key = tuple(pp[x] for x in sorted(pp))
        if key not in cache:
            cache[key] = ph_sig_tuple(h, l, c, pp)
        trades, _cnt = G._ea_simulate(candles, c2, p, cache[key], start_i)
        stt, tr, te = _split(trades, split_ts, top_n)
        return _row(over, cfg, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
        if len(cache) > 40:
            cache.clear()
    return out, run_one({})


def _valid(c2, p):
    if p["tp_mode"] == "partial":
        return (p["tp1_usd"] > 0 and (p["tp2_usd"] == 0 or p["tp2_usd"] > p["tp1_usd"])
                and (p["tp3_usd"] == 0 or p["tp3_usd"] > max(p["tp1_usd"], p["tp2_usd"])))
    return True


def _pp_valid(pp):
    return pp["lvl_low"] < pp["lvl_high"]


async def run_ph_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in PH_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = PH_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (SL/TP/Break-Even dürfen 0 sein)."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    base_p = G._ea_params(cfg)
    if base_p["tp_mode"] != "partial" and any(k in ranges for k in ("tp1_usd", "tp2_usd", "tp3_usd")):
        return {"error": "TP1/TP2/TP3 wirken nur bei „Teil-TPs“. Bitte oben umstellen (oder die Haken entfernen)."}
    if base_p["tp_mode"] == "partial" and "tp_usd" in ranges:
        return {"error": "Der einzelne Take-Profit wirkt im Modus „Teil-TPs“ nicht - bitte TP1/TP2/TP3 variieren."}
    resolution = _res(cfg)
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    res_s = G._res_seconds(resolution)
    want = int(min(max_candles, max(1, days * 86400 // res_s)))
    if res_s < 60:
        want = min(want, 5000)
    got = await _fetch(symbol, cfg, resolution, want)
    if not got:
        return {"error": "Keine Kerzen erhalten."}
    candles = tuple(got[:5])
    n = len(candles[4])
    note = ""
    if n > G.GB_MC_MAX_CANDLES:
        candles = tuple(x[-G.GB_MC_MAX_CANDLES:] for x in candles)
        note = f"Hinweis: aus Speichergründen wurden nur die jüngsten {G.GB_MC_MAX_CANDLES} von {n} Kerzen getestet."
        n = G.GB_MC_MAX_CANDLES
    ts = candles[0]
    pp_max = dict(ph_params(cfg))
    for k in ranges:
        if k in _SIG_KEYS:
            pp_max[{"rsi": "rsi_len", "low": "lvl_low", "high": "lvl_high", "pl": "piv_left", "pr": "piv_right", "gap": "max_gap", "wait": "max_wait", "big": "big_pt"}[k]] = ranges[k][1]
    start_i = ph_warm(pp_max)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n} erhalten, nötig sind ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = PH_MC_PARAMS[k][1], PH_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = 10 ** -dec
            vals = [round(lo + i * step, dec) for i in range(int(round((hi - lo) / step)) + 1)] if dec > 0 else [float(x) for x in range(int(lo), int(hi) + 1)]
        axes[k] = vals
        space *= len(vals)

    def ok(over):
        c2, p, pp = _eff(cfg, None, over)
        return _pp_valid(pp) and _valid(c2, p)

    base_tuple = tuple(None for _ in keys)
    combos = []
    if space <= runs + 1:
        for tup in itertools.product(*(axes[k] for k in keys)):
            o_ = dict(zip(keys, tup))
            if ok(o_):
                combos.append(o_)
        note = (f"Raster: alle {space} Kombinationen werden getestet. " + note).strip()
    else:
        rng = random.Random(seed)
        seen = set()
        for _ in range(runs * 30):
            if len(combos) >= runs:
                break
            o_ = {k: rng.choice(axes[k]) for k in keys}
            key = tuple(o_[k] for k in keys)
            if key not in seen and ok(o_):
                seen.add(key)
                combos.append(o_)
        note = (f"Zufall: {len(combos)} von {space} möglichen Kombinationen gezogen. " + note).strip()
    deadline = time.time() + G.GB_MC_TIME_BUDGET
    results, baseline = await asyncio.to_thread(_mc_compute, candles, cfg, combos, keys, start_i, exclude_top_n, deadline)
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
    if len(results) < len(combos):
        note += f" Zeitlimit erreicht: nur {len(results)} von {len(combos)} Kombinationen geschafft - Zeitraum verkürzen."
    return {
        "symbol": symbol, "resolution": resolution, "exit_mode": base_p["exit_mode"],
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [PH_MC_PARAMS[k][0] for k in PH_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }


def _tf_one(c1, res, k, cfg, window_start, split_ts, top_n):
    G = _g()
    c = G._agg_minutes(c1, k)
    ts = c[0]
    pp = ph_params(cfg)
    start_i = next((i for i, t in enumerate(ts) if t >= window_start), len(ts))
    if len(c[4]) < ph_warm(pp) + 20 or len(c[4]) - start_i < 20:
        return None
    sig = ph_sig_tuple(c[2], c[3], c[4], pp)
    trades, _cnt = G._ea_simulate(tuple(c[:5]), cfg, G._ea_params(cfg), sig, start_i)
    stt, tr, te = _split(trades, split_ts, top_n)
    dd = abs(stt["max_drawdown_usd"] or 0)
    return {"resolution": res, "minutes": k, "candles": len(c[4]) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
            "total_pnl_usd": stt["total_pnl_usd"], "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"],
            "max_drawdown_usd": stt["max_drawdown_usd"], "pnl_dd_ratio": round(stt["total_pnl_usd"] / dd, 2) if dd > 0 else None,
            "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"],
            "robust": 1 if (tr["total_pnl_usd"] > 0 and te["total_pnl_usd"] > 0 and te["trades"] >= 3) else 0}


async def run_ph_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    G = _g()
    wanted = set(resolutions or [])
    tfs = [r for r in G.GB_TF_LIST if r in wanted and r not in G.SUB_MINUTE_RESOLUTIONS]
    if not tfs:
        return {"error": "Bitte mindestens eine Zeiteinheit auswählen."}
    max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    eff_days = min(days, max(1, max_c // 1440))
    c1, err = await G._fetch_cached_mo7_backtest_candles(symbol, "1m", eff_days, max_c, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    if not c1 or len(c1[4]) < 500:
        return {"error": "Zu wenig 1m-Kerzen erhalten."}
    c1 = tuple(x[:-1] for x in c1[:5])
    ts1 = c1[0]
    pp = ph_params(cfg)
    mins = {r: max(1, int(round(G._res_seconds(r) / 60))) for r in tfs}
    warm_min = max(ph_warm(pp) * mins[r] for r in tfs)
    window_start = ts1[0] + warm_min * 60000
    usable_days = (ts1[-1] - window_start) / 86_400_000
    if usable_days < 1:
        return {"error": f"Zu kurzer Zeitraum: auf der langsamsten Zeiteinheit werden ~{round(warm_min / 1440, 1)} Tage Einlaufzeit gebraucht. Mehr Tage wählen."}
    split_ts = window_start + (ts1[-1] - window_start) * (1 - G.GB_MC_TEST_FRACTION)
    deadline = time.time() + G.GB_TF_TIME_BUDGET
    rows, skipped = [], []
    for r in tfs:
        if time.time() > deadline:
            skipped.append(r)
            continue
        row = await asyncio.to_thread(_tf_one, c1, r, mins[r], cfg, window_start, split_ts, exclude_top_n)
        if row is None:
            skipped.append(r)
        else:
            row["current"] = 1 if r == cfg.get("ph_resolution") else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note = f"Alle Zeiteinheiten werden aus 1m-Kerzen gebildet und handeln im selben Fenster. RSI {pp['rsi_len']}, Level {pp['lvl_low']:g}/{pp['lvl_high']:g}."
    if eff_days < days:
        note += f" Hinweis: wegen der Kerzen-Obergrenze nur {eff_days} statt {days} Tage geladen."
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": G._ea_params(cfg)["exit_mode"], "requested_days": days, "days_loaded": round((ts1[-1] - ts1[0]) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
            "note": note, "results": rows, "robust_count": sum(r["robust"] for r in rows)}
