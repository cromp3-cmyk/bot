"""
Winkel 3 - eigene Strategie nach dem Winkel-Dashboard im Wellenanker-Pine-Skript.

Die drei Winkel (Pine: f_winkel):  Moneyflow (Geldfluss), Wellenanker (Linie wt1) und Stochastic (%K).
  atr      = RMA(|Aenderung|, 14)
  steigung = (m - m[lookback]) / lookback / atr
  winkel   = EMA( atan(steigung * faktor) in Grad, glatt )
Handel:
  LONG  : alle 3 Winkel sind ueber +Schwelle (z.B. 50)   -> Einstieg zum Schlusskurs der Kerze, in der das zum ersten Mal der Fall ist
  SHORT : alle 3 Winkel sind unter -Schwelle             -> Einstieg zum Schlusskurs
  Ausstieg: sobald EIN Winkel die Farbe wechselt (Long: ein Winkel wird rot = unter 0, Short: ein Winkel wird gruen = ab 0),
            Position wird geschlossen (kein Wechsel, danach wieder flat bis alle 3 erneut ueber der Schwelle liegen).
Die Positionsverwaltung (Einstieg, Ausstieg, fester SL) laeuft ueber die gemeinsame EMA-Winkel-Engine aus greenblock.py (exit_mode "angle").
"""
import asyncio
import itertools
import math
import random
import time

import mf_winkel as M

W3_STEP = {"deg": 2.0}          # Winkel-Schwelle im Monte Carlo in 2-Grad-Stufen
W3_MC_PARAMS = {
    "len": ("w3_len", int, 0), "lookback": ("w3_lookback", int, 0), "factor": ("w3_factor", float, 1), "smooth": ("w3_smooth", int, 0),
    "deg": ("w3_deg", float, 0), "exit_deg": ("w3_exit_deg", float, 0), "kl": ("w3_k_len", int, 0), "sl_usd": ("w3_sl_usd", float, 2),
}
_ZERO_OK = ("exit_deg", "sl_usd")


def _g():
    return M._g()


def _mwc(cfg):
    """w3_*-Einstellungen als mw_*-Einstellungen (damit die Berechnung aus mf_winkel.py wiederverwendet wird)."""
    return {
        "mw_resolution": cfg.get("w3_resolution", "5m"), "mw_source": "both", "mw_4h": "false",
        "mw_len": cfg.get("w3_len", 14), "mw_scale": cfg.get("w3_scale", 1.2),
        "mw_wa_n1": cfg.get("w3_wa_n1", 10), "mw_wa_n2": cfg.get("w3_wa_n2", 21), "mw_wa_sig": cfg.get("w3_wa_sig", 4),
        "mw_wa_scale": cfg.get("w3_wa_scale", 1.35), "mw_wa_line": "wt1",
        "mw_lookback": cfg.get("w3_lookback", 3), "mw_factor": cfg.get("w3_factor", 2.0), "mw_smooth": cfg.get("w3_smooth", 5),
        "mw_deg": cfg.get("w3_deg", 50),
        "binance_market_type": cfg.get("binance_market_type", "spot"),
    }


def w3_params(cfg):
    p = M.mw_params(_mwc(cfg))
    p["kl"] = max(2, min(200, int(M._f(cfg, "w3_k_len", 14))))
    p["ks"] = max(1, min(50, int(M._f(cfg, "w3_k_smooth", 3))))
    p["exit_deg"] = max(0.0, min(89.0, M._f(cfg, "w3_exit_deg", 0.0)))
    p["sl_usd"] = max(0.0, M._f(cfg, "w3_sl_usd", 0.0))
    p["direction"] = str(cfg.get("w3_direction", "both"))
    p["use_mf"] = M._on(cfg, "w3_use_mf", "true")
    p["use_wa"] = M._on(cfg, "w3_use_wa", "true")
    p["use_st"] = M._on(cfg, "w3_use_st", "true")
    if not (p["use_mf"] or p["use_wa"] or p["use_st"]):      # mindestens ein Winkel muss aktiv sein
        p["use_mf"] = p["use_wa"] = p["use_st"] = True
    return p


def _active(p):
    return [k for k, on in (("mf", p["use_mf"]), ("wa", p["use_wa"]), ("st", p["use_st"])) if on]


_NAMES = {"mf": "Moneyflow", "wa": "Wellenanker", "st": "Stochastic"}


def w3_warm(p):
    act = _active(p)
    ws = []
    if "mf" in act:
        ws.append(M.mw_warm(dict(p, src="mf")))
    if "wa" in act:
        ws.append(M.mw_warm(dict(p, src="wa")))
    if "st" in act:
        ws.append(p["kl"] + p["ks"] + 13 + 110 + p["lookback"] + 6 * p["smooth"])
    return max(ws)


# ----------------------------------------------------------------------------
# Indikator
# ----------------------------------------------------------------------------
def _stoch_m(h, l, c, kl, ks):
    """Pine: ta.sma(ta.stoch(close, high, low, kl), ks); gueltig ab Index kl+ks-2, davor 0.0."""
    n = len(c)
    raw = [None] * n
    last = 50.0
    for i in range(kl - 1, n):
        hh = max(h[i - kl + 1:i + 1])
        ll = min(l[i - kl + 1:i + 1])
        if hh > ll:
            last = 100.0 * (c[i] - ll) / (hh - ll)
        raw[i] = last
    m = [0.0] * n
    run = 0.0
    for i in range(kl - 1, n):
        run += raw[i]
        j = i - ks
        if j >= kl - 1:
            run -= raw[j]
        if i >= kl - 1 + ks - 1:
            m[i] = run / ks
    return m


def _stoch_angle(bg, p, cache):
    kl, ks, lb, fa, sm = p["kl"], p["ks"], p["lookback"], p["factor"], p["smooth"]
    k1 = ("s", "m", kl, ks)
    if cache is not None and k1 in cache:
        m = cache[k1]
    else:
        m = _stoch_m(bg[2], bg[3], bg[4], kl, ks)
        if cache is not None:
            cache[k1] = m
    L = kl + ks - 1
    k2 = ("s", "g", kl, ks, lb, fa, sm)
    if cache is not None and k2 in cache:
        return m, cache[k2]
    atr, first = M._atr_series(m, L)
    w = M._w_series(m, atr, first, L, lb, fa)
    al = 2.0 / (sm + 1.0)
    wg, prev = [0.0] * len(w), None
    for i, x in enumerate(w):
        prev = x if prev is None else al * x + (1 - al) * prev
        wg[i] = prev
    if cache is not None:
        cache[k2] = wg
    return m, wg


def w3_signals(bg, p, cache=None):
    """bg = abgeschlossene Kerzen (ts, o, h, l, c, v) -> dict(buy, sell, xl, xs, a_mf, a_wa, a_st, start)."""
    n = len(bg[0])
    w = w3_warm(p)
    zero = [0.0] * n
    a_mf = M._calc_one("g", bg, p, cache, "mf")[1] if p["use_mf"] else zero
    a_wa = M._calc_one("g", bg, p, cache, "wa")[1] if p["use_wa"] else zero
    a_st = _stoch_angle(bg, p, cache)[1] if p["use_st"] else zero
    act = [a_ for k_, a_ in (("mf", a_mf), ("wa", a_wa), ("st", a_st)) if k_ in _active(p)]
    d, xd = p["deg"], p["exit_deg"]
    long_c = [False] * n
    short_c = [False] * n
    xl = [False] * n
    xs = [False] * n
    for i in range(w, n):
        vals = [a_[i] for a_ in act]
        long_c[i] = all(v > d for v in vals)
        short_c[i] = all(v < -d for v in vals)
        xl[i] = any(v < xd for v in vals)              # ein (aktiver) Winkel ist (wieder) rot -> Long raus
        xs[i] = any(v >= -xd for v in vals)            # ein (aktiver) Winkel ist (wieder) gruen -> Short raus
    buy = [i > w and long_c[i] and not long_c[i - 1] for i in range(n)]
    sell = [i > w and short_c[i] and not short_c[i - 1] for i in range(n)]
    return {"buy": buy, "sell": sell, "xl": xl, "xs": xs, "a_mf": a_mf, "a_wa": a_wa, "a_st": a_st, "act": act, "start": min(w + 1, n)}


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("w3_")))


def _angles_txt(sg, p, i):
    return ", ".join(f"{_NAMES[k]} {sg['a_' + k][i]:.0f}°" for k in _active(p))


def _note_one(k, p):
    return {"mf": f"Moneyflow (Länge {p['len']}, Skalierung {p['scale']:g})",
            "wa": f"Wellenanker (wt1, Kanal {p['wa_n1']}, Durchschnitt {p['wa_n2']}, Signal {p['wa_sig']}, Skalierung {p['wa_scale']:g})",
            "st": f"Stochastic (%K {p['kl']}, Glättung {p['ks']})"}[k]


def _counts(p, n1):
    return w3_warm(p) + n1 + 5


async def w3_step(symbol):
    """Live (ca. jede Sekunde): SL gegen den Live-Preis, bei jeder neuen geschlossenen Kerze Einstieg/Ausstieg auswerten."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and M._on(cfg, "w3_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] Winkel 3 startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] Winkel 3 nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("w3_hb", 0.0) > 300:
            st["w3_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] Winkel 3 pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["w3_last_ts"] = None
        _CACHE.pop(symbol, None)
        return
    p = w3_params(cfg)
    rs = M._tfs(p["tf"])
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("w3_last_ts")
    cache = _CACHE.get(symbol)
    ft = st.setdefault("w3_ft", 0.0)
    g = cache["g"] if cache else None
    due = int(now // rs) * rs * 1000
    stale = g is None or g[0][-1] + rs * 1000 < due
    if stale and (g is None or now - ft >= 4):
        st["w3_ft"] = now
        gx = await M._fetch(symbol, cfg, p["tf"], _counts(p, 300))
        if gx and len(gx[4]) > w3_warm(p) + 3:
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
        sg = await asyncio.to_thread(w3_signals, g, p, None)
        cache = {"key": key, "g": g, "sg": sg}
        _CACHE[symbol] = cache
    sg = cache["sg"]
    if last is not None and ts[-1] <= last:
        if now - st.get("w3_hb", 0.0) > 300:
            st["w3_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Winkel 3 läuft ({p['tf']}): {_angles_txt(sg, p, -1)}, Position={st['position'] or 'flach'}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["w3_last_ts"] = ts[-1]
    if first:
        st["w3_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Winkel 3 gestartet ({p['tf']}, Schwelle ±{p['deg']:g}°, Ausstieg bei Farbwechsel): wartet auf das nächste Signal")
        return
    for i in new_idx:
        tri = "long" if sg["buy"][i] else "short" if sg["sell"][i] else None
        xl_i, xs_i = sg["xl"][i], sg["xs"][i]
        pos_ = st.get("position")
        if tri is None and not ((pos_ == "long" and xl_i) or (pos_ == "short" and xs_i)):      # Ausstiegs-Flags zaehlen nur fuer die offene Position
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        if tri is not None:
            G.debug_log(f"🧩 [{symbol}] Winkel 3: alle {len(_active(p))} Winkel {'über +' if tri == 'long' else 'unter -'}{p['deg']:g}° -> {tri.upper()} @ {px} ({_angles_txt(sg, p, i)})")
        await G._ea_signal(symbol, tri, xl_i, xs_i, px, min(a_[i] for a_ in sg["act"]), "Winkel 3")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
def _sim(bg, cfg, sg, start_i):
    G = _g()
    trades, counts = G._ea_simulate(tuple(bg[:5]), cfg, G._ea_params(cfg), (sg["buy"], sg["sell"], None, sg["xl"], sg["xs"], None, None), start_i, lambda d, px, i: [])
    return trades, counts


async def run_w3_backtest(symbol, cfg, days, exclude_top_n=1):
    G = _g()
    p = w3_params(cfg)
    mc = _mwc(cfg)
    bg, _b4, err, note0 = await M._load(symbol, mc, p, days)
    if err:
        return {"error": err}
    sg = await asyncio.to_thread(w3_signals, bg, p, None)
    if sg["start"] >= len(bg[4]) - 60:
        return {"error": "Zu wenig Kerzen: die Indikatoren sind im Zeitraum nicht eingelaufen. Mehr Tage wählen."}
    start_i = sg["start"]
    trades, counts = await asyncio.to_thread(_sim, bg, cfg, sg, start_i)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    ts = bg[0]
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": p["tf"], "requested_days": days, "actual_days_covered": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": len(bg[4]), "candle_cap": G.BACKTEST_MAX_CANDLES.get("green_block", 100_000), "cache_used": False,
        "note": f"{note0}WINKEL 3: Zeitrahmen {p['tf']}. Aktive Winkel: " + " + ".join(_note_one(k, p) for k in _active(p))
                + f"; Winkel über {p['lookback']} Kerzen, Skalierung {p['factor']:g}, Glättung {p['smooth']}. "
                f"LONG: alle {len(_active(p))} aktiven Winkel über +{p['deg']:g}°, SHORT: alle unter -{p['deg']:g}° (Einstieg zum Schlusskurs der Kerze, in der das zum ersten Mal der Fall ist). "
                f"Ausstieg: sobald ein Winkel die Farbe wechselt (Long: ein Winkel unter {p['exit_deg']:g}°, Short: ein Winkel ab -{p['exit_deg']:g}°), danach flat bis alle 3 wieder über der Schwelle liegen. "
                f"Richtung {p['direction']}. " + (f"Fester SL bei {p['sl_usd']:g} $ Verlust. " if p["sl_usd"] > 0 else "Kein fester SL. ")
                + f"{counts['long']} Long-/{counts['short']} Short-Einstiege. Die ersten {start_i} Kerzen sind Einlaufzeit und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"], "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard)
# ----------------------------------------------------------------------------
def _visual(ts, h, l, c, sg, start_i, cfg, p):
    """Positionen nachzeichnen: Einstieg, Ausstieg bei Farbwechsel, fester SL. -> (Boxen, Marker)"""
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    boxes, marks = [], []
    pos = None
    m = len(c)

    def close(i, px, txt):
        nonlocal pos
        pnl = (px - pos["e"]) * pos["d"]
        boxes.append({"t1": ts[pos["i"]] // 1000, "t2": ts[i] // 1000, "entry": pos["e"], "sl": pos["sl"], "tp": None, "tp2": None, "kind": pos["name"], "result": ""})
        marks.append({"time": ts[i] // 1000, "kind": "bk_tp" if pnl > 0 else "bk_sl", "dir": pos["name"], "price": px, "text": txt})
        pos = None

    for i in range(max(start_i, 1), m):
        if pos is not None and i > pos["i"]:
            if pos["sl"] is not None and ((l[i] <= pos["sl"]) if pos["d"] == 1 else (h[i] >= pos["sl"])):
                close(i, pos["sl"], "✕ SL")
            elif (sg["xl"][i] if pos["d"] == 1 else sg["xs"][i]) and not (sg["buy"][i] or sg["sell"][i]):
                close(i, c[i], "Winkel-Farbwechsel")
        if sg["buy"][i] or sg["sell"][i]:
            name = "long" if sg["buy"][i] else "short"
            ok = p["direction"] in ("both", name)
            if pos is None and ok:
                size = (margin * lev) / c[i]
                d1 = 1 if name == "long" else -1
                pos = {"name": name, "d": d1, "e": c[i], "i": i, "sl": (c[i] - d1 * p["sl_usd"] / size) if p["sl_usd"] > 0 else None}
                marks.append({"time": ts[i] // 1000, "kind": name, "price": c[i], "text": f"{'▲ LONG' if name == 'long' else '▼ SHORT'} {min(a_[i] for a_ in sg['act']) if name == 'long' else max(a_[i] for a_ in sg['act']):.0f}°"})
            elif pos is None:
                marks.append({"time": ts[i] // 1000, "kind": name, "price": c[i], "text": f"{'▲ LONG' if name == 'long' else '▼ SHORT'} ✕"})
    if pos is not None:
        boxes.append({"t1": ts[pos["i"]] // 1000, "t2": ts[m - 1] // 1000, "entry": pos["e"], "sl": pos["sl"], "tp": None, "tp2": None, "kind": pos["name"], "result": ""})
    return boxes, marks


async def w3_chart_payload(symbol, cfg, tf):
    if tf in M.TF_OPTS:
        cfg = dict(cfg, w3_resolution=tf)
    p = w3_params(cfg)
    bg = await M._fetch(symbol, cfg, p["tf"], _counts(p, 500 if p["tf"] in M.SEC_TF else 1000))
    if not bg or len(bg[4]) < w3_warm(p) + 5:
        return None
    sg = await asyncio.to_thread(w3_signals, bg, p, None)
    ts, o, h, l, c = bg[:5]
    m = len(c)
    boxes, marks = _visual(ts, h, l, c, sg, sg["start"], cfg, p)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    s0 = sg["start"]
    mn = [min(a_[i] for a_ in sg["act"]) for i in range(m)]
    mx = [max(a_[i] for a_ in sg["act"]) for i in range(m)]
    return {"lb_trades": [t_ for t_ in boxes if t_["t1"] >= t_first][-40:], "candles": candles,
            "wt1": [{"time": ts[i] // 1000, "value": round(mn[i], 3)} for i in range(s0, m)],      # kleinster der 3 Winkel (Long: muss über +Schwelle)
            "wt2": [{"time": ts[i] // 1000, "value": round(mx[i], 3)} for i in range(s0, m)],      # groesster der 3 Winkel (Short: muss unter -Schwelle)
            "markers": sorted(marks, key=lambda x_: x_["time"])[-300:], "levels": [], "boxes": [], "gb_lines": [],
            "entry_mode": "gb", "wt1v": round(mn[-1], 1), "wt2v": round(mx[-1], 1), "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo
# ----------------------------------------------------------------------------
def _apply(cfg, over):
    c2 = dict(cfg)
    for k, v in over.items():
        c2[W3_MC_PARAMS[k][0]] = v
    return c2


def _row(over, stt, tr, te):
    out = {W3_MC_PARAMS[k][0]: over.get(k) for k in W3_MC_PARAMS}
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
        p = w3_params(c2)
        sg = w3_signals(bg, p, calc_cache)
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


async def run_w3_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in W3_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = W3_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (Ausstiegs-Winkel und SL $ dürfen 0 sein)."}
            if k in ("len", "lookback", "smooth", "kl") and hi > 100:
                return {"error": "Länge / Winkel über X Kerzen / Glättung dürfen höchstens 100 sein."}
            if k in ("len", "kl") and lo < 2:
                return {"error": "Die Längen müssen mindestens 2 sein."}
            if k in ("deg", "exit_deg") and hi > 89:
                return {"error": "Winkel dürfen höchstens 89° sein."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = w3_params(cfg)
    wcfg = dict(cfg, w3_len=int(ranges["len"][1]) if "len" in ranges else bp["len"], w3_lookback=int(ranges["lookback"][1]) if "lookback" in ranges else bp["lookback"],
                w3_smooth=int(ranges["smooth"][1]) if "smooth" in ranges else bp["smooth"], w3_k_len=int(ranges["kl"][1]) if "kl" in ranges else bp["kl"])
    wp = w3_params(wcfg)
    bg, _b4, err, note = await M._load(symbol, _mwc(wcfg), wp, days)
    if err:
        return {"error": err}
    n = len(bg[4])
    if n > G.GB_MC_MAX_CANDLES:
        return {"error": f"Zu viele Kerzen ({n}) für den Test - kürzeren Zeitraum oder größeren Zeitrahmen wählen."}
    start_i = min(w3_warm(wp) + 1, n)
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n}, nötig ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen oder kleineren Zeitrahmen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = W3_MC_PARAMS[k][1], W3_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = W3_STEP.get(k, 10 ** -dec)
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
        "symbol": symbol, "resolution": bp["tf"], "exit_mode": "angle",
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [W3_MC_PARAMS[k][0] for k in W3_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }
