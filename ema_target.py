"""
EMA TARGET - eigene Strategie, entry_mode "ema_target", Einstellungen et_*.

Nur das:
  SIGNAL : Kreuzung zweier frei waehlbarer EMAs (schnelle et_fast, langsame et_slow), nur bei Kerzenschluss.
           schnelle kreuzt UEBER die langsame -> BUY (Long), schnelle kreuzt UNTER die langsame -> SELL (Short).
  EINSTIEG: zum Schlusskurs der Kreuzungskerze. Die Gegenkreuzung schliesst die Position und dreht sie.
  TP1    : Erreicht die Position et_tp1_usd $ Gewinn, werden et_tp1_pct % verkauft und der Stop-Loss des Rests geht auf den Einstieg
           (Break-Even). Der Rest laeuft bis zur Gegenkreuzung oder bis der Kurs auf den Einstieg zurueckkommt.
  Kein anderer SL, kein weiteres TP.

Positionsverwaltung und Backtest-Simulation kommen aus der gemeinsamen EMA-Winkel-Engine (greenblock._ea_signal / _ea_sl_tp / _ea_simulate).
"""
import time
import asyncio
import itertools
import random

GB = None
HALF_DAYS = 3        # max. Tage fuer halbe-Minuten-Zeitrahmen (1s-Daten)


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


def et_params(cfg):
    return {
        "fast": max(1, min(500, int(_f(cfg, "et_fast", 9)))),
        "slow": max(1, min(500, int(_f(cfg, "et_slow", 21)))),
        "tp1_usd": max(0.0, _f(cfg, "et_tp1_usd", 0)),
        "tp1_pct": max(1.0, min(100.0, _f(cfg, "et_tp1_pct", 50))),
    }


def et_warm(p):
    return max(p["fast"], p["slow"]) * 3 + 10


# ----------------------------------------------------------------------------
# Rechnung (rein)
# ----------------------------------------------------------------------------
def _ema(c, n):
    """ta.ema: alpha = 2/(n+1), Startwert = einfacher Schnitt der ersten n Kerzen."""
    m = len(c)
    out = [None] * m
    if m < n:
        return out
    e = sum(c[:n]) / n
    out[n - 1] = e
    a = 2.0 / (n + 1)
    for i in range(n, m):
        e = a * c[i] + (1 - a) * e
        out[i] = e
    return out


def et_series(c, fast, slow):
    """-> (ema_fast, ema_slow, buy, sell). buy = schnelle kreuzt auf dieser Kerze ueber die langsame, sell = darunter."""
    ef, es = _ema(c, fast), _ema(c, slow)
    n = len(c)
    buy, sell = [False] * n, [False] * n
    for i in range(1, n):
        if None in (ef[i], es[i], ef[i - 1], es[i - 1]):
            continue
        buy[i] = ef[i] > es[i] and ef[i - 1] <= es[i - 1]
        sell[i] = es[i] > ef[i] and es[i - 1] <= ef[i - 1]
    return ef, es, buy, sell


def et_ladder(direction, entry, size, cfg):
    """TP1 als Teilverkauf: Preis, bei dem die Position et_tp1_usd $ im Gewinn ist -> [(Preis, Prozent)] oder []."""
    p = et_params(cfg)
    if p["tp1_usd"] <= 0 or not size or size <= 0 or not entry:
        return []
    sgn = 1 if direction == "long" else -1
    return [(entry + sgn * p["tp1_usd"] / size, p["tp1_pct"])]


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
    r = cfg.get("et_resolution", "5m")
    return r if G._ea_res_ok(r) else "5m"


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_ET_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _et_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("et_")))


async def et_step(symbol):
    """Live (ca. jede Sekunde): TP1/SL gegen den Live-Preis; bei jeder neuen geschlossenen Kerze wird die EMA-Kreuzung ausgewertet."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and str(cfg.get("et_autostart", "true")).lower() in ("1", "true", "yes", "on"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] EMA Target startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] EMA Target nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("et_hb", 0.0) > 300:
            st["et_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] EMA Target pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["et_last_ts"] = None
        _ET_CACHE.pop(symbol, None)
        return
    p = et_params(cfg)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("et_last_ts")
    cache = _ET_CACHE.get(symbol)
    if cache is None or last is None or ((res_s <= 60 or (now % res_s) < 8) and now - st.get("et_fetch_t", 0.0) >= 4):
        got = await _fetch(symbol, cfg, resolution, et_warm(p) + (40 if (res_s > 60 and res_s % 60) else 300))
        st["et_fetch_t"] = now
        if got and len(got[4]) > et_warm(p) + 3:
            ts, c = got[0], got[4]
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], _et_key(cfg))
                if cache is None or cache.get("key") != key:
                    ef, es, buy, sell = await asyncio.to_thread(et_series, c, p["fast"], p["slow"])
                    cache = {"key": key, "ts": ts, "c": c, "buy": buy, "sell": sell}
                    _ET_CACHE[symbol] = cache
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    if last is not None and ts[-1] <= last:
        if now - st.get("et_hb", 0.0) > 300:
            st["et_hb"] = now
            G.debug_log(f"🟢 [{symbol}] EMA Target läuft ({resolution}, EMA {p['fast']}/{p['slow']}): Position={st['position'] or 'flach'}, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["et_last_ts"] = ts[-1]
    if first:
        st["et_hb"] = now
        G.debug_log(f"🟢 [{symbol}] EMA Target gestartet ({resolution}, EMA {p['fast']}/{p['slow']}): wartet auf die nächste Kreuzung")
        return
    for i in new_idx:
        tri = "long" if cache["buy"][i] else "short" if cache["sell"][i] else None
        if tri is None:
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        G.debug_log(f"🧩 [{symbol}] EMA Target: EMA {p['fast']} kreuzt {'über' if tri == 'long' else 'unter'} EMA {p['slow']} -> {'BUY' if tri == 'long' else 'SELL'} @ {px}")
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
async def run_et_backtest(symbol, cfg, days, exclude_top_n=1):
    """Gleiche Regeln wie live: Signal bei Kerzenschluss, Einstieg zum Schlusskurs, Gegenkreuzung dreht, TP1 (Teilverkauf) -> SL auf Einstieg.
    TP/SL werden intrabar ueber Hoch/Tief geprueft (ab der Kerze NACH dem Einstieg; bei beidem in einer Kerze zaehlt der SL zuerst)."""
    G = _g()
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    p = et_params(cfg)
    ep = G._ea_params(cfg)
    warm = et_warm(p)
    want = int(min(max_candles, max(1, days * 86400 // res_s) + warm))
    sec_txt = ""
    if res_s < 60 and want > 20000:
        want = 20000
        sec_txt = f"Bei Sekunden-Zeitrahmen ist der Backtest auf {want} Kerzen (≈ {want * res_s / 86400:.1f} Tage) begrenzt. "
    if res_s > 60 and res_s % 60:       # halbe Minuten kommen aus 1s-Kerzen -> begrenzt
        cap = int(HALF_DAYS * 86400 // res_s) + warm
        if want > cap:
            want = cap
            sec_txt = f"Bei halben Minuten ({resolution}) werden die Kerzen aus 1-Sekunden-Daten gebaut: der Backtest ist auf {HALF_DAYS} Tage begrenzt. "
    got = await _fetch(symbol, cfg, resolution, want)
    if not got or len(got[4]) < warm + 50:
        return {"error": f"Zu wenig Kerzen erhalten (Quelle: Binance). Für EMA {p['fast']}/{p['slow']} werden mindestens {warm + 50} gebraucht."}
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    n = len(c)
    ef, es, buy, sell = await asyncio.to_thread(et_series, c, p["fast"], p["slow"])
    margin, leverage = cfg["margin"], cfg["leverage"]

    def lv_fn(direction, price, i):
        return et_ladder(direction, price, (margin * leverage) / price, cfg)

    sig = (buy, sell, None, [False] * n, [False] * n, None, None)
    trades, counts = await asyncio.to_thread(G._ea_simulate, (ts, o, h, l, c), cfg, ep, sig, warm, lv_fn)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    short_txt = sec_txt + (f"ACHTUNG: nur {n} von {want} gewünschten Kerzen erhalten. " if n < want * 0.95 else "")
    tp_txt = (f"TP1 bei ${p['tp1_usd']:g} Gewinn ({p['tp1_pct']:g} % Teilverkauf), danach SL auf den Einstieg für den Rest" if p["tp1_usd"] > 0
              else "kein TP1 (Wert 0): Ausstieg nur über die Gegenkreuzung")
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[min(warm, n - 1)]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}EMA TARGET: BUY wenn EMA {p['fast']} über EMA {p['slow']} kreuzt, SELL bei Kreuzung nach unten (Kerzenschluss), Einstieg zum Schlusskurs, "
                f"Gegenkreuzung schließt und dreht, Richtung {ep['direction']}. {tp_txt}. Sonst kein SL. {counts['long']} Long-/{counts['short']} Short-Einstiege. "
                f"TP/SL intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst). Die ersten {warm} Kerzen sind Einlaufzeit der EMAs und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard): Kerzen + beide EMAs + BUY/SELL-Pfeile + je Trade Einstieg / TP1 / SL auf Einstieg
# ----------------------------------------------------------------------------
async def et_chart_payload(symbol, cfg, tf):
    p = et_params(cfg)
    _s = _g()._res_seconds(tf)
    got = await _fetch(symbol, cfg, tf, 250 if (_s > 60 and _s % 60) else 1000)     # halbe Minuten: aus 1s-Daten, daher weniger Kerzen
    if not got or len(got[4]) < et_warm(p) + 5:
        return None
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    m = len(c)
    ef, es, buy, sell = await asyncio.to_thread(et_series, c, p["fast"], p["slow"])
    direction = str(cfg.get("et_direction", "both"))
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    sig_idx = [i for i in range(m) if buy[i] or sell[i]]
    markers, trades_vis = [], []
    for k_, i in enumerate(sig_idx):
        dname = "long" if buy[i] else "short"
        d1 = 1 if dname == "long" else -1
        markers.append({"time": ts[i] // 1000, "kind": dname, "price": c[i], "text": "▲ BUY" if d1 == 1 else "▼ SELL"})
        if direction in ("long", "short") and dname != direction:
            continue
        entry = c[i]
        lad = et_ladder(dname, entry, (margin * lev) / entry, cfg)
        tp1 = lad[0][0] if lad else None
        nxt = sig_idx[k_ + 1] if k_ + 1 < len(sig_idx) else m - 1
        end, hit_j = nxt, None
        for j in range(i + 1, nxt + 1):
            if hit_j is None and tp1 is not None and ((h[j] >= tp1) if d1 == 1 else (l[j] <= tp1)):
                hit_j = j
                if lad[0][1] >= 99.5:      # ganze Position verkauft
                    end = j
                    break
                continue
            if hit_j is not None and ((l[j] <= entry) if d1 == 1 else (h[j] >= entry)):     # Rest auf dem Einstieg gestoppt
                end = j
                break
        trades_vis.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": entry if (hit_j is not None and lad[0][1] < 99.5) else None,
                           "tp": tp1, "tp2": None, "kind": dname, "result": ""})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    lb = [t_ for t_ in trades_vis if t_["t1"] >= t_first][-40:]
    lines = [{"key": "et_fast", "label": f"EMA {p['fast']}", "data": [{"time": ts[i] // 1000, "value": round(ef[i], 8)} for i in range(m) if ef[i] is not None]},
             {"key": "et_slow", "label": f"EMA {p['slow']}", "data": [{"time": ts[i] // 1000, "value": round(es[i], 8)} for i in range(m) if es[i] is not None]}]
    return {"lb_trades": lb, "candles": candles, "wt1": [], "wt2": [], "markers": markers[-300:], "levels": [], "boxes": [], "gb_lines": lines,
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo (Werte) + Zeiteinheiten
# ----------------------------------------------------------------------------
# key: (cfg-Name, Typ, Nachkommastellen, wirkt auf Signale?)
ET_MC_PARAMS = {
    "fast": ("et_fast", int, 0, True), "slow": ("et_slow", int, 0, True),
    "tp1_usd": ("et_tp1_usd", float, 2, False), "tp1_pct": ("et_tp1_pct", float, 0, False),
}
_ZERO_OK = ("tp1_usd",)


def _split(trades, split_ts, top_n):
    G = _g()
    stt = G.summarize_backtest_trades(trades, top_n)
    tr = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], top_n)
    te = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], top_n)
    return stt, tr, te


def _row(over, stt, tr, te):
    out = {ET_MC_PARAMS[k][0]: over.get(k) for k in ET_MC_PARAMS}
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _simulate(candles, cfg, series, start_i):
    """Eine Simulation mit fertigen Signalen (buy, sell) und den et_*-Werten aus cfg -> Trades."""
    G = _g()
    n = len(candles[4])
    margin, leverage = float(cfg["margin"]), float(cfg["leverage"])

    def lv_fn(direction, price, i):
        return et_ladder(direction, price, (margin * leverage) / price, cfg)

    sig = (series[0], series[1], None, [False] * n, [False] * n, None, None)
    trades, _cnt = G._ea_simulate(candles, cfg, G._ea_params(cfg), sig, start_i, lv_fn)
    return trades


def _mc_compute(candles, cfg, combos, start_i, top_n, deadline):
    G = _g()
    ts, c = candles[0], candles[4]
    n = len(c)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    cache = {}

    def run_one(over):
        c2 = dict(cfg)
        for k, v in over.items():
            c2[ET_MC_PARAMS[k][0]] = v
        p = et_params(c2)
        key = (p["fast"], p["slow"])
        if key not in cache:
            _ef, _es, b_, s_ = et_series(c, p["fast"], p["slow"])
            cache[key] = (b_, s_)
        trades = _simulate(candles, c2, cache[key], start_i)
        stt, tr, te = _split(trades, split_ts, top_n)
        return _row(over, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
        if len(cache) > 60:
            cache.clear()
    return out, run_one({})


async def run_et_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in ET_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = ET_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (TP1 $ darf 0 sein = aus)."}
            if k == "tp1_pct" and hi > 100:
                return {"error": "TP1 % darf höchstens 100 sein."}
            if k in ("fast", "slow") and hi > 500:
                return {"error": "EMA-Längen dürfen höchstens 500 sein."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = et_params(cfg)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    max_fast = ranges["fast"][1] if "fast" in ranges else bp["fast"]
    max_slow = ranges["slow"][1] if "slow" in ranges else bp["slow"]
    warm = max(max_fast, max_slow) * 3 + 10
    want = int(min(max_candles, max(1, days * 86400 // res_s) + warm))
    note = ""
    if res_s < 60:
        want = min(want, 5000)
    elif res_s % 60:
        cap = int(HALF_DAYS * 86400 // res_s) + warm
        if want > cap:
            want = cap
            note = f"Halbe Minuten ({resolution}) kommen aus 1-Sekunden-Daten: getestet werden höchstens {HALF_DAYS} Tage. "
    got = await _fetch(symbol, cfg, resolution, want)
    if not got:
        return {"error": "Keine Kerzen erhalten."}
    candles = tuple(got[:5])
    n = len(candles[4])
    if n > G.GB_MC_MAX_CANDLES:
        candles = tuple(x[-G.GB_MC_MAX_CANDLES:] for x in candles)
        note += f"Hinweis: aus Speichergründen wurden nur die jüngsten {G.GB_MC_MAX_CANDLES} von {n} Kerzen getestet. "
        n = G.GB_MC_MAX_CANDLES
    ts = candles[0]
    start_i = warm
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n} erhalten, nötig sind ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = ET_MC_PARAMS[k][1], ET_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = 10 ** -dec
            vals = [round(lo + i * step, dec) for i in range(int(round((hi - lo) / step)) + 1)] if dec > 0 else [float(x) for x in range(int(lo), int(hi) + 1)]
        axes[k] = vals
        space *= len(vals)
    base_dir = bp["fast"] < bp["slow"]

    def ok(over):
        f = over.get("fast", bp["fast"])
        sl = over.get("slow", bp["slow"])
        return f != sl and ((f < sl) == base_dir)       # schnelle bleibt schnell (sonst drehen sich Kauf und Verkauf um)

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
    if not combos:
        return {"error": "Keine gültige Kombination: die schnelle EMA muss kürzer bleiben als die langsame (Bereiche prüfen)."}
    deadline = time.time() + G.GB_MC_TIME_BUDGET
    results, baseline = await asyncio.to_thread(_mc_compute, candles, cfg, combos, start_i, exclude_top_n, deadline)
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
        "symbol": symbol, "resolution": resolution, "exit_mode": "flip",
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [ET_MC_PARAMS[k][0] for k in ET_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }


def _tf_one(c, res, res_s, cfg, window_start, split_ts, top_n):
    G = _g()
    p = et_params(cfg)
    ts = c[0]
    start_i = next((i for i, t in enumerate(ts) if t >= window_start), len(ts))
    if len(c[4]) < et_warm(p) + 20 or len(c[4]) - start_i < 20:
        return None
    _ef, _es, b_, s_ = et_series(c[4], p["fast"], p["slow"])
    trades = _simulate(tuple(c[:5]), cfg, (b_, s_), start_i)
    stt, tr, te = _split(trades, split_ts, top_n)
    dd = abs(stt["max_drawdown_usd"] or 0)
    return {"resolution": res, "minutes": round(res_s / 60, 2), "candles": len(c[4]) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
            "total_pnl_usd": stt["total_pnl_usd"], "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"],
            "max_drawdown_usd": stt["max_drawdown_usd"], "pnl_dd_ratio": round(stt["total_pnl_usd"] / dd, 2) if dd > 0 else None,
            "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"],
            "robust": 1 if (tr["total_pnl_usd"] > 0 and te["total_pnl_usd"] > 0 and te["trades"] >= 3) else 0}


async def run_et_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    """Gleiche Einstellungen (EMAs, TP1 ...) auf mehreren Zeiteinheiten im selben Zeitfenster. Ganze Minuten kommen aus 1m-Kerzen;
    sind halbe Minuten (90s, 150s ...) dabei, werden ALLE Zeiteinheiten aus 1-Sekunden-Kerzen gebaut (dann max. HALF_DAYS Tage)."""
    G = _g()
    tfs = []
    for r in (resolutions or []):
        r = str(r)
        if r in tfs or not G._ea_res_ok(r):
            continue
        s_ = G._res_seconds(r)
        if 60 <= s_ <= 3600:
            tfs.append(r)
    tfs.sort(key=G._res_seconds)
    if not tfs:
        return {"error": "Bitte mindestens eine Zeiteinheit auswählen."}
    p = et_params(cfg)
    secs = {r: G._res_seconds(r) for r in tfs}
    half = any(s_ % 60 for s_ in secs.values())
    eff_days = days
    note = "Alle Zeiteinheiten werden aus 1m-Kerzen gebildet und handeln im selben Fenster."
    if half:
        from hosskombi import _fetch_1s, _agg_vol
        eff_days = min(days, HALF_DAYS)
        now_ms = int(time.time() * 1000)
        d = await _fetch_1s(symbol, now_ms - int(eff_days * 86400_000), now_ms)
        if d is None or len(d[0]) < 5000:
            return {"error": "Zu wenig 1-Sekunden-Kerzen erhalten (Binance)."}
        base = d
        note = f"Halbe Minuten dabei: alle Zeiteinheiten werden aus 1-Sekunden-Kerzen gebildet, daher höchstens {HALF_DAYS} Tage (geladen: {round(eff_days, 1)})."

        def build(r):
            a = _agg_vol(base, secs[r])
            return tuple(x[1:-1] for x in a[:5])        # erste (evtl. unvollstaendige) und laufende Kerze weg
        t0, t1 = base[0][0], base[0][-1]
    else:
        max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
        eff_days = min(days, max(1, max_c // 1440))
        c1, err = await G._fetch_cached_mo7_backtest_candles(symbol, "1m", eff_days, max_c, market_type=cfg.get("binance_market_type", "spot"))
        if err:
            return {"error": err}
        if not c1 or len(c1[4]) < 500:
            return {"error": "Zu wenig 1m-Kerzen erhalten."}
        c1 = tuple(x[:-1] for x in c1[:5])

        def build(r):
            return tuple(G._agg_minutes(c1, int(round(secs[r] / 60)))[:5])
        t0, t1 = c1[0][0], c1[0][-1]
    warm_s = max(et_warm(p) * secs[r] for r in tfs)
    window_start = t0 + warm_s * 1000
    usable_days = (t1 - window_start) / 86_400_000
    if usable_days < (0.3 if half else 1):
        return {"error": f"Zu kurzer Zeitraum: auf der langsamsten Zeiteinheit werden ~{round(warm_s / 86400, 2)} Tage Einlaufzeit gebraucht. Mehr Tage wählen (bzw. kleinere EMAs / kürzere Zeiteinheiten)."}
    split_ts = window_start + (t1 - window_start) * (1 - G.GB_MC_TEST_FRACTION)
    deadline = time.time() + G.GB_TF_TIME_BUDGET
    rows, skipped = [], []
    for r in tfs:
        if time.time() > deadline:
            skipped.append(r)
            continue
        c = await asyncio.to_thread(build, r)
        row = await asyncio.to_thread(_tf_one, c, r, secs[r], cfg, window_start, split_ts, exclude_top_n)
        if row is None:
            skipped.append(r)
        else:
            row["current"] = 1 if r == cfg.get("et_resolution") else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note += f" EMA {p['fast']}/{p['slow']}" + (f", TP1 ${p['tp1_usd']:g} ({p['tp1_pct']:g} %)." if p["tp1_usd"] > 0 else ", kein TP1.")
    if eff_days < days:
        note += f" Hinweis: statt {days} nur {round(eff_days, 1)} Tage geladen."
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": "flip", "requested_days": days, "days_loaded": round((t1 - t0) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
            "note": note, "results": rows, "robust_count": sum(r["robust"] for r in rows)}
