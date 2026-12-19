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
        got = await _fetch(symbol, cfg, resolution, et_warm(p) + 300)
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
    got = await _fetch(symbol, cfg, tf, 1000)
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
