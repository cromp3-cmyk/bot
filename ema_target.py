"""
EMA TARGET - eigene Strategie (Port des Pine-Scripts "EMA 9/21 with Target Price [SS]" von Steversteves).
entry_mode "ema_target", Einstellungen et_*. Es steht nur das drin, was im Pine-Script steht.

Signal (nur bei Kerzenschluss, wie im Pine):
  LONG : EMA 9 kreuzt ueber EMA 21 (ta.crossover(ema9, ema21))
  SHORT: EMA 9 kreuzt unter EMA 21 (ta.crossover(ema21, ema9))

Target-Preise (genau wie im Pine, Rueckblick et_lookback Kerzen = 500, die laufende Kerze zaehlt mit):
  max_above      = hoechster Schluss, solange der Schluss ueber beiden EMAs lag (close >= ema9 und close >= ema21)
  crossover_avg  = Durchschnitt der Schlusskurse aller EMA-9-ueber-21-Kreuzungen
  max_below      = niedrigster Schluss, solange der Schluss unter beiden EMAs lag (close < ema9 und close <= ema21)
  crossunder_avg = Durchschnitt der Schlusskurse aller EMA-9-unter-21-Kreuzungen
  Bull:  dif = max_above - crossover_avg    -> Bull Target 1 = op + dif/2,  Bull Target 2 = op + dif
  Bear:  dif = crossunder_avg - max_below   -> Bear Target 1 = op - dif/2,  Bear Target 2 = op - dif
  op     = Open der Kreuzungskerze (Long). ACHTUNG Pine-Eigenheit: beim Short nimmt das Script ebenfalls open_a[0] - und open_a
           enthaelt nur die Opens der EMA-9-ueber-21-Kreuzungen, also das Open der LETZTEN Long-Kreuzung. et_bear_open = "script"
           (Standard) uebernimmt das genau so, "cross" nimmt stattdessen das Open der Short-Kreuzungskerze.

STANDARD (et_use_targets = false): Die Position laeuft von einer EMA-Kreuzung zur naechsten - Einstieg zum Schlusskurs der Kreuzungskerze,
Ausstieg und Drehen auf der Gegenkreuzung. Keine Targets, kein SL. Die Targets (Teilprofit) sind nur aktiv, wenn et_use_targets = true.

Positionsverwaltung kommt aus der gemeinsamen EMA-Winkel-Engine (greenblock._ea_signal / _ea_sl_tp):
  Einstieg zum Schlusskurs der Signalkerze, Gegensignal dreht die Position (et_exit = flip) oder nur Signal-Einstiege (signal).
  TP1/TP2 sind Teilprofite: bei Target 1 werden et_tp1_pct % verkauft, bei Target 2 der Rest. Es gibt - wie im Pine - keinen SL und
  kein Break-Even. Liegt ein Target nicht auf der Gewinnseite des Einstiegs, wird es uebersprungen.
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
        "lookback": max(1, min(900, int(_f(cfg, "et_lookback", 500)))),
        "tp1_pct": max(1.0, min(100.0, _f(cfg, "et_tp1_pct", 50))),
        "targets": str(cfg.get("et_use_targets", "false")).lower() in ("1", "true", "yes", "on"),
        "bear_open": "cross" if str(cfg.get("et_bear_open", "script")) == "cross" else "script",
    }


def et_warm(p):
    return 21 * 3 + 5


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


def et_series(c):
    """-> (ema9, ema21, up, dn). up = EMA 9 kreuzt ueber 21 auf dieser Kerze, dn = kreuzt darunter."""
    e9, e21 = _ema(c, 9), _ema(c, 21)
    n = len(c)
    up, dn = [False] * n, [False] * n
    for i in range(1, n):
        if None in (e9[i], e21[i], e9[i - 1], e21[i - 1]):
            continue
        up[i] = e9[i] > e21[i] and e9[i - 1] <= e21[i - 1]
        dn[i] = e21[i] > e9[i] and e21[i - 1] <= e9[i - 1]
    return e9, e21, up, dn


def et_targets(i, o, c, e9, e21, up, dn, p):
    """Targets fuer die Signalkerze i -> {"dir","op","t1","t2"} oder None (z.B. noch zu wenig Daten). Bildet die Pine-Schleife nach."""
    if not (up[i] or dn[i]):
        return None
    bull_a, bear_a, cover, cunder = [], [], [], []
    open_first = None
    for k in range(0, p["lookback"] + 1):
        j = i - k
        if j < 0:
            break
        if e9[j] is None or e21[j] is None:
            continue
        cj = c[j]
        if cj >= e9[j] and cj >= e21[j]:
            bull_a.append(cj)
        if up[j]:
            cover.append(cj)
            if open_first is None:
                open_first = o[j]
        if cj < e9[j] and cj <= e21[j]:
            bear_a.append(cj)
        if dn[j]:
            cunder.append(cj)
    if up[i]:
        if not bull_a or not cover or open_first is None:
            return None
        dif = max(bull_a) - sum(cover) / len(cover)
        op = open_first                     # = Open der aktuellen Kreuzungskerze (k = 0)
        return {"dir": "long", "op": op, "t1": op + dif / 2.0, "t2": op + dif}
    if not bear_a or not cunder:
        return None
    dif = sum(cunder) / len(cunder) - min(bear_a)
    op = o[i] if p["bear_open"] == "cross" else open_first      # Pine-Eigenheit: Open der letzten LONG-Kreuzung
    if op is None:
        return None
    return {"dir": "short", "op": op, "t1": op - dif / 2.0, "t2": op - dif}


def et_ladder(direction, entry, tgt, cfg):
    """Teil-TP-Leiter fuer die Engine -> [(Preis, Prozent), ...]. Nur Targets auf der Gewinnseite des Einstiegs; das letzte schliesst den Rest."""
    if not et_params(cfg)["targets"] or not tgt or tgt.get("dir") != direction:
        return []          # Standard: von EMA-Kreuzung zu EMA-Kreuzung (kein TP)
    sgn = 1 if direction == "long" else -1
    px = [x for x in (tgt["t1"], tgt["t2"]) if x is not None and (x - entry) * sgn > 0]
    if len(px) == 2 and (px[1] - px[0]) * sgn <= 0:
        px = [px[0]]
    if not px:
        return []
    p = et_params(cfg)
    if len(px) == 1:
        return [(px[0], 100.0)]
    return [(px[0], p["tp1_pct"]), (px[1], 100.0)]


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
    """Live (ca. jede Sekunde): TP gegen den Live-Preis; bei jeder neuen geschlossenen Kerze wird das Signal ausgewertet."""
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
        got = await _fetch(symbol, cfg, resolution, p["lookback"] + 300)
        st["et_fetch_t"] = now
        if got and len(got[4]) > et_warm(p) + 3:
            ts, o, c = got[0], got[1], got[4]
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], _et_key(cfg))
                if cache is None or cache.get("key") != key:
                    e9, e21, up, dn = await asyncio.to_thread(et_series, c)
                    cache = {"key": key, "ts": ts, "o": o, "c": c, "e9": e9, "e21": e21, "up": up, "dn": dn}
                    _ET_CACHE[symbol] = cache
    if cache is None:
        return
    ts, o, c = cache["ts"], cache["o"], cache["c"]
    if last is not None and ts[-1] <= last:
        if now - st.get("et_hb", 0.0) > 300:
            st["et_hb"] = now
            G.debug_log(f"🟢 [{symbol}] EMA Target läuft ({resolution}): Position={st['position'] or 'flach'}, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["et_last_ts"] = ts[-1]
    if first:
        st["et_hb"] = now
        G.debug_log(f"🟢 [{symbol}] EMA Target gestartet ({resolution}): wartet auf die nächste EMA 9/21-Kreuzung")
        return
    for i in new_idx:
        tri = "long" if cache["up"][i] else "short" if cache["dn"][i] else None
        if tri is None:
            continue
        tgt = et_targets(i, o, c, cache["e9"], cache["e21"], cache["up"], cache["dn"], p) if p["targets"] else None
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        if not p["targets"]:
            G.debug_log(f"🧩 [{symbol}] EMA Target: {tri.upper()}-Kreuzung @ {px} (Kreuzung zu Kreuzung, ohne Targets)")
        elif tgt:
            G.debug_log(f"🧩 [{symbol}] EMA Target: {tri.upper()}-Kreuzung @ {px} | op {round(tgt['op'], 6)} -> Target 1 {round(tgt['t1'], 6)}, Target 2 {round(tgt['t2'], 6)}")
        else:
            G.debug_log(f"🧩 [{symbol}] EMA Target: {tri.upper()}-Kreuzung @ {px} - keine Targets berechenbar (zu wenig Kerzen im Rückblick)")
        st["et_tgt"] = tgt
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
async def run_et_backtest(symbol, cfg, days, exclude_top_n=1):
    """Gleiche Regeln wie live: Signal bei Kerzenschluss, Einstieg zum Schlusskurs, Target-Leiter als Teilprofit, Gegensignal wechselt.
    TP wird intrabar ueber Hoch/Tief geprueft (ab der Kerze NACH dem Einstieg)."""
    G = _g()
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = _res(cfg)
    res_s = G._res_seconds(resolution)
    p = et_params(cfg)
    ep = G._ea_params(cfg)
    warm = et_warm(p) + p["lookback"]          # so viele Kerzen vorweg, dass schon der erste Trade den vollen Rueckblick hat
    want = int(min(max_candles, max(1, days * 86400 // res_s) + warm))
    sec_txt = ""
    if res_s < 60 and want > 20000:
        want = 20000
        sec_txt = f"Bei Sekunden-Zeitrahmen ist der Backtest auf {want} Kerzen (≈ {want * res_s / 86400:.1f} Tage) begrenzt. "
    got = await _fetch(symbol, cfg, resolution, want)
    if not got or len(got[4]) < warm + 50:
        return {"error": f"Zu wenig Kerzen erhalten (Quelle: Binance). Für den Rückblick von {p['lookback']} Kerzen werden mindestens {warm + 50} gebraucht."}
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    n = len(c)
    e9, e21, up, dn = await asyncio.to_thread(et_series, c)
    cache = {}

    def lv_fn(direction, price, i):
        if i not in cache:
            cache[i] = et_targets(i, o, c, e9, e21, up, dn, p)
        return et_ladder(direction, price, cache[i], cfg)

    sig = (up, dn, None, [False] * n, [False] * n, None, None)
    trades, counts = await asyncio.to_thread(G._ea_simulate, (ts, o, h, l, c), cfg, ep, sig, warm, lv_fn)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    no_tp = sum(1 for i in range(warm, n) if (up[i] or dn[i]) and not et_ladder("long" if up[i] else "short", c[i], et_targets(i, o, c, e9, e21, up, dn, p), cfg)) if p["targets"] else 0
    short_txt = sec_txt + (f"ACHTUNG: nur {n} von {want} gewünschten Kerzen erhalten. " if n < want * 0.95 else "")
    ex = "Gegensignal wechselt die Position" if ep["exit_mode"] == "flip" else "nur Signal-Einstiege, Ausstieg nur über die Targets"
    mode_txt = (f"Target 1 ({p['tp1_pct']:g} % Teilverkauf) und Target 2 (Rest) aus {p['lookback']} Kerzen Rückblick, Bear-Open: {'wie im Pine (Open der letzten Long-Kreuzung)' if p['bear_open'] == 'script' else 'Open der Short-Kreuzung'}. "
                f"Kein SL und kein Break-Even (wie im Pine). {{L}} Long-/{{S}} Short-Einstiege; bei {no_tp} Signalen lag kein Target auf der Gewinnseite "
                "(dann läuft die Position bis zum Gegensignal). TP intrabar über Hoch/Tief; liegen beide Targets in einer Kerze, werden beide gefüllt. "
                if p["targets"] else "Von EMA-Kreuzung zu EMA-Kreuzung: Einstieg zum Schlusskurs der Kreuzungskerze, Ausstieg und Drehen auf der Gegenkreuzung. Keine Targets, kein SL, kein Break-Even. {L} Long-/{S} Short-Einstiege. ")
    mode_txt = mode_txt.replace("{L}", str(counts["long"])).replace("{S}", str(counts["short"]))
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[warm]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}EMA TARGET: EMA 9/21-Kreuzung, Signal auf Kerzenschluss, Einstieg zum Schlusskurs, {ex}, Richtung {ep['direction']}. "
                f"{mode_txt}"
                "Die ersten ~" + str(warm) + " Kerzen sind Einlaufzeit und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }
