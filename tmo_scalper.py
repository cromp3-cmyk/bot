"""
TMO SCALPER - eigene Strategie, entry_mode "tmo_scalper", Einstellungen tm_*.
Nach dem Pine-Script "TMO Scalper" (L&L Capital, True Momentum Oscillator, Multi-Zeitrahmen).

Indikator (wie im Script):
  TMO je Zeitrahmen: data = Summe ueber i=1..Laenge-1 von (+1 wenn Close > Open[i], -1 wenn Close < Open[i]); EMA(data, Calc) -> EMA(.., Smooth) = Main -> EMA(Main, Smooth) = Signal.
  Angezeigt/verglichen wird 15 * Main / Laenge bzw. 15 * Signal / Laenge. Drei Zeitrahmen: TMO 1 (= Handelszeitrahmen), TMO 2, TMO 3.
Signale (bei Kerzenschluss):
  TMO 1 BUY : Main1 kreuzt ueber Signal1 UND Main2 > Signal2 (hoeherer Zeitrahmen gleich ausgerichtet). SELL: umgekehrt.
  TMO 2 BUY : Main2 kreuzt ueber Signal2 UND Main3 > Signal3.            SELL: umgekehrt.
  Optional "nur Extremwerte" (BUY nur unter der OS-Schwelle, SELL nur ueber der OB-Schwelle) und "nur das erste Signal zaehlt".
Handel (Wunsch des Nutzers, steht nicht im Script):
  - jedes BUY kauft (Aufstocken, bis max. Einstiege), jedes SELL verkauft ebenso,
  - das ERSTE Gegensignal schliesst die ganze Position und oeffnet die Gegenrichtung,
  - ab X $ Gewinn der Position (tm_be_usd) geht der SL auf den Einstieg (Durchschnittspreis),
  - optional fester SL in $ Verlust auf die ganze Position (tm_sl_usd, 0 = aus; gilt, bis der SL auf den Einstieg gegangen ist).
  Sonst kein TP.

Positionsverwaltung und Backtest-Simulation kommen aus der gemeinsamen EMA-Winkel-Engine (greenblock._ea_signal / _ea_sl_tp / _ea_simulate).
"""
import time
import asyncio
import bisect
import itertools
import random

GB = None
TF_OPTS = ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "10m", "12m", "15m", "20m", "30m", "45m", "1h", "2h", "3h", "4h"]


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


def _on(cfg, k, d="false"):
    return str(cfg.get(k, d)).lower() in ("1", "true", "yes", "on")


def _tf(cfg, k, d):
    v = str(cfg.get(k, d))
    return v if v in TF_OPTS else d


def _tfs(tf):
    """Sekunden eines Zeitrahmens wie '5m', '4h'."""
    return int(tf[:-1]) * (3600 if tf.endswith("h") else 60)


def tm_params(cfg):
    src = str(cfg.get("tm_src", "both")).lower()
    tf1 = _tf(cfg, "tm_resolution", "1m")
    return {
        "tf1": tf1, "tf2": _tf(cfg, "tm_tf2", "2m"), "tf3": _tf(cfg, "tm_tf3", "3m"),
        "tfc": _tf(cfg, "tm_chart_tf", tf1),       # Chart-Zeitrahmen = Raster, auf dem Signale ausgewertet und gehandelt wird (leer = wie TMO 1)
        "len": max(2, min(200, int(_f(cfg, "tm_len", 14)))), "calc": max(1, min(100, int(_f(cfg, "tm_calc", 5)))), "smooth": max(1, min(100, int(_f(cfg, "tm_smooth", 3)))),
        "ob": _f(cfg, "tm_ob", 9.0), "os": -abs(_f(cfg, "tm_os", -9.0)),
        "src": src if src in ("both", "tmo1", "tmo2") else "both",
        "ext1": _on(cfg, "tm_ext1"), "ext2": _on(cfg, "tm_ext2"), "first": _on(cfg, "tm_first"),
        "stack": _on(cfg, "tm_stack", "true"), "max_entries": max(1, min(50, int(_f(cfg, "tm_max_entries", 5)))),
        "be_usd": max(0.0, _f(cfg, "tm_be_usd", 0.0)), "sl_usd": max(0.0, _f(cfg, "tm_sl_usd", 0.0)),
    }


def tm_warm(p):
    """Einlaufzeit in Kerzen (je Zeitrahmen), bis die EMAs ausgeschwungen sind."""
    return p["len"] + 6 * (p["calc"] + 2 * p["smooth"]) + 30


# ----------------------------------------------------------------------------
# Rechnung (rein)
# ----------------------------------------------------------------------------
def _ema_first(x, n):
    """ta.ema ab der ersten Kerze (Startwert = erster Wert)."""
    a = 2.0 / (n + 1)
    out, e = [], None
    for v in x:
        e = v if e is None else a * v + (1 - a) * e
        out.append(e)
    return out


def tmo_calc(o, c, L, calc, smooth):
    """True Momentum Oscillator auf den Kerzen (o, c) -> (15*Main/L, 15*Signal/L). Schnell: sortiertes Fenster der letzten L-1 Opens."""
    m = len(c)
    data = [0] * m
    win = []
    bl, br = bisect.bisect_left, bisect.bisect_right
    for k in range(m):
        if win:
            data[k] = bl(win, c[k]) - (len(win) - br(win, c[k]))     # (# Opens unter dem Close) - (# Opens ueber dem Close)
        bisect.insort(win, o[k])
        j = k - L + 1
        if j >= 0:
            del win[bl(win, o[j])]
    e1 = _ema_first(data, calc)
    mn = _ema_first(e1, smooth)
    sg = _ema_first(mn, smooth)
    k15 = 15.0 / L
    return [x * k15 for x in mn], [x * k15 for x in sg]


def _calc(tag, b, p, cache):
    key = (tag, len(b[0]), b[0][0] if b[0] else 0, b[0][-1] if b[0] else 0, p["len"], p["calc"], p["smooth"])
    if cache is not None and key in cache:
        return cache[key]
    r = tmo_calc(b[1], b[4], p["len"], p["calc"], p["smooth"])
    if cache is not None:
        if len(cache) > 40:
            cache.clear()
        cache[key] = r
    return r


def tm_signals(b1, b2, b3, p, cache=None, bg=None):
    """b1 / b2 / b3 = Kerzen von TMO 1 / 2 / 3 (nur ABGESCHLOSSENE Kerzen), je (ts, o, h, l, c). bg = Kerzen des Chart-Zeitrahmens (Handelsraster, leer = b1).
    Wie in TradingView: Main/Signal jedes TMO werden auf die Chart-Kerzen gelegt (letzter abgeschlossener Wert), Kreuzungen werden von Chart-Kerze zu Chart-Kerze erkannt.
    -> dict(buy, sell, tag, m1, s1, m2, s2, m3, s3, gm1, gs1). tag = '1', '2' oder '12' (welcher TMO das Signal gibt)."""
    if bg is None:
        bg = b1
    ts1, ts2, ts3, tg = b1[0], b2[0], b3[0], bg[0]
    n = len(tg)
    m1, s1 = _calc("1", b1, p, cache)
    m2, s2 = _calc("2", b2, p, cache)
    m3, s3 = _calc("3", b3, p, cache)
    r1, r2, r3, rg = _tfs(p["tf1"]) * 1000, _tfs(p["tf2"]) * 1000, _tfs(p["tf3"]) * 1000, _tfs(p["tfc"]) * 1000
    e1 = [t + r1 for t in ts1]
    e2 = [t + r2 for t in ts2]
    e3 = [t + r3 for t in ts3]
    eg = [t + rg for t in tg]
    w = tm_warm(p)
    k1 = [bisect.bisect_right(e1, x) - 1 for x in eg]      # letzte abgeschlossene Kerze je TMO zum Schluss der Chart-Kerze
    k2 = [bisect.bisect_right(e2, x) - 1 for x in eg]
    k3 = [bisect.bisect_right(e3, x) - 1 for x in eg]
    rb, rs = [0] * n, [0] * n          # Bits: 1 = TMO 1, 2 = TMO 2
    for i in range(max(1, w), n):
        if p["src"] in ("both", "tmo1") and k1[i] >= w and k1[i - 1] >= 0 and k1[i] != k1[i - 1] and k2[i] >= w:
            a, b_ = k1[i], k1[i - 1]
            j = k2[i]
            if m1[a] > s1[a] and m1[b_] <= s1[b_] and m2[j] > s2[j] and (not p["ext1"] or m1[a] < p["os"]):
                rb[i] |= 1
            if s1[a] > m1[a] and s1[b_] <= m1[b_] and m2[j] < s2[j] and (not p["ext1"] or m1[a] > p["ob"]):
                rs[i] |= 1
        if p["src"] in ("both", "tmo2") and k2[i] >= w and k2[i - 1] >= 0 and k2[i] != k2[i - 1] and k3[i] >= w:
            a, b_ = k2[i], k2[i - 1]
            k = k3[i]
            if m2[a] > s2[a] and m2[b_] <= s2[b_] and m3[k] > s3[k] and (not p["ext2"] or m2[a] < p["os"]):
                rb[i] |= 2
            if s2[a] > m2[a] and s2[b_] <= m2[b_] and m3[k] < s3[k] and (not p["ext2"] or m2[a] > p["ob"]):
                rs[i] |= 2
    buy, sell, tag = [False] * n, [False] * n, [""] * n
    last = 0
    for i in range(n):
        b_, s_ = rb[i], rs[i]
        if b_ and s_:                 # BUY und SELL in derselben Kerze heben sich auf
            continue
        if b_ and p["first"] and last == 1:
            continue
        if s_ and p["first"] and last == -1:
            continue
        if b_:
            buy[i], tag[i], last = True, ("12" if b_ == 3 else str(b_)), 1
        elif s_:
            sell[i], tag[i], last = True, ("12" if s_ == 3 else str(s_)), -1
    gm1 = [m1[k] if k >= 0 else 0.0 for k in k1]
    gs1 = [s1[k] if k >= 0 else 0.0 for k in k1]
    return {"buy": buy, "sell": sell, "tag": tag, "m1": m1, "s1": s1, "m2": m2, "s2": s2, "m3": m3, "s3": s3, "gm1": gm1, "gs1": gs1}


def _aggc(c1, p):
    """1m-Kerzen -> Kerzen des Chart-Zeitrahmens (Handelsraster)."""
    G = _g()
    return tuple(G._agg_minutes(c1, _tfs(p["tfc"]) // 60)[:5])


def _agg3(c1, p):
    """1m-Kerzen (ts, o, h, l, c) -> Kerzen der drei Zeitrahmen (nur vollstaendige)."""
    G = _g()
    return tuple(tuple(G._agg_minutes(c1, _tfs(p[k]) // 60)[:5]) for k in ("tf1", "tf2", "tf3"))


# ----------------------------------------------------------------------------
# Kerzen holen (live / Chart)
# ----------------------------------------------------------------------------
def _counts(p, n1):
    """n1 = Anzahl Chart-Kerzen -> noetige Kerzen je (TMO 1, TMO 2, TMO 3, Chart)."""
    w = tm_warm(p)
    r1, r2, r3, rg = _tfs(p["tf1"]), _tfs(p["tf2"]), _tfs(p["tf3"]), _tfs(p["tfc"])
    return w + int(n1 * rg / r1) + 10, w + int(n1 * rg / r2) + 10, w + int(n1 * rg / r3) + 10, n1


async def _fetch3(symbol, cfg, p, n1):
    from ema_target import _fetch
    cn = _counts(p, n1)
    out = []
    for tf, n_ in zip((p["tf1"], p["tf2"], p["tf3"], p["tfc"]), cn):
        if len(out) == 3 and tf == p["tf1"]:
            out.append(out[0])
            break
        g = await _fetch(symbol, cfg, tf, n_)
        if not g or len(g[4]) < tm_warm(p) + 5:
            return None
        out.append(tuple(list(x) for x in g[:5]))
    return out


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_TM_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}
_CALC_CACHE = {}


def _tm_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("tm_")))


async def tm_step(symbol):
    """Live (ca. jede Sekunde): SL/Break-Even gegen den Live-Preis; bei jeder neuen geschlossenen Chart-Kerze werden die Signale ausgewertet."""
    from ema_target import _fetch
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and _on(cfg, "tm_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] TMO Scalper startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] TMO Scalper nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("tm_hb", 0.0) > 300:
            st["tm_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] TMO Scalper pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["tm_last_ts"] = None
        _TM_CACHE.pop(symbol, None)
        return
    p = tm_params(cfg)
    rs = [_tfs(p["tf1"]), _tfs(p["tf2"]), _tfs(p["tf3"]), _tfs(p["tfc"])]
    sep = p["tfc"] != p["tf1"]       # Chart-Zeitrahmen weicht von TMO 1 ab -> eigene Kerzen holen
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("tm_last_ts")
    cache = _TM_CACHE.get(symbol)
    ft = st.setdefault("tm_ft", [0.0, 0.0, 0.0, 0.0])
    if len(ft) < 4:
        ft.extend([0.0] * (4 - len(ft)))
    gots = list(cache["g"]) if cache else [None, None, None, None]
    w = tm_warm(p)
    cn = _counts(p, w + 300)
    tfl = (p["tf1"], p["tf2"], p["tf3"], p["tfc"])
    for idx in range(4 if sep else 3):
        g = gots[idx]
        due = int(now // rs[idx]) * rs[idx] * 1000          # bis hierher muss die letzte abgeschlossene Kerze reichen
        stale = g is None or g[0][-1] + rs[idx] * 1000 < due
        want = stale and (g is None or now - ft[idx] >= 4)
        if want:
            ft[idx] = now
            gx = await _fetch(symbol, cfg, tfl[idx], cn[idx])
            if gx and len(gx[4]) > w + 3:
                gots[idx] = tuple(list(x) for x in gx[:5])
    if not sep:
        gots[3] = gots[0]
    if any(g is None for g in gots):
        return
    ts1, c1 = gots[3][0], gots[3][4]
    age = (now * 1000 - ts1[-1]) / 1000
    plausible = price is None or not c1[-1] or abs(c1[-1] - price) / price * 100 <= 2.0
    if age > 300 + rs[3] or not plausible:
        return
    for idx in (0, 1, 2):        # hoehere Zeitrahmen muessen bis zur aktuellen Kerzengrenze reichen, sonst waere die Ausrichtung veraltet
        if gots[idx][0][-1] + rs[idx] * 1000 < int(now // rs[idx]) * rs[idx] * 1000:
            return
    key = (gots[0][0][-1], gots[1][0][-1], gots[2][0][-1], gots[3][0][-1], _tm_key(cfg))
    if cache is None or cache.get("key") != key:
        sg = await asyncio.to_thread(tm_signals, gots[0], gots[1], gots[2], p, _CALC_CACHE, gots[3])
        cache = {"key": key, "g": gots, "buy": sg["buy"], "sell": sg["sell"], "tag": sg["tag"]}
        _TM_CACHE[symbol] = cache
    ts, c = gots[3][0], gots[3][4]
    if last is not None and ts[-1] <= last:
        if now - st.get("tm_hb", 0.0) > 300:
            st["tm_hb"] = now
            G.debug_log(f"🟢 [{symbol}] TMO Scalper läuft (Chart {p['tfc']}, TMO {p['tf1']}/{p['tf2']}/{p['tf3']}): Position={st['position'] or 'flach'}, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["tm_last_ts"] = ts[-1]
    if first:
        st["tm_hb"] = now
        G.debug_log(f"🟢 [{symbol}] TMO Scalper gestartet (Chart {p['tfc']}, TMO 1 {p['tf1']}, TMO 2 {p['tf2']}, TMO 3 {p['tf3']}, Länge {p['len']}/{p['calc']}/{p['smooth']}): wartet auf das nächste Signal")
        return
    for i in new_idx:
        tri = "long" if cache["buy"][i] else "short" if cache["sell"][i] else None
        if tri is None:
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        tg = cache["tag"][i]
        G.debug_log(f"🧩 [{symbol}] TMO Scalper: TMO {tg} {'BUY' if tri == 'long' else 'SELL'} @ {px}")
        await G._ea_signal(symbol, tri, False, False, px, None, f"TMO {tg}")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
def _sim(c1b, cfg, sg, start_i):
    G = _g()
    n = len(c1b[4])
    trades, counts = G._ea_simulate(tuple(c1b[:5]), cfg, G._ea_params(cfg), (sg["buy"], sg["sell"], None, [False] * n, [False] * n, None, None), start_i, lambda d, px, i: [])
    return trades, counts


async def _load_1m(symbol, cfg, p, days):
    """1m-Kerzen fuer `days` Tage PLUS Einlaufzeit des langsamsten TMO. -> (c1, err, note, warm_days)"""
    G = _g()
    max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    w = tm_warm(p)
    warm_min = int(w * max(_tfs(p["tf1"]), _tfs(p["tf2"]), _tfs(p["tf3"]), _tfs(p["tfc"])) / 60) + 5
    want_days = days + warm_min / 1440.0
    c1, err = await G._fetch_cached_mo7_backtest_candles(symbol, "1m", want_days, max_c, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return None, err, "", warm_min / 1440.0
    if not c1 or len(c1[4]) < 800:
        return None, "Zu wenig 1m-Kerzen erhalten (Quelle: Binance).", "", warm_min / 1440.0
    note = ""
    if want_days * 1440 > max_c:
        note = f"Auf {max_c} 1m-Kerzen begrenzt (≈ {max_c / 1440:.0f} Tage inkl. Einlaufzeit). "
    return tuple(x[:-1] for x in c1[:5]), None, note, warm_min / 1440.0


async def run_tm_backtest(symbol, cfg, days, exclude_top_n=1):
    """Signale bei Kerzenschluss von TMO 1, Einstieg zum Schlusskurs, jedes weitere Signal in dieselbe Richtung stockt auf, das erste Gegensignal schliesst und dreht,
    ab tm_be_usd $ Gewinn SL auf den Einstieg (Durchschnitt, intrabar ueber Hoch/Tief)."""
    G = _g()
    p = tm_params(cfg)
    ep = G._ea_params(cfg)
    c1, err, note0, warm_days = await _load_1m(symbol, cfg, p, days)
    if err:
        return {"error": err}
    b1, b2, b3 = await asyncio.to_thread(_agg3, c1, p)
    bg = b1 if p["tfc"] == p["tf1"] else await asyncio.to_thread(_aggc, c1, p)
    w = tm_warm(p)
    if len(bg[4]) < w + 60 or len(b1[4]) < w + 5 or len(b2[4]) < w + 5 or len(b3[4]) < w + 5:
        return {"error": f"Zu wenig Kerzen für die Einlaufzeit der drei Zeitrahmen ({p['tf1']}/{p['tf2']}/{p['tf3']}, je ≥ {w} Kerzen). Mehr Tage wählen oder kleinere Zeitrahmen."}
    sg = await asyncio.to_thread(tm_signals, b1, b2, b3, p, None, bg)
    trades, counts = await asyncio.to_thread(_sim, bg, cfg, sg, w)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    n = len(bg[4])
    ts = bg[0]
    cover = round((ts[-1] - ts[w]) / 86_400_000, 1)
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": p["tfc"], "requested_days": days, "actual_days_covered": cover,
        "candles_processed": n, "candle_cap": G.BACKTEST_MAX_CANDLES.get("green_block", 100_000), "cache_used": False,
        "note": f"{note0}TMO SCALPER: Chart-Zeitrahmen {p['tfc']} (hier wird gehandelt), TMO 1 {p['tf1']}, TMO 2 {p['tf2']}, TMO 3 {p['tf3']}, Länge {p['len']}, Calc {p['calc']}, Smooth {p['smooth']}. "
                f"Signale: {'TMO 1 und TMO 2' if p['src'] == 'both' else 'nur TMO 1' if p['src'] == 'tmo1' else 'nur TMO 2'}"
                f"{', nur Extremwerte (BUY unter ' + format(p['os'], 'g') + ', SELL über ' + format(p['ob'], 'g') + ')' if (p['ext1'] or p['ext2']) else ''}"
                f"{', nur das erste Signal zählt' if p['first'] else ''}, Einstieg zum Schlusskurs der Chart-Kerze. "
                + (f"Jedes weitere Signal in dieselbe Richtung kauft nach (max. {p['max_entries']} Einstiege, Durchschnittspreis), " if p["stack"] else "Weitere Signale in dieselbe Richtung werden ignoriert, ")
                + f"das erste Gegensignal schließt alles und dreht, Richtung {ep['direction']}. "
                + (f"Fester SL bei {p['sl_usd']:g} $ Verlust der ganzen Position. " if p["sl_usd"] > 0 else "Kein fester SL. ")
                + (f"Ab {p['be_usd']:g} $ Gewinn der Position geht der SL auf den Einstieg. " if p["be_usd"] > 0 else "Kein SL auf Einstieg. ") + "Kein TP (Ausstieg nur über SL oder Gegensignal). "
                + f"{counts['long']} Long-/{counts['short']} Short-Einstiege (inkl. Nachkäufe). SL intrabar über Hoch/Tief. Die ersten {w} Kerzen (und je Zeitrahmen {w} Kerzen) sind Einlaufzeit und werden nicht gehandelt. "
                  "Höhere Zeitrahmen zählen erst, wenn ihre Kerze abgeschlossen ist.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard): Kerzen + BUY/SELL-Pfeile + Positionen (Einstieg / SL auf Einstieg) + TMO 1 im unteren Fenster
# ----------------------------------------------------------------------------
def _visual_positions(ts, o, h, l, c, buy, sell, p, margin, lev, start_i, marks=None):
    """Leichte Nachbildung der Engine nur fuer die Anzeige: Positionen mit Aufstocken, Dreh, festem SL und SL auf Einstieg -> Liste von Boxen."""
    sl_usd = p.get("sl_usd", 0.0)
    boxes, pos = [], None

    def sl0(d, avg, size):
        return (avg - (1 if d == "long" else -1) * sl_usd / size) if sl_usd > 0 else None

    n = len(c)

    def close(i, t_end):
        nonlocal pos
        boxes.append({"t1": pos["t1"], "t2": t_end, "entry": pos["avg"], "sl": pos["sl"], "tp": None, "tp2": None, "kind": pos["dir"], "result": ""})
        pos = None

    for i in range(max(start_i, 1), n):
        if pos is not None and pos["i0"] < i:
            d = pos["dir"]
            if pos["sl"] is not None and ((d == "long" and l[i] <= pos["sl"]) or (d == "short" and h[i] >= pos["sl"])):
                close(i, ts[i] // 1000)
            elif p["be_usd"] > 0 and not pos.get("be"):
                move = p["be_usd"] / pos["size"]
                if (d == "long" and h[i] - pos["avg"] >= move) or (d == "short" and pos["avg"] - l[i] >= move):
                    pos["sl"], pos["be"] = pos["avg"], True
        tri = None if (buy[i] and sell[i]) else "long" if buy[i] else "short" if sell[i] else None
        if tri is None:
            continue
        px = c[i]
        if pos is None:
            pos = {"dir": tri, "avg": px, "size": margin * lev / px, "n": 1, "i0": i, "t1": ts[i] // 1000, "sl": None}
            pos["sl"] = sl0(tri, px, pos["size"])
            if marks is not None:
                marks.append((i, tri, 1, "open"))
        elif pos["dir"] == tri:
            if marks is not None:
                marks.append((i, tri, pos["n"] + 1, "add" if (p["stack"] and pos["n"] < p["max_entries"]) else "skip"))
            if p["stack"] and pos["n"] < p["max_entries"]:
                add = margin * lev / px
                pos["avg"] = (pos["avg"] * pos["size"] + px * add) / (pos["size"] + add)
                pos["size"] += add
                pos["n"] += 1
                pos["sl"] = pos["avg"] if pos.get("be") else sl0(tri, pos["avg"], pos["size"])
        else:
            close(i, ts[i] // 1000)
            pos = {"dir": tri, "avg": px, "size": margin * lev / px, "n": 1, "i0": i, "t1": ts[i] // 1000, "sl": None}
            pos["sl"] = sl0(tri, px, pos["size"])
            if marks is not None:
                marks.append((i, tri, 1, "flip"))
    if pos is not None:
        boxes.append({"t1": pos["t1"], "t2": ts[-1] // 1000, "entry": pos["avg"], "sl": pos["sl"], "tp": None, "tp2": None, "kind": pos["dir"], "result": ""})
    return boxes


async def tm_chart_payload(symbol, cfg, tf):
    if tf in TF_OPTS:      # Kerzen-Auswahl oben links im Chart = Chart-Zeitrahmen (nur fuer die Ansicht)
        cfg = dict(cfg, tm_chart_tf=tf)
    p = tm_params(cfg)
    got = await _fetch3(symbol, cfg, p, 1000)
    if not got:
        return None
    b1, b2, b3, bg = got
    sg = await asyncio.to_thread(tm_signals, b1, b2, b3, p, None, bg)
    ts, o, h, l, c = bg
    m = len(c)
    w = tm_warm(p)
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    direction = str(cfg.get("tm_direction", "both"))
    buy = [x and direction in ("both", "long") for x in sg["buy"]]
    sell = [x and direction in ("both", "short") for x in sg["sell"]]
    marks = []
    boxes = _visual_positions(ts, o, h, l, c, buy, sell, p, margin, lev, w, marks)
    ADD = ["", "", "#facc15", "#fb923c", "#f472b6", "#a78bfa", "#38bdf8", "#2dd4bf", "#a3e635", "#e5e7eb"]      # Farbe je Nachkauf (2., 3., 4. ...)
    markers = []
    for i, d_, n_, act in marks:
        long_ = d_ == "long"
        base_ = f"{'▲ BUY' if long_ else '▼ SELL'} {sg['tag'][i]}"
        if act in ("open", "flip"):
            markers.append({"time": ts[i] // 1000, "kind": d_, "price": c[i], "text": base_ + (" ⟲" if act == "flip" else "")})
        elif act == "add":
            markers.append({"time": ts[i] // 1000, "kind": d_, "price": c[i], "color": ADD[min(n_, len(ADD) - 1)], "text": f"+{n_ - 1} {'BUY' if long_ else 'SELL'} {sg['tag'][i]}"})
        else:
            markers.append({"time": ts[i] // 1000, "kind": d_, "price": c[i], "color": "#6b7280", "text": f"✕ {'BUY' if long_ else 'SELL'} (max)" if p["stack"] else f"✕ {'BUY' if long_ else 'SELL'} (ignoriert)"})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    lb = [t_ for t_ in boxes if t_["t1"] >= t_first][-40:]
    wt1 = [{"time": ts[i] // 1000, "value": round(sg["gm1"][i], 4)} for i in range(w, m)]
    wt2 = [{"time": ts[i] // 1000, "value": round(sg["gs1"][i], 4)} for i in range(w, m)]
    return {"lb_trades": lb, "candles": candles, "wt1": wt1, "wt2": wt2, "markers": sorted(markers, key=lambda x_: x_["time"])[-300:], "levels": [], "boxes": [], "gb_lines": [],
            "entry_mode": "gb", "wt1v": round(sg["gm1"][-1], 2), "wt2v": round(sg["gs1"][-1], 2), "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo (Werte) + Zeitrahmen
# ----------------------------------------------------------------------------
# key: (cfg-Name, Typ, Nachkommastellen, wirkt auf Signale?)    (os: Betrag, wird als negative Schwelle gesetzt)
TM_MC_PARAMS = {
    "len": ("tm_len", int, 0, True), "calc": ("tm_calc", int, 0, True), "smooth": ("tm_smooth", int, 0, True),
    "ob": ("tm_ob", float, 1, True), "os": ("tm_os", float, 1, True),
    "be_usd": ("tm_be_usd", float, 2, False), "sl_usd": ("tm_sl_usd", float, 2, False), "max_entries": ("tm_max_entries", int, 0, False),
}
_ZERO_OK = ("be_usd", "sl_usd")


def _apply(cfg, over):
    c2 = dict(cfg)
    for k, v in over.items():
        c2[TM_MC_PARAMS[k][0]] = -abs(v) if k == "os" else v
    return c2


def _split(trades, split_ts, top_n):
    G = _g()
    stt = G.summarize_backtest_trades(trades, top_n)
    tr = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], top_n)
    te = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], top_n)
    return stt, tr, te


def _row(over, stt, tr, te):
    out = {TM_MC_PARAMS[k][0]: over.get(k) for k in TM_MC_PARAMS}
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _mc_compute(b1, b2, b3, bg, cfg, combos, start_i, top_n, deadline):
    G = _g()
    ts = bg[0]
    n = len(ts)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    cache, calc_cache = {}, {}

    def run_one(over):
        c2 = _apply(cfg, over)
        p = tm_params(c2)
        key = (p["len"], p["calc"], p["smooth"], p["ob"], p["os"])
        if key not in cache:
            cache[key] = tm_signals(b1, b2, b3, p, calc_cache, bg)
        trades, _cnt = _sim(bg, c2, cache[key], start_i)
        stt, tr, te = _split(trades, split_ts, top_n)
        return _row(over, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        out.append(run_one(over))
        if len(cache) > 40:
            cache.clear()
    return out, run_one({})


async def run_tm_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in TM_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = TM_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (Break-Even $ darf 0 sein = aus)."}
            if k in ("len", "calc", "smooth") and hi > 100:
                return {"error": "Länge / Calc / Smooth dürfen höchstens 100 sein."}
            if k == "len" and lo < 2:
                return {"error": "Die TMO-Länge muss mindestens 2 sein."}
            if k == "max_entries" and hi > 50:
                return {"error": "Max. Einstiege dürfen höchstens 50 sein."}
            if k == "max_entries" and not tm_params(cfg)["stack"]:
                return {"error": "Max. Einstiege lassen sich nur testen, wenn „Aufstocken“ eingeschaltet ist."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = tm_params(cfg)
    wp = dict(bp, len=int(ranges["len"][1]) if "len" in ranges else bp["len"], calc=int(ranges["calc"][1]) if "calc" in ranges else bp["calc"], smooth=int(ranges["smooth"][1]) if "smooth" in ranges else bp["smooth"])
    c1, err, note, _wd = await _load_1m(symbol, cfg, wp, days)
    if err:
        return {"error": err}
    b1, b2, b3 = await asyncio.to_thread(_agg3, c1, wp)
    bg = b1 if wp["tfc"] == wp["tf1"] else await asyncio.to_thread(_aggc, c1, wp)
    n = len(bg[4])
    if n > G.GB_MC_MAX_CANDLES:
        return {"error": f"Zu viele Kerzen ({n}) für den Test - kürzeren Zeitraum oder größeren TMO-1-Zeitrahmen wählen."}
    start_i = tm_warm(wp)
    if n < start_i + 300 or len(b2[4]) < start_i + 5 or len(b3[4]) < start_i + 5:
        return {"error": f"Zu wenig Kerzen: TMO 1 {n}, nötig ~{start_i} Einlaufzeit + 300 zum Testen (je Zeitrahmen ≥ {start_i + 5}). Mehr Tage wählen oder kleinere Zeitrahmen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = TM_MC_PARAMS[k][1], TM_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = 10 ** -dec
            vals = [round(lo + i * step, dec) for i in range(int(round((hi - lo) / step)) + 1)]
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
    results, baseline = await asyncio.to_thread(_mc_compute, b1, b2, b3, bg, cfg, combos, start_i, exclude_top_n, deadline)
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
        "symbol": symbol, "resolution": bp["tf1"], "exit_mode": "flip",
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1), "usable_days": round((ts[-1] - ts[start_i]) / 86_400_000, 1),
        "candles_processed": n, "min_reliable_trades": G.GB_MC_MIN_RELIABLE_TRADES,
        "combos_tested": len(results), "combos_requested": len(combos), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
        "varied": [TM_MC_PARAMS[k][0] for k in TM_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }


async def run_tm_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    """Gleiche Einstellungen mit verschiedenen TMO-1-Zeitrahmen (TMO 2 / TMO 3 bleiben wie eingestellt) im selben Zeitfenster."""
    G = _g()
    tfs = [r for r in TF_OPTS if r in [str(x) for x in (resolutions or [])]]
    if not tfs:
        return {"error": "Bitte mindestens einen Zeitrahmen für TMO 1 auswählen."}
    p = tm_params(cfg)
    wp = dict(p, tf1=max(tfs, key=_tfs), tfc=max(tfs, key=_tfs))
    c1, err, note, _wd = await _load_1m(symbol, cfg, wp, days)
    if err:
        return {"error": err}
    t0, t1 = c1[0][0], c1[0][-1]
    w = tm_warm(p)
    warm_s = w * max(max(_tfs(r) for r in tfs), _tfs(p["tf2"]), _tfs(p["tf3"]))
    window_start = t0 + warm_s * 1000
    usable_days = (t1 - window_start) / 86_400_000
    if usable_days < 1:
        return {"error": f"Zu kurzer Zeitraum: auf dem langsamsten Zeitrahmen werden ~{round(warm_s / 86400, 2)} Tage Einlaufzeit gebraucht. Mehr Tage wählen."}
    split_ts = window_start + (t1 - window_start) * (1 - G.GB_MC_TEST_FRACTION)
    deadline = time.time() + G.GB_TF_TIME_BUDGET
    rows, skipped = [], []

    def one(r):
        pr = dict(p, tf1=r, tfc=r)         # im Zeitrahmen-Test ist der Chart-Zeitrahmen = TMO 1
        b1, b2, b3 = _agg3(c1, pr)
        start_i = next((i for i, t in enumerate(b1[0]) if t >= window_start), len(b1[0]))
        if len(b1[4]) - start_i < 20 or len(b2[4]) < w + 5 or len(b3[4]) < w + 5:
            return None
        sg = tm_signals(b1, b2, b3, pr, None)
        trades, _c = _sim(b1, dict(cfg, tm_resolution=r), sg, max(start_i, w))
        stt, tr, te = _split(trades, split_ts, exclude_top_n)
        dd = abs(stt["max_drawdown_usd"] or 0)
        return {"resolution": r, "minutes": round(_tfs(r) / 60, 2), "candles": len(b1[4]) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
                "total_pnl_usd": stt["total_pnl_usd"], "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"],
                "max_drawdown_usd": stt["max_drawdown_usd"], "pnl_dd_ratio": round(stt["total_pnl_usd"] / dd, 2) if dd > 0 else None,
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"],
                "robust": 1 if (tr["total_pnl_usd"] > 0 and te["total_pnl_usd"] > 0 and te["trades"] >= 3) else 0}

    for r in tfs:
        if time.time() > deadline:
            skipped.append(r)
            continue
        row = await asyncio.to_thread(one, r)
        if row is None:
            skipped.append(r)
        else:
            row["current"] = 1 if r == p["tf1"] else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note += (f" TMO 2 = {p['tf2']}, TMO 3 = {p['tf3']}, Länge {p['len']}/{p['calc']}/{p['smooth']}. Alle Zeitrahmen werden aus 1m-Kerzen gebildet und handeln im selben Fenster.")
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": "flip", "requested_days": days, "days_loaded": round((t1 - t0) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
            "note": note.strip(), "results": rows, "robust_count": sum(r["robust"] for r in rows)}
