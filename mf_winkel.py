"""
MF WINKEL (Moneyflow Winkel) - eigene Strategie, entry_mode "mf_winkel", Einstellungen mw_*.
Nach dem Pine-Script "Moneyflow Winkel" (eigene Idee des Nutzers).

Indikator (wie im Script):
  Geldfluss: src = hlc3; up = SMA(src*Volumen wenn src steigt, sonst 0, Laenge); dn = SMA(src*Volumen wenn src faellt, sonst 0, Laenge);
             mfi = 100 - 100 / (1 + up/dn)  (dn = 0: 100, beide 0: 50);  m = EMA((mfi - 50) * Skalierung, 3)
  Winkel:    atr = RMA(|Aenderung von m|, 14);  steigung = (m - m[X]) / X / atr;  winkel = Grad(atan(steigung * Winkel-Skalierung));  geglaettet mit EMA(Glaettung)
  Optional "Geldfluss vom 4h-Chart": der ganze Indikator wird auf 4h-Kerzen gerechnet (es zaehlt die zuletzt ABGESCHLOSSENE 4h-Kerze).
Signale (bei Kerzenschluss, immer nur Wechsel Long -> Short -> Long):
  LONG : Winkel kreuzt nach oben ueber +Schwelle (z. B. 75 Grad) und die letzte Position war nicht Long.
  SHORT: Winkel kreuzt nach unten unter -Schwelle und die letzte Position war nicht Short.
Handel (Wunsch des Nutzers, steht nicht im Script):
  - das Signal eroeffnet die Richtung zum Schlusskurs, das Gegensignal schliesst und dreht (Wechsel Long <-> Short),
  - TP1 (Teilprofit): bei mw_tp1_usd $ Gewinn der Position werden mw_tp1_pct % verkauft, danach geht der SL des Rests auf den Einstieg
    (auf Wunsch um mw_be_plus_usd $ ins Plus als Puffer), der Rest laeuft bis zum Gegensignal,
  - optional fester SL in $ Verlust (mw_sl_usd, gilt bis TP1).

Positionsverwaltung und Backtest-Simulation kommen aus der gemeinsamen EMA-Winkel-Engine (greenblock._ea_signal / _ea_sl_tp / _ea_simulate).
"""
import time
import math
import asyncio
import bisect
import itertools
import random

GB = None
SEC_TF = ["5s", "10s", "15s", "30s", "45s"]       # Sekunden-Zeitrahmen (aus 1s-Kerzen von Binance-Spot gebaut)
TF_OPTS = SEC_TF + ["1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "10m", "12m", "15m", "20m", "30m", "45m", "1h", "2h", "3h", "4h"]
H4 = 4 * 3600
SEC_DAYS = 3         # max. Backtest-Tage bei Sekunden-Zeitrahmen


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
    return int(tf[:-1]) * (3600 if tf.endswith("h") else 1 if tf.endswith("s") else 60)


def mw_params(cfg):
    return {
        "tf": _tf(cfg, "mw_resolution", "5m"),
        "src": (str(cfg.get("mw_source", "mf")) if str(cfg.get("mw_source", "mf")) in ("mf", "wa", "both") else "mf"),
        "wa_n1": max(1, min(200, int(_f(cfg, "mw_wa_n1", 10)))), "wa_n2": max(1, min(200, int(_f(cfg, "mw_wa_n2", 21)))),
        "wa_sig": max(1, min(100, int(_f(cfg, "mw_wa_sig", 4)))), "wa_scale": max(0.01, _f(cfg, "mw_wa_scale", 1.35)),
        "wa_line": ("wt1" if str(cfg.get("mw_wa_line", "wt2")) == "wt1" else "wt2"),
        "len": max(2, min(200, int(_f(cfg, "mw_len", 14)))),
        "scale": max(0.1, _f(cfg, "mw_scale", 1.2)),
        "h4": _on(cfg, "mw_4h", "false"),
        "lookback": max(1, min(100, int(_f(cfg, "mw_lookback", 3)))),
        "factor": max(0.1, _f(cfg, "mw_factor", 2.0)),
        "smooth": max(1, min(100, int(_f(cfg, "mw_smooth", 5)))),
        "deg": max(1.0, min(89.0, _f(cfg, "mw_deg", 75.0))),
        "tp1_usd": max(0.0, _f(cfg, "mw_tp1_usd", 0.0)),
        "tp1_pct": max(1.0, min(100.0, _f(cfg, "mw_tp1_pct", 50.0))),
        "be_plus": max(0.0, _f(cfg, "mw_be_plus_usd", 0.0)),
        "sl_usd": max(0.0, _f(cfg, "mw_sl_usd", 0.0)),
    }


def _src_txt(p):
    wa = f"Wellenanker-Welle {p['wa_line']} (Kanal {p['wa_n1']}, Durchschnitt {p['wa_n2']}, Signal {p['wa_sig']}, Skalierung {p['wa_scale']:g})"
    return {"mf": "Geldfluss", "wa": wa, "both": "Geldfluss UND " + wa + " (beide Winkel müssen über der Schwelle liegen, es zählt der kleinere)"}[p["src"]]


def mw_ladder(direction, entry, size, cfg):
    """TP1 als Teilverkauf: Preis, bei dem die Position mw_tp1_usd $ im Gewinn ist -> [(Preis, Prozent)] oder []."""
    p = mw_params(cfg)
    if p["tp1_usd"] <= 0 or not size or size <= 0 or not entry:
        return []
    sgn = 1 if direction == "long" else -1
    return [(entry + sgn * p["tp1_usd"] / size, p["tp1_pct"])]


def _sl_after_tp1(d1, entry, tp1, p):
    """SL nach TP1: Einstieg, auf Wunsch um be_plus $ ins Plus (gleiche Rechnung wie TP1 $, max. 90 % von TP1 $)."""
    if not p["be_plus"] or not p["tp1_usd"] or tp1 is None:
        return entry
    x = min(p["be_plus"], 0.9 * p["tp1_usd"])
    return entry + (1 if d1 == 1 else -1) * abs(tp1 - entry) * x / p["tp1_usd"]


def mw_warm(p):
    """Kerzen Einlaufzeit (Geldfluss-SMA, ATR-RMA 14, Glaettung)."""
    w_mf = p["len"] + 110 + p["lookback"] + 6 * p["smooth"]
    w_wa = p["wa_n1"] * 2 + p["wa_n2"] * 3 + p["wa_sig"] + 5 + 14 + 110 + p["lookback"] + 6 * p["smooth"]
    return w_mf if p.get("src", "mf") == "mf" else w_wa if p["src"] == "wa" else max(w_mf, w_wa)


# ----------------------------------------------------------------------------
# Indikator
# ----------------------------------------------------------------------------
def _m_series(h, l, c, v, L, scale):
    """Geldfluss m (EMA 3 von (mfi-50)*Skalierung); gueltig ab Index L-1, davor 0.0."""
    n = len(c)
    src = [(h[i] + l[i] + c[i]) / 3.0 for i in range(n)]
    up, dn = [0.0] * n, [0.0] * n
    for i in range(1, n):
        ch = src[i] - src[i - 1]
        if ch > 0:
            up[i] = src[i] * v[i]
        elif ch < 0:
            dn[i] = src[i] * v[i]
    m = [0.0] * n
    su = sd = 0.0
    prev = None
    for i in range(n):
        su += up[i]
        sd += dn[i]
        if i >= L:
            su -= up[i - L]
            sd -= dn[i - L]
        if i < L - 1:
            continue
        upv, dnv = su / L, sd / L
        mfi = (50.0 if upv == 0 else 100.0) if dnv == 0 else 100.0 - 100.0 / (1.0 + upv / dnv)
        x = (mfi - 50.0) * scale
        prev = x if prev is None else 0.5 * x + 0.5 * prev
        m[i] = prev
    return m


def _atr_series(m, L):
    """RMA(|Aenderung von m|, 14); gueltig ab Index L+13."""
    n = len(m)
    a = [0.0] * n
    first = L + 13
    if n <= first:
        return a, first
    a[first] = sum(abs(m[i] - m[i - 1]) for i in range(L, first + 1)) / 14.0
    for i in range(first + 1, n):
        a[i] = (abs(m[i] - m[i - 1]) + 13.0 * a[i - 1]) / 14.0
    return a, first


def _w_series(m, atr, first, L, lb, factor):
    n = len(m)
    w = [0.0] * n
    for i in range(first, n):
        if atr[i] > 0 and i - lb >= L - 1:
            w[i] = math.degrees(math.atan((m[i] - m[i - lb]) / lb / atr[i] * factor))
    return w


def _calc_one(tag, cs, p, cache, kind):
    """Geldfluss ("mf") bzw. Wellenanker-Welle ("wa") m und geglaetteter Winkel wg fuer Kerzen cs = (ts, o, h, l, c, v).
    Teilergebnisse werden fuer den Monte Carlo zwischengespeichert."""
    lb, fa, sm = p["lookback"], p["factor"], p["smooth"]
    if kind == "mf":
        L, sc = p["len"], p["scale"]
        kp = ("mf", L, sc)
    else:
        L, sc = 1, 0          # die Welle ist ab der 1. Kerze definiert -> ATR-RMA startet wie in Pine bei Kerze 14; die Einlaufzeit steckt in mw_warm
        kp = ("wa", p["wa_n1"], p["wa_n2"], p["wa_sig"], p["wa_scale"], p["wa_line"])
    k1 = (tag, "m") + kp
    if cache is not None and k1 in cache:
        m = cache[k1]
    else:
        if kind == "mf":
            m = _m_series(cs[2], cs[3], cs[4], cs[5], L, sc)
        else:
            m = _g()._wt_series(list(cs[4]), {"wf_n1": p["wa_n1"], "wf_n2": p["wa_n2"], "wf_sig": p["wa_sig"], "wf_scale": p["wa_scale"], "wf_line": p["wa_line"]})
        if cache is not None:
            cache[k1] = m
    k2 = (tag, "a") + kp
    if cache is not None and k2 in cache:
        atr, first = cache[k2]
    else:
        atr, first = _atr_series(m, L)
        if cache is not None:
            cache[k2] = (atr, first)
    k3 = (tag, "w") + kp + (lb, fa)
    if cache is not None and k3 in cache:
        w = cache[k3]
    else:
        w = _w_series(m, atr, first, L, lb, fa)
        if cache is not None:
            cache[k3] = w
    k4 = (tag, "g") + kp + (lb, fa, sm)
    if cache is not None and k4 in cache:
        wg = cache[k4]
    else:
        al = 2.0 / (sm + 1.0)
        wg, prev = [0.0] * len(w), None
        for i, x in enumerate(w):
            prev = x if prev is None else al * x + (1 - al) * prev
            wg[i] = prev
        if cache is not None:
            cache[k4] = wg
    return m, wg


def _calc(tag, cs, p, cache):
    """Quelle des Winkels: Geldfluss ("mf"), Wellenanker ("wa") oder beide ("both": beide Winkel muessen in dieselbe Richtung zeigen,
    es zaehlt der kleinere Betrag - die Schwelle wird also nur ueberschritten, wenn BEIDE darueber liegen). -> (m fuer die Anzeige, Winkel)"""
    src = p.get("src", "mf")
    if src == "mf":
        return _calc_one(tag, cs, p, cache, "mf")
    if src == "wa":
        return _calc_one(tag, cs, p, cache, "wa")
    m, a = _calc_one(tag, cs, p, cache, "mf")
    _, b = _calc_one(tag, cs, p, cache, "wa")
    comb = [(min(x, y) if (x > 0 and y > 0) else max(x, y) if (x < 0 and y < 0) else 0.0) for x, y in zip(a, b)]
    return m, comb


def mw_signals(bg, b4, p, cache=None):
    """bg = Chart-Kerzen (ts, o, h, l, c, v) (nur abgeschlossene), b4 = 4h-Kerzen (nur bei 'Geldfluss vom 4h-Chart').
    -> dict(buy, sell, wink, mf, start). start = erste Kerze, ab der der Indikator eingelaufen ist."""
    tg = bg[0]
    n = len(tg)
    w = mw_warm(p)
    if p["h4"]:
        if b4 is None:
            return None
        m4, w4 = _calc("4", b4, p, cache)
        e4 = [t + H4 * 1000 for t in b4[0]]
        rg = _tfs(p["tf"]) * 1000
        ks = [bisect.bisect_right(e4, t + rg) - 1 for t in tg]
        wk = [w4[k] if k >= 0 else 0.0 for k in ks]
        mf = [m4[k] if k >= 0 else 0.0 for k in ks]
        valid = [k >= w for k in ks]
    else:
        m, wk = _calc("g", bg, p, cache)
        mf = m
        valid = [i >= w for i in range(n)]
    buy, sell = [False] * n, [False] * n
    d = p["deg"]
    pos = 0
    start = next((i for i in range(n) if valid[i]), n)
    for i in range(1, n):
        if not (valid[i] and valid[i - 1]):
            continue
        up = wk[i] > d and wk[i - 1] <= d
        dn = wk[i] < -d and wk[i - 1] >= -d
        if up and pos != 1:
            pos = 1
            buy[i] = True
        if dn and pos != -1:
            pos = -1
            sell[i] = True
    return {"buy": buy, "sell": sell, "wink": wk, "mf": mf, "start": start}


# ----------------------------------------------------------------------------
# Kerzen holen (live / Chart)
# ----------------------------------------------------------------------------
async def _fetch(symbol, cfg, tf, n):
    """n abgeschlossene Kerzen MIT Volumen -> (ts, o, h, l, c, v) als Listen."""
    from hosskombi import hk_fetch_vol
    rs = _tfs(tf)
    lv = await hk_fetch_vol(symbol, tf, n, rs, cfg.get("binance_market_type", "spot"))
    if not lv or len(lv) < 6:
        return None
    return tuple(list(x)[:-1] for x in lv[:6])        # laufende Kerze entfernen


def _counts(p, n1):
    """n1 Chart-Kerzen -> noetige Kerzen (Chart, 4h)."""
    w = mw_warm(p)
    return w + n1 + 5, w + int(n1 * _tfs(p["tf"]) / H4) + 10


# ----------------------------------------------------------------------------
# Live
# ----------------------------------------------------------------------------
_MW_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _mw_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("mw_")))


async def mw_step(symbol):
    """Live (ca. jede Sekunde): bei jeder neuen geschlossenen Chart-Kerze werden die Signale ausgewertet."""
    G = _g()
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and _on(cfg, "mw_autostart", "true"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] MF Winkel startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] MF Winkel nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("mw_hb", 0.0) > 300:
            st["mw_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] MF Winkel pausiert (Bot nicht gestartet) - Stop und dann Start drücken")
        st["mw_last_ts"] = None
        _MW_CACHE.pop(symbol, None)
        return
    p = mw_params(cfg)
    rs = [_tfs(p["tf"]), H4]
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("mw_last_ts")
    cache = _MW_CACHE.get(symbol)
    ft = st.setdefault("mw_ft", [0.0, 0.0])
    gots = list(cache["g"]) if cache else [None, None]
    cn = _counts(p, 300)
    w = mw_warm(p)
    for idx in range(2 if p["h4"] else 1):
        g = gots[idx]
        due = int(now // rs[idx]) * rs[idx] * 1000
        stale = g is None or g[0][-1] + rs[idx] * 1000 < due
        want = stale and (g is None or now - ft[idx] >= 4)
        if want:
            ft[idx] = now
            gx = await _fetch(symbol, cfg, p["tf"] if idx == 0 else "4h", cn[idx])
            if gx and len(gx[4]) > w + 3:
                gots[idx] = gx
    if gots[0] is None or (p["h4"] and gots[1] is None):
        return
    ts, c = gots[0][0], gots[0][4]
    age = (now * 1000 - ts[-1]) / 1000 - rs[0]          # Sekunden seit Schluss der letzten geschlossenen Kerze
    plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
    if age > 300 + rs[0] or not plausible:
        return
    if p["h4"] and gots[1][0][-1] + H4 * 1000 < int(now // H4) * H4 * 1000:        # 4h-Kerzen muessen aktuell sein
        return
    key = (gots[0][0][-1], gots[1][0][-1] if p["h4"] else 0, _mw_key(cfg))
    if cache is None or cache.get("key") != key:
        sg = await asyncio.to_thread(mw_signals, gots[0], gots[1] if p["h4"] else None, p, None)
        if sg is None:
            return
        cache = {"key": key, "g": gots, "sg": sg}
        _MW_CACHE[symbol] = cache
    sg = cache["sg"]
    if last is not None and ts[-1] <= last:
        if now - st.get("mw_hb", 0.0) > 300:
            st["mw_hb"] = now
            G.debug_log(f"🟢 [{symbol}] MF Winkel läuft ({p['tf']}{', Geldfluss 4h' if p['h4'] else ''}): Winkel={round(sg['wink'][-1], 1)}°, Position={st['position'] or 'flach'}, Preis={price}")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["mw_last_ts"] = ts[-1]
    if first:
        st["mw_hb"] = now
        G.debug_log(f"🟢 [{symbol}] MF Winkel gestartet ({p['tf']}, Quelle {p['src']}, {'4h' if p['h4'] else 'Chart'}, Länge {p['len']}, Schwelle {p['deg']:g}°): wartet auf das nächste Signal")
        return
    for i in new_idx:
        tri = "long" if sg["buy"][i] else "short" if sg["sell"][i] else None
        if tri is None:
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        G.debug_log(f"🧩 [{symbol}] MF Winkel: {'LONG' if tri == 'long' else 'SHORT'} @ {px} (Winkel {round(sg['wink'][i], 1)}°)")
        await G._ea_signal(symbol, tri, False, False, px, sg["wink"][i], "MF Winkel")


# ----------------------------------------------------------------------------
# Backtest
# ----------------------------------------------------------------------------
def _sim(bg, cfg, sg, start_i):
    G = _g()
    n = len(bg[4])
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    trades, counts = G._ea_simulate(tuple(bg[:5]), cfg, G._ea_params(cfg), (sg["buy"], sg["sell"], None, [False] * n, [False] * n, None, None), start_i,
                                    lambda d, px, i: mw_ladder(d, px, (margin * lev) / px, cfg))
    return trades, counts


async def _load(symbol, cfg, p, days):
    """Chart-Kerzen mit Volumen fuer `days` Tage PLUS Einlaufzeit (und bei 4h-Geldfluss die 4h-Kerzen). -> (bg, b4, err, note)"""
    from hosskombi import hk_fetch_vol
    G = _g()
    max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    rs = _tfs(p["tf"])
    mk = cfg.get("binance_market_type", "spot")
    w = mw_warm(p)
    note = ""
    if p["tf"] in SEC_TF and p["h4"]:
        return None, None, "Der 4h-Geldfluss geht nicht mit Sekunden-Zeitrahmen (die 4h-Einlaufzeit wäre mehr als 3 Tage). Bitte 4h-Geldfluss ausschalten.", ""
    if p["tf"] in SEC_TF and days > SEC_DAYS:
        days = SEC_DAYS
        note = f"Bei Sekunden-Zeitrahmen ({p['tf']}) auf {SEC_DAYS} Tage begrenzt (1-Sekunden-Daten von Binance-Spot, sehr viele Daten). "
    want = int(days * 86400 / rs) + w + 5
    if want > max_c:
        want = max_c
        note += f"Auf {max_c} Kerzen begrenzt (≈ {max_c * rs / 86400:.0f} Tage inkl. Einlaufzeit). "
    vd = await hk_fetch_vol(symbol, p["tf"], want, rs, mk)
    if not vd:
        return None, None, "Keine Kerzen mit Volumen erhalten (MF Winkel braucht Volumen, Quelle: Binance).", ""
    bg = tuple(list(x)[:-1] for x in vd[:6])
    if len(bg[4]) < w + 60:
        return None, None, f"Zu wenig Kerzen für die Einlaufzeit (nötig ≥ {w + 60}, erhalten {len(bg[4])}). Mehr Tage oder einen kleineren Zeitrahmen wählen.", ""
    if len(bg[4]) < want * 0.95:
        note += f"ACHTUNG: nur {len(bg[4])} von {want} gewünschten Kerzen erhalten. "
    b4 = None
    if p["h4"]:
        n4 = int((bg[0][-1] - bg[0][0]) / (H4 * 1000)) + w + 8
        v4 = await hk_fetch_vol(symbol, "4h", n4, H4, mk)
        if not v4:
            return None, None, "Keine 4h-Kerzen mit Volumen erhalten.", ""
        b4 = tuple(list(x)[:-1] for x in v4[:6])
    return bg, b4, None, note


async def run_mw_backtest(symbol, cfg, days, exclude_top_n=1):
    """Signal bei Kerzenschluss, Einstieg zum Schlusskurs, das Gegensignal schliesst und dreht (kein SL, kein TP)."""
    G = _g()
    p = mw_params(cfg)
    ep = G._ea_params(cfg)
    bg, b4, err, note0 = await _load(symbol, cfg, p, days)
    if err:
        return {"error": err}
    sg = await asyncio.to_thread(mw_signals, bg, b4, p, None)
    if sg is None or sg["start"] >= len(bg[4]) - 60:
        return {"error": "Zu wenig Kerzen: der Indikator (bei 4h-Geldfluss die 4h-Kerzen) ist im Zeitraum nicht eingelaufen. Mehr Tage wählen."}
    start_i = sg["start"]
    trades, counts = await asyncio.to_thread(_sim, bg, cfg, sg, start_i)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    n = len(bg[4])
    ts = bg[0]
    cover = round((ts[-1] - ts[start_i]) / 86_400_000, 1)
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": p["tf"], "requested_days": days, "actual_days_covered": cover,
        "candles_processed": n, "candle_cap": G.BACKTEST_MAX_CANDLES.get("green_block", 100_000), "cache_used": False,
        "note": f"{note0}MF WINKEL: Zeitrahmen {p['tf']}, Winkel-Quelle: {_src_txt(p)}, {'vom 4h-Chart (zuletzt abgeschlossene 4h-Kerze)' if p['h4'] else 'vom Chart'}, {'' if p['src'] == 'wa' else f"Geldfluss-Länge {p['len']}, Skalierung {p['scale']:g}, "}"
                f"Winkel über {p['lookback']} Kerzen, Winkel-Skalierung {p['factor']:g}, Glättung {p['smooth']}, Signal ab ±{p['deg']:g}°. "
                f"LONG: Winkel kreuzt über +{p['deg']:g}°, SHORT: unter -{p['deg']:g}° (immer nur Wechsel Long ↔ Short). Einstieg zum Schlusskurs der Kerze, das Gegensignal schließt und dreht, "
                f"Richtung {ep['direction']}. "
                + (f"TP1 bei {p['tp1_usd']:g} $ Gewinn ({p['tp1_pct']:g} % Teilverkauf), danach SL des Rests auf den Einstieg" + (f" +{min(p['be_plus'], 0.9 * p['tp1_usd']):g} $ im Plus" if p["be_plus"] > 0 else "") + ", der Rest läuft bis zum Gegensignal. " if p["tp1_usd"] > 0 else "Kein TP1 (Ausstieg nur über das Gegensignal). ")
                + (f"Fester SL bei {p['sl_usd']:g} $ Verlust (gilt bis TP1). " if p["sl_usd"] > 0 else "Kein fester SL. ")
                + f"{counts['long']} Long-/{counts['short']} Short-Einstiege. SL/TP1 intrabar über Hoch/Tief. "
                f"Die ersten {start_i} Kerzen sind Einlaufzeit und werden nicht gehandelt.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


# ----------------------------------------------------------------------------
# Chart (Dashboard): Kerzen + LONG/SHORT-Pfeile + Positionen + Winkel / Geldfluss im unteren Fenster
# ----------------------------------------------------------------------------
def _visual_positions(ts, h, l, c, buy, sell, start_i, cfg, p, marks):
    """Boxen mit TP1 (Teilverkauf), festem SL und SL auf Einstieg (+ Puffer) nach TP1; SL-Treffer als Marker."""
    direction = str(cfg.get("mw_direction", "both"))
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    m = len(c)
    sig_idx = [i for i in range(max(start_i, 1), m) if buy[i] or sell[i]]
    boxes = []
    for k_, i in enumerate(sig_idx):
        dname = "long" if buy[i] else "short"
        d1 = 1 if dname == "long" else -1
        if direction in ("long", "short") and dname != direction:
            marks.append((i, dname, False, None))
            continue
        marks.append((i, dname, True, None))
        entry = c[i]
        size = (margin * lev) / entry
        lad = mw_ladder(dname, entry, size, cfg)
        tp1 = lad[0][0] if lad else None
        nxt = sig_idx[k_ + 1] if k_ + 1 < len(sig_idx) else m - 1
        end, hit_j = nxt, None
        sl0 = (entry - d1 * p["sl_usd"] / size) if p["sl_usd"] > 0 else None
        sl_after = _sl_after_tp1(d1, entry, tp1, p) if tp1 is not None else entry
        for j in range(i + 1, nxt + 1):
            if hit_j is None and sl0 is not None and ((l[j] <= sl0) if d1 == 1 else (h[j] >= sl0)):      # fester SL (vor TP1; in derselben Kerze gilt der SL zuerst)
                end = j
                marks.append((j, dname, True, ("✕ SL", sl0)))
                break
            if hit_j is None and tp1 is not None and ((h[j] >= tp1) if d1 == 1 else (l[j] <= tp1)):
                hit_j = j
                marks.append((j, dname, True, (f"TP1 {lad[0][1]:g}%", tp1)))
                if lad[0][1] >= 99.5:
                    end = j
                    break
                continue
            if hit_j is not None and ((l[j] <= sl_after) if d1 == 1 else (h[j] >= sl_after)):     # Rest am SL (Einstieg / Einstieg + Puffer) gestoppt
                end = j
                marks.append((j, dname, True, ("✕ SL", sl_after)))
                break
        boxes.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": sl_after if (hit_j is not None and lad[0][1] < 99.5) else sl0,
                      "tp": tp1, "tp2": None, "kind": dname, "result": ""})
    return boxes


async def mw_chart_payload(symbol, cfg, tf):
    if tf in TF_OPTS:      # Kerzen-Auswahl oben links im Chart = Zeitrahmen (nur fuer die Ansicht)
        cfg = dict(cfg, mw_resolution=tf)
    p = mw_params(cfg)
    cn = _counts(p, 500 if p["tf"] in SEC_TF else 1000)
    bg = await _fetch(symbol, cfg, p["tf"], cn[0])
    if not bg or len(bg[4]) < mw_warm(p) + 5:
        return None
    b4 = None
    if p["h4"]:
        b4 = await _fetch(symbol, cfg, "4h", cn[1])
        if not b4:
            return None
    sg = await asyncio.to_thread(mw_signals, bg, b4, p, None)
    if sg is None:
        return None
    ts, o, h, l, c = bg[:5]
    m = len(c)
    marks = []
    boxes = _visual_positions(ts, h, l, c, sg["buy"], sg["sell"], sg["start"], cfg, p, marks)
    markers = []
    for i, tri, taken, ex in marks:
        lab = "LONG" if tri == "long" else "SHORT"
        if ex is None:
            markers.append({"time": ts[i] // 1000, "kind": tri, "price": c[i], "text": f"{'▲' if tri == 'long' else '▼'} {lab} {sg['wink'][i]:.0f}°" + ("" if taken else " ✕")})
        elif ex[0].startswith("TP1"):
            markers.append({"time": ts[i] // 1000, "kind": "bk_tp", "dir": tri, "price": ex[1], "text": ex[0]})
        else:
            markers.append({"time": ts[i] // 1000, "kind": "bk_sl", "dir": tri, "price": ex[1], "text": ex[0]})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    lb = [t_ for t_ in boxes if t_["t1"] >= t_first][-40:]
    s0 = sg["start"]
    wt1 = [{"time": ts[i] // 1000, "value": round(sg["wink"][i], 3)} for i in range(s0, m)]
    wt2 = [{"time": ts[i] // 1000, "value": round(sg["mf"][i], 3)} for i in range(s0, m)]
    return {"lb_trades": lb, "candles": candles, "wt1": wt1, "wt2": wt2, "markers": sorted(markers, key=lambda x_: x_["time"])[-300:], "levels": [], "boxes": [], "gb_lines": [],
            "entry_mode": "gb", "wt1v": round(sg["wink"][-1], 1), "wt2v": round(sg["mf"][-1], 1), "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo (Werte) + Zeitrahmen
# ----------------------------------------------------------------------------
# key: (cfg-Name, Typ, Nachkommastellen)
MW_MC_PARAMS = {
    "len": ("mw_len", int, 0), "scale": ("mw_scale", float, 1), "lookback": ("mw_lookback", int, 0),
    "factor": ("mw_factor", float, 1), "smooth": ("mw_smooth", int, 0), "deg": ("mw_deg", float, 0),
    "tp1_usd": ("mw_tp1_usd", float, 2), "tp1_pct": ("mw_tp1_pct", float, 0), "be_plus": ("mw_be_plus_usd", float, 2), "sl_usd": ("mw_sl_usd", float, 2),
}
MW_STEP = {"deg": 2.0}          # Winkel-Schwelle in 2-Grad-Stufen
_ZERO_OK = ("tp1_usd", "be_plus", "sl_usd")


def _apply(cfg, over):
    c2 = dict(cfg)
    for k, v in over.items():
        c2[MW_MC_PARAMS[k][0]] = v
    return c2


def _split(trades, split_ts, top_n):
    G = _g()
    stt = G.summarize_backtest_trades(trades, top_n)
    tr = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) < split_ts], top_n)
    te = G.summarize_backtest_trades([t for t in trades if t.get("entry_ts", 0) >= split_ts], top_n)
    return stt, tr, te


def _row(over, stt, tr, te):
    out = {MW_MC_PARAMS[k][0]: over.get(k) for k in MW_MC_PARAMS}
    out.update({"trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"], "total_pnl_usd": stt["total_pnl_usd"],
                "total_pnl_excl_top_n_usd": stt["total_pnl_excl_top_n_usd"], "max_drawdown_usd": stt["max_drawdown_usd"],
                "pnl_train": tr["total_pnl_usd"], "pnl_test": te["total_pnl_usd"], "trades_test": te["trades"]})
    return out


def _mc_compute(bg, b4, cfg, combos, start_i, top_n, deadline):
    G = _g()
    ts = bg[0]
    n = len(ts)
    split_ts = ts[start_i + int((n - start_i) * (1 - G.GB_MC_TEST_FRACTION))]
    calc_cache = {}

    def run_one(over):
        c2 = _apply(cfg, over)
        p = mw_params(c2)
        sg = mw_signals(bg, b4, p, calc_cache)
        if len(calc_cache) > 60:
            calc_cache.clear()
        if sg is None:
            return None
        trades, _cnt = _sim(bg, c2, sg, start_i)
        stt, tr, te = _split(trades, split_ts, top_n)
        return _row(over, stt, tr, te)

    out = []
    for over in combos:
        if time.time() > deadline:
            break
        r = run_one(over)
        if r is not None:
            out.append(r)
    return out, run_one({})


async def run_mw_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n=1, seed=None, max_dd_usd=0.0):
    G = _g()
    if not vary:
        return {"error": "Bitte mindestens einen Wert zum Variieren auswählen."}
    ranges = {}
    try:
        for k, (a, b_) in vary.items():
            if k not in MW_MC_PARAMS:
                return {"error": f"Unbekannter Wert '{k}'."}
            typ = MW_MC_PARAMS[k][1]
            lo, hi = sorted((typ(a), typ(b_)))
            if (k in _ZERO_OK and lo < 0) or (k not in _ZERO_OK and lo <= 0):
                return {"error": "Alle Bereiche müssen größer als 0 sein (TP1 $, SL-Puffer und SL $ dürfen 0 sein = aus)."}
            if k == "tp1_pct" and hi > 100:
                return {"error": "TP1 Teilverkauf darf höchstens 100 % sein."}
            if k in ("len", "lookback", "smooth") and hi > 100:
                return {"error": "Länge / Winkel über X Kerzen / Glättung dürfen höchstens 100 sein."}
            if k == "len" and lo < 2:
                return {"error": "Die Geldfluss-Länge muss mindestens 2 sein."}
            if k == "deg" and hi > 89:
                return {"error": "Die Schwelle darf höchstens 89° sein."}
            ranges[k] = (lo, hi)
    except (TypeError, ValueError):
        return {"error": "Ungültige Bereiche für die Parameter."}
    bp = mw_params(cfg)
    wp = dict(bp, len=int(ranges["len"][1]) if "len" in ranges else bp["len"], lookback=int(ranges["lookback"][1]) if "lookback" in ranges else bp["lookback"],
              smooth=int(ranges["smooth"][1]) if "smooth" in ranges else bp["smooth"])
    wcfg = dict(cfg, mw_len=wp["len"], mw_lookback=wp["lookback"], mw_smooth=wp["smooth"])
    bg, b4, err, note = await _load(symbol, wcfg, wp, days)
    if err:
        return {"error": err}
    n = len(bg[4])
    if n > G.GB_MC_MAX_CANDLES:
        return {"error": f"Zu viele Kerzen ({n}) für den Test - kürzeren Zeitraum oder größeren Zeitrahmen wählen."}
    s0 = await asyncio.to_thread(mw_signals, bg, b4, wp, None)
    if s0 is None:
        return {"error": "Zu wenig 4h-Kerzen für den Test."}
    start_i = s0["start"]
    if n < start_i + 300:
        return {"error": f"Zu wenig Kerzen: {n}, nötig ~{start_i} Einlaufzeit + 300 zum Testen. Mehr Tage wählen oder kleineren Zeitrahmen."}
    runs = max(1, min(G.GB_MC_MAX_RUNS, int(runs)))
    keys = sorted(ranges)
    axes, space = {}, 1
    for k in keys:
        lo, hi = ranges[k]
        typ, dec = MW_MC_PARAMS[k][1], MW_MC_PARAMS[k][2]
        if typ is int:
            vals = list(range(lo, hi + 1))
        else:
            step = MW_STEP.get(k, 10 ** -dec)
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
    results, baseline = await asyncio.to_thread(_mc_compute, bg, b4, cfg, combos, start_i, exclude_top_n, deadline)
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
        "varied": [MW_MC_PARAMS[k][0] for k in MW_MC_PARAMS if k in ranges], "note": note, "baseline": baseline,
        "profitable_pct": round(sum(1 for x in pnls if x > 0) / len(pnls) * 100, 1) if pnls else 0,
        "median_pnl_usd": round(pnls[len(pnls) // 2], 2) if pnls else 0,
        "robust_count": len(robust), "lowdd_count": len(lowdd), "max_dd_limit": max_dd_usd,
        "lowdd_results": lowdd[:30], "robust_results": sorted(robust, key=lambda r: r["pnl_test"], reverse=True)[:30], "results": best[:30], "worst_results": worst[:20],
    }


async def run_mw_tf_montecarlo(symbol, cfg, days, resolutions, exclude_top_n=1):
    """Gleiche Einstellungen mit verschiedenen Zeitrahmen im selben Zeitfenster (alle aus 1m-Kerzen mit Volumen gebildet)."""
    from hosskombi import hk_fetch_vol, _agg_vol
    G = _g()
    tfs = [r for r in TF_OPTS if r not in SEC_TF and r in [str(x) for x in (resolutions or [])]]
    if not tfs:
        return {"error": "Bitte mindestens einen Zeitrahmen auswählen."}
    p = mw_params(cfg)
    w = mw_warm(p)
    warm_s = w * max(_tfs(r) for r in tfs) if not p["h4"] else w * H4
    max_c = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    want = int(days * 1440 + warm_s / 60) + 10
    note = ""
    if want > max_c:
        want = max_c
        note = f"Auf {max_c} 1m-Kerzen begrenzt (≈ {max_c / 1440:.0f} Tage inkl. Einlaufzeit). "
    vd = await hk_fetch_vol(symbol, "1m", want, 60, cfg.get("binance_market_type", "spot"))
    if not vd:
        return {"error": "Keine 1m-Kerzen mit Volumen erhalten."}
    c6 = tuple(list(x)[:-1] for x in vd[:6])
    t0, t1 = c6[0][0], c6[0][-1]
    window_start = t0 + int(warm_s * 1000)
    usable_days = (t1 - window_start) / 86_400_000
    if usable_days < 1:
        return {"error": f"Zu kurzer Zeitraum: die Einlaufzeit braucht ~{round(warm_s / 86400, 2)} Tage. Mehr Tage wählen."}
    split_ts = window_start + (t1 - window_start) * (1 - G.GB_MC_TEST_FRACTION)
    b4 = None
    if p["h4"]:
        d4 = _agg_vol(c6, H4)
        b4 = tuple(list(x)[:-1] for x in d4[:6])          # letzte (evtl. unvollstaendige) 4h-Kerze weg
    deadline = time.time() + G.GB_TF_TIME_BUDGET
    rows, skipped = [], []

    def one(r):
        pr = dict(p, tf=r)
        rs = _tfs(r)
        d = _agg_vol(c6, rs)
        bg = tuple(list(x)[:-1] for x in d[:6])
        sg = mw_signals(bg, b4, pr, None)
        if sg is None:
            return None
        start_i = max(sg["start"], next((i for i, t in enumerate(bg[0]) if t >= window_start), len(bg[0])))
        if len(bg[4]) - start_i < 20:
            return None
        trades, _c = _sim(bg, dict(cfg, mw_resolution=r), sg, start_i)
        stt, tr, te = _split(trades, split_ts, exclude_top_n)
        dd = abs(stt["max_drawdown_usd"] or 0)
        return {"resolution": r, "minutes": round(rs / 60, 2), "candles": len(bg[4]) - start_i, "trades": stt["trades"], "win_rate_pct": stt["win_rate_pct"],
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
            row["current"] = 1 if r == p["tf"] else 0
            rows.append(row)
    rows.sort(key=lambda x: x["total_pnl_usd"], reverse=True)
    note += (f" Länge {p['len']}, Skalierung {p['scale']:g}, Winkel über {p['lookback']} Kerzen, Faktor {p['factor']:g}, Glättung {p['smooth']}, Schwelle {p['deg']:g}°"
             f"{', Geldfluss vom 4h-Chart' if p['h4'] else ''}. Alle Zeitrahmen werden aus 1m-Kerzen gebildet und handeln im selben Fenster.")
    if skipped:
        note += f" Nicht getestet (Zeitlimit oder zu wenig Kerzen): {', '.join(skipped)}."
    return {"mode": "tf", "symbol": symbol, "exit_mode": "flip", "requested_days": days, "days_loaded": round((t1 - t0) / 86_400_000, 1),
            "window_days": round(usable_days, 1), "tested": len(rows), "requested": len(tfs), "test_fraction_pct": int(G.GB_MC_TEST_FRACTION * 100),
            "note": note.strip(), "results": rows, "robust_count": sum(r["robust"] for r in rows)}
