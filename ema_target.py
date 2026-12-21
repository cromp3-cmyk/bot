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
HALF_DAYS = 30       # max. Tage fuer halbe-Minuten-Zeitrahmen (1s-Daten -> 30s-Kerzen -> Zeitrahmen)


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
        "be_plus": max(0.0, _f(cfg, "et_be_plus_usd", 0.0)),
        "sl_usd": max(0.0, _f(cfg, "et_sl_usd", 0.0)),            # fester Anfangs-SL in $ (0 = keiner)
        "xfast": int(max(1, min(500, _f(cfg, "et_exit_fast", 7)))), "xslow": int(max(1, min(500, _f(cfg, "et_exit_slow", 13)))),
        "exit": str(cfg.get("et_exit", "off")).lower() in ("1", "true", "yes", "on") and int(_f(cfg, "et_exit_fast", 7)) != int(_f(cfg, "et_exit_slow", 13)),
        "buf": max(0.0, _f(cfg, "et_cross_buf", 0.0)),            # Puffer fuer 'in der Kerze' in % vom Preis
        "pre": str(cfg.get("et_pre", "off")).lower() in ("1", "true", "yes", "on"),
        "pre_gap": max(0.0, _f(cfg, "et_pre_gap", 0.05)),        # max. Abstand der EMAs in % vom Preis
        "pre_speed": max(0.0, _f(cfg, "et_pre_speed", 0.01)),    # min. Annaeherung je Kerze in % vom Preis
        "signal": "intrabar" if str(cfg.get("et_signal", "close")).lower() in ("intrabar", "bar", "tick", "in_kerze") else "close",
    }


def et_warm(p):
    return max(p["fast"], p["slow"], p["xfast"] if p["exit"] else 0, p["xslow"] if p["exit"] else 0) * 3 + 10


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


def et_intrabar(o, h, l, c, fast, slow, buf_pct=0.0):
    """Kreuzung IN der Kerze (nicht erst bei Kerzenschluss). Die EMAs der laufenden Kerze sind linear im aktuellen Preis p:
       ema_live = a*p + (1-a)*ema_vorherige_Kerze -> die Kreuzung liegt genau beim Preis p*. Der Preisweg der Kerze ist O -> L -> H -> C (gruene Kerze)
       bzw. O -> H -> L -> C (rote Kerze). Mehrere Kreuzungen in einer Kerze: nur die Netto-Aenderung zaehlt (Hin- und Rueckweg zum selben Preis p*).
       -> (ema_fast, ema_slow, buy, sell, entry_px) mit entry_px[i] = Kreuzungspreis (bei Luecke am Eroeffnungskurs)."""
    ef, es = _ema(c, fast), _ema(c, slow)
    n = len(c)
    buy, sell, epx = [False] * n, [False] * n, [None] * n
    state = None
    af, as_ = 2.0 / (fast + 1), 2.0 / (slow + 1)
    k = af - as_
    if k == 0:
        return ef, es, buy, sell, epx
    for i in range(1, n):
        efp, esp = ef[i - 1], es[i - 1]
        if efp is None or esp is None:
            continue
        pstar = ((1 - as_) * esp - (1 - af) * efp) / k
        B = buf_pct / 100.0 * c[i - 1]                       # Puffer (Hysterese) in Preis-Einheiten der EMA-Differenz
        if state is None:
            state = 1 if efp > esp else -1
        start = cur = state
        pts = (o[i], l[i], h[i], c[i]) if c[i] >= o[i] else (o[i], h[i], l[i], c[i])
        last_px = None
        for j, px in enumerate(pts):
            dv = k * (px - pstar)
            d = 1 if dv > B else -1 if dv < -B else 0         # innerhalb des Puffers bleibt der alte Zustand
            if d == 0 or d == cur:
                continue
            last_px = px if j == 0 else pstar + d * B / k      # Kreuzungspreis = Schwelle (EMA-Abstand = Puffer)
            cur = d
        state = cur
        if cur != start:
            if cur == 1:
                buy[i] = True
            else:
                sell[i] = True
            epx[i] = last_px
    return ef, es, buy, sell, epx


def et_apply_pre(ef, es, c, buy, sell, p):
    """Einstieg VOR der Kreuzung: Die EMAs liegen noch auseinander (kein Kreuz), der Abstand ist <= pre_gap (% vom Preis) UND er schrumpft
    um mindestens pre_speed (% vom Preis) gegenueber der Vorkerze -> Einstieg zum Schlusskurs in Richtung der erwarteten Kreuzung
    (schnelle EMA unter der langsamen und naehert sich von unten -> BUY, umgekehrt SELL). Je Annaeherungs-Phase nur EIN Vor-Einstieg; die echte
    Kreuzung danach wird dann nicht noch einmal gehandelt. -> (buy, sell, pre_buy, pre_sell)"""
    n = len(c)
    nb, ns = list(buy), list(sell)
    pb, ps = [False] * n, [False] * n
    fired = None
    for i in range(1, n):
        if ef[i] is None or es[i] is None or ef[i - 1] is None or es[i - 1] is None:
            continue
        d, d1 = ef[i] - es[i], ef[i - 1] - es[i - 1]
        if nb[i] or ns[i]:                                  # echte Kreuzung beendet die Phase
            dirn = 1 if nb[i] else -1
            if fired == dirn:                               # dafuer schon vor der Kreuzung eingestiegen -> nicht doppelt
                nb[i] = ns[i] = False
            fired = None
            continue
        if d == 0 or d1 == 0 or (d > 0) != (d1 > 0) or fired is not None:
            continue
        gap = abs(d) / c[i] * 100.0
        speed = (abs(d1) / c[i - 1] - abs(d) / c[i]) * 100.0
        if gap <= p["pre_gap"] and speed >= p["pre_speed"] and speed > 0:
            if d < 0:
                nb[i], pb[i], fired = True, True, 1
            else:
                ns[i], ps[i], fired = True, True, -1
    return nb, ns, pb, ps


def _sl_after_tp1(d1, entry, tp1, p):
    """SL nach TP1: Einstieg, auf Wunsch um be_plus $ ins Plus (gleiche Rechnung wie TP1 $, max. 90 % von TP1 $)."""
    if not p["be_plus"] or not p["tp1_usd"] or tp1 is None:
        return entry
    x = min(p["be_plus"], 0.9 * p["tp1_usd"])
    return entry + (1 if d1 == 1 else -1) * abs(tp1 - entry) * x / p["tp1_usd"]


def et_signals(o, h, l, c, p):
    """-> (ema_fast, ema_slow, buy, sell, entry_px oder None) je nach Signal-Zeitpunkt (Kerzenschluss / in der Kerze), optional mit Vor-Kreuzungs-Einstieg."""
    if p.get("signal") == "intrabar":
        ef, es, b_, s_, e_ = et_intrabar(o, h, l, c, p["fast"], p["slow"], p.get("buf", 0.0))
    else:
        ef, es, b_, s_ = et_series(c, p["fast"], p["slow"])
        e_ = None
    if p.get("pre"):
        b_, s_, _pb, _ps = et_apply_pre(ef, es, c, b_, s_, p)
    return ef, es, b_, s_, e_


def et_exit_signals(o, h, l, c, p):
    """Ausstieg ueber ein zweites EMA-Paar (z. B. 7/13): Long endet, wenn die schnelle Ausstiegs-EMA nach unten kreuzt (xl), Short, wenn sie nach oben kreuzt (xs).
    Gleicher Signal-Zeitpunkt wie der Einstieg (Kerzenschluss / in der Kerze, mit Puffer). -> (xl, xs, xl_px, xs_px, ema_fast, ema_slow) oder None, wenn aus."""
    if not p.get("exit"):
        return None
    if p.get("signal") == "intrabar":
        ef, es, b_, s_, e_ = et_intrabar(o, h, l, c, p["xfast"], p["xslow"], p.get("buf", 0.0))
        return s_, b_, [e_[i] if s_[i] else None for i in range(len(c))], [e_[i] if b_[i] else None for i in range(len(c))], ef, es
    ef, es, b_, s_ = et_series(c, p["xfast"], p["xslow"])
    return s_, b_, None, None, ef, es


def et_pre_flags(c, p):
    """Nur die Vor-Kreuzungs-Signale (ohne echte Kreuzungen) -> (ema_fast, ema_slow, pre_buy, pre_sell). Fuer Live im Modus 'in der Kerze' und fuer den Chart."""
    ef, es, b_, s_ = et_series(c, p["fast"], p["slow"])      # echte Kreuzungen beenden jeweils die Annaeherungs-Phase
    _nb, _ns, pb, ps = et_apply_pre(ef, es, c, b_, s_, p)
    return ef, es, pb, ps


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
_C30 = {}          # Symbol -> 30-Sekunden-Kerzen (aus 1s-Kerzen von Binance gebaut, nur vollstaendige)
_C30_LOCK = {}
_C30_MSG = {}      # Symbol -> Hinweis, falls das Laden noch nicht fertig ist


async def _fetch_30s(symbol, days, budget=70):
    """30s-Kerzen der letzten `days` Tage. Die 1s-Kerzen werden seitenweise geholt und sofort zu 30s verdichtet (spart Speicher);
    bei jedem weiteren Aufruf werden nur die neuen Sekunden nachgeladen. Alle halben Minuten (90s, 150s ...) sind Vielfache von 30s."""
    from hosskombi import hk_fetch_range, _agg_vol
    lock = _C30_LOCK.setdefault(symbol, asyncio.Lock())
    async with lock:
        end_ms = int(time.time() * 1000) // 30000 * 30000
        start_ms = (end_ms - int(days * 86400_000)) // 30000 * 30000
        c = _C30.get(symbol)
        if c is None or c["lo"] > start_ms:
            c = {"ts": [], "o": [], "h": [], "l": [], "c": [], "v": [], "lo": start_ms, "hi": start_ms}
            _C30[symbol] = c
        CH = 24_000_000                      # 24000 s je Block, 5 Bloecke parallel
        t_start = time.time()
        while c["hi"] < end_ms:
            if time.time() - t_start > budget:      # Zeitlimit der Anfrage: Fortschritt bleibt gespeichert, naechster Klick macht weiter
                break
            spans, a = [], c["hi"]
            for _ in range(5):
                if a >= end_ms:
                    break
                b_ = min(a + CH, end_ms)
                spans.append((a, b_))
                a = b_
            res = await asyncio.gather(*[hk_fetch_range(symbol, "1s", a_, b_, "spot") for a_, b_ in spans])
            for (a_, b_), d in zip(spans, res):
                if d is None:
                    return None
                keep = [i for i, t in enumerate(d[0]) if a_ <= t < b_]
                if keep:
                    g = _agg_vol(tuple([x[i] for i in keep] for x in d[:6]), 30)
                    for kk, key in enumerate(("ts", "o", "h", "l", "c", "v")):
                        c[key].extend(g[kk])
                c["hi"] = b_
        got_d = max(0.0, (c["hi"] - start_ms) / 86400_000)
        _C30_MSG[symbol] = (f"Die 1-Sekunden-Daten werden noch geladen ({got_d:.1f} von {days:.1f} Tagen) - bitte in ca. einer Minute nochmal starten, es geht dort weiter." if c["hi"] < end_ms else "")
        cut = end_ms - 32 * 86400_000          # aelteres als 32 Tage wird verworfen
        if c["lo"] < cut and c["ts"]:
            import bisect
            ix = bisect.bisect_left(c["ts"], cut)
            if ix > 0:
                for key in ("ts", "o", "h", "l", "c", "v"):
                    del c[key][:ix]
                c["lo"] = cut
        return c


async def _fetch_half(symbol, res, n):
    """Zeitrahmen mit halben Minuten (90s, 150s ...): n vollstaendige Kerzen -> (ts, o, h, l, c)."""
    import bisect
    from hosskombi import _agg_vol
    rs = _g()._res_seconds(res)
    c = await _fetch_30s(symbol, (n + 4) * rs / 86400)
    if not c or not c["ts"] or c["hi"] < int(time.time() * 1000) - 180_000:
        return None
    ix = bisect.bisect_left(c["ts"], c["ts"][-1] - (n + 4) * rs * 1000)
    d = _agg_vol(tuple(c[k][ix:] for k in ("ts", "o", "h", "l", "c", "v")), rs)
    out = [list(x) for x in d[:5]]
    if out[0] and out[0][-1] + rs * 1000 > c["hi"]:      # laufende (unvollstaendige) Kerze weg
        out = [x[:-1] for x in out]
    out = [x[1:] for x in out]                         # erste evtl. unvollstaendige weg
    if len(out[4]) < 5:
        return None
    return tuple(x[-n:] for x in out)


async def _fetch(symbol, cfg, res, n):
    G = _g()
    _rs = G._res_seconds(res)
    if _rs > 60 and _rs % 60:
        return await _fetch_half(symbol, res, n)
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
        st["et_ldir"] = None
        st["et_xdir"] = None
        st["et_pre_dir"] = None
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
                    ef, es, buy, sell, _e = await asyncio.to_thread(et_signals, got[1], got[2], got[3], c, dict(p, signal="close"))
                    pb = ps = None
                    if p["pre"]:
                        _x, _y, pb, ps = await asyncio.to_thread(et_pre_flags, c, p)
                    xs_ = await asyncio.to_thread(et_exit_signals, got[1], got[2], got[3], c, dict(p, signal="close")) if p["exit"] else None
                    cache = {"key": key, "ts": ts, "c": c, "buy": buy, "sell": sell, "ef": ef[-1], "es": es[-1], "pb": pb, "ps": ps,
                             "xl": xs_[0] if xs_ else None, "xs": xs_[1] if xs_ else None, "xef": xs_[4][-1] if xs_ else None, "xes": xs_[5][-1] if xs_ else None}
                    _ET_CACHE[symbol] = cache
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    if p["signal"] == "intrabar":          # Kreuzung IN der Kerze: EMAs der laufenden Kerze mit dem Live-Preis
        st["et_last_ts"] = ts[-1]
        ef_p, es_p = cache.get("ef"), cache.get("es")
        if price is None or ef_p is None or es_p is None or ts[-1] + 3 * res_s * 1000 < now * 1000:
            return                                  # kein Preis / zu wenig Kerzen / Kerzenbasis veraltet
        af, as_ = 2.0 / (p["fast"] + 1), 2.0 / (p["slow"] + 1)
        ef_l, es_l = af * price + (1 - af) * ef_p, as_ * price + (1 - as_) * es_p
        _B = p["buf"] / 100.0 * price                  # Puffer: erst wenn der EMA-Abstand ueber den Puffer hinaus gekreuzt ist, dreht der Zustand
        prev = st.get("et_ldir")
        cur = "long" if ef_l - es_l > _B else "short" if es_l - ef_l > _B else prev
        if prev is None:
            cur = "long" if ef_l > es_l else "short" if es_l > ef_l else None
        if prev is None:
            if p["exit"] and cache.get("xef") is not None and cache.get("xes") is not None:
                _xa, _xb = 2.0 / (p["xfast"] + 1), 2.0 / (p["xslow"] + 1)
                _xd = (_xa * price + (1 - _xa) * cache["xef"]) - (_xb * price + (1 - _xb) * cache["xes"])
                st["et_xdir"] = "long" if _xd > 0 else "short" if _xd < 0 else None
            st["et_ldir"] = cur
            st["et_hb"] = now
            st["et_pre_ts"] = ts[-1]
            st["et_pre_dir"] = None
            G.debug_log(f"🟢 [{symbol}] EMA Target gestartet ({resolution}, EMA {p['fast']}/{p['slow']}, Kreuzung IN der Kerze): EMA {p['fast']} liegt {'über' if cur == 'long' else 'unter'} EMA {p['slow']}, wartet auf die nächste Kreuzung")
            return
        if p["exit"] and cache.get("xef") is not None and cache.get("xes") is not None:     # Ausstieg ueber das zweite EMA-Paar (live, mit dem gleichen Puffer)
            xaf, xas = 2.0 / (p["xfast"] + 1), 2.0 / (p["xslow"] + 1)
            xd = (xaf * price + (1 - xaf) * cache["xef"]) - (xas * price + (1 - xas) * cache["xes"])
            xprev = st.get("et_xdir")
            xcur = "long" if xd > _B else "short" if -xd > _B else xprev
            if xprev is None:
                st["et_xdir"] = "long" if xd > 0 else "short" if xd < 0 else None
            elif xcur != xprev:
                st["et_xdir"] = xcur
                G.debug_log(f"🧩 [{symbol}] EMA Target Ausstiegs-EMAs ({p['xfast']}/{p['xslow']}, in der Kerze): kreuzen nach {'oben' if xcur == 'long' else 'unten'} @ {price}")
                await G._ea_signal(symbol, None, xcur == "short", xcur == "long", price, None, "EMA-Ausstieg in der Kerze")
        if p["pre"] and cache.get("pb") is not None and ts[-1] > st.get("et_pre_ts", ts[-1]):      # neue Kerze zu: Einstieg VOR der Kreuzung pruefen
            st["et_pre_ts"] = ts[-1]
            pdir = "long" if cache["pb"][-1] else "short" if cache["ps"][-1] else None
            if pdir is not None:
                st["et_pre_dir"] = pdir
                G.debug_log(f"🧩 [{symbol}] EMA Target (vor der Kreuzung): EMAs nähern sich schnell -> {'BUY' if pdir == 'long' else 'SELL'} @ {price}")
                await G._ea_signal(symbol, pdir, False, False, price, None, "Vor der Kreuzung")
        if cur is not None and cur != prev:
            st["et_ldir"] = cur
            if st.get("et_pre_dir") == cur:             # dafuer schon vor der Kreuzung eingestiegen
                st["et_pre_dir"] = None
                G.debug_log(f"🧩 [{symbol}] EMA Target (in der Kerze): Kreuzung {'nach oben' if cur == 'long' else 'nach unten'} - schon vor der Kreuzung eingestiegen, kein zweiter Einstieg")
                return
            st["et_pre_dir"] = None
            G.debug_log(f"🧩 [{symbol}] EMA Target (in der Kerze): EMA {p['fast']} kreuzt {'über' if cur == 'long' else 'unter'} EMA {p['slow']} -> {'BUY' if cur == 'long' else 'SELL'} @ {price}")
            await G._ea_signal(symbol, cur, False, False, price, None, "In der Kerze")
        elif now - st.get("et_hb", 0.0) > 300:
            st["et_hb"] = now
            G.debug_log(f"🟢 [{symbol}] EMA Target läuft ({resolution}, EMA {p['fast']}/{p['slow']}, in der Kerze): Position={st['position'] or 'flach'}, Preis={price}")
        return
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
            if p["exit"] and cache.get("xl") is not None and (cache["xl"][i] or cache["xs"][i]):      # Ausstieg ueber das zweite EMA-Paar
                px = price if (i == len(ts) - 1 and price is not None) else c[i]
                G.debug_log(f"🧩 [{symbol}] EMA Target Ausstiegs-EMAs ({p['xfast']}/{p['xslow']}) kreuzen nach {'unten' if cache['xl'][i] else 'oben'} @ {px}")
                await G._ea_signal(symbol, None, bool(cache["xl"][i]), bool(cache["xs"][i]), px, None, "EMA-Ausstieg (Kerzenschluss)")
            continue
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        is_pre = bool(cache.get("pb") and (cache["pb"][i] or cache["ps"][i]))
        G.debug_log(f"🧩 [{symbol}] EMA Target: " + (f"EMAs nähern sich schnell (vor der Kreuzung) -> {'BUY' if tri == 'long' else 'SELL'} @ {px}" if is_pre else f"EMA {p['fast']} kreuzt {'über' if tri == 'long' else 'unter'} EMA {p['slow']} -> {'BUY' if tri == 'long' else 'SELL'} @ {px}"))
        await G._ea_signal(symbol, tri, False, False, px, None, "Vor der Kreuzung" if is_pre else "Kerzenschluss")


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
            sec_txt = f"Bei halben Minuten ({resolution}) werden die Kerzen aus 1-Sekunden-Daten (zu 30s verdichtet) gebaut: der Backtest ist auf {HALF_DAYS} Tage begrenzt. "
    got = await _fetch(symbol, cfg, resolution, want)
    if not got or len(got[4]) < warm + 50:
        return {"error": _C30_MSG.get(symbol) or f"Zu wenig Kerzen erhalten (Quelle: Binance). Für EMA {p['fast']}/{p['slow']} werden mindestens {warm + 50} gebraucht."}
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    n = len(c)
    ef, es, buy, sell, epx = await asyncio.to_thread(et_signals, o, h, l, c, p)
    margin, leverage = cfg["margin"], cfg["leverage"]

    def lv_fn(direction, price, i):
        return et_ladder(direction, price, (margin * leverage) / price, cfg)

    xs_ = await asyncio.to_thread(et_exit_signals, o, h, l, c, p)
    sig = (buy, sell, epx, xs_[0], xs_[1], xs_[2], xs_[3]) if xs_ else (buy, sell, epx, [False] * n, [False] * n, None, None)
    trades, counts = await asyncio.to_thread(G._ea_simulate, (ts, o, h, l, c), cfg, ep, sig, warm, lv_fn)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    short_txt = sec_txt + (f"ACHTUNG: nur {n} von {want} gewünschten Kerzen erhalten. " if n < want * 0.95 else "")
    tp_txt = (f"TP1 bei ${p['tp1_usd']:g} Gewinn ({p['tp1_pct']:g} % Teilverkauf), danach SL auf den Einstieg" + (f" +{min(p['be_plus'], 0.9 * p['tp1_usd']):g} $ im Plus" if p["be_plus"] > 0 else "") + " für den Rest" if p["tp1_usd"] > 0
              else "kein TP1 (Wert 0): Ausstieg nur über die Gegenkreuzung")
    tp_txt += (f"; fester Anfangs-SL bei ${p['sl_usd']:g} Verlust (gilt bis TP1)" if p["sl_usd"] > 0 else "; kein fester Anfangs-SL")
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[min(warm, n - 1)]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}EMA TARGET: BUY wenn EMA {p['fast']} über EMA {p['slow']} kreuzt, SELL bei Kreuzung nach unten ("
                + ("IN der Kerze" + (f" mit Puffer {p['buf']:g} % (erst wenn die EMAs um so viel über die Kreuzung hinaus sind)" if p["buf"] > 0 else "") + ": Einstieg zum Kreuzungspreis, Preisweg O→L→H→C bei grüner / O→H→L→C bei roter Kerze, mehrere Kreuzungen in einer Kerze zählen netto" if p["signal"] == "intrabar" else "Kerzenschluss, Einstieg zum Schlusskurs")
                + (f"), ZUSÄTZLICH Einstieg VOR der Kreuzung (EMA-Abstand ≤ {p['pre_gap']:g} % und schrumpft um ≥ {p['pre_speed']:g} % je Kerze, zum Schlusskurs, je Annäherung einmal), " if p["pre"] else "), ")
                + f"Gegenkreuzung schließt und dreht, Richtung {ep['direction']}. "
                + (f"ZUSÄTZLICHER AUSSTIEG über EMA {p['xfast']}/{p['xslow']}: Long endet bei Kreuzung nach unten, Short bei Kreuzung nach oben (danach flach bis zum nächsten Einstiegssignal). " if p["exit"] else "")
                + f"{tp_txt}. Sonst kein SL. {counts['long']} Long-/{counts['short']} Short-Einstiege. "
                + f"TP/SL intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst). Die ersten {warm} Kerzen sind Einlaufzeit der EMAs und werden nicht gehandelt.",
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
    got = await _fetch(symbol, cfg, tf, 600 if (_s > 60 and _s % 60) else 1000)     # halbe Minuten: aus 1s-Daten, daher weniger Kerzen
    if not got or len(got[4]) < et_warm(p) + 5:
        return None
    ts, o, h, l, c = got[0], got[1], got[2], got[3], got[4]
    m = len(c)
    ef, es, buy, sell, epx = await asyncio.to_thread(et_signals, o, h, l, c, p)
    pre_b = pre_s = None
    if p["pre"]:
        _x, _y, pre_b, pre_s = await asyncio.to_thread(et_pre_flags, c, p)
    xs_ = await asyncio.to_thread(et_exit_signals, o, h, l, c, p)
    direction = str(cfg.get("et_direction", "both"))
    margin, lev = float(cfg.get("margin", 100)), float(cfg.get("leverage", 10))
    sig_idx = [i for i in range(m) if buy[i] or sell[i]]
    markers, trades_vis = [], []
    for k_, i in enumerate(sig_idx):
        dname = "long" if buy[i] else "short"
        d1 = 1 if dname == "long" else -1
        px_i = epx[i] if (epx is not None and epx[i] is not None) else c[i]
        is_pre = bool(pre_b and (pre_b[i] or pre_s[i]))
        markers.append({"time": ts[i] // 1000, "kind": dname, "price": px_i, "text": ("▲ BUY vor" if d1 == 1 else "▼ SELL vor") if is_pre else ("▲ BUY" if d1 == 1 else "▼ SELL")})
        if direction in ("long", "short") and dname != direction:
            continue
        entry = px_i
        lad = et_ladder(dname, entry, (margin * lev) / entry, cfg)
        tp1 = lad[0][0] if lad else None
        nxt = sig_idx[k_ + 1] if k_ + 1 < len(sig_idx) else m - 1
        end, hit_j = nxt, None
        sl0 = (entry - d1 * p["sl_usd"] / ((margin * lev) / entry)) if p["sl_usd"] > 0 else None
        for j in range(i + 1, nxt + 1):
            if sl0 is not None and hit_j is None and ((l[j] <= sl0) if d1 == 1 else (h[j] >= sl0)):      # fester SL getroffen (vor TP1, im selben Kerzenbereich gilt der SL zuerst)
                end = j
                markers.append({"time": ts[j] // 1000, "kind": "exit", "price": sl0, "text": "✕ SL"})
                break
            if xs_ and j < nxt and (xs_[0][j] if d1 == 1 else xs_[1][j]):          # Ausstieg ueber das zweite EMA-Paar
                end = j
                xpx = (xs_[2][j] if d1 == 1 else xs_[3][j]) if xs_[2] is not None else None
                markers.append({"time": ts[j] // 1000, "kind": "exit", "price": xpx if xpx is not None else c[j], "text": "✕ EXIT"})
                break
            if hit_j is None and tp1 is not None and ((h[j] >= tp1) if d1 == 1 else (l[j] <= tp1)):
                hit_j = j
                if lad[0][1] >= 99.5:      # ganze Position verkauft
                    end = j
                    break
                continue
            if hit_j is not None and ((l[j] <= entry) if d1 == 1 else (h[j] >= entry)):     # Rest auf dem Einstieg gestoppt
                end = j
                break
        trades_vis.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": _sl_after_tp1(d1, entry, tp1, p) if (hit_j is not None and lad[0][1] < 99.5) else sl0,
                           "tp": tp1, "tp2": None, "kind": dname, "result": ""})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    t_first = candles[0]["time"]
    lb = [t_ for t_ in trades_vis if t_["t1"] >= t_first][-40:]
    lines = [{"key": "et_fast", "label": f"EMA {p['fast']}", "data": [{"time": ts[i] // 1000, "value": round(ef[i], 8)} for i in range(m) if ef[i] is not None]},
             {"key": "et_slow", "label": f"EMA {p['slow']}", "data": [{"time": ts[i] // 1000, "value": round(es[i], 8)} for i in range(m) if es[i] is not None]}]
    if xs_:
        lines += [{"key": "et_xfast", "label": f"Ausstieg EMA {p['xfast']}", "data": [{"time": ts[i] // 1000, "value": round(xs_[4][i], 8)} for i in range(m) if xs_[4][i] is not None]},
                  {"key": "et_xslow", "label": f"Ausstieg EMA {p['xslow']}", "data": [{"time": ts[i] // 1000, "value": round(xs_[5][i], 8)} for i in range(m) if xs_[5][i] is not None]}]
    return {"lb_trades": lb, "candles": candles, "wt1": [], "wt2": [], "markers": sorted(markers, key=lambda x_: x_["time"])[-300:], "levels": [], "boxes": [], "gb_lines": lines,
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": m}


# ----------------------------------------------------------------------------
# Monte Carlo (Werte) + Zeiteinheiten
# ----------------------------------------------------------------------------
# key: (cfg-Name, Typ, Nachkommastellen, wirkt auf Signale?)
ET_MC_PARAMS = {
    "fast": ("et_fast", int, 0, True), "slow": ("et_slow", int, 0, True),
    "tp1_usd": ("et_tp1_usd", float, 2, False), "tp1_pct": ("et_tp1_pct", float, 0, False),
    "be_plus": ("et_be_plus_usd", float, 2, False),
    "sl_usd": ("et_sl_usd", float, 2, False),
    "cross_buf": ("et_cross_buf", float, 3, True),
    "pre_gap": ("et_pre_gap", float, 3, True), "pre_speed": ("et_pre_speed", float, 3, True),
    "exit_fast": ("et_exit_fast", int, 0, True), "exit_slow": ("et_exit_slow", int, 0, True),
}
_ZERO_OK = ("tp1_usd", "be_plus", "sl_usd")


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

    sig = (series[0], series[1], series[2], series[3], series[4], series[5], series[6]) if len(series) > 3 and series[3] is not None else (series[0], series[1], series[2], [False] * n, [False] * n, None, None)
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
        key = (p["fast"], p["slow"], p["signal"], p["buf"], p["pre"], p["pre_gap"], p["pre_speed"], p["exit"], p["xfast"], p["xslow"])
        if key not in cache:
            _ef, _es, b_, s_, e_ = et_signals(candles[1], candles[2], candles[3], c, p)
            xs_ = et_exit_signals(candles[1], candles[2], candles[3], c, p)
            cache[key] = (b_, s_, e_) + ((xs_[0], xs_[1], xs_[2], xs_[3]) if xs_ else (None, None, None, None))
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
            if k in ("exit_fast", "exit_slow") and not et_params(cfg)["exit"]:
                return {"error": "Die Ausstiegs-EMAs lassen sich nur testen, wenn „Ausstieg über zweites EMA-Paar“ eingeschaltet ist."}
            if k in ("exit_fast", "exit_slow") and hi > 500:
                return {"error": "EMA-Längen dürfen höchstens 500 sein."}
            if k == "cross_buf" and et_params(cfg)["signal"] != "intrabar":
                return {"error": "Der Puffer wirkt nur beim Signal-Zeitpunkt „In der Kerze“."}
            if k in ("pre_gap", "pre_speed") and not et_params(cfg)["pre"]:
                return {"error": "Abstand/Annäherung lassen sich nur testen, wenn „Einstieg vor der Kreuzung“ eingeschaltet ist."}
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
    warm = max(max_fast, max_slow, ranges["exit_fast"][1] if "exit_fast" in ranges else (bp["xfast"] if bp["exit"] else 0), ranges["exit_slow"][1] if "exit_slow" in ranges else (bp["xslow"] if bp["exit"] else 0)) * 3 + 10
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
        return {"error": _C30_MSG.get(symbol) or "Keine Kerzen erhalten."}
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
        xf, xsl = over.get("exit_fast", bp["xfast"]), over.get("exit_slow", bp["xslow"])
        return f != sl and ((f < sl) == base_dir) and (not bp["exit"] or (xf != xsl and ((xf < xsl) == (bp["xfast"] < bp["xslow"]))))       # schnelle bleibt schnell (sonst drehen sich Kauf und Verkauf um)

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
    _ef, _es, b_, s_, e_ = et_signals(c[1], c[2], c[3], c[4], p)
    xs_ = et_exit_signals(c[1], c[2], c[3], c[4], p)
    trades = _simulate(tuple(c[:5]), cfg, (b_, s_, e_) + ((xs_[0], xs_[1], xs_[2], xs_[3]) if xs_ else (None, None, None, None)), start_i)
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
        import bisect
        from hosskombi import _agg_vol
        eff_days = min(days, HALF_DAYS)
        c30 = await _fetch_30s(symbol, eff_days)
        if not c30 or len(c30["ts"]) < 400 or c30["hi"] < int(time.time() * 1000) - 180_000:
            return {"error": _C30_MSG.get(symbol) or "Zu wenig 1-Sekunden-Kerzen erhalten (Binance)."}
        base30 = tuple(list(c30[k]) for k in ("ts", "o", "h", "l", "c", "v"))
        hi30 = c30["hi"]
        note = f"Halbe Minuten dabei: alle Zeiteinheiten werden aus 1-Sekunden-Kerzen gebildet, daher höchstens {HALF_DAYS} Tage (geladen: {round(eff_days, 1)})."

        def build(r):
            a = [list(x) for x in _agg_vol(base30, secs[r])[:5]]
            if a[0] and a[0][-1] + secs[r] * 1000 > hi30:
                a = [x[:-1] for x in a]
            return tuple(x[1:] for x in a)
        t0, t1 = base30[0][0], base30[0][-1]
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
