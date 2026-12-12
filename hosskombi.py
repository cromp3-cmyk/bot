"""
Hoss Kombi - eigene Strategie: EMA-Winkel-Signal, das nur zaehlt, wenn vorher (je innerhalb der letzten N Kerzen) alle
aktiven Bedingungen erfuellt waren ("Scharfschaltung"):
  1) VWAP Deviation: eine Kerze hat in der Wolke geschlossen (Dev 2 .. Dev 3); unten = Long, oben = Short
  2) OBV-RSI: war ueberverkauft (Long) / ueberkauft (Short)
  3) Wellenanker: war unter -Level (Long) / ueber +Level (Short)
Das Signal selbst (Winkel kreuzt +/-Schwelle), Immer-nur-Wechsel, SL/TP/Break-Even usw. kommen aus der EMA-Winkel-Engine
(greenblock.py, Einstellungen "ea_*" gelten auch hier). Dieses Modul rechnet nur die Scharfschaltung (Pine "Hoss Kombi").
Braucht Volumen, daher nur Zeitrahmen ab 1 Minute.
"""
import math
import time

SRC_CHOICES = ("close", "hlc3", "ohlc4", "hl2")
WAVE_MODES = ("any", "both", "wt1", "wt2")


def _b(cfg, key, default):
    v = cfg.get(key, default)
    return str(v).lower() in ("1", "true", "yes", "on")


def _f(cfg, key, default):
    try:
        v = cfg.get(key, default)
        return float(default) if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return float(default)


def hk_params(cfg):
    ws = cfg.get("hk_wsrc", "close")
    wm = cfg.get("hk_wa_mode", "any")
    return {
        "cloud_on": _b(cfg, "hk_cloud_on", "true"), "cloud_look": max(1, int(_f(cfg, "hk_cloud_look", 10))),
        "ls": _b(cfg, "hk_ls", "false"), "dev_std": str(cfg.get("hk_dev_type", "avg")) == "std",
        "length": max(2, int(_f(cfg, "hk_length", 60))), "beyond3": _b(cfg, "hk_beyond3", "false"),
        "rsi_on": _b(cfg, "hk_rsi_on", "true"), "rsi_len": max(1, int(_f(cfg, "hk_rsi_len", 5))),
        "rsi_hi": _f(cfg, "hk_rsi_hi", 70), "rsi_lo": _f(cfg, "hk_rsi_lo", 30), "rsi_look": max(1, int(_f(cfg, "hk_rsi_look", 10))),
        "wave_on": _b(cfg, "hk_wave_on", "true"), "wa_lvl": _f(cfg, "hk_wa_lvl", 30), "wa_look": max(1, int(_f(cfg, "hk_wa_look", 10))),
        "wa_mode": wm if wm in WAVE_MODES else "any",
        "n1": max(1, int(_f(cfg, "hk_n1", 10))), "n2": max(1, int(_f(cfg, "hk_n2", 21))), "sig": max(1, int(_f(cfg, "hk_sig", 4))),
        "wscale": max(0.5, min(3.0, _f(cfg, "hk_wscale", 1.35))), "wsrc": ws if ws in SRC_CHOICES else "close",
        "tp1_pct": max(1.0, min(100.0, _f(cfg, "hk_tp1_pct", 50))), "be_half": _b(cfg, "hk_be_half", "false"), "mid_pct": max(0.0, _f(cfg, "hk_mid_band_pct", 0.0)), "tp_band": 3 if str(cfg.get("hk_tp_band", "2")) == "3" else 2,
    }


def hk_warm(hp):
    """Kerzen, die mindestens da sein muessen, bis alle aktiven Bedingungen rechnen koennen."""
    return max(hp["length"] + hp["cloud_look"], hp["rsi_len"] + hp["rsi_look"] + 2, (hp["n1"] + hp["n2"]) * 3 + hp["wa_look"]) + 5


def _ema(vals, n):
    a = 2.0 / (n + 1)
    out, prev = [], None
    for v in vals:
        prev = v if prev is None else a * v + (1 - a) * prev
        out.append(prev)
    return out


def _window_any(flags, look):
    """ok[i] = in den letzten `look` Kerzen (inkl. i) war flags wahr (Pine: ta.barssince(flag) < look)."""
    n = len(flags)
    out = [False] * n
    last = None
    for i in range(n):
        if flags[i]:
            last = i
        out[i] = last is not None and i - last < look
    return out


def _roll_extreme(vals, look, use_min):
    """lowest/highest ueber `look` Kerzen (inkl. i); None-Werte werden uebergangen, nur-None = None."""
    n = len(vals)
    out = [None] * n
    for i in range(n):
        best = None
        for j in range(max(0, i - look + 1), i + 1):
            v = vals[j]
            if v is None:
                continue
            if best is None or (v < best if use_min else v > best):
                best = v
        out[i] = best
    return out


def _cloud_flags(c, v, hp):
    """inCloudL / inCloudS je Kerze (volumengewichtetes VWAP-Band, Average oder Standard Deviation)."""
    n = len(c)
    L = hp["length"]
    ls = hp["ls"]
    src = [math.log(x) if (ls and x > 0) else x for x in c]
    px = (lambda z: math.exp(z)) if ls else (lambda z: z)
    in_l, in_s = [False] * n, [False] * n
    bands = {k: [None] * n for k in ("mid", "up2", "up3", "lo2", "lo3")}
    # Praefixsummen fuer VWMean und Std
    s0, s1, s2 = [0.0] * (n + 1), [0.0] * (n + 1), [0.0] * (n + 1)
    for i in range(n):
        s0[i + 1] = s0[i] + v[i]
        s1[i + 1] = s1[i] + v[i] * src[i]
        s2[i + 1] = s2[i] + v[i] * src[i] * src[i]
    for i in range(L - 1, n):
        w = s0[i + 1] - s0[i + 1 - L]
        if w <= 0:
            continue
        mean = (s1[i + 1] - s1[i + 1 - L]) / w
        if hp["dev_std"]:
            var = (s2[i + 1] - s2[i + 1 - L]) / w - mean * mean
            dev = math.sqrt(var) if var > 0 else 0.0
        else:
            acc = 0.0
            for j in range(i - L + 1, i + 1):
                acc += v[j] * abs(src[j] - mean)
            dev = acc / w
        up2, up3 = px(mean + dev * 2), px(mean + dev * 3)
        lo2, lo3 = px(mean - dev * 2), px(mean - dev * 3)
        bands["mid"][i], bands["up2"][i], bands["up3"][i], bands["lo2"][i], bands["lo3"][i] = px(mean), up2, up3, lo2, lo3
        x = c[i]
        in_s[i] = x >= up2 and (hp["beyond3"] or x <= up3)
        in_l[i] = x <= lo2 and (hp["beyond3"] or x >= lo3)
    return in_l, in_s, bands


def _obv_rsi(c, v, n_len):
    n = len(c)
    obv = [0.0] * n
    for i in range(1, n):
        d = c[i] - c[i - 1]
        obv[i] = obv[i - 1] + (v[i] if d > 0 else -v[i] if d < 0 else 0.0)
    out = [None] * n
    if n <= n_len:
        return out
    up = dn = None
    for i in range(1, n):
        ch = obv[i] - obv[i - 1]
        g, ls_ = max(ch, 0.0), max(-ch, 0.0)
        if i < n_len:
            continue
        if i == n_len:             # Seed: Mittel der ersten n_len Aenderungen (wie ta.rma)
            gs = sum(max(obv[k] - obv[k - 1], 0.0) for k in range(1, n_len + 1)) / n_len
            ll = sum(max(obv[k - 1] - obv[k], 0.0) for k in range(1, n_len + 1)) / n_len
            up, dn = gs, ll
        else:
            up = (up * (n_len - 1) + g) / n_len
            dn = (dn * (n_len - 1) + ls_) / n_len
        out[i] = 100.0 if dn == 0 else 0.0 if up == 0 else 100.0 - 100.0 / (1.0 + up / dn)
    return out


def _wave(o, h, l, c, hp):
    n = len(c)
    s = hp["wsrc"]
    src = [(h[i] + l[i] + c[i]) / 3 if s == "hlc3" else (o[i] + h[i] + l[i] + c[i]) / 4 if s == "ohlc4"
           else (h[i] + l[i]) / 2 if s == "hl2" else c[i] for i in range(n)]
    esa = _ema(src, hp["n1"])
    d = _ema([abs(src[i] - esa[i]) for i in range(n)], hp["n1"])
    ci = [(src[i] - esa[i]) / (0.015 * d[i]) if d[i] != 0 else 0.0 for i in range(n)]
    w1 = [x * hp["wscale"] for x in _ema(ci, hp["n2"])]
    w2, run, sg = [], 0.0, hp["sig"]
    for i in range(n):
        run += w1[i]
        if i >= sg:
            run -= w1[i - sg]
        w2.append(run / min(i + 1, sg))
    return w1, w2


def hk_arming(o, h, l, c, v, cfg):
    """Scharfschaltung je Kerze (am Kerzenschluss, inkl. der Kerze selbst): -> (arm_long, arm_short, info, bands)
    info = Einzelbedingungen der LETZTEN Kerze (fuer das Log); bands = VWAP-Mittellinie und Baender je Kerze (fuer die Take-Profits)."""
    hp = hk_params(cfg)
    n = len(c)
    warm = hk_warm(hp)
    ok_l = {"cloud": [True] * n, "rsi": [True] * n, "wave": [True] * n}
    ok_s = {"cloud": [True] * n, "rsi": [True] * n, "wave": [True] * n}
    in_l, in_s, bands = _cloud_flags(c, v, hp)      # die Baender braucht auch der Take-Profit
    if hp["cloud_on"]:
        ok_l["cloud"], ok_s["cloud"] = _window_any(in_l, hp["cloud_look"]), _window_any(in_s, hp["cloud_look"])
    if hp["rsi_on"]:
        r = _obv_rsi(c, v, hp["rsi_len"])
        lo, hi = _roll_extreme(r, hp["rsi_look"], True), _roll_extreme(r, hp["rsi_look"], False)
        ok_l["rsi"] = [x is not None and x < hp["rsi_lo"] for x in lo]
        ok_s["rsi"] = [x is not None and x > hp["rsi_hi"] for x in hi]
    if hp["wave_on"]:
        w1, w2 = _wave(o, h, l, c, hp)
        m = hp["wa_mode"]
        low_src = [min(w1[i], w2[i]) if m == "any" else max(w1[i], w2[i]) if m == "both" else w1[i] if m == "wt1" else w2[i] for i in range(n)]
        high_src = [max(w1[i], w2[i]) if m == "any" else min(w1[i], w2[i]) if m == "both" else w1[i] if m == "wt1" else w2[i] for i in range(n)]
        wl, wh = _roll_extreme(low_src, hp["wa_look"], True), _roll_extreme(high_src, hp["wa_look"], False)
        ok_l["wave"] = [x is not None and x < -hp["wa_lvl"] for x in wl]
        ok_s["wave"] = [x is not None and x > hp["wa_lvl"] for x in wh]
    arm_l = [i >= warm and ok_l["cloud"][i] and ok_l["rsi"][i] and ok_l["wave"][i] for i in range(n)]
    arm_s = [i >= warm and ok_s["cloud"][i] and ok_s["rsi"][i] and ok_s["wave"][i] for i in range(n)]
    last = n - 1
    info = {"long": {k: ok_l[k][last] for k in ok_l}, "short": {k: ok_s[k][last] for k in ok_s}} if n else {}
    return arm_l, arm_s, info, bands


def hk_filter_sig(sig, arm_l, arm_s, instant):
    """Backtest: nur Signale behalten, die scharf waren. Im Sofort-Modus zaehlt die Scharfschaltung der VORHERIGEN Kerze (die laufende ist
    noch nicht geschlossen), sonst die der Signal-Kerze selbst."""
    buy, sell, px, xl, xs, xlp, xsp = sig
    n = len(buy)
    sh = 1 if instant else 0
    nb = [bool(buy[i]) and i - sh >= 0 and arm_l[i - sh] for i in range(n)]
    ns = [bool(sell[i]) and i - sh >= 0 and arm_s[i - sh] for i in range(n)]
    return nb, ns, px, xl, xs, xlp, xsp


NATIVE_TF = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "6h": 21600, "8h": 28800, "12h": 43200, "1d": 86400}


def _pair(symbol):
    s = str(symbol).upper().replace(".P", "")
    return s if s.endswith("USDT") else s + "USDT"


async def hk_fetch_range(symbol, interval, start_ms, end_ms, market_type="spot"):
    """Binance-Kerzen MIT Volumen fuer einen Zeitraum (mit Seitenweise-Abfrage, parallel) -> (ts, o, h, l, c, v) oder None bei Fehler."""
    import aiohttp
    import asyncio
    step = NATIVE_TF[interval] * 1000
    url = "https://fapi.binance.com/fapi/v1/klines" if str(market_type) == "futures" else "https://api.binance.com/api/v3/klines"
    pair = _pair(symbol)
    per = 1000
    starts = list(range(int(start_ms), int(end_ms), per * step))
    rows = {}

    async def one(sess, s0):
        params = {"symbol": pair, "interval": interval, "startTime": s0, "endTime": min(s0 + per * step - 1, int(end_ms)), "limit": per}
        for attempt in range(2):
            try:
                async with sess.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                    if r.status != 200:
                        continue
                    return await r.json()
            except Exception:
                await asyncio.sleep(0.4)
        return None

    try:
        async with aiohttp.ClientSession() as sess:
            for b in range(0, len(starts), 6):
                res = await asyncio.gather(*[one(sess, s0) for s0 in starts[b:b + 6]])
                for data in res:
                    if data is None:
                        return None
                    for k in data:
                        rows[int(k[0])] = (float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]))
    except Exception:
        return None
    if not rows:
        return None
    ts = sorted(rows)
    return ts, [rows[t][0] for t in ts], [rows[t][1] for t in ts], [rows[t][2] for t in ts], [rows[t][3] for t in ts], [rows[t][4] for t in ts]


def _agg_vol(d, res_seconds):
    """1m-Kerzen (mit Volumen) -> Kerzen der Laenge res_seconds (an der Epoche ausgerichtet); die letzte darf unvollstaendig (= laufend) sein."""
    ts, o, h, l, c, v = d
    bucket = res_seconds * 1000
    out_t, out_o, out_h, out_l, out_c, out_v = [], [], [], [], [], []
    cur = None
    for i in range(len(ts)):
        b = ts[i] // bucket
        if b != cur:
            cur = b
            out_t.append(b * bucket); out_o.append(o[i]); out_h.append(h[i]); out_l.append(l[i]); out_c.append(c[i]); out_v.append(v[i])
        else:
            out_h[-1] = max(out_h[-1], h[i]); out_l[-1] = min(out_l[-1], l[i]); out_c[-1] = c[i]; out_v[-1] += v[i]
    return out_t, out_o, out_h, out_l, out_c, out_v


async def hk_fetch_vol(symbol, resolution, count_back, res_seconds, market_type="spot"):
    """Kerzen MIT Volumen -> (ts, o, h, l, c, vol); die letzte ist die laufende Kerze (fehlt sie, wird sie kuenstlich angehaengt).
    Direkt von Binance (beliebig viele Kerzen); Zeitrahmen ausserhalb der Binance-Intervalle (z.B. 8m, 110m) werden aus 1m-Kerzen gebaut.
    Faellt das aus, wird die Bot-Funktion strategies.fetch_candles_binance_vol (max. 1000 Kerzen) benutzt."""
    now_ms = int(time.time() * 1000)
    native = resolution in NATIVE_TF
    base = resolution if native else "1m"
    base_s = NATIVE_TF[base]
    per_candle = max(1, res_seconds // base_s)
    start = now_ms - (count_back + 2) * res_seconds * 1000
    start = start // (res_seconds * 1000) * (res_seconds * 1000)
    d = await hk_fetch_range(symbol, base, start, now_ms, market_type)
    if d is None:
        try:
            from strategies import fetch_candles_binance_vol
            vd = await fetch_candles_binance_vol(symbol, resolution if native else "1m", count_back=min(1000, count_back * per_candle))
        except Exception:
            vd = None
        if not vd or len(vd) < 6 or not vd[0]:
            return None
        d = tuple(list(vd[k]) for k in range(6))
    if not native:
        d = _agg_vol(d, res_seconds)
    ts, o, h, l, c, v = (list(x)[-(count_back + 1):] for x in d)
    step = res_seconds * 1000
    if ts[-1] + step <= now_ms:
        px = c[-1]
        ts.append(ts[-1] + step)
        o.append(px); h.append(px); l.append(px); c.append(px); v.append(0.0)
    return ts, o, h, l, c, v


def hk_bands_at(bands, i, hp):
    """Mittellinie und die beiden gewaehlten Baender (obere/untere) der Kerze i -> dict oder None."""
    if bands is None or i < 0 or i >= len(bands["mid"]) or bands["mid"][i] is None:
        return None
    k = hp["tp_band"]
    mid = bands["mid"][i]
    w = hp["mid_pct"] / 100.0       # Band um die Mittellinie (+/- Prozent): Long-TP1 am unteren, Short-TP1 am oberen Rand
    return {"mid": mid, "mid_lo": mid * (1 - w), "mid_hi": mid * (1 + w), "up": bands["up%d" % k][i], "lo": bands["lo%d" % k][i]}


def hk_ladder(direction, entry, b, hp):
    """Take-Profit-Leiter: TP1 = VWAP-Mittellinie (Teilverkauf, danach SL auf den Einstieg), TP2 = gegenueberliegendes Band (Rest).
    Stufen, die schon hinter dem Einstieg liegen, entfallen. -> [(Preis, Prozent), ...]"""
    if not b:
        return []
    long_ = direction == "long"
    opp = b["up"] if long_ else b["lo"]
    tp1 = b["mid_lo"] if long_ else b["mid_hi"]

    def ok(x, ref):
        return x is not None and ((x > ref) if long_ else (x < ref))
    out = []
    if ok(tp1, entry):
        out.append([tp1, hp["tp1_pct"]])
    if ok(opp, entry) and (not out or ok(opp, out[-1][0])):
        out.append([opp, 100.0])
    if out:
        out[-1][1] = 100.0
    return [(a, p_) for a, p_ in out]


def hk_half_trigger(direction, entry, b):
    """Kurs auf halbem Weg vom Einstieg zum TP1 (Mittellinie bzw. Rand des Bandes darum; nur, wenn das Ziel noch vor dem Kurs liegt), sonst None."""
    if not b or b.get("mid") is None:
        return None
    mid = b["mid_lo"] if direction == "long" else b["mid_hi"]       # TP1-Ziel (Rand des Bandes um die Mittellinie)
    if (direction == "long" and mid <= entry) or (direction == "short" and mid >= entry):
        return None
    return entry + (mid - entry) / 2.0


async def hk_chart_payload(symbol, cfg, tf):
    """Chart: Kerzen (mit Volumen geholt), VWAP-Mittellinie, Band um die Mittellinie, Dev-2-/Dev-3-Baender und die SCHARFEN Signale (L/S wie im Pine).
    Die Linien kommen als gb_lines (das Dashboard macht daraus Overlays)."""
    from greenblock import _ea_params, _res_seconds, ea_signals
    p = _ea_params(cfg)
    hp = hk_params(cfg)
    res_s = _res_seconds(tf)
    d = await hk_fetch_vol(symbol, tf, 1000, res_s, cfg.get("binance_market_type", "spot"))
    if not d or len(d[4]) < hk_warm(hp) + 5:
        return None
    ts, o, h, l, c, v = d
    m = len(c) - 1                                   # die letzte ist die laufende Kerze
    oc, hc, lc, cc, vc = o[:m], h[:m], l[:m], c[:m], v[:m]
    arm_l, arm_s, _info, bands = hk_arming(oc, hc, lc, cc, vc, cfg)
    buy, sell, _xl, _xs, ang, _ema = ea_signals(hc, lc, cc, p, oc)
    markers, last_sig = [], None
    for i in range(m):
        dr = "long" if (buy[i] and arm_l[i]) else "short" if (sell[i] and arm_s[i]) else None
        if dr is None or (buy[i] and sell[i]) or (p["alternate"] and dr == last_sig):
            continue
        last_sig = dr
        markers.append({"time": ts[i] // 1000, "kind": dr, "price": c[i], "text": f"{'L' if dr == 'long' else 'S'} {round(ang[i])}°"})
    w = hp["mid_pct"] / 100.0

    def line(key, label, vals):
        return {"key": key, "label": label, "data": [{"time": ts[i] // 1000, "value": round(vals[i], 8)} for i in range(m) if vals[i] is not None]}
    mid = bands["mid"]
    lines = [line("hk_mid", "VWAP (Mittellinie)", mid)]
    if w > 0:
        lines.append(line("hk_midlo", f"Band -{hp['mid_pct']:g}% (Long-TP1)", [x * (1 - w) if x is not None else None for x in mid]))
        lines.append(line("hk_midhi", f"Band +{hp['mid_pct']:g}% (Short-TP1)", [x * (1 + w) if x is not None else None for x in mid]))
    lines += [line("hk_up2", "Upper Dev 2", bands["up2"]), line("hk_lo2", "Lower Dev 2", bands["lo2"]),
              line("hk_up3", "Upper Dev 3", bands["up3"]), line("hk_lo3", "Lower Dev 3", bands["lo3"])]
    off = max(0, len(c) - 1000)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, len(c))]
    return {"candles": candles, "wt1": [], "wt2": [], "markers": [mk for mk in markers if mk["time"] >= candles[0]["time"]], "levels": [], "boxes": [],
            "gb_lines": lines, "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": len(c)}
