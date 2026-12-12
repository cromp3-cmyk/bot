"""Strong Recovery Zones (Pine "Strong Recovery Zones") als eigene Strategie (entry_mode "recovery_zones", Felder rz_*).

Umgesetzt ist nur, was im Pine-Script Signale erzeugt: Pivot-Zonen (Demand/Supply) mit Volumen-Filter, Zonen-Score, Test-/Sweep-Logik,
"SWEEP RECLAIM"- und "REJECTION"-Signale mit Signal-Score, optionalem RSI-Filter, Breaker-Zonen (gebrochene Zonen kippen um) und die bestaetigten Holds (Diamanten).
NICHT umgesetzt (nur Anzeige im Pine): Monte-Carlo-Wahrscheinlichkeiten, Kegel, Labels, Farben/Transparenz, Alerts.
Signal = Kerzenschluss. Long = Signal an einer Demand-Zone, Short = Signal an einer Supply-Zone.
SL/TP/Wechsel/Break-Even kommen aus der gemeinsamen Engine in greenblock.py (EMA-Winkel-Engine)."""
import time
from bisect import bisect_right, insort, bisect_left

# (key, label, kind, default, extra)   kind: num | sel | bool
RZ_SPEC = [
    ("side", "Zonen-Seite", "sel", "both", [("both", "Beide"), ("demand", "Nur Demand (Long)"), ("supply", "Nur Supply (Short)")]),
    ("left", "Pivot links (Kerzen)", "num", 10, (2, 50, 1)),
    ("right", "Pivot rechts (Kerzen)", "num", 3, (1, 20, 1)),
    ("min_vol", "Min. Pivot-Volumen-Rang (%)", "num", 25, (0, 100, 1)),
    ("vol_hi_len", "Volumen-Rang-Fenster", "num", 100, (10, 500, 1)),
    ("height_mode", "Zonenhöhe", "sel", "atr", [("atr", "Normalisierte ATR"), ("band", "Volumen-Docht-Band")]),
    ("height_atr", "Normalisierte Höhe (ATR)", "num", 0.6, (0.05, 10, 0.05)),
    ("min_h", "Band Min-Höhe (ATR)", "num", 0.3, (0.05, 5, 0.05)),
    ("max_h", "Band Max-Höhe (ATR)", "num", 1.0, (0.1, 10, 0.05)),
    ("atr_len", "ATR-Länge", "num", 200, (5, 500, 1)),
    ("max_zones", "Max. Zonen live", "num", 40, (2, 120, 1)),
    ("max_life", "Max. Zonen-Lebensdauer (Kerzen)", "num", 1000, (50, 5000, 10)),
    ("merge_atr", "Min. Zonenabstand (ATR)", "num", 1.0, (0, 10, 0.1)),
    ("break_tol", "Bruch-Toleranz (ATR)", "num", 0.2, (0, 5, 0.05)),
    ("flip", "Gebrochene Zonen in Breaker umkehren", "bool", "true", None),
    ("rec_atr", "Recovery-Ziel (ATR hinter der Zone)", "num", 1.0, (0.2, 6, 0.1)),
    ("test_win", "Test-Fenster (Kerzen)", "num", 20, (3, 200, 1)),
    ("sweep_atr", "Sweep-Tiefe (ATR hinter dem fernen Rand)", "num", 0.15, (0.02, 4, 0.01)),
    ("reclaim", "Sweep-Reclaim-Close", "sel", "far", [("far", "Ferner Rand"), ("mid", "Mittellinie"), ("near", "Naher Rand")]),
    ("wick_min", "Rejection-Docht min. (Anteil der Kerze)", "num", 0.4, (0.1, 0.95, 0.05)),
    ("rsi_on", "RSI-Extrem für Signale verlangen", "bool", "false", None),
    ("rsi_len", "RSI-Länge", "num", 14, (2, 100, 1)),
    ("rsi_win", "RSI-Extrem-Fenster", "num", 8, (1, 60, 1)),
    ("rsi_os", "RSI überverkauft ≤", "num", 40, (5, 50, 1)),
    ("rsi_ob", "RSI überkauft ≥", "num", 60, (50, 95, 1)),
    ("w_vol", "Zonen-Gewicht · Pivot-Volumen", "num", 0.30, (0, 1, 0.05)),
    ("w_dep", "Zonen-Gewicht · Abgang", "num", 0.30, (0, 1, 0.05)),
    ("w_def", "Zonen-Gewicht · Verteidigung", "num", 0.25, (0, 1, 0.05)),
    ("w_swp", "Zonen-Gewicht · Confluence & Sweeps", "num", 0.15, (0, 1, 0.05)),
    ("sweep_norm", "Confluences + Reclaims für vollen Wert", "num", 2.0, (1, 20, 0.5)),
    ("decay_on", "Zonen-Score nachlassen, wenn ignoriert", "bool", "true", None),
    ("decay_bars", "Voller Verfall nach (Leerlauf-Kerzen)", "num", 400, (20, 5000, 10)),
    ("decay_floor", "Verfalls-Untergrenze", "num", 0.7, (0.1, 1, 0.05)),
    ("sig_min", "Min. Signal-Score", "num", 4.5, (0, 10, 0.5)),
    ("sig_zone_min", "Min. Zonen-Score für Signale", "num", 5.0, (0, 10, 0.5)),
    ("vol_len", "Volumen-Basislänge", "num", 20, (2, 500, 1)),
    ("depth_ref", "Grab-Tiefe Referenz (ATR)", "num", 1.0, (0.2, 6, 0.1)),
    ("disp_ref", "Reclaim-Versatz Referenz (ATR)", "num", 1.0, (0.1, 6, 0.1)),
    ("vol_ref", "Volumen-Spitze Referenz (x)", "num", 2.0, (1.1, 8, 0.1)),
    ("tw_depth", "Signal-Gewicht · Grab-Tiefe", "num", 1.0, (0, 3, 0.1)),
    ("tw_wick", "Signal-Gewicht · Rejection-Docht", "num", 1.0, (0, 3, 0.1)),
    ("tw_vol", "Signal-Gewicht · Volumen-Spitze", "num", 1.0, (0, 3, 0.1)),
    ("tw_base", "Signal-Gewicht · Zonen-Score", "num", 1.0, (0, 3, 0.1)),
    ("tw_disp", "Signal-Gewicht · Versatz", "num", 1.0, (0, 3, 0.1)),
    ("tw_speed", "Signal-Gewicht · Tempo", "num", 1.0, (0, 3, 0.1)),
]
RZ_TRADE = [  # Handel (nicht im Pine, weil das Script nur Signale zeigt)
    ("alternate", "Nur Wechsel Long/Short", "sel", "false", [("true", "Ja"), ("false", "Nein")], None),
]


def _f(cfg, k, d):
    try:
        return float(cfg.get(k, d))
    except (TypeError, ValueError):
        return float(d)


def _b(cfg, k, d):
    return str(cfg.get(k, d)).lower() in ("1", "true", "yes", "on")


def rz_params(cfg):
    p = {}
    for key, _lbl, kind, dflt, extra in RZ_SPEC:
        k = "rz_" + key
        if kind == "num":
            lo, hi, _st = extra
            v = max(lo, min(hi, _f(cfg, k, dflt)))
            p[key] = int(v) if isinstance(dflt, int) else v
        elif kind == "bool":
            p[key] = _b(cfg, k, dflt)
        else:
            v = str(cfg.get(k, dflt))
            p[key] = v if v in [x[0] for x in extra] else dflt
    return p


def rz_warm(p):
    return max(p["left"] + p["right"] + 5, min(p["atr_len"], 50) + 5, p["vol_len"] + 5)


def rz_need(p):
    """Wie viele Kerzen live gebraucht werden, damit die Zonen so aussehen wie im Chart (Zonen leben bis zu max_life Kerzen)."""
    return int(min(3000, p["max_life"] + p["left"] + p["right"] + p["atr_len"] + 100))


def _clamp01(x):
    return 0.0 if x < 0 else 1.0 if x > 1 else x


class _Z:
    __slots__ = ("dir", "top", "bot", "born", "last_act", "vol_str", "dep_f", "tests", "wins", "stalls", "sw_wins", "merges", "phase", "armed",
                 "t_start", "t_ext", "swept", "sig_on", "score", "breaker", "flip_req", "brk_disp", "dead", "e_sig", "e_win", "sig_sc", "e_start")

    def __init__(self, d, top, bot, born):
        self.dir, self.top, self.bot, self.born, self.last_act = d, top, bot, born, born
        self.vol_str = self.dep_f = 0.0
        self.tests = self.wins = self.stalls = self.sw_wins = self.merges = self.phase = 0
        self.armed = self.swept = self.sig_on = self.breaker = self.flip_req = self.dead = self.e_sig = self.e_win = self.e_start = False
        self.t_start = 0
        self.t_ext = None
        self.score = self.sig_sc = self.brk_disp = 0.0


def _rma(src, n):
    out = [None] * len(src)
    if len(src) < n:
        return out
    s = sum(src[:n]) / n
    out[n - 1] = s
    for i in range(n, len(src)):
        s = (s * (n - 1) + src[i]) / n
        out[i] = s
    return out


def _series(o, h, l, c, v, p):
    """Alle Serien, die das Pine pro Kerze braucht (ATR, Volumen-Rang, Fluesse, RSI ...)."""
    n = len(c)
    tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, n)]
    atr_r = _rma(tr, p["atr_len"])
    cum, atr = 0.0, [0.0] * n
    for i in range(n):
        cum += h[i] - l[i]
        a = atr_r[i] if atr_r[i] is not None else cum / (i + 1)
        atr[i] = max(a, 1e-9 * max(c[i], 1e-9))
    # Volumen: SMA, hoechstes Volumen im Fenster, 3-Kerzen-Summe und deren Perzentil-Rang
    vl, vh = p["vol_len"], p["vol_hi_len"]
    pre = [0.0]
    for x in v:
        pre.append(pre[-1] + x)
    vol_base = [(pre[i + 1] - pre[i + 1 - vl]) / vl if i >= vl - 1 else None for i in range(n)]
    from collections import deque
    dq, vol_hi = deque(), [None] * n
    for i in range(n):
        while dq and v[dq[-1]] <= v[i]:
            dq.pop()
        dq.append(i)
        while dq[0] <= i - vh:
            dq.popleft()
        if i >= vh - 1:
            vol_hi[i] = v[dq[0]]
    pv3 = [pre[i + 1] - pre[max(0, i - 2)] for i in range(n)]
    pv_rank, win = [0.0] * n, []
    for i in range(n):
        if i >= vh:
            pv_rank[i] = 100.0 * bisect_right(win, pv3[i]) / vh          # Anteil der vorherigen vh Werte <= aktuellem
        insort(win, pv3[i])
        if len(win) > vh:
            del win[bisect_left(win, pv3[i - vh])]
    rng = [h[i] - l[i] for i in range(n)]
    buy_v = [v[i] * (c[i] - l[i]) / rng[i] if rng[i] > 0 else v[i] * 0.5 for i in range(n)]
    sell_v = [v[i] - buy_v[i] for i in range(n)]

    def cs(a):
        r = [0.0]
        for x in a:
            r.append(r[-1] + x)
        return r
    cb, cs_ = cs(buy_v), cs(sell_v)
    cv = pre
    clo, chi = cs([v[i] * min(o[i], c[i]) for i in range(n)]), cs([v[i] * max(o[i], c[i]) for i in range(n)])
    clo_p, chi_p = cs([min(o[i], c[i]) for i in range(n)]), cs([max(o[i], c[i]) for i in range(n)])
    # RSI (RMA)
    gain, loss = [0.0] * n, [0.0] * n
    for i in range(1, n):
        d = c[i] - c[i - 1]
        gain[i], loss[i] = max(d, 0.0), max(-d, 0.0)
    rl = p["rsi_len"]
    rsi = [None] * n
    if n > rl:
        ag, al = sum(gain[1:rl + 1]) / rl, sum(loss[1:rl + 1]) / rl
        rsi[rl] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
        for i in range(rl + 1, n):
            ag, al = (ag * (rl - 1) + gain[i]) / rl, (al * (rl - 1) + loss[i]) / rl
            rsi[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
    w = p["rsi_win"]
    rsi_lo, rsi_hi = [None] * n, [None] * n
    for i in range(n):
        win_ = [x for x in rsi[max(0, i - w + 1):i + 1]]
        if len(win_) == w and all(x is not None for x in win_):
            rsi_lo[i], rsi_hi[i] = min(win_), max(win_)
    return {"atr": atr, "vol_base": vol_base, "vol_hi": vol_hi, "pv_rank": pv_rank, "cb": cb, "cs": cs_, "cv": cv, "clo": clo, "chi": chi,
            "clo_p": clo_p, "chi_p": chi_p, "rsi_lo": rsi_lo, "rsi_hi": rsi_hi}


def _pivots(h, l, left, right):
    """Pivot-High/-Low wie ta.pivothigh/-low: Wert wird erst `right` Kerzen spaeter bekannt. Links strikt, rechts mit Gleichstand erlaubt."""
    n = len(h)
    ph, pl = [None] * n, [None] * n
    for i in range(left + right, n):
        j = i - right
        hv, lv = h[j], l[j]
        if all(hv > h[k] for k in range(j - left, j)) and all(hv >= h[k] for k in range(j + 1, i + 1)):
            ph[i] = hv
        if all(lv < l[k] for k in range(j - left, j)) and all(lv <= l[k] for k in range(j + 1, i + 1)):
            pl[i] = lv
    return ph, pl


def rz_run(o, h, l, c, v, cfg, want_zones=False):
    """Geht alle Kerzen durch. -> dict: buy/sell (Signal auf Kerzenschluss), hold_l/hold_s (bestaetigte Holds = Diamanten), sig_info (Score je Signal),
    zones (Zonen der letzten Kerze, nur wenn want_zones), hist (alle Zonen mit Anfang/Ende fuer den Chart, nur wenn want_zones)."""
    p = rz_params(cfg)
    n = len(c)
    S = _series(o, h, l, c, v, p)
    atr = S["atr"]
    ph, pl = _pivots(h, l, p["left"], p["right"])
    left, right = p["left"], p["right"]
    flow_win = left + right + 1
    rc_mul = 1.0 if p["reclaim"] == "near" else 0.5 if p["reclaim"] == "mid" else 0.0
    sup_on, res_on = p["side"] != "supply", p["side"] != "demand"
    zones, buy, sell = [], [False] * n, [False] * n
    hold_l, hold_s = [False] * n, [False] * n
    sig_info = {}
    hist = []                                             # (zone, start_i, end_i|None) fuer die Chart-Boxen
    z_hist = {}

    def score_of(z, i):
        d_f = (z.wins + 1.2) / (z.tests + 2.0)
        s_f = min((z.sw_wins + z.merges) / p["sweep_norm"], 1.0)
        w_sum = p["w_vol"] + p["w_dep"] + p["w_def"] + p["w_swp"]
        raw = (p["w_vol"] * z.vol_str + p["w_dep"] * z.dep_f + p["w_def"] * d_f + p["w_swp"] * s_f) / w_sum if w_sum > 0 else 0.0
        idle = float(i - z.last_act)
        dec = max(1.0 - (1.0 - p["decay_floor"]) * min(idle / p["decay_bars"], 1.0), p["decay_floor"]) if p["decay_on"] else 1.0
        return min(max(raw * 10.0 * dec, 0.0), 10.0)

    def wsum(arr, i, k):
        return arr[i + 1] - arr[max(0, i + 1 - k)]

    def spawn(d, lvl, i):
        a = atr[i]
        if p["height_mode"] == "atr":
            zt, zb = lvl + p["height_atr"] * a / 2.0, lvl - p["height_atr"] * a / 2.0
        else:
            win_v = wsum(S["cv"], i, flow_win)
            lo_vw = wsum(S["clo"], i, flow_win) / win_v if win_v > 0 else wsum(S["clo_p"], i, flow_win) / min(flow_win, i + 1)
            hi_vw = wsum(S["chi"], i, flow_win) / win_v if win_v > 0 else wsum(S["chi_p"], i, flow_win) / min(flow_win, i + 1)
            raw = (lo_vw - lvl) if d == 1 else (lvl - hi_vw)
            hgt = min(max(raw, p["min_h"] * a), p["max_h"] * a)
            zt, zb = (lvl + hgt, lvl) if d == 1 else (lvl, lvl - hgt)
        vh = S["vol_hi"][i - right] if i - right >= 0 else None
        has_vol = vh is not None and vh > 0
        pv_str = _clamp01(S["pv_rank"][max(i - max(right - 1, 0), 0)] / 100.0) if has_vol else 0.5
        vol_ok = (not has_vol) or pv_str * 100.0 >= p["min_vol"]
        z_mid = (zt + zb) / 2.0
        hit, hit_d = -1, None
        for k, z in enumerate(zones):
            dz = abs((z.top + z.bot) / 2.0 - z_mid)
            if not z.dead and dz < p["merge_atr"] * a and (hit_d is None or dz < hit_d):
                hit, hit_d = k, dz
        if vol_ok and hit >= 0:
            zm = zones[hit]
            if zm.dir == d:
                zm.merges += 1
                zm.last_act = i
                zm.vol_str = max(zm.vol_str, pv_str)
        if vol_ok and hit < 0:
            db, ds = wsum(S["cb"], i, right), wsum(S["cs"], i, right)
            tot = db + ds
            shr = ((db if d == 1 else ds) / tot) if tot > 0 else 0.5
            disp = max(((c[i] - zt) / a) if d == 1 else ((zb - c[i]) / a), 0.0)
            zn = _Z(d, zt, zb, i - right)
            zn.vol_str = pv_str
            zn.dep_f = 0.6 * _clamp01(disp / 1.0) + 0.4 * _clamp01(0.5 + (shr - 0.5) * 2.0)
            zones.append(zn)
            z_hist[id(zn)] = [zn, i - right, None]
            return True
        return False

    def retire(z, i):
        z.dead = True
        h_ = z_hist.get(id(z))
        if h_ and h_[2] is None:
            h_[2] = i

    def sig_score(z, i, wick_fr, far):
        d, a = z.dir, atr[i]
        s_d = _clamp01(((far - z.t_ext) * d) / a / p["depth_ref"]) if z.swept else 0.0
        s_w = _clamp01(wick_fr)
        vb = S["vol_base"][i]
        vs = (v[i] / vb) if (vb and vb > 0) else 1.0
        s_v = _clamp01((vs - 1.0) / max(p["vol_ref"] - 1.0, 0.1))
        s_b = _clamp01(z.score / 10.0)
        s_dp = _clamp01(((c[i] - far) * d) / a / p["disp_ref"])
        s_sp = _clamp01(1.0 - (i - z.t_start) / float(p["test_win"]))
        ws = p["tw_depth"] + p["tw_wick"] + p["tw_vol"] + p["tw_base"] + p["tw_disp"] + p["tw_speed"]
        raw = (p["tw_depth"] * s_d + p["tw_wick"] * s_w + p["tw_vol"] * s_v + p["tw_base"] * s_b + p["tw_disp"] * s_dp + p["tw_speed"] * s_sp) / ws if ws > 0 else 0.0
        return min(max(raw * 10.0, 0.0), 10.0)

    def step(z, i):
        z.e_sig = z.e_win = z.e_start = False
        d, a = z.dir, atr[i]
        near = z.top if d == 1 else z.bot
        far = z.bot if d == 1 else z.top
        probe = l[i] if d == 1 else h[i]
        if z.phase == 2:
            reentry = (near - probe) * d >= 0
            if reentry or i - z.last_act >= p["test_win"]:
                z.phase, z.armed = 0, True
        if z.phase == 0:
            if not z.armed and ((probe - near) * d > 0 or (far - c[i]) * d > p["break_tol"] * a):
                z.armed = True
            if z.armed and (near - probe) * d >= 0:
                z.phase, z.t_start, z.t_ext, z.swept, z.sig_on, z.e_start, z.last_act = 1, i, probe, False, False, True, i
        if z.phase == 1:
            z.t_ext = min(z.t_ext, l[i]) if d == 1 else max(z.t_ext, h[i])
            if not z.swept and (far - probe) * d > p["sweep_atr"] * a:
                z.swept = True
            if (far - c[i]) * d > p["break_tol"] * a:
                z.tests += 1
                z.sig_on = False
                z.last_act = i
                z.brk_disp = (far - c[i]) * d / a
                z.flip_req = p["flip"] and not z.breaker
                retire(z, i)
            else:
                if (not z.sig_on) and z.score >= p["sig_zone_min"]:
                    rng_b = max(h[i] - l[i], 1e-9 * c[i])
                    wick_fr = ((min(o[i], c[i]) - l[i]) / rng_b) if d == 1 else ((h[i] - max(o[i], c[i])) / rng_b)
                    rcl = far + d * rc_mul * (z.top - z.bot)
                    is_recl = z.swept and (c[i] - rcl) * d > 0
                    is_rej = (not z.swept) and (near - probe) * d >= 0 and (c[i] - near) * d > 0 and wick_fr >= p["wick_min"]
                    if p["rsi_on"]:
                        r_ok = (S["rsi_lo"][i] is not None and S["rsi_lo"][i] <= p["rsi_os"]) if d == 1 else (S["rsi_hi"][i] is not None and S["rsi_hi"][i] >= p["rsi_ob"])
                    else:
                        r_ok = True
                    if (is_recl or is_rej) and r_ok:
                        sc = sig_score(z, i, wick_fr, far)
                        if sc >= p["sig_min"]:
                            z.sig_on, z.sig_sc, z.e_sig, z.last_act = True, sc, True, i
                            sig_info[(i, d)] = (sc, is_recl)
                if (c[i] - near) * d >= p["rec_atr"] * a:
                    z.tests += 1
                    z.wins += 1
                    if z.swept:
                        z.sw_wins += 1
                    z.sig_on = False
                    z.phase, z.e_win, z.last_act = 2, True, i
                elif i - z.t_start >= p["test_win"]:
                    z.tests += 1
                    z.stalls += 1
                    z.sig_on = False
                    z.phase, z.armed = 0, False

    def expire(z, i):
        if z.phase == 1:
            z.tests += 1
            z.stalls += 1
            z.sig_on = False
        retire(z, i)

    def flip(o_, i):
        o_mid = (o_.top + o_.bot) / 2.0
        hit, hit_d = -1, None
        for k, z in enumerate(zones):
            dz = abs((z.top + z.bot) / 2.0 - o_mid)
            if not z.dead and dz < p["merge_atr"] * atr[i] and (hit_d is None or dz < hit_d):
                hit, hit_d = k, dz
        if hit >= 0:
            zm = zones[hit]
            if zm.dir == -o_.dir:
                zm.merges += 1
                zm.last_act = i
        else:
            zn = _Z(-o_.dir, o_.top, o_.bot, i)
            zn.breaker, zn.vol_str, zn.dep_f = True, o_.vol_str, _clamp01(o_.brk_disp / 1.0)
            zones.append(zn)
            z_hist[id(zn)] = [zn, i, None]

    warm = rz_warm(p)
    for i in range(n):
        if pl[i] is not None and sup_on:
            spawn(1, pl[i], i)
        if ph[i] is not None and res_on:
            spawn(-1, ph[i], i)
        pend = []
        ev_buy = ev_sell = ev_hb = ev_hs = False
        for z in zones:
            if z.dead:
                continue
            if i - z.born >= p["max_life"]:
                expire(z, i)
            else:
                pre_dir = z.dir
                step(z, i)
                if not z.dead:
                    z.score = score_of(z, i)
                if z.flip_req:
                    pend.append(z)
                if z.e_sig:
                    if pre_dir == 1:
                        ev_buy = True
                    else:
                        ev_sell = True
                if z.e_win:
                    if pre_dir == 1:
                        ev_hb = True
                    else:
                        ev_hs = True
        zones[:] = [z for z in zones if not z.dead]
        for o_ in pend:
            flip(o_, i)
            o_.flip_req = False
        for z in zones:
            if z.breaker and z.born == i:
                z.score = score_of(z, i)
        while len(zones) > p["max_zones"]:
            wi, wk = 0, None
            for k, zc in enumerate(zones):
                key = zc.score + (100.0 if zc.phase == 1 else 0.0)
                if wk is None or key < wk:
                    wk, wi = key, k
            zz = zones.pop(wi)
            expire(zz, i)
        if i >= warm:
            buy[i], sell[i] = ev_buy, ev_sell
            hold_l[i], hold_s[i] = ev_hb, ev_hs
    out = {"buy": buy, "sell": sell, "hold_l": hold_l, "hold_s": hold_s, "sig_info": sig_info, "params": p, "n_zones": len(zones)}
    if want_zones:
        out["zones"] = [(z.dir, z.bot, z.top, z.score, z.born, z.phase, z.breaker) for z in zones]
        out["hist"] = [(zz.dir, zz.bot, zz.top, st_, en_, zz.breaker) for zz, st_, en_ in z_hist.values()]
    return out


def rz_signals(o, h, l, c, v, cfg):
    r = rz_run(o, h, l, c, v, cfg)
    return r["buy"], r["sell"], r


# ============================================================================
# Datenabruf (Binance, mit Volumen) - gleiche Funktionen wie Hoss Kombi
# ============================================================================
async def rz_chart_payload(symbol, cfg, tf):
    """Chart: Kerzen, Signale (▲/▼ mit Signal-Score), bestaetigte Holds als ◆ und die Zonen als Boxen."""
    from greenblock import _res_seconds
    from hosskombi import hk_fetch_vol
    import asyncio
    p = rz_params(cfg)
    res_s = _res_seconds(tf)
    d = await hk_fetch_vol(symbol, tf, 1000, res_s, cfg.get("binance_market_type", "spot"))
    if not d or len(d[4]) < rz_warm(p) + 5:
        return None
    ts, o, h, l, c, v = d
    m = len(c) - 1                                         # die letzte ist die laufende Kerze
    oc, hc, lc, cc, vc = o[:m], h[:m], l[:m], c[:m], v[:m]
    r = await asyncio.to_thread(rz_run, oc, hc, lc, cc, vc, cfg, True)
    alt = str(cfg.get("rz_alternate", "false")).lower() in ("1", "true", "yes", "on")
    markers, last_sig = [], None
    for i in range(m):
        dr = "long" if r["buy"][i] else "short" if r["sell"][i] else None
        if dr is not None and not (alt and dr == last_sig):
            last_sig = dr
            sc, recl = r["sig_info"].get((i, 1 if dr == "long" else -1), (0.0, False))
            markers.append({"time": ts[i] // 1000, "kind": dr, "price": c[i], "text": ("▲ " if dr == "long" else "▼ ") + ("SWEEP " if recl else "REJ ") + f"{sc:.1f}"})
        if r["hold_l"][i]:
            markers.append({"time": ts[i] // 1000, "kind": "hold_long", "price": l[i], "text": "◆"})
        if r["hold_s"][i]:
            markers.append({"time": ts[i] // 1000, "kind": "hold_short", "price": h[i], "text": "◆"})
    t0 = ts[max(0, m - 1000)] // 1000
    t_end = ts[m - 1] // 1000
    boxes = []
    for dr_, bot, top, st_, en_, brk in r["hist"]:
        t1 = ts[max(0, min(st_, m - 1))] // 1000
        t2 = ts[min(en_ if en_ is not None else m - 1, m - 1)] // 1000
        if t2 < t0:
            continue
        boxes.append({"kind": "long" if dr_ == 1 else "short", "bottom": bot, "top": top, "t1": max(t1, t0), "t2": t2, "state": "open" if en_ is None else "closed", "armed": en_ is None})
    off = max(0, len(c) - 1000)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(off, len(c))]
    return {"candles": candles, "wt1": [], "wt2": [], "markers": sorted([mk for mk in markers if mk["time"] >= candles[0]["time"]], key=lambda x: x["time"]),
            "levels": [], "boxes": boxes[-80:], "gb_lines": [], "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": len(c)}


_RZ_CACHE = {}


def _rz_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("rz_")))


async def rz_step(symbol):
    """Live (ca. jede Sekunde): SL/TP gegen den Live-Preis; bei jeder neuen geschlossenen Kerze werden die Zonen neu berechnet und das Signal ausgewertet."""
    import asyncio
    import greenblock as G
    from hosskombi import hk_fetch_vol
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if not cfg["bot_active"] or not st.get("session_started"):
        if now - st.get("rz_hb", 0.0) > 300:
            st["rz_hb"] = now
            why = "Bot nicht gestartet (bot_active aus)" if not cfg["bot_active"] else "nach Neustart/Deploy noch nicht per Start-Knopf gestartet (session_started fehlt)"
            G.debug_log(f"⏸️ [{symbol}] Recovery Zones pausiert: {why} - Stop und dann Start druecken")
        st["rz_last_ts"] = None
        _RZ_CACHE.pop(symbol, None)
        return
    p = G._ea_params(cfg)
    rp = rz_params(cfg)
    resolution = cfg.get("rz_resolution", "5m")
    if not G._ea_res_ok(resolution):
        resolution = "5m"
    res_s = G._res_seconds(resolution)
    price = st.get("last_price")
    if st["position"] is not None:
        await G._ea_sl_tp(symbol, price)
    last = st.get("rz_last_ts")
    cache = _RZ_CACHE.get(symbol)
    if cache is None or last is None or ((res_s <= 60 or (now % res_s) < 8) and now - st.get("rz_fetch_t", 0.0) >= 4):
        data = await hk_fetch_vol(symbol, resolution, rz_need(rp) if res_s >= 60 else min(rz_need(rp), 1500), res_s, cfg.get("binance_market_type", "spot"))
        st["rz_fetch_t"] = now
        if data and len(data[4]) > rz_warm(rp) + 3:
            ts, o, h, l, c = (x[:-1] for x in data[:5])
            v = list(data[5][:-1])
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], _rz_key(cfg))
                if cache is None or cache.get("key") != key:
                    r = await asyncio.to_thread(rz_run, o, h, l, c, v, cfg)
                    cache = {"key": key, "ts": ts, "c": c, "buy": r["buy"], "sell": r["sell"], "info": r["sig_info"], "n_zones": r["n_zones"]}
                    _RZ_CACHE[symbol] = cache
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    if last is not None and ts[-1] <= last:
        if now - st.get("rz_hb", 0.0) > 300:
            st["rz_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Recovery Zones läuft ({resolution}): Position={st['position'] or 'flach'}, Preis={price}, {cache['n_zones']} Zonen")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["rz_last_ts"] = ts[-1]
    if first:
        st["rz_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Recovery Zones gestartet ({resolution}): {cache['n_zones']} Zonen erkannt, wartet auf ein Sweep-Reclaim-/Rejection-Signal")
        return
    for i in new_idx:
        tri = "long" if cache["buy"][i] else "short" if cache["sell"][i] else None
        if tri is None:
            continue
        sc, recl = cache["info"].get((i, 1 if tri == "long" else -1), (0.0, False))
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        G.debug_log(f"🧩 [{symbol}] Recovery Zones: {'SWEEP RECLAIM' if recl else 'REJECTION'} {sc:.1f} an {'Demand' if tri == 'long' else 'Supply'}-Zone -> {tri.upper()}-Signal @ {px}")
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")


async def run_rz_backtest(symbol, cfg, days, exclude_top_n=1):
    """Backtest: Signal auf Kerzenschluss, Einstieg zum Schlusskurs; SL/TP/Wechsel aus der gemeinsamen Engine."""
    import asyncio
    import greenblock as G
    from hosskombi import hk_fetch_vol
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = cfg.get("rz_resolution", "5m")
    if not G._ea_res_ok(resolution):
        resolution = "5m"
    p = G._ea_params(cfg)
    rp = rz_params(cfg)
    res_s = G._res_seconds(resolution)
    want = int(min(max_candles, max(1, days * 86400 // res_s)))
    sec_txt = ""
    if res_s < 60 and want > 20000:
        want = 20000
        sec_txt = f"Bei Sekunden-Zeitrahmen ist der Backtest auf {want} Kerzen (≈ {want * res_s / 86400:.1f} Tage) begrenzt (Binance liefert nur 1-Sekunden-Kerzen, nur Spot). "
    vd = await hk_fetch_vol(symbol, resolution, want, res_s, cfg.get("binance_market_type", "spot"))
    if not vd:
        return {"error": "Keine Kerzen mit Volumen erhalten (Recovery Zones braucht Volumen, Quelle: Binance)."}
    short_txt = sec_txt + f"ACHTUNG: nur {len(vd[4]) - 1} von {want} gewünschten Kerzen erhalten. " if len(vd[4]) - 1 < want * 0.95 else ""
    candles = tuple(x[:-1] for x in vd)
    ts, o, h, l, c, v = candles
    if len(c) < rz_warm(rp) + 50:
        return {"error": "Zu wenig historische Kerzen für die Zonen erhalten."}
    n = len(c)
    r = await asyncio.to_thread(rz_run, o, h, l, c, v, cfg)
    sig = (r["buy"], r["sell"], None, [False] * n, [False] * n, None, None)
    trades, counts = await asyncio.to_thread(G._ea_simulate, candles, cfg, p, sig)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    n_sig = (sum(r["buy"]), sum(r["sell"]))
    n_hold = (sum(r["hold_l"]), sum(r["hold_s"]))
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}STRONG RECOVERY ZONES: Zonen aus Pivots (links {rp['left']}, rechts {rp['right']}, Seite: {rp['side']}), Signal = Sweep-Reclaim oder Rejection an einer Zone "
                f"(Zonen-Score ≥ {rp['sig_zone_min']:g}, Signal-Score ≥ {rp['sig_min']:g}, RSI-Filter {'an' if rp['rsi_on'] else 'aus'}). "
                f"{n_sig[0]} Long-/{n_sig[1]} Short-Signale, {n_hold[0]}/{n_hold[1]} bestätigte Holds (◆). Einstieg zum Schlusskurs, Gegensignal wechselt die Richtung"
                f"{', SL $' + format(p['sl_usd'], 'g') if p['sl_usd'] > 0 else ', kein SL'}{', TP $' + format(p['tp_usd'], 'g') if p['tp_usd'] > 0 else ', kein TP'}. "
                "SL/TP intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst). Pivot-Gleichstand und das Lookback-Limit des Pine (nur die letzten N Kerzen) sind nicht nachgebaut.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }
