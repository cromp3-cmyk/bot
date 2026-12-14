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
    ("trade_recl", "Einstieg auf SWEEP RECLAIM", "bool", "true", None),
    ("trade_rej", "Einstieg auf REJECTION", "bool", "true", None),
    ("strong_min", "Nur Signale mit Score ab … (0 = alle; im Pine gilt ab 7 als „Strong“)", "num", 0.0, (0, 10, 0.5)),
    ("trade_hold", "Einstieg auf bestätigten Hold ◆ (Demand = Long, Supply = Short)", "bool", "false", None),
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
                 "t_start", "t_ext", "swept", "sig_on", "score", "breaker", "flip_req", "brk_disp", "dead", "e_sig", "e_win", "sig_sc", "e_start", "sig_recl")

    def __init__(self, d, top, bot, born):
        self.dir, self.top, self.bot, self.born, self.last_act = d, top, bot, born, born
        self.vol_str = self.dep_f = 0.0
        self.tests = self.wins = self.stalls = self.sw_wins = self.merges = self.phase = 0
        self.armed = self.swept = self.sig_on = self.breaker = self.flip_req = self.dead = self.e_sig = self.e_win = self.e_start = False
        self.t_start = 0
        self.t_ext = None
        self.score = self.sig_sc = self.brk_disp = 0.0
        self.sig_recl = False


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


def _tf_ms(res):
    from greenblock import _res_seconds
    return int(_res_seconds(res)) * 1000


def rz_zone_tf(cfg, sig_res):
    """Zonen-Zeitrahmen (rz_zone_resolution). 'same' oder kleiner/gleich dem Signal-Zeitrahmen -> derselbe Zeitrahmen wie die Signale (None)."""
    z = str(cfg.get("rz_zone_resolution", "same"))
    if z in ("same", "", sig_res):
        return None
    try:
        if _tf_ms(z) <= _tf_ms(sig_res):
            return None
    except Exception:
        return None
    return z


def rz_run(ltf, htf, cfg, want_zones=False, sig_res=None):
    """Geht alle Kerzen durch. ltf = (ts,o,h,l,c,v) des SIGNAL-Zeitrahmens, htf = Kerzen des ZONEN-Zeitrahmens (oder None = gleicher Zeitrahmen).
    Die Zonen entstehen aus den Pivots der htf-Kerzen (beim Schluss der htf-Kerze); getestet/gesweept/gebrochen werden sie von den ltf-Kerzen.
    Zeitangaben der Zonen (Test-Fenster, Lebensdauer, Verfall) zaehlen in htf-Kerzen. Vor dem ersten ltf-Bar laeuft die Zonen-Logik auf den htf-Kerzen,
    damit alte Zonen ihren Zustand haben. -> dict mit buy/sell/hold_l/hold_s (je ltf-Kerze), sig_info, tgt (Gegenzone je Signal), zones/hist (fuer den Chart)."""
    p = rz_params(cfg)
    lts, lo, lh, ll, lc, lv = ltf
    nl = len(lc)
    if htf is None:
        htf = ltf
        ms_l = ms_h = None
    hts, ho, hh, hl, hc, hv = htf
    nh = len(hc)
    if htf is ltf:
        ms_h = None
    # Kerzenlaenge ableiten (aus den Zeitstempeln, sonst aus der Konfiguration)
    ms_l = (lts[1] - lts[0]) if nl > 1 else 60000
    ms_h = (hts[1] - hts[0]) if nh > 1 else ms_l
    same = htf is ltf
    # Vorlauf: htf-Kerzen, die schon geschlossen waren, bevor die ltf-Kerzen anfangen
    t0 = lts[0]
    n_pre = 0 if same else sum(1 for k in range(nh) if hts[k] + ms_h <= t0)
    pre = list(range(n_pre))
    o = ho[:n_pre] + lo
    h = hh[:n_pre] + lh
    l = hl[:n_pre] + ll
    c = hc[:n_pre] + lc
    v = hv[:n_pre] + lv
    tc = [hts[k] + ms_h for k in pre] + [lts[k] + ms_l for k in range(nl)]       # Schlusszeit jeder Schritt-Kerze
    n = len(c)
    Sh = _series(ho, hh, hl, hc, hv, p)
    Ss = Sh if same else _series(o, h, l, c, v, p)
    ph, pl = _pivots(hh, hl, p["left"], p["right"])
    left, right = p["left"], p["right"]
    flow_win = left + right + 1
    rc_mul = 1.0 if p["reclaim"] == "near" else 0.5 if p["reclaim"] == "mid" else 0.0
    sup_on, res_on = p["side"] != "supply", p["side"] != "demand"
    base_close = hts[0] + ms_h
    zones = []
    buy, sell = [False] * nl, [False] * nl
    hold_l, hold_s = [False] * nl, [False] * nl
    sig_info, tgt, slref = {}, {}, {}
    z_hist = {}
    st = {"a": Sh["atr"][0], "clk": 0.0}
    atr_h = Sh["atr"]

    def score_of(z, clk):
        d_f = (z.wins + 1.2) / (z.tests + 2.0)
        s_f = min((z.sw_wins + z.merges) / p["sweep_norm"], 1.0)
        w_sum = p["w_vol"] + p["w_dep"] + p["w_def"] + p["w_swp"]
        raw = (p["w_vol"] * z.vol_str + p["w_dep"] * z.dep_f + p["w_def"] * d_f + p["w_swp"] * s_f) / w_sum if w_sum > 0 else 0.0
        idle = clk - z.last_act
        dec = max(1.0 - (1.0 - p["decay_floor"]) * min(idle / p["decay_bars"], 1.0), p["decay_floor"]) if p["decay_on"] else 1.0
        return min(max(raw * 10.0 * dec, 0.0), 10.0)

    def wsum(arr, j, k):
        return arr[j + 1] - arr[max(0, j + 1 - k)]

    def spawn(d, lvl, j):
        a = atr_h[j]
        clk = st["clk"]
        if p["height_mode"] == "atr":
            zt, zb = lvl + p["height_atr"] * a / 2.0, lvl - p["height_atr"] * a / 2.0
        else:
            win_v = wsum(Sh["cv"], j, flow_win)
            lo_vw = wsum(Sh["clo"], j, flow_win) / win_v if win_v > 0 else wsum(Sh["clo_p"], j, flow_win) / min(flow_win, j + 1)
            hi_vw = wsum(Sh["chi"], j, flow_win) / win_v if win_v > 0 else wsum(Sh["chi_p"], j, flow_win) / min(flow_win, j + 1)
            raw = (lo_vw - lvl) if d == 1 else (lvl - hi_vw)
            hgt = min(max(raw, p["min_h"] * a), p["max_h"] * a)
            zt, zb = (lvl + hgt, lvl) if d == 1 else (lvl, lvl - hgt)
        vh = Sh["vol_hi"][j - right] if j - right >= 0 else None
        has_vol = vh is not None and vh > 0
        pv_str = _clamp01(Sh["pv_rank"][max(j - max(right - 1, 0), 0)] / 100.0) if has_vol else 0.5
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
                zm.last_act = clk
                zm.vol_str = max(zm.vol_str, pv_str)
        if vol_ok and hit < 0:
            db, ds = wsum(Sh["cb"], j, right), wsum(Sh["cs"], j, right)
            tot = db + ds
            shr = ((db if d == 1 else ds) / tot) if tot > 0 else 0.5
            disp = max(((hc[j] - zt) / a) if d == 1 else ((zb - hc[j]) / a), 0.0)
            zn = _Z(d, zt, zb, float(j - right))
            zn.last_act = float(j - right)
            zn.vol_str = pv_str
            zn.dep_f = 0.6 * _clamp01(disp / 1.0) + 0.4 * _clamp01(0.5 + (shr - 0.5) * 2.0)
            zones.append(zn)
            z_hist[id(zn)] = [zn, hts[max(j - right, 0)], None]
            return True
        return False

    def retire(z, t_ms):
        z.dead = True
        h_ = z_hist.get(id(z))
        if h_ and h_[2] is None:
            h_[2] = t_ms

    def sig_score(z, i, clk, wick_fr, far):
        d, a = z.dir, st["a"]
        s_d = _clamp01(((far - z.t_ext) * d) / a / p["depth_ref"]) if z.swept else 0.0
        s_w = _clamp01(wick_fr)
        vb = Ss["vol_base"][i]
        vs = (v[i] / vb) if (vb and vb > 0) else 1.0
        s_v = _clamp01((vs - 1.0) / max(p["vol_ref"] - 1.0, 0.1))
        s_b = _clamp01(z.score / 10.0)
        s_dp = _clamp01(((c[i] - far) * d) / a / p["disp_ref"])
        s_sp = _clamp01(1.0 - (clk - z.t_start) / float(p["test_win"]))
        ws = p["tw_depth"] + p["tw_wick"] + p["tw_vol"] + p["tw_base"] + p["tw_disp"] + p["tw_speed"]
        raw = (p["tw_depth"] * s_d + p["tw_wick"] * s_w + p["tw_vol"] * s_v + p["tw_base"] * s_b + p["tw_disp"] * s_dp + p["tw_speed"] * s_sp) / ws if ws > 0 else 0.0
        return min(max(raw * 10.0, 0.0), 10.0)

    def step(z, i, clk):
        z.e_sig = z.e_win = z.e_start = False
        d, a = z.dir, st["a"]
        near = z.top if d == 1 else z.bot
        far = z.bot if d == 1 else z.top
        probe = l[i] if d == 1 else h[i]
        if z.phase == 2:
            reentry = (near - probe) * d >= 0
            if reentry or clk - z.last_act >= p["test_win"]:
                z.phase, z.armed = 0, True
        if z.phase == 0:
            if not z.armed and ((probe - near) * d > 0 or (far - c[i]) * d > p["break_tol"] * a):
                z.armed = True
            if z.armed and (near - probe) * d >= 0:
                z.phase, z.t_start, z.t_ext, z.swept, z.sig_on, z.e_start, z.last_act = 1, clk, probe, False, False, True, clk
        if z.phase == 1:
            z.t_ext = min(z.t_ext, l[i]) if d == 1 else max(z.t_ext, h[i])
            if not z.swept and (far - probe) * d > p["sweep_atr"] * a:
                z.swept = True
            if (far - c[i]) * d > p["break_tol"] * a:
                z.tests += 1
                z.sig_on = False
                z.last_act = clk
                z.brk_disp = (far - c[i]) * d / a
                z.flip_req = p["flip"] and not z.breaker
                retire(z, tc[i])
            else:
                if (not z.sig_on) and z.score >= p["sig_zone_min"]:
                    rng_b = max(h[i] - l[i], 1e-9 * c[i])
                    wick_fr = ((min(o[i], c[i]) - l[i]) / rng_b) if d == 1 else ((h[i] - max(o[i], c[i])) / rng_b)
                    rcl = far + d * rc_mul * (z.top - z.bot)
                    is_recl = z.swept and (c[i] - rcl) * d > 0
                    is_rej = (not z.swept) and (near - probe) * d >= 0 and (c[i] - near) * d > 0 and wick_fr >= p["wick_min"]
                    if p["rsi_on"]:
                        r_ok = (Ss["rsi_lo"][i] is not None and Ss["rsi_lo"][i] <= p["rsi_os"]) if d == 1 else (Ss["rsi_hi"][i] is not None and Ss["rsi_hi"][i] >= p["rsi_ob"])
                    else:
                        r_ok = True
                    if (is_recl or is_rej) and r_ok:
                        sc = sig_score(z, i, clk, wick_fr, far)
                        if sc >= p["sig_min"]:
                            z.sig_on, z.sig_sc, z.e_sig, z.last_act = True, sc, True, clk
                            z.sig_recl = is_recl
                if (c[i] - near) * d >= p["rec_atr"] * a:
                    z.tests += 1
                    z.wins += 1
                    if z.swept:
                        z.sw_wins += 1
                    z.sig_on = False
                    z.phase, z.e_win, z.last_act = 2, True, clk
                elif clk - z.t_start >= p["test_win"]:
                    z.tests += 1
                    z.stalls += 1
                    z.sig_on = False
                    z.phase, z.armed = 0, False

    def expire(z, t_ms):
        if z.phase == 1:
            z.tests += 1
            z.stalls += 1
            z.sig_on = False
        retire(z, t_ms)

    def flip(o_, i, clk):
        o_mid = (o_.top + o_.bot) / 2.0
        hit, hit_d = -1, None
        for k, z in enumerate(zones):
            dz = abs((z.top + z.bot) / 2.0 - o_mid)
            if not z.dead and dz < p["merge_atr"] * st["a"] and (hit_d is None or dz < hit_d):
                hit, hit_d = k, dz
        if hit >= 0:
            zm = zones[hit]
            if zm.dir == -o_.dir:
                zm.merges += 1
                zm.last_act = clk
        else:
            zn = _Z(-o_.dir, o_.top, o_.bot, clk)
            zn.breaker, zn.vol_str, zn.dep_f = True, o_.vol_str, _clamp01(o_.brk_disp / 1.0)
            zones.append(zn)
            z_hist[id(zn)] = [zn, tc[i], None]

    warm = rz_warm(p)
    sig_warm = max(p["vol_len"], p["rsi_len"] + p["rsi_win"]) + 5
    jp = 0
    for i in range(n):
        clk = (tc[i] - base_close) / float(ms_h)
        st["clk"] = clk
        while jp < nh and hts[jp] + ms_h <= tc[i]:       # htf-Kerzen, die jetzt geschlossen sind: neue Zonen aus ihren Pivots
            st["clk"] = float(jp)
            if pl[jp] is not None and sup_on:
                spawn(1, pl[jp], jp)
            if ph[jp] is not None and res_on:
                spawn(-1, ph[jp], jp)
            jp += 1
        st["clk"] = clk
        st["a"] = atr_h[jp - 1] if jp > 0 else atr_h[0]
        pend = []
        ev_buy = ev_sell = ev_hb = ev_hs = False
        sl_loc = {}
        for z in zones:
            if z.dead:
                continue
            if clk - z.born >= p["max_life"]:
                expire(z, tc[i])
            else:
                pre_dir = z.dir
                step(z, i, clk)
                if not z.dead:
                    z.score = score_of(z, clk)
                if z.flip_req:
                    pend.append(z)
                if z.e_sig:
                    rec_ = bool(z.sig_recl)
                    ok_ = (p["trade_recl"] if rec_ else p["trade_rej"]) and (p["strong_min"] <= 0 or z.sig_sc >= p["strong_min"])
                    if ok_:
                        sl_loc.setdefault(pre_dir, min(z.bot, z.t_ext) if pre_dir == 1 else max(z.top, z.t_ext))
                        if pre_dir == 1:
                            ev_buy = True
                        else:
                            ev_sell = True
                        sig_info[(i - n_pre, pre_dir)] = (z.sig_sc, rec_)
                if z.e_win:
                    if pre_dir == 1:
                        ev_hb = True
                    else:
                        ev_hs = True
                    if p["trade_hold"]:
                        sl_loc.setdefault(pre_dir, min(z.bot, z.t_ext) if pre_dir == 1 else max(z.top, z.t_ext))
                        if pre_dir == 1:
                            ev_buy = True
                        else:
                            ev_sell = True
                        sig_info.setdefault((i - n_pre, pre_dir), (0.0, "hold"))
        zones[:] = [z for z in zones if not z.dead]
        for o_ in pend:
            flip(o_, i, clk)
            o_.flip_req = False
        for z in zones:
            if z.breaker and z.born == clk:
                z.score = score_of(z, clk)
        while len(zones) > p["max_zones"]:
            wi, wk = 0, None
            for k, zc in enumerate(zones):
                key = zc.score + (100.0 if zc.phase == 1 else 0.0)
                if wk is None or key < wk:
                    wk, wi = key, k
            zz = zones.pop(wi)
            expire(zz, tc[i])
        li = i - n_pre
        if li >= 0 and li >= (0 if same else sig_warm) and clk >= warm:
            buy[li], sell[li] = ev_buy, ev_sell
            hold_l[li], hold_s[li] = ev_hb, ev_hs
            if ev_buy and not ev_sell and 1 in sl_loc:
                slref[(li, 1)] = sl_loc[1]
            if ev_sell and not ev_buy and -1 in sl_loc:
                slref[(li, -1)] = sl_loc[-1]
            if ev_buy and not ev_sell:       # naechste Gegenzone (Supply ueber dem Kurs): ihr naher Rand ist das Ziel
                cand = [z.bot for z in zones if z.dir == -1 and z.bot > c[i]]
                if cand:
                    tgt[(li, 1)] = min(cand)
            if ev_sell and not ev_buy:
                cand = [z.top for z in zones if z.dir == 1 and z.top < c[i]]
                if cand:
                    tgt[(li, -1)] = max(cand)
        elif li >= 0:
            sig_info.pop((li, 1), None)
            sig_info.pop((li, -1), None)
    out = {"buy": buy, "sell": sell, "hold_l": hold_l, "hold_s": hold_s, "sig_info": sig_info, "tgt": tgt, "slref": slref, "params": p, "n_zones": len(zones)}
    if want_zones:
        out["zones"] = [(z.dir, z.bot, z.top, z.score, z.born, z.phase, z.breaker) for z in zones]
        out["hist"] = [(zz.dir, zz.bot, zz.top, st_ms, en_ms, zz.breaker) for zz, st_ms, en_ms in z_hist.values()]
    return out


def rz_ladder(direction, entry, target, tp1_pct):
    """TP1 = halber Weg vom Einstieg zum nahen Rand der Gegenzone (Teilverkauf), TP2 = der Rand der Gegenzone (Berührung reicht, schließt den Rest)."""
    if target is None:
        return []
    long_ = direction == "long"
    if (long_ and target <= entry) or ((not long_) and target >= entry):
        return []
    tp1 = entry + (target - entry) / 2.0
    return [[tp1, max(1.0, min(100.0, float(tp1_pct)))], [target, 100.0]]


def rz_sl_zone_on(cfg):
    return str(cfg.get("rz_sl_mode", "usd")) == "zone"


def rz_zone_sl(direction, entry, ref, buf_pct):
    """SL hinter der Zone bzw. dem Sweep: Long unter dem tiefsten Punkt des Tests (Sweep-Tief oder ferner Zonenrand), Short darueber; + Puffer in %.
    None, wenn das hinter dem Einstieg liegt (dann gilt kein Zonen-SL)."""
    if ref is None:
        return None
    w = max(0.0, buf_pct) / 100.0
    if direction == "long":
        px = ref * (1 - w)
        return px if px < entry else None
    px = ref * (1 + w)
    return px if px > entry else None


def rp_sl_buf(cfg):
    return max(0.0, _f(cfg, "rz_sl_buf_pct", 0.05))


def rz_zone_tp_on(cfg):
    return _b(cfg, "rz_zone_tp", "true")


# ============================================================================
# Datenabruf (Binance, mit Volumen) - gleiche Funktionen wie Hoss Kombi
# ============================================================================
async def _rz_fetch(symbol, cfg, sig_res, n_sig, span_candles=None, need_zone=None):
    """Holt Signal-Kerzen (n_sig) und - falls ein Zonen-Zeitrahmen gewaehlt ist - Zonen-Kerzen, die den gleichen Zeitraum plus Vorlauf abdecken.
    -> (ltf, htf|None, zone_res|None); die jeweils letzte (laufende) Kerze ist schon entfernt."""
    from greenblock import _res_seconds
    from hosskombi import hk_fetch_vol
    mt = cfg.get("binance_market_type", "spot")
    rp = rz_params(cfg)
    zres = rz_zone_tf(cfg, sig_res)
    res_s = _res_seconds(sig_res)
    lv = await hk_fetch_vol(symbol, sig_res, n_sig, res_s, mt)
    if not lv:
        return None
    ltf = tuple(list(x)[:-1] for x in lv)
    if zres is None:
        return ltf, None, None
    zs = _res_seconds(zres)
    need = int(n_sig * res_s / zs) + (need_zone if need_zone is not None else rz_need(rp)) + 5
    hv = await hk_fetch_vol(symbol, zres, min(need, 100_000), zs, mt)
    if not hv:
        return None
    return ltf, tuple(list(x)[:-1] for x in hv), zres


async def rz_chart_payload(symbol, cfg, tf):
    """Chart: Kerzen, Signale (▲/▼ mit Signal-Score), bestaetigte Holds als ◆ und die Zonen als Boxen."""
    import asyncio
    p = rz_params(cfg)
    got = await _rz_fetch(symbol, cfg, tf, 1000)
    if not got:
        return None
    ltf, htf, zres = got
    ts, o, h, l, c, v = ltf
    if len(c) < rz_warm(p) + 5:
        return None
    m = len(c)
    r = await asyncio.to_thread(rz_run, ltf, htf, cfg, True)
    alt = str(cfg.get("rz_alternate", "false")).lower() in ("1", "true", "yes", "on")
    markers, last_sig = [], None
    for i in range(m):
        dr = "long" if r["buy"][i] else "short" if r["sell"][i] else None
        if dr is not None and not (alt and dr == last_sig):
            last_sig = dr
            sc, recl = r["sig_info"].get((i, 1 if dr == "long" else -1), (0.0, False))
            markers.append({"time": ts[i] // 1000, "kind": dr, "price": c[i], "text": ("▲ " if dr == "long" else "▼ ") + ("HOLD" if recl == "hold" else ("SWEEP " if recl else "REJ ") + f"{sc:.1f}")})
        if r["hold_l"][i]:
            markers.append({"time": ts[i] // 1000, "kind": "hold_long", "price": l[i], "text": "◆"})
        if r["hold_s"][i]:
            markers.append({"time": ts[i] // 1000, "kind": "hold_short", "price": h[i], "text": "◆"})
    t0, t_end = ts[0] // 1000, ts[-1] // 1000
    boxes = []
    for dr_, bot, top, st_ms, en_ms, brk in r["hist"]:
        t1 = max(st_ms // 1000, t0)
        t2 = min((en_ms // 1000) if en_ms is not None else t_end, t_end)
        if t2 <= t0 or t1 >= t_end:
            continue
        boxes.append({"kind": "long" if dr_ == 1 else "short", "bottom": bot, "top": top, "t1": t1, "t2": t2, "state": "open" if en_ms is None else "closed", "armed": en_ms is None})
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    # Handelsplan je Signal (Einstieg, SL, TP1, TP2) als Zonen im Chart: SL rot, TPs gruen; Ende = erster Kontakt mit SL/TP2 oder das naechste Gegensignal
    import greenblock as G
    gp = G._ea_params(cfg)
    zone_sl, zone_tp = rz_sl_zone_on(cfg), rz_zone_tp_on(cfg)
    sig_idx = [i for i in range(m) if r["buy"][i] or r["sell"][i]]
    trades_vis, last_dir = [], None
    for k_, i in enumerate(sig_idx):
        d1 = 1 if r["buy"][i] else -1
        dname = "long" if d1 == 1 else "short"
        if alt and dname == last_dir:
            continue
        last_dir = dname
        entry = c[i]
        sl = rz_zone_sl(dname, entry, r["slref"].get((i, d1)), rp_sl_buf(cfg)) if zone_sl else None
        if not zone_sl and gp["sl_usd"] > 0:
            sl = G._gb_levels(dname, entry, (float(cfg.get("margin", 100)) * float(cfg.get("leverage", 10))) / entry, gp)[0]
        lad = rz_ladder(dname, entry, r["tgt"].get((i, d1)), rp_tp1(cfg)) if zone_tp else []
        nxt = sig_idx[k_ + 1] if k_ + 1 < len(sig_idx) else m - 1
        end = m - 1
        for j in range(i + 1, m):
            hit_sl = sl is not None and ((l[j] <= sl) if d1 == 1 else (h[j] >= sl))
            hit_tp2 = len(lad) > 1 and ((h[j] >= lad[1][0]) if d1 == 1 else (l[j] <= lad[1][0]))
            if hit_sl or hit_tp2 or j >= nxt:
                end = j
                break
        trades_vis.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": sl, "tp": lad[0][0] if lad else None, "tp2": lad[1][0] if len(lad) > 1 else None,
                           "kind": dname, "result": ""})
    t_first = candles[0]["time"]
    lb = [t_ for t_ in trades_vis if t_["t1"] >= t_first][-40:]
    return {"lb_trades": lb, "candles": candles, "wt1": [], "wt2": [], "markers": sorted(markers, key=lambda x: x["time"]),
            "levels": [], "boxes": boxes[-80:], "gb_lines": [], "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": m}


_RZ_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _rz_key(cfg):
    return tuple(sorted((k_, str(v_)) for k_, v_ in cfg.items() if k_.startswith("rz_")))


async def rz_step(symbol):
    """Live (ca. jede Sekunde): SL/TP gegen den Live-Preis; bei jeder neuen geschlossenen Signal-Kerze werden die Zonen neu berechnet und das Signal ausgewertet."""
    import asyncio
    import greenblock as G
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and _b(cfg, "rz_autostart", "true"):
        # Nach Deploy/Neustart selbst anlaufen - aber nacheinander (je Coin 20 s versetzt), damit nicht alle Coins gleichzeitig ihre ersten Kerzen holen (IP-Bann-Schutz)
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] Recovery Zones startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] Recovery Zones nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("rz_hb", 0.0) > 300:
            st["rz_hb"] = now
            why = "Bot nicht gestartet (bot_active aus)" if not cfg["bot_active"] else "nach Neustart/Deploy noch nicht per Start-Knopf gestartet (session_started fehlt)"
            G.debug_log(f"⏸️ [{symbol}] Recovery Zones pausiert: {why} - Stop und dann Start druecken")
        st["rz_last_ts"] = None
        _RZ_CACHE.pop(symbol, None)
        return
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
        zres = rz_zone_tf(cfg, resolution)
        n_sig = min(rz_need(rp), 1500) if res_s < 60 or zres else rz_need(rp)
        if zres:
            n_sig = min(n_sig, max(rz_warm(rp) + 60, 400))
        got = await _rz_fetch(symbol, cfg, resolution, n_sig)
        st["rz_fetch_t"] = now
        if got and len(got[0][4]) > rz_warm(rp) + 3:
            ltf, htf, zres = got
            ts, c = ltf[0], ltf[4]
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                key = (ts[-1], htf[0][-1] if htf else 0, _rz_key(cfg))
                if cache is None or cache.get("key") != key:
                    r = await asyncio.to_thread(rz_run, ltf, htf, cfg)
                    cache = {"key": key, "ts": ts, "c": c, "buy": r["buy"], "sell": r["sell"], "info": r["sig_info"], "tgt": r["tgt"], "slref": r["slref"], "n_zones": r["n_zones"], "zres": zres}
                    _RZ_CACHE[symbol] = cache
    if cache is None:
        return
    ts, c = cache["ts"], cache["c"]
    if last is not None and ts[-1] <= last:
        if now - st.get("rz_hb", 0.0) > 300:
            st["rz_hb"] = now
            G.debug_log(f"🟢 [{symbol}] Recovery Zones läuft ({resolution}{', Zonen aus ' + cache['zres'] if cache.get('zres') else ''}): Position={st['position'] or 'flach'}, Preis={price}, {cache['n_zones']} Zonen")
        return
    first = last is None
    new_idx = [len(ts) - 1] if first else [i for i in range(len(ts)) if ts[i] > last]
    st["rz_last_ts"] = ts[-1]
    if first:
        st["rz_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Recovery Zones gestartet ({resolution}{', Zonen aus ' + cache['zres'] if cache.get('zres') else ''}): {cache['n_zones']} Zonen erkannt, wartet auf ein Sweep-Reclaim-/Rejection-Signal")
        return
    for i in new_idx:
        tri = "long" if cache["buy"][i] else "short" if cache["sell"][i] else None
        if tri is None:
            continue
        sc, recl = cache["info"].get((i, 1 if tri == "long" else -1), (0.0, False))
        px = price if (i == len(ts) - 1 and price is not None) else c[i]
        st["rz_target"] = cache["tgt"].get((i, 1 if tri == "long" else -1))
        st["rz_sl_ref"] = cache["slref"].get((i, 1 if tri == "long" else -1))
        G.debug_log(f"🧩 [{symbol}] Recovery Zones: {'BESTÄTIGTER HOLD' if recl == 'hold' else 'SWEEP RECLAIM' if recl else 'REJECTION'} {sc:.1f} an {'Demand' if tri == 'long' else 'Supply'}-Zone -> {tri.upper()}-Signal @ {px}"
                    + (f" (Gegenzone bei {round(st['rz_target'], 6)})" if st.get("rz_target") else " (keine Gegenzone in Sicht)"))
        await G._ea_signal(symbol, tri, False, False, px, None, "Kerzenschluss")


async def run_rz_backtest(symbol, cfg, days, exclude_top_n=1):
    """Backtest: Signal auf Kerzenschluss, Einstieg zum Schlusskurs; TP1 halber Weg zur Gegenzone, TP2 Gegenzone; SL/Wechsel aus der gemeinsamen Engine."""
    import asyncio
    import greenblock as G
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
    got = await _rz_fetch(symbol, cfg, resolution, want)
    if not got:
        return {"error": "Keine Kerzen mit Volumen erhalten (Recovery Zones braucht Volumen, Quelle: Binance)."}
    ltf, htf, zres = got
    ts, o, h, l, c, v = ltf
    short_txt = sec_txt + (f"ACHTUNG: nur {len(c)} von {want} gewünschten Kerzen erhalten. " if len(c) < want * 0.95 else "")
    if len(c) < rz_warm(rp) + 50:
        return {"error": "Zu wenig historische Kerzen für die Zonen erhalten."}
    n = len(c)
    r = await asyncio.to_thread(rz_run, ltf, htf, cfg)
    sig = (r["buy"], r["sell"], None, [False] * n, [False] * n, None, None)
    tp_on = rz_zone_tp_on(cfg)
    lv_fn = (lambda direction, price, i: rz_ladder(direction, price, r["tgt"].get((i, 1 if direction == "long" else -1)), rp_tp1(cfg))) if tp_on else None
    sl_fn = (lambda direction, price, i: rz_zone_sl(direction, price, r["slref"].get((i, 1 if direction == "long" else -1)), rp_sl_buf(cfg))) if rz_sl_zone_on(cfg) else None
    trades, counts = await asyncio.to_thread(G._ea_simulate, ltf, cfg, p, sig, None, lv_fn, None, sl_fn)
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    n_sig = (sum(r["buy"]), sum(r["sell"]))
    n_hold = (sum(r["hold_l"]), sum(r["hold_s"]))
    tp_txt = (f", TP1 = halber Weg zur Gegenzone ({rp_tp1(cfg):g} % Teilverkauf), danach SL auf Einstieg{' +' + format(p['be_plus'], 'g') + ' $' if p['be_plus'] > 0 else ''}, TP2 = Rand der Gegenzone (Berührung)" if tp_on
              else (f", TP ${p['tp_usd']:g}" if p["tp_usd"] > 0 else ", kein TP"))
    return {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round((ts[-1] - ts[0]) / 86_400_000, 1),
        "candles_processed": n, "candle_cap": max_candles, "cache_used": False,
        "note": f"{short_txt}STRONG RECOVERY ZONES: Zonen aus {'Pivots der ' + zres + '-Kerzen' if zres else 'Pivots'} (links {rp['left']}, rechts {rp['right']}, Seite: {rp['side']}), Signale auf {resolution}-Kerzen = Sweep-Reclaim oder Rejection an einer Zone "
                f"(Zonen-Score ≥ {rp['sig_zone_min']:g}, Signal-Score ≥ {rp['sig_min']:g}, RSI-Filter {'an' if rp['rsi_on'] else 'aus'}). "
                f"{n_sig[0]} Long-/{n_sig[1]} Short-Signale, {n_hold[0]}/{n_hold[1]} bestätigte Holds (◆). Einstieg zum Schlusskurs, Gegensignal wechselt die Richtung"
                f"{', SL hinter dem Sweep/der Zone (Puffer ' + format(rp_sl_buf(cfg), 'g') + ' %)' if rz_sl_zone_on(cfg) else ', SL $' + format(p['sl_usd'], 'g') if p['sl_usd'] > 0 else ', kein SL'}{tp_txt}. "
                "SL/TP intrabar über Hoch/Tief (bei beidem in einer Kerze zählt der SL zuerst). Pivot-Gleichstand und das Lookback-Limit des Pine (nur die letzten N Kerzen) sind nicht nachgebaut.",
        "signals_buy": counts["long"], "signals_sell": counts["short"],
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }


def rp_tp1(cfg):
    return max(1.0, min(100.0, _f(cfg, "rz_tp1_pct", 50)))
