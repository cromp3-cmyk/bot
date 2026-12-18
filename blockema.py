"""
blockema.py - eigene Strategie "Block EMA Staffel" (entry_mode "block_ema", Config-Praefix bk_*).
1:1 aus dem Pine "Block EMA Signale (Gruen/Gelb)":
  * Signal: EMA kreuzt eine Blocklinie (gruen oder gelb) - sofort waehrend der Kerze oder bei Kerzenschluss, "nur Wechsel" optional.
  * Einstiegszone A = die durchbrochene Zone, B = naechste GRUENE Zone in Handelsrichtung.
  * TP1/TP2/TP3 = A + (B-A) * 25/50/75 %, End-TP = B - sg*halfG (Unterkante von B bei Buy, Oberkante bei Sell).
  * SL zuerst A - sg*halfG, nach TP1 auf den Einstieg, nach TP2 auf TP1, nach TP3 auf TP2; End-TP schliesst alles.
  * Treffer-Modus: "ema" (die EMA beruehrt die Linie) oder "price" (Hoch/Tief bzw. Live-Kurs).
Bei TP1/TP2/TP3 wird je ein Teil der Position verkauft (bk_tp1_pct.. in % der urspruenglichen Position) und der SL nachgezogen; der End-TP schliesst den Rest.
"""
import asyncio
import math
import time

BK_DEF = {
    "bk_resolution": "5m", "bk_level": "green", "bk_ema_len": 9, "bk_instant": "true", "bk_only_flip": "true",
    "bk_fine_shift": 0, "bk_width_g": 1.0, "bk_width_y": 1.0, "bk_hit_mode": "ema", "bk_autostart": "true", "bk_trigger": "ema", "bk_sl0_on": "true", "bk_sl_usd": 0, "bk_skip_past": "false", "bk_real_entry": "true", "bk_sl_fill": "true", "bk_invert": "false", "bk_be_min": 0, "bk_exec": "touch", "bk_inv_sl_mult": 1.0, "bk_be_plus_usd": 0.2, "bk_nt_ny": "true", "bk_nt_asia": "true", "bk_nt_aus": "true", "bk_nt_lon": "true", "bk_nt_before": 15, "bk_nt_after": 15, "bk_tp1_pct": 25, "bk_tp2_pct": 25, "bk_tp3_pct": 25,
}
# Boersen-Eroeffnungen (Ortszeit, Zeitzone): kein neuer Trade X Min. davor/danach. Sommer-/Winterzeit wird ueber die Zeitzone beruecksichtigt.
BK_MARKETS = {"New York": ("America/New_York", 9, 30), "Asien (Tokio)": ("Asia/Tokyo", 9, 0), "Australien (Sydney)": ("Australia/Sydney", 10, 0), "London": ("Europe/London", 8, 0)}
BK_MARKETS_CFG = [("New York", "bk_nt_ny"), ("Asien (Tokio)", "bk_nt_asia"), ("Australien (Sydney)", "bk_nt_aus"), ("London", "bk_nt_lon")]
_BK_CACHE = {}
_AUTO = {"t": {}, "next": 0.0}


def _num(cfg, k, d):
    try:
        v = cfg.get(k, d)
        return float(v if v not in (None, "") else d)
    except Exception:
        return float(d)


def _flag(cfg, k, d="true"):
    return str(cfg.get(k, d)).lower() in ("true", "1", "yes", "ja")


def bk_params(cfg):
    """-> (p, bp). p = Green-Block-Parameter (nur fuer die Signal-Mathematik), bp = Strategie-Parameter."""
    import greenblock as G
    yellow = cfg.get("bk_level", "green") == "yellow"
    wg = max(0.1, min(5.0, _num(cfg, "bk_width_g", 1.0)))
    wy = max(0.1, min(5.0, _num(cfg, "bk_width_y", 1.0)))
    gcfg = {
        "gb_level": "yellow" if yellow else "green", "gb_ema_len": int(_num(cfg, "bk_ema_len", 9)),
        "gb_instant": _flag(cfg, "bk_instant"), "gb_only_flip": _flag(cfg, "bk_only_flip"),
        "gb_fine_shift": int(_num(cfg, "bk_fine_shift", 0)), "gb_width": wy if yellow else wg,
        "gb_always_in": "off", "gb_exit_mode": "flip", "gb_direction_mode": "both", "gb_wf_on": False, "gb_invert": False,
    }
    close_trig = cfg.get("bk_trigger", "ema") == "close"
    if close_trig:                       # Kurs statt EMA: Kerzenschluss ueber/unter der Signallinie (EMA-Laenge 1 = Schlusskurs), nur bei Kerzenschluss
        gcfg["gb_ema_len"] = 1
        gcfg["gb_instant"] = False
    p = G._gb_params(gcfg)
    inv = _flag(cfg, "bk_invert", "false")
    if inv:
        p["width"] = -p["width"]          # Signal-Mathematik spiegeln: BUY = EMA kreuzt die UNTERE Zonenkante nach oben, SELL = die OBERE Kante nach unten
    bp = {"be_min": max(0.0, _num(cfg, "bk_be_min", 0)), "exec_close": cfg.get("bk_exec", "touch") == "close", "inv": inv, "inv_sl": max(0.0, _num(cfg, "bk_inv_sl_mult", 1.0)), "yellow": yellow, "wg": wg, "wy": wy, "fine": p["fine"], "ema": p["ema"], "instant": p["instant"],
          "pcts": [max(0.0, min(100.0, _num(cfg, "bk_tp1_pct", 25))), max(0.0, min(100.0, _num(cfg, "bk_tp2_pct", 25))), max(0.0, min(100.0, _num(cfg, "bk_tp3_pct", 25)))],
          "sl0": _flag(cfg, "bk_sl0_on"), "sl_usd": max(0.0, _num(cfg, "bk_sl_usd", 0)), "skip": _flag(cfg, "bk_skip_past", "false"), "gap": _flag(cfg, "bk_real_entry", "true"), "sl_fill": _flag(cfg, "bk_sl_fill", "true"), "be_plus": max(0.0, _num(cfg, "bk_be_plus_usd", 0.2)),
          "nt": [m for m, k in BK_MARKETS_CFG if _flag(cfg, k)], "nt_b": max(0.0, _num(cfg, "bk_nt_before", 15)), "nt_a": max(0.0, _num(cfg, "bk_nt_after", 15)),
          "hit": "price" if (close_trig or cfg.get("bk_hit_mode", "ema") == "price") else "ema", "a": 2.0 / (p["ema"] + 1), "close": close_trig}
    return p, bp


def bk_blocked(t0_ms, t1_ms, bp):
    """Ueberschneidet [t0, t1] (ms) das Sperrfenster rund um eine Boersen-Eroeffnung (Mo-Fr, Ortszeit)? -> Name des Marktes oder None."""
    if not bp["nt"]:
        return None
    import datetime as _dt
    from zoneinfo import ZoneInfo
    for name in bp["nt"]:
        tzn, hh, mm = BK_MARKETS[name]
        tz = ZoneInfo(tzn)
        d0 = _dt.datetime.fromtimestamp(t0_ms / 1000.0, tz).date()
        for k in (-1, 0, 1):
            day = d0 + _dt.timedelta(days=k)
            if day.weekday() >= 5:
                continue
            op = _dt.datetime(day.year, day.month, day.day, hh, mm, tzinfo=tz).timestamp() * 1000.0
            if t0_ms <= op + bp["nt_a"] * 60000.0 and t1_ms >= op - bp["nt_b"] * 60000.0:
                return name
    return None


def _past_tp1(direction, entry, lv):
    """Liegt der Einstiegskurs schon auf oder hinter TP1?"""
    return lv is not None and ((direction == "long" and entry >= lv["tps"][0]) or (direction == "short" and entry <= lv["tps"][0]))


def bk_levels(direction, line, bp):
    """Zonen-Leiter zu einem Signal. line = die gekreuzte Blocklinie. -> dict(entry_zone, B, sl0, tps[3], final) oder None."""
    import greenblock as G
    sg = 1 if direction == "long" else -1
    div_s = 100.0 if bp["yellow"] else 10.0
    unit_s = G._unit(line, bp["fine"], div_s)
    half_s = 0.02 * unit_s * (bp["wy"] if bp["yellow"] else bp["wg"])
    A = line + sg * half_s if bp.get("inv") else line - sg * half_s      # Mitte der Zone (normal: durchbrochen, gespiegelt: die gerade betretene)
    unit_g = G._unit(A, bp["fine"], 10.0)
    half_g = 0.02 * unit_g * bp["wg"]
    cs = G._gb_zone_centers(A, bp["fine"], 10.0)
    tol = unit_g * 1e-6
    ahead = [c for c in cs if c > A + tol] if sg > 0 else [c for c in reversed(cs) if c < A - tol]
    if not ahead:
        return None
    B = ahead[0]
    tps = [A + (B - A) * k / 4.0 for k in (1, 2, 3)]
    return {"A": A, "B": B, "sl0": ((A - sg * (half_g + 2.0 * half_g * bp.get("inv_sl", 1.0))) if bp.get("inv") else (A - sg * half_g)) if bp["sl0"] else None, "tps": tps, "final": B - sg * half_g, "half_g": half_g, "line": line}


def _be_px(direction, entry, size, plus_usd):
    """Break-Even-Preis: Einstieg, um plus_usd ($ Gewinn der Restposition) ins Plus verschoben."""
    if plus_usd > 0 and size and size > 0:
        return entry + (1 if direction == "long" else -1) * plus_usd / size
    return entry


def _sl_fill(d, entry, lv, bp):
    """SL relativ zum echten Einstieg (bk_sl_fill): der geplante Abstand Linie -> Zonen-SL wird auf den tatsaechlichen Einstiegskurs uebertragen,
    damit ein schlechterer Fill (Kurslücke/Slippage/Nachlauf) den SL nicht naeher an den Einstieg schiebt als geplant."""
    if not bp.get("sl_fill") or not lv or lv.get("sl0") is None or lv.get("line") is None:
        return
    sg = 1 if d == "long" else -1
    dist = sg * (lv["line"] - lv["sl0"])
    if dist > 0:
        lv["sl0"] = entry - sg * dist


def _fix_sl(d, entry, size, lv, bp):
    """Fester $-Stop-Loss (bk_sl_usd, 0 = aus): SL so, dass die Position hoechstens diesen Betrag verliert. Gilt bis TP1 zusammen mit dem Zonen-SL (der naehere zaehlt)."""
    u = bp.get("sl_usd", 0.0)
    if not lv or u <= 0 or not size or size <= 0:
        return
    px = entry - u / size if d == "long" else entry + u / size
    s0 = lv["sl0"]
    lv["sl0"] = px if s0 is None else (max(s0, px) if d == "long" else min(s0, px))


def _sl_now(stage, tbe, entry, lv, be):
    """SL-Stand: wie _sl_after, aber vor TP1 nach der Zeit-Regel (tbe) schon auf dem Einstieg (+ Aufschlag)."""
    if stage == 0 and tbe:
        return be
    return _sl_after(stage, entry, lv, be)


def _sl_after(stage, entry, lv, be=None):
    """SL nach 'stage' erreichten TPs: 0 = Zonen-SL, 1 = Einstieg (+ kleiner Aufschlag), 2 = TP1, 3 = TP2."""
    return lv["sl0"] if stage == 0 else (be if be is not None else entry) if stage == 1 else lv["tps"][stage - 2]


# ============================================================================
# SIGNALE
# ============================================================================
def _entry_px(d, px, o, c, bp):
    """Einstiegskurs im Backtest. Mit 'realistisch' (bk_real_entry) fuellt eine Kerze, die schon jenseits der Linie eroeffnet (Luecke), zum Eroeffnungskurs
    (Long: max(Linie, Open), Short: min(Linie, Open)) - wie eine Stop-Order. Ohne: genau am Treffpunkt der EMA (optimistisch)."""
    p0 = px if px is not None else c
    if bp.get("gap") and px is not None and o is not None:
        return max(p0, o) if d == "long" else min(p0, o)
    return p0


def bk_signals(h, l, c, p, bp):
    import greenblock as G
    if bp["instant"]:
        buy, sell, px, lines = G.gb_signals_instant(h, l, c, p)
        return buy, sell, px, lines
    buy, sell, ema = G.gb_signals(c, p)
    lines = [(G._gb_line(ema, i, "long" if buy[i] else "short", p) if (buy[i] or sell[i]) else None) for i in range(len(buy))]
    return buy, sell, None, lines


# ============================================================================
# BACKTEST
# ============================================================================
def bk_simulate(candles, cfg, buy, sell, px, lines, start_i, p, bp):
    import greenblock as G
    ts, o_, h, l, c = candles[0], candles[1], candles[2], candles[3], candles[4]
    n = len(c)
    margin, leverage = cfg["margin"], cfg["leverage"]
    a = bp["a"]
    ema = G._ema(c, bp["ema"])
    res_ms = (ts[1] - ts[0]) if n > 1 else 60000
    trades, pos = [], None
    ema_mode = bp["hit"] == "ema"

    def open_pos(d, price, i):
        lv = bk_levels(d, lines[i], bp) if lines[i] is not None else None
        _sl_fill(d, price, lv, bp)
        _fix_sl(d, price, margin * leverage / price, lv, bp)
        return {"dir": d, "entry": price, "size": margin * leverage / price, "size0": margin * leverage / price, "i": i, "lv": lv, "stage": 0,
                "sl": lv["sl0"] if lv else None}

    for i in range(max(start_i, 1), n):
        if pos is not None and pos["i"] < i and pos["lv"]:
            prev = ema[i - 1]
            cm = bp["exec_close"]                          # TP/SL nur bei Kerzenschluss: der Schlusskurs ersetzt Hoch/Tief
            hv, lw = (c[i], c[i]) if cm else (h[i], l[i])
            hi = a * hv + (1 - a) * prev if ema_mode else hv
            lo = a * lw + (1 - a) * prev if ema_mode else lw
            d, lv, e = pos["dir"], pos["lv"], pos["entry"]
            long_ = d == "long"
            if bp["be_min"] > 0 and pos["stage"] == 0 and not pos.get("tbe") and ts[i] - ts[pos["i"]] >= bp["be_min"] * 60000.0 and ((c[i - 1] >= e) if long_ else (c[i - 1] <= e)):
                pos["tbe"] = True                          # Zeit-Regel: nach X Minuten (und im Plus) SL auf den Einstieg
                pos["sl"] = _be_px(d, e, pos["size"], bp["be_plus"])
            if pos["sl"] is not None and ((long_ and lo <= pos["sl"]) or (not long_ and hi >= pos["sl"])):
                nm = ("BREAKEVEN" if pos.get("tbe") else "SL") if pos["stage"] == 0 else "BREAKEVEN" if pos["stage"] == 1 else f"SL-TP{pos['stage'] - 1}"
                G._bt_close_trade(trades, d, e, (c[i] if cm else pos["sl"]), pos["size"], i, pos["i"], "BK-" + nm, ts=ts)
                pos = None
            else:
                ext = hi if long_ else lo
                pok = (hv >= e) if long_ else (lw <= e)      # ein TP wird nie im Minus ausgefuehrt: der Kurs muss mindestens den Einstieg erreichen
                if pok and ((long_ and ext >= lv["final"]) or (not long_ and ext <= lv["final"])):
                    G._bt_close_trade(trades, d, e, (c[i] if cm else (max(lv["final"], e) if long_ else min(lv["final"], e))), pos["size"], i, pos["i"], "BK-TP", ts=ts)   # lag der Kurs beim Einstieg schon jenseits des Ziels, wird zum Einstiegskurs (nicht schlechter) ausgefuehrt
                    pos = None
                else:
                    while pok and pos["stage"] < 3 and ((long_ and ext >= lv["tps"][pos["stage"]]) or (not long_ and ext <= lv["tps"][pos["stage"]])):
                        k = pos["stage"]
                        cs = min(pos["size"], pos["size0"] * bp["pcts"][k] / 100.0)
                        if cs > 0:
                            G._bt_close_trade(trades, d, e, (c[i] if cm else (max(lv["tps"][k], e) if long_ else min(lv["tps"][k], e))), cs, i, pos["i"], f"BK-TP{k + 1}", ts=ts)
                            pos["size"] -= cs
                        pos["stage"] += 1
                    pos["sl"] = _sl_now(pos["stage"], pos.get("tbe"), e, lv, _be_px(d, e, pos["size"], bp["be_plus"]))
        tri = None if (buy[i] and sell[i]) else "long" if buy[i] else "short" if sell[i] else None
        if tri is None:
            continue
        price = _entry_px(tri, px[i] if px is not None else None, o_[i], c[i], bp)
        if pos is not None and pos["dir"] == tri:
            continue
        if bp["nt"] and bk_blocked(ts[i], ts[i] + res_ms, bp):
            continue                        # Sperrzeit um eine Boersen-Eroeffnung: kein neuer Trade / kein Flip
        if bp["skip"] and lines[i] is not None and _past_tp1(tri, price, bk_levels(tri, lines[i], bp)):
            continue                        # Einstieg liegt schon hinter TP1: Signal uebersprungen
        if pos is not None:
            G._bt_close_trade(trades, pos["dir"], pos["entry"], price, pos["size"], i, pos["i"], "BK-FLIP", ts=ts)
        pos = open_pos(tri, price, i)
    if pos is not None:
        G._bt_close_trade(trades, pos["dir"], pos["entry"], c[n - 1], pos["size"], n - 1, pos["i"], "END-OF-BACKTEST", ts=ts)
    return trades


async def run_bk_backtest(symbol, cfg, days, exclude_top_n=1):
    import greenblock as G
    max_candles = G.BACKTEST_MAX_CANDLES.get("green_block", 100_000)
    resolution = cfg.get("bk_resolution", "5m")
    if resolution in G.SUB_MINUTE_RESOLUTIONS:
        max_candles = min(max_candles, 5000)
    p, bp = bk_params(cfg)
    candles, err = await G._fetch_cached_mo7_backtest_candles(symbol, resolution, days, max_candles, market_type=cfg.get("binance_market_type", "spot"))
    if err:
        return {"error": err}
    warm = G._gb_warm(p)
    if not candles or len(candles[4]) < warm + 50:
        return {"error": f"Zu wenig historische Kerzen für einen aussagekräftigen Backtest erhalten (mind. ~{warm + 50} nötig)."}
    ts = candles[0]
    buy, sell, px, lines = await asyncio.to_thread(bk_signals, candles[2], candles[3], candles[4], p, bp)
    trades = bk_simulate(candles, cfg, buy, sell, px, lines, warm, p, bp)
    n_sig = n_past = 0
    for i in range(warm, len(buy)):
        if buy[i] != sell[i] and lines[i] is not None:
            d_ = "long" if buy[i] else "short"
            n_sig += 1
            if _past_tp1(d_, _entry_px(d_, px[i] if px is not None else None, candles[1][i], candles[4][i], bp), bk_levels(d_, lines[i], bp)):
                n_past += 1
    skip_txt = f" Einstieg schon hinter TP1: bei {n_past} von {n_sig} Signalen ({(100.0 * n_past / n_sig) if n_sig else 0:.0f} %) - " + ("diese wurden übersprungen." if bp["skip"] else "Option „überspringen“ ist aus.")
    stats = G.summarize_backtest_trades(trades, exclude_top_n)
    stats["gross_profit_usd"] = round(sum(t["pnl"] for t in trades if t["pnl"] > 0), 2)     # Summe aller Gewinne
    stats["gross_loss_usd"] = round(sum(t["pnl"] for t in trades if t["pnl"] < 0), 2)       # Summe aller Verluste
    from collections import Counter
    rc = Counter(t["reason"] for t in trades)
    n_pos = len({(t.get("entry_ts"), t["dir"]) for t in trades})
    hits = [("TP1", "BK-TP1"), ("TP2", "BK-TP2"), ("TP3", "BK-TP3"), ("End-TP", "BK-TP"), ("SL", "BK-SL"), ("Break-even", "BK-BREAKEVEN"), ("SL auf TP1", "BK-SL-TP1"), ("SL auf TP2", "BK-SL-TP2"), ("Flip", "BK-FLIP")]
    stats["bk_positions"] = n_pos
    stats["bk_hits"] = [{"name": nm, "n": rc.get(k, 0), "pct": round(100.0 * rc.get(k, 0) / n_pos, 1) if n_pos else 0.0} for nm, k in hits]
    usable_days = (ts[-1] - ts[warm]) / 86_400_000 if warm < len(ts) else 0
    result = {
        "symbol": symbol, "entry_mode": "ema_angle", "resolution": resolution,
        "requested_days": days, "actual_days_covered": round(usable_days, 1),
        "candles_processed": len(ts) - warm, "candle_cap": max_candles, "cache_used": False,
        "note": f"Block EMA Staffel ({'gelb' if bp['yellow'] else 'grün'}, {'Kurs: Kerze schließt über/unter der Linie' if bp['close'] else 'EMA ' + str(bp['ema'])}, {'sofort' if bp['instant'] else 'Kerzenschluss'}); "
                f"Treffer: {'EMA berührt die Linie' if bp['hit'] == 'ema' else 'Kurs (Hoch/Tief)'}; SL: Zone → Einstieg → TP1 → TP2, End-TP = nächste grüne Zone. Teilverkauf bei TP1/TP2/TP3: {bp['pcts'][0]:g}/{bp['pcts'][1]:g}/{bp['pcts'][2]:g} % der Position, Rest am End-TP." + skip_txt,
        "signals_buy": sum(buy[warm:]), "signals_sell": sum(sell[warm:]),
        "stats": stats,
        "stats_long": G.summarize_backtest_trades([t for t in trades if t["dir"] == "long"], exclude_top_n),
        "stats_short": G.summarize_backtest_trades([t for t in trades if t["dir"] == "short"], exclude_top_n),
        "trades": trades,
    }
    try:
        result["chart"], result["chart_trades"] = G.bt_chart_for(candles, trades, p, label_ema=not bp["close"])
    except Exception as e:
        G.debug_log(f"⚠️ Backtest-Chart nicht erstellt: {e}")
    return result


# ============================================================================
# LIVE
# ============================================================================
def _set_dash(st, pos, lv):
    """Anzeige im Dashboard (SL-/TP-Linien) ueber die ea_*-Felder."""
    st["ea_sl_price"] = pos["sl"]
    st["ea_tps"] = list(lv["tps"]) + [lv["final"]]
    st["ea_tp_pcts"] = [100.0] * 4
    st["ea_tp_done"] = pos["stage"]
    st["ea_tp_price"] = None


async def _bk_exit_check(symbol, st, price, a, prev_ema, hit_ema, run_id, G, bp_pcts, bp_plus=0.0):
    lvs = st.get("bk_lv")
    pos_dir = st["position"]
    if not lvs or pos_dir is None or price is None or prev_ema is None:
        return
    if run_id is not None and lvs.get("run_id") == run_id:
        return                              # Treffer erst NACH der Einstiegskerze (wie im Pine)
    m = a * price + (1 - a) * prev_ema if hit_ema else price
    long_ = pos_dir == "long"
    lv, e = lvs["lv"], lvs["entry"]
    if lvs["sl"] is not None and ((long_ and m <= lvs["sl"]) or (not long_ and m >= lvs["sl"])):
        nm = ("BREAKEVEN" if lvs.get("tbe") else "SL") if lvs["stage"] == 0 else "BREAKEVEN" if lvs["stage"] == 1 else f"SL-TP{lvs['stage'] - 1}"
        G.debug_log(f"🚪 [{symbol}] Block EMA {nm}: {pos_dir.upper()} @ {price} (SL {round(lvs['sl'], 6)}, {'EMA' if hit_ema else 'Kurs'} {round(m, 6)})")
        await G.execute_exit(symbol, price, "BK-" + nm)
        if st["position"] is None:
            st["bk_lv"] = None
            G._ea_clear_levels(st)
        return
    pok = (price >= e) if long_ else (price <= e)      # ein TP wird nie im Minus ausgefuehrt (bei EMA-Treffer kann der Kurs sonst unter dem Einstieg liegen)
    if pok and ((long_ and m >= lv["final"]) or (not long_ and m <= lv["final"])):
        G.debug_log(f"🎯 [{symbol}] Block EMA End-TP (nächste grüne Zone): {pos_dir.upper()} @ {price} (Ziel {round(lv['final'], 6)})")
        await G.execute_exit(symbol, price, "BK-TP")
        if st["position"] is None:
            st["bk_lv"] = None
            G._ea_clear_levels(st)
        return
    moved = False
    while pok and lvs["stage"] < 3 and ((long_ and m >= lv["tps"][lvs["stage"]]) or (not long_ and m <= lv["tps"][lvs["stage"]])):
        k = lvs["stage"]
        pct = bp_pcts[k]
        rem = lvs.get("rem", 100.0)
        if pct > 0 and pct < rem - 0.01:
            if not await G.execute_partial_exit(symbol, price, pct / rem, f"BK-TP{k + 1}"):
                break
            lvs["rem"] = rem - pct
            G.debug_log(f"💰 [{symbol}] Block EMA TP{k + 1}: {pct:g} % der Position verkauft")
        lvs["stage"] += 1
        moved = True
        G.debug_log(f"📡 [{symbol}] Block EMA TP{lvs['stage']} erreicht ({round(lv['tps'][lvs['stage'] - 1], 6)}) - SL → {'Einstieg' if lvs['stage'] == 1 else 'TP' + str(lvs['stage'] - 1)}")
    if moved:
        lvs["sl"] = _sl_now(lvs["stage"], lvs.get("tbe"), e, lv, _be_px(pos_dir, e, st.get("total_coin_size") or 0, bp_plus))
        _set_dash(st, lvs, lv)


async def _bk_enter(symbol, tri, price, line, bp, G, how):
    b = G.BOTS[symbol]
    st = b["state"]
    lv = bk_levels(tri, line, bp) if line is not None else None
    pos = st["position"]
    if pos != tri and bp["skip"] and _past_tp1(tri, price, lv):
        G.debug_log(f"⏭️ [{symbol}] Block EMA: {tri.upper()}-Signal übersprungen - Kurs {round(price, 6)} liegt schon hinter TP1 ({round(lv['tps'][0], 6)})")
        return
    if pos != tri and bp["nt"]:
        nm_ = bk_blocked(time.time() * 1000.0, time.time() * 1000.0, bp)
        if nm_:
            G.debug_log(f"⏳ [{symbol}] Block EMA: {tri.upper()}-Signal ignoriert - Sperrzeit um die {nm_}-Eröffnung (±{bp['nt_b']:g}/{bp['nt_a']:g} Min.)")
            return
    if lv is None:
        G.debug_log(f"⚠️ [{symbol}] Block EMA: keine Zone für das {tri.upper()}-Signal gefunden - übersprungen")
        return
    if pos is None:
        G.debug_log(f"📡 [{symbol}] Block EMA Einstieg ({how}): {tri.upper()} @ {price} | Zone {round(lv['A'], 6)} → nächste grüne Zone {round(lv['B'], 6)}")
        await G.execute_entry(symbol, tri, price, is_add_on=False)
    elif pos != tri:
        G.debug_log(f"🔄 [{symbol}] Block EMA Flip ({how}): {pos.upper()} → {tri.upper()} @ {price}")
        if not await G.execute_reverse(symbol, price, "BK-FLIP", size_multiplier=1.0):
            return
    else:
        return
    if st["position"] is not None:
        entry = st.get("avg_entry_price") or price
        run_id = st.get("bk_run_id")
        _cfg_ = b["config"]
        _sl_fill(tri, entry, lv, bp)
        _fix_sl(tri, entry, st.get("total_coin_size") or (float(_cfg_.get("margin", 100)) * float(_cfg_.get("leverage", 10))) / entry, lv, bp)
        st["bk_lv"] = {"lv": lv, "entry": entry, "stage": 0, "sl": lv["sl0"], "run_id": run_id, "rem": 100.0, "t0": time.time()}
        _set_dash(st, st["bk_lv"], lv)
        G.debug_log(f"🎯 [{symbol}] Block EMA: SL {round(lv['sl0'], 6) if lv['sl0'] is not None else 'aus (erst ab TP1)'} | TP1 {round(lv['tps'][0], 6)} | TP2 {round(lv['tps'][1], 6)} | TP3 {round(lv['tps'][2], 6)} | End-TP {round(lv['final'], 6)}")


async def bk_step(symbol):
    import greenblock as G
    b = G.BOTS[symbol]
    st, cfg = b["state"], b["config"]
    now = time.time()
    if cfg["bot_active"] and not st.get("session_started") and _flag(cfg, "bk_autostart"):
        t_go = _AUTO["t"].get(symbol)
        if t_go is None:
            t_go = _AUTO["t"][symbol] = max(now, _AUTO["next"]) + 5
            _AUTO["next"] = t_go + 20
            G.debug_log(f"🔁 [{symbol}] Block EMA startet nach dem Deploy selbst in {int(t_go - now)} s")
        if now >= t_go:
            st["session_started"] = True
            G.debug_log(f"▶️ [{symbol}] Block EMA nach Deploy/Neustart automatisch gestartet")
    if not cfg["bot_active"] or not st.get("session_started"):
        if cfg["bot_active"] is False:
            _AUTO["t"].pop(symbol, None)
        if now - st.get("bk_hb", 0.0) > 300:
            st["bk_hb"] = now
            G.debug_log(f"⏸️ [{symbol}] Block EMA pausiert: {'Bot nicht gestartet' if not cfg['bot_active'] else 'noch nicht per Start-Knopf gestartet'}")
        st["bk_seen"] = None
        _BK_CACHE.pop(symbol, None)
        return
    from hosskombi import hk_fetch_vol
    p, bp = bk_params(cfg)
    resolution = cfg.get("bk_resolution", "5m")
    if not G._ea_res_ok(resolution):
        resolution = "5m"
    res_s = G._res_seconds(resolution)
    price = st.get("last_price")
    cache = _BK_CACHE.get(symbol)
    if cache is None or ((res_s <= 60 or (now % res_s) < 8) and now - st.get("bk_fetch_t", 0.0) >= 4):
        need = max(300, G._gb_warm(p) * 3)
        data = await hk_fetch_vol(symbol, resolution, need, res_s, cfg.get("binance_market_type", "spot"))
        st["bk_fetch_t"] = now
        if data and len(data[4]) > G._gb_warm(p) + 3:
            ts, c = list(data[0][:-1]), list(data[4][:-1])
            age = (now * 1000 - ts[-1]) / 1000
            plausible = price is None or not c[-1] or abs(c[-1] - price) / price * 100 <= 2.0
            if age <= 300 + res_s and plausible:
                ema = G._ema(c, bp["ema"])
                cache = _BK_CACHE[symbol] = {"ts": ts, "c": c, "ema": ema}
    if cache is None:
        return
    ts, c, ema = cache["ts"], cache["c"], cache["ema"]
    run_id = ts[-1] + res_s * 1000                     # Kennung der laufenden Kerze
    st["bk_run_id"] = run_id
    if st["position"] is not None:
        lvz = st.get("bk_lv")
        if lvz and bp["be_min"] > 0 and lvz["stage"] == 0 and not lvz.get("tbe") and price is not None and now - lvz.get("t0", now) >= bp["be_min"] * 60.0 \
                and ((price >= lvz["entry"]) if st["position"] == "long" else (price <= lvz["entry"])):
            lvz["tbe"] = True                                   # Zeit-Regel: nach X Minuten (und im Plus) SL auf den Einstieg
            lvz["sl"] = _be_px(st["position"], lvz["entry"], st.get("total_coin_size") or 0, bp["be_plus"])
            _set_dash(st, lvz, lvz["lv"])
            G.debug_log(f"⏱️ [{symbol}] Block EMA: nach {bp['be_min']:g} Min. im Plus - SL auf Einstieg {round(lvz['sl'], 6)}")
        if not bp["exec_close"]:
            await _bk_exit_check(symbol, st, price, bp["a"], ema[-1], bp["hit"] == "ema", run_id, G, bp["pcts"], bp["be_plus"])
    elif st.get("bk_lv"):
        st["bk_lv"] = None
    if price is None:
        return
    handled = st.setdefault("bk_handled", set())
    first = st.get("bk_seen") is None
    # Sofort: laufende Kerze mit dem Live-Preis als Schlusskurs auswerten
    if bp["instant"] and len(c) > G._gb_warm(p) + 2 and (now * 1000 - ts[-1]) / 1000 <= 2 * res_s + 300:
        buy, sell, em = await asyncio.to_thread(G.gb_signals, c + [price], p)
        tri = None if (buy[-1] and sell[-1]) else "long" if buy[-1] else "short" if sell[-1] else None
        if tri is not None and not first and (run_id, tri) not in handled:
            handled.add((run_id, tri))
            if len(handled) > 50:
                st["bk_handled"] = handled = {k for k in handled if k[0] >= run_id}
            line = G._gb_line(em, len(em) - 1, tri, p)
            G.debug_log(f"⚡ [{symbol}] Block EMA Sofort-Signal ({'BUY' if tri == 'long' else 'SELL'}) @ {price}")
            await _bk_enter(symbol, tri, price, line, bp, G, "sofort")
    # Kerzenschluss
    last = st.get("bk_seen")
    if last is None or ts[-1] > last:
        st["bk_seen"] = ts[-1]
        lvc = st.get("bk_lv")
        if bp["exec_close"] and last is not None and st["position"] is not None and lvc and lvc.get("run_id") != ts[-1] and len(ema) > 1:
            # TP/SL nur bei Kerzenschluss: die gerade geschlossene Kerze (nicht die Einstiegskerze) mit ihrem Schlusskurs pruefen
            await _bk_exit_check(symbol, st, c[-1], bp["a"], ema[-2], bp["hit"] == "ema", None, G, bp["pcts"], bp["be_plus"])
        if last is None:
            G.debug_log(f"🟢 [{symbol}] Block EMA gestartet ({resolution}, {'gelb' if bp['yellow'] else 'grün'}, EMA {bp['ema']}, Treffer: {bp['hit']}) - wartet auf das nächste Signal")
            return
        if not bp["instant"]:
            buy, sell, em = await asyncio.to_thread(G.gb_signals, c, p)
            tri = None if (buy[-1] and sell[-1]) else "long" if buy[-1] else "short" if sell[-1] else None
            if tri is not None:
                line = G._gb_line(em, len(em) - 1, tri, p)
                await _bk_enter(symbol, tri, price if price is not None else c[-1], line, bp, G, "Kerzenschluss")
    if now - st.get("bk_hb", 0.0) > 300:
        st["bk_hb"] = now
        G.debug_log(f"🟢 [{symbol}] Block EMA läuft ({resolution}): Position={st['position'] or 'flach'}, Preis={price}")


# ============================================================================
# CHART
# ============================================================================
def bk_plan_scan(h, l, c, ema, i0, d, lv, bp, nxt, size=0.0):
    """Verlauf eines Trades ab Kerze i0 (fuer die Chart-Anzeige, gleiche Regeln wie der Backtest).
    -> (Endkerze, Ergebnistext, Ereignisse [(Kerze, Text, Preis, 'tp'|'sl')])."""
    a, stage, long_ = bp["a"], 0, d == "long"
    e = lv["entry"]
    sl = lv["sl0"]
    ev = []
    m = len(c)
    cm, tbe = bp["exec_close"], False
    for j in range(i0 + 1, m):
        prev = ema[j - 1]
        hv, lw = (c[j], c[j]) if cm else (h[j], l[j])
        hi = a * hv + (1 - a) * prev if bp["hit"] == "ema" else hv
        lo = a * lw + (1 - a) * prev if bp["hit"] == "ema" else lw
        if bp["be_min"] > 0 and stage == 0 and not tbe and (j - i0) * bp.get("res_ms", 60000.0) >= bp["be_min"] * 60000.0 and ((c[j - 1] >= e) if long_ else (c[j - 1] <= e)):
            tbe = True
            sl = _be_px(d, e, size, bp["be_plus"])
        if sl is not None and ((long_ and lo <= sl) or (not long_ and hi >= sl)):
            txt = ("BE" if tbe else "SL") if stage == 0 else "BE" if stage == 1 else f"SL@TP{stage - 1}"
            ev.append((j, txt, (c[j] if cm else sl), "sl"))
            return j, txt, ev
        ext = hi if long_ else lo
        pok = (hv >= e) if long_ else (lw <= e)
        if pok and ((long_ and ext >= lv["final"]) or (not long_ and ext <= lv["final"])):
            ev.append((j, "End-TP", (c[j] if cm else (max(lv["final"], e) if long_ else min(lv["final"], e))), "tp"))
            return j, "End-TP", ev
        while pok and stage < 3 and ((long_ and ext >= lv["tps"][stage]) or (not long_ and ext <= lv["tps"][stage])):
            ev.append((j, f"TP{stage + 1}", (c[j] if cm else (max(lv["tps"][stage], e) if long_ else min(lv["tps"][stage], e))), "tp"))
            stage += 1
        sl = _sl_now(stage, tbe, e, lv, _be_px(d, e, size * max(0.0, 1.0 - sum(bp["pcts"][:stage]) / 100.0) if stage else size, bp["be_plus"]))
        if j >= nxt:
            ev.append((j, "Gegensignal", c[j], "sl"))
            return j, "Gegensignal", ev
    return m - 1, "läuft", ev


async def bk_chart_payload(symbol, cfg, tf):
    import greenblock as G
    from hosskombi import hk_fetch_vol
    p, bp = bk_params(cfg)
    res_s = G._res_seconds(tf) if tf not in G.SUB_MINUTE_RESOLUTIONS else G.SUB_MINUTE_RESOLUTIONS[tf]
    bp["res_ms"] = res_s * 1000.0
    data = await hk_fetch_vol(symbol, tf, 1000, res_s, cfg.get("binance_market_type", "spot"))
    if not data or len(data[4]) < G._gb_warm(p) + 5:
        return None
    ts, o, h, l, c = (list(x) for x in data[:5])
    m = len(c)
    ema = G._ema(c, bp["ema"])
    buy, sell, px, lines = await asyncio.to_thread(bk_signals, h, l, c, p, bp)
    candles = [{"time": ts[i] // 1000, "open": o[i], "high": h[i], "low": l[i], "close": c[i]} for i in range(m)]
    warm = G._gb_warm(p)
    sig = [i for i in range(warm, m) if (buy[i] != sell[i])]
    markers, plans, last_dir = [], [], None
    for k, i in enumerate(sig):
        d = "long" if buy[i] else "short"
        if d == last_dir:
            continue
        if bp["nt"] and bk_blocked(ts[i], ts[i] + res_s * 1000, bp):
            continue
        last_dir = d
        entry = _entry_px(d, px[i] if px is not None else None, o[i], c[i], bp)
        markers.append({"time": ts[i] // 1000, "kind": d, "price": entry, "text": "BUY" if d == "long" else "SELL"})
        lv = bk_levels(d, lines[i], bp) if lines[i] is not None else None
        if not lv:
            continue
        if bp["skip"] and _past_tp1(d, entry, lv):
            markers.append({"time": ts[i] // 1000, "kind": "bk_sl", "dir": d, "price": entry, "text": "übersprungen"})
            continue
        lv["entry"] = entry
        _sl_fill(d, entry, lv, bp)
        _fix_sl(d, entry, (float(cfg.get("margin", 100)) * float(cfg.get("leverage", 10))) / entry, lv, bp)
        nxt = next((j for j in sig[k + 1:] if (buy[j] if d == "short" else sell[j])), m - 1)
        end, res, evs = bk_plan_scan(h, l, c, ema, i, d, lv, bp, nxt, (float(cfg.get("margin", 100)) * float(cfg.get("leverage", 10))) / entry)
        for (jj, txt, pr, kd) in evs:
            markers.append({"time": ts[jj] // 1000, "kind": "bk_tp" if kd == "tp" else "bk_sl", "dir": d, "price": pr, "text": txt})
        plans.append({"t1": ts[i] // 1000, "t2": ts[end] // 1000, "entry": entry, "sl": lv["sl0"], "tp": lv["tps"][0], "tp2": lv["tps"][1],
                      "tp3": lv["tps"][2], "tpf": lv["final"], "kind": d, "result": res})
    # Zonen: gruene Bloecke (sowie gelbe, wenn gelb gewaehlt) rund um den aktuellen Kurs
    boxes, last = [], c[-1]
    t1, t2 = ts[0] // 1000, ts[-1] // 1000
    for yellow in ((False, True) if bp["yellow"] else (False,)):
        div = 100.0 if yellow else 10.0
        unit = G._unit(last, bp["fine"], div)
        half = 0.02 * unit * (bp["wy"] if yellow else bp["wg"])
        lo_, hi_ = min(l), max(h)
        k0 = math.floor(lo_ / unit) - 1
        cnt = 0
        for k in range(k0, int(hi_ / unit) + 2):
            for off in (0.2, 0.8):
                lvl = (k + off) * unit
                if lo_ - unit <= lvl <= hi_ + unit and cnt < 40:
                    boxes.append({"kind": "short" if yellow else "long", "state": "open", "armed": False, "t1": t1, "t2": t2, "top": lvl + half, "bottom": lvl - half})
                    cnt += 1
    return {"lb_trades": plans[-30:], "candles": candles, "wt1": [], "wt2": [], "markers": sorted(markers, key=lambda x: x["time"])[-250:], "levels": [], "boxes": boxes[-80:],
            "gb_lines": [] if bp["close"] else [{"key": "gb_ema", "label": f"EMA {bp['ema']}", "data": [{"time": ts[i] // 1000, "value": ema[i]} for i in range(m)]}],
            "entry_mode": "gb", "wt1v": 0, "wt2v": 0, "bars": m}
