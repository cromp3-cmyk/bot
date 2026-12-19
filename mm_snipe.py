"""
mm_snipe.py - eigene Strategie "MM Snipe" (entry_mode "mm_snipe", Config-Praefix mm_*).

Nachbau des MARKET-MAKER-Teils aus dem Rust-Bot "Protector Engine" (github.com/dasa522/lighter) - NUR nach den Angaben im README
(den Rust-Quellcode kenne ich nicht, die genauen Formeln unten sind deshalb meine eigene Wahl, siehe "EIGENE WAHL").
Der "Refund Farmer" (Variational) ist NICHT enthalten.

Prinzip: Post-Only-Quotes (Bid + Ask) um den Lighter-Mittelkurs, Lager-Skew nach Avellaneda-Stoikov, dazu Schutz gegen "Sniping":
Binance reagiert schneller als Lighter. Bewegt sich Binance innerhalb kurzer Zeit um mehr als mm_snipe_bps, werden die eigenen Quotes SOFORT
gestrichen (direkt im Binance-Tick, nicht erst im naechsten Poll) und fuer mm_snipe_pause_ms nicht neu gesetzt.

Kill-Switches (alle einstellbar):
  1. Max-Loss        : realisiert + unrealisiert seit Start <= -mm_max_loss_usd  -> alles schliessen, gestoppt bis Bot aus/an.
  2. Positionslimit  : |Position| in $ >= mm_pos_limit_usd -> nur noch die Seite quoten, die die Position verkleinert.
  3. Circuit-Breaker : Durchschnitts-PnL der letzten mm_cb_trades Trades < -mm_cb_avg_loss $ -> alles schliessen, mm_cb_pause_s Pause.
  4. Stale-Daten     : kein Binance-Tick seit mm_stale_ms -> Quotes weg, mit Position: Panik-Schliessung (Market, reduce-only).

AVELLANEDA-STOIKOV (in bps gerechnet, damit die Zahlen coin-unabhaengig sind):
  q      = Position in Order-Einheiten (Position / Groesse einer Quote), mit Vorzeichen
  sigma  = Standardabweichung der 1-Sekunden-Renditen des Binance-Mittelkurses in bps (Fenster mm_vol_window_s)
  r      = mid - q * gamma * sigma^2 * T                       (Reservation Price, T = mm_horizon_s)
  spread = gamma * sigma^2 * T + (2/gamma) * ln(1 + gamma/k)   (k = mm_k)
  bid/ask = r -/+ max(spread/2, mm_min_half_spread_bps)
EIGENE WAHL: Einheiten (bps, q in Order-Einheiten), Floor fuer sigma, Mindest-Halbspread, Clamp an das echte Buch (Post-Only darf nicht kreuzen).

Dry-Run (dry_run=True im Bot) simuliert die Fills streng (Markt muss DURCH das Level laufen) - die echte Fill-Rate ist eher niedriger.
Orders werden ueber die vorhandene Order-Schicht aus grid_scalp.py gesendet (Post-Only, Cancel, order_gate) - eigene Order-Index-Range,
damit fremde Orders auf demselben Markt nie angefasst werden.
"""

import asyncio
import json
import math
import time
import traceback
from collections import deque

from bot_core import (
    BOTS, MARKET_INDICES, debug_log, get_precision, get_price_decimals, get_min_base_amount,
    get_account_position_from_exchange, account_role, place_market_order, now_local, EXCHANGE_CALL_TIMEOUT_SECONDS,
)
import order_gate

MM_DEFAULTS = {
    "mm_notional_usd": 50.0,        # Groesse je Quote (Notional)
    "mm_gamma": 0.1,                # Risikoaversion
    "mm_k": 1.5,                    # Orderbuch-Liquiditaet (1/bps)
    "mm_horizon_s": 30.0,           # T im Avellaneda-Stoikov
    "mm_vol_window_s": 60,          # Fenster fuer sigma
    "mm_sigma_floor_bps": 0.3,      # sigma nie kleiner als das
    "mm_min_half_spread_bps": 0.5,  # Mindest-Halbspread
    "mm_requote_bps": 0.4,          # Quote nur neu setzen, wenn sie sich um mehr als das verschoben hat
    "mm_snipe_bps": 5.0,            # Binance-Bewegung, ab der alle Quotes gestrichen werden
    "mm_snipe_window_ms": 1000,     # ...innerhalb dieser Zeit
    "mm_snipe_pause_ms": 2000,      # so lange keine neuen Quotes nach einem Snipe-Alarm
    "mm_max_loss_usd": 1.0,
    "mm_pos_limit_usd": 300.0,
    "mm_cb_avg_loss": 0.08,
    "mm_cb_trades": 10,
    "mm_cb_pause_s": 600,
    "mm_stale_ms": 1000,
    "mm_feed": "futures",           # Binance-Quelle fuer den Snipe-Schutz: futures / spot
    "mm_poll_seconds": 1.0,
    "mm_sync_seconds": 3.0,         # wie oft Position + offene Orders von der Boerse gelesen werden
}
MM_COI_BASE = 2 * 10 ** 13          # eigene client_order_index-Range (grid_classic nutzt 10**11, grid_scalp ~10**12)
MM_COI_MARKET_STEP = 10 ** 10


def _cv(cfg, key):
    v = cfg.get(key)
    return MM_DEFAULTS[key] if v in (None, "") else v


def _fv(cfg, key):
    return float(_cv(cfg, key))


# ============================================================================
# RECHNUNG (rein, ohne Netzwerk)
# ============================================================================
def compute_quotes(mid, q_units, sigma_bps, gamma, k, horizon_s, min_half_bps):
    """-> (bid, ask, reservation, spread_bps). Avellaneda-Stoikov in bps (siehe Modul-Kopf)."""
    var_term = gamma * sigma_bps ** 2 * horizon_s                  # bps
    liq_term = (2.0 / gamma) * math.log(1.0 + gamma / k)           # bps
    spread_bps = var_term + liq_term
    half = max(spread_bps / 2.0, min_half_bps)
    skew_bps = q_units * var_term                                   # q * gamma * sigma^2 * T
    r = mid * (1.0 - skew_bps / 1e4)
    return r * (1.0 - half / 1e4), r * (1.0 + half / 1e4), r, spread_bps


def snipe_move_bps(hist, now, window_s):
    """hist = Folge von (t, mid). Groesste Bewegung des aktuellen Kurses gegen die Extreme im Fenster, in bps (immer >= 0)."""
    if not hist:
        return 0.0
    cur = hist[-1][1]
    lo = hi = cur
    for t, m in hist:
        if now - t > window_s:
            continue
        if m < lo:
            lo = m
        if m > hi:
            hi = m
    up = (cur - lo) / lo * 1e4 if lo > 0 else 0.0
    dn = (hi - cur) / hi * 1e4 if hi > 0 else 0.0
    return max(up, dn)


def sigma_from_samples(samples, floor_bps):
    """samples = Liste von 1-Sekunden-Mittelkursen -> Std der Renditen in bps (mind. floor)."""
    if len(samples) < 10:
        return floor_bps
    rets = [(samples[i] - samples[i - 1]) / samples[i - 1] * 1e4 for i in range(1, len(samples)) if samples[i - 1] > 0]
    if len(rets) < 5:
        return floor_bps
    m = sum(rets) / len(rets)
    var = sum((r - m) ** 2 for r in rets) / len(rets)
    return max(math.sqrt(var), floor_bps)


def breaker_tripped(pnls, n, avg_loss):
    """True, wenn die letzten n Trades im Schnitt mehr als avg_loss Verlust gemacht haben (erst bei n Trades)."""
    if n <= 0 or len(pnls) < n:
        return False
    return sum(pnls[-n:]) / n < -abs(avg_loss)


# ============================================================================
# Laufzeit-Zustand je Coin (nur im Speicher; nach Neustart beginnt die Sitzung neu)
# ============================================================================
_R = {}      # symbol -> dict
_FEED = {}   # symbol -> {"mid","t","hist","secs","sec_last"}
_FEED_TASKS = {}   # markt -> Task


def _rt(symbol):
    r = _R.get(symbol)
    if r is None:
        r = _R[symbol] = {
            "orders": {},            # "bid"/"ask" -> {"coi","price","size","t"}
            "snipe_until": 0.0, "halt": None, "cb_until": 0.0,
            "pnls": [], "realized0": None, "realized_last": None, "pos": 0.0, "avg": None,
            "last_sync": 0.0, "fails": 0, "snipes": 0, "last_hb": 0.0, "sim_pos": 0.0, "sim_avg": None, "sim_orders": [],
            "sim_realized": 0.0, "pending_marks": [], "marks": [], "was_active": True, "client": None, "cancelling": False,
            "last_log": {},
        }
    return r


def _feed(symbol):
    f = _FEED.get(symbol)
    if f is None:
        f = _FEED[symbol] = {"mid": None, "t": 0.0, "hist": deque(), "secs": deque(maxlen=600), "sec_last": 0}
    return f


def _log_once(r, key, msg, every=60, data=None):
    now = time.time()
    if now - r["last_log"].get(key, 0) >= every:
        r["last_log"][key] = now
        debug_log(msg, data) if data else debug_log(msg)


def _coi(market_index, side):
    return MM_COI_BASE + market_index * MM_COI_MARKET_STEP + (int(time.time() * 1000) % 10 ** 9) * 10 + (1 if side == "ask" else 0)


def _is_own_coi(coi, market_index):
    return coi >= MM_COI_BASE and (coi - MM_COI_BASE) // MM_COI_MARKET_STEP == market_index


# ============================================================================
# Binance-Feed (bookTicker) + sofortiger Snipe-Alarm
# ============================================================================
def _binance_pair(symbol):
    from strategies import BINANCE_SYMBOL_MAP
    return BINANCE_SYMBOL_MAP.get(symbol)


def _wanted_streams():
    """markt -> {pair: symbol} fuer alle Coins, die gerade im Modus mm_snipe laufen."""
    out = {}
    for s, b in BOTS.items():
        cfg = b["config"]
        if cfg.get("entry_mode") != "mm_snipe":
            continue
        pair = _binance_pair(s)
        if not pair:
            continue
        mk = "spot" if str(_cv(cfg, "mm_feed")) == "spot" else "futures"
        out.setdefault(mk, {})[pair] = s
    return out


async def _snipe_cancel(symbol, why):
    """Streicht sofort alle EIGENEN Quotes (nur lokal bekannte Order-Indizes, kein REST-Lesen noetig)."""
    r = _rt(symbol)
    if r["cancelling"]:
        return
    r["cancelling"] = True
    try:
        await _cancel_all_tracked(symbol, why)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] MM-Snipe: Sofort-Cancel fehlgeschlagen", {"error": str(e)})
    finally:
        r["cancelling"] = False


def _on_binance_tick(symbol, bid, ask, now):
    cfg = BOTS[symbol]["config"]
    r = _rt(symbol)
    f = _feed(symbol)
    mid = (bid + ask) / 2.0
    f["mid"], f["t"] = mid, now
    h = f["hist"]
    h.append((now, mid))
    win = max(_fv(cfg, "mm_snipe_window_ms"), 100.0) / 1000.0
    while h and now - h[0][0] > max(win, 2.0):
        h.popleft()
    sec = int(now)
    if sec != f["sec_last"]:
        f["sec_last"] = sec
        f["secs"].append(mid)
    if cfg.get("entry_mode") != "mm_snipe":
        return
    move = snipe_move_bps(h, now, win)
    if move > _fv(cfg, "mm_snipe_bps") and now >= r["snipe_until"]:
        r["snipe_until"] = now + _fv(cfg, "mm_snipe_pause_ms") / 1000.0
        r["snipes"] += 1
        debug_log(f"🎯 [{symbol}] MM-Snipe-Alarm: Binance {round(move, 1)} bps in {int(win * 1000)} ms (Limit {_fv(cfg, 'mm_snipe_bps'):g}) - Quotes werden gestrichen")
        if cfg.get("dry_run"):
            r["sim_orders"] = []
        elif r["orders"]:
            asyncio.ensure_future(_snipe_cancel(symbol, "snipe"))


async def _feed_connection(market):
    import websockets
    host = "wss://fstream.binance.com/stream?streams=" if market == "futures" else "wss://stream.binance.com:9443/stream?streams="
    backoff = 1
    while True:
        want = _wanted_streams().get(market, {})
        if not want:
            await asyncio.sleep(2)
            continue
        url = host + "/".join(f"{p.lower()}@bookTicker" for p in sorted(want))
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                debug_log(f"🔌 [MM-Snipe] Binance-Feed verbunden ({market}): {', '.join(sorted(want))}")
                backoff = 1
                last_check = time.time()
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=10)
                    now = time.time()
                    try:
                        d = json.loads(raw).get("data") or {}
                        sym = want.get(d.get("s"))
                        if sym:
                            _on_binance_tick(sym, float(d["b"]), float(d["a"]), now)
                    except (ValueError, KeyError, TypeError):
                        pass
                    if now - last_check > 5:      # geaenderte Coin-Auswahl -> neu verbinden
                        last_check = now
                        if _wanted_streams().get(market, {}) != want:
                            break
        except Exception as e:
            debug_log(f"⚠️ [MM-Snipe] Binance-Feed getrennt ({market}), reconnect in {backoff}s", {"error": str(e)})
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 30)


async def mm_feed_loop():
    """In main.py's asyncio.gather einhaengen (EINMAL, nicht je Coin)."""
    while True:
        try:
            for mk in _wanted_streams():
                t = _FEED_TASKS.get(mk)
                if t is None or t.done():
                    _FEED_TASKS[mk] = asyncio.ensure_future(_feed_connection(mk))
        except Exception as e:
            debug_log("⚠️ [MM-Snipe] Feed-Manager Fehler", {"error": str(e)})
        await asyncio.sleep(3)


# ============================================================================
# Order-Schicht (nutzt die Funktionen aus grid_scalp.py)
# ============================================================================
async def _cancel_all_tracked(symbol, why=""):
    from grid_scalp import cancel_order
    r = _rt(symbol)
    client = r.get("client")
    mi = MARKET_INDICES[symbol]
    for side in list(r["orders"].keys()):
        o = r["orders"].pop(side, None)
        if o is None or client is None:
            continue
        tx, tx_hash, err = await cancel_order(client, mi, o["coi"])
        if err:
            debug_log(f"⚠️ [{symbol}] MM-Snipe: Cancel {side} fehlgeschlagen", {"error": str(err)})
    if why:
        debug_log(f"🧹 [{symbol}] MM-Snipe: Quotes gestrichen ({why})")


async def _cancel_own_on_exchange(client, symbol):
    """Raeumt ALLE Orders aus der eigenen Index-Range auf dem Markt ab (z.B. Reste vor dem letzten Neustart)."""
    from grid_scalp import read_open_orders, cancel_order
    mi = MARKET_INDICES[symbol]
    n = 0
    for o in await read_open_orders(client, mi):
        if _is_own_coi(o["coi"], mi):
            await cancel_order(client, mi, o["coi"])
            n += 1
    _rt(symbol)["orders"].clear()
    return n


async def _read_position(client, symbol):
    """-> (signed_size, avg_entry, realized_pnl_or_None) oder None bei Fehler. Spiegelt Position in den Dashboard-State."""
    st = BOTS[symbol]["state"]
    mi = MARKET_INDICES[symbol]
    pos = await get_account_position_from_exchange(client, mi, retries=2, delay=0.4)
    if pos is None:
        return None
    try:
        size = abs(float(pos.position))
        sign = int(getattr(pos, "sign", 1) or 1) or 1
    except (TypeError, ValueError):
        return None
    realized = None
    try:
        realized = float(getattr(pos, "realized_pnl", None))
    except (TypeError, ValueError):
        realized = None
    if size == 0:
        st["position"], st["avg_entry_price"], st["total_coin_size"] = None, None, 0.0
        return 0.0, None, realized
    try:
        avg = float(pos.avg_entry_price)
    except (TypeError, ValueError):
        avg = st.get("avg_entry_price")
    st["position"] = "long" if sign > 0 else "short"
    st["avg_entry_price"], st["total_coin_size"] = avg, size
    return size * sign, avg, realized


async def _flatten(symbol, client, reason):
    """Schliesst die Position per Market-Order (reduce-only). Quotes werden vorher gestrichen."""
    cfg, st, r = BOTS[symbol]["config"], BOTS[symbol]["state"], _rt(symbol)
    mi = MARKET_INDICES[symbol]
    if cfg.get("dry_run"):
        pos, avg = r["sim_pos"], r["sim_avg"]
        r["sim_orders"] = []
        if pos != 0 and avg:
            px = st.get("last_bid") if pos > 0 else st.get("last_ask")
            px = px or st.get("last_price") or avg
            _sim_close(symbol, px, abs(pos), reason)
        return True
    try:
        await _cancel_all_tracked(symbol)
        await _cancel_own_on_exchange(client, symbol)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] MM-Snipe: Orders vor Flatten nicht abraeumbar", {"error": str(e)})
    cur = await _read_position(client, symbol)
    if cur is None:
        debug_log(f"⚠️ [{symbol}] MM-Snipe: Flatten ({reason}) - Position nicht lesbar, naechster Versuch folgt")
        return False
    size = cur[0]
    if size == 0:
        return True
    base_amount = max(1, int(round(abs(size) * get_precision(symbol))))
    tx, tx_hash, err = await place_market_order(client, mi, symbol, size > 0, base_amount, st.get("last_price") or 0.0, reduce_only=True)
    if err:
        debug_log(f"⚠️ [{symbol}] MM-Snipe FLATTEN FEHLGESCHLAGEN ({reason})", {"error": str(err)})
        return False
    debug_log(f"🚪 [{symbol}] MM-Snipe FLATTEN ausgefuehrt ({reason})", {"tx_hash": str(tx_hash)})
    return True


# ============================================================================
# Dry-Run-Simulation
# ============================================================================
def _lot(symbol):
    try:
        return 1.0 / float(get_precision(symbol))
    except Exception:
        return 1e-6


def _sim_close(symbol, px, qty, reason):
    from grid_scalp import _dash_trade, _dash_reset_cycle
    st, r = BOTS[symbol]["state"], _rt(symbol)
    pos, avg = r["sim_pos"], r["sim_avg"]
    qty = min(qty, abs(pos))
    pnl = (px - avg) * qty * (1 if pos > 0 else -1)
    r["sim_realized"] += pnl
    r["pnls"].append(pnl)
    del r["pnls"][:-200]
    _dash_trade(st, "long" if pos > 0 else "short", avg, px, pnl, reason)
    r["sim_pos"] = pos - qty * (1 if pos > 0 else -1)
    if abs(r["sim_pos"]) < _lot(symbol) / 2:      # Rest kleiner als eine handelbare Einheit = flat
        r["sim_pos"], r["sim_avg"] = 0.0, None
        _dash_reset_cycle(st)
    debug_log(f"💰 [{symbol}] SIM-TRADE: {'LONG' if pos > 0 else 'SHORT'} {round(qty, 6)} @ {px} | PnL {round(pnl, 4)}$ ({reason})",
              {"sim_realisiert": round(r["sim_realized"], 4)})


def _sim_fills(symbol, bid, ask):
    """Strenge Regel: der Markt muss DURCH das Level laufen (Bid fuellt, wenn Ask < Bid-Preis; Ask, wenn Bid > Ask-Preis)."""
    from grid_scalp import _dash_entry
    r, st = _rt(symbol), BOTS[symbol]["state"]
    keep = []
    for o in r["sim_orders"]:
        filled = (ask < o["price"]) if o["side"] == "bid" else (bid > o["price"])
        if not filled:
            keep.append(o)
            continue
        signed = o["size"] * (1 if o["side"] == "bid" else -1)
        r["pending_marks"].append({"ts": time.time(), "side": o["side"], "price": o["price"], "m": {}})
        pos, avg = r["sim_pos"], r["sim_avg"]
        if pos != 0 and (pos > 0) != (signed > 0):
            _sim_close(symbol, o["price"], abs(signed), "Gegen-Quote")
            rest = abs(signed) - min(abs(pos), abs(signed))
            if rest >= _lot(symbol) / 2:       # Position gedreht: Rest eroeffnet neu
                _dash_entry(st, o["price"], rest, is_add_on=False)
                r["sim_pos"], r["sim_avg"] = rest * (1 if signed > 0 else -1), o["price"]
        else:
            _dash_entry(st, o["price"], o["size"], is_add_on=pos != 0)
            if pos == 0 or avg is None:
                r["sim_pos"], r["sim_avg"] = signed, o["price"]
            else:
                tot = pos + signed
                r["sim_avg"] = (avg * pos + o["price"] * signed) / tot
                r["sim_pos"] = tot
            debug_log(f"✅ [{symbol}] SIM-FILL {o['side']}: {'BUY' if o['side'] == 'bid' else 'SELL'} {round(o['size'], 6)} @ {o['price']} | Position {round(r['sim_pos'], 6)} @ {r['sim_avg']}")
    r["sim_orders"] = keep
    pos, avg = r["sim_pos"], r["sim_avg"]
    st["position"] = None if pos == 0 else ("long" if pos > 0 else "short")
    st["avg_entry_price"], st["total_coin_size"] = avg, abs(pos)


def _markouts(symbol, mid):
    """Mid 5/30/60 s nach jedem simulierten Fill (bps, positiv = zu unseren Gunsten) - misst Adverse Selection."""
    r, now = _rt(symbol), time.time()
    keep = []
    for p in r["pending_marks"]:
        for sec in (5, 30, 60):
            if sec not in p["m"] and now - p["ts"] >= sec:
                p["m"][sec] = mid
        if len(p["m"]) == 3:
            sg = 1 if p["side"] == "bid" else -1
            r["marks"].append([sg * (p["m"][x] - p["price"]) / p["price"] * 1e4 for x in (5, 30, 60)])
        else:
            keep.append(p)
    r["pending_marks"] = keep
    del r["marks"][:-2000]


def _markout_text(r):
    m = r["marks"]
    if not m:
        return "noch keine"
    a = [round(sum(x[i] for x in m) / len(m), 2) for i in range(3)]
    return f"{a[0]:+}/{a[1]:+}/{a[2]:+} bps (5/30/60s, n={len(m)})"


# ============================================================================
# Tick
# ============================================================================
def _round_px(symbol, px):
    tick = 1.0 / (10 ** get_price_decimals(symbol))
    return round(round(px / tick) * tick, get_price_decimals(symbol)), tick


async def mm_tick(client, symbol):
    from grid_scalp import read_best_bid_ask, read_open_orders, place_post_only_order, cancel_order
    cfg, st, r = BOTS[symbol]["config"], BOTS[symbol]["state"], _rt(symbol)
    mi = MARKET_INDICES[symbol]
    dry = bool(cfg.get("dry_run"))
    r["client"] = client
    now = time.time()
    f = _feed(symbol)

    # --- Bot aus -> Quotes weg, Halt-Latch loeschen (Bot aus/an = Neustart der Sitzung) ---
    if not cfg.get("bot_active", True):
        if r["was_active"]:
            r["was_active"] = False
            if dry:
                r["sim_orders"] = []
            else:
                await _cancel_all_tracked(symbol, "Bot gestoppt")
        return
    if not r["was_active"]:
        r["was_active"] = True
        r["halt"], r["cb_until"], r["realized0"], r["pnls"] = None, 0.0, None, []
        r["sim_realized"] = 0.0
        debug_log(f"▶️ [{symbol}] MM-Snipe: neue Sitzung (Halt/Breaker zurueckgesetzt)")

    if not _binance_pair(symbol):
        _log_once(r, "nopair", f"⚠️ [{symbol}] MM-Snipe: Coin hat auf Binance kein Paar - kein Snipe-Schutz moeglich, es wird NICHT gehandelt", 300)
        return

    # --- Lighter-Buch ---
    try:
        bid_b, ask_b = await read_best_bid_ask(client, mi)
    except Exception as e:
        bid_b = ask_b = None
        r["fails"] += 1
        _log_once(r, "bookerr", f"⚠️ [{symbol}] MM-Snipe: Lighter-Buch nicht lesbar ({r['fails']}x)", 30, {"error": str(e)})
    if bid_b is None or ask_b is None:
        r["fails"] += 1
        if r["fails"] >= 3 and r["orders"] and not dry:
            await _cancel_all_tracked(symbol, "Lighter-Daten fehlen")
        return
    r["fails"] = 0
    mid = (bid_b + ask_b) / 2.0
    st["last_price"], st["last_bid"], st["last_ask"] = mid, bid_b, ask_b

    # --- Position (+ offene Orders) ---
    realized_now = None
    if dry:
        _sim_fills(symbol, bid_b, ask_b)
        _markouts(symbol, mid)
        pos, avg = r["sim_pos"], r["sim_avg"]
        realized_total = r["sim_realized"]
    else:
        if now - r["last_sync"] >= _fv(cfg, "mm_sync_seconds") or r["pos"] is None:
            cur = await _read_position(client, symbol)
            if cur is None:
                _log_once(r, "poserr", f"⚠️ [{symbol}] MM-Snipe: Position nicht lesbar - keine neuen Quotes", 30)
                if r["orders"]:
                    await _cancel_all_tracked(symbol, "Position unbekannt")
                return
            new_pos, new_avg, realized_now = cur
            if realized_now is not None:
                if r["realized0"] is None:
                    r["realized0"] = realized_now
                if r["realized_last"] is not None and abs(new_pos) < abs(r["pos"]) + 1e-12 and realized_now != r["realized_last"]:
                    d = realized_now - r["realized_last"]
                    r["pnls"].append(d)
                    del r["pnls"][:-200]
                    debug_log(f"💰 [{symbol}] MM-Trade: PnL {round(d, 4)}$ | Position {round(new_pos, 6)}")
                r["realized_last"] = realized_now
            r["pos"], r["avg"], r["last_sync"] = new_pos, new_avg, now
            live = await read_open_orders(client, mi)
            live_c = {o["coi"] for o in live}
            for side, o in list(r["orders"].items()):        # verschwundene Orders (gefuellt/abgelehnt) vergessen
                if o["coi"] not in live_c and now - o["t"] > 3.0:
                    r["orders"].pop(side, None)
            tracked = {o["coi"] for o in r["orders"].values()}
            for o in live:                                     # eigene Orders ohne Eintrag (alter Lauf) abraeumen
                if _is_own_coi(o["coi"], mi) and o["coi"] not in tracked:
                    await cancel_order(client, mi, o["coi"])
        pos, avg = r["pos"], r["avg"]
        realized_total = (r["realized_last"] - r["realized0"]) if (r["realized_last"] is not None and r["realized0"] is not None) else sum(r["pnls"])
    upnl = (mid - avg) * pos if (pos and avg) else 0.0
    total_pnl = realized_total + upnl

    # --- Kill-Switches ---
    if r["halt"]:
        if pos != 0 or r["orders"]:
            await _flatten(symbol, client, "halt")
        return
    if total_pnl <= -_fv(cfg, "mm_max_loss_usd"):
        r["halt"] = f"Max-Loss {round(total_pnl, 3)}$"
        debug_log(f"⛔ [{symbol}] MM-Snipe KILL-SWITCH Max-Loss: {round(total_pnl, 3)}$ <= -{_fv(cfg, 'mm_max_loss_usd'):g}$ - alles schliessen, gestoppt bis Bot aus/an")
        await _flatten(symbol, client, "max-loss")
        return
    if now < r["cb_until"]:
        if r["orders"] and not dry:
            await _cancel_all_tracked(symbol, "Circuit-Breaker")
        if dry:
            r["sim_orders"] = []
        return
    if breaker_tripped(r["pnls"], int(_fv(cfg, "mm_cb_trades")), _fv(cfg, "mm_cb_avg_loss")):
        r["cb_until"] = now + _fv(cfg, "mm_cb_pause_s")
        n = int(_fv(cfg, "mm_cb_trades"))
        debug_log(f"⛔ [{symbol}] MM-Snipe CIRCUIT-BREAKER: Schnitt der letzten {n} Trades {round(sum(r['pnls'][-n:]) / n, 4)}$ < -{_fv(cfg, 'mm_cb_avg_loss'):g}$ - Pause {int(_fv(cfg, 'mm_cb_pause_s'))}s")
        r["pnls"] = []
        await _flatten(symbol, client, "circuit-breaker")
        return
    age_ms = (now - f["t"]) * 1000 if f["t"] else None
    if age_ms is None or age_ms > _fv(cfg, "mm_stale_ms"):
        _log_once(r, "stale", f"⚠️ [{symbol}] MM-Snipe: Binance-Daten veraltet ({'kein Tick' if age_ms is None else str(int(age_ms)) + ' ms'} > {int(_fv(cfg, 'mm_stale_ms'))} ms) - Quotes weg", 20)
        if dry:
            r["sim_orders"] = []
        elif r["orders"]:
            await _cancel_all_tracked(symbol, "Binance-Daten veraltet")
        if pos != 0 and age_ms is not None:
            await _flatten(symbol, client, "stale-data")
        return

    # --- Snipe-Pause ---
    if now < r["snipe_until"]:
        if dry:
            r["sim_orders"] = []
        elif r["orders"]:
            await _cancel_all_tracked(symbol, "Snipe-Pause")
        return

    # --- Quotes berechnen ---
    base = _fv(cfg, "mm_notional_usd") / mid
    q_units = pos / base if base > 0 else 0.0
    sigma = sigma_from_samples(list(f["secs"])[-int(_fv(cfg, "mm_vol_window_s")):], _fv(cfg, "mm_sigma_floor_bps"))
    bid_p, ask_p, resv, spread_bps = compute_quotes(mid, q_units, sigma, _fv(cfg, "mm_gamma"), _fv(cfg, "mm_k"),
                                                    _fv(cfg, "mm_horizon_s"), _fv(cfg, "mm_min_half_spread_bps"))
    tick = 1.0 / (10 ** get_price_decimals(symbol))
    bid_p = min(bid_p, ask_b - tick)       # Post-Only darf das Buch nicht kreuzen
    ask_p = max(ask_p, bid_b + tick)
    bid_p, _ = _round_px(symbol, bid_p)
    ask_p, _ = _round_px(symbol, ask_p)
    limit = _fv(cfg, "mm_pos_limit_usd")
    want = {}
    if not (pos > 0 and abs(pos) * mid >= limit):
        want["bid"] = bid_p
    if not (pos < 0 and abs(pos) * mid >= limit):
        want["ask"] = ask_p
    prec = float(get_precision(symbol))
    lot = 1.0 / prec
    # Groesse auf ganze Boersen-Einheiten runden und nur bei >3% Abweichung neu berechnen (sonst haben Bid/Ask staendig leicht
    # verschiedene Groessen -> nach einem Gegen-Fill bleiben Mini-Reste ("Staub-Positionen") uebrig)
    want_units = max(1, int(round(max(base, lot) * prec)))
    if not r.get("units") or abs(want_units - r["units"]) / r["units"] > 0.03:
        r["units"] = want_units
    size = r["units"] / prec
    sizes = {"bid": size, "ask": size}
    if pos != 0 and abs(pos) < size - lot / 2:      # Position kleiner als eine Quote: die verkleinernde Seite schliesst sie exakt
        sizes["ask" if pos > 0 else "bid"] = max(lot, round(abs(pos) * prec) / prec)
    requote = _fv(cfg, "mm_requote_bps") / 1e4

    if dry:
        by = {o["side"]: o for o in r["sim_orders"]}
        new = []
        for side, px in want.items():
            old = by.get(side)
            new.append(old if old and abs(old["price"] - px) / px <= requote and abs(old["size"] - sizes[side]) < lot / 2
                       else {"side": side, "price": px, "size": sizes[side]})
        r["sim_orders"] = new
    else:
        for side in list(r["orders"].keys()):
            o = r["orders"][side]
            if side not in want or abs(o["price"] - want[side]) / want[side] > requote or abs(o["size"] - sizes[side]) >= lot / 2:
                r["orders"].pop(side, None)
                tx, tx_hash, err = await cancel_order(client, mi, o["coi"])
                if err:
                    debug_log(f"⚠️ [{symbol}] MM-Snipe: Cancel {side} fehlgeschlagen", {"error": str(err)})
        for side, px in want.items():
            if side in r["orders"]:
                continue
            if time.time() < r["snipe_until"]:
                break
            coi = _coi(mi, side)
            amount = max(1, int(round(sizes[side] * prec)))
            tx, tx_hash, err = await place_post_only_order(client, mi, symbol, side == "ask", amount, px, coi)
            if err:
                _log_once(r, "placeerr", f"⚠️ [{symbol}] MM-Snipe: Quote {side} abgelehnt", 60, {"error": str(err), "preis": px})
                continue
            r["orders"][side] = {"coi": coi, "price": px, "size": sizes[side], "t": time.time()}
            if time.time() < r["snipe_until"]:      # Alarm kam waehrend des Sendens
                await _cancel_all_tracked(symbol, "Snipe waehrend Senden")
                break

    st["mm_status"] = (f"{'DRY ' if dry else ''}quotes={'/'.join(sorted(want)) or '-'} pos={round(pos, 6)} pnl={round(total_pnl, 3)}$ "
                       f"sigma={round(sigma, 2)}bps spread={round(spread_bps, 2)}bps snipes={r['snipes']}")
    if now - r["last_hb"] >= 30:
        r["last_hb"] = now
        debug_log(f"💓 [{symbol}] MM-Snipe {'SIM ' if dry else ''}Heartbeat", {
            "mid": round(mid, 6), "bid/ask Lighter": f"{bid_b}/{ask_b}", "Binance-Alter": f"{int(age_ms)} ms",
            "Quote bid/ask": f"{bid_p}/{ask_p}", "sigma_bps": round(sigma, 2), "spread_bps": round(spread_bps, 2),
            "position": f"{round(pos, 6)} @ {avg}" if pos else "flat", "pnl_gesamt_usd": round(total_pnl, 4),
            "snipe_alarme": r["snipes"], "trades": len(r["pnls"]), "markout": _markout_text(r)})


async def mm_poll_loop(symbol):
    """In main.py's asyncio.gather einhaengen (je Coin)."""
    from grid_scalp import get_shared_client, drop_shared_client
    client, role = None, None
    debug_log(f"🚀 [{symbol}] MM-Snipe Loop gestartet (aktueller entry_mode: {BOTS[symbol]['config'].get('entry_mode')})")
    while True:
        cfg = BOTS[symbol]["config"]
        if cfg.get("entry_mode") != "mm_snipe":
            r = _R.get(symbol)
            if r and r["orders"] and r.get("client") is not None and not cfg.get("dry_run"):
                try:
                    await _cancel_all_tracked(symbol, "Strategie gewechselt")
                except Exception:
                    pass
            await asyncio.sleep(5)
            continue
        left = order_gate.rate_pause_remaining()
        if left > 0:
            await asyncio.sleep(left + 1)
            continue
        try:
            want_role = account_role(cfg)
            if client is not None and role != want_role:
                client = None
            if client is None:
                client = get_shared_client(want_role)
                if client is None:
                    await asyncio.sleep(10)
                    continue
                role = want_role
                debug_log(f"🔌 [{symbol}] MM-Snipe: Client verbunden (Konto {client.account_index})")
                if not cfg.get("dry_run"):
                    n = await _cancel_own_on_exchange(client, symbol)
                    if n:
                        debug_log(f"🧹 [{symbol}] MM-Snipe: {n} eigene Alt-Orders vom letzten Lauf gestrichen")
            await mm_tick(client, symbol)
        except Exception as e:
            err = str(e)
            debug_log(f"⚠️ [{symbol}] MM-Snipe Tick-Fehler", {"error": err, "traceback": traceback.format_exc()})
            if client is not None and ("Session is closed" in err or "Connector" in err or "Cannot connect" in err or "Server disconnected" in err):
                await drop_shared_client(role, client)
                client = None
            if "405" in err or "429" in err or "Too Many Requests" in err or "23000" in err or "Human Verification" in err:
                w = order_gate.on_rate_limit(symbol)
                debug_log(f"🚦 [{symbol}] MM-Snipe: Lighter-Anfragelimit - Pause {w:.0f}s")
            else:
                await asyncio.sleep(3)
        await asyncio.sleep(max(0.2, _fv(BOTS[symbol]["config"], "mm_poll_seconds")))
