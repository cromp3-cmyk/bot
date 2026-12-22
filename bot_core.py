"""
bot_core.py - Gemeinsames Fundament fuer Grid-Bot + Strategien + Copy-Trading
=================================================================================
Enthaelt: Lighter-Client, Coin-Konfiguration, Config/State-Struktur, Redis-
Persistenz, Positions-Ein-/Ausstieg (execute_entry/execute_exit), und das
Haupt-Dashboard (Grid/HA-Supertrend/Kerzenfarbe/OBI-Scalp Uebersicht).

Wird von strategies.py importiert - main.py bindet alles
zusammen und startet den Server + alle Hintergrund-Loops.
"""

import asyncio
import order_gate      # zentrale Sende-Schleuse fuer alle Lighter-Orders
import websockets
import aiohttp
import json
import time
import re
import os
import secrets
import base64
import traceback
from datetime import datetime, timedelta
from aiohttp import web

try:
    from zoneinfo import ZoneInfo
    DISPLAY_TZ = ZoneInfo("Europe/Berlin")
except Exception:
    DISPLAY_TZ = None


def _last_sunday(year, month):
    next_month_first = datetime(year + 1, 1, 1) if month == 12 else datetime(year, month + 1, 1)
    last_day = next_month_first - timedelta(days=1)
    return last_day - timedelta(days=(last_day.weekday() - 6) % 7)


def _eu_dst_active(utc_naive_dt):
    """EU-Sommerzeitregel (gilt fuer Deutschland): letzter Sonntag Maerz 01:00 UTC bis
    letzter Sonntag Oktober 01:00 UTC. Fallback ohne tzdata-Paket - falls zoneinfo im
    Container aus irgendeinem Grund fehlschlaegt (z.B. schlankes Docker-Image ohne tzdata),
    damit die Zeitzone NIE unbemerkt auf UTC zurueckfaellt."""
    year = utc_naive_dt.year
    dst_start = _last_sunday(year, 3).replace(hour=1)
    dst_end = _last_sunday(year, 10).replace(hour=1)
    return dst_start <= utc_naive_dt < dst_end


def now_local():
    """Render-Server laufen in UTC - datetime.now() alleine wuerde also 2h (Sommerzeit) bzw.
    1h (Winterzeit) hinter der deutschen TradingView-Chartzeit liegen. Alle Trade-Zeitstempel
    nutzen diese Funktion, damit sie 1:1 mit dem Chart vergleichbar sind."""
    if DISPLAY_TZ is not None:
        return datetime.now(DISPLAY_TZ)
    utc_now = datetime.utcnow()
    offset_hours = 2 if _eu_dst_active(utc_now) else 1
    return utc_now + timedelta(hours=offset_hours)

try:
    import redis.asyncio as redis_lib
except ImportError:
    redis_lib = None

BASE_URL = "https://mainnet.zklighter.elliot.ai"
WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"

DEBUG_MODE = os.getenv("DEBUG_MODE", "true").lower() == "true"


def debug_log(msg, data=None):
    if DEBUG_MODE:
        timestamp = now_local().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        print(f"[DEBUG {timestamp}] {msg}", flush=True)
        if data:
            print(f"   DATA: {json.dumps(data, indent=2, default=str)}", flush=True)


MARKET_INDICES = {
    "ETH": 0, "BTC": 1, "SOL": 2, "DOGE": 3, "XRP": 7, "LINK": 8, "AVAX": 9,
    "NEAR": 10, "DOT": 11, "GRAM": 12, "SUI": 16, "BNB": 25, "UNI": 30, "APT": 31,
    "ADA": 39, "TRX": 43, "LTC": 35, "BCH": 58, "HBAR": 59, "ICP": 102, "HYPE": 24,
    "EURUSD": 96, "GBPUSD": 97, "USDJPY": 98, "USDCHF": 99, "USDCAD": 100,
    "AUDUSD": 106, "NZDUSD": 107, "USDKRW": 105,
    "XAU": 92, "XAG": 93, "WTI": 145,
    "LIT": 120,  # Lighters eigener Token - market_id per /api/v1/orderBooks bestätigt (2026-09-14)
    # ACHTUNG: "TON" wurde entfernt - market_id 12 gehoert auf Lighter inzwischen zu "GRAM",
    # nicht mehr zu TON. Falls TON weiterhin gehandelt werden soll, zuerst bei Lighter die
    # aktuelle market_id fuer TON pruefen (apidocs.lighter.xyz -> /api/v1/orderBooks) und hier
    # neu eintragen - NICHT einfach wieder auf 12 setzen, das ist jetzt ein anderer Coin!
}
PRECISION_MAP = {
    # Werte 1:1 von der Lighter-API (/api/v1/orderBooks, supported_size_decimals) uebernommen,
    # Precision = 10 ** supported_size_decimals. Zuletzt geprueft: siehe Chat-Verlauf.
    "ETH": 10000, "BTC": 100000, "SOL": 1000, "DOGE": 1, "XRP": 1, "LINK": 10, "AVAX": 100,
    "NEAR": 10, "DOT": 10, "GRAM": 10, "SUI": 10, "BNB": 100, "UNI": 100, "APT": 100,
    "ADA": 10, "TRX": 10, "LTC": 1000, "BCH": 1000, "HBAR": 10, "ICP": 100, "HYPE": 100,
    "EURUSD": 10, "GBPUSD": 10, "USDJPY": 1000, "USDCHF": 10, "USDCAD": 10,
    "AUDUSD": 10, "NZDUSD": 10, "USDKRW": 10000, "XAU": 10000, "XAG": 100, "WTI": 1000,
    "LIT": 100,
}
PRICE_DECIMALS_MAP = {
    "ETH": 2, "BTC": 1, "SOL": 3, "DOGE": 6, "XRP": 6, "LINK": 5, "AVAX": 4,
    "NEAR": 5, "DOT": 5, "GRAM": 5, "SUI": 5, "BNB": 4, "UNI": 4, "APT": 4,
    "ADA": 5, "TRX": 5, "LTC": 3, "BCH": 3, "HBAR": 5, "ICP": 4, "HYPE": 4,
    "EURUSD": 5, "GBPUSD": 5, "USDJPY": 3, "USDCHF": 5, "USDCAD": 5,
    "AUDUSD": 5, "NZDUSD": 5, "USDKRW": 2, "XAU": 2, "XAG": 4, "WTI": 3,
    "LIT": 4,
}
MIN_BASE_AMOUNT_MAP = {
    "ETH": 0.005, "BTC": 0.0001, "SOL": 0.1, "DOGE": 100.0, "XRP": 7.0, "LINK": 1.0, "AVAX": 1.0,
    "NEAR": 4.0, "DOT": 9.5, "GRAM": 5.0, "SUI": 10.0, "BNB": 0.02, "UNI": 2.0, "APT": 10.0,
    "ADA": 45.0, "TRX": 25.0, "LTC": 0.15, "BCH": 0.035, "HBAR": 100.0, "ICP": 3.5, "HYPE": 0.15,
    "EURUSD": 6.5, "GBPUSD": 5.5, "USDJPY": 0.05, "USDCHF": 8.0, "USDCAD": 5.5,
    "AUDUSD": 10.0, "NZDUSD": 10.0, "USDKRW": 0.005, "XAU": 0.002, "XAG": 0.15, "WTI": 0.1,
    "LIT": 3.5,
}


def get_precision(symbol):
    return PRECISION_MAP.get(symbol, 10000)


def get_price_decimals(symbol):
    return PRICE_DECIMALS_MAP.get(symbol, 2)


def get_min_base_amount(symbol):
    # Bot-seitige Mindestgroesse entfernt: nur noch die kleinste handelbare Einheit (1 Tick der Mengen-Praezision).
    # Die Boerse lehnt zu kleine Orders selbst ab (Log: "Order abgelehnt"). Alte Werte: MIN_BASE_AMOUNT_MAP.
    try:
        return 1.0 / float(get_precision(symbol))
    except Exception:
        return 0.0001


PORT = int(os.getenv("PORT", "10000"))

# ========== DASHBOARD-ZUGANGSSCHUTZ ==========
# Ohne das ist das Dashboard fuer jeden mit dem Link offen einsehbar UND bedienbar
# (Config aendern, Positionen schliessen, Bot stoppen). Passwort per Env-Var DASHBOARD_PASSWORD
# setzen (in Render unter "Environment"), sonst wird bei jedem Start ein zufaelliges Passwort
# generiert und einmalig ins Log geschrieben - dann aber bei jedem Neustart/Redeploy ein anderes!
# Fuer dauerhaften, gleichbleibenden Zugriff DASHBOARD_PASSWORD unbedingt in Render setzen.
DASHBOARD_USERNAME = os.getenv("DASHBOARD_USERNAME", "admin")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD")
DASHBOARD_PASSWORD_GENERATED = False
if not DASHBOARD_PASSWORD:
    DASHBOARD_PASSWORD = secrets.token_urlsafe(12)
    DASHBOARD_PASSWORD_GENERATED = True


@web.middleware
async def basic_auth_middleware(request, handler):
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Basic "):
        try:
            decoded = base64.b64decode(auth_header[6:]).decode("utf-8")
            username, _, password = decoded.partition(":")
        except Exception:
            username, password = "", ""
        if secrets.compare_digest(username, DASHBOARD_USERNAME) and secrets.compare_digest(password, DASHBOARD_PASSWORD):
            return await handler(request)
    return web.Response(
        status=401,
        headers={"WWW-Authenticate": 'Basic realm="Trading Bot Dashboard"'},
        text="401 Unauthorized - Dashboard ist passwortgeschuetzt",
    )

# ========== WELCHE COINS LAUFEN SOLLEN ==========
# Komma-getrennt, z.B. GRID_SYMBOLS="BTC,SOL,ETH". Default: nur BTC (abwaertskompatibel).
SYMBOLS = [s.strip().upper() for s in (os.getenv("GRID_SYMBOLS") or os.getenv("GRID_SYMBOL") or "BTC").split(",") if s.strip()] or ["BTC"]
for _s in SYMBOLS:
    if _s not in MARKET_INDICES:
        raise ValueError(f"Symbol {_s} nicht in MARKET_INDICES - hier ergänzen")

MARKET_INDEX_TO_SYMBOL = {MARKET_INDICES[s]: s for s in SYMBOLS}

def default_config():
    return {
        "dry_run": os.getenv("DRY_RUN", "true").lower() == "true",
        "binance_market_type": os.getenv("BINANCE_MARKET_TYPE", "spot"),  # "spot" oder "futures" -
        # gilt global fuer JEDE Kerzen-basierte Strategie (Backtest UND live): "futures" nutzt
        # Binance USD-M Perpetual (fapi.binance.com) statt Spot - dieselben Symbolnamen, aber
        # eigener (leicht abweichender) Kurs. Wichtig zum 1:1-Vergleich mit TradingView-Charts
        # auf ".P"-Symbolen (z.B. "BTCUSDT.P"), die selbst auf dem Perpetual-Kurs basieren.
        "trade_account": os.getenv("TRADE_ACCOUNT", "main"),   # "main" = Hauptkonto, "sub" = Unterkonto (GRID_ACCOUNT_INDEX/GRID_PRIVATE_KEY wie beim Grid)
        "entry_mode": os.getenv("ENTRY_MODE", "grid"),  # "grid", "grid_v2", "grid_scalp", "ab_breakout" (weitere folgen bei Bedarf)
        "margin": float(os.getenv("GRID_MARGIN", "20")),
        "leverage": int(os.getenv("GRID_LEVERAGE", "3")),
        "grid_mode": os.getenv("GRID_MODE", "pct"),  # "pct" oder "usd"
        "grid_direction_mode": os.getenv("GRID_DIRECTION_MODE", "both"),  # "both" | "long_only" | "short_only"
        "grid_step_pct": float(os.getenv("GRID_STEP_PCT", "0.25")),
        "tp_step_pct": float(os.getenv("TP_STEP_PCT", "0.25")),
        "grid_step_usd": float(os.getenv("GRID_STEP_USD", "150")),
        "tp_step_usd": float(os.getenv("TP_STEP_USD", "150")),
        "max_nachkauf": int(os.getenv("MAX_NACHKAUF", "5")),
        "grid_sl_enabled": os.getenv("GRID_SL_ENABLED", "false").lower() == "true",
        "grid_sl_manual_usd": float(os.getenv("GRID_SL_MANUAL_USD", "20.0")),
        "grid_anchor_follow_enabled": os.getenv("GRID_ANCHOR_FOLLOW_ENABLED", "false").lower() == "true",  # nur relevant bei long_only/short_only - siehe on_price_update
        "grid_anchor_follow_pct": float(os.getenv("GRID_ANCHOR_FOLLOW_PCT", "1.0")),  # ab wie viel % Abstand vom Anker (in der gesperrten Richtung) der Anker auf den aktuellen Kurs nachgezogen wird
        "grid_sl_cooldown_min": float(os.getenv("GRID_SL_COOLDOWN_MIN", "0")),  # Pause nach Grid-SL; 0 = aus. Ohne das baut der Bot im Trend sofort dieselbe Position wieder auf.
        # ===== Grid-Scalp (Maker-Only, entry_mode "grid_scalp") =====
        # gs_step_notional_usd hat eine Obergrenze durch den SPREAD, nicht durchs Risiko:
        # Kosten pro Round-Trip = Notional x Spread. Bei fixem 1$-TP frisst ein zu grosses
        # Notional das Ziel komplett auf. probe_grid_scalp() misst den Spread und rechnet
        # den passenden Wert aus - der Default hier ist nur eine Schaetzung.
        "gs_step_notional_usd": float(os.getenv("GS_STEP_NOTIONAL_USD", "1000")),
        "gs_max_levels": int(os.getenv("GS_MAX_LEVELS", "5")),
        "gs_step_pct": float(os.getenv("GS_STEP_PCT", "0.10")),
        "gs_tp_usd": float(os.getenv("GS_TP_USD", "1.0")),
        "gs_flatten_usd": float(os.getenv("GS_FLATTEN_USD", "25.0")),
        "gs_cooldown_min": float(os.getenv("GS_COOLDOWN_MIN", "30")),
        "gs_anchor_follow_pct": float(os.getenv("GS_ANCHOR_FOLLOW_PCT", "1.0")),
        "gs_requote_ticks": int(os.getenv("GS_REQUOTE_TICKS", "2")),
        "gs_max_open_orders": int(os.getenv("GS_MAX_OPEN_ORDERS", "8")),
        "gs_poll_seconds": float(os.getenv("GS_POLL_SECONDS", "2.0")),
        # ===== MM Snipe (Market-Maker nach "Protector Engine", entry_mode "mm_snipe", siehe mm_snipe.py) =====
        "mm_notional_usd": 50.0, "mm_gamma": 0.1, "mm_k": 1.5, "mm_horizon_s": 30.0, "mm_vol_window_s": 60, "mm_sigma_floor_bps": 0.3,
        "mm_min_half_spread_bps": 0.5, "mm_requote_bps": 0.4, "mm_snipe_bps": 5.0, "mm_snipe_window_ms": 1000, "mm_snipe_pause_ms": 2000,
        "mm_max_loss_usd": 1.0, "mm_pos_limit_usd": 300.0, "mm_cb_avg_loss": 0.08, "mm_cb_trades": 10, "mm_cb_pause_s": 600,
        "mm_stale_ms": 1000, "mm_feed": "futures", "mm_poll_seconds": 1.0, "mm_sync_seconds": 3.0,
        # ===== Klassischer Grid-Bot (entry_mode "grid_classic") =====
        "gc_direction": "long", "gc_lower": 0.0, "gc_upper": 0.0, "gc_auto_pct": 5.0, "gc_levels": 20,
        "gc_spacing": "arith", "gc_size_usd": 200.0, "gc_max_lots": 0, "gc_open_each_side": 6, "gc_exit_orders": 15,
        "gc_stop_pct": 0.0, "gc_poll_seconds": 5.0, "gc_initial_buy": True,
        "gc_trend_mode": "off", "gc_trend_tf": "1h", "gc_trend_ilen": 4, "gc_trend_slen": 50, "gc_trend_on_flip": "wait",
        # ===== Scalp VWAP OBV RSI (Mean-Reversion Scalper, entry_mode "scalp_vwap_obv_rsi") =====
        # Positionsgroesse laeuft ueber die gemeinsamen margin/leverage-Felder oben (wie bei
        # Grid/AB-Breakout/RSI/MVWAP) - kein eigenes scalp_position_size_usd noetig.
        "scalp_timeframe": os.getenv("SCALP_TIMEFRAME", "5m"),
        "scalp_vwap_length": int(os.getenv("SCALP_VWAP_LENGTH", "60")),
        "scalp_rsi_length": int(os.getenv("SCALP_RSI_LENGTH", "5")),
        "scalp_rsi_upper": float(os.getenv("SCALP_RSI_UPPER", "70")),
        "scalp_rsi_lower": float(os.getenv("SCALP_RSI_LOWER", "30")),
        "scalp_docht_threshold": float(os.getenv("SCALP_DOCHT_THRESHOLD", "0.5")),
        "scalp_sl_mode": os.getenv("SCALP_SL_MODE", "pct"),  # "pct" (Standard) oder "usd"
        "scalp_sl_pct": float(os.getenv("SCALP_SL_PCT", "0.6")),  # SL in % ab Ø-Einstieg, Standard 0.6%, einstellbar
        "scalp_sl_usd": float(os.getenv("SCALP_SL_USD", "5.0")),  # SL in $ Verlust ab Ø-Einstieg, falls scalp_sl_mode="usd"
        "scalp_max_nachkauf": int(os.getenv("SCALP_MAX_NACHKAUF", "3")),  # bis zu 3 Nachkaeufe, wie im MVWAP-Skript
        "scalp_nachkauf_min_abstand_usd": float(os.getenv("SCALP_NACHKAUF_MIN_ABSTAND_USD", "0.0")),
        "scalp_nachkauf_min_candles": int(os.getenv("SCALP_NACHKAUF_MIN_CANDLES", "10")),  # Mindestabstand zum letzten Fill in Kerzen, Standard 10
        "scalp_nachkauf_require_reversal": os.getenv("SCALP_NACHKAUF_REQUIRE_REVERSAL", "true").lower() == "true",  # Nachkauf nur, wenn die
        # neu geschlossene Kerze selbst wie eine Trendwende aussieht (Kerzenfarbe in Richtung Mittellinie UND
        # Schlusskurs jenseits des letzten Schlusskurses in dieselbe Richtung) - verhindert, dass bei einem
        # laengeren durchlaufenden Trend JEDE weitere Kerze im Band automatisch nachkauft, obwohl der Kurs
        # einfach nur weiter in dieselbe Richtung durchlaeuft statt sich der Mittellinie wieder anzunaehern.
        "scalp_tp1_full_close": os.getenv("SCALP_TP1_FULL_CLOSE", "false").lower() == "true",  # true = TP1 schliesst 100% statt 50% (dann kein TP2 mehr)
        "scalp_tp1_require_profit": os.getenv("SCALP_TP1_REQUIRE_PROFIT", "true").lower() == "true",  # TP1 nur ausloesen,
        # wenn die (bei jeder Kerze neu berechnete) Mittellinie noch auf der profitablen Seite des
        # Ø-Einstiegs liegt - sonst warten (SL bleibt aktiv) statt mit kleinem Verlust bei "TP1" rauszugehen
        "scalp_halfway_sl_enabled": os.getenv("SCALP_HALFWAY_SL_ENABLED", "true").lower() == "true",  # nach TP1: auf halbem Weg zu TP2 den SL zusaetzlich auf die Mittellinie nachziehen
        "scalp_supertrend_filter_enabled": os.getenv("SCALP_SUPERTREND_FILTER_ENABLED", "false").lower() == "true",  # uebergeordneter SuperTrend-Trendfilter (hoehere Zeiteinheit)
        "scalp_supertrend_filter_resolution": os.getenv("SCALP_SUPERTREND_FILTER_RESOLUTION", "15m"),
        "scalp_supertrend_filter_multiplier": float(os.getenv("SCALP_SUPERTREND_FILTER_MULTIPLIER", "3.0")),
        "scalp_supertrend_filter_atr_period": int(os.getenv("SCALP_SUPERTREND_FILTER_ATR_PERIOD", "10")),
        "scalp_ms_trend_mode": os.getenv("SCALP_MS_TREND_MODE", "off"),   # Marktstruktur-Filter: off / intern / swing
        "scalp_ms_trend_tf": os.getenv("SCALP_MS_TREND_TF", "5m"),        # 10s/30s/1m/5m/15m/30m/1h/4h
        "scalp_ms_trend_ilen": int(os.getenv("SCALP_MS_TREND_ILEN", "4")),
        "scalp_ms_trend_slen": int(os.getenv("SCALP_MS_TREND_SLEN", "50")),
        # ===== Liquidity Waves (Nachbau des gleichnamigen Pine-Script-Indikators) =====
        # Markiert Kerzen mit kleinem Koerper (relativ zur Kerzenspanne) als "Sweep"-Kerzen: eine
        # bearische Sweep-Kerze setzt ein Level am HOCH (Short/Sell-Level), eine bullische am TIEF
        # (Long/Buy-Level). Von den neuesten "liq_max_levels" Levels zaehlen nur die "gueltigen"
        # (Short-Level noch UEBER dem Kurs, Long-Level noch UNTER dem Kurs, falls liq_side_filter an) -
        # daraus ergibt sich Buyers% (Anteil gueltiger Long-Level) und Sellers% (Anteil gueltiger
        # Short-Level). Long-Einstieg wenn Buyers% unter liq_entry_threshold_pct faellt (Kontra-
        # Signal: kaum noch Kauf-Liquiditaet uebrig), Short spiegelbildlich mit Sellers%. TP1 (50%
        # der Position) sobald der jeweilige Prozentwert wieder auf liq_tp1_pct steht, TP2 (Rest)
        # bei liq_tp2_pct. SL ist ein fester $-Verlust ab Ø-Einstieg (kein Nachkauf/DCA).
        "liq_timeframe": os.getenv("LIQ_TIMEFRAME", "5m"),
        "liq_body_max_pct": float(os.getenv("LIQ_BODY_MAX_PCT", "50.0")),  # max. Koerper in % der Kerzenspanne, um als Sweep-Kerze zu zaehlen
        "liq_max_levels": int(os.getenv("LIQ_MAX_LEVELS", "50")),  # wie viele der neuesten Level insgesamt betrachtet werden
        "liq_side_filter": os.getenv("LIQ_SIDE_FILTER", "true").lower() == "true",  # nur Short-Level ueber / Long-Level unter dem Kurs zaehlen
        "liq_dup_remove": os.getenv("LIQ_DUP_REMOVE", "true").lower() == "true",  # aelteres Level derselben Art ungueltig, wenn ein spaeteres auf (fast) gleicher Hoehe liegt
        "liq_dup_tolerance_usd": float(os.getenv("LIQ_DUP_TOLERANCE_USD", "0.0")),  # Toleranz fuer "gleiche Hoehe" in $ (Ersatz fuer "Ticks" aus dem Original, da wir keine Tick-Groesse pro Symbol fuehren)
        "liq_entry_threshold_pct": float(os.getenv("LIQ_ENTRY_THRESHOLD_PCT", "5.0")),  # Long wenn Buyers% < das, Short wenn Sellers% < das
        "liq_tp1_pct": float(os.getenv("LIQ_TP1_PCT", "50.0")),  # TP1 (50% Teil-Exit, SL -> Einstieg) sobald Buyers%/Sellers% wieder hier steht
        "liq_tp2_pct": float(os.getenv("LIQ_TP2_PCT", "85.0")),  # TP2 (Rest-Exit) sobald Buyers%/Sellers% hier steht
        "liq_sl_usd": float(os.getenv("LIQ_SL_USD", "5.0")),  # fester $-Verlust ab Ø-Einstieg
        "liq_tp1_require_profit": os.getenv("LIQ_TP1_REQUIRE_PROFIT", "true").lower() == "true",  # TP1 haengt am Imbalance-%, nicht am Preis - kann sonst im Minus feuern; wenn an, wird dann bis TP2/SL gewartet
        "liq_max_nachkauf": int(os.getenv("LIQ_MAX_NACHKAUF", "0")),  # 0 = kein Nachkauf, sonst bis zu X Nachkaeufe
        "liq_nachkauf_progress_pct": float(os.getenv("LIQ_NACHKAUF_PROGRESS_PCT", "30.0")),  # Nachkauf nur, wenn Buyers%/Sellers% seit Einstieg mind. hierhin gestiegen war, TP1 aber nicht erreicht wurde, und dann wieder unter die Einstiegs-Schwelle faellt (erneutes Einstiegssignal)
        # ===== Wellenanker (WaveTrend-Punkte, siehe compute_wavetrend_series in strategies.py) =====
        # Long-Punkt: WaveTrend-Welle (wt1) kreuzt die Signallinie (wt2) von unten, waehrend wt2
        # unter -wa_zone1 steht (ueberverkauft) - Short-Punkt spiegelbildlich ueber +wa_zone1.
        # TP ueber wa_tp_mode waehlbar: "gegentrade" (Exit bei entgegengesetztem Punkt), "ueberlauf"
        # (Exit sobald wt2 wieder bis wa_ueberlauf_level zurueckgelaufen ist) oder "fester_betrag"
        # ($-Gewinn). SL ist immer ein fester $-Verlust (wa_sl_usd). Nachkauf: bis zu wa_max_nachkauf
        # (0-4) weitere Einstiege bei jedem weiteren Punkt in dieselbe Richtung.
        "wa_timeframe": os.getenv("WA_TIMEFRAME", "15m"),
        "wa_src": os.getenv("WA_SRC", "close"),  # close/hlc3/ohlc4/hl2 - Quelle der Welle
        "wa_n1": int(os.getenv("WA_N1", "10")),  # Kanal-Laenge
        "wa_n2": int(os.getenv("WA_N2", "21")),  # Durchschnitt-Laenge
        "wa_sig_len": int(os.getenv("WA_SIG_LEN", "4")),  # Signallinien-Glaettung
        "wa_wave_scale": float(os.getenv("WA_WAVE_SCALE", "1.35")),  # streckt die Welle (wt1 *= wave_scale), damit sie die Zonen so oft erreicht wie im Original-Indikator
        "wa_zone1": float(os.getenv("WA_ZONE1", "53.0")),  # Zone: Long-Punkt wenn wt2 < -zone1, Short wenn wt2 > zone1
        "wa_entry_mode": os.getenv("WA_ENTRY_MODE", "zone"),  # "zone" = Kreuzung ausserhalb der Zone, "level" = Durchbruch durch +-wa_level
        "wa_level": float(os.getenv("WA_LEVEL", "10")),  # Level-Modus: Long beim Durchbruch von -X nach oben, Short bei +X nach unten (0-30)
        "wa_open_every": 1,                                   # nur jedes N-te Signal (je Richtung) oeffnet eine Position; Schliessen bleibt beim ersten Gegensignal
        "wa_trend_mode": os.getenv("WA_TREND_MODE", "off"),   # Trendfilter: off / intern / swing (Marktstruktur BOS/CHoCH)
        "wa_trend_tf": os.getenv("WA_TREND_TF", "1h"),        # Zeitebene des Trends
        "wa_trend_ilen": 4, "wa_trend_slen": 50,              # Pivot-Laengen (intern / swing)
        "wa_tp_cross_zero": os.getenv("WA_TP_CROSS_ZERO", "off"),  # TP 'Gegenkreuzung': off | reversal (Long nur ueber 0, Short nur unter 0 schliessen) | trend
        "wa_signal_timing": os.getenv("WA_SIGNAL_TIMING", "live"),   # live = sofort beim Kreis (laufende Kerze) | close = erst bei Kerzenschluss (voller Punkt)
        "wa_cross_zero": os.getenv("WA_CROSS_ZERO", "off"),    # Kreuzung zu Kreuzung: off | reversal (Long nur unter 0, Short nur ueber 0) | trend (umgekehrt)
        "wa_level_line": os.getenv("WA_LEVEL_LINE", "signal"),  # Level-Modus: signal / wave / both
        "wa_max_nachkauf": int(os.getenv("WA_MAX_NACHKAUF", "0")),  # 0 = kein Nachkauf, sonst bis zu X (max. 20)
        "wa_reverse_only_profit": os.getenv("WA_REVERSE_ONLY_PROFIT", "false").lower() == "true",  # Gegentrade/Wechsel nur, wenn die laufende Position im Plus liegt (nie mit Verlust drehen)
        "wa_nachkauf_min_pct": float(os.getenv("WA_NACHKAUF_MIN_PCT", "0")),  # Nachkauf nur, wenn der Kurs mind. X % vom letzten Einstieg entfernt ist (0 = aus)
        "wa_tp_mode": os.getenv("WA_TP_MODE", "gegentrade"),  # gegentrade / ueberlauf / fester_betrag
        "wa_ueberlauf_level": float(os.getenv("WA_UEBERLAUF_LEVEL", "45.0")),  # nur Modus "ueberlauf" - entspricht "Überlauf" im Original
        "wa_tp_usd": float(os.getenv("WA_TP_USD", "10.0")),  # nur Modus "fester_betrag"
        "wa_sl_usd": float(os.getenv("WA_SL_USD", "5.0")),  # fester $-Verlust ab Ø-Einstieg
        "bot_active": True,
        "auto_reverse": os.getenv("AUTO_REVERSE", "true").lower() == "true",
        # ===== Grid 2 (zweite, unabhaengige Grid-Strategie mit Revisit- und Verdopplungs-Option) =====
        "g2_mode": os.getenv("G2_MODE", "pct"),  # "pct" oder "usd"
        "g2_direction_mode": os.getenv("G2_DIRECTION_MODE", "both"),  # "both" | "long_only" | "short_only" | "smart"
        "g2_step_pct": float(os.getenv("G2_STEP_PCT", "0.25")),
        "g2_tp_step_pct": float(os.getenv("G2_TP_STEP_PCT", "0.25")),
        "g2_step_usd": float(os.getenv("G2_STEP_USD", "150")),
        "g2_tp_step_usd": float(os.getenv("G2_TP_STEP_USD", "150")),
        "g2_max_nachkauf": int(os.getenv("G2_MAX_NACHKAUF", "5")),
        "g2_sl_enabled": os.getenv("G2_SL_ENABLED", "false").lower() == "true",
        "g2_sl_mode": os.getenv("G2_SL_MODE", "usd"),  # "usd" oder "pct" - beide schliessen die GESAMTE Position
        "g2_sl_manual_usd": float(os.getenv("G2_SL_MANUAL_USD", "20.0")),
        "g2_sl_pct": float(os.getenv("G2_SL_PCT", "5.0")),  # Notausstieg als % vom Ø-Einstieg, falls g2_sl_mode="pct"
        "g2_anchor_follow_enabled": os.getenv("G2_ANCHOR_FOLLOW_ENABLED", "false").lower() == "true",
        "g2_anchor_follow_pct": float(os.getenv("G2_ANCHOR_FOLLOW_PCT", "1.0")),
        "g2_auto_reverse": os.getenv("G2_AUTO_REVERSE", "true").lower() == "true",
        "g2_revisit_enabled": os.getenv("G2_REVISIT_ENABLED", "false").lower() == "true",  # Nachkauf-Schwelle bleibt FEST am Anker-Level statt sich mit jedem Nachkauf weiter zu verschieben - kann dadurch mehrfach an derselben Kursmarke ausloesen
        "g2_revisit_rearm_pct": float(os.getenv("G2_REVISIT_REARM_PCT", "50.0")),  # Mindest-Erholung (in % der Grid-Stufe) bevor ein Level wieder "scharf" wird - schuetzt vor Ausloesen durch reines Markt-Rauschen
        "g2_double_enabled": os.getenv("G2_DOUBLE_ENABLED", "false").lower() == "true",  # jede Nachkauf-Stufe verdoppelt die Positionsgroesse der vorherigen (1x, 2x, 4x, 8x, ...)
        "g2_size_multiplier": float(os.getenv("G2_SIZE_MULTIPLIER", "1.0")),  # Alternative zu g2_double_enabled: frei waehlbarer Faktor statt fixer Verdopplung (1.0 = aus, greift nur wenn g2_double_enabled=false)
        "g2_deviation_multiplier": float(os.getenv("G2_DEVIATION_MULTIPLIER", "1.0")),  # jeder weitere Nachkauf braucht einen groesseren Abstand als der vorherige (1.0 = fix wie bisher)
        # HalfTrend (portiert aus "HalfTrend Long/Short Signal Engine [BigBeluga]", Basis:
        # everget's HalfTrend-Indikator): ATR-Periode ist im Original fest auf 100. Channel-
        # Deviation und Base-Risk-Multiplikator sind hier (anders als im rein optischen Original)
        # echte SL-/TP-Abstands-Multiplikatoren (in ATR2-Vielfachen), damit beide Parameter
        # tatsaechlich das Backtest-/Sweep-Ergebnis beeinflussen:
        # Al-Shatri Breakout (portiert aus Pine-Script "Al-Shatri | Arabic Breakout • Entry &
        # 3 Targets (Presets)"): Range-Breakout + EMA-Trend + RSI + optionaler Volumen-Filter.
        # Preset uebernimmt die Original-Presets 1:1, "custom" nutzt die ab_*-Werte direkt.
        # Ausstieg: Wechsel-System (Gegen-Signal schliesst die Position und oeffnet die Gegenrichtung,
        # immer im Markt) + optionaler fester Dollar-SL. KEIN ATR-SL, keine Targets/Teilverkaeufe.
        "ab_resolution": os.getenv("AB_RESOLUTION", "1m"),
        "ab_preset": os.getenv("AB_PRESET", "intraday"),  # scalping/intraday/swing/custom
        "ab_lookback": int(os.getenv("AB_LOOKBACK", "20")),
        "ab_fast_len": int(os.getenv("AB_FAST_LEN", "20")),
        "ab_slow_len": int(os.getenv("AB_SLOW_LEN", "50")),
        "ab_rsi_len": int(os.getenv("AB_RSI_LEN", "14")),
        "ab_rsi_gate": float(os.getenv("AB_RSI_GATE", "55")),
        "ab_use_volume": os.getenv("AB_USE_VOLUME", "false").lower() == "true",
        "ab_vol_mult": float(os.getenv("AB_VOL_MULT", "1.5")),
        "ab_atr_len": int(os.getenv("AB_ATR_LEN", "14")),
        "ab_direction_mode": os.getenv("AB_DIRECTION_MODE", "both"),
        "ab_sl_cooldown_seconds": float(os.getenv("AB_SL_COOLDOWN_SECONDS", "30")),
        # Signal (Range/EMA/RSI, plus der ATR fuer den Plan-Modus) auf Heikin-Ashi-Kerzen statt
        # normalen Kerzen berechnen - wie bei Diamond Algo/UT Bot/Candle DNA. Ein-/Ausstieg loest
        # weiterhin am ECHTEN Marktpreis aus.
        "ab_use_heikin_ashi": os.getenv("AB_USE_HEIKIN_ASHI", "false").lower() == "true",

        # ================= EMA + RSI (Smart Money Zone Tracker, portiert aus Pine v6) =================
        # Long: Schluss > EMA und RSI > Mittellinie (Short umgekehrt), Trigger nur auf der Flanke,
        # auf geschlossenen Kerzen. SL = Tief/Hoch der letzten N Kerzen VOR der Signal-Kerze.
        # TP1/2/3 = 1x/2x/3x Schritt (fester Preisabstand oder ATR-Vielfaches). Ausstieg "plan"
        # (SL + Teilverkaeufe) oder "flip" (Gegen-Signal dreht, SL bleibt). Immer nur eine Position je Coin.
        "er_resolution": os.getenv("ER_RESOLUTION", "1m"),
        "er_ema_len": int(os.getenv("ER_EMA_LEN", "9")),
        "er_rsi_len": int(os.getenv("ER_RSI_LEN", "14")),
        "er_rsi_mid": float(os.getenv("ER_RSI_MID", "50")),
        "er_invert": os.getenv("ER_INVERT", "false").lower() == "true",
        "er_direction_mode": os.getenv("ER_DIRECTION_MODE", "both"),
        "er_exit_mode": os.getenv("ER_EXIT_MODE", "plan"),
        "er_sl_lookback": int(os.getenv("ER_SL_LOOKBACK", "4")),
        "er_sl_buffer_pct": float(os.getenv("ER_SL_BUFFER_PCT", "0.0")),
        "er_tp_mode": os.getenv("ER_TP_MODE", "atr"),  # "atr" (ATR-Vielfaches) oder "fixed" (fester Preisabstand)
        "er_tp_step_usd": float(os.getenv("ER_TP_STEP_USD", "10.0")),
        "er_tp_step_atr_mult": float(os.getenv("ER_TP_STEP_ATR_MULT", "1.0")),
        "er_atr_len": int(os.getenv("ER_ATR_LEN", "14")),
        "er_tp1_close_pct": float(os.getenv("ER_TP1_CLOSE_PCT", "33")),
        "er_tp2_close_pct": float(os.getenv("ER_TP2_CLOSE_PCT", "50")),
        "er_sl_to_breakeven_on_tp1": os.getenv("ER_SL_TO_BREAKEVEN_ON_TP1", "true").lower() == "true",
        "er_sl_to_tp1_on_tp2": os.getenv("ER_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "er_sl_cooldown_seconds": float(os.getenv("ER_SL_COOLDOWN_SECONDS", "30")),
        # ===== Wellenanker MTF Spread Trend (entry_mode mtf_spread) =====
        "mt_resolution": os.getenv("MT_RESOLUTION", "5m"),
        "mt_use_b1": os.getenv("MT_USE_B1", "true").lower() == "true",
        "mt_block1": os.getenv("MT_BLOCK1", "1m,3m,5m"),
        "mt_use_b2": os.getenv("MT_USE_B2", "true").lower() == "true",
        "mt_block2": os.getenv("MT_BLOCK2", "15m,30m,45m"),
        "mt_use_b3": os.getenv("MT_USE_B3", "true").lower() == "true",
        "mt_block3": os.getenv("MT_BLOCK3", "1h,2h,4h"),
        "mt_n1": int(os.getenv("MT_N1", "10")),
        "mt_n2": int(os.getenv("MT_N2", "21")),
        "mt_sig": int(os.getenv("MT_SIG", "4")),
        "mt_scale": float(os.getenv("MT_SCALE", "1.35")),
        "mt_src": os.getenv("MT_SRC", "close"),
        "mt_spread_full": float(os.getenv("MT_SPREAD_FULL", "15.0")),
        "mt_signal_mode": os.getenv("MT_SIGNAL_MODE", "zone"),   # zone = gruener/roter Hintergrund, cross = Dreh durch Level
        "mt_confirm_bars": int(os.getenv("MT_CONFIRM_BARS", "3")),   # Zone muss so viele Kerzen halten, bevor das Signal gilt
        "mt_red_below": float(os.getenv("MT_RED_BELOW", "-20.0")),
        "mt_green_above": float(os.getenv("MT_GREEN_ABOVE", "20.0")),
        "mt_buy_level": float(os.getenv("MT_BUY_LEVEL", "-40.0")),
        "mt_sell_level": float(os.getenv("MT_SELL_LEVEL", "40.0")),
        "mt_lookback": int(os.getenv("MT_LOOKBACK", "2")),
        "mt_use_limit_filter": os.getenv("MT_USE_LIMIT_FILTER", "true").lower() == "true",
        "mt_long_limit": float(os.getenv("MT_LONG_LIMIT", "-20.0")),
        "mt_short_limit": float(os.getenv("MT_SHORT_LIMIT", "20.0")),
        "mt_use_accel": os.getenv("MT_USE_ACCEL", "true").lower() == "true",
        "mt_accel": float(os.getenv("MT_ACCEL", "0.5")),
        "mt_force_change": os.getenv("MT_FORCE_CHANGE", "true").lower() == "true",
        "mt_direction_mode": os.getenv("MT_DIRECTION_MODE", "both"),
        "mt_exit_mode": os.getenv("MT_EXIT_MODE", "flip"),
        "mt_sl_usd": float(os.getenv("MT_SL_USD", "5.0")),   # fester SL: Verlust der Position in $ (0 = aus)
        "mt_tp_usd": float(os.getenv("MT_TP_USD", "5.0")),   # fester TP: Gewinn der Position in $ (0 = aus); im Plan-Modus = Schritt (TP1 = 1x, TP2 = 2x, TP3 = 3x)
        "mt_tp1_close_pct": float(os.getenv("MT_TP1_CLOSE_PCT", "33.0")),
        "mt_tp2_close_pct": float(os.getenv("MT_TP2_CLOSE_PCT", "50.0")),
        "mt_sl_to_breakeven_on_tp1": os.getenv("MT_SL_TO_BREAKEVEN_ON_TP1", "true").lower() == "true",
        "mt_sl_to_tp1_on_tp2": os.getenv("MT_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "mt_sl_cooldown_seconds": float(os.getenv("MT_SL_COOLDOWN_SECONDS", "30.0")),

        # ===== Pure Momentum Oscillator (entry_mode pure_momentum) =====
        "pm_resolution": os.getenv("PM_RESOLUTION", "5m"),
        "pm_len": int(os.getenv("PM_LEN", "45")),
        "pm_long": float(os.getenv("PM_LONG", "0.05")),
        "pm_short": float(os.getenv("PM_SHORT", "-0.05")),
        "pm_direction_mode": os.getenv("PM_DIRECTION_MODE", "both"),
        "pm_sl_usd": float(os.getenv("PM_SL_USD", "5.0")),   # fester SL: Verlust der Position in $ (0 = aus)
        "pm_tp_usd": float(os.getenv("PM_TP_USD", "5.0")),   # fester TP: Gewinn der Position in $ (0 = aus)
        "pm_trail_usd": float(os.getenv("PM_TRAIL_USD", "0")),   # Trailing-Stop-Abstand in $ (0 = aus)
        "pm_sl_cooldown_seconds": float(os.getenv("PM_SL_COOLDOWN_SECONDS", "30.0")),

        # ===== SAR + EMA Wechsel (entry_mode sar_ema): Parabolic SAR + EMA, Signal in den ersten N Kerzen eines neuen SAR-Trends =====
        "sa_resolution": os.getenv("SA_RESOLUTION", "5m"),
        "sa_start": float(os.getenv("SA_START", "0.02")),
        "sa_inc": float(os.getenv("SA_INC", "0.02")),
        "sa_max": float(os.getenv("SA_MAX", "0.2")),
        "sa_ema_len": int(os.getenv("SA_EMA_LEN", "10")),
        "sa_max_bars": int(os.getenv("SA_MAX_BARS", "3")),
        "sa_direction_mode": os.getenv("SA_DIRECTION_MODE", "both"),
        "sa_exit_on_flip": os.getenv("SA_EXIT_ON_FLIP", "true").lower() == "true",   # Trade beenden, sobald der SAR gegen die Position dreht
        "sa_be_on": os.getenv("SA_BE_ON", "false").lower() == "true",        # Breakeven: Stop auf Einstieg, sobald der Gewinn den Wert erreicht
        "sa_be_usd": float(os.getenv("SA_BE_USD", "0")),
        "sa_trail_on": os.getenv("SA_TRAIL_ON", "false").lower() == "true",  # Trailing-Stop ab Gewinn-Startwert, fester $-Abstand zum besten Kurs
        "sa_trail_start_usd": float(os.getenv("SA_TRAIL_START_USD", "0")),
        "sa_trail_usd": float(os.getenv("SA_TRAIL_USD", "0")),
        "sa_sl_usd": float(os.getenv("SA_SL_USD", "0")),   # optionaler fester SL: Verlust der Position in $ (0 = aus)
        "sa_tp_usd": float(os.getenv("SA_TP_USD", "0")),   # optionaler fester TP: Gewinn der Position in $ (0 = aus)

        # ===== Dollar701 SuperTrend (entry_mode dollar701) =====
        "dv_resolution": os.getenv("DV_RESOLUTION", "5m"),
        "dv_sens": float(os.getenv("DV_SENS", "7.0")),   # Sensitivity 1-15, 2 Nachkommastellen (Perioden=(S+1)*10, Multiplikator=(S+1)/2)
        "dv_direction_mode": os.getenv("DV_DIRECTION_MODE", "both"),
        "dv_exit_mode": os.getenv("DV_EXIT_MODE", "sltp"),   # sltp = SL/TP/Trail | reverse = immer im Trade, Gegen-Signal dreht sofort
        "dv_sl_usd": float(os.getenv("DV_SL_USD", "5.0")),
        "dv_tp_usd": float(os.getenv("DV_TP_USD", "5.0")),
        "dv_invert": os.getenv("DV_INVERT", "false").lower() == "true",   # Signale umdrehen
        "dv_trail_usd": float(os.getenv("DV_TRAIL_USD", "0")),   # Trailing-Stop-Abstand in $ (0 = aus)
        "dv_sl_cooldown_seconds": float(os.getenv("DV_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== Zero Lag Trend (entry_mode zero_lag): Zero-Lag-EMA mit Band, Trendzustand, Einstiegspfeile =====
        "zl_resolution": os.getenv("ZL_RESOLUTION", "5m"),
        "zl_length": int(os.getenv("ZL_LENGTH", "70")),                # Original: 70
        "zl_mult": float(os.getenv("ZL_MULT", "1.2")),                 # Original: 1.2
        "zl_direction_mode": os.getenv("ZL_DIRECTION_MODE", "both"),
        "zl_entry_mode": os.getenv("ZL_ENTRY_MODE", "signal"),         # signal = kleine Pfeile | trend = Trendwechsel
        "zl_exit_mode": os.getenv("ZL_EXIT_MODE", "trend_flip"),       # trend_flip | signal | sltp_only
        "zl_flip_on_exit": os.getenv("ZL_FLIP_ON_EXIT", "false").lower() == "true",
        "zl_be_usd": float(os.getenv("ZL_BE_USD", "0")),                # SL auf Einstieg ab X $ Buchgewinn (0 = aus)
        "zl_trail_usd": float(os.getenv("ZL_TRAIL_USD", "0")),          # $-Trailing-Stop, Abstand zum besten Kurs (0 = aus)
        "zl_trail_start_usd": float(os.getenv("ZL_TRAIL_START_USD", "0")),  # Trail erst ab X $ Buchgewinn aktiv (0 = sobald Gewinn = Abstand)
        "zl_ema_on": os.getenv("ZL_EMA_ON", "false").lower() == "true",     # EMA-Filter: Long nur ueber, Short nur unter der EMA
        "zl_ema_len": int(os.getenv("ZL_EMA_LEN", "50")),
        "zl_ema_tf": os.getenv("ZL_EMA_TF", ""),                            # Zeitebene der EMA ("" = wie die Strategie)
        "zl_adx_min": float(os.getenv("ZL_ADX_MIN", "0")),             # nur handeln, wenn ADX darueber liegt (0 = Filter aus)
        "zl_adx_len": int(os.getenv("ZL_ADX_LEN", "14")),
        "zl_adx_directional": os.getenv("ZL_ADX_DIRECTIONAL", "false").lower() == "true",
        "zl_invert": os.getenv("ZL_INVERT", "false").lower() == "true",   # Signale umdrehen
        "zl_wf_on": os.getenv("ZL_WF_ON", "false").lower() == "true",     # Wellenanker-Bestaetigung (Kreuzung vorher noetig)
        "zl_wf_zone": float(os.getenv("ZL_WF_ZONE", "30")),               # Kreuzung unter -Zone (Long) / ueber +Zone (Short)
        "zl_wf_bars": int(os.getenv("ZL_WF_BARS", "10")),                 # so viele Kerzen darf die Kreuzung zurueckliegen
        "zl_sl_mode": os.getenv("ZL_SL_MODE", "band"),                 # band | usd | aus
        "zl_sl_trail": os.getenv("ZL_SL_TRAIL", "false").lower() == "true",
        "zl_sl_usd": float(os.getenv("ZL_SL_USD", "5.0")),
        "zl_tp1_usd": float(os.getenv("ZL_TP1_USD", "0")),             # 0 = TP1 aus
        "zl_tp1_pct": float(os.getenv("ZL_TP1_PCT", "50")),
        "zl_tp2_usd": float(os.getenv("ZL_TP2_USD", "0")),             # 0 = TP2 aus
        "zl_tp2_pct": float(os.getenv("ZL_TP2_PCT", "100")),
        # ===== Gold Scalper (entry_mode gold_scalper): RSI-Banker-Kreuzung + Ausbruch ueber/unter Hoch/Tief der letzten 4h-Kerze, Ausstieg ueber ATR-Baender =====
        "gq_resolution": os.getenv("GQ_RESOLUTION", "1m"),
        "gq_htf_resolution": os.getenv("GQ_HTF_RESOLUTION", "4h"),   # Referenz-Zeitrahmen (Pine: Resolution 240)
        "gq_rsi_len": int(os.getenv("GQ_RSI_LEN", "50")),
        "gq_ma_len": int(os.getenv("GQ_MA_LEN", "8")),
        "gq_buy_level": float(os.getenv("GQ_BUY_LEVEL", "1.0")),
        "gq_sell_level": float(os.getenv("GQ_SELL_LEVEL", "1.0")),
        "gq_direction_mode": os.getenv("GQ_DIRECTION_MODE", "both"),
        "gq_atr_len": int(os.getenv("GQ_ATR_LEN", "14")),
        "gq_entry_cond": os.getenv("GQ_ENTRY_COND", "banker"),   # banker = Banker-Kreuzung + Referenzlinie | line = nur die Referenzlinie
        "gq_exit_mode": os.getenv("GQ_EXIT_MODE", "bands"),   # bands = SL am ATR-Band + TP1 + mitlaufendes Band | signal = von Signal zu Signal
        "gq_sl_mult": float(os.getenv("GQ_SL_MULT", "1.0")),   # SL-Band: Einstieg -/+ ATR * Faktor (= Risiko R)
        "gq_tp1_rr": float(os.getenv("GQ_TP1_RR", "1.0")),     # TP1 = R * Faktor (1 = 1:1)
        "gq_tp1_pct": float(os.getenv("GQ_TP1_PCT", "50")),    # Anteil der Position, der bei TP1 verkauft wird (danach SL auf Einstieg)
        "gq_trail_mult": float(os.getenv("GQ_TRAIL_MULT", "1.0")),   # mitlaufendes ATR-Band fuer den Rest nach TP1
        "gq_sl_cooldown_seconds": float(os.getenv("GQ_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== Punk Algo (entry_mode punk_algo): Range-Filter-Dreiecke als Einstieg, Gegen-Dreieck = Flip, WaveTrend-X = Ausstieg =====
        "pa_resolution": os.getenv("PA_RESOLUTION", "5m"),
        "pa_period1": int(os.getenv("PA_PERIOD1", "27")), "pa_mult1": float(os.getenv("PA_MULT1", "9.1")),
        "pa_period2": int(os.getenv("PA_PERIOD2", "55")), "pa_mult2": float(os.getenv("PA_MULT2", "1.3")),
        "pa_wt_exit_enabled": os.getenv("PA_WT_EXIT_ENABLED", "true").lower() == "true",   # WaveTrend-X beendet die Position
        "pa_wt_level": float(os.getenv("PA_WT_LEVEL", "53")),
        "pa_direction_mode": os.getenv("PA_DIRECTION_MODE", "both"),
        "pa_sl_usd": float(os.getenv("PA_SL_USD", "0")),   # fester SL: Verlust der Position in $ (0 = kein SL)
        "pa_tp_usd": float(os.getenv("PA_TP_USD", "0")),   # fester TP: Gewinn der Position in $ (0 = kein TP)
        "pa_sl_cooldown_seconds": float(os.getenv("PA_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== WAE-Zonen + EMA9 (entry_mode wae_ema): WAE-Zone eines hoeheren Zeitrahmens + EMA, CALL/PUT als Einstieg =====
        "we_resolution": os.getenv("WE_RESOLUTION", "5m"),
        "we_zone_tf": os.getenv("WE_ZONE_TF", "1h"),
        "we_zone_mode": os.getenv("WE_ZONE_MODE", "closed"),   # closed = letzte abgeschlossene Zeitrahmen-Kerze (stabil), live = laufende Kerze
        "we_ema_len": int(os.getenv("WE_EMA_LEN", "9")),
        "we_sensitivity": float(os.getenv("WE_SENSITIVITY", "150")),
        "we_fast_len": int(os.getenv("WE_FAST_LEN", "20")), "we_slow_len": int(os.getenv("WE_SLOW_LEN", "40")),
        "we_channel_len": int(os.getenv("WE_CHANNEL_LEN", "20")), "we_bb_mult": float(os.getenv("WE_BB_MULT", "2.0")),
        "we_dead_len": int(os.getenv("WE_DEAD_LEN", "100")), "we_dead_mult": float(os.getenv("WE_DEAD_MULT", "3.7")),
        "we_exit_mode": os.getenv("WE_EXIT_MODE", "flip"),
        "we_direction_mode": os.getenv("WE_DIRECTION_MODE", "both"),
        "we_sl_usd": float(os.getenv("WE_SL_USD", "0")),
        "we_tp_usd": float(os.getenv("WE_TP_USD", "0")),
        "we_sl_cooldown_seconds": float(os.getenv("WE_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== WT-Divergenz (entry_mode wt_div): WaveTrend-Divergenzen (Welle des Wellenankers) als Einstieg =====
        "wd_resolution": os.getenv("WD_RESOLUTION", "15m"),
        "wd_src": os.getenv("WD_SRC", "hlc3"),
        "wd_n1": int(os.getenv("WD_N1", "9")), "wd_n2": int(os.getenv("WD_N2", "12")),
        "wd_sig_len": int(os.getenv("WD_SIG_LEN", "3")), "wd_wave_scale": float(os.getenv("WD_WAVE_SCALE", "1.0")),
        "wd_line": os.getenv("WD_LINE", "wt2"),
        "wd_pivot_left": int(os.getenv("WD_PIVOT_LEFT", "2")), "wd_pivot_right": int(os.getenv("WD_PIVOT_RIGHT", "2")),
        "wd_min_range": int(os.getenv("WD_MIN_RANGE", "1")), "wd_max_range": int(os.getenv("WD_MAX_RANGE", "120")),
        "wd_div_ob": float(os.getenv("WD_DIV_OB", "45")), "wd_div_os": float(os.getenv("WD_DIV_OS", "-65")),   # Pine: Baerische Div. ab Welle >= 45, bullische ab <= -65
        "wd_use_regular": os.getenv("WD_USE_REGULAR", "true").lower() == "true",
        "wd_use_hidden": os.getenv("WD_USE_HIDDEN", "false").lower() == "true",
        "wd_exit_mode": os.getenv("WD_EXIT_MODE", "flip"), "wd_exit_zone": float(os.getenv("WD_EXIT_ZONE", "53")),
        "wd_direction_mode": os.getenv("WD_DIRECTION_MODE", "both"),
        "wd_sl_usd": float(os.getenv("WD_SL_USD", "0")), "wd_tp_usd": float(os.getenv("WD_TP_USD", "0")),
        "wd_entry_type": os.getenv("WD_ENTRY_TYPE", "divergence"),   # divergence | cross | both
        "wd_cross_zone": float(os.getenv("WD_CROSS_ZONE", "53")), "wd_max_entries": int(os.getenv("WD_MAX_ENTRIES", "1")),
        "wd_profit_only_close": os.getenv("WD_PROFIT_ONLY_CLOSE", "false").lower() == "true",
        "wd_add_dist_pct": float(os.getenv("WD_ADD_DIST_PCT", "0")), "wd_add_dist_dir": os.getenv("WD_ADD_DIST_DIR", "any"),
        "wd_tp_mode": os.getenv("WD_TP_MODE", "single"),   # single = ein TP, partial = Teil-TPs TP1/TP2/TP3
        "wd_tp1_usd": float(os.getenv("WD_TP1_USD", "5")), "wd_tp2_usd": float(os.getenv("WD_TP2_USD", "10")), "wd_tp3_usd": float(os.getenv("WD_TP3_USD", "15")),
        "wd_tp1_pct": float(os.getenv("WD_TP1_PCT", "33")), "wd_tp2_pct": float(os.getenv("WD_TP2_PCT", "33")),
        "wd_be_after_tp1": os.getenv("WD_BE_AFTER_TP1", "true").lower() == "true",
        "wd_sl_to_tp1_on_tp2": os.getenv("WD_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "wd_sl_cooldown_seconds": float(os.getenv("WD_SL_COOLDOWN_SECONDS", "30.0")),

        # ===== Momentum-Feld (entry_mode mom_field): Nachbau des Pine "Momentum ... Durchgehend (Feld)" - BUY/SELL beim Nulldurchgang =====
        "mf_resolution": os.getenv("MF_RESOLUTION", "15m"),
        "mf_entry_mode": os.getenv("MF_ENTRY_MODE", "candle"), "mf_early_max": float(os.getenv("MF_EARLY_MAX", "30")), "mf_mom_len": int(os.getenv("MF_MOM_LEN", "12")), "mf_smooth_len": int(os.getenv("MF_SMOOTH_LEN", "21")),
        "mf_exit_mode": os.getenv("MF_EXIT_MODE", "flip"), "mf_direction_mode": os.getenv("MF_DIRECTION_MODE", "both"),
        "mf_sl_usd": float(os.getenv("MF_SL_USD", "0")), "mf_tp_usd": float(os.getenv("MF_TP_USD", "0")),
        "mf_profit_only_close": os.getenv("MF_PROFIT_ONLY_CLOSE", "false").lower() == "true",
        "mf_tp_mode": os.getenv("MF_TP_MODE", "single"),
        "mf_tp1_usd": float(os.getenv("MF_TP1_USD", "5")), "mf_tp2_usd": float(os.getenv("MF_TP2_USD", "10")), "mf_tp3_usd": float(os.getenv("MF_TP3_USD", "15")),
        "mf_tp1_pct": float(os.getenv("MF_TP1_PCT", "33")), "mf_tp2_pct": float(os.getenv("MF_TP2_PCT", "33")),
        "mf_be_after_tp1": os.getenv("MF_BE_AFTER_TP1", "true").lower() == "true",
        "mf_sl_to_tp1_on_tp2": os.getenv("MF_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "mf_sl_cooldown_seconds": float(os.getenv("MF_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== Auction Range Migration Trend (entry_mode auction_trend): Nachbau des Pine "Auction Range Migration Trend" - LONG/SHORT-Wechsel des Trend-Zustands =====
        "ar_resolution": os.getenv("AR_RESOLUTION", "15m"),
        "ar_atr_len": int(os.getenv("AR_ATR_LEN", "14")), "ar_center_inf": float(os.getenv("AR_CENTER_INF", "0.35")), "ar_territory_inf": float(os.getenv("AR_TERRITORY_INF", "0.45")),
        "ar_shock": float(os.getenv("AR_SHOCK", "2.0")), "ar_drive_len": int(os.getenv("AR_DRIVE_LEN", "20")), "ar_persist_len": int(os.getenv("AR_PERSIST_LEN", "13")),
        "ar_min_migration": float(os.getenv("AR_MIN_MIGRATION", "0.03")), "ar_persist_inf": float(os.getenv("AR_PERSIST_INF", "0.40")),
        "ar_reversal_thr": float(os.getenv("AR_REVERSAL_THR", "0.19")), "ar_overlap_len": int(os.getenv("AR_OVERLAP_LEN", "2")), "ar_overlap_prot": float(os.getenv("AR_OVERLAP_PROT", "0.25")),
        "ar_exit_mode": os.getenv("AR_EXIT_MODE", "flip"), "ar_direction_mode": os.getenv("AR_DIRECTION_MODE", "both"),
        "ar_sl_usd": float(os.getenv("AR_SL_USD", "0")), "ar_tp_usd": float(os.getenv("AR_TP_USD", "0")),
        "ar_profit_only_close": os.getenv("AR_PROFIT_ONLY_CLOSE", "false").lower() == "true",
        "ar_tp_mode": os.getenv("AR_TP_MODE", "single"),
        "ar_tp1_usd": float(os.getenv("AR_TP1_USD", "5")), "ar_tp2_usd": float(os.getenv("AR_TP2_USD", "10")), "ar_tp3_usd": float(os.getenv("AR_TP3_USD", "15")),
        "ar_tp1_pct": float(os.getenv("AR_TP1_PCT", "33")), "ar_tp2_pct": float(os.getenv("AR_TP2_PCT", "33")),
        "ar_be_trigger_usd": float(os.getenv("AR_BE_TRIGGER_USD", "0")),
        "ar_trail_start_usd": float(os.getenv("AR_TRAIL_START_USD", "0")), "ar_trail_usd": float(os.getenv("AR_TRAIL_USD", "0")), "ar_be_after_tp1": os.getenv("AR_BE_AFTER_TP1", "true").lower() == "true",
        "ar_sl_to_tp1_on_tp2": os.getenv("AR_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "ar_sl_cooldown_seconds": float(os.getenv("AR_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== Green Block EMA (entry_mode green_block): EMA kreuzt die obere/untere Linie eines gruenen Blocks - Wechsel BUY/SELL =====
        "gb_resolution": os.getenv("GB_RESOLUTION", "5m"), "gb_ema_len": int(os.getenv("GB_EMA_LEN", "9")),
        "gb_level": os.getenv("GB_LEVEL", "green"), "gb_invert": os.getenv("GB_INVERT", "false").lower() == "true",
        "gb_wf_on": os.getenv("GB_WF_ON", "false").lower() == "true", "gb_wf_tf": os.getenv("GB_WF_TF", ""), "gb_wf_line": os.getenv("GB_WF_LINE", "wt2"),
        "gb_wf_n1": int(os.getenv("GB_WF_N1", "10")), "gb_wf_n2": int(os.getenv("GB_WF_N2", "21")), "gb_wf_sig": int(os.getenv("GB_WF_SIG", "4")),
        "gb_wf_scale": float(os.getenv("GB_WF_SCALE", "1.35")),
        # ===== Green Block Grid (entry_mode green_grid): Kauf bei Zonen-Beruehrung, Nachkauf an weiteren Zonen, Verkauf an einer Zone nur im Plus =====
        "gg_direction": os.getenv("GG_DIRECTION", "both"), "gg_level": os.getenv("GG_LEVEL", "green"), "gg_fine_shift": int(os.getenv("GG_FINE_SHIFT", "0")),
        "gg_width": float(os.getenv("GG_WIDTH", "0.1")), "gg_max_entries": int(os.getenv("GG_MAX_ENTRIES", "5")),
        "gg_min_profit_usd": float(os.getenv("GG_MIN_PROFIT_USD", "0")), "gg_sl_usd": float(os.getenv("GG_SL_USD", "0")),
        "gg_resolution": os.getenv("GG_RESOLUTION", "1m"),
        # ===== EMA Winkel (entry_mode ema_angle): Steigungswinkel der EMA (in ATR) kreuzt +/-Schwelle =====
        "ea_resolution": os.getenv("EA_RESOLUTION", "5m"), "ea_ema_len": int(os.getenv("EA_EMA_LEN", "9")), "ea_lookback": int(os.getenv("EA_LOOKBACK", "3")),
        "ea_factor": float(os.getenv("EA_FACTOR", "10")), "ea_entry_deg": float(os.getenv("EA_ENTRY_DEG", "75")), "ea_exit_deg": float(os.getenv("EA_EXIT_DEG", "0")),
        "ea_atr_len": int(os.getenv("EA_ATR_LEN", "14")), "ea_exit_mode": os.getenv("EA_EXIT_MODE", "flip"), "ea_direction": os.getenv("EA_DIRECTION", "both"),
        "ea_invert": os.getenv("EA_INVERT", "false"), "ea_sl_usd": float(os.getenv("EA_SL_USD", "0")), "ea_tp_usd": float(os.getenv("EA_TP_USD", "0")),
        "ea_instant": os.getenv("EA_INSTANT", "true"), "ea_alternate": os.getenv("EA_ALTERNATE", "true"), "ea_heikin": os.getenv("EA_HEIKIN", "false"), "ea_always_in": os.getenv("EA_ALWAYS_IN", "off"), "ea_tp_mode": os.getenv("EA_TP_MODE", "single"),
        "ea_tp1_usd": float(os.getenv("EA_TP1_USD", "5")), "ea_tp2_usd": float(os.getenv("EA_TP2_USD", "10")), "ea_tp3_usd": float(os.getenv("EA_TP3_USD", "15")),
        "ea_tp1_pct": float(os.getenv("EA_TP1_PCT", "33")), "ea_tp2_pct": float(os.getenv("EA_TP2_PCT", "33")),
        "ea_be_trigger_usd": float(os.getenv("EA_BE_TRIGGER_USD", "0")), "ea_be_plus_usd": float(os.getenv("EA_BE_PLUS_USD", "0")), "ea_be_deg": float(os.getenv("EA_BE_DEG", "0")),
        # ===== Block EMA Staffel (entry_mode block_ema) =====
        "bk_resolution": os.getenv("BK_RESOLUTION", "5m"), "bk_level": os.getenv("BK_LEVEL", "green"), "bk_ema_len": float(os.getenv("BK_EMA_LEN", "9")), "bk_instant": os.getenv("BK_INSTANT", "true"), "bk_only_flip": os.getenv("BK_ONLY_FLIP", "true"), "bk_fine_shift": float(os.getenv("BK_FINE_SHIFT", "0")), "bk_sl0_on": os.getenv("BK_SL0_ON", "true"), "bk_trigger": os.getenv("BK_TRIGGER", "ema"), "bk_skip_past": os.getenv("BK_SKIP_PAST", "false"), "bk_sl_fill": os.getenv("BK_SL_FILL", "true"), "bk_real_entry": os.getenv("BK_REAL_ENTRY", "true"), "bk_invert": os.getenv("BK_INVERT", "false"), "bk_sl_usd": float(os.getenv("BK_SL_USD", "0")), "bk_be_min": float(os.getenv("BK_BE_MIN", "0")), "bk_exec": os.getenv("BK_EXEC", "touch"), "bk_inv_sl_mult": float(os.getenv("BK_INV_SL_MULT", "1.0")), "bk_be_plus_usd": float(os.getenv("BK_BE_PLUS_USD", "0.2")), "bk_nt_ny": os.getenv("BK_NT_NY", "true"), "bk_nt_asia": os.getenv("BK_NT_ASIA", "true"), "bk_nt_aus": os.getenv("BK_NT_AUS", "true"), "bk_nt_lon": os.getenv("BK_NT_LON", "true"), "bk_nt_before": float(os.getenv("BK_NT_BEFORE", "15")), "bk_nt_after": float(os.getenv("BK_NT_AFTER", "15")), "bk_tp1_pct": float(os.getenv("BK_TP1_PCT", "25")), "bk_tp2_pct": float(os.getenv("BK_TP2_PCT", "25")), "bk_tp3_pct": float(os.getenv("BK_TP3_PCT", "25")), "bk_width_g": float(os.getenv("BK_WIDTH_G", "1.0")), "bk_width_y": float(os.getenv("BK_WIDTH_Y", "1.0")), "bk_hit_mode": os.getenv("BK_HIT_MODE", "ema"), "bk_autostart": os.getenv("BK_AUTOSTART", "true"),
        # ===== PHENOMENON V1 (entry_mode phenomenon) =====
        "ph_resolution": os.getenv("PH_RESOLUTION", "5m"), "ph_exit": os.getenv("PH_EXIT", "flip"), "ph_direction": os.getenv("PH_DIRECTION", "both"), "ph_alternate": os.getenv("PH_ALTERNATE", "false"), "ph_autostart": os.getenv("PH_AUTOSTART", "true"),
        "ph_rsi_len": float(os.getenv("PH_RSI_LEN", "12")), "ph_lvl_low": float(os.getenv("PH_LVL_LOW", "40")), "ph_lvl_high": float(os.getenv("PH_LVL_HIGH", "60")), "ph_req_both": os.getenv("PH_REQ_BOTH", "false"),
        "ph_piv_left": float(os.getenv("PH_PIV_LEFT", "3")), "ph_piv_right": float(os.getenv("PH_PIV_RIGHT", "2")), "ph_max_gap": float(os.getenv("PH_MAX_GAP", "100")), "ph_max_wait": float(os.getenv("PH_MAX_WAIT", "60")), "ph_big_pt": float(os.getenv("PH_BIG_PT", "5")),
        "ph_sl_usd": float(os.getenv("PH_SL_USD", "0")), "ph_tp_mode": os.getenv("PH_TP_MODE", "single"), "ph_tp_usd": float(os.getenv("PH_TP_USD", "0")),
        "ph_tp1_usd": float(os.getenv("PH_TP1_USD", "5")), "ph_tp2_usd": float(os.getenv("PH_TP2_USD", "10")), "ph_tp3_usd": float(os.getenv("PH_TP3_USD", "15")), "ph_tp1_pct": float(os.getenv("PH_TP1_PCT", "33")), "ph_tp2_pct": float(os.getenv("PH_TP2_PCT", "33")),
        "ph_be_usd": float(os.getenv("PH_BE_USD", "0")), "ph_be_plus_usd": float(os.getenv("PH_BE_PLUS_USD", "0")),
        # ===== EMA Target (entry_mode ema_target, siehe ema_target.py) =====
        "et_resolution": os.getenv("ET_RESOLUTION", "5m"), "et_direction": os.getenv("ET_DIRECTION", "both"), "et_autostart": os.getenv("ET_AUTOSTART", "true"), "et_signal": os.getenv("ET_SIGNAL", "close"), "et_be_plus_usd": float(os.getenv("ET_BE_PLUS_USD", "0")), "et_cross_buf": float(os.getenv("ET_CROSS_BUF", "0")), "et_sl_usd": float(os.getenv("ET_SL_USD", "0")), "et_exit": os.getenv("ET_EXIT", "off"), "et_exit_fast": float(os.getenv("ET_EXIT_FAST", "7")), "et_exit_slow": float(os.getenv("ET_EXIT_SLOW", "13")), "et_pre": os.getenv("ET_PRE", "off"), "et_pre_gap": float(os.getenv("ET_PRE_GAP", "0.05")), "et_pre_speed": float(os.getenv("ET_PRE_SPEED", "0.01")),
        "et_fast": float(os.getenv("ET_FAST", "9")), "et_slow": float(os.getenv("ET_SLOW", "21")), "et_tp1_usd": float(os.getenv("ET_TP1_USD", "0")), "et_tp1_pct": float(os.getenv("ET_TP1_PCT", "50")),
        # ===== TMO Scalper (entry_mode tmo_scalper, siehe tmo_scalper.py) =====
        "tm_resolution": os.getenv("TM_RESOLUTION", "1m"), "tm_chart_tf": os.getenv("TM_CHART_TF", ""), "tm_tf2": os.getenv("TM_TF2", "2m"), "tm_tf3": os.getenv("TM_TF3", "3m"),
        "tm_len": float(os.getenv("TM_LEN", "14")), "tm_calc": float(os.getenv("TM_CALC", "5")), "tm_smooth": float(os.getenv("TM_SMOOTH", "3")),
        "tm_ob": float(os.getenv("TM_OB", "9")), "tm_os": float(os.getenv("TM_OS", "-9")), "tm_src": os.getenv("TM_SRC", "both"),
        "tm_ext1": os.getenv("TM_EXT1", "false"), "tm_ext2": os.getenv("TM_EXT2", "false"), "tm_first": os.getenv("TM_FIRST", "false"),
        "tm_stack": os.getenv("TM_STACK", "true"), "tm_max_entries": float(os.getenv("TM_MAX_ENTRIES", "5")), "tm_be_usd": float(os.getenv("TM_BE_USD", "0")), "tm_sl_usd": float(os.getenv("TM_SL_USD", "0")),
        "tm_direction": os.getenv("TM_DIRECTION", "both"), "tm_autostart": os.getenv("TM_AUTOSTART", "true"),
        # ===== Strong Recovery Zones (entry_mode recovery_zones) =====
        "rz_resolution": os.getenv("RZ_RESOLUTION", "5m"), "rz_zone_resolution": os.getenv("RZ_ZONE_RESOLUTION", "same"), "rz_zone_tp": os.getenv("RZ_ZONE_TP", "true"), "rz_autostart": os.getenv("RZ_AUTOSTART", "true"), "rz_sl_mode": os.getenv("RZ_SL_MODE", "usd"), "rz_sl_buf_pct": float(os.getenv("RZ_SL_BUF_PCT", "0.05")), "rz_tp1_pct": float(os.getenv("RZ_TP1_PCT", "50")), "rz_be_plus_usd": float(os.getenv("RZ_BE_PLUS_USD", "0.2")), "rz_alternate": os.getenv("RZ_ALTERNATE", "false"), "rz_sl_usd": float(os.getenv("RZ_SL_USD", "0")), "rz_tp_usd": float(os.getenv("RZ_TP_USD", "0")),
        "rz_side": os.getenv("RZ_SIDE", "both"),
        "rz_left": float(os.getenv("RZ_LEFT", "10")),
        "rz_right": float(os.getenv("RZ_RIGHT", "3")),
        "rz_min_vol": float(os.getenv("RZ_MIN_VOL", "25")),
        "rz_vol_hi_len": float(os.getenv("RZ_VOL_HI_LEN", "100")),
        "rz_height_mode": os.getenv("RZ_HEIGHT_MODE", "atr"),
        "rz_height_atr": float(os.getenv("RZ_HEIGHT_ATR", "0.6")),
        "rz_min_h": float(os.getenv("RZ_MIN_H", "0.3")),
        "rz_max_h": float(os.getenv("RZ_MAX_H", "1.0")),
        "rz_atr_len": float(os.getenv("RZ_ATR_LEN", "200")),
        "rz_max_zones": float(os.getenv("RZ_MAX_ZONES", "40")),
        "rz_max_life": float(os.getenv("RZ_MAX_LIFE", "1000")),
        "rz_merge_atr": float(os.getenv("RZ_MERGE_ATR", "1.0")),
        "rz_break_tol": float(os.getenv("RZ_BREAK_TOL", "0.2")),
        "rz_flip": os.getenv("RZ_FLIP", "true"),
        "rz_rec_atr": float(os.getenv("RZ_REC_ATR", "1.0")),
        "rz_test_win": float(os.getenv("RZ_TEST_WIN", "20")),
        "rz_sweep_atr": float(os.getenv("RZ_SWEEP_ATR", "0.15")),
        "rz_reclaim": os.getenv("RZ_RECLAIM", "far"),
        "rz_wick_min": float(os.getenv("RZ_WICK_MIN", "0.4")),
        "rz_rsi_on": os.getenv("RZ_RSI_ON", "false"),
        "rz_rsi_len": float(os.getenv("RZ_RSI_LEN", "14")),
        "rz_rsi_win": float(os.getenv("RZ_RSI_WIN", "8")),
        "rz_rsi_os": float(os.getenv("RZ_RSI_OS", "40")),
        "rz_rsi_ob": float(os.getenv("RZ_RSI_OB", "60")),
        "rz_w_vol": float(os.getenv("RZ_W_VOL", "0.3")),
        "rz_w_dep": float(os.getenv("RZ_W_DEP", "0.3")),
        "rz_w_def": float(os.getenv("RZ_W_DEF", "0.25")),
        "rz_w_swp": float(os.getenv("RZ_W_SWP", "0.15")),
        "rz_sweep_norm": float(os.getenv("RZ_SWEEP_NORM", "2.0")),
        "rz_decay_on": os.getenv("RZ_DECAY_ON", "true"),
        "rz_decay_bars": float(os.getenv("RZ_DECAY_BARS", "400")),
        "rz_decay_floor": float(os.getenv("RZ_DECAY_FLOOR", "0.7")),
        "rz_sig_min": float(os.getenv("RZ_SIG_MIN", "4.5")), "rz_trade_recl": os.getenv("RZ_TRADE_RECL", "true"), "rz_trade_rej": os.getenv("RZ_TRADE_REJ", "true"), "rz_strong_min": float(os.getenv("RZ_STRONG_MIN", "0")), "rz_trade_hold": os.getenv("RZ_TRADE_HOLD", "false"),
        "rz_sig_zone_min": float(os.getenv("RZ_SIG_ZONE_MIN", "5.0")),
        "rz_vol_len": float(os.getenv("RZ_VOL_LEN", "20")),
        "rz_depth_ref": float(os.getenv("RZ_DEPTH_REF", "1.0")),
        "rz_disp_ref": float(os.getenv("RZ_DISP_REF", "1.0")),
        "rz_vol_ref": float(os.getenv("RZ_VOL_REF", "2.0")),
        "rz_tw_depth": float(os.getenv("RZ_TW_DEPTH", "1.0")),
        "rz_tw_wick": float(os.getenv("RZ_TW_WICK", "1.0")),
        "rz_tw_vol": float(os.getenv("RZ_TW_VOL", "1.0")),
        "rz_tw_base": float(os.getenv("RZ_TW_BASE", "1.0")),
        "rz_tw_disp": float(os.getenv("RZ_TW_DISP", "1.0")),
        "rz_tw_speed": float(os.getenv("RZ_TW_SPEED", "1.0")),
        # ===== Hoss Kombi (entry_mode hoss_kombi): Scharfschaltung fuer das EMA-Winkel-Signal (Signal/SL/BE-Einstellungen = ea_*) =====
        "hk_resolution": os.getenv("HK_RESOLUTION", "5m"), "hk_ema_len": int(os.getenv("HK_EMA_LEN", "9")), "hk_lookback": int(os.getenv("HK_LOOKBACK", "3")),
        "hk_factor": float(os.getenv("HK_FACTOR", "10")), "hk_entry_deg": float(os.getenv("HK_ENTRY_DEG", "75")), "hk_alternate": os.getenv("HK_ALTERNATE", "true"),
        "hk_sl_usd": float(os.getenv("HK_SL_USD", "0")),
        "hk_tp1_pct": float(os.getenv("HK_TP1_PCT", "50")), "hk_sl_mode": os.getenv("HK_SL_MODE", "usd"), "hk_sl_buf_pct": float(os.getenv("HK_SL_BUF_PCT", "0")), "hk_be_half": os.getenv("HK_BE_HALF", "false"), "hk_mid_band_pct": float(os.getenv("HK_MID_BAND_PCT", "0")), "hk_tp_band": os.getenv("HK_TP_BAND", "2"),
        "hk_cloud_on": os.getenv("HK_CLOUD_ON", "true"), "hk_cloud_look": int(os.getenv("HK_CLOUD_LOOK", "10")), "hk_ls": os.getenv("HK_LS", "false"),
        "hk_dev_type": os.getenv("HK_DEV_TYPE", "avg"), "hk_length": int(os.getenv("HK_LENGTH", "60")), "hk_beyond3": os.getenv("HK_BEYOND3", "false"),
        "hk_rsi_on": os.getenv("HK_RSI_ON", "true"), "hk_rsi_len": int(os.getenv("HK_RSI_LEN", "5")), "hk_rsi_hi": float(os.getenv("HK_RSI_HI", "70")),
        "hk_rsi_lo": float(os.getenv("HK_RSI_LO", "30")), "hk_rsi_look": int(os.getenv("HK_RSI_LOOK", "10")),
        "hk_wave_on": os.getenv("HK_WAVE_ON", "true"), "hk_wa_lvl": float(os.getenv("HK_WA_LVL", "30")), "hk_wa_look": int(os.getenv("HK_WA_LOOK", "10")),
        "hk_wa_mode": os.getenv("HK_WA_MODE", "any"), "hk_n1": int(os.getenv("HK_N1", "10")), "hk_n2": int(os.getenv("HK_N2", "21")), "hk_sig": int(os.getenv("HK_SIG", "4")),
        "hk_wscale": float(os.getenv("HK_WSCALE", "1.35")), "hk_wsrc": os.getenv("HK_WSRC", "close"),
        "ea_be_after_tp1": os.getenv("EA_BE_AFTER_TP1", "true"), "ea_sl_to_tp1_on_tp2": os.getenv("EA_SL_TO_TP1_ON_TP2", "true"),
        "gb_only_flip": os.getenv("GB_ONLY_FLIP", "true").lower() == "true", "gb_sl_fill": os.getenv("GB_SL_FILL", "true").lower() == "true", "gb_real_entry": os.getenv("GB_REAL_ENTRY", "true").lower() == "true", "gb_instant": os.getenv("GB_INSTANT", "true").lower() == "true",
        "gb_fine_shift": int(os.getenv("GB_FINE_SHIFT", "0")), "gb_width": float(os.getenv("GB_WIDTH", "1.0")),
        "gb_exit_mode": os.getenv("GB_EXIT_MODE", "flip"), "gb_direction_mode": os.getenv("GB_DIRECTION_MODE", "both"),
        "gb_sl_usd": float(os.getenv("GB_SL_USD", "0")), "gb_tp_usd": float(os.getenv("GB_TP_USD", "0")),
        "gb_tp_mode": os.getenv("GB_TP_MODE", "single"),
        "gb_tp1_usd": float(os.getenv("GB_TP1_USD", "5")), "gb_tp2_usd": float(os.getenv("GB_TP2_USD", "10")), "gb_tp3_usd": float(os.getenv("GB_TP3_USD", "15")),
        "gb_tp1_pct": float(os.getenv("GB_TP1_PCT", "33")), "gb_tp2_pct": float(os.getenv("GB_TP2_PCT", "33")),
        "gb_be_trigger_usd": float(os.getenv("GB_BE_TRIGGER_USD", "0")),
        "gb_be_plus_usd": float(os.getenv("GB_BE_PLUS_USD", "0")),
        "gb_always_in": os.getenv("GB_ALWAYS_IN", "off"),
        "gb_sl_line": os.getenv("GB_SL_LINE", "false").lower() == "true",
        "gb_sl_line_buf_usd": float(os.getenv("GB_SL_LINE_BUF_USD", "0")),
        "gb_be_after_tp1": os.getenv("GB_BE_AFTER_TP1", "true").lower() == "true", "gb_sl_to_tp1_on_tp2": os.getenv("GB_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "gb_sl_cooldown_seconds": float(os.getenv("GB_SL_COOLDOWN_SECONDS", "30.0")),
        # ===== Pivot Reversal (entry_mode pivot_reversal): Nachbau "ACW PIVOT REVERSAL v3" - Ausbruch ueber letztes Pivot-Hoch/-Tief, abwechselnd LONG/SHORT =====
        "pv_resolution": os.getenv("PV_RESOLUTION", "15m"),
        "pv_left": int(os.getenv("PV_LEFT", "1")), "pv_right": int(os.getenv("PV_RIGHT", "1")), "pv_buffer_pct": float(os.getenv("PV_BUFFER_PCT", "0")),
        "pv_candle_type": os.getenv("PV_CANDLE_TYPE", "normal"), "pv_renko_mode": os.getenv("PV_RENKO_MODE", "atr"),
        "pv_renko_atr_len": int(os.getenv("PV_RENKO_ATR_LEN", "14")), "pv_renko_mult": float(os.getenv("PV_RENKO_MULT", "1.0")), "pv_renko_pct": float(os.getenv("PV_RENKO_PCT", "0.1")),
        "pv_exit_mode": os.getenv("PV_EXIT_MODE", "flip"), "pv_direction_mode": os.getenv("PV_DIRECTION_MODE", "both"),
        "pv_sl_usd": float(os.getenv("PV_SL_USD", "0")), "pv_tp_usd": float(os.getenv("PV_TP_USD", "0")),
        "pv_profit_only_close": os.getenv("PV_PROFIT_ONLY_CLOSE", "false").lower() == "true",
        "pv_tp_mode": os.getenv("PV_TP_MODE", "single"), "pv_be_trigger_usd": float(os.getenv("PV_BE_TRIGGER_USD", "0")),
        "pv_tp1_usd": float(os.getenv("PV_TP1_USD", "5")), "pv_tp2_usd": float(os.getenv("PV_TP2_USD", "10")), "pv_tp3_usd": float(os.getenv("PV_TP3_USD", "15")),
        "pv_tp1_pct": float(os.getenv("PV_TP1_PCT", "33")), "pv_tp2_pct": float(os.getenv("PV_TP2_PCT", "33")),
        "pv_be_after_tp1": os.getenv("PV_BE_AFTER_TP1", "true").lower() == "true",
        "pv_sl_to_tp1_on_tp2": os.getenv("PV_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        "pv_sl_cooldown_seconds": float(os.getenv("PV_SL_COOLDOWN_SECONDS", "30.0")),

        # ===== LSOB (entry_mode lsob): neues Tief/Hoch -> Box der extremen Kerze; Einstieg bei erneutem Eintauchen; SL = Box-Ende, TP = 1:RR =====
        "lb_resolution": os.getenv("LB_RESOLUTION", "15m"),
        "lb_pivot_left": int(os.getenv("LB_PIVOT_LEFT", "5")), "lb_pivot_right": int(os.getenv("LB_PIVOT_RIGHT", "5")),
        "lb_inval_tol_pct": float(os.getenv("LB_INVAL_TOL_PCT", "20")), "lb_retest_tol_pct": float(os.getenv("LB_RETEST_TOL_PCT", "10")),
        "lb_strict_wick": os.getenv("LB_STRICT_WICK", "false").lower() == "true", "lb_max_pen_pct": float(os.getenv("LB_MAX_PEN_PCT", "50")),
        "lb_require_sweep": os.getenv("LB_REQUIRE_SWEEP", "true").lower() == "true",
        "lb_box_mode": os.getenv("LB_BOX_MODE", "range"), "lb_entry_mode": os.getenv("LB_ENTRY_MODE", "both"),
        "lb_max_age": int(os.getenv("LB_MAX_AGE", "2000")), "lb_direction_mode": os.getenv("LB_DIRECTION_MODE", "both"),
        "lb_rr": float(os.getenv("LB_RR", "2.0")), "lb_be_frac": float(os.getenv("LB_BE_FRAC", "0.5")),
        "lb_sl_buffer_pct": float(os.getenv("LB_SL_BUFFER_PCT", "0")),
        "lb_min_risk_pct": float(os.getenv("LB_MIN_RISK_PCT", "0")), "lb_max_risk_pct": float(os.getenv("LB_MAX_RISK_PCT", "0")),
        "lb_need_reaction": os.getenv("LB_NEED_REACTION", "true").lower() == "true", "lb_need_breakout": os.getenv("LB_NEED_BREAKOUT", "true").lower() == "true",
        "lb_need_rejection": os.getenv("LB_NEED_REJECTION", "true").lower() == "true", "lb_sl_mode": os.getenv("LB_SL_MODE", "box"),
        "lb_min_tp_pct": float(os.getenv("LB_MIN_TP_PCT", "0")), "lb_be_offset_pct": float(os.getenv("LB_BE_OFFSET_PCT", "0")), "lb_tp1_pct": float(os.getenv("LB_TP1_PCT", "50")),
        "lb_session_on": os.getenv("LB_SESSION_ON", "false").lower() == "true", "lb_session_from": int(os.getenv("LB_SESSION_FROM", "9")), "lb_session_to": int(os.getenv("LB_SESSION_TO", "23")),
        "lb_sl_cooldown_seconds": float(os.getenv("LB_SL_COOLDOWN_SECONDS", "30.0")),

        # ===== Trendfolge (entry_mode trendfolge): Marktstruktur-Trend + rote/gruene Kerzen =====
        "tfl_resolution": os.getenv("TFL_RESOLUTION", "1m"),        # Kerzen-Zeitebene (rot/gruen), ab 10s
        "tfl_trend_tf": os.getenv("TFL_TREND_TF", "5m"),            # Trend-Zeitebene, ab 10s
        "tfl_trend_mode": os.getenv("TFL_TREND_MODE", "swing"),     # swing | intern
        "tfl_trend_ilen": 4, "tfl_trend_slen": 50,
        "tfl_direction_mode": os.getenv("TFL_DIRECTION_MODE", "both"),
        "tfl_tp_usd": float(os.getenv("TFL_TP_USD", "3.0")),        # fester TP: Gewinn der GESAMTEN Position in $ (0 = aus)
        "tfl_sl_usd": float(os.getenv("TFL_SL_USD", "0")),          # optionaler fester SL: Verlust der Position in $ (0 = aus)
        "tfl_max_entries": int(os.getenv("TFL_MAX_ENTRIES", "10")), # max. Kaeufe/Nachkaeufe je Position (0 = unbegrenzt)
        "tfl_flip_mode": os.getenv("TFL_FLIP_MODE", "reverse"),     # reverse = bei Trendwechsel drehen + neu einsteigen | close = nur schliessen

        # ===== Reaction Level Matrix (entry_mode rlm): Swing-Level + Ablehnung (Rejection) an Unterstuetzung/Widerstand =====
        "vc_resolution": os.getenv("VC_RESOLUTION", "15m"),
        "vc_ema_len": int(os.getenv("VC_EMA_LEN", "9")),
        "vc_anchor": os.getenv("VC_ANCHOR", "d"),                      # Reset des VWAP: d = Tag | w = Woche | m = Monat
        "vc_source": os.getenv("VC_SOURCE", "hlc3"),                   # Quelle des VWAP: hlc3 | close | hl2 | ohlc4
        "vc_band_mult": float(os.getenv("VC_BAND_MULT", "1.0")),       # Breite der Standardabweichungs-Baender
        "vc_band_volume": os.getenv("VC_BAND_VOLUME", "true").lower() == "true",
        "vc_direction_mode": os.getenv("VC_DIRECTION_MODE", "both"),
        "vc_sl_buffer_pct": float(os.getenv("VC_SL_BUFFER_PCT", "0.0")),   # Puffer hinter der vorletzten Kerze
        "vc_be_pct": float(os.getenv("VC_BE_PCT", "0.0")),                 # ab dieser Kursbewegung SL auf den Einstieg (0 = aus)
        "vc_tp_mode": os.getenv("VC_TP_MODE", "kreuzung"),             # kreuzung | wellenanker | fester_betrag | gegentrade | aus
        "vc_wa_src": os.getenv("VC_WA_SRC", "close"),                  # Wellenanker als Ausstieg: Quelle der Welle
        "vc_wa_n1": int(os.getenv("VC_WA_N1", "10")),
        "vc_wa_n2": int(os.getenv("VC_WA_N2", "21")),
        "vc_wa_sig_len": int(os.getenv("VC_WA_SIG_LEN", "4")),
        "vc_wa_wave_scale": float(os.getenv("VC_WA_WAVE_SCALE", "1.35")),
        "vc_wa_zone": float(os.getenv("VC_WA_ZONE", "0")),             # 0 = jede Kreuzung zaehlt
        "vc_wa_tf": os.getenv("VC_WA_TF", ""),                         # eigene Zeiteinheit des Wellenankers ("" = wie die Strategie)
        "vc_tp_usd": float(os.getenv("VC_TP_USD", "5.0")),
        "vc_tp1_on": os.getenv("VC_TP1_ON", "false").lower() == "true",    # Teilgewinn bei TP1, danach SL auf den Einstieg
        "vc_tp1_rr": float(os.getenv("VC_TP1_RR", "1.0")),                 # TP1 = Vielfaches des Risikos (Einstieg -> SL)
        "vc_tp1_pct": float(os.getenv("VC_TP1_PCT", "50.0")),
        "vc_cross_min_pct": float(os.getenv("VC_CROSS_MIN_PCT", "0")),   # Kreuzung zaehlt erst ab diesem Abstand EMA/VWAP (0 = aus)
        "vc_cross_confirm": int(os.getenv("VC_CROSS_CONFIRM", "1")),     # Kerzen, die die EMA auf der neuen Seite bleiben muss (1 = aus)
        "vc_adx_min": float(os.getenv("VC_ADX_MIN", "0")),         # nur handeln, wenn ADX darueber liegt (0 = Filter aus)
        "vc_adx_len": int(os.getenv("VC_ADX_LEN", "14")),
        "vc_adx_directional": os.getenv("VC_ADX_DIRECTIONAL", "false").lower() == "true",
        "rlm_resolution": os.getenv("RLM_RESOLUTION", "5m"),
        "rlm_swing_len": int(os.getenv("RLM_SWING_LEN", "6")),         # Balken links/rechts, die einen Swing bestaetigen
        "rlm_level_tol": float(os.getenv("RLM_LEVEL_TOL", "0.6")),     # Level-Toleranz in x ATR(34)
        "rlm_min_touches": int(os.getenv("RLM_MIN_TOUCHES", "2")),     # Swings, bis ein Level aktiv ist
        "rlm_half_life": int(os.getenv("RLM_HALF_LIFE", "500")),       # Halbwertszeit der Level-Staerke in Kerzen
        "rlm_levels_per_side": int(os.getenv("RLM_LEVELS_PER_SIDE", "3")),
        "rlm_min_score": float(os.getenv("RLM_MIN_SCORE", "50")),      # Mindest-Score (0-100) eines Levels fuer Signale
        "rlm_reject_clv": float(os.getenv("RLM_REJECT_CLV", "0.6")),   # Schluss im oberen/unteren Teil der Kerzenspanne
        "rlm_cooldown": int(os.getenv("RLM_COOLDOWN", "10")),          # Kerzen Pause je Level zwischen zwei Signalen
        "rlm_direction_mode": os.getenv("RLM_DIRECTION_MODE", "both"),
        "rlm_sl_mode": os.getenv("RLM_SL_MODE", "usd"),                # usd = fester $-SL | wick = hinter dem Docht der Signalkerze (ATR-Puffer wie im Original)
        "rlm_sl_usd": float(os.getenv("RLM_SL_USD", "5.0")),           # fester SL: Verlust der Position in $ (0 = kein SL)
        "rlm_tp_usd": float(os.getenv("RLM_TP_USD", "5.0")),           # TP-Schritt in $ Gewinn: TP1 = 1x, TP2 = 2x, TP3 = 3x
        "rlm_atr_len": int(os.getenv("RLM_ATR_LEN", "14")),            # nur fuer den Docht-SL
        "rlm_tp1_r": float(os.getenv("RLM_TP1_R", "1.0")), "rlm_tp2_r": float(os.getenv("RLM_TP2_R", "2.0")), "rlm_tp3_r": float(os.getenv("RLM_TP3_R", "3.0")),   # nur Docht-SL: TPs als Vielfache des Risikos
        "rlm_tp1_close_pct": float(os.getenv("RLM_TP1_CLOSE_PCT", "33")),   # 100 = TP1 schliesst alles
        "rlm_tp2_close_pct": float(os.getenv("RLM_TP2_CLOSE_PCT", "50")),
        "rlm_be_after_tp1": os.getenv("RLM_BE_AFTER_TP1", "true").lower() == "true",
        "rlm_reverse": os.getenv("RLM_REVERSE", "true").lower() == "true",   # Gegen-Signal dreht die offene Position
        "rlm_candle_type": os.getenv("RLM_CANDLE_TYPE", "normal"),   # normal | heikin (Signale auf Heikin-Ashi-Kerzen)
        "rlm_trend_filter": os.getenv("RLM_TREND_FILTER", "off"),   # off | entry (nur Signale in Trendrichtung) | entry_close (zusaetzlich Position bei Trendwechsel schliessen)
        "rlm_trend_tf": os.getenv("RLM_TREND_TF", "15m"),
        "rlm_trend_mode": os.getenv("RLM_TREND_MODE", "swing"),      # swing | intern
        "rlm_trend_ilen": 4, "rlm_trend_slen": 50,

        # Ausstiegs-Modus: "flip" = Wechsel bei Gegen-Signal (immer im Markt) + optionaler fester
        # Dollar-SL; "plan" = wie das Original-Skript (ATR-SL + TP1/TP2/TP3 mit Teilverkaeufen).
        "ab_exit_mode": os.getenv("AB_EXIT_MODE", "flip"),
        # flip-Modus: fester Dollar-SL, abschaltbar (Verlust der Position in USD beim SL, Preisabstand =
        # Betrag / Positionsgroesse, wie bei MO7/UTB u.a.). Aus = Ausstieg nur per Gegen-Signal.
        "ab_sl_enabled": os.getenv("AB_SL_ENABLED", "true").lower() == "true",
        "ab_sl_manual_usd": float(os.getenv("AB_SL_MANUAL_USD", "5.0")),
        # flip-Modus: sobald die Position um diesen Dollar-Betrag im Gewinn ist, wird der SL auf den
        # Einstiegskurs gesetzt (Break-Even). Auch ohne festen $-SL nutzbar.
        "ab_be_enabled": os.getenv("AB_BE_ENABLED", "false").lower() == "true",
        "ab_be_trigger_usd": float(os.getenv("AB_BE_TRIGGER_USD", "5.0")),
        # plan-Modus: SL = ATR x Multiplikator, TP1/TP2/TP3 = Risiko x r1/r2/r3 (bei Preset "custom" frei
        # einstellbar, sonst aus dem Preset). TP1/TP2 = echte Teilverkaeufe, beide Prozentsaetze sowie die
        # zwei SL-Nachzieh-Stufen (Break-Even bei TP1, SL-auf-TP1 bei TP2) einzeln abschaltbar.
        "ab_atr_mult": float(os.getenv("AB_ATR_MULT", "1.5")),
        "ab_r1": float(os.getenv("AB_R1", "1.0")),
        "ab_r2": float(os.getenv("AB_R2", "2.0")),
        "ab_r3": float(os.getenv("AB_R3", "3.0")),
        "ab_tp1_close_pct": float(os.getenv("AB_TP1_CLOSE_PCT", "33")),
        "ab_tp2_close_pct": float(os.getenv("AB_TP2_CLOSE_PCT", "50")),
        "ab_sl_to_breakeven_on_tp1": os.getenv("AB_SL_TO_BREAKEVEN_ON_TP1", "true").lower() == "true",
        "ab_sl_to_tp1_on_tp2": os.getenv("AB_SL_TO_TP1_ON_TP2", "true").lower() == "true",
        # Optionaler uebergeordneter SuperTrend-Trendfilter (eigene, hoehere Zeiteinheit) - wie bei
        # [Hoss] VWAP+RSI+Hull+DI: Long nur wenn SuperTrend dort bullisch, Short nur wenn baerisch.
        "ab_trend_filter_enabled": os.getenv("AB_TREND_FILTER_ENABLED", "false").lower() == "true",
        "ab_trend_filter_resolution": os.getenv("AB_TREND_FILTER_RESOLUTION", "15m"),
        "ab_trend_filter_atr_period": int(os.getenv("AB_TREND_FILTER_ATR_PERIOD", "10")),
        "ab_trend_filter_multiplier": float(os.getenv("AB_TREND_FILTER_MULTIPLIER", "3.0")),
        # Optionaler ASO-Sentiment-Filter (Nutzer-eigener "Average Sentiment Oscillator"-Pine-
        # Indikator, siehe compute_aso_filter) - Long nur wenn ASOBulls>ASOBears, Short umgekehrt.
        "ab_aso_filter_enabled": os.getenv("AB_ASO_FILTER_ENABLED", "false").lower() == "true",
        "ab_aso_filter_length": int(os.getenv("AB_ASO_FILTER_LENGTH", "10")),
        "ab_aso_filter_mode": int(os.getenv("AB_ASO_FILTER_MODE", "0")),
        "ab_aso_filter_confirm_bars": int(os.getenv("AB_ASO_FILTER_CONFIRM_BARS", "1")),
        # Diamond Algo (portiert aus dem gleichnamigen Pine-v5-Indikator) - nur der Signal-Kern:
        # SuperTrend(Sensitivity*2, ATR-Periode) + SMA-Filter, optionaler 200er-EMA-Trendfilter
        # fuer "Smart"-Signale (im Original nur Label-Text, hier ein echter Filter). SL/TP
        # ATR-basiert wie im Original (atrBand = ta.atr(atrLen) * atrRisk), TP als R:R-Vielfaches:
        # ELTE Smart (portiert aus dem gleichnamigen Pine-v5-Indikator, nur "Normal"-Modus):
        # SuperTrend(ohlc4) mit automatisch aus der Marktvolatilitaet abgeleiteter Sensitivity.
        # TP1(50%)->Break-Even, TP2(50% vom Rest=25% gesamt)->SL auf TP1, TP3(Rest):
        # Optionaler ASO-Sentiment-Filter (Nutzer-eigener "Average Sentiment Oscillator"-Pine-
        # Indikator, siehe compute_aso_filter) - Long nur wenn ASOBulls>ASOBears, Short umgekehrt.
        # Optionaler ASO-Sentiment-Filter (Nutzer-eigener "Average Sentiment Oscillator"-Pine-
        # Indikator, siehe compute_aso_filter) - Long nur wenn ASOBulls>ASOBears, Short umgekehrt.
        # Wird intern in denselben trend_filter_long_ok/short_ok-Slot eingehaengt wie der
        # SuperTrend-Filter oben (siehe hvd_poll_loop/backtest_hvd_signal), nutzt also automatisch
        # dasselbe hvd_trend_filter_signal_window_candles-Wartefenster mit.
    }


def default_state():
    return {
        "position": None, "avg_entry_price": None, "total_coin_size": 0.0,
        # Stand des realisierten PnL auf der Boerse beim Einstieg - daraus wird der echte PnL
        # bestimmt, wenn die Position AUSSERHALB des Bots geschlossen wird (sync_position_with_exchange).
        "exchange_realized_pnl": None,
        "entry_count": 0, "anchor_price": None, "last_price": None, "g2_trigger_armed": True, "g2_levels": None,
        "current_position_entries": [],
        "price_history": [],
        "position_opened_at": None,
        "last_entry_price": None,
        "gs_anchor": None, "gs_cooldown_until": 0.0, "gs_tag_map": {},
        "gs_last_error": None, "gs_open_orders": 0,
        "gc_lots": [], "gc_prev": {}, "gc_range": None, "gc_sig": None, "gc_realized": 0.0, "gc_cycles": 0, "gc_stopped": None, "gc_view": None,
        "grid_sl_cooldown_until": 0.0,
        "binance_1s_buffer": [],
        "local_1s_bucket_start": None, "local_1s_candle_open": None,
        "local_1s_candle_high": None, "local_1s_candle_low": None, "local_1s_candle_last": None,
        "local_1s_buffer": [],
        "stats": {"trades": 0, "wins": 0, "losses": 0, "total_pnl_usd": 0.0},
        "trade_log": [],
        # ===== Scalp VWAP OBV RSI State =====
        # Position/Ø-Einstieg/Groesse/Stats/Trade-Log laufen ueber die gemeinsamen Felder oben
        # (position, avg_entry_price, total_coin_size, entry_count, stats, trade_log) - wie bei
        # allen anderen Strategien. Hier nur das Strategie-eigene: SL-Preis, TP1-Flag, die
        # zuletzt berechneten Baender + OBV-RSI (fuers Dashboard).
        "scalp_sl_price": None,
        "scalp_tp1_done": False,
        "scalp_mean_price": None,
        "scalp_upper_band": None,
        "scalp_lower_band": None,
        "scalp_obv_rsi": None,
        "scalp_candle_seq": 0,  # zaehlt bei JEDER neu geschlossenen Kerze hoch (fuer den Kerzen-Mindestabstand beim Nachkauf)
        "scalp_last_entry_seq": None,  # scalp_candle_seq-Stand beim letzten Erst-/Nachkauf
        "scalp_halfway_lock_done": False,  # true sobald der SL nach TP1 auf halbem Weg zu TP2 auf die Mittellinie nachgezogen wurde
        "scalp_left_band_since_fill": False,  # siehe scalp_nachkauf_require_reversal: wird True, sobald seit dem
        # letzten Einstieg/Nachkauf eine Kerze NICHT im Band geschlossen hat - erst dann darf die naechste
        # Kerze, die wieder im Band schliesst UND den RSI erfuellt, einen weiteren Nachkauf ausloesen.
        "scalp_band_history": [],  # Verlauf von Mittellinie/Baendern ueber Zeit, NUR fuers Dashboard-Chart
        # (Zeitpunkt + mean/upper/lower je neu geschlossener Kerze) - unabhaengig von den "scalp_*"-
        # Einzelwerten oben, die immer nur den JEWEILS AKTUELLEN Stand halten.
        "scalp_price_history": [],  # Verlauf des tatsaechlichen TRIGGER-Preises (Binance-Live, siehe
        # scalp_poll_loop) ueber Zeit - NUR fuers Dashboard-Chart. Wichtig, weil der normale
        # "Preis"-Chart den Lighter-Tick-Preis zeigt, SL/TP aber am Binance-Preis ausgeloest werden -
        # ohne diese zweite Linie sieht ein TP/SL-Trigger im Chart aus wie "hat die Linie gar nicht
        # beruehrt", obwohl Binance sie zum Ausloese-Zeitpunkt sehr wohl beruehrt/durchbrochen hat.
        # ===== Liquidity Waves State =====
        "liq_sl_price": None,
        "liq_tp1_done": False,
        "liq_buyers_pct": None,  # zuletzt berechneter Wert, nur fuers Dashboard
        "liq_sellers_pct": None,
        "liq_peak_pct": None,  # hoechster Buyers%/Sellers%-Wert seit Einstieg/letztem Nachkauf (Nachkauf-Trigger)
        "liq_nachkauf_count": 0,
        # ===== Wellenanker State =====
        "wa_sl_price": None,
        "wa_tp_price": None,
        "wa_wt2_last": None,  # zuletzt berechneter WaveTrend-Signalwert, nur fuers Dashboard
        # ===== Zero Lag Trend State =====
        "zl_be": None,         # Kurs, ab dem der Stop-Loss auf den Einstieg wandert
        "zl_be_done": False,
        "zl_best": None,       # bester Kurs seit dem Einstieg (fuer den $-Trailing-Stop)
        "zl_size0": None,      # Groesse beim Einstieg - $-Abstaende rechnen immer damit
    }


# ========== GLOBALER STATE - EIN EINTRAG PRO COIN ==========
BOTS = {s: {"config": default_config(), "state": default_state()} for s in SYMBOLS}

# ========== REDIS-PERSISTENZ (Grid-Bot-Configs) ==========
REDIS_URL = os.getenv("REDIS_URL", "").strip().strip('"').strip("'")
_redis_client = None


# Hartes Zeitlimit fuer JEDEN einzelnen Redis-Call (Connect, Ping, Get, Set). Ohne das kann ein
# haengendes/totes Redis (z.B. kurzer Netzwerk-Hänger bei Render) den einen globalen, von ALLEN
# Coins geteilten Redis-Client fuer immer blockieren - da save_bot_state() nach JEDEM Trade-Close
# UND alle 60s im state_persist_loop aufgerufen wird, reisst ein haengender Call so nach und nach
# ALLE Coins mit in den Stillstand, obwohl das Trading selbst nichts mit Redis zu tun hat.
REDIS_TIMEOUT_SECONDS = 5


async def get_redis():
    global _redis_client
    if not REDIS_URL or redis_lib is None:
        return None
    if _redis_client is None:
        try:
            debug_log("🔎 Redis-URL Diagnose (Passwort verdeckt)", {
                "laenge": len(REDIS_URL),
                "beginnt_mit": REDIS_URL[:12] + "...",
                "startet_korrekt_mit_redis://": REDIS_URL.startswith("redis://"),
            })
            # Begrenzter Pool: viele Stellen (WS-Cache-Snapshots, Configs ...) greifen gleichzeitig zu. Ohne Limit oeffnet jede
            # Anfrage eine eigene Verbindung -> "max number of clients reached" beim Redis-Anbieter. Wartet jetzt stattdessen.
            _pool = redis_lib.BlockingConnectionPool.from_url(
                REDIS_URL,
                max_connections=int(os.getenv("REDIS_MAX_CONNECTIONS", "8")),
                timeout=20,
                decode_responses=True,
                socket_connect_timeout=REDIS_TIMEOUT_SECONDS,
                socket_timeout=REDIS_TIMEOUT_SECONDS,
            )
            _redis_client = redis_lib.Redis(connection_pool=_pool)
            await asyncio.wait_for(_redis_client.ping(), timeout=REDIS_TIMEOUT_SECONDS)
            debug_log("✅ Redis verbunden - Einstellungen werden ab jetzt gespeichert")
        except Exception as e:
            debug_log("⚠️ Redis-Verbindung fehlgeschlagen - läuft ohne Persistenz weiter", {"error": str(e)})
            _redis_client = None
    return _redis_client


async def save_bot_configs():
    r = await get_redis()
    if r is None:
        return
    try:
        data = {s: BOTS[s]["config"] for s in SYMBOLS}
        await asyncio.wait_for(r.set("gridbot:configs", json.dumps(data)), timeout=REDIS_TIMEOUT_SECONDS)
    except Exception as e:
        debug_log("⚠️ Speichern der Grid-Bot-Configs fehlgeschlagen", {"error": str(e)})


# Globale Schalter, unabhaengig von einzelnen Coins - z.B. um bei knappen Server-Ressourcen
# (siehe Render Memory/CPU-Limit) Last komplett abzuschalten, ohne jeden Coin einzeln umzustellen.
GLOBAL_SETTINGS = {
}


async def save_global_settings():
    r = await get_redis()
    if r is None:
        return
    try:
        await asyncio.wait_for(r.set("gridbot:global_settings", json.dumps(GLOBAL_SETTINGS)), timeout=REDIS_TIMEOUT_SECONDS)
    except Exception as e:
        debug_log("⚠️ Speichern der globalen Einstellungen fehlgeschlagen", {"error": str(e)})


async def load_global_settings():
    r = await get_redis()
    if r is None:
        return
    try:
        raw = await asyncio.wait_for(r.get("gridbot:global_settings"), timeout=REDIS_TIMEOUT_SECONDS)
        if raw:
            GLOBAL_SETTINGS.update(json.loads(raw))
            debug_log("✅ Globale Einstellungen aus Redis geladen", GLOBAL_SETTINGS)
    except Exception as e:
        debug_log("⚠️ Laden der globalen Einstellungen fehlgeschlagen", {"error": str(e)})


async def handle_global_settings_get(request):
    return web.json_response(GLOBAL_SETTINGS)


async def handle_global_settings_update(request):
    body = await request.json()
    changed = False
    for key in ():
        if key in body:
            GLOBAL_SETTINGS[key] = bool(body[key])
            changed = True
    if changed:
        await save_global_settings()
        debug_log("⚙️ Globale Einstellungen geändert", GLOBAL_SETTINGS)
    return web.json_response({"success": True, **GLOBAL_SETTINGS})


VALID_RESOLUTIONS = {"1m", "5m", "15m", "30m", "1h", "4h"}


async def load_bot_configs():
    r = await get_redis()
    if r is None:
        return
    try:
        raw_configs = await asyncio.wait_for(r.get("gridbot:configs"), timeout=REDIS_TIMEOUT_SECONDS)
        if raw_configs:
            saved = json.loads(raw_configs)
            for s in SYMBOLS:
                if s in saved:
                    incoming = saved[s]
                    BOTS[s]["config"].update(incoming)
            debug_log("✅ Grid-Bot-Configs aus Redis geladen", {"coins": list(saved.keys())})
    except Exception as e:
        debug_log("⚠️ Laden der Grid-Bot-Configs fehlgeschlagen", {"error": str(e)})


# Nur diese State-Felder ueberleben einen Redeploy - bewusst OHNE die grossen/kurzlebigen
# Arbeitspuffer (Preis-Historie, Orderbuch, 1s-Kerzen-Puffer etc.), die sich ohnehin
# innerhalb von Sekunden bis Minuten nach dem Neustart von selbst wieder auffuellen.
# Ohne das hier wuerde jeder Bot nach jedem Redeploy "vergessen", dass er gerade in
# einer Position steckt, wie viele Nachkaeufe schon liefen und wie sein Ø-Einstieg war.
PERSISTED_STATE_KEYS = [
    "position", "avg_entry_price", "total_coin_size", "entry_count", "anchor_price",
    "exchange_realized_pnl",
    "position_opened_at", "last_entry_price", "stats", "trade_log",
    # current_position_entries MUSS persistiert werden: sonst zeigt die Tabelle "Laufende
    # Nachkäufe" nach einem Neustart/Redeploy faelschlich "keine offene Position", OBWOHL
    # Position/Ø-Einstieg/Groesse (siehe oben) ganz normal wiederhergestellt wurden - genau
    # dieser Widerspruch (oben "short" + Verlust, unten leere Tabelle) wurde live beobachtet.
    "current_position_entries",
    # gs_tag_map MUSS persistiert werden: sonst weiss der Bot nach einem Redeploy nicht
    # mehr, welche offenen Orders im Buch seine eigenen sind, und cancelt sie als fremd.
    "gs_anchor", "gs_cooldown_until", "gs_tag_map",
    "gc_lots", "gc_prev", "gc_range", "gc_sig", "gc_init_done", "gc_realized", "gc_cycles", "gc_stopped", "gc_sim", "grid_sl_cooldown_until",
    "ab_sl_price", "ab_tp1_price", "ab_tp2_price", "ab_tp3_price", "ab_tp1_done", "ab_tp2_done", "ab_be_done",
    "er_sl_price", "er_tp1_price", "er_tp2_price", "er_tp3_price", "er_tp1_done", "er_tp2_done", "er_sl_cooldown_until",
    "pm_sl_price", "pm_tp_price", "pm_trail_extreme", "pm_sl_cooldown_until",
    "sa_sl_price", "sa_tp_price",
    "dv_sl_price", "dv_tp_price", "dv_trail_extreme", "dv_sl_cooldown_until",
    "gq_sl_price", "gq_tp1_price", "gq_tp1_done", "gq_tp1_ms", "gq_sl_cooldown_until",
    "vc_sl", "vc_tp", "vc_tp1", "vc_tp1_done", "vc_be_done",
    "zl_sl", "zl_tp1", "zl_tp2", "zl_tp1_done", "zl_be", "zl_be_done", "zl_best", "zl_size0",
    "pa_sl_price", "pa_tp_price", "pa_sl_cooldown_until",
    "we_sl_price", "we_tp_price", "we_sl_cooldown_until",
    "wd_sl_price", "wd_tp_price", "wd_sl_cooldown_until", "wd_tps", "wd_tp_pcts", "wd_tp_done", "wd_be", "wd_entries", "wd_last_entry",
    "lb_sl_price", "lb_tp_price", "lb_be_price", "lb_be", "lb_sl_cooldown_until",
    "mf_sl_price", "mf_tp_price", "mf_sl_cooldown_until", "mf_tps", "mf_tp_pcts", "mf_tp_done", "mf_be", "mf_entries", "mf_last_entry",
    "ar_sl_price", "ar_tp_price", "ar_sl_cooldown_until", "ar_tps", "ar_tp_pcts", "ar_tp_done", "ar_be", "ar_entries", "ar_last_entry", "ar_best",
    "gg_used", "ea_sig_dir", "ea_sl_price", "ea_tp_price", "ea_tps", "ea_tp_pcts", "ea_tp_done", "ea_be", "ea_half_px", "gb_sl_price", "gb_tp_price", "gb_sl_cooldown_until", "gb_tps", "gb_tp_pcts", "gb_tp_done", "gb_be", "gb_runner",
    "pv_sl_price", "pv_tp_price", "pv_sl_cooldown_until", "pv_tps", "pv_tp_pcts", "pv_tp_done", "pv_be", "pv_entries", "pv_last_entry",
    "mt_sl_price", "mt_tp1_price", "mt_tp2_price", "mt_tp3_price", "mt_tp1_done", "mt_tp2_done", "mt_sl_cooldown_until",
    # Scalp VWAP OBV RSI: fehlte hier komplett (anders als bei allen anderen Strategien oben) -
    # nach jedem Neustart waren SL-Preis, TP1-Done und der Halfway-Lock-Status einer offenen
    # Scalp-Position weg, d.h. der Stop-Loss war bis zur naechsten geschlossenen Kerze faktisch
    # nicht mehr aktiv (check_scalp_sl braucht "scalp_sl_price" != None).
    "scalp_sl_price", "scalp_tp1_done", "scalp_mean_price", "scalp_upper_band", "scalp_lower_band",
    "scalp_obv_rsi", "scalp_candle_seq", "scalp_last_entry_seq", "scalp_halfway_lock_done",
    "scalp_left_band_since_fill",
    "liq_sl_price", "liq_tp1_done", "liq_peak_pct", "liq_nachkauf_count",
    "wa_sl_price", "wa_tp_price",
]


async def save_bot_state():
    r = await get_redis()
    if r is None:
        return
    try:
        data = {}
        for s in SYMBOLS:
            st = BOTS[s]["state"]
            entry = {k: st[k] for k in PERSISTED_STATE_KEYS if k in st}
            if "trade_log" in entry:
                entry["trade_log"] = entry["trade_log"][-200:]  # nicht unbegrenzt wachsen lassen
            data[s] = entry
        await asyncio.wait_for(r.set("gridbot:state", json.dumps(data, default=str)), timeout=REDIS_TIMEOUT_SECONDS)
    except Exception as e:
        debug_log("⚠️ Speichern des Bot-States fehlgeschlagen", {"error": str(e)})


async def load_bot_state():
    r = await get_redis()
    if r is None:
        return
    try:
        raw_state = await asyncio.wait_for(r.get("gridbot:state"), timeout=REDIS_TIMEOUT_SECONDS)
        if raw_state:
            saved = json.loads(raw_state)
            for s in SYMBOLS:
                if s in saved:
                    BOTS[s]["state"].update(saved[s])
            debug_log("✅ Bot-State (offene Positionen etc.) aus Redis geladen", {"coins": list(saved.keys())})
    except Exception as e:
        debug_log("⚠️ Laden des Bot-States fehlgeschlagen", {"error": str(e)})


async def state_persist_loop():
    """Sicherheitsnetz: speichert den Bot-State auch periodisch, nicht nur direkt bei
    Entry/Exit - faengt z.B. Breakeven-Trigger ab, die zwischen zwei Trades passieren."""
    while True:
        await asyncio.sleep(60)
        await save_bot_state()


# ========== LIGHTER CLIENT ==========
def account_role(cfg):
    """Config 'trade_account' -> role fuer get_lighter_client: 'sub' (Unterkonto) oder None (Hauptkonto)."""
    return "sub" if (cfg or {}).get("trade_account") == "sub" else None


def get_lighter_client(role=None):
    """role="grid": Grid-Bot-Loop (grid_scalp/maker_scalp/grid_classic) laeuft auf einem Unterkonto, wenn
    GRID_ACCOUNT_INDEX + GRID_PRIVATE_KEY (+ GRID_API_KEY_INDEX) gesetzt sind. Sonst Hauptkonto wie bisher."""
    try:
        import lighter
        API_KEY_INDEX = int(os.getenv("API_KEY_INDEX", "5"))
        PRIVATE_KEY = os.getenv("PRIVATE_KEY")
        ACCOUNT_INDEX = int(os.getenv("ACCOUNT_INDEX", "50960"))
        if role == "sub":
            # Unterkonto ausdruecklich gewaehlt: NIEMALS stillschweigend auf das Hauptkonto ausweichen
            if not (os.getenv("GRID_ACCOUNT_INDEX") and os.getenv("GRID_PRIVATE_KEY")):
                debug_log("❌ Unterkonto gewählt, aber GRID_ACCOUNT_INDEX / GRID_PRIVATE_KEY sind nicht gesetzt - keine Order (Hauptkonto wird bewusst NICHT genutzt)")
                return None
            ACCOUNT_INDEX = int(os.getenv("GRID_ACCOUNT_INDEX"))
            PRIVATE_KEY = os.getenv("GRID_PRIVATE_KEY")
            API_KEY_INDEX = int(os.getenv("GRID_API_KEY_INDEX", str(API_KEY_INDEX)))
        elif role == "grid" and os.getenv("GRID_ACCOUNT_INDEX") and os.getenv("GRID_PRIVATE_KEY"):
            ACCOUNT_INDEX = int(os.getenv("GRID_ACCOUNT_INDEX"))
            PRIVATE_KEY = os.getenv("GRID_PRIVATE_KEY")
            API_KEY_INDEX = int(os.getenv("GRID_API_KEY_INDEX", str(API_KEY_INDEX)))
        return lighter.SignerClient(
            url=BASE_URL,
            api_private_keys={API_KEY_INDEX: PRIVATE_KEY},
            account_index=ACCOUNT_INDEX
        )
    except Exception as e:
        debug_log("Lighter Client Fehler", {"error": str(e), "traceback": traceback.format_exc()})
        return None


# Hartes Zeitlimit fuer JEDEN einzelnen Aufruf an den Lighter-Exchange-Client (Order platzieren,
# Positionsdaten abfragen, Client schliessen). BEGRUENDUNG: trading_loop() (siehe strategies.py)
# ist der EINE geteilte Task, der Preis-Ticks fuer ALLE Coins sequenziell ueber eine einzige
# WebSocket-Verbindung verarbeitet ('async for raw in ws: ... await on_price_update(...)'). Haengt
# die Boerse/Chain auch nur bei EINER einzigen Order fuer EINEN Coin (kein Timeout = kein Fehler,
# der Await kehrt einfach nie zurueck), blockiert das denselben einen Task fuer IMMER - und damit
# JEDEN anderen Coin gleich mit, weil dessen naechster Tick nie mehr verarbeitet wird. Exakt dasselbe
# Fehlerbild wie der bereits gefixte globale Redis-Client, nur zentraler (sitzt direkt im Live-
# Trading-Pfad). Nach Ablauf des Timeouts wird der jeweilige Aufruf als fehlgeschlagen behandelt
# (wie ein normaler Boersen-Fehler) statt den Bot fuer immer einzufrieren.
EXCHANGE_CALL_TIMEOUT_SECONDS = 15


async def _safe_close_client(client):
    """client.close() mit Timeout - schlaegt das Schliessen selbst fehl/haengt, darf das trading_loop
    trotzdem nicht fuer immer blockieren (siehe EXCHANGE_CALL_TIMEOUT_SECONDS oben)."""
    try:
        await asyncio.wait_for(client.close(), timeout=EXCHANGE_CALL_TIMEOUT_SECONDS)
    except Exception as e:
        debug_log("⚠️ Lighter-Client schliessen fehlgeschlagen/Timeout (ignoriert)", {"error": str(e)})


async def place_market_order(client, market_index, symbol, is_ask, base_amount, reference_price, reduce_only=False):
    price_decimals = get_price_decimals(symbol)
    adjusted_price = reference_price * 0.98 if is_ask else reference_price * 1.02
    price_scaled = int(adjusted_price * (10 ** price_decimals))
    try:
        # Zentrale Sende-Schleuse (order_gate): gemeinsamer Lock + Mindestabstand + Nonce-Neuversuch. urgent=True: Markt-Orders
        # (Ein-/Ausstiege) werden von Pause/Sicherung nie blockiert.
        tx, tx_hash, err = await order_gate.send(lambda: asyncio.wait_for(client.create_order(
            market_index=market_index, client_order_index=int(time.time() * 1000),
            base_amount=base_amount, price=price_scaled, is_ask=is_ask,
            order_type=client.ORDER_TYPE_MARKET,
            time_in_force=client.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL, reduce_only=reduce_only,
            order_expiry=client.DEFAULT_IOC_EXPIRY,
        ), timeout=EXCHANGE_CALL_TIMEOUT_SECONDS), kind="market", key=symbol, client=client, urgent=True)
    except asyncio.TimeoutError:
        debug_log(f"⚠️ [{symbol}] Order-Aufruf nach {EXCHANGE_CALL_TIMEOUT_SECONDS}s abgebrochen (Timeout) - Boerse/Chain hat nicht rechtzeitig geantwortet")
        return None, None, f"Timeout nach {EXCHANGE_CALL_TIMEOUT_SECONDS}s"
    return tx, tx_hash, err


async def get_account_position_from_exchange(client, market_index, retries=5, delay=0.6):
    """Fragt die ECHTE Positionsdaten (u.a. avg_entry_price, realized_pnl) direkt von der Boerse
    ab - im Gegensatz zum theoretischen Zielpreis, mit dem eine Market-Order platziert wird, ist
    das der TATSAECHLICHE, von der Boersen-Matching-Engine bestimmte Wert. Kurzer Retry, weil die
    on-chain Verbuchung nach einer Order minimal verzoegert sein kann. Gibt None zurueck, wenn die
    Position nicht gefunden wird oder die Abfrage fehlschlaegt - der Aufrufer MUSS in diesem Fall
    auf die bisherige (theoretische) Berechnung zurueckfallen, damit ein API-Hakler niemals einen
    Trade blockiert oder falsche Daten erzwingt. Jeder einzelne Abfrage-Versuch hat ein hartes
    Zeitlimit (EXCHANGE_CALL_TIMEOUT_SECONDS) - ohne das wuerde schon der ERSTE haengende Versuch
    die komplette Retry-Schleife (und damit das trading_loop) fuer immer blockieren, statt nach
    einem Fehlversuch weiterzumachen."""
    try:
        import lighter
        account_api = lighter.AccountApi(client.api_client)
        for attempt in range(retries):
            try:
                resp = await asyncio.wait_for(
                    account_api.account(by="index", value=str(client.account_index)),
                    timeout=EXCHANGE_CALL_TIMEOUT_SECONDS)
                if resp and resp.accounts:
                    for pos in (resp.accounts[0].positions or []):
                        if pos.market_id == market_index:
                            return pos
            except Exception as e:
                debug_log(f"⚠️ Positionsabfrage fehlgeschlagen (Versuch {attempt+1}/{retries})", {"error": str(e)})
            await asyncio.sleep(delay)
    except Exception as e:
        debug_log("⚠️ Konnte AccountApi nicht initialisieren - falle auf theoretischen Preis zurück", {"error": str(e)})
    return None


# ========== ABGLEICH MIT DER BOERSE: AUSSERHALB DES BOTS GESCHLOSSENE POSITIONEN ==========
# Schliesst man eine Position manuell in der Lighter-App (oder sie wird liquidiert), erfaehrt der Bot
# davon von sich aus NICHTS: er fuehrt sie in seinem Zustand weiter, zieht SL/TP nach und schickt
# irgendwann einen Exit fuer etwas, das es nicht mehr gibt - beim Wechsel (execute_reverse, ohne
# reduce_only) wuerde er sogar eine echte neue Position in doppelter Groesse eroeffnen. Deshalb
# vergleicht dieser Abgleich die eigene Position regelmaessig mit der echten Position auf Lighter.
#
# Zwei Sicherungen, damit er nie eine LAUFENDE Position aus dem Bot loescht:
#   1. Eine Boersen-Antwort, die nicht kommt, aendert nie etwas (siehe fetch_exchange_position:
#      "flach" und "keine Antwort" werden streng getrennt).
#   2. Erst wenn die Boerse ZWEIMAL HINTEREINANDER flach meldet, wird gebucht.
# Abschalten: POSITION_SYNC_SECONDS=0 in den Render-Umgebungsvariablen.
POSITION_SYNC_SECONDS = int(os.getenv("POSITION_SYNC_SECONDS", "30") or 0)
POSITION_SYNC_GRACE_SECONDS = int(os.getenv("POSITION_SYNC_GRACE_SECONDS", "30") or 0)
_pos_sync_flat_hits = {}        # Symbol -> wie oft die Boerse hintereinander flach gemeldet hat

# entry_mode -> (Modul, Reset-Funktion) der Strategie-eigenen SL/TP-Marken. Lazy importiert, weil
# diese Module umgekehrt bot_core importieren. Modi ohne Eintrag brauchen keinen: sie halten keine
# eigenen Marken im Zustand oder setzen sie beim naechsten Einstieg ohnehin komplett neu.
_STRATEGY_STATE_RESETS = {
    "zero_lag": ("zerolag", "_zl_reset_state"),
    "vwap_cross": ("vwap_cross", "_vc_reset_state"),
    "gold_scalper": ("goldscalper", "_gq_reset_state"),
    "dollar701": ("dollar701", "_dv_reset_state"),
    "pure_momentum": ("pure_momentum", "_pm_reset_state"),
    "sar_ema": ("sar_ema", "_sa_reset_state"),
    "punk_algo": ("punk_algo", "_pa_reset_state"),
    "wae_ema": ("wae_ema", "_we_reset_state"),
    "wt_div": ("wt_div", "_wd_reset_state"),
    "mom_field": ("mom_field", "_mf_reset_state"),
    "auction_trend": ("auction", "_ar_reset_state"),
    "green_block": ("greenblock", "_gb_reset_state"),
    "green_grid": ("greenblock", "_gg_reset_state"),
    "ema_angle": ("greenblock", "_ea_reset_state"),
    "hoss_kombi": ("greenblock", "_ea_reset_state"),
    "recovery_zones": ("greenblock", "_ea_reset_state"),
    "phenomenon": ("greenblock", "_ea_reset_state"),
    "ema_target": ("greenblock", "_ea_reset_state"),
    "tmo_scalper": ("greenblock", "_ea_reset_state"),
    "block_ema": ("greenblock", "_ea_reset_state"),
    "pivot_reversal": ("pivot", "_pv_reset_state"),
    "lsob": ("lsob", "_lb_reset_state"),
    "rlm": ("rlm", "_rlm_reset_state"),
    "ab_breakout": ("strategies", "_ab_reset_state"),
    "ema_rsi": ("strategies", "_er_reset_state"),
    "scalp_vwap_obv_rsi": ("strategies", "_scalp_reset_state"),
    "liquidity_waves": ("strategies", "_liq_reset_state"),
    "wellenanker": ("strategies", "_wa_reset_state"),
    "mtf_spread": ("strategies", "_mt_reset_state"),
}


async def fetch_exchange_position(client, market_index, retries=2, delay=0.5):
    """(Position oder None, ob die Abfrage geklappt hat).

    Wichtiger Unterschied zu get_account_position_from_exchange: dort bedeutet None sowohl "keine
    Position offen" als auch "Boerse hat nicht geantwortet". Fuer den Abgleich mit dem eigenen
    Zustand muessen diese beiden Faelle streng getrennt werden - eine ausgefallene Abfrage darf
    NIEMALS als "Position ist weg" durchgehen."""
    try:
        import lighter
        account_api = lighter.AccountApi(client.api_client)
    except Exception as e:
        debug_log("⚠️ Positions-Abgleich: AccountApi nicht verfügbar", {"error": str(e)})
        return None, False
    for attempt in range(max(1, retries)):
        try:
            resp = await asyncio.wait_for(
                account_api.account(by="index", value=str(client.account_index)),
                timeout=EXCHANGE_CALL_TIMEOUT_SECONDS)
            if resp and resp.accounts:
                for pos in (resp.accounts[0].positions or []):
                    if pos.market_id == market_index:
                        return pos, True
                return None, True              # Konto hat geantwortet, dieser Markt ist flach
        except Exception as e:
            debug_log(f"⚠️ Positions-Abgleich fehlgeschlagen (Versuch {attempt+1}/{retries})", {"error": str(e)})
        if attempt + 1 < max(1, retries):
            await asyncio.sleep(delay)
    return None, False


def _position_age_seconds(st):
    """Alter der offenen Position in Sekunden, oder None wenn unbekannt."""
    opened = st.get("position_opened_at")
    if not opened:
        return None
    try:
        return (now_local() - datetime.fromisoformat(str(opened))).total_seconds()
    except Exception:
        return None


def _reset_strategy_levels(symbol):
    """SL/TP-Marken der aktiven Strategie loeschen - sie setzt sie beim naechsten Einstieg neu."""
    cfg, st = BOTS[symbol]["config"], BOTS[symbol]["state"]
    target = _STRATEGY_STATE_RESETS.get(cfg.get("entry_mode"))
    if not target:
        return
    try:
        import importlib
        getattr(importlib.import_module(target[0]), target[1])(st)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Konnte die Marken der Strategie nicht zurücksetzen (ignoriert)", {"error": str(e)})


def _external_close_pnl(st, realized):
    """(Ausstiegspreis, PnL, ob geschaetzt) fuer eine ausserhalb des Bots geschlossene Position.

    Hat die Boerse ihren Stand des realisierten PnL geliefert UND gab es beim Einstieg eine
    Grundlage, ist die Differenz der ECHTE PnL - daraus laesst sich der Ausstiegspreis
    zurueckrechnen. Sonst bleibt nur die Schaetzung mit dem letzten bekannten Kurs."""
    own_size = float(st["total_coin_size"] or 0.0)
    entry = st["avg_entry_price"]
    baseline = st.get("exchange_realized_pnl")
    long_side = st["position"] == "long"
    if realized is not None and baseline is not None and own_size > 0:
        pnl = float(realized) - float(baseline)
        return entry + (pnl / own_size if long_side else -pnl / own_size), pnl, False
    price = st.get("last_price") or entry
    pnl = (price - entry) * own_size if long_side else (entry - price) * own_size
    return price, pnl, True


async def _book_external_close(symbol, exit_price, pnl_usd, estimated, reason):
    """Bucht eine AUSSERHALB des Bots geschlossene Position ins Trade-Log und macht den Bot flach.
    Gleiche Aufraeumarbeit wie _execute_exit_locked, nur ohne eigene Order - die ist ja schon
    passiert. Zusaetzlich fallen die Marken der Strategie weg, damit der naechste Trade sauber
    startet und nicht mit dem Stop-Loss des alten weiterlaeuft."""
    st = BOTS[symbol]["state"]
    side = st["position"]
    stats = st["stats"]
    stats["trades"] += 1
    stats["total_pnl_usd"] += pnl_usd
    stats["wins" if pnl_usd > 0 else "losses"] += 1
    st["trade_log"].append({
        "side": side, "avg_entry": round(st["avg_entry_price"], 2), "exit": round(exit_price, 4),
        "entries": st["entry_count"], "pnl_usd": round(pnl_usd, 3),
        "opened_at": st.get("position_opened_at"), "closed_at": now_local().isoformat(),
        "reason": reason, "external": True, "pnl_estimated": estimated,
    })
    debug_log(f"🏁 [{symbol}] Position war auf Lighter schon geschlossen ({reason}): {side.upper()} "
              f"Ø{round(st['avg_entry_price'], 2)} -> {round(exit_price, 4)} | PnL "
              f"{'ca. ' if estimated else ''}${round(pnl_usd, 3)} - Bot ist jetzt wieder flach")
    st["position"] = None
    st["avg_entry_price"] = None
    st["total_coin_size"] = 0.0
    st["entry_count"] = 0
    st["anchor_price"] = exit_price
    st["position_opened_at"] = None
    st["last_entry_price"] = None
    st["exchange_realized_pnl"] = None
    st["g2_trigger_armed"] = True
    st["g2_levels"] = None
    st["current_position_entries"] = []
    _reset_strategy_levels(symbol)
    await save_bot_state()


async def sync_position_with_exchange(symbol):
    """Vergleicht die Position des Bots mit der echten Position auf Lighter.

    Ist dort nichts (mehr) offen, obwohl der Bot eine Position fuehrt, wird der Trade gebucht und
    der Zustand aufgeraeumt. Ist dort weniger offen als im Bot, wird die Groesse angepasst, damit
    ein spaeterer Exit nicht mehr verkauft als vorhanden. Eine Position, die auf Lighter OHNE den
    Bot eroeffnet wurde, uebernimmt der Bot ausdruecklich NICHT - er wuerde sie sonst mit den
    Marken der Strategie verwalten, die zu diesem Einstieg gar nicht passen."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    if cfg.get("dry_run"):
        return
    if st["position"] is None or not st.get("total_coin_size") or not st.get("avg_entry_price"):
        _pos_sync_flat_hits.pop(symbol, None)
        return                                  # nichts offen -> nichts abzugleichen (spart Anfragen)
    age = _position_age_seconds(st)
    if age is not None and age < POSITION_SYNC_GRACE_SECONDS:
        return                                  # frischer Einstieg: die Boerse verbucht ihn ggf. erst
    # Stand VOR der Abfrage merken: waehrend sie laeuft, kann der Bot selbst ein- oder aussteigen.
    before = (st["position"], float(st["total_coin_size"]), st["entry_count"])
    client = get_lighter_client(account_role(cfg))
    if client is None:
        return
    try:
        pos, ok = await fetch_exchange_position(client, MARKET_INDICES[symbol])
    finally:
        await _safe_close_client(client)
    if not ok:
        return                                  # keine Antwort -> NIE etwas aendern
    size, sign, realized = 0.0, 0, None
    if pos is not None:
        try:
            size = abs(float(pos.position))
        except (TypeError, ValueError):
            size = 0.0
        try:
            sign = int(getattr(pos, "sign", 0) or 0)
        except (TypeError, ValueError):
            sign = 0
        try:
            realized = float(pos.realized_pnl) if pos.realized_pnl is not None else None
        except (TypeError, ValueError):
            realized = None

    async with _get_symbol_lock(symbol):
        # Hat der Bot in der Zwischenzeit selbst gehandelt, ist die Antwort veraltet -> verwerfen.
        if st["position"] is None or (st["position"], float(st["total_coin_size"] or 0), st["entry_count"]) != before:
            _pos_sync_flat_hits.pop(symbol, None)
            return
        own_size = float(st["total_coin_size"])
        own_sign = 1 if st["position"] == "long" else -1
        gone = size <= own_size * 0.02 or (size > 0 and sign != 0 and sign != own_sign)

        if not gone:
            _pos_sync_flat_hits.pop(symbol, None)
            if size < own_size * 0.98:
                # Teilweise manuell geschlossen: Restgroesse uebernehmen, Ø-Einstieg bleibt.
                debug_log(f"✂️ [{symbol}] Auf Lighter wurde ein Teil geschlossen: {round(own_size, 6)} -> "
                          f"{round(size, 6)} - Größe im Bot angepasst (Ø-Einstieg bleibt)")
                st["total_coin_size"] = size
                await save_bot_state()
            return

        hits = _pos_sync_flat_hits.get(symbol, 0) + 1
        _pos_sync_flat_hits[symbol] = hits
        if hits < 2:
            debug_log(f"🔍 [{symbol}] Lighter meldet keine Position mehr, der Bot führt aber eine - "
                      f"wird beim nächsten Durchgang bestätigt, dann gebucht")
            return
        _pos_sync_flat_hits.pop(symbol, None)

        reason = "MANUELL GESCHLOSSEN" if size <= own_size * 0.02 else "MANUELL GEDREHT"
        exit_price, pnl, estimated = _external_close_pnl(st, realized)
        await _book_external_close(symbol, exit_price, pnl, estimated, reason)


async def position_sync_loop():
    """Prueft regelmaessig, ob die Positionen im Bot noch zu Lighter passen. Fragt nur fuer Coins
    an, die im Bot ueberhaupt eine offene Position haben - fuer alle anderen kostet der Abgleich
    keine einzige Anfrage."""
    if POSITION_SYNC_SECONDS <= 0:
        debug_log("ℹ️ Positions-Abgleich mit Lighter ist abgeschaltet (POSITION_SYNC_SECONDS=0)")
        return
    debug_log(f"🔄 Positions-Abgleich mit Lighter aktiv (alle {POSITION_SYNC_SECONDS}s, "
              f"Schonfrist nach Einstieg {POSITION_SYNC_GRACE_SECONDS}s)")
    await asyncio.sleep(20)                     # erst den gespeicherten Zustand laden lassen
    while True:
        for s in SYMBOLS:
            try:
                await sync_position_with_exchange(s)
            except Exception as e:
                debug_log(f"⚠️ [{s}] Positions-Abgleich fehlgeschlagen (ignoriert)", {"error": str(e)})
        await asyncio.sleep(POSITION_SYNC_SECONDS)


def estimate_liquidation_price(symbol):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    if st["position"] is None or st["avg_entry_price"] is None or cfg["leverage"] <= 0:
        return None
    factor = 1 / cfg["leverage"]
    if st["position"] == "long":
        return round(st["avg_entry_price"] * (1 - factor), 2)
    else:
        return round(st["avg_entry_price"] * (1 + factor), 2)


def calc_unrealized_pnl(symbol):
    st = BOTS[symbol]["state"]
    if st["position"] is None or st["avg_entry_price"] is None or st["last_price"] is None:
        return 0.0
    if st["position"] == "long":
        return round((st["last_price"] - st["avg_entry_price"]) * st["total_coin_size"], 4)
    else:
        return round((st["avg_entry_price"] - st["last_price"]) * st["total_coin_size"], 4)



def compute_step_abs(reference_price, cfg, which):
    """which: 'grid' oder 'tp' - liefert den Abstand in Preiseinheiten, je nach grid_mode."""
    if cfg["grid_mode"] == "usd":
        val = cfg["grid_step_usd"] if which == "grid" else cfg["tp_step_usd"]
        return val if val is not None else 0.0
    pct = cfg["grid_step_pct"] if which == "grid" else cfg["tp_step_pct"]
    # Absicherung: calc_grid_levels() wird fuer JEDEN Coin bei JEDEM /api/status-Aufruf berechnet,
    # auch wenn die aktive Strategie gar nicht Grid ist - ein verunreinigter/leerer Wert hier
    # (z.B. durch einen frontend-seitigen Bug, der einen NaN-Wert als "null" gespeichert hat)
    # legt sonst SOFORT jede einzelne Status-Abfrage fuer den betroffenen Coin lahm.
    if pct is None or reference_price is None:
        return 0.0
    return reference_price * (pct / 100)


def compute_step_abs_g2(reference_price, cfg, which):
    """Identisches Muster zu compute_step_abs, aber fuer die zweite, unabhaengige Grid-Strategie
    ('Grid 2', eigenes Feld-Praefix g2_) - eigene Einstellungen, komplett unabhaengig von der
    ersten Grid-Strategie, auch wenn beide fuer denselben Coin nacheinander getestet werden."""
    if cfg.get("g2_mode", "pct") == "usd":
        val = cfg.get("g2_step_usd") if which == "grid" else cfg.get("g2_tp_step_usd")
        return val if val is not None else 0.0
    pct = cfg.get("g2_step_pct") if which == "grid" else cfg.get("g2_tp_step_pct")
    if pct is None or reference_price is None:
        return 0.0
    return reference_price * (pct / 100)


def calc_grid_levels(symbol):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    levels = {"anchor": st["anchor_price"], "tp_price": None, "next_nachkauf_price": None,
              "grid_step_abs": None, "tp_step_abs": None}
    is_g2 = cfg.get("entry_mode") == "grid_v2"
    step_fn = compute_step_abs_g2 if is_g2 else compute_step_abs
    if st["position"] is None:
        if st["anchor_price"] is not None:
            step = step_fn(st["anchor_price"], cfg, "grid")
            levels["next_entry_long"] = round(st["anchor_price"] - step, 4)
            levels["next_entry_short"] = round(st["anchor_price"] + step, 4)
            levels["grid_step_abs"] = round(step, 4)
    elif st["avg_entry_price"] is not None:
        tp_step = step_fn(st["avg_entry_price"], cfg, "tp")
        # Nachkauf-Referenz: IMMER vom letzten Kaufpreis aus gemessen (nicht vom laufenden
        # Durchschnitt - sonst schrumpft der angezeigte Abstand mit jedem Nachkauf, obwohl der
        # echte Trigger das nicht tut, siehe Bugfix dazu in execute_entry). Gilt fuer Grid 1 UND
        # Grid 2 identisch - der Revisit-Modus bei Grid 2 aendert NICHT die Referenz, sondern
        # erlaubt zusaetzlich ein erneutes Ausloesen GENAU AUF diesem Referenz-Level, wenn der
        # Kurs zwischenzeitlich darueber/darunter war (siehe check_grid_v2_tick).
        nachkauf_ref = st["last_entry_price"] or st["avg_entry_price"]
        grid_step = step_fn(nachkauf_ref, cfg, "grid")
        levels["tp_step_abs"] = round(tp_step, 4)
        levels["grid_step_abs"] = round(grid_step, 4)
        if st["position"] == "long":
            levels["tp_price"] = round(st["avg_entry_price"] + tp_step, 4)
            levels["next_nachkauf_price"] = round(nachkauf_ref - grid_step, 4)
        else:
            levels["tp_price"] = round(st["avg_entry_price"] - tp_step, 4)
            levels["next_nachkauf_price"] = round(nachkauf_ref + grid_step, 4)
    return levels



_symbol_execution_locks = {}


def _get_symbol_lock(symbol):
    """Ein Lock pro Symbol, damit execute_entry/execute_exit/execute_partial_exit fuer
    dasselbe Symbol NIEMALS ueberlappend laufen koennen. Noetig, weil diese Funktionen echte
    Boersen-Anfragen awaiten (Order platzieren, danach Positionsdaten abfragen) - ohne Lock
    koennte ein zweiter, fast gleichzeitiger Aufruf (z.B. zwei knapp aufeinanderfolgende
    Preis-Ticks) den Zwischenzustand sehen, in dem 'position' noch nicht gesetzt ist, und
    faelschlich EBENFALLS eine neue Position eroeffnen (siehe echter Vorfall: zwei 'Neue
    Position'-Eintraege im selben Sekundenbereich)."""
    lock = _symbol_execution_locks.get(symbol)
    if lock is None:
        lock = asyncio.Lock()
        _symbol_execution_locks[symbol] = lock
    return lock


async def execute_entry(symbol, direction, price, is_add_on, size_multiplier=1.0):
    async with _get_symbol_lock(symbol):
        return await _execute_entry_locked(symbol, direction, price, is_add_on, size_multiplier)


async def _execute_entry_locked(symbol, direction, price, is_add_on, size_multiplier=1.0):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    market_index = MARKET_INDICES[symbol]

    position_usdc = cfg["margin"] * cfg["leverage"] * size_multiplier
    raw_units = position_usdc / price
    precision = get_precision(symbol)
    base_amount = int(raw_units * precision)
    new_units = base_amount / precision
    real_price_confirmed = False  # True, wenn 'price' unten durch den ECHTEN Boersen-Durchschnitt ersetzt wurde
    avg_entry_before = st["avg_entry_price"] if is_add_on else None  # siehe Nachkauf-Bug unten

    if not cfg["dry_run"]:
        client = get_lighter_client(account_role(BOTS[symbol]["config"]))
        if client is None:
            debug_log(f"⚠️ [{symbol}] Kein Lighter-Client - Order übersprungen")
            return False
        min_base = get_min_base_amount(symbol)
        if base_amount * (1 / precision) < min_base:
            debug_log(f"⚠️ [{symbol}] Order-Größe unter Mindestgröße")
            await _safe_close_client(client)
            return False
        is_ask = direction == "short"
        tx, tx_hash, err = await place_market_order(client, market_index, symbol, is_ask, base_amount, price, reduce_only=False)
        if err:
            await _safe_close_client(client)
            debug_log(f"⚠️ [{symbol}] Entry-Order fehlgeschlagen", {"error": str(err)})
            return False
        debug_log(f"✅ [{symbol}] ECHTE Order ausgeführt: {direction.upper()} @ ~{price}", {"tx_hash": str(tx_hash)})

        # Der tatsaechliche Fill-Preis einer Market-Order kann vom theoretischen Zielpreis
        # abweichen (Slippage, Latenz, schnelle Kursbewegung) - deshalb hier den ECHTEN Preis
        # direkt von der Boerse abfragen statt blind den Zielpreis zu uebernehmen. WICHTIG: das
        # ist der GESAMT-Durchschnittspreis der kompletten aktuellen Position auf der Boerse
        # (nicht nur dieses einen Fills) - siehe Verwendung unten bei is_add_on. Schlaegt die
        # Abfrage fehl, wird bewusst der Zielpreis als Naeherung beibehalten (kein Blockieren).
        #
        # DRITTER BUG HIER GEFUNDEN+GEFIXT (live beobachtet: DCA-Nachkauf bei Fractals hat TP nie
        # erreicht, obwohl der Kurs es haette hergeben muessen): die alte Pruefung 'parsed > 0'
        # schuetzt nur beim ERSTEINSTIEG (da war die Position vorher wirklich bei 0). Bei einem
        # NACHKAUF ist der alte Durchschnittspreis schon > 0 - kam die Boerse zu schnell zurueck
        # (Verbuchung des neuen Fills noch nicht durch), lieferte sie den ALTEN, unveraenderten
        # Durchschnitt zurueck, der die Pruefung 'parsed > 0' trotzdem bestand. Der Bot hielt das
        # faelschlich fuer bestaetigt und uebernahm den UNVERAENDERTEN alten Durchschnitt, obwohl
        # total_coin_size trotzdem korrekt erhoeht wurde - der interne Ø-Einstieg blieb dadurch zu
        # hoch haengen (bei einem Long-Nachkauf tiefer im Kurs muesste er ja SINKEN), TP wurde nie
        # erreicht. Fix: bei einem Nachkauf zusaetzlich verlangen, dass sich der Wert TATSAECHLICH
        # vom Stand VOR dieser Order unterscheidet - identisches Muster zum realized_pnl-Fix beim
        # Exit (siehe _execute_exit_locked).
        real_pos = await get_account_position_from_exchange(client, market_index)
        real_price = None

        def _extract_valid_price(pos):
            if pos is None or pos.avg_entry_price is None:
                return None
            try:
                parsed = float(pos.avg_entry_price)
            except (TypeError, ValueError):
                return None
            if parsed <= 0:
                return None
            if avg_entry_before is not None and abs(parsed - avg_entry_before) < 1e-9:
                return None  # unveraendert gegenueber vorher -> Nachkauf noch nicht verbucht
            return parsed

        real_price = _extract_valid_price(real_pos)
        extra_attempts = 0
        while real_price is None and extra_attempts < 8:
            await asyncio.sleep(0.6)
            real_pos = await get_account_position_from_exchange(client, market_index, retries=1, delay=0)
            real_price = _extract_valid_price(real_pos)
            extra_attempts += 1
        await _safe_close_client(client)

        # Stand des realisierten PnL merken. Wird die Position spaeter AUSSERHALB des Bots
        # geschlossen (manuell in der Lighter-App, Liquidation), ergibt die Differenz dazu den
        # ECHTEN PnL - siehe sync_position_with_exchange. Beim Ersteinstieg erst leeren, damit
        # nie eine Grundlage aus dem vorherigen Trade stehen bleibt; bei einem Nachkauf nur
        # ueberschreiben, wenn die Boerse tatsaechlich einen Wert geliefert hat.
        if not is_add_on:
            st["exchange_realized_pnl"] = None
        if real_pos is not None and real_pos.realized_pnl is not None:
            try:
                st["exchange_realized_pnl"] = float(real_pos.realized_pnl)
            except (TypeError, ValueError):
                pass
        if real_price is not None:
            if price and abs(real_price - price) / price > 0.0005:
                debug_log(f"🎯 [{symbol}] Echter Fill-Preis von der Börse: {real_price} (Ziel war {price}, Abweichung {round((real_price-price)/price*100,3)}%)")
            price = real_price
            real_price_confirmed = True
        else:
            debug_log(f"⚠️ [{symbol}] Konnte echten Fill-Preis nicht bestätigen (blieb leer/0/unverändert) - verwende Zielpreis {price} als Näherung")

    if is_add_on:
        if real_price_confirmed:
            # 'price' ist hier bereits der ECHTE, von der Boerse bereits korrekt gewichtete
            # Gesamt-Durchschnitt ueber ALLE bisherigen Fills - NICHT nochmal lokal reinrechnen
            # (das wuerde die alte Position doppelt gewichten und den Durchschnitt mit jedem
            # weiteren Nachkauf staerker verzerren - das war der Kaskaden-Bug).
            #
            # VIERTER BUG HIER GEFUNDEN+GEFIXT (live beobachtet: Grid-Nachkauf-Abstaende
            # schrumpften trotz gesetztem grid_step_usd immer weiter bis auf ~0, obwohl der Code
            # extra 'last_entry_price statt avg_entry_price' nutzt um genau das zu verhindern -
            # siehe Kommentar in strategies.py bei der Nachkauf-Pruefung): 'price' WAR an dieser
            # Stelle schon auf den GESAMT-Durchschnitt umgeschrieben (Zeile oben), und
            # 'last_entry_price = price' (weiter unten) hat dadurch faelschlich den DURCHSCHNITT
            # statt den Preis DIESES EINEN Fills gespeichert - die Absicherung griff nur dem
            # Namen nach, in Wirklichkeit war last_entry_price == avg_entry_price und der Abstand
            # schrumpfte trotzdem mit jedem Nachkauf. Fix: den echten Fill-Preis DIESES Nachkaufs
            # aus altem/neuem Durchschnitt und den hinzugekommenen Einheiten zurueckrechnen,
            # BEVOR 'price' unten fuer last_entry_price verwendet wird.
            old_total_size = st["total_coin_size"]
            new_total_size = old_total_size + new_units
            this_fill_price = ((price * new_total_size) - (avg_entry_before * old_total_size)) / new_units if new_units > 0 else price
            st["avg_entry_price"] = price
            st["total_coin_size"] = new_total_size
            price = this_fill_price  # ab hier nur noch fuer last_entry_price unten relevant
        else:
            total_value = st["avg_entry_price"] * st["total_coin_size"] + price * new_units
            st["total_coin_size"] += new_units
            st["avg_entry_price"] = total_value / st["total_coin_size"]
    else:
        st["avg_entry_price"] = price
        st["total_coin_size"] = new_units
        st["position"] = direction
        st["position_opened_at"] = now_local().isoformat()

    st["last_entry_price"] = price
    st["entry_count"] += 1
    if st.get("current_position_entries") is None:
        st["current_position_entries"] = []
    st["current_position_entries"].append({
        "time": now_local().isoformat(), "price": round(price, 6), "size": round(new_units, 8),
        "stufe": st["entry_count"], "is_add_on": is_add_on,
    })
    debug_log(f"📈 [{symbol}] {'Nachkauf' if is_add_on else 'Neue Position'}: {direction.upper()} @ {price} | Ø-Einstieg {round(st['avg_entry_price'], 2)} | Stufe {st['entry_count']}")
    await save_bot_state()
    return True


async def execute_reverse(symbol, price, reason, size_multiplier=None):
    """SCHNELLER WECHSEL Long <-> Short mit EINER einzigen Market-Order (wie der "Reverse"-Knopf bei Lighter):
    die Order ist so gross wie die alte Position PLUS die neue Position, in Gegenrichtung und OHNE reduce_only -
    die Boerse dreht die Position dadurch in einem Schritt. Das ist viel schneller als execute_exit (wartet auf
    Bestaetigung des realisierten PnL) + execute_entry (wartet auf den Fill-Preis).
    size_multiplier=None -> neue Position gleich gross (USDC-Wert) wie die alte; sonst margin*leverage*size_multiplier.
    Der Bot-State wird sofort mit dem Zielpreis umgestellt, der ECHTE Einstiegspreis wird danach im Hintergrund
    von der Boerse geholt und nachgetragen (_reverse_confirm). Gibt True zurueck, wenn die Position gedreht wurde."""
    async with _get_symbol_lock(symbol):
        return await _execute_reverse_locked(symbol, price, reason, size_multiplier)


async def _execute_reverse_locked(symbol, price, reason, size_multiplier=None):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    market_index = MARKET_INDICES[symbol]
    if st["position"] is None or not st.get("total_coin_size") or not st.get("avg_entry_price") or not price:
        return False

    _t0 = time.time()
    closing_side = st["position"]
    target = "short" if closing_side == "long" else "long"
    old_size = st["total_coin_size"]
    avg_old = st["avg_entry_price"]
    pnl_usd = (price - avg_old) * old_size if closing_side == "long" else (avg_old - price) * old_size

    precision = get_precision(symbol)
    new_usdc = old_size * price if size_multiplier is None else cfg["margin"] * cfg["leverage"] * size_multiplier
    new_base = int((new_usdc / price) * precision)
    new_units = new_base / precision
    old_base = int(round(old_size * precision))

    if not cfg["dry_run"]:
        client = get_lighter_client(account_role(BOTS[symbol]["config"]))
        if client is None:
            debug_log(f"⚠️ [{symbol}] Kein Lighter-Client - Reverse übersprungen (Position bleibt wie sie ist!)")
            return False
        if new_base * (1 / precision) < get_min_base_amount(symbol):
            await _safe_close_client(client)
            debug_log(f"⚠️ [{symbol}] Reverse: neue Position unter Mindestgröße - abgebrochen")
            return False

        # SICHERHEITSPRUEFUNG VOR EINER ORDER OHNE reduce_only: die Reverse-Order ist so gross wie
        # alte PLUS neue Position. Wurde die alte Position zwischenzeitlich AUSSERHALB des Bots
        # geschlossen (manuell in der Lighter-App, Liquidation), gibt es nichts zu schliessen - die
        # Order wuerde dann eine echte neue Position in DOPPELTER Groesse eroeffnen. Deshalb hier
        # einmal den echten Stand holen (kostet den Wechsel ca. eine halbe Sekunde, verhindert aber
        # genau diesen Fall). Antwortet die Boerse nicht, bleibt es beim bisherigen Verhalten.
        real, real_ok = await fetch_exchange_position(client, market_index, retries=2, delay=0.4)
        real_size, real_sign, real_realized = 0.0, 0, None
        if real is not None:
            try:
                real_size = abs(float(real.position))
            except (TypeError, ValueError):
                real_size = 0.0
            try:
                real_sign = int(getattr(real, "sign", 0) or 0)
            except (TypeError, ValueError):
                real_sign = 0
            try:
                real_realized = float(real.realized_pnl) if real.realized_pnl is not None else None
            except (TypeError, ValueError):
                real_realized = None
        own_sign = 1 if closing_side == "long" else -1
        if real_ok and (real_size <= old_size * 0.02 or (real_size > 0 and real_sign != 0 and real_sign != own_sign)):
            await _safe_close_client(client)
            debug_log(f"⚠️ [{symbol}] Wechsel abgebrochen - auf Lighter ist die {closing_side.upper()}-Position "
                      f"nicht mehr offen (manuell geschlossen oder gedreht). Sie wird jetzt gebucht, "
                      f"danach steigt der Bot normal in {target.upper()} ein.")
            ext_price, ext_pnl, ext_est = _external_close_pnl(st, real_realized)
            await _book_external_close(symbol, ext_price, ext_pnl, ext_est, "MANUELL GESCHLOSSEN")
            return await _execute_entry_locked(symbol, target, price, is_add_on=False)
        if real_ok and real_size > 0 and abs(real_size - old_size) > old_size * 0.02:
            # Teilweise manuell geschlossen: mit der ECHTEN Restgroesse drehen, nicht mit der eigenen.
            debug_log(f"⚠️ [{symbol}] Wechsel: auf Lighter sind nur {round(real_size, 6)} statt "
                      f"{round(old_size, 6)} offen - es wird mit der echten Größe gedreht")
            old_size = real_size
            st["total_coin_size"] = old_size
            old_base = int(round(old_size * precision))
            pnl_usd = (price - avg_old) * old_size if closing_side == "long" else (avg_old - price) * old_size
            if size_multiplier is None:
                new_usdc = old_size * price
                new_base = int((new_usdc / price) * precision)
                new_units = new_base / precision
                if new_base * (1 / precision) < get_min_base_amount(symbol):
                    await _safe_close_client(client)
                    debug_log(f"⚠️ [{symbol}] Wechsel: neue Position unter Mindestgröße - abgebrochen")
                    return False

        is_ask = closing_side == "long"   # Long wird verkauft (is_ask), Short wird gekauft
        tx, tx_hash, err = await place_market_order(client, market_index, symbol, is_ask, old_base + new_base, price, reduce_only=False)
        await _safe_close_client(client)
        if err:
            debug_log(f"⚠️ [{symbol}] Reverse-Order fehlgeschlagen - Position bleibt unverändert", {"error": str(err)})
            return False
        debug_log(f"⚡ [{symbol}] REVERSE ausgeführt (1 Order, {round((time.time() - _t0) * 1000)} ms): {closing_side.upper()} -> {target.upper()} @ ~{price}", {"tx_hash": str(tx_hash)})

    stats = st["stats"]
    stats["trades"] += 1
    stats["total_pnl_usd"] += pnl_usd
    stats["wins" if pnl_usd > 0 else "losses"] += 1
    st["trade_log"].append({
        "side": closing_side, "avg_entry": round(avg_old, 2), "exit": price,
        "entries": st["entry_count"], "pnl_usd": round(pnl_usd, 3),
        "opened_at": st.get("position_opened_at"), "closed_at": now_local().isoformat(), "reason": reason,
    })
    debug_log(f"🏁 [{symbol}] Position gedreht ({reason}): {closing_side.upper()} Ø{round(avg_old,2)} -> {price} | PnL ${round(pnl_usd,3)} (Schätzung)")

    st["position"] = target
    st["avg_entry_price"] = price
    st["total_coin_size"] = new_units
    st["exchange_realized_pnl"] = None      # neue Position, alte Grundlage gilt nicht mehr (siehe _reverse_confirm)
    st["position_opened_at"] = now_local().isoformat()
    st["last_entry_price"] = price
    st["entry_count"] = 1
    st["anchor_price"] = price
    st["g2_trigger_armed"] = True
    st["g2_levels"] = None
    st["current_position_entries"] = [{"time": now_local().isoformat(), "price": round(price, 6), "size": round(new_units, 8),
                                       "stufe": 1, "is_add_on": False}]
    debug_log(f"📈 [{symbol}] Neue Position: {target.upper()} @ {price} | Stufe 1")
    await save_bot_state()
    if not cfg["dry_run"]:
        asyncio.create_task(_reverse_confirm(symbol, target, avg_old))
    return True


async def _reverse_confirm(symbol, target, avg_old):
    """Hintergrund nach einem Reverse: den ECHTEN Ø-Einstiegspreis der neuen Position von der Boerse holen und im
    Bot-State nachtragen (der Zielpreis war nur eine Schaetzung). Schlaegt das fehl, bleibt der Zielpreis stehen."""
    try:
        await asyncio.sleep(1.0)
        client = get_lighter_client(account_role(BOTS[symbol]["config"]))
        if client is None:
            return
        try:
            for _ in range(6):
                pos = await get_account_position_from_exchange(client, MARKET_INDICES[symbol], retries=1, delay=0)
                try:
                    real = float(pos.avg_entry_price) if pos is not None and pos.avg_entry_price is not None else None
                except (TypeError, ValueError):
                    real = None
                if real and real > 0 and abs(real - avg_old) > 1e-9:
                    st = BOTS[symbol]["state"]
                    if st.get("position") == target and st.get("entry_count") == 1:
                        old = st["avg_entry_price"]
                        st["avg_entry_price"] = real
                        st["last_entry_price"] = real
                        if st.get("current_position_entries"):
                            st["current_position_entries"][0]["price"] = round(real, 6)
                        try:
                            if pos.realized_pnl is not None:
                                st["exchange_realized_pnl"] = float(pos.realized_pnl)
                        except (TypeError, ValueError):
                            pass
                        debug_log(f"🎯 [{symbol}] Reverse: echter Einstiegspreis von der Börse {real} (Ziel war {round(old, 6)})")
                        await save_bot_state()
                    return
                await asyncio.sleep(0.7)
        finally:
            await _safe_close_client(client)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Reverse-Bestätigung fehlgeschlagen (ignoriert)", {"error": str(e)})


async def execute_partial_exit(symbol, price, fraction, reason):
    async with _get_symbol_lock(symbol):
        return await _execute_partial_exit_locked(symbol, price, fraction, reason)


async def _execute_partial_exit_locked(symbol, price, fraction, reason):
    """Schliesst nur einen Teil der Position (z.B. 0.5 = 50%), Rest bleibt offen mit
    unveraendertem Ø-Einstiegspreis. Zaehlt NICHT in stats.trades/wins/losses, damit die
    Trefferquote nicht durch Teilverkaeufe verzerrt wird - nur der PnL wird verbucht."""
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    market_index = MARKET_INDICES[symbol]

    if st["position"] is None or st["total_coin_size"] <= 0:
        return False

    close_size = st["total_coin_size"] * fraction
    position_side = st["position"]
    pnl_usd = (price - st["avg_entry_price"]) * close_size if position_side == "long" else (st["avg_entry_price"] - price) * close_size
    exit_price_for_log = price

    if not cfg["dry_run"]:
        client = get_lighter_client(account_role(BOTS[symbol]["config"]))
        if client is None:
            debug_log(f"⚠️ [{symbol}] Kein Lighter-Client - Teil-Exit übersprungen")
            return False
        precision = get_precision(symbol)
        base_amount = int(round(close_size * precision))
        min_base = get_min_base_amount(symbol)
        if base_amount * (1 / precision) < min_base:
            debug_log(f"⚠️ [{symbol}] Teil-Exit-Größe unter Mindestgröße - übersprungen")
            await _safe_close_client(client)
            return False
        is_ask = position_side == "long"

        pos_before = await get_account_position_from_exchange(client, market_index, retries=1, delay=0)
        realized_pnl_before = float(pos_before.realized_pnl) if pos_before is not None and pos_before.realized_pnl is not None else None

        tx, tx_hash, err = await place_market_order(client, market_index, symbol, is_ask, base_amount, price, reduce_only=True)
        if err:
            await _safe_close_client(client)
            debug_log(f"⚠️ [{symbol}] Teil-Exit-Order fehlgeschlagen", {"error": str(err)})
            return False

        # Siehe _execute_exit_locked fuer die ausfuehrliche Begruendung: nicht nur pruefen,
        # ob EINE Antwort da ist, sondern ob sich realized_pnl tatsaechlich veraendert hat -
        # sonst wird bei noch nicht durchgebuchtem PnL faelschlich real_pnl_usd=0 verwendet.
        real_pnl_usd = None
        if realized_pnl_before is not None:
            extra_attempts = 0
            while real_pnl_usd is None and extra_attempts < 8:
                pos_after = await get_account_position_from_exchange(client, market_index, retries=1, delay=0)
                if pos_after is not None and pos_after.realized_pnl is not None:
                    try:
                        parsed = float(pos_after.realized_pnl)
                        if abs(parsed - realized_pnl_before) > 1e-9:
                            real_pnl_usd = parsed - realized_pnl_before
                    except (TypeError, ValueError):
                        pass
                if real_pnl_usd is None:
                    await asyncio.sleep(0.6)
                extra_attempts += 1
        await _safe_close_client(client)
        if real_pnl_usd is not None:
            if abs(real_pnl_usd - pnl_usd) > 0.01:
                debug_log(f"🎯 [{symbol}] Echter realisierter Teil-PnL von der Börse: ${round(real_pnl_usd,3)} (Schätzung war ${round(pnl_usd,3)})")
            pnl_usd = real_pnl_usd
            if close_size > 0:
                exit_price_for_log = round(st["avg_entry_price"] + (pnl_usd / close_size if position_side == "long" else -pnl_usd / close_size), 4)
        else:
            debug_log(f"⚠️ [{symbol}] Konnte echten Teil-PnL nicht bestätigen (realized_pnl änderte sich nicht rechtzeitig) - verwende Schätzung basierend auf Zielpreis {price}")

    st["stats"]["total_pnl_usd"] += pnl_usd
    st["trade_log"].append({
        "side": position_side, "avg_entry": round(st["avg_entry_price"], 2), "exit": exit_price_for_log,
        "entries": st["entry_count"], "pnl_usd": round(pnl_usd, 3),
        "opened_at": st.get("position_opened_at"), "closed_at": now_local().isoformat(),
        "reason": reason, "partial": True, "fraction": fraction,
    })

    st["total_coin_size"] -= close_size
    if not cfg["dry_run"]:
        # Grundlage fuer den Abgleich nachziehen: dieser Teil-PnL ist oben schon verbucht, er darf
        # spaeter nicht ein zweites Mal in der Differenz landen. Ist der echte Teil-PnL unbekannt,
        # wird die Grundlage geleert - dann rechnet der Abgleich lieber mit einer Schaetzung als
        # mit einer Zahl, die den Teil-Exit doppelt zaehlt.
        st["exchange_realized_pnl"] = (realized_pnl_before + real_pnl_usd) \
            if (realized_pnl_before is not None and real_pnl_usd is not None) else None
    debug_log(f"✂️ [{symbol}] Teil-Exit ({reason}): {position_side.upper()} {round(fraction*100)}% @ {exit_price_for_log} | PnL ${round(pnl_usd,3)} | Rest {round(st['total_coin_size'],6)}")
    await save_bot_state()
    return True


async def execute_exit(symbol, price, reason):
    async with _get_symbol_lock(symbol):
        return await _execute_exit_locked(symbol, price, reason)


async def _execute_exit_locked(symbol, price, reason):
    b = BOTS[symbol]
    st, cfg = b["state"], b["config"]
    market_index = MARKET_INDICES[symbol]
    debug_log(f"🚪 [{symbol}] Exit ({reason}) startet @ {price} - Konto {account_role(cfg) or 'main'}, dry_run={cfg.get('dry_run')}")

    # Erneut pruefen, NACHDEM der Lock da ist: ein zweiter Klick auf "Schliessen" (oder ein Signal, das gleichzeitig
    # ausloest) kommt sonst an der Vorab-Pruefung vorbei, obwohl die erste Anfrage die Position inzwischen geschlossen hat.
    if st["position"] is None or not st.get("avg_entry_price") or not st.get("total_coin_size"):
        debug_log(f"ℹ️ [{symbol}] Exit ({reason}) übersprungen - keine offene Position mehr (wurde gerade schon geschlossen)")
        return False

    pnl_usd = (price - st["avg_entry_price"]) * st["total_coin_size"] if st["position"] == "long" else (st["avg_entry_price"] - price) * st["total_coin_size"]
    closing_side = st["position"]
    exit_price_for_log = price

    if not cfg["dry_run"]:
        client = get_lighter_client(account_role(BOTS[symbol]["config"]))
        if client is None:
            debug_log(f"⚠️ [{symbol}] Kein Lighter-Client - Exit übersprungen (Position bleibt offen!)")
            return False
        precision = get_precision(symbol)
        base_amount = int(round(st["total_coin_size"] * precision))
        is_ask = st["position"] == "long"

        # realized_pnl VOR dem Exit merken, um danach den ECHTEN PnL-Zuwachs zu bestimmen (siehe
        # unten) - schlaegt das fehl, wird still auf die theoretische Schaetzung zurueckgefallen.
        pos_before = await get_account_position_from_exchange(client, market_index, retries=1, delay=0)
        realized_pnl_before = float(pos_before.realized_pnl) if pos_before is not None and pos_before.realized_pnl is not None else None

        tx, tx_hash, err = await place_market_order(client, market_index, symbol, is_ask, base_amount, price, reduce_only=True)
        if err:
            await _safe_close_client(client)
            debug_log(f"⚠️ [{symbol}] Exit-Order fehlgeschlagen - Position bleibt offen!", {"error": str(err)})
            return False

        # Der tatsaechliche Fuellpreis einer Market-Order (und damit der echte PnL) kann vom
        # theoretischen Zielpreis abweichen (Slippage, Latenz, schnelle Kursbewegung) - deshalb
        # hier den ECHTEN realisierten PnL direkt von der Boerse abfragen (Differenz von
        # realized_pnl vor/nach dem Exit) statt blind mit dem Zielpreis zu rechnen.
        #
        # GLEICHER BUG-TYP wie beim Einstieg (siehe _execute_entry_locked), hier aber
        # konsequent statt sporadisch aufgetreten: 'pos_after is not None and
        # pos_after.realized_pnl is not None' prueft nur, ob ueberhaupt EINE Antwort da ist -
        # nicht, ob sie sich von der VOR dem Exit gemerkten Zahl tatsaechlich unterscheidet.
        # Wenn die Verbuchung des realisierten PnL auf der Boerse noch nicht durch war, kam
        # dieselbe (unveraenderte) Zahl zurueck -> real_pnl_usd wurde IMMER 0 -> exit_price_for_log
        # wurde IMMER exakt gleich avg_entry_price gesetzt (live beobachtet: jeder einzelne
        # Live-Exit zeigte Entry==Exit, PnL $0). Fix: explizit auf eine ECHTE AENDERUNG warten,
        # mit mehreren Versuchen - erst wenn das dauerhaft ausbleibt, auf die theoretische
        # Schaetzung (Zielpreis) zurueckfallen, NIE auf eine unveraenderte alte Zahl.
        real_pnl_usd = None
        if realized_pnl_before is not None:
            extra_attempts = 0
            while real_pnl_usd is None and extra_attempts < 8:
                pos_after = await get_account_position_from_exchange(client, market_index, retries=1, delay=0)
                if pos_after is not None and pos_after.realized_pnl is not None:
                    try:
                        parsed = float(pos_after.realized_pnl)
                        if abs(parsed - realized_pnl_before) > 1e-9:
                            real_pnl_usd = parsed - realized_pnl_before
                    except (TypeError, ValueError):
                        pass
                if real_pnl_usd is None:
                    await asyncio.sleep(0.6)
                extra_attempts += 1
        await _safe_close_client(client)
        if real_pnl_usd is not None:
            if abs(real_pnl_usd - pnl_usd) > 0.01:
                debug_log(f"🎯 [{symbol}] Echter realisierter PnL von der Börse: ${round(real_pnl_usd,3)} (Schätzung war ${round(pnl_usd,3)})")
            pnl_usd = real_pnl_usd
            # Nur fuer die Anzeige im Trade-Log: echten Exit-Preis aus dem echten PnL zurueckrechnen.
            if st["total_coin_size"] > 0:
                exit_price_for_log = round(st["avg_entry_price"] + (pnl_usd / st["total_coin_size"] if closing_side == "long" else -pnl_usd / st["total_coin_size"]), 4)
        else:
            debug_log(f"⚠️ [{symbol}] Konnte echten PnL nicht bestätigen (realized_pnl änderte sich nicht rechtzeitig) - verwende Schätzung basierend auf Zielpreis {price}")

    stats = st["stats"]
    stats["trades"] += 1
    stats["total_pnl_usd"] += pnl_usd
    stats["wins" if pnl_usd > 0 else "losses"] += 1
    st["trade_log"].append({
        "side": st["position"], "avg_entry": round(st["avg_entry_price"], 2), "exit": exit_price_for_log,
        "entries": st["entry_count"], "pnl_usd": round(pnl_usd, 3),
        "opened_at": st.get("position_opened_at"), "closed_at": now_local().isoformat(), "reason": reason,
    })

    debug_log(f"🏁 [{symbol}] Position geschlossen ({reason}): {st['position'].upper()} Ø{round(st['avg_entry_price'],2)} -> {exit_price_for_log} | PnL ${round(pnl_usd,3)}")

    st["position"] = None
    st["avg_entry_price"] = None
    st["total_coin_size"] = 0.0
    st["entry_count"] = 0
    st["anchor_price"] = exit_price_for_log
    st["exchange_realized_pnl"] = None
    st["position_opened_at"] = None
    st["last_entry_price"] = None
    st["g2_trigger_armed"] = True  # ungenutzt, siehe g2_levels - bleibt fuer Abwaertskompatibilitaet
    st["g2_levels"] = None  # Grid 2 Revisit-Modus: fuer den naechsten Zyklus alle Level zuruecksetzen
    st["current_position_entries"] = []  # Tabelle "Laufende Nachkäufe" - neuer Zyklus, alte Eintraege weg
    await save_bot_state()

    if cfg.get("auto_reverse", True) and cfg["bot_active"] and cfg["entry_mode"] == "grid":
        opposite = "short" if closing_side == "long" else "long"
        direction_mode = cfg.get("grid_direction_mode", "both")
        if direction_mode == "both" or (direction_mode == "long_only" and opposite == "long") or (direction_mode == "short_only" and opposite == "short"):
            await _execute_entry_locked(symbol, opposite, exit_price_for_log, is_add_on=False)
        # sonst (Richtung erlaubt die Gegenrichtung nicht): bleibt flach, wartet auf das naechste
        # Grid-Level in der erlaubten Richtung (siehe on_price_update)
    elif cfg.get("g2_auto_reverse", True) and cfg["bot_active"] and cfg["entry_mode"] == "grid_v2":
        opposite = "short" if closing_side == "long" else "long"
        direction_mode = cfg.get("g2_direction_mode", "both")
        if direction_mode == "both" or (direction_mode == "long_only" and opposite == "long") or (direction_mode == "short_only" and opposite == "short"):
            await _execute_entry_locked(symbol, opposite, exit_price_for_log, is_add_on=False)



DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="de">
<head>
<meta charset="UTF-8"><title>Grid-Bot Dashboard</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="preconnect" href="https://fonts.googleapis.com"><link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<script src="https://unpkg.com/lightweight-charts@4.2.0/dist/lightweight-charts.standalone.production.js"></script>
<style>
  :root {
    --bg: #07080b;
    --panel: #14171d;
    --panel-border: #242932;
    --accent: #3b82f6;
    --accent2: #3b82f6;
    --text: #e9ecf1;
    --text-dim: #7d8696;
    --green: #1fcf6e;
    --red: #f0354b;
    --yellow: #f5b83d;
  }
  * { box-sizing: border-box; }
  body {
    font-family: 'Inter', -apple-system, "Segoe UI", sans-serif;
    background: var(--bg);
    color: var(--text);
    margin: 0;
    padding: 0 0 40px 0;
    min-height: 100vh;
  }
  .value, td, input, .mono { font-variant-numeric: tabular-nums; }
  .value, input[type=number] { font-family: 'JetBrains Mono', monospace; }
  .topbar {
    display: flex; align-items: center; justify-content: space-between;
    padding: 14px 24px; background: rgba(7,8,11,0.9); backdrop-filter: blur(8px);
    border-bottom: 1px solid var(--panel-border); margin-bottom: 24px; flex-wrap: wrap; gap: 12px;
  }
  .brand { display:flex; align-items:center; gap:10px; font-size:19px; font-weight:700; color:#fff; }
  .brand .dot { width:10px; height:10px; border-radius:50%; background:var(--green); box-shadow:0 0 12px rgba(31,207,110,.6); }
  .topbar-right { display:flex; align-items:center; gap:10px; flex-wrap: wrap; }
  select#symbol-select {
    font-size:14px; font-weight:600; padding:8px 16px; background:var(--panel); color:var(--text);
    border:1px solid var(--panel-border); border-radius:10px; cursor:pointer;
  }
  .container { padding: 0 24px; max-width:1600px; margin:0 auto; }
  h2.section-title { font-size: 11px; color: var(--text-dim); text-transform: uppercase; letter-spacing: 0.1em; margin: 28px 0 12px; font-weight: 600; }
  .grid { display:grid; grid-template-columns: repeat(auto-fit, minmax(190px,1fr)); gap:14px; margin-bottom:18px; }
  .card {
    background: linear-gradient(180deg,#171a21,#12151b); border: 1px solid var(--panel-border); border-radius: 16px;
    padding: 16px;
  }
  .card .label { font-size: 11px; color: var(--text-dim); text-transform: uppercase; letter-spacing: 0.04em; }
  .card .value { font-size: 22px; font-weight: 700; margin-top: 6px; color: #fff; }
  .green { color: var(--green) !important; } .red { color: var(--red) !important; } .yellow { color: var(--yellow) !important; }
  .badge { display:inline-block; padding:4px 14px; border-radius:20px; font-size:12px; font-weight:700; letter-spacing:0.03em; }
  .badge.dry { background:rgba(99,102,241,0.18); color:#a5b4fc; border:1px solid rgba(99,102,241,0.35); }
  .badge.live { background:rgba(240,82,107,0.15); color:#fca5b1; border:1px solid rgba(240,82,107,0.4); }
  .badge.active { background:rgba(34,197,94,0.15); color:#86efac; border:1px solid rgba(34,197,94,0.35); }
  .badge.paused { background:rgba(251,191,36,0.15); color:#fde68a; border:1px solid rgba(251,191,36,0.35); }
  .badge.pending { background:rgba(240,82,107,0.18); color:#fecdd3; border:1px solid rgba(240,82,107,0.55); animation: pendingPulse 1.6s ease-in-out infinite; }
  @keyframes pendingPulse { 0%,100% { box-shadow:0 0 0 0 rgba(240,82,107,0.45); } 50% { box-shadow:0 0 0 6px rgba(240,82,107,0); } }
  .start-banner { flex:1 1 100%; background:rgba(240,82,107,0.12); border:1px solid rgba(240,82,107,0.5); color:#fecdd3; border-radius:12px; padding:10px 16px; font-size:13px; line-height:1.5; }
  .coin-pill.pending { border-color:rgba(240,82,107,0.6); }
  .panel-card { background: linear-gradient(180deg,#171a21,#12151b); border: 1px solid var(--panel-border); border-radius: 16px; padding: 16px; margin-bottom: 16px; }
  .grid-stack-item-content { background: var(--panel); border: 1px solid var(--panel-border); border-radius: 14px; overflow: hidden; display: flex; flex-direction: column; }
  .widget-drag-handle { cursor: move; padding: 8px 12px; font-size: 12px; font-weight: 700; color: var(--text-dim); background: rgba(255,255,255,0.03); border-bottom: 1px solid var(--panel-border); user-select: none; display: flex; align-items: center; gap: 6px; flex-shrink: 0; }
  .widget-drag-handle::before { content: "⠿"; opacity: 0.5; }
  .widget-body { padding: 10px; overflow: auto; flex: 1; min-height: 0; }
  .widget-body .panel-card { margin-bottom: 0; border: none; padding: 0; box-shadow: none; border-radius: 0; background: transparent; }
  #btn-reset-layout { background: rgba(124,138,168,0.15); color: var(--text-dim); border: 1px solid var(--panel-border); border-radius: 8px; padding: 6px 12px; font-size: 12px; cursor: pointer; float: right; }
  form { display:grid; grid-template-columns: repeat(auto-fit, minmax(170px,1fr)); gap:14px; align-items:end; }
  label { display:block; font-size:11px; color: var(--text-dim); text-transform:uppercase; letter-spacing:0.03em; margin-bottom:6px; }
  input, select.cfg {
    width:100%; padding:9px 10px; background:#0d1015; border:1px solid var(--panel-border);
    border-radius:10px; color:var(--text); box-sizing:border-box; font-size:13px; color-scheme:dark;
  }
  input:focus, select.cfg:focus { outline:none; border-color: var(--accent); }
  button {
    padding:10px 18px; background:#1d2128; color:#e9ecf1; border:1px solid #2a303a; font-family:inherit;
    border-radius:12px; cursor:pointer; font-weight:700; font-size:13px; transition: transform 0.1s; min-height:40px;
  }
  button:hover { transform: translateY(-1px); filter: brightness(1.1); }
  button.stop { background:linear-gradient(180deg,#f2475b,#c42a40); color:#fff; border:0; }
  button.start { background:linear-gradient(180deg,#22d27a,#16a85a); color:#07080b; border:0; }
  button.danger { background:transparent; color:var(--red); border:1px solid var(--red); }
  button.neutral { background:#1d2128; }
  .chart-head { display:flex; gap:8px; align-items:center; flex-wrap:wrap; margin-bottom:10px; }
  .ov-box { margin:0 0 8px; font-size:12px; color:var(--text-dim); }
  .ov-box summary { cursor:pointer; padding:4px 0; }
  #ov-list { display:flex; flex-wrap:wrap; gap:8px 14px; padding:8px 0; }
  #ov-list label { display:flex; align-items:center; gap:6px; margin:0; text-transform:none; letter-spacing:0; font-size:12px; color:var(--text); }
  #ov-list input[type=color] { width:28px; height:22px; padding:0; border:0; background:none; }
  #ov-list input[type=checkbox] { width:auto; }
  .chart-info { font-size:12px; color:var(--text-dim); font-family:'JetBrains Mono',monospace; }
  button.pill { padding:0 14px; min-height:36px; border-radius:20px; background:#0d1015; color:var(--text-dim); border:1px solid #2a303a; font-size:12px; }
  button.pill.on { background:rgba(31,207,110,.12); border-color:var(--green); color:#fff; }
  select.pill-select { width:auto; min-height:36px; padding:0 12px; border-radius:20px; background:#0d1015; color:var(--text); border:1px solid #2a303a; font-size:12px; font-weight:600; }
  table { width:100%; border-collapse:collapse; font-size:13px; margin-top:6px; }
  #wac-price canvas, #wac-wt canvas { background:transparent; border:0; border-radius:0; padding:0; box-shadow:none; }
  #wac-price table, #wac-wt table { width:auto; margin:0; font-size:inherit; }
  #wac-price td, #wac-wt td, #wac-price tr:hover td, #wac-wt tr:hover td { padding:0; border:0; background:transparent; }
  th.sortable { cursor:pointer; user-select:none; }
  th.sortable:hover { color:var(--accent); }
  th, td { text-align:left; padding:9px 10px; border-bottom:1px solid var(--panel-border); }
  th { color: var(--text-dim); font-weight:600; font-size:11px; text-transform:uppercase; letter-spacing:0.03em; }
  tr:hover td { background: rgba(255,255,255,0.03); }
  .warn { background:rgba(240,82,107,0.12); border:1px solid rgba(240,82,107,0.35); color:#fca5b1; padding:10px 14px; border-radius:10px; font-size:13px; margin-top:10px; display:none; }
  canvas { background: var(--panel); border: 1px solid var(--panel-border); border-radius: 16px; padding: 14px; }
  .coin-overview { display:flex; gap:8px; flex-wrap:wrap; margin-bottom:18px; }
  .coin-pill { background: var(--panel); border:1px solid var(--panel-border); border-radius:20px; padding:6px 16px; font-size:13px; cursor:pointer; transition: border-color 0.15s; }
  .coin-pill:hover { border-color: rgba(96,165,250,0.4); }
  .coin-pill.selected { border-color: var(--green); background: rgba(31,207,110,0.1); }
  @media (max-width:760px){ .container{padding:0 12px;} .topbar{padding:10px 12px;} .panel-card{padding:12px;border-radius:14px;} #wac-price{height:320px !important;} form{grid-template-columns:repeat(auto-fit,minmax(140px,1fr));} }

  /* ===== Glassmorphism, warm & hell (Beige / Sand / Koralle) - nur Optik, keine Funktionsaenderung ===== */
  :root {
    --bg: #cdbba6;
    --panel: rgba(255,255,255,0.34);
    --panel-border: rgba(255,255,255,0.58);
    --text: #1e1913;
    --text-dim: #6d5f50;
    --accent: #e0663f;
    --accent2: #e0663f;
    --green: #17915a;
    --red: #d2354b;
    --yellow: #b9770e;
    --ink: #17130f;
    --glass-blur: blur(22px) saturate(140%);
    --glass-shadow: 0 10px 34px rgba(70,45,20,0.18), inset 0 1px 0 rgba(255,255,255,0.75);
  }
  html { background: var(--bg); }
  body {
    color: var(--text);
    background:
      radial-gradient(1200px 520px at 50% -14%, rgba(86,58,36,0.62), transparent 66%),
      radial-gradient(900px 640px at 22% 38%, rgba(255,246,232,0.75), transparent 64%),
      radial-gradient(800px 620px at 96% 22%, rgba(226,122,84,0.38), transparent 64%),
      radial-gradient(900px 640px at 6% 104%, rgba(238,208,160,0.70), transparent 64%),
      linear-gradient(180deg, #d9ccbb, #b9a48d);
    background-attachment: fixed;
  }
  .topbar {
    background: rgba(255,255,255,0.34); -webkit-backdrop-filter: var(--glass-blur); backdrop-filter: var(--glass-blur);
    border-bottom: 1px solid rgba(255,255,255,0.6); box-shadow: 0 6px 24px rgba(70,45,20,0.14);
    position: sticky; top: 0; z-index: 50;
  }
  .brand { color: var(--text); }
  .card, .panel-card, .grid-stack-item-content, canvas {
    background: linear-gradient(145deg, rgba(255,255,255,0.52), rgba(255,255,255,0.26));
    -webkit-backdrop-filter: var(--glass-blur); backdrop-filter: var(--glass-blur);
    border: 1px solid var(--panel-border); box-shadow: var(--glass-shadow);
  }
  .card, .panel-card { border-radius: 22px; }
  .grid-stack-item-content { border-radius: 20px; }
  .card .value { color: var(--text); }
  .widget-body .panel-card { background: transparent; border: none; box-shadow: none; -webkit-backdrop-filter: none; backdrop-filter: none; }
  .widget-drag-handle { background: rgba(255,255,255,0.30); border-bottom: 1px solid rgba(255,255,255,0.55); color: var(--text-dim); }
  #wac-price canvas, #wac-wt canvas { background: transparent; border: 0; box-shadow: none; -webkit-backdrop-filter: none; backdrop-filter: none; }
  .card:hover { border-color: rgba(255,255,255,0.9); }
  input, select.cfg, select#symbol-select, select.pill-select, button.pill {
    background: rgba(255,255,255,0.50); border: 1px solid rgba(90,65,40,0.20); color: var(--text); color-scheme: light;
    -webkit-backdrop-filter: blur(8px); backdrop-filter: blur(8px);
  }
  input:focus, select.cfg:focus, select#symbol-select:focus { border-color: var(--accent); box-shadow: 0 0 0 3px rgba(224,102,63,0.22); }
  button, button.neutral, #btn-reset-layout {
    background: rgba(255,255,255,0.58); border: 1px solid rgba(255,255,255,0.80); color: var(--text);
    -webkit-backdrop-filter: blur(10px); backdrop-filter: blur(10px);
    box-shadow: 0 2px 8px rgba(70,45,20,0.12), inset 0 1px 0 rgba(255,255,255,0.8);
    transition: transform .12s, background .15s, border-color .15s;
  }
  button:hover { background: rgba(255,255,255,0.85); filter: none; }
  button.start { background: linear-gradient(180deg, #2bb673, #17915a); color: #fff; border: 1px solid rgba(255,255,255,0.45); }
  button.stop  { background: linear-gradient(180deg, #ea6a55, #c93a3a); color: #fff; border: 1px solid rgba(255,255,255,0.40); }
  button.danger { background: rgba(210,53,75,0.10); color: #b4213a; border: 1px solid rgba(210,53,75,0.55); }
  #btn-reverse { color: #2d4f9c !important; border-color: rgba(59,100,200,0.55) !important; }
  button.pill { background: rgba(255,255,255,0.50); color: var(--text-dim); }
  button.pill.on, .coin-pill.selected { background: var(--ink); border-color: var(--ink); color: #fff; box-shadow: 0 4px 14px rgba(23,19,15,0.30); }
  .coin-pill { background: rgba(255,255,255,0.45); border: 1px solid rgba(255,255,255,0.75); color: var(--text);
    -webkit-backdrop-filter: blur(10px); backdrop-filter: blur(10px); }
  .coin-pill:hover { border-color: var(--accent); background: rgba(255,255,255,0.75); }
  th, td { border-bottom: 1px solid rgba(90,65,40,0.13); }
  tr:hover td { background: rgba(255,255,255,0.40); }
  .badge { -webkit-backdrop-filter: blur(6px); backdrop-filter: blur(6px); }
  .badge.dry { color: #4540b0; }
  .badge.live { color: #b4213a; }
  .badge.active { color: #0f7440; }
  .badge.paused { color: #8a5a06; }
  .badge.pending { color: #a81f38; }
  .warn, .start-banner { color: #a81f38; -webkit-backdrop-filter: blur(10px); backdrop-filter: blur(10px); }
  a[style*="93c5fd"] { color: #9a4a28 !important; }
  .brand .dot { box-shadow: 0 0 12px rgba(23,145,90,.55); }
  /* eigene Dialoge + Hinweis-Meldung (uiConfirm / showToast) */
  .ui-ov { position:fixed; inset:0; background:rgba(50,34,20,.32); -webkit-backdrop-filter: blur(6px); backdrop-filter: blur(6px); z-index:99999; display:flex; align-items:center; justify-content:center; padding:16px; }
  .ui-box { background: linear-gradient(145deg, rgba(255,255,255,0.80), rgba(255,255,255,0.55)); -webkit-backdrop-filter: blur(26px) saturate(150%); backdrop-filter: blur(26px) saturate(150%);
    color: var(--text); border:1px solid rgba(255,255,255,0.85); border-radius:22px; max-width:480px; width:100%; padding:22px; font:14px/1.5 'Inter',system-ui,sans-serif; box-shadow:0 24px 64px rgba(60,38,18,.35), inset 0 1px 0 rgba(255,255,255,.9); }
  .ui-toast { position:fixed; bottom:20px; right:20px; background: rgba(23,19,15,0.86); -webkit-backdrop-filter: blur(14px); backdrop-filter: blur(14px);
    color:#fff; padding:10px 18px; border-radius:999px; box-shadow:0 8px 28px rgba(40,25,10,.35); z-index:9999; font-size:14px; transition:opacity .3s; }
  /* Geraete ohne Weichzeichner: deckende helle Flaechen als Ersatz */
  @supports not ((backdrop-filter: blur(1px)) or (-webkit-backdrop-filter: blur(1px))) {
    .card, .panel-card, .grid-stack-item-content, .topbar, .ui-box, canvas { background: #efe6da; }
  }
  @media (prefers-reduced-transparency: reduce) {
    .card, .panel-card, .grid-stack-item-content, .topbar, .ui-box, canvas, button, input, select { -webkit-backdrop-filter: none !important; backdrop-filter: none !important; background-color: #efe6da; }
  }
</style>
</head>
<body>
<div class="topbar">
  <div class="brand"><span class="dot"></span>⚡ GridBot <select id="symbol-select"></select><span style="font:11px ui-monospace,monospace;opacity:.55;margin-left:8px;" data-v="b" title="Stand der Oberflaeche - hilft beim Pruefen, ob ein Deploy angekommen ist">v19.14</span></div>
  <div class="topbar-right">
    <a href="/screener" style="color:#93c5fd; text-decoration:none; font-size:13px; margin-right:14px;">🔍 Coin Screener →</a><a href="/vwap-scanner" style="color:#93c5fd; text-decoration:none; font-size:13px; margin-right:14px;">📊 VWAP-Scanner →</a><a href="/scalp" style="color:#93c5fd; text-decoration:none; font-size:13px; margin-right:14px;">⚡ Scalp →</a><span id="mode-badge"></span><span id="active-badge"></span>
  </div>
</div>
<div class="container">

<div class="coin-overview" id="coin-overview"></div>

<div class="panel-card" id="main-chart-card" style="margin-top:8px;">
  <div class="chart-head">
    <button type="button" id="wac-tab-live" class="pill on">🔴 Live</button>
    <button type="button" id="wac-tab-bt" class="pill">📊 Backtest-Trades</button>
    <select id="wac-tf" class="pill-select" title="Zeitrahmen">
      <option value="">TF: Strategie</option><option value="5s">5s</option><option value="10s">10s</option><option value="15s">15s</option><option value="30s">30s</option><option value="45s">45s</option><option value="1m">1m</option><option value="2m">2m</option><option value="3m">3m</option><option value="4m">4m</option><option value="5m">5m</option><option value="6m">6m</option><option value="7m">7m</option><option value="8m">8m</option><option value="9m">9m</option><option value="10m">10m</option><option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option><option value="4h">4h</option><option value="1d">1d</option>
    </select>
    <button type="button" id="wac-center" class="pill" title="Aktuelle Kerze in die Mitte des Charts setzen">🎯 Mitte</button>
    <button type="button" id="wac-fit" class="pill" title="Gesamten Verlauf einpassen">⤢ Alles</button>
    <button type="button" id="wac-tvbtn" class="pill" title="Original-TradingView-Chart zum bequemen Scrollen/Zoomen (ohne Bot-Boxen/Signale)">📈 TradingView</button>
    <span id="wac-info" class="chart-info"></span>
  </div>
  <details id="ov-box" class="ov-box"><summary>📐 Linien &amp; Farben</summary><div id="ov-list"></div></details>
  <div id="wac-tv" style="display:none; height:620px;"></div>
  <div id="wac-price" style="height:420px;"></div>
  <div id="wac-wtbox" style="display:none;">
    <div style="font-size:12px; color:var(--text-dim); margin:8px 0 4px;">WaveTrend (Welle blau, Signallinie gelb) – gestrichelt: Levels</div>
    <div id="wac-wt" style="height:180px;"></div>
  </div>
  <div id="wac-trend" style="display:none; gap:8px; flex-wrap:wrap; align-items:center; margin-top:10px; font-size:12px;"></div>
  <div style="font-size:12px; color:var(--text-dim); margin-top:6px;" id="wac-legend">Kleine Pfeile = Signale · gelbe Pfeile „Einstieg“ = echte Einstiege des Bots, Kreise = Ausstiege mit PnL · Linien = Position / SL / Grid-Level · Backtest: ▲/▼ Einstieg, ● Ausstieg mit PnL – Klick auf Trade in der Tabelle zoomt hin.</div>
</div>

<div id="scalp-trend" style="display:none; gap:8px; flex-wrap:wrap; align-items:center; margin:10px 0; font-size:12px;"></div>

<details id="zone-settings" open style="margin-top:8px;">
<summary style="cursor:pointer; font-size:18px; font-weight:700; padding:10px 0; color:var(--text);">⚙️ Steuerung &amp; Einstellungen (aufklappen/einklappen)</summary>

<div style="margin-bottom:20px;">
  <button id="btn-start" class="start">▶️ Start</button>
  <button id="btn-stop" class="stop">⏸️ Stop</button>
  <button id="btn-close" class="danger">✖️ Position jetzt schließen</button>
  <button id="btn-reverse" class="neutral" style="border-color:#3b82f6;color:#9db8ff;" title="Position mit einer einzigen Order in die Gegenrichtung drehen (gleiche Größe)">⇄ Reverse (Long ↔ Short)</button>
  <button id="btn-reset" class="neutral">🔄 Reset (Statistik)</button>
</div>

<h2 class="section-title">Übersicht</h2>
<div class="grid" id="status-grid"></div>

<h2 class="section-title">Einstellungen (nur für den ausgewählten Coin)</h2>
<div class="panel-card">
<form id="config-form" novalidate>
  <div><label>Margin (USDC)</label><input type="number" step="any" id="margin"></div>

  <div><label>Hebel</label><input type="number" step="1" id="leverage"></div>
  <div><label>Konto (für Signal-Strategien; das Grid hat seine eigene Einstellung)</label>
    <select class="cfg" id="trade_account"><option value="main">Hauptkonto</option><option value="sub">Unterkonto (GRID_ACCOUNT_INDEX / GRID_PRIVATE_KEY aus Render)</option></select>
  </div>
  <div><label>Strategie</label>
    <select class="cfg" id="entry_mode">
      <option value="grid">Neutrales Grid (Ø-Einstieg/Nachkauf/TP)</option>
      <option value="grid_v2">Grid 2 (wie Grid, optional wiederkehrende Nachkauf-Level + Verdopplung)</option>
      <option value="grid_scalp">Grid-Scalp (Maker-Only, Post-Only-Quotes, TP in $, Notausstieg)</option>
      <option value="grid_classic">Grid-Bot (klassisch: festes Preisgitter, Stufengewinn, läuft nach Deploy weiter)</option>
      <option value="mm_snipe">MM Snipe (Market-Maker, Post-Only-Quotes + Binance-Snipe-Schutz, Kill-Switches)</option>
      <option value="scalp_vwap_obv_rsi">Scalp VWAP OBV RSI (Mean-Reversion, VWAP-Bänder + OBV RSI, TP1/TP2)</option>
      <option value="liquidity_waves">Liquidity Waves (Sweep-Level Buyers%/Sellers%, Kontra-Einstieg, TP1/TP2, $-SL)</option>
      <option value="wellenanker">Wellenanker (WaveTrend-Punkte, Nachkauf, TP Gegentrade/Überlauf/Fest, $-SL)</option>
      <option value="ab_breakout">Al-Shatri Breakout (Range-Ausbruch + EMA-Trend + RSI, Presets, Ausstieg wählbar: Wechsel bei Gegen-Signal + $-SL oder Original-Plan mit ATR-SL + TP1/TP2/TP3)</option>
      <option value="mtf_spread">Wellenanker MTF Spread Trend (9 Zeitebenen in 3 Blöcken, Trend % dreht aus Buy/Sell-Level, Filter + fester $-SL/TP)</option>
      <option value="pure_momentum">Pure Momentum Oscillator (Signal bei jedem Farbwechsel grün/rot, Wechsel-System, ATR-SL/TP)</option>
      <option value="sar_ema">SAR + EMA Wechsel (Parabolic SAR + EMA10, Signal in den ersten N Kerzen eines neuen SAR-Trends, Wechsel Long ↔ Short, Ende beim SAR-Kippen)</option>
      <option value="dollar701">Dollar701 SuperTrend (Buy/Sell bei jedem SuperTrend-Wechsel, Sensitivity 2 Nachkommastellen, fester $-SL/-TP, Monte-Carlo-Test)</option>
      <option value="zero_lag">Zero Lag Trend (Zero-Lag-EMA mit Band, Trendzustand + Einstiegspfeile, TP1/TP2, Monte-Carlo)</option>
      <option value="gold_scalper">Gold Scalper (RSI-Banker-Kreuzung + Ausbruch über Hoch/Tief der letzten 4h-Kerze, Ausstieg über ATR-Bänder)</option>
      <option value="wt_div">WT-Divergenz (WaveTrend-Divergenzen als Einstieg, Welle wie im Wellenanker, wählbarer Ausstieg, optional $-SL/-TP, Monte-Carlo-Test)</option>
      <option value="pivot_reversal">Pivot Reversal (BUY/SELL-Wechsel bei Ausbruch über das letzte Pivot-Hoch/-Tief, Heikin-Ashi/Renko wählbar, SL/TP, Teil-TPs, Break-Even)</option>
      <option value="auction_trend">Auction Range Migration Trend (schneller LONG/SHORT-Wechsel bei Trendwechsel, Flip in einer Order, SL/TP, Teil-TPs)</option>
      <option value="green_block">Green Block EMA (EMA kreuzt die Linie eines grünen Blocks → BUY/SELL-Wechsel, SL, Break-Even, Teil-TPs)</option>
      <option value="green_grid">Green Block Grid (Kauf bei Berührung einer Zone, Nachkäufe an weiteren Zonen, alles verkaufen erst an einer Zone UND im Plus)</option>
      <option value="ema_angle">EMA Winkel (Steigungswinkel der EMA in ATR kreuzt ±Schwelle, z.B. 75°)</option>
      <option value="hoss_kombi">Hoss Kombi (EMA-Winkel-Signal, nur wenn vorher scharf: VWAP-Wolke + OBV-RSI + Wellenanker; TP1 = VWAP-Mittellinie, TP2 = Gegenband)</option>
      <option value="phenomenon">PHENOMENON V1 (RSI-Divergenz + Level-Kreuzung; Wechsel BUY↔SELL oder nur Signal mit SL/TP)</option>
      <option value="ema_target">EMA Target (Kreuzung zweier wählbarer EMAs = Buy/Sell, optional TP1 mit SL auf Einstieg)</option>
      <option value="tmo_scalper">TMO Scalper (True Momentum Oscillator auf 3 Zeitrahmen: jedes BUY kauft, erstes SELL dreht, ab X $ SL auf Einstieg)</option>
      <option value="recovery_zones">Strong Recovery Zones (Pivot-Zonen, Signal bei Sweep-Reclaim oder Rejection mit Score, ◆ bestätigte Holds; Gegensignal wechselt)</option>
      <option value="block_ema">Block EMA Staffel (EMA kreuzt grüne/gelbe Blocklinie, TP1–3 + End-TP bis zur nächsten grünen Zone, SL wandert mit)</option>
      <option value="mom_field">Momentum-Feld (BUY/SELL beim Nulldurchgang des Momentums, Hintergrund rot/grün, SL/TP, Teil-TPs)</option>
      <option value="lsob">LSOB (Sweep → Box → Ausbruch → Retest → Ablehnungskerze, TP 1:2, Break-Even bei halbem Ziel)</option>
      <option value="wae_ema">WAE-Zonen + EMA9 (WAE-Zone aus höherem Zeitrahmen, CALL/PUT bei Zone + EMA, wählbarer Ausstieg, optional $-SL/-TP)</option>
      <option value="punk_algo">Punk Algo (Range-Filter-Dreiecke ▲/▼ als Einstieg, Gegen-Dreieck = Flip, WaveTrend-X = Ausstieg, optional $-SL/-TP, Monte-Carlo-Test)</option>
      <option value="vwap_cross">EMA 9 + VWAP (Einstieg bei jeder Kreuzung EMA9 / VWAP, Quelle wählbar, SL hinter der vorletzten Kerze, TP Kreuzung/Fest/Gegentrade, Backtest)</option>
      <option value="rlm">Reaction Level Matrix (Swing-Level mit Score, Einstieg bei Ablehnung an Unterstützung/Widerstand, SL/TP1-TP3 mit Teilverkäufen, Gegen-Signal dreht)</option>
      <option value="trendfolge">Trendfolge (Marktstruktur-Trend: im Aufwärtstrend bei jeder roten Kerze kaufen, im Abwärtstrend bei jeder grünen shorten, fester $-TP, Trendwechsel = schließen)</option>
      <option value="ema_rsi">EMA + RSI (Smart Money Zone Tracker: Schluss über/unter EMA + RSI über/unter Mittellinie, Swing-SL, TP1/TP2/TP3 mit Teilverkäufen)</option>
    </select>
  </div>



  <div data-mode="ab_breakout" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📡 <b>Signal</b>: Kerzenschluss bricht über/unter das Hoch/Tief der letzten "Breakout-Kerzen" (ohne die aktuelle Kerze) aus, schnelle EMA über/unter langsamer EMA bestätigt den Trend, RSI muss die Schwelle erreichen, optional zusätzlich ein Volumen-Filter.
  </div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="flip" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    🔄 <b>Wechsel</b>: Immer im Markt - der erste Buy bleibt offen, bis das erste Sell kommt; das Sell schließt ihn und öffnet direkt einen Sell (und umgekehrt). Keine Targets. Optional ein <b>fester Dollar-SL</b> (Verlust der Position in $) - ohne SL ist das Risiko pro Position unbegrenzt. Optional <b>SL auf Einstieg</b>: sobald die Position den eingestellten Dollar-Betrag im Gewinn ist, wird der SL auf den Einstiegskurs gesetzt.
  </div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="plan" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    🎯 <b>Plan (wie Original-Skript)</b>: SL = ATR × Multiplikator, TP1/TP2/TP3 = Risiko × 1x/2x/3x (Werte je Preset; bei "Custom" frei einstellbar). Solange ein Plan läuft (bis SL oder TP3), wird kein neues Signal angenommen; ein Gegen-Signal schließt nichts.
  </div>
  <div data-mode="ab_breakout"><label>Preset</label>
    <select class="cfg" id="ab_preset">
      <option value="scalping">Scalping</option>
      <option value="intraday">Intraday</option>
      <option value="swing">Swing</option>
      <option value="custom">Custom (eigene Werte unten)</option>
    </select>
  </div>
  <div data-mode="ab_breakout"><label>Zeitrahmen</label>
    <select class="cfg" id="ab_resolution">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="ab_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>Breakout-Range (Kerzen)</label><input type="number" step="1" min="2" id="ab_lookback"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>Schnelle EMA</label><input type="number" step="1" min="1" id="ab_fast_len"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>Langsame EMA</label><input type="number" step="1" min="2" id="ab_slow_len"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>RSI-Periode</label><input type="number" step="1" min="2" id="ab_rsi_len"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>RSI-Schwelle (Long ab, Short = 100 minus diesem Wert)</label><input type="number" step="1" min="50" max="80" id="ab_rsi_gate"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>Volumen-Filter verlangen</label>
    <select class="cfg" id="ab_use_volume">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>Volumen vs. 20er-Durchschnitt (Vielfaches)</label><input type="number" step="0.1" min="0.1" id="ab_vol_mult"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom"><label>ATR-Periode</label><input type="number" step="1" min="1" id="ab_atr_len"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom" data-requires-also="ab_exit_mode=plan"><label>SL-Abstand (ATR-Multiplikator)</label><input type="number" step="0.1" min="0.1" id="ab_atr_mult"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom" data-requires-also="ab_exit_mode=plan"><label>Target 1 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="ab_r1"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom" data-requires-also="ab_exit_mode=plan"><label>Target 2 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="ab_r2"></div>
  <div data-mode="ab_breakout" data-requires="ab_preset" data-requires-value="custom" data-requires-also="ab_exit_mode=plan"><label>Target 3 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="ab_r3"></div>
  <div data-mode="ab_breakout"><label>Richtung</label>
    <select class="cfg" id="ab_direction_mode">
      <option value="both">Beide</option>
      <option value="long_only">Nur Long</option>
      <option value="short_only">Nur Short</option>
    </select>
  </div>
  <div data-mode="ab_breakout"><label>Ausstieg</label>
    <select class="cfg" id="ab_exit_mode">
      <option value="flip">Wechsel bei Gegen-Signal (+ optionaler fester $-SL)</option>
      <option value="plan">Plan wie Original-Skript (ATR-SL + TP1/TP2/TP3)</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="flip"><label>Stop-Loss (fester Dollar-Betrag)</label>
    <select class="cfg" id="ab_sl_enabled">
      <option value="true">An</option>
      <option value="false">Aus (Ausstieg nur per Gegen-Signal)</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_sl_enabled" data-requires-also="ab_exit_mode=flip"><label>SL-Betrag ($ Verlust der Position)</label><input type="number" step="0.1" min="0.1" id="ab_sl_manual_usd"></div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="flip"><label>SL auf Einstieg bei Gewinn (Break-Even)</label>
    <select class="cfg" id="ab_be_enabled">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_be_enabled" data-requires-also="ab_exit_mode=flip"><label>Gewinn-Schwelle ($ Gewinn der Position)</label><input type="number" step="0.1" min="0.1" id="ab_be_trigger_usd"></div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="plan"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="99" id="ab_tp1_close_pct"></div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="plan"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="99" id="ab_tp2_close_pct"></div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="plan"><label>SL auf Break-Even bei TP1</label>
    <select class="cfg" id="ab_sl_to_breakeven_on_tp1">
      <option value="false">Aus (SL bleibt unverändert)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_exit_mode" data-requires-value="plan"><label>SL auf TP1 bei TP2</label>
    <select class="cfg" id="ab_sl_to_tp1_on_tp2">
      <option value="false">Aus (SL bleibt unverändert)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="ab_sl_cooldown_seconds"></div>
  <div data-mode="ab_breakout"><label>Kerzenart für die Signalberechnung</label>
    <select class="cfg" id="ab_use_heikin_ashi">
      <option value="false">Normale Kerzen</option>
      <option value="true">Heikin Ashi (wie bei TradingView Chart-Typ-Umschaltung - glättet den Trend, Ein-/Ausstieg löst trotzdem am echten Kurs aus)</option>
    </select>
  </div>
  <div data-mode="ab_breakout"><label>SuperTrend-Trendfilter (höhere Zeiteinheit)</label>
    <select class="cfg" id="ab_trend_filter_enabled">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_trend_filter_enabled"><label>Trendfilter-Zeiteinheit</label>
    <select class="cfg" id="ab_trend_filter_resolution">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="ab_trend_filter_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="ab_breakout" data-requires="ab_trend_filter_enabled"><label>Trendfilter ATR-Periode</label><input type="number" step="1" min="1" id="ab_trend_filter_atr_period"></div>
  <div data-mode="ab_breakout" data-requires="ab_trend_filter_enabled"><label>Trendfilter Multiplikator</label><input type="number" step="0.1" min="0.1" id="ab_trend_filter_multiplier"></div>
  <div data-mode="ab_breakout" data-requires="ab_trend_filter_enabled" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    📈 Long-Einstiege nur, wenn der SuperTrend auf der Trendfilter-Zeiteinheit bullisch ist (Kurs über der Linie), Short-Einstiege nur bei bärischem SuperTrend. Wie bei [Hoss] VWAP+RSI+Hull+DI, hier ohne das dortige Wartefenster - ein Signal, das der Trendfilter im selben Moment nicht bestätigt, verfällt einfach.
  </div>
  <div data-mode="ab_breakout"><label>ASO-Sentiment-Filter</label>
    <select class="cfg" id="ab_aso_filter_enabled">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_aso_filter_enabled"><label>ASO-Periode</label><input type="number" step="1" min="1" id="ab_aso_filter_length"></div>
  <div data-mode="ab_breakout" data-requires="ab_aso_filter_enabled"><label>ASO-Berechnung</label>
    <select class="cfg" id="ab_aso_filter_mode">
      <option value="0">Mittel aus Intrabar+Gruppe</option>
      <option value="1">Nur Intrabar</option>
      <option value="2">Nur Gruppe</option>
    </select>
  </div>
  <div data-mode="ab_breakout" data-requires="ab_aso_filter_enabled"><label>Bestätigungs-Kerzen</label><input type="number" step="1" min="1" id="ab_aso_filter_confirm_bars"></div>
  <div data-mode="ab_breakout" data-requires="ab_aso_filter_enabled" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    🎭 Eigener Average-Sentiment-Oscillator-Filter (aus deinem Pine-Script): Long-Einstiege nur, wenn ASOBulls&gt;ASOBears auf derselben Zeiteinheit, Short nur umgekehrt. Bestätigungs-Kerzen &gt;1 verlangt, dass mehrere Kerzen hintereinander in dieselbe Richtung zeigen, bevor der Filter kippt.
  </div>

  <div data-mode="ema_rsi" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📡 <b>Signal</b>: Long, sobald der Kerzenschluss über der EMA liegt UND der RSI über der Mittellinie (Short umgekehrt) - nur auf der Flanke (Bedingung jetzt erfüllt, auf der Kerze davor nicht), nur auf geschlossenen Kerzen. <b>SL</b> = Tief (Long) bzw. Hoch (Short) der letzten N Kerzen vor der Signal-Kerze. <b>TP1/TP2/TP3</b> = Einstieg ± 1×/2×/3× Schritt. Es läuft immer nur <b>eine</b> Position je Coin; die Order-Block-/FVG-Zonen des Original-Indikators sind reine Dekoration und nicht enthalten.
  </div>
  <div data-mode="ema_rsi"><label>Zeitrahmen</label>
    <select class="cfg" id="er_resolution">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="er_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="ema_rsi"><label>EMA-Länge</label><input type="number" step="1" min="1" id="er_ema_len"></div>
  <div data-mode="ema_rsi"><label>RSI-Länge</label><input type="number" step="1" min="2" id="er_rsi_len"></div>
  <div data-mode="ema_rsi"><label>RSI-Mittellinie</label><input type="number" step="1" min="1" max="99" id="er_rsi_mid"></div>
  <div data-mode="ema_rsi"><label>Signale umkehren (Long &lt;-&gt; Short)</label>
    <select class="cfg" id="er_invert">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ema_rsi"><label>Richtung</label>
    <select class="cfg" id="er_direction_mode">
      <option value="both">Beide</option>
      <option value="long_only">Nur Long</option>
      <option value="short_only">Nur Short</option>
    </select>
  </div>
  <div data-mode="ema_rsi"><label>Ausstieg</label>
    <select class="cfg" id="er_exit_mode">
      <option value="plan">Plan (SL + TP1/TP2/TP3 mit Teilverkäufen, Gegen-Signal ignoriert)</option>
      <option value="flip">Wechsel (Gegen-Signal dreht die Position, Swing-SL bleibt aktiv, keine TPs)</option>
    </select>
  </div>
  <div data-mode="ema_rsi"><label>SL: Kerzen zurück (Tief/Hoch der letzten N vor dem Signal)</label><input type="number" step="1" min="1" id="er_sl_lookback"></div>
  <div data-mode="ema_rsi"><label>SL-Puffer (% vom Extrem)</label><input type="number" step="0.01" min="0" id="er_sl_buffer_pct"></div>
  <div data-mode="ema_rsi" data-requires="er_exit_mode" data-requires-value="plan"><label>TP-Schritt</label>
    <select class="cfg" id="er_tp_mode">
      <option value="atr">ATR-Vielfaches (passt sich dem Coin an)</option>
      <option value="fixed">Fester Preisabstand ($ je Coin-Kurs)</option>
    </select>
  </div>
  <div data-mode="ema_rsi" data-requires="er_tp_mode" data-requires-value="fixed" data-requires-also="er_exit_mode=plan"><label>Schritt: fester Preisabstand (z.B. 10 = Kurs ± 10 $)</label><input type="number" step="any" min="0" id="er_tp_step_usd"></div>
  <div data-mode="ema_rsi" data-requires="er_tp_mode" data-requires-value="atr" data-requires-also="er_exit_mode=plan"><label>Schritt: ATR-Multiplikator</label><input type="number" step="0.1" min="0.1" id="er_tp_step_atr_mult"></div>
  <div data-mode="ema_rsi" data-requires="er_tp_mode" data-requires-value="atr" data-requires-also="er_exit_mode=plan"><label>ATR-Periode</label><input type="number" step="1" min="1" id="er_atr_len"></div>
  <div data-mode="ema_rsi" data-requires="er_exit_mode" data-requires-value="plan"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="99" id="er_tp1_close_pct"></div>
  <div data-mode="ema_rsi" data-requires="er_exit_mode" data-requires-value="plan"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="99" id="er_tp2_close_pct"></div>
  <div data-mode="ema_rsi" data-requires="er_exit_mode" data-requires-value="plan"><label>SL auf Break-Even bei TP1</label>
    <select class="cfg" id="er_sl_to_breakeven_on_tp1">
      <option value="false">Aus (SL bleibt unverändert)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ema_rsi" data-requires="er_exit_mode" data-requires-value="plan"><label>SL auf TP1 bei TP2</label>
    <select class="cfg" id="er_sl_to_tp1_on_tp2">
      <option value="false">Aus (SL bleibt unverändert)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="ema_rsi"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="er_sl_cooldown_seconds"></div>

  <div data-mode="mtf_spread" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🌊 <b>Wellenanker MTF Spread Trend</b>: Je Zeitebene Spread % = (WT1−WT2)/„Spread = 100 %“, begrenzt auf ±100; je Block der Mittelwert, TREND % = Mittel der Blöcke (nur geschlossene Kerzen höherer Zeitebenen). <b>Long</b>, wenn der Trend % in den letzten N Kerzen ≤ Buy-Level war und jetzt wieder darüber liegt (Short spiegelbildlich); dazu Limit-/Acceleration-Filter und Richtungswechsel wie im Pine-Skript. Ausstieg: Gegen-Signal dreht (dazu fester $-SL/$-TP) oder Plan mit TP1/TP2/TP3.
  </div>
  <div data-mode="mtf_spread"><label>Basis-Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="mt_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="mt_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="mtf_spread"><label>Block 1 (Micro) aktiv</label>
    <select class="cfg" id="mt_use_b1"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Block 1 Zeitebenen (kommagetrennt, z.B. 1m,3m,5m)</label><input type="text" id="mt_block1"></div>
  <div data-mode="mtf_spread"><label>Block 2 (Medium) aktiv</label>
    <select class="cfg" id="mt_use_b2"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Block 2 Zeitebenen</label><input type="text" id="mt_block2"></div>
  <div data-mode="mtf_spread"><label>Block 3 (Macro) aktiv</label>
    <select class="cfg" id="mt_use_b3"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Block 3 Zeitebenen</label><input type="text" id="mt_block3"></div>
  <div data-mode="mtf_spread"><label>Kanal-Länge</label><input type="number" step="1" min="2" id="mt_n1"></div>
  <div data-mode="mtf_spread"><label>Durchschnitt-Länge</label><input type="number" step="1" min="2" id="mt_n2"></div>
  <div data-mode="mtf_spread"><label>Signallinie (SMA von WT1)</label><input type="number" step="1" min="1" id="mt_sig"></div>
  <div data-mode="mtf_spread"><label>Wellen-Skalierung</label><input type="number" step="0.05" min="0.5" id="mt_scale"></div>
  <div data-mode="mtf_spread"><label>Quelle der Welle</label>
    <select class="cfg" id="mt_src"><option value="close">close</option><option value="hlc3">hlc3</option><option value="ohlc4">ohlc4</option><option value="hl2">hl2</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Spread in Punkten = 100 %</label><input type="number" step="0.5" min="0.1" id="mt_spread_full"></div>
  <div data-mode="mtf_spread"><label>Signal</label>
    <select class="cfg" id="mt_signal_mode"><option value="zone">Zonen: Wechsel in grünen/roten Hintergrund</option><option value="cross">Dreh durch Buy-/Sell-Level</option></select>
  </div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="zone"><label>Bestätigung: neue Zone muss so viele Kerzen halten (1 = sofort)</label><input type="number" step="1" min="1" id="mt_confirm_bars"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="zone"><label>Schwelle Rot (Trend % darunter = rot = Short)</label><input type="number" step="1" id="mt_red_below"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="zone"><label>Schwelle Grün (Trend % darüber = grün = Long)</label><input type="number" step="1" id="mt_green_above"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="cross"><label>Buy-Level (Trend % dreht von darunter nach oben)</label><input type="number" step="1" id="mt_buy_level"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="cross"><label>Sell-Level (Trend % dreht von darüber nach unten)</label><input type="number" step="1" id="mt_sell_level"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="cross"><label>Lookback-Kerzen</label><input type="number" step="1" min="1" id="mt_lookback"></div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="cross"><label>Acceleration-Filter aktiv</label>
    <select class="cfg" id="mt_use_accel"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread" data-requires="mt_signal_mode" data-requires-value="cross"><label>Min. Acceleration-Stärke</label><input type="number" step="0.1" id="mt_accel"></div>
  <div data-mode="mtf_spread"><label>Richtungswechsel erzwingen (erst BUY, dann SELL)</label>
    <select class="cfg" id="mt_force_change"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Richtung</label>
    <select class="cfg" id="mt_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Ausstieg</label>
    <select class="cfg" id="mt_exit_mode"><option value="flip">Wechsel (Gegen-Signal dreht die Position, fester $-SL und $-TP optional)</option><option value="plan">Plan (fester $-SL + TP1/TP2/TP3 mit Teilverkäufen, Gegen-Signal ignoriert)</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Fester SL: Verlust der Position in $ (0 = kein SL, nur im Wechsel-Modus erlaubt)</label><input type="number" step="any" min="0" id="mt_sl_usd"></div>
  <div data-mode="mtf_spread"><label>Fester TP: Gewinn der Position in $ (0 = kein TP; im Plan-Modus = Schritt: TP1 = 1×, TP2 = 2×, TP3 = 3×)</label><input type="number" step="any" min="0" id="mt_tp_usd"></div>
  <div data-mode="mtf_spread" data-requires="mt_exit_mode" data-requires-value="plan"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="99" id="mt_tp1_close_pct"></div>
  <div data-mode="mtf_spread" data-requires="mt_exit_mode" data-requires-value="plan"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="99" id="mt_tp2_close_pct"></div>
  <div data-mode="mtf_spread" data-requires="mt_exit_mode" data-requires-value="plan"><label>SL auf Break-Even bei TP1</label>
    <select class="cfg" id="mt_sl_to_breakeven_on_tp1"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread" data-requires="mt_exit_mode" data-requires-value="plan"><label>SL auf TP1 bei TP2</label>
    <select class="cfg" id="mt_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select>
  </div>
  <div data-mode="mtf_spread"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="mt_sl_cooldown_seconds"></div>

  <div data-mode="pure_momentum" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🟢🔴 <b>Pure Momentum Oscillator</b>: Momentum = Änderung der geglätteten Linie geteilt durch den ATR. Über der Long-Schwelle werden die Kerzen <b>grün</b>, unter der Short-Schwelle <b>rot</b>, dazwischen bleibt die letzte Farbe. <b>Signal bei jedem Farbwechsel</b> (rot→grün = Long, grün→rot = Short) auf der geschlossenen Kerze. Ausstieg: Gegen-Signal (Farbwechsel) dreht die Position, dazu optional fester $-SL und fester $-TP.
  </div>
  <div data-mode="pure_momentum"><label>Basis-Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="pm_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="pm_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="pure_momentum"><label>Lookback</label><input type="number" step="1" min="2" id="pm_len"></div>
  <div data-mode="pure_momentum"><label>Long-Schwelle (Momentum darüber = grün = BUY)</label><input type="number" step="0.001" id="pm_long"></div>
  <div data-mode="pure_momentum"><label>Short-Schwelle (Momentum darunter = rot = SELL)</label><input type="number" step="0.001" id="pm_short"></div>
  <div data-mode="pure_momentum"><label>Richtung</label>
    <select class="cfg" id="pm_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="pure_momentum"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="pm_sl_usd"></div>
  <div data-mode="pure_momentum"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="pm_tp_usd"></div>
  <div data-mode="pure_momentum"><label>Trailing-Stop (Abstand in $ hinter dem besten Kurs, laeuft mit; 0 = aus)</label><input type="number" step="0.1" min="0" id="pm_trail_usd"></div>
  <div data-mode="pure_momentum"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="pm_sl_cooldown_seconds"></div>

  <div data-mode="sar_ema" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🟢🔴 <b>SAR + EMA Wechsel</b>: Der Parabolic SAR bestimmt den Trend (SAR unter dem Kurs = aufwärts). Nach jedem Kippen gilt ein Fenster von N Kerzen: das Signal ist die <b>erste Kerze, die über (Long) bzw. unter (Short) der EMA schließt</b>. Pro SAR-Trend höchstens ein Signal. <b>Wechsel</b>: ein Gegensignal schließt die Position und eröffnet sofort die Gegenrichtung. Option „Trade beenden, sobald der SAR gegen die Position dreht“ (wie im Original): dann wird geschlossen und es bleibt flach bis zum nächsten Signal. SL/TP sind optional (0 = aus).
  </div>
  <div data-mode="sar_ema"><label>Zeitebene (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="sa_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="sa_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="sar_ema"><label>SAR Start</label><input type="number" step="0.01" min="0.001" id="sa_start"></div>
  <div data-mode="sar_ema"><label>SAR Schritt</label><input type="number" step="0.01" min="0.001" id="sa_inc"></div>
  <div data-mode="sar_ema"><label>SAR Maximum</label><input type="number" step="0.01" min="0.001" id="sa_max"></div>
  <div data-mode="sar_ema"><label>EMA Länge</label><input type="number" step="1" min="1" id="sa_ema_len"></div>
  <div data-mode="sar_ema"><label>Signal erlaubt in den ersten N Kerzen eines neuen SAR-Trends</label><input type="number" step="1" min="1" id="sa_max_bars"></div>
  <div data-mode="sar_ema"><label>Richtung</label>
    <select class="cfg" id="sa_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="sar_ema"><label><input type="checkbox" id="sa_exit_on_flip" style="width:auto; vertical-align:middle;"> Ausstieg: SAR-Ende – Trade beenden, sobald der SAR gegen die Position dreht (wie im Original)</label></div>
  <div data-mode="sar_ema"><label><input type="checkbox" id="sa_be_on" style="width:auto; vertical-align:middle;"> Breakeven: Stop auf Einstiegskurs, sobald der Gewinn den Wert erreicht</label></div>
  <div data-mode="sar_ema"><label>Breakeven ab Gewinn ($ der Position)</label><input type="number" step="0.1" min="0" id="sa_be_usd"></div>
  <div data-mode="sar_ema"><label><input type="checkbox" id="sa_trail_on" style="width:auto; vertical-align:middle;"> Trailing-Stop: folgt dem besten Kurs im festen $-Abstand</label></div>
  <div data-mode="sar_ema"><label>Trailing startet ab Gewinn ($)</label><input type="number" step="0.1" min="0" id="sa_trail_start_usd"></div>
  <div data-mode="sar_ema"><label>Trailing-Abstand ($ der Position)</label><input type="number" step="0.1" min="0" id="sa_trail_usd"></div>
  <div data-mode="sar_ema"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="sa_sl_usd"></div>
  <div data-mode="sar_ema"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="sa_tp_usd"></div>

  <div data-mode="dollar701" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📈 <b>Dollar701 SuperTrend</b>: Buy/Sell-Signal des Dollar701-Indikators. SuperTrend auf hl2 mit ATR-Länge = (Sensitivity+1)×10 und Multiplikator = (Sensitivity+1)/2. <b>Signal bei jedem Trendwechsel</b> (rot→grün = Long, grün→rot = Short) auf der geschlossenen Kerze. Ausstieg: Gegen-Signal dreht die Position, dazu optional fester $-SL und fester $-TP. Unten im Backtest-Bereich: Monte-Carlo-Test über Sensitivity × SL × TP.
  </div>
  <div data-mode="dollar701"><label>Basis-Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="dv_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="dv_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="dollar701"><label>Sensitivity (1,00 - 15,00)</label><input type="number" step="0.01" min="1" max="15" id="dv_sens"></div>
  <div data-mode="dollar701"><label>Richtung</label>
    <select class="cfg" id="dv_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="dollar701"><label>Ausstieg</label>
    <select class="cfg" id="dv_exit_mode"><option value="sltp">SL / TP / Trailing</option><option value="reverse">Reverse (immer im Trade, Gegen-Signal dreht sofort in einer Order; SL/TP/Trail optional, 0 = aus)</option></select>
  </div>
  <div data-mode="dollar701"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="dv_sl_usd"></div>
  <div data-mode="dollar701"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="dv_tp_usd"></div>
  <div data-mode="dollar701"><label><input type="checkbox" id="dv_invert" style="width:auto; vertical-align:middle;"> Signale umdrehen: Short-Signal → Long, Long-Signal → Short</label></div>
  <div data-mode="dollar701"><label>Trailing-Stop (Abstand in $ hinter dem besten Kurs, laeuft mit; 0 = aus)</label><input type="number" step="0.1" min="0" id="dv_trail_usd"></div>
  <div data-mode="dollar701"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="dv_sl_cooldown_seconds"></div>

  <div data-mode="zero_lag" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    0️⃣ <b>Zero Lag Trend</b> (Nachbau von AlgoAlpha): Die <b>Zero-Lag-Linie</b> ist eine EMA, der die halbe Länge an Verzögerung vorweggenommen wird. Darum liegt ein <b>Band</b> aus dem höchsten ATR der letzten drei Längen mal Faktor.
    Der <b>Trend</b> kippt auf <b>auf</b>, wenn ein Schlusskurs das obere Band durchbricht, und auf <b>ab</b> beim unteren Band – dazwischen bleibt er stehen.
    <b>Einstieg</b>: entweder beim Durchkreuzen der Linie, während der Trend schon passt (die kleinen Pfeile im Original), oder direkt beim Kippen des Trends.
    <b>ADX-Filter</b> (optional): Einstiege und Wechsel nur, wenn der ADX auf der Signalkerze über der Schwelle liegt – auf Wunsch zusätzlich mit passender +DI/−DI-Richtung. Ausstiege, SL und TP laufen immer, egal was der ADX sagt.
    <b>Breakeven und Trailing-Stop</b> (optional, beide in $): ab X $ Buchgewinn wandert der Stop auf den Einstieg; der Trailing-Stop folgt danach dem besten Kurs im eingestellten $-Abstand. Beide ziehen nur nach, nie zurück, und der $-Abstand rechnet immer mit der Größe beim Einstieg – auch nachdem TP1 einen Teil verkauft hat.
    Daten: Binance (Spot/Futures laut Einstellung), nur Coins mit Binance-Paar.</div>
  <div data-mode="zero_lag"><label>Zeitebene (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="zl_resolution">
      <option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="4h">4 Stunden</option>
      <option value="6h">6 Stunden</option><option value="12h">12 Stunden</option><option value="1d">1 Tag</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="zl_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="zero_lag"><label>Länge (Original: 70)</label><input type="number" step="1" min="2" id="zl_length"></div>
  <div data-mode="zero_lag"><label>Band-Faktor (Original: 1.2) – größer = ruhiger, weniger Signale</label><input type="number" step="0.1" min="0.1" id="zl_mult"></div>
  <div data-mode="zero_lag"><label>Einstieg</label>
    <select class="cfg" id="zl_entry_mode"><option value="signal">Kurs kreuzt die Linie, Trend passt bereits (kleine Pfeile)</option><option value="trend">Beim Kippen des Trends (große Pfeile)</option></select></div>
  <div data-mode="zero_lag"><label>Richtung</label>
    <select class="cfg" id="zl_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="zero_lag"><label>Breakeven: SL auf den Einstieg ab X $ Buchgewinn (0 = aus)</label><input type="number" step="0.5" min="0" id="zl_be_usd"></div>
  <div data-mode="zero_lag"><label>Trailing-Stop: Abstand in $ zum besten Kurs (0 = aus)</label><input type="number" step="0.5" min="0" id="zl_trail_usd"></div>
  <div data-mode="zero_lag"><label>Trailing-Stop: aktivieren ab X $ Buchgewinn (0 = sobald der Gewinn den Abstand erreicht hat)</label><input type="number" step="0.5" min="0" id="zl_trail_start_usd"></div>
  <div data-mode="zero_lag" style="color:var(--text-dim); font-size:12px; margin-top:-6px;">Der Trailing-Stop setzt beim Einstiegswert ein: erst wenn der Buchgewinn den Abstand erreicht hat, liegt er genau auf dem Einstieg, danach wandert er mit. Unter den Einstieg geht er nie, und er macht den eingestellten Stop-Loss nie schlechter. Mit einem Startwert wartet der Trail, bis der Buchgewinn diesen Wert erreicht hat, und folgt dann dem besten Kurs im Abstand – der Stop setzt dabei höchstens auf dem Einstieg ein und liegt nie darunter.</div>
  <div data-mode="zero_lag"><label><input type="checkbox" id="zl_ema_on" style="width:auto; vertical-align:middle;"> EMA-Filter: Long nur, wenn der Kurs über der EMA liegt, Short nur darunter</label></div>
  <div data-mode="zero_lag"><label>EMA-Länge (z. B. 50)</label><input type="number" step="1" min="2" max="1000" id="zl_ema_len"></div>
  <div data-mode="zero_lag"><label>EMA-Zeitebene</label>
    <select class="cfg" id="zl_ema_tf">
      <option value="">Wie die Strategie</option>
      <option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="4h">4 Stunden</option>
      <option value="6h">6 Stunden</option><option value="12h">12 Stunden</option><option value="1d">1 Tag</option>
    </select></div>
  <div data-mode="zero_lag"><label>ADX-Filter: nur handeln ab ADX über (0 = aus, üblich 20–25)</label><input type="number" step="1" min="0" id="zl_adx_min"></div>
  <div data-mode="zero_lag"><label>ADX-Periode</label><input type="number" step="1" min="2" id="zl_adx_len"></div>
  <div data-mode="zero_lag"><label><input type="checkbox" id="zl_adx_directional" style="width:auto; vertical-align:middle;"> Zusätzlich die Richtung prüfen (Long nur bei +DI über −DI, Short umgekehrt)</label></div>
  <div data-mode="zero_lag"><label><input type="checkbox" id="zl_wf_on" style="width:auto; vertical-align:middle;"> Wellenanker-Bestätigung: nur handeln, wenn die Welle vorher gekreuzt hat (Long: Kreuzung nach oben unter −Zone, Short: nach unten über +Zone)</label></div>
  <div data-mode="zero_lag"><label>Wellenanker-Zone ± (Kreuzung muss unter −Zone bzw. über +Zone liegen)</label><input type="number" step="1" min="0" max="90" id="zl_wf_zone"></div>
  <div data-mode="zero_lag"><label>Wellenanker: Kreuzung darf höchstens so viele Kerzen zurückliegen</label><input type="number" step="1" min="1" max="200" id="zl_wf_bars"></div>
  <div data-mode="zero_lag"><label><input type="checkbox" id="zl_invert" style="width:auto; vertical-align:middle;"> Signale umdrehen: Kaufsignal → Short, Verkaufssignal → Long</label></div>
  <div data-mode="zero_lag"><label>Ausstieg</label>
    <select class="cfg" id="zl_exit_mode"><option value="trend_flip">Beim Kippen des Trends</option><option value="signal">Beim Gegensignal</option><option value="sltp_only">Nur SL und TP</option></select></div>
  <div data-mode="zero_lag"><label><input type="checkbox" id="zl_flip_on_exit" style="width:auto; vertical-align:middle;"> Beim Gegensignal drehen statt nur schließen (Wechsel in einer Order)</label></div>
  <div data-mode="zero_lag"><label>Stop-Loss</label>
    <select class="cfg" id="zl_sl_mode"><option value="band">Am gegenüberliegenden Band</option><option value="usd">Fester $-Verlust der Position</option><option value="aus">Keiner</option></select></div>
  <div data-mode="zero_lag" data-requires="zl_sl_mode" data-requires-value="band"><label><input type="checkbox" id="zl_sl_trail" style="width:auto; vertical-align:middle;"> Band-Stop nachziehen (nie zurück)</label></div>
  <div data-mode="zero_lag" data-requires="zl_sl_mode" data-requires-value="usd"><label>SL in $ Verlust der Position</label><input type="number" step="0.5" min="0" id="zl_sl_usd"></div>
  <div data-mode="zero_lag"><label>TP1: $-Gewinn der Position (0 = aus) – danach wandert der SL auf den Einstieg</label><input type="number" step="0.5" min="0" id="zl_tp1_usd"></div>
  <div data-mode="zero_lag"><label>TP1: Anteil, der verkauft wird (%, 100 = ganz raus)</label><input type="number" step="5" min="0" max="100" id="zl_tp1_pct"></div>
  <div data-mode="zero_lag"><label>TP2: $-Gewinn der Position (0 = aus)</label><input type="number" step="0.5" min="0" id="zl_tp2_usd"></div>
  <div data-mode="zero_lag"><label>TP2: Anteil des Restes (%, 100 = Rest komplett)</label><input type="number" step="5" min="0" max="100" id="zl_tp2_pct"></div>
  <div data-mode="gold_scalper" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🥇 <b>Gold Scalper</b> (Indikator „Gold scalper 1 min or 30 sec“): <b>Kauf</b>, wenn der Banker (SMA aus 1,5×(RSI−50), begrenzt auf 0–20) nach oben über die Kauf-Schwelle kreuzt UND der Schlusskurs auf/über dem Hoch der letzten abgeschlossenen Referenz-Kerze (Standard 4h) liegt. <b>Verkauf</b> spiegelbildlich (Banker kreuzt nach unten, Kurs auf/unter dem Tief der Referenz-Kerze). Signal auf der geschlossenen Kerze. <b>Ausstieg wählbar:</b> (1) <b>ATR-Bänder</b> (Indikator „ATR Bands“): Stop-Loss am Band (Einstieg ∓ ATR × Faktor = Risiko R), <b>TP1</b> bei R × Faktor (Standard 1:1) – dort wird der eingestellte Anteil (Standard 50 %) verkauft und der SL auf den Einstieg gesetzt; der Rest (<b>TP2</b>) läuft mit einem <b>mitlaufenden ATR-Band</b> (nach jedem Kerzenschluss Schluss ∓ ATR × Faktor, wird nur nachgezogen). Weitere Signale bei offener Position werden ignoriert. (2) <b>Von Signal zu Signal</b>: kein SL/TP, das Gegen-Signal schließt und dreht die Position.
  </div>
  <div data-mode="gold_scalper"><label>Basis-Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="gq_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="gq_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="gold_scalper"><label>Referenz-Zeitrahmen (Hoch/Tief der letzten abgeschlossenen Kerze)</label>
    <select class="cfg" id="gq_htf_resolution"><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="4h">4 Stunden (Original)</option><option value="6h">6 Stunden</option><option value="12h">12 Stunden</option><option value="1d">1 Tag</option></select>
  </div>
  <div data-mode="gold_scalper"><label>RSI-Länge (Original: 50)</label><input type="number" step="1" min="2" id="gq_rsi_len"></div>
  <div data-mode="gold_scalper"><label>Banker-Glättung (SMA, Original: 8)</label><input type="number" step="1" min="1" id="gq_ma_len"></div>
  <div data-mode="gold_scalper"><label>Kauf-Schwelle (Banker kreuzt nach oben, Original: 1)</label><input type="number" step="0.1" id="gq_buy_level"></div>
  <div data-mode="gold_scalper"><label>Verkaufs-Schwelle (Banker kreuzt nach unten, Original: 1)</label><input type="number" step="0.1" id="gq_sell_level"></div>
  <div data-mode="gold_scalper"><label>Richtung</label>
    <select class="cfg" id="gq_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="gold_scalper"><label>Einstiegs-Bedingung</label>
    <select class="cfg" id="gq_entry_cond"><option value="banker">Banker-Kreuzung UND Referenzlinie (wie im Pine-Skript)</option><option value="line">Nur die Referenzlinie durchkreuzen</option></select>
  </div>
  <div data-mode="gold_scalper"><label>Ausstieg</label>
    <select class="cfg" id="gq_exit_mode"><option value="bands">ATR-Bänder (SL am Band, TP1, mitlaufendes Band)</option><option value="signal">Von Signal zu Signal (Gegen-Signal dreht die Position)</option></select>
  </div>
  <div data-mode="gold_scalper"><label>ATR-Länge (Original ATR Bands: 14)</label><input type="number" step="1" min="1" id="gq_atr_len"></div>
  <div data-mode="gold_scalper" data-requires="gq_exit_mode" data-requires-value="bands"><label>Stop-Loss: ATR-Band-Faktor (Abstand = ATR × Faktor = Risiko R)</label><input type="number" step="0.1" min="0.1" id="gq_sl_mult"></div>
  <div data-mode="gold_scalper" data-requires="gq_exit_mode" data-requires-value="bands"><label>TP1: Vielfaches von R (1 = 1:1)</label><input type="number" step="0.1" min="0.1" id="gq_tp1_rr"></div>
  <div data-mode="gold_scalper" data-requires="gq_exit_mode" data-requires-value="bands"><label>TP1: Anteil der Position, der verkauft wird (%, 0 = kein Teilverkauf, 100 = alles); danach SL auf Einstieg</label><input type="number" step="5" min="0" max="100" id="gq_tp1_pct"></div>
  <div data-mode="gold_scalper" data-requires="gq_exit_mode" data-requires-value="bands"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="gq_sl_cooldown_seconds"></div>

  <div data-mode="punk_algo" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    ▲▼ <b>Punk Algo</b>: Range-Filter des Punk-Algo-Indikators. <b>Einstieg</b> bei jedem Dreieck (▲ = Long, ▼ = Short) auf der geschlossenen Kerze. <b>Ausstieg</b>: Gegen-Dreieck dreht die Position (hat Vorrang), oder das WaveTrend-X (cyan X beendet Shorts, pinkes X beendet Longs), dazu optional fester $-SL/-TP. Nicht portiert, weil ohne Einfluss auf die Einstiege: EMA144, Dashboard, RSI, Intelligent Trend, Momentum-Kerzen. Unten im Backtest-Bereich: Monte-Carlo-Test über die vier Range-Filter-Werte mit Training/Test-Trennung.
  </div>
  <div data-mode="punk_algo"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="pa_resolution"><option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="pa_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="punk_algo"><label>Periode 1 (Pine: 27)</label><input type="number" step="1" min="2" id="pa_period1"></div>
  <div data-mode="punk_algo"><label>Multiplikator 1 (Pine: 9,1)</label><input type="number" step="0.1" min="0.1" id="pa_mult1"></div>
  <div data-mode="punk_algo"><label>Periode 2 (Pine: 55)</label><input type="number" step="1" min="2" id="pa_period2"></div>
  <div data-mode="punk_algo"><label>Multiplikator 2 (Pine: 1,3)</label><input type="number" step="0.05" min="0.1" id="pa_mult2"></div>
  <div data-mode="punk_algo"><label>Richtung</label>
    <select class="cfg" id="pa_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select>
  </div>
  <div data-mode="punk_algo"><label>WaveTrend-X beendet die Position</label>
    <select class="cfg" id="pa_wt_exit_enabled"><option value="true">An (wie im Indikator)</option><option value="false">Aus (nur Gegen-Dreieck / SL / TP)</option></select>
  </div>
  <div data-mode="punk_algo"><label>WaveTrend-Zone für das X (Pine: 53)</label><input type="number" step="1" min="1" id="pa_wt_level"></div>
  <div data-mode="punk_algo"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="pa_sl_usd"></div>
  <div data-mode="punk_algo"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="pa_tp_usd"></div>
  <div data-mode="punk_algo"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="pa_sl_cooldown_seconds"></div>

  <div data-mode="wae_ema" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🌊 <b>WAE-Zonen + EMA9</b>: Die Zone (grün/rot) ist der Waddah-Attar-Explosion-Zustand eines <b>größeren Zeitrahmens</b>. Auf dem <b>kleineren Signal-Zeitrahmen</b> gibt es bei Kerzenschluss <b>CALL (Long)</b>, wenn die Zone grün ist und der Kurs über der EMA schließt, bzw. <b>PUT (Short)</b> bei roter Zone und Kurs unter der EMA - einmalig beim ersten Erfüllen. Es werden <b>nie Zukunftsdaten</b> benutzt (kein Lookahead). Das Pine-Skript hat keinen Ausstieg - hier wählbar.
  </div>
  <div data-mode="wae_ema"><label>Signal-Zeitrahmen (muss kleiner als die Zone sein)</label>
    <select class="cfg" id="we_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="we_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="wae_ema"><label>Zonen-Zeitrahmen (Pine: 1h)</label><select class="cfg" id="we_zone_tf"><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="4h">4 Stunden</option><option value="6h">6 Stunden</option><option value="12h">12 Stunden</option><option value="1d">1 Tag</option></select></div>
  <div data-mode="wae_ema"><label>Zonen-Modus</label><select class="cfg" id="we_zone_mode"><option value="closed">Closed: letzte abgeschlossene Kerze (stabil, Standard)</option><option value="live">Live: laufende Kerze (kann kippen)</option></select></div>
  <div data-mode="wae_ema"><label>EMA-Länge (Pine: 9)</label><input type="number" step="1" min="1" id="we_ema_len"></div>
  <div data-mode="wae_ema"><label>Sensitivity (Pine: 150)</label><input type="number" step="1" min="1" id="we_sensitivity"></div>
  <div data-mode="wae_ema"><label>Fast-EMA (Pine: 20)</label><input type="number" step="1" min="1" id="we_fast_len"></div>
  <div data-mode="wae_ema"><label>Slow-EMA (Pine: 40)</label><input type="number" step="1" min="2" id="we_slow_len"></div>
  <div data-mode="wae_ema"><label>BB-Kanal-Länge (Pine: 20)</label><input type="number" step="1" min="2" id="we_channel_len"></div>
  <div data-mode="wae_ema"><label>BB-Stdev-Multiplikator (Pine: 2,0)</label><input type="number" step="0.1" min="0.1" id="we_bb_mult"></div>
  <div data-mode="wae_ema"><label>Dead-Zone RMA-Länge (Pine: 100)</label><input type="number" step="1" min="2" id="we_dead_len"></div>
  <div data-mode="wae_ema"><label>Dead-Zone-Multiplikator (Pine: 3,7)</label><input type="number" step="0.1" min="0" id="we_dead_mult"></div>
  <div data-mode="wae_ema"><label>Ausstieg</label><select class="cfg" id="we_exit_mode"><option value="flip">Gegensignal = Flip (Long↔Short in einer Order)</option><option value="ema_cross">Kurs kreuzt EMA zurück (Gegensignal hat Vorrang)</option><option value="zone_end">Zone endet (Gegensignal hat Vorrang)</option><option value="sltp_only">Nur SL/TP (Gegensignale ignoriert)</option></select></div>
  <div data-mode="wae_ema"><label>Richtung</label><select class="cfg" id="we_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="wae_ema"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="we_sl_usd"></div>
  <div data-mode="wae_ema"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="we_tp_usd"></div>
  <div data-mode="wae_ema"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="we_sl_cooldown_seconds"></div>

  <div data-mode="wt_div" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    〰️ <b>WT-Divergenz</b>: Die WaveTrend-Welle ist dieselbe wie im Wellenanker. Der Bot sucht <b>Pivots</b> (Hoch-/Tiefpunkte) auf der Welle und vergleicht sie mit dem Kurs: <b>Bullish</b> (Long) = Kurs macht ein tieferes Tief, die Welle ein höheres Tief; <b>Bearish</b> (Short) = Kurs höheres Hoch, Welle tieferes Hoch. <b>Hidden</b> ist das Gegenteil (Trendfortsetzung). Ein Pivot gilt erst nach „Pivot rechts“ weiteren geschlossenen Kerzen - das Signal kommt also bewusst etwas verzögert, dafür ohne Repaint.
  </div>
  <div data-mode="wt_div"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="wd_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="wd_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="wt_div"><label>Welle: Quelle</label><select class="cfg" id="wd_src"><option value="close">Close</option><option value="hlc3">HLC3</option><option value="ohlc4">OHLC4</option><option value="hl2">HL2</option></select></div>
  <div data-mode="wt_div"><label>Kanal-Länge n1 (Wellenanker: 10)</label><input type="number" step="1" min="2" id="wd_n1"></div>
  <div data-mode="wt_div"><label>Durchschnitt-Länge n2 (Wellenanker: 21)</label><input type="number" step="1" min="2" id="wd_n2"></div>
  <div data-mode="wt_div"><label>Signallinie-Glättung (Wellenanker: 4)</label><input type="number" step="1" min="1" id="wd_sig_len"></div>
  <div data-mode="wt_div"><label>Wellen-Skalierung (Wellenanker: 1,35)</label><input type="number" step="0.05" min="0.1" id="wd_wave_scale"></div>
  <div data-mode="wt_div"><label>Linie für die Divergenz</label><select class="cfg" id="wd_line"><option value="wt2">wt2 (Signallinie, wie die Zonen im Wellenanker)</option><option value="wt1">wt1 (Welle)</option></select></div>
  <div data-mode="wt_div"><label>Pivot links (Kerzen)</label><input type="number" step="1" min="1" id="wd_pivot_left"></div>
  <div data-mode="wt_div"><label>Pivot rechts (Bestätigung, Kerzen)</label><input type="number" step="1" min="1" id="wd_pivot_right"></div>
  <div data-mode="wt_div"><label>Abstand zum vorigen Pivot: mind. (Kerzen)</label><input type="number" step="1" min="1" id="wd_min_range"></div>
  <div data-mode="wt_div"><label>Abstand zum vorigen Pivot: max. (Kerzen)</label><input type="number" step="1" min="2" id="wd_max_range"></div>
  <div data-mode="wt_div"><label>Bullische Divergenz ab Welle ≤ (Pine: -65)</label><input type="number" step="1" id="wd_div_os"></div>
  <div data-mode="wt_div"><label>Bärische Divergenz ab Welle ≥ (Pine: 45)</label><input type="number" step="1" id="wd_div_ob"></div>
  <div data-mode="wt_div"><label>Reguläre Divergenz</label><select class="cfg" id="wd_use_regular"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="wt_div"><label>Hidden-Divergenz</label><select class="cfg" id="wd_use_hidden"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="wt_div"><label>Einstiegs-Art</label><select class="cfg" id="wd_entry_type"><option value="divergence">Divergenz</option><option value="cross">Cross der Linien (wie Long-/Short-Punkt im Wellenanker)</option><option value="both">Beides (Divergenz oder Cross)</option></select></div>
  <div data-mode="wt_div" data-requires="wd_entry_type" data-requires-not="divergence"><label>Cross-Zone für den Einstieg (Long: Signallinie unter −X, Short: über +X, 0 = überall; Wellenanker: 53)</label><input type="number" step="1" min="0" id="wd_cross_zone"></div>
  <div data-mode="wt_div"><label>Max. Einstiege (1 = kein Nachkauf; weitere Signale in dieselbe Richtung kaufen nach)</label><input type="number" step="1" min="1" max="20" id="wd_max_entries"></div>
  <div data-mode="wt_div"><label>Mindestabstand für Nachkäufe (% vom letzten Einstiegspreis, 0 = aus)</label><input type="number" step="0.01" min="0" id="wd_add_dist_pct"></div>
  <div data-mode="wt_div"><label>Mindestabstand gilt</label><select class="cfg" id="wd_add_dist_dir"><option value="any">in beide Richtungen</option><option value="against">nur gegen die Position (Long: tiefer, Short: höher)</option><option value="with">nur in Gewinnrichtung</option></select></div>
  <div data-mode="wt_div"><label>Signal-Ausstiege nur im Plus (Cross-Ausstieg / Gegen-Signal erst wenn die Position im Plus ist)</label><select class="cfg" id="wd_profit_only_close"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="wt_div"><label>Ausstieg</label><select class="cfg" id="wd_exit_mode"><option value="flip">Gegen-Divergenz = Flip (Long↔Short in einer Order)</option><option value="wt_cross">Welle kreuzt Signallinie zurück (Gegen-Divergenz hat Vorrang)</option><option value="wt_cross_zone">Cross der Linien auf der anderen Seite (ab Ausstiegs-Zone, Gegen-Divergenz hat Vorrang)</option><option value="sltp_only">Nur SL/TP (Gegen-Divergenzen ignoriert)</option></select></div>
  <div data-mode="wt_div"><label>Ausstiegs-Zone für „Cross auf der anderen Seite" (Long endet bei Cross abwärts über +X, Short bei Cross aufwärts unter −X; Wellenanker: 53)</label><input type="number" step="1" min="0" id="wd_exit_zone"></div>
  <div data-mode="wt_div"><label>Richtung</label><select class="cfg" id="wd_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="wt_div"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="wd_sl_usd"></div>
  <div data-mode="wt_div"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="wd_tp_usd"></div>
  <div data-mode="wt_div"><label>Take-Profit-Art</label><select class="cfg" id="wd_tp_mode"><option value="single">Ein TP (schließt alles)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3)</option></select></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>TP1 ($ Gewinn der ganzen Position, 0 = aus)</label><input type="number" step="0.1" min="0" id="wd_tp1_usd"></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="100" id="wd_tp1_pct"></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>TP2 ($ Gewinn, muss größer als TP1 sein, 0 = aus)</label><input type="number" step="0.1" min="0" id="wd_tp2_usd"></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="100" id="wd_tp2_pct"></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>TP3 ($ Gewinn, muss größer als TP2 sein, 0 = aus) - schließt den Rest</label><input type="number" step="0.1" min="0" id="wd_tp3_usd"></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="wd_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="wt_div" data-requires="wd_tp_mode" data-requires-value="partial"><label>SL auf TP1 nach TP2</label><select class="cfg" id="wd_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select></div>

  <div data-mode="wt_div"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="wd_sl_cooldown_seconds"></div>

  <div data-mode="mom_field" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🟩🟥 <b>Momentum-Feld</b>: Nachbau des Pine „Momentum: Kerzenfärbung + Punkte + Wert + MTF“ im Modus <b>Durchgehend (Feld)</b>. Das Momentum ist eine doppelt geglättete Kerzen-Änderung (Hoch+Tief)/2 in %. Kreuzt der Wert die <b>0</b> nach oben → grünes Feld + <b>BUY</b> (Long), nach unten → rotes Feld + <b>SELL</b> (Short). Im Chart beginnt das Feld wie im Pine rückwirkend bei der Kerze, an der die Kerzenfarbe zuletzt gewechselt hat; der Bot selbst steigt beim Schlusskurs der Kerze ein, auf der der Wert die 0 kreuzt (keine Rückwirkung, nur geschlossene Kerzen).
  </div>
  <div data-mode="mom_field"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="mf_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="mf_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="mom_field"><label>Einstieg</label><select class="cfg" id="mf_entry_mode"><option value="candle">Kerzenfarbe: Hintergrund = Kerzenfarbe (grün steigt / rot fällt), Einstieg bei jedem Farbwechsel, kein Repaint</option><option value="color">Früh: Farbwechsel nah an der 0 (mit Rückkehr bei Fehlsignal)</option><option value="cross">Erst beim Nulldurchgang des Werts</option></select></div>
  <div data-mode="mom_field" data-requires="mf_entry_mode" data-requires-value="color"><label>Früher Einstieg nur wenn |Momentum| ≤ (Wert liegt nah an der 0; 100 = immer, kleiner = weniger Fehlsignale)</label><input type="number" step="1" min="1" max="100" id="mf_early_max"></div>
  <div data-mode="mom_field"><label>MomLength (Pine: 12)</label><input type="number" step="1" min="1" id="mf_mom_len"></div>
  <div data-mode="mom_field"><label>SmoothLength (Pine: 21)</label><input type="number" step="1" min="1" id="mf_smooth_len"></div>
  <div data-mode="mom_field"><label>Gegensignal (Flip) nur im Plus ausführen (im Minus wartet der Bot auf das nächste Signal oder den SL)</label><select class="cfg" id="mf_profit_only_close"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="mom_field"><label>Ausstieg</label><select class="cfg" id="mf_exit_mode"><option value="flip">Gegensignal = Flip (BUY↔SELL in einer Order)</option><option value="sltp_only">Nur SL/TP (Gegensignale ignoriert)</option></select></div>
  <div data-mode="mom_field"><label>Richtung</label><select class="cfg" id="mf_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="mom_field"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="mf_sl_usd"></div>
  <div data-mode="mom_field"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="mf_tp_usd"></div>
  <div data-mode="mom_field"><label>Take-Profit-Art</label><select class="cfg" id="mf_tp_mode"><option value="single">Ein TP (schließt alles)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3)</option></select></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>TP1 ($ Gewinn der ganzen Position, 0 = aus)</label><input type="number" step="0.1" min="0" id="mf_tp1_usd"></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="100" id="mf_tp1_pct"></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>TP2 ($ Gewinn, muss größer als TP1 sein, 0 = aus)</label><input type="number" step="0.1" min="0" id="mf_tp2_usd"></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="100" id="mf_tp2_pct"></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>TP3 ($ Gewinn, muss größer als TP2 sein, 0 = aus) - schließt den Rest</label><input type="number" step="0.1" min="0" id="mf_tp3_usd"></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="mf_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="mom_field" data-requires="mf_tp_mode" data-requires-value="partial"><label>SL auf TP1 nach TP2</label><select class="cfg" id="mf_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="mom_field"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="mf_sl_cooldown_seconds"></div>
  <div data-mode="auction_trend" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">📈 <b>Auction Range Migration Trend</b> (Pine „SchizoQuant“): Der Bot misst, wohin sich die Kerzen-Spannen verschieben (Mitte, Schluss, neues Terrain, Persistenz). Kippt der Trend-Score über die Schwelle, wechselt der Zustand LONG ↔ SHORT – das ist das Signal (nur auf geschlossenen Kerzen, kein Repaint). Der Bot dreht dann die Position in <b>einer</b> Order (Flip). Kleinere „Wechsel-Schwelle“ und kürzere Längen = schnellerer Wechsel, aber mehr Fehlsignale.</div>
  <div data-mode="auction_trend"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="ar_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="ar_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="auction_trend"><label>ATR-Länge (Pine: 14)</label><input type="number" step="1" min="1" id="ar_atr_len"></div>
  <div data-mode="auction_trend"><label>Range-Center-Einfluss (Pine: 0,35)</label><input type="number" step="0.05" min="0" max="1" id="ar_center_inf"></div>
  <div data-mode="auction_trend"><label>New-Territory-Einfluss (Pine: 0,45)</label><input type="number" step="0.05" min="0" max="2" id="ar_territory_inf"></div>
  <div data-mode="auction_trend"><label>Maximaler Kerzen-Impact (Pine: 2,0)</label><input type="number" step="0.25" min="0.5" max="5" id="ar_shock"></div>
  <div data-mode="auction_trend"><label>Migration-Glättung (Pine: 20; kleiner = schneller)</label><input type="number" step="1" min="1" id="ar_drive_len"></div>
  <div data-mode="auction_trend"><label>Directional Persistence (Pine: 13)</label><input type="number" step="1" min="2" id="ar_persist_len"></div>
  <div data-mode="auction_trend"><label>Meaningful Migration (ATR, Pine: 0,03)</label><input type="number" step="0.01" min="0" max="1" id="ar_min_migration"></div>
  <div data-mode="auction_trend"><label>Persistence-Einfluss (Pine: 0,40)</label><input type="number" step="0.05" min="0" max="1" id="ar_persist_inf"></div>
  <div data-mode="auction_trend"><label>Wechsel-Schwelle / Reversal Threshold (Pine: 0,19; kleiner = schnellerer Wechsel)</label><input type="number" step="0.01" min="0.01" max="1" id="ar_reversal_thr"></div>
  <div data-mode="auction_trend"><label>Range-Overlap-Länge (Pine: 2)</label><input type="number" step="1" min="2" id="ar_overlap_len"></div>
  <div data-mode="auction_trend"><label>Overlap-Schutz (Pine: 0,25; 0 = Schwelle ohne Seitwärts-Aufschlag)</label><input type="number" step="0.05" min="0" max="1" id="ar_overlap_prot"></div>
  <div data-mode="auction_trend"><label>Gegensignal (Flip) nur im Plus ausführen (im Minus wartet der Bot auf das nächste Signal oder den SL)</label><select class="cfg" id="ar_profit_only_close"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="auction_trend"><label>Ausstieg</label><select class="cfg" id="ar_exit_mode"><option value="flip">Gegensignal = Flip (BUY↔SELL in einer Order)</option><option value="sltp_only">Nur SL/TP (Gegensignale ignoriert)</option></select></div>
  <div data-mode="auction_trend"><label>Richtung</label><select class="cfg" id="ar_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="auction_trend"><label>Break-Even bei Gewinn ($): erreicht die Position diesen Gewinn, springt der SL auf den Einstieg (0 = aus). Danach schließt sie am Gegensignal – oder früher am Einstieg, falls der Kurs zurückkommt</label><input type="number" step="0.5" min="0" id="ar_be_trigger_usd"></div>
  <div data-mode="auction_trend"><label>Trailing-Stop Start ($ Gewinn): ab diesem Gewinn zieht der Stop mit (0 = erst sobald der Gewinn den Abstand erreicht hat)</label><input type="number" step="0.1" min="0" id="ar_trail_start_usd"></div>
  <div data-mode="auction_trend"><label>Trailing-Stop Abstand ($, 0 = kein Trail): so weit läuft der Stop hinter dem besten Kurs her, nie unter dem Einstieg</label><input type="number" step="0.1" min="0" id="ar_trail_usd"></div>
  <div data-mode="auction_trend"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="ar_sl_usd"></div>
  <div data-mode="auction_trend"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="ar_tp_usd"></div>
  <div data-mode="auction_trend"><label>Take-Profit-Art</label><select class="cfg" id="ar_tp_mode"><option value="single">Ein TP (schließt alles)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3)</option></select></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>TP1 ($ Gewinn der ganzen Position, 0 = aus)</label><input type="number" step="0.1" min="0" id="ar_tp1_usd"></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="100" id="ar_tp1_pct"></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>TP2 ($ Gewinn, muss größer als TP1 sein, 0 = aus)</label><input type="number" step="0.1" min="0" id="ar_tp2_usd"></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="100" id="ar_tp2_pct"></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>TP3 ($ Gewinn, muss größer als TP2 sein, 0 = aus) - schließt den Rest</label><input type="number" step="0.1" min="0" id="ar_tp3_usd"></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="ar_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="auction_trend" data-requires="ar_tp_mode" data-requires-value="partial"><label>SL auf TP1 nach TP2</label><select class="cfg" id="ar_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="auction_trend"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="ar_sl_cooldown_seconds"></div>
  <div data-mode="ema_angle" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">📐 <b>EMA Winkel</b>: misst die Steigung der EMA über X Kerzen in ATR und rechnet sie in einen Winkel um (wie der Pine-Indikator „EMA Winkel Indikator“). <b>LONG</b>, wenn der Winkel die Schwelle (z.B. +75°) von unten kreuzt, <b>SHORT</b>, wenn er −Schwelle von oben kreuzt. Nur abgeschlossene Kerzen; nach einem Neustart wird die erste Kerze nur gemerkt.</div>
  <div data-mode="hoss_kombi" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🧩 <b>Hoss Kombi</b>: <b>Signal</b> = eine Kerze schließt in der VWAP-Wolke (Close zwischen Dev 2 und Dev 3): unten = <b>LONG</b>, oben = <b>SHORT</b>. Zusätzlich müssen OBV-RSI (überverkauft/überkauft) und Wellenanker (unter −Level / über +Level) erfüllt sein, wenn aktiv. <b>SL</b> wahlweise fester $-Betrag oder außerhalb des äußeren Bandes (Dev 3). <b>TP1</b> = VWAP-Mittellinie bzw. Rand eines einstellbaren Bandes darum (Teilverkauf, danach SL auf den Einstieg), <b>TP2</b> = gegenüberliegendes Band (Berührung reicht). Nur Kerzenschluss, ab 1 Minute (braucht Volumen).</div>
  <div data-mode="hoss_kombi"><label>Zeitrahmen (Sekunden aus Binance-Spot-1s-Kerzen, Volumen nötig)</label><select class="cfg" id="hk_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="hk_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="hoss_kombi"><label>Nur Wechsel Long/Short</label><select class="cfg" id="hk_alternate"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="hoss_kombi"><label>Stop-Loss</label><select class="cfg" id="hk_sl_mode"><option value="usd">Fester Verlust in $</option><option value="band">Außerhalb des äußeren Bandes (Dev 3)</option></select></div>
  <div data-mode="hoss_kombi" data-requires="hk_sl_mode" data-requires-value="usd"><label>SL ($ Verlust der Position, 0 = aus)</label><input type="number" step="0.5" min="0" id="hk_sl_usd"></div>
  <div data-mode="hoss_kombi" data-requires="hk_sl_mode" data-requires-value="band"><label>SL-Puffer hinter dem äußeren Band (%, 0 = genau auf dem Band)</label><input type="number" step="0.01" min="0" id="hk_sl_buf_pct"></div>
  <div data-mode="hoss_kombi"><label>TP1 Teilverkauf % (Rest bis zum Gegenband)</label><input type="number" step="1" min="1" max="100" id="hk_tp1_pct"></div>
  <div data-mode="hoss_kombi"><label>Band um die Mittellinie ± % (0 = nur die Linie). Long-TP1 am unteren, Short-TP1 am oberen Rand des Bandes</label><input type="number" step="0.01" min="0" id="hk_mid_band_pct"></div>
  <div data-mode="hoss_kombi"><label>Break-Even auf halbem Weg zum TP1 (SL auf den Einstieg, sobald der Kurs halb bis zum TP1 gelaufen ist)</label><select class="cfg" id="hk_be_half"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="hoss_kombi"><label>TP2 am gegenüberliegenden Band</label><select class="cfg" id="hk_tp_band"><option value="2">Band Dev 2</option><option value="3">Band Dev 3</option></select></div>
  <div data-mode="hoss_kombi"><label>Wolke: Abweichungs-Typ</label><select class="cfg" id="hk_dev_type"><option value="avg">Average Deviation</option><option value="std">Standard Deviation</option></select></div>
  <div data-mode="hoss_kombi"><label>Wolke: Länge</label><input type="number" step="1" min="2" id="hk_length"></div>
  <div data-mode="hoss_kombi"><label>Wolke: Log-Space</label><select class="cfg" id="hk_ls"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="hoss_kombi"><label>Wolke: auch Close jenseits von Dev 3 zulassen</label><select class="cfg" id="hk_beyond3"><option value="false">Nein (strikt in der Wolke)</option><option value="true">Ja</option></select></div>
  <div data-mode="hoss_kombi"><label>OBV-RSI: Bedingung aktiv</label><select class="cfg" id="hk_rsi_on"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="hoss_kombi"><label>OBV-RSI: Länge</label><input type="number" step="1" min="1" id="hk_rsi_len"></div>
  <div data-mode="hoss_kombi"><label>OBV-RSI: überkauft ab (Short)</label><input type="number" step="1" id="hk_rsi_hi"></div>
  <div data-mode="hoss_kombi"><label>OBV-RSI: überverkauft bis (Long)</label><input type="number" step="1" id="hk_rsi_lo"></div>
  <div data-mode="hoss_kombi"><label>OBV-RSI: Rückblick (Kerzen)</label><input type="number" step="1" min="1" id="hk_rsi_look"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Bedingung aktiv</label><select class="cfg" id="hk_wave_on"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Level (±)</label><input type="number" step="1" id="hk_wa_lvl"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Rückblick (Kerzen)</label><input type="number" step="1" min="1" id="hk_wa_look"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: welche Linie</label><select class="cfg" id="hk_wa_mode"><option value="any">Eine Linie reicht</option><option value="both">Beide Linien</option><option value="wt1">Nur Welle (wt1)</option><option value="wt2">Nur Signallinie (wt2)</option></select></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Kanal-Länge</label><input type="number" step="1" min="1" id="hk_n1"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Durchschnitt-Länge</label><input type="number" step="1" min="1" id="hk_n2"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Signallinien-Glättung</label><input type="number" step="1" min="1" id="hk_sig"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Wellen-Skalierung</label><input type="number" step="0.05" min="0.5" max="3" id="hk_wscale"></div>
  <div data-mode="hoss_kombi"><label>Wellenanker: Quelle</label><select class="cfg" id="hk_wsrc"><option value="close">Close</option><option value="hlc3">HLC3</option><option value="ohlc4">OHLC4</option><option value="hl2">HL2</option></select></div>
  <div data-mode="recovery_zones" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🟩 <b>Strong Recovery Zones</b>: Zonen aus Pivots (Demand = <b>LONG</b>, Supply = <b>SHORT</b>). Einstieg, wenn der Kurs eine Zone testet und abprallt (<b>Sweep-Reclaim</b> oder <b>Rejection</b>). <b>TP1</b> = halber Weg zur Gegenzone, <b>TP2</b> = Rand der Gegenzone, danach SL auf den Einstieg. Gegensignal wechselt die Richtung. ◆ im Chart = bestätigter Hold. Alles Weitere steht unter „Erweitert“ (Standardwerte aus dem Pine).</div>
  <div data-mode="block_ema" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🟩 <b>Block EMA Staffel</b> (Pine „Block EMA Signale“): Die EMA kreuzt die Linie eines grünen/gelben Blocks → BUY/SELL. Zwischen der durchbrochenen Zone und der nächsten grünen Zone liegen TP1–TP3 (25/50/75 %), der End-TP ist der Rand der nächsten grünen Zone. SL zuerst hinter der Einstiegszone, nach TP1 auf Einstieg, nach TP2 auf TP1, nach TP3 auf TP2. Bei TP1/TP2/TP3 wird je ein Teil verkauft, der End-TP schließt den Rest.</div>
  <div data-mode="block_ema"><label>Zeitrahmen</label><select class="cfg" id="bk_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="bk_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="block_ema"><label>Block-Stufe fürs Signal</label><select class="cfg" id="bk_level"><option value="green">Grün</option><option value="yellow">Gelb</option></select></div>
  <div data-mode="block_ema"><label>Signal-Auslöser</label><select class="cfg" id="bk_trigger"><option value="ema">EMA kreuzt die Linie</option><option value="close">Kurs: Kerze schließt über/unter der Linie (TP/SL immer per Berührung)</option></select></div>
  <div data-mode="block_ema"><label>Signal-Zeitpunkt (nur bei EMA)</label><select class="cfg" id="bk_instant"><option value="true">Sofort (EMA kreuzt während der Kerze)</option><option value="false">Bei Kerzenschluss</option></select></div>
  <div data-mode="block_ema"><label>TP/SL-Treffer gilt, wenn …</label><select class="cfg" id="bk_hit_mode"><option value="ema">die EMA die Linie berührt</option><option value="price">der Kurs (Hoch/Tief) die Linie berührt</option></select></div>
  <div data-mode="block_ema"><label>Nur abwechselnd BUY / SELL</label><select class="cfg" id="bk_only_flip"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>Nach Deploy/Neustart selbst starten</label><select class="cfg" id="bk_autostart"><option value="true">Ja</option><option value="false">Nein (per Start-Knopf)</option></select></div>
  <div data-mode="block_ema"><label>🚫 Kein Trade um die New-York-Eröffnung (15:30 deutsche Zeit)</label><select class="cfg" id="bk_nt_ny"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>🚫 Kein Trade um die Asien-Eröffnung (Tokio 9:00 Ortszeit)</label><select class="cfg" id="bk_nt_asia"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>🚫 Kein Trade um die Australien-Eröffnung (Sydney 10:00 Ortszeit, ca. Mitternacht)</label><select class="cfg" id="bk_nt_aus"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>🚫 Kein Trade um die London-Eröffnung (8:00 Ortszeit)</label><select class="cfg" id="bk_nt_lon"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>Sperrzeit: Minuten VOR der Eröffnung</label><input type="number" step="1" min="0" max="240" id="bk_nt_before"></div>
  <div data-mode="block_ema"><label>Sperrzeit: Minuten NACH der Eröffnung</label><input type="number" step="1" min="0" max="240" id="bk_nt_after"></div>
  <div data-mode="block_ema"><label>Fester Stop-Loss ($ Verlust der Position, 0 = aus; gilt bis TP1 zusammen mit dem Zonen-SL)</label><input class="cfg" id="bk_sl_usd" type="number" step="0.5" min="0"></div>
  <div data-mode="block_ema"><label>TP/SL prüfen</label><select class="cfg" id="bk_exec"><option value="touch">bei Berührung (sofort)</option><option value="close">nur bei Kerzenschluss (Schlusskurs)</option></select></div>
  <div data-mode="block_ema"><label>Nach X Minuten SL auf Einstieg (0 = aus; nur wenn der Kurs dann im Plus ist)</label><input class="cfg" id="bk_be_min" type="number" step="1" min="0"></div>
  <div data-mode="block_ema"><label>Signal gespiegelt: BUY an der unteren Zonenkante, SELL an der oberen (Kurs läuft in die Zone hinein)</label><select class="cfg" id="bk_invert"><option value="false">Nein (normal: Zone verlassen)</option><option value="true">Ja (gespiegelt)</option></select></div>
  <div data-mode="block_ema"><label>Gespiegelt: SL-Abstand hinter der Einstiegskante (in Zonenhöhen)</label><input class="cfg" id="bk_inv_sl_mult" type="number" step="0.1" min="0"></div>
  <div data-mode="block_ema"><label>SL relativ zum echten Einstieg (geplanter Abstand Linie→SL wird auf den tatsächlichen Fill übertragen, live + Backtest)</label><select class="cfg" id="bk_sl_fill"><option value="true">Ja</option><option value="false">Nein (SL fest an der Zonenlinie)</option></select></div>
  <div data-mode="block_ema"><label>Backtest: realistischer Einstieg (bei Kerzenlücke zum Eröffnungskurs statt zur Linie)</label><select class="cfg" id="bk_real_entry"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="block_ema"><label>Signal überspringen, wenn der Kurs beim Einstieg schon hinter TP1 liegt</label><select class="cfg" id="bk_skip_past"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="block_ema"><label>Erster SL (hinter der Einstiegszone)</label><select class="cfg" id="bk_sl0_on"><option value="true">An</option><option value="false">Aus (SL erst ab TP1 auf Einstieg)</option></select></div>
  <div data-mode="block_ema"><label>SL nach TP1: Einstieg + $ im Plus (Break-Even-Aufschlag)</label><input type="number" step="0.1" min="0" id="bk_be_plus_usd"></div>
  <div data-mode="block_ema"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="0" max="100" id="bk_tp1_pct"></div>
  <div data-mode="block_ema"><label>TP2 Teilverkauf (% der Position)</label><input type="number" step="1" min="0" max="100" id="bk_tp2_pct"></div>
  <div data-mode="block_ema"><label>TP3 Teilverkauf (% der Position, Rest am End-TP)</label><input type="number" step="1" min="0" max="100" id="bk_tp3_pct"></div>
  <details data-mode="block_ema" style="grid-column:1/-1; margin-top:6px;"><summary style="cursor:pointer; font-size:13px; padding:6px 0;">⚙️ Erweitert</summary><div style="display:grid; grid-template-columns:repeat(auto-fill,minmax(210px,1fr)); gap:10px;">
  <div data-mode="block_ema"><label>EMA-Länge (Pine: 9)</label><input type="number" step="1" min="1" id="bk_ema_len"></div>
  <div data-mode="block_ema"><label>Block-Feinheit verschieben (Pine: 0)</label><input type="number" step="1" min="-2" max="2" id="bk_fine_shift"></div>
  <div data-mode="block_ema"><label>Breite grüne Blöcke (Faktor)</label><input type="number" step="0.1" min="0.1" max="5" id="bk_width_g"></div>
  <div data-mode="block_ema"><label>Breite gelbe Blöcke (Faktor)</label><input type="number" step="0.1" min="0.1" max="5" id="bk_width_y"></div>
  </div></details>
  <div data-mode="recovery_zones"><label>Zeitrahmen der Signale</label><select class="cfg" id="rz_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="rz_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="phenomenon" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🌀 <b>PHENOMENON V1</b>: RSI-Divergenz. <b>BUY</b>: bullische Divergenz (RSI-Tief unter dem unteren Level, danach höheres RSI-Tief bei tieferem Kurs-Tief) und der RSI kreuzt nach oben durch das obere Level. <b>SELL</b>: umgekehrt. Signal nur bei Kerzenschluss, Einstieg zum Schlusskurs. Wahlweise Gegensignal wechselt (BUY↔SELL) oder nur Signal-Einstiege mit SL/TP.</div>
  <div data-mode="ema_target" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🎯 <b>EMA Target</b>: Kreuzt die <b>schnelle EMA über die langsame</b>, ist das <b>BUY</b> (Long), kreuzt sie <b>darunter</b>, ist das <b>SELL</b> (Short). Signal bei Kerzenschluss, Einstieg zum Schlusskurs, die Gegenkreuzung schließt und dreht. Zusätzlich <b>TP1</b>: erreicht die Position den eingestellten Gewinn in $, wird der eingestellte Teil verkauft und der <b>Stop-Loss geht auf den Einstieg</b>. Ohne TP1 (Wert 0) läuft die Position von Kreuzung zu Kreuzung. Sonst gibt es keinen SL.</div>
  <div data-mode="ema_target"><label>Zeitrahmen der Signale</label><select class="cfg" id="et_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="90s">1,5 Minuten (90 s)</option><option value="2m">2 Minuten</option><option value="150s">2,5 Minuten (150 s)</option><option value="3m">3 Minuten</option><option value="210s">3,5 Minuten (210 s)</option><option value="4m">4 Minuten</option><option value="270s">4,5 Minuten (270 s)</option><option value="5m">5 Minuten</option><option value="330s">5,5 Minuten (330 s)</option><option value="6m">6 Minuten</option><option value="390s">6,5 Minuten (390 s)</option><option value="7m">7 Minuten</option><option value="450s">7,5 Minuten (450 s)</option><option value="8m">8 Minuten</option><option value="510s">8,5 Minuten (510 s)</option><option value="9m">9 Minuten</option><option value="570s">9,5 Minuten (570 s)</option><option value="10m">10 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="et_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="ema_target"><label>Schnelle EMA (Länge)</label><input type="number" step="1" min="1" max="500" id="et_fast"></div>
  <div data-mode="ema_target"><label>Langsame EMA (Länge)</label><input type="number" step="1" min="1" max="500" id="et_slow"></div>
  <div data-mode="ema_target"><label>TP1 bei $ Gewinn der Position (0 = aus) - danach SL auf Einstieg</label><input type="number" step="0.1" min="0" id="et_tp1_usd"></div>
  <div data-mode="ema_target"><label>TP1 Teilverkauf % (100 = ganze Position, 50 = Hälfte, der Rest läuft mit SL auf Einstieg)</label><input type="number" step="1" min="1" max="100" id="et_tp1_pct"></div>
  <div data-mode="ema_target"><label>Signal-Zeitpunkt</label><select class="cfg" id="et_signal"><option value="close">Bei Kerzenschluss (Kreuzung gilt erst, wenn die Kerze zu ist)</option><option value="intrabar">In der Kerze (sofort, sobald die EMAs sich kreuzen)</option></select></div>
  <div data-mode="ema_target"><label>Fester SL in $ (Verlust auf die ganze Position, gilt bis TP1; 0 = kein SL)</label><input type="number" step="0.01" min="0" id="et_sl_usd"></div>
  <div data-mode="ema_target"><label>Ausstieg über zweites EMA-Paar (nur zum Probieren)</label><select class="cfg" id="et_exit"><option value="off">Aus (Ausstieg nur über Gegenkreuzung / TP1)</option><option value="on">An (Trade endet, wenn das zweite Paar gegen die Position kreuzt)</option></select></div>
  <div data-mode="ema_target"><label>Ausstiegs-EMA schnell (z. B. 7)</label><input type="number" step="1" min="1" max="500" id="et_exit_fast"></div>
  <div data-mode="ema_target"><label>Ausstiegs-EMA langsam (z. B. 13)</label><input type="number" step="1" min="1" max="500" id="et_exit_slow"></div>
  <div data-mode="ema_target" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0 6px;">🚪 <b>Ausstieg</b> (nur wenn „An“): Ein <b>Long</b> wird geschlossen, sobald die schnelle Ausstiegs-EMA <b>nach unten</b> durch die langsame kreuzt, ein <b>Short</b> bei Kreuzung <b>nach oben</b> (gleicher Signal-Zeitpunkt und Puffer wie beim Einstieg). Danach bist du <b>flach</b>, bis das Einstiegs-Paar das nächste Signal gibt; die Gegenkreuzung des Einstiegs-Paars dreht weiterhin.</div>
  <div data-mode="ema_target"><label>Puffer gegen Hin-und-her bei „In der Kerze“, in % vom Preis (0 = aus; z. B. 0.02: die EMAs müssen erst um 0,02 % über die Kreuzung hinaus sein, bevor gedreht wird)</label><input type="number" step="0.001" min="0" id="et_cross_buf"></div>
  <div data-mode="ema_target"><label>SL nach TP1: Aufschlag ins Plus in $ (0 = SL genau auf den Einstieg; gerechnet wie TP1 $ auf die ganze Position, höchstens 90 % von TP1 $)</label><input type="number" step="0.01" min="0" id="et_be_plus_usd"></div>
  <div data-mode="ema_target"><label>Einstieg VOR der Kreuzung (EMAs nähern sich schnell)</label><select class="cfg" id="et_pre"><option value="off">Aus (nur echte Kreuzung)</option><option value="on">An (schon vor dem Kreuz einsteigen)</option></select></div>
  <div data-mode="ema_target"><label>Vor-Kreuzung: max. Abstand der EMAs in % vom Preis (z. B. 0.05)</label><input type="number" step="0.001" min="0" id="et_pre_gap"></div>
  <div data-mode="ema_target"><label>Vor-Kreuzung: min. Annäherung je Kerze in % vom Preis (Abstand muss so viel kleiner werden, z. B. 0.01)</label><input type="number" step="0.001" min="0" id="et_pre_speed"></div>
  <div data-mode="ema_target" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0 6px;">⏩ <b>Vor der Kreuzung</b> (nur wenn „An“): Liegt die schnelle EMA noch <b>unter</b> der langsamen, der Abstand ist höchstens so groß wie oben eingestellt <b>und</b> wird von Kerze zu Kerze um mindestens den Annäherungswert kleiner → <b>BUY</b> zum Schlusskurs, bevor es kreuzt (umgekehrt SELL). Je Annäherung nur <b>ein</b> Einstieg; die echte Kreuzung danach wird nicht noch einmal gehandelt. Kreuzt es nie und dreht um, bleibt die Position bis zur Gegenkreuzung offen (kein SL!).</div>
  <div data-mode="ema_target"><label>Richtung</label><select class="cfg" id="et_direction"><option value="both">Long + Short</option><option value="long">Nur Long</option><option value="short">Nur Short</option></select></div>
  <div data-mode="ema_target"><label>Nach Deploy/Neustart selbst starten</label><select class="cfg" id="et_autostart"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="tmo_scalper" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">📈 <b>TMO Scalper</b> (True Momentum Oscillator, drei Zeitrahmen): <b>TMO 1</b> ist der Handelszeitrahmen. <b>BUY</b>, wenn die Main-Linie von TMO 1 über die Signal-Linie kreuzt <b>und</b> TMO 2 aufwärts steht (Main2 &gt; Signal2); <b>SELL</b> umgekehrt. Dazu die Signale von <b>TMO 2</b> (Kreuzung auf TMO 2, TMO 3 muss gleich ausgerichtet sein). Alles bei Kerzenschluss, höhere Zeitrahmen zählen erst nach ihrem Kerzenschluss. <b>Handel:</b> <b>jedes BUY kauft</b> (stockt auf), das <b>erste SELL</b> schließt alles und öffnet Short, und umgekehrt. <b>Ab X $ Gewinn</b> geht der SL auf den Einstieg (Durchschnittspreis). Sonst kein SL und kein TP.</div>
  <div data-mode="tmo_scalper"><label>Chart-Zeitrahmen (die Kerzen oben links in TradingView, auf ihnen wird gehandelt)</label><select class="cfg" id="tm_chart_tf"><option value="">wie TMO 1</option><option value="1m">1 Minute</option><option value="2m">2 Minuten</option><option value="3m">3 Minuten</option><option value="4m">4 Minuten</option><option value="5m">5 Minuten</option><option value="6m">6 Minuten</option><option value="7m">7 Minuten</option><option value="8m">8 Minuten</option><option value="9m">9 Minuten</option><option value="10m">10 Minuten</option><option value="12m">12 Minuten</option><option value="15m">15 Minuten</option><option value="20m">20 Minuten</option><option value="30m">30 Minuten</option><option value="45m">45 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="3h">3 Stunden</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO 1 Zeitrahmen (Handelszeitrahmen, am besten der kleinste)</label><select class="cfg" id="tm_resolution"><option value="1m">1 Minute</option><option value="2m">2 Minuten</option><option value="3m">3 Minuten</option><option value="4m">4 Minuten</option><option value="5m">5 Minuten</option><option value="6m">6 Minuten</option><option value="7m">7 Minuten</option><option value="8m">8 Minuten</option><option value="9m">9 Minuten</option><option value="10m">10 Minuten</option><option value="12m">12 Minuten</option><option value="15m">15 Minuten</option><option value="20m">20 Minuten</option><option value="30m">30 Minuten</option><option value="45m">45 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="3h">3 Stunden</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO 2 Zeitrahmen</label><select class="cfg" id="tm_tf2"><option value="1m">1 Minute</option><option value="2m">2 Minuten</option><option value="3m">3 Minuten</option><option value="4m">4 Minuten</option><option value="5m">5 Minuten</option><option value="6m">6 Minuten</option><option value="7m">7 Minuten</option><option value="8m">8 Minuten</option><option value="9m">9 Minuten</option><option value="10m">10 Minuten</option><option value="12m">12 Minuten</option><option value="15m">15 Minuten</option><option value="20m">20 Minuten</option><option value="30m">30 Minuten</option><option value="45m">45 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="3h">3 Stunden</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO 3 Zeitrahmen</label><select class="cfg" id="tm_tf3"><option value="1m">1 Minute</option><option value="2m">2 Minuten</option><option value="3m">3 Minuten</option><option value="4m">4 Minuten</option><option value="5m">5 Minuten</option><option value="6m">6 Minuten</option><option value="7m">7 Minuten</option><option value="8m">8 Minuten</option><option value="9m">9 Minuten</option><option value="10m">10 Minuten</option><option value="12m">12 Minuten</option><option value="15m">15 Minuten</option><option value="20m">20 Minuten</option><option value="30m">30 Minuten</option><option value="45m">45 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="3h">3 Stunden</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO Länge (Length)</label><input type="number" step="1" min="2" max="200" id="tm_len"></div>
  <div data-mode="tmo_scalper"><label>Calc Length</label><input type="number" step="1" min="1" max="100" id="tm_calc"></div>
  <div data-mode="tmo_scalper"><label>Smooth Length</label><input type="number" step="1" min="1" max="100" id="tm_smooth"></div>
  <div data-mode="tmo_scalper"><label>OB-Extremwert (Schwelle über der SELL zählt, wenn „nur Extremwerte“)</label><input type="number" step="0.5" id="tm_ob"></div>
  <div data-mode="tmo_scalper"><label>OS-Extremwert (Schwelle unter der BUY zählt, wenn „nur Extremwerte“; negativ, z. B. -9)</label><input type="number" step="0.5" id="tm_os"></div>
  <div data-mode="tmo_scalper"><label>Welche Signale handeln</label><select class="cfg" id="tm_src"><option value="both">TMO 1 und TMO 2</option><option value="tmo1">Nur TMO 1 (mit TMO 2 als Filter)</option><option value="tmo2">Nur TMO 2 (mit TMO 3 als Filter)</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO 1: nur Extremwerte (BUY nur unter OS, SELL nur über OB)</label><select class="cfg" id="tm_ext1"><option value="false">Nein, jede Kreuzung</option><option value="true">Ja</option></select></div>
  <div data-mode="tmo_scalper"><label>TMO 2: nur Extremwerte (BUY nur unter OS, SELL nur über OB)</label><select class="cfg" id="tm_ext2"><option value="false">Nein, jede Kreuzung</option><option value="true">Ja</option></select></div>
  <div data-mode="tmo_scalper"><label>Nur das erste BUY/SELL zählt (Wiederholungen in dieselbe Richtung ignorieren)</label><select class="cfg" id="tm_first"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="tmo_scalper"><label>Aufstocken: jedes weitere Signal in dieselbe Richtung kauft nach</label><select class="cfg" id="tm_stack"><option value="true">Ja (jedes BUY kauft, jedes SELL verkauft)</option><option value="false">Nein (nur das erste Signal öffnet)</option></select></div>
  <div data-mode="tmo_scalper"><label>Max. Einstiege je Position (Aufstocken; Sicherung gegen zu große Positionen)</label><input type="number" step="1" min="1" max="50" id="tm_max_entries"></div>
  <div data-mode="tmo_scalper"><label>Fester SL in $ (Verlust auf die ganze Position inkl. Nachkäufe, 0 = aus)</label><input type="number" step="0.1" min="0" id="tm_sl_usd"></div>
  <div data-mode="tmo_scalper"><label>Ab $ Gewinn der Position: SL auf den Einstieg (0 = aus)</label><input type="number" step="0.1" min="0" id="tm_be_usd"></div>
  <div data-mode="tmo_scalper"><label>Richtung</label><select class="cfg" id="tm_direction"><option value="both">Long + Short</option><option value="long">Nur Long</option><option value="short">Nur Short</option></select></div>
  <div data-mode="tmo_scalper"><label>Nach Deploy/Neustart selbst starten</label><select class="cfg" id="tm_autostart"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="phenomenon"><label>Zeitrahmen der Signale</label><select class="cfg" id="ph_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="ph_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="phenomenon"><label>Ausstieg / Verhalten</label><select class="cfg" id="ph_exit"><option value="flip">Wechsel: Gegensignal dreht die Position (BUY↔SELL)</option><option value="signal">Nur Signal: Einstieg nur wenn flach, Ausstieg nur über SL/TP</option></select></div>
  <div data-mode="phenomenon"><label>Richtung</label><select class="cfg" id="ph_direction"><option value="both">Long + Short</option><option value="long">Nur Long</option><option value="short">Nur Short</option></select></div>
  <div data-mode="phenomenon"><label>Nur Wechsel Long/Short (gleiches Signal wie das letzte ignorieren)</label><select class="cfg" id="ph_alternate"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="phenomenon"><label>Nach Deploy/Neustart selbst starten</label><select class="cfg" id="ph_autostart"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="phenomenon"><label>RSI-Länge</label><input type="number" step="1" id="ph_rsi_len"></div>
  <div data-mode="phenomenon"><label>Unteres Level (Kauf-Divergenz darunter / Sell-Kreuzung)</label><input type="number" step="0.5" id="ph_lvl_low"></div>
  <div data-mode="phenomenon"><label>Oberes Level (Verkaufs-Divergenz darüber / Buy-Kreuzung)</label><input type="number" step="0.5" id="ph_lvl_high"></div>
  <div data-mode="phenomenon"><label>Punkt 2 muss AUCH jenseits des Levels liegen</label><select class="cfg" id="ph_req_both"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="phenomenon"><label>Pivot links (Kerzen)</label><input type="number" step="1" id="ph_piv_left"></div>
  <div data-mode="phenomenon"><label>Pivot rechts (Kerzen)</label><input type="number" step="1" id="ph_piv_right"></div>
  <div data-mode="phenomenon"><label>Max. Kerzen von Punkt 1 bis zum letzten Punkt</label><input type="number" step="1" id="ph_max_gap"></div>
  <div data-mode="phenomenon"><label>Max. Kerzen Warten auf die Level-Kreuzung nach Punkt 2</label><input type="number" step="1" id="ph_max_wait"></div>
  <div data-mode="phenomenon"><label>Größe eines „großen Punkts“ zwischen Punkt 1 und 2 (RSI-Punkte)</label><input type="number" step="0.5" id="ph_big_pt"></div>
  <div data-mode="phenomenon"><label>Stop-Loss ($ Verlust der Position, 0 = aus)</label><input type="number" step="0.5" id="ph_sl_usd"></div>
  <div data-mode="phenomenon"><label>Take-Profit</label><select class="cfg" id="ph_tp_mode"><option value="single">Ein TP</option><option value="partial">Teil-TPs (TP1/TP2/TP3 verkaufen je einen Teil)</option></select></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="single"><label>TP ($ Gewinn der Position, 0 = aus)</label><input type="number" step="0.5" id="ph_tp_usd"></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="partial"><label>TP1 $ (Teilprofit)</label><input type="number" step="0.5" id="ph_tp1_usd"></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="partial"><label>TP1 Teilverkauf %</label><input type="number" step="1" id="ph_tp1_pct"></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="partial"><label>TP2 $ (Teilprofit)</label><input type="number" step="0.5" id="ph_tp2_usd"></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="partial"><label>TP2 Teilverkauf % der Restposition</label><input type="number" step="1" id="ph_tp2_pct"></div>
  <div data-mode="phenomenon" data-requires="ph_tp_mode" data-requires-value="partial"><label>TP3 $ (schließt den Rest)</label><input type="number" step="0.5" id="ph_tp3_usd"></div>
  <div data-mode="phenomenon"><label>Break-Even ab $ Gewinn (0 = aus)</label><input type="number" step="0.5" id="ph_be_usd"></div>
  <div data-mode="phenomenon"><label>Break-Even Aufschlag $</label><input type="number" step="0.1" id="ph_be_plus_usd"></div>
  <div data-mode="recovery_zones"><label>Zonen-Zeitrahmen (Zonen entstehen hier; Signale kommen vom Zeitrahmen oben)</label><select class="cfg" id="rz_zone_resolution"><option value="same">Wie der Signal-Zeitrahmen</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="recovery_zones"><label>Einstieg auf SWEEP RECLAIM</label><select class="cfg" id="rz_trade_recl"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones"><label>Einstieg auf REJECTION</label><select class="cfg" id="rz_trade_rej"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones"><label>Einstieg auf bestätigten Hold ◆</label><select class="cfg" id="rz_trade_hold"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="recovery_zones"><label>Nur Signale ab Score (0 = alle)</label><input type="number" step="0.5" min="0" max="10" id="rz_strong_min"></div>
  <div data-mode="recovery_zones"><label>Nach Deploy/Neustart selbst starten</label><select class="cfg" id="rz_autostart"><option value="true">Ja</option><option value="false">Nein (per Start-Knopf)</option></select></div>
  <div data-mode="recovery_zones"><label>Nur Wechsel Long/Short</label><select class="cfg" id="rz_alternate"><option value="false">Nein</option><option value="true">Ja</option></select></div>
  <div data-mode="recovery_zones"><label>Stop-Loss</label><select class="cfg" id="rz_sl_mode"><option value="usd">Fester Verlust in $</option><option value="zone">Hinter dem Sweep / der Zone</option></select></div>
  <div data-mode="recovery_zones" data-requires="rz_sl_mode" data-requires-value="usd"><label>SL ($ Verlust der Position, 0 = aus)</label><input type="number" step="0.5" min="0" id="rz_sl_usd"></div>
  <div data-mode="recovery_zones" data-requires="rz_sl_mode" data-requires-value="zone"><label>SL-Puffer hinter dem Sweep-Tief bzw. fernen Zonenrand (%)</label><input type="number" step="0.01" min="0" id="rz_sl_buf_pct"></div>
  <div data-mode="recovery_zones"><label>TP an der Gegenzone</label><select class="cfg" id="rz_zone_tp"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones" data-requires="rz_zone_tp" data-requires-value="true"><label>TP1 Teilverkauf % (halber Weg zur Gegenzone)</label><input type="number" step="1" min="1" max="100" id="rz_tp1_pct"></div>
  <div data-mode="recovery_zones" data-requires="rz_zone_tp" data-requires-value="true"><label>SL nach TP1: Einstieg + $ im Plus</label><input type="number" step="0.05" min="0" id="rz_be_plus_usd"></div>
  <div data-mode="recovery_zones" data-requires="rz_zone_tp" data-requires-value="false"><label>TP ($ Gewinn der Position, 0 = aus)</label><input type="number" step="0.5" min="0" id="rz_tp_usd"></div>
  <details data-mode="recovery_zones" style="grid-column:1/-1; margin-top:6px;"><summary style="cursor:pointer; font-size:13px; padding:6px 0;">⚙️ Erweitert (Zonen, Score, RSI, Gewichte – Pine-Feineinstellungen, die Standardwerte passen)</summary>
  <div style="display:grid; grid-template-columns:repeat(auto-fill,minmax(210px,1fr)); gap:12px; margin-top:8px;">
  <div data-mode="recovery_zones"><label>Min. Signal-Score</label><input type="number" step="0.5" min="0" max="10" id="rz_sig_min"></div>
  <div data-mode="recovery_zones"><label>Min. Zonen-Score für Signale</label><input type="number" step="0.5" min="0" max="10" id="rz_sig_zone_min"></div>
  <div data-mode="recovery_zones"><label>Zonen-Seite</label><select class="cfg" id="rz_side"><option value="both">Beide</option><option value="demand">Nur Demand (Long)</option><option value="supply">Nur Supply (Short)</option></select></div>
  <div data-mode="recovery_zones"><label>Pivot links (Kerzen)</label><input type="number" step="1" min="2" max="50" id="rz_left"></div>
  <div data-mode="recovery_zones"><label>Pivot rechts (Kerzen)</label><input type="number" step="1" min="1" max="20" id="rz_right"></div>
  <div data-mode="recovery_zones"><label>Min. Pivot-Volumen-Rang (%)</label><input type="number" step="1" min="0" max="100" id="rz_min_vol"></div>
  <div data-mode="recovery_zones"><label>Volumen-Rang-Fenster</label><input type="number" step="1" min="10" max="500" id="rz_vol_hi_len"></div>
  <div data-mode="recovery_zones"><label>Zonenhöhe</label><select class="cfg" id="rz_height_mode"><option value="atr">Normalisierte ATR</option><option value="band">Volumen-Docht-Band</option></select></div>
  <div data-mode="recovery_zones"><label>Normalisierte Höhe (ATR)</label><input type="number" step="0.05" min="0.05" max="10" id="rz_height_atr"></div>
  <div data-mode="recovery_zones"><label>Band Min-Höhe (ATR)</label><input type="number" step="0.05" min="0.05" max="5" id="rz_min_h"></div>
  <div data-mode="recovery_zones"><label>Band Max-Höhe (ATR)</label><input type="number" step="0.05" min="0.1" max="10" id="rz_max_h"></div>
  <div data-mode="recovery_zones"><label>ATR-Länge</label><input type="number" step="1" min="5" max="500" id="rz_atr_len"></div>
  <div data-mode="recovery_zones"><label>Max. Zonen live</label><input type="number" step="1" min="2" max="120" id="rz_max_zones"></div>
  <div data-mode="recovery_zones"><label>Max. Zonen-Lebensdauer (Kerzen)</label><input type="number" step="10" min="50" max="5000" id="rz_max_life"></div>
  <div data-mode="recovery_zones"><label>Min. Zonenabstand (ATR)</label><input type="number" step="0.1" min="0" max="10" id="rz_merge_atr"></div>
  <div data-mode="recovery_zones"><label>Bruch-Toleranz (ATR)</label><input type="number" step="0.05" min="0" max="5" id="rz_break_tol"></div>
  <div data-mode="recovery_zones"><label>Gebrochene Zonen in Breaker umkehren</label><select class="cfg" id="rz_flip"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones"><label>Recovery-Ziel (ATR hinter der Zone)</label><input type="number" step="0.1" min="0.2" max="6" id="rz_rec_atr"></div>
  <div data-mode="recovery_zones"><label>Test-Fenster (Kerzen)</label><input type="number" step="1" min="3" max="200" id="rz_test_win"></div>
  <div data-mode="recovery_zones"><label>Sweep-Tiefe (ATR hinter dem fernen Rand)</label><input type="number" step="0.01" min="0.02" max="4" id="rz_sweep_atr"></div>
  <div data-mode="recovery_zones"><label>Sweep-Reclaim-Close</label><select class="cfg" id="rz_reclaim"><option value="far">Ferner Rand</option><option value="mid">Mittellinie</option><option value="near">Naher Rand</option></select></div>
  <div data-mode="recovery_zones"><label>Rejection-Docht min. (Anteil der Kerze)</label><input type="number" step="0.05" min="0.1" max="0.95" id="rz_wick_min"></div>
  <div data-mode="recovery_zones"><label>RSI-Extrem für Signale verlangen</label><select class="cfg" id="rz_rsi_on"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones"><label>RSI-Länge</label><input type="number" step="1" min="2" max="100" id="rz_rsi_len"></div>
  <div data-mode="recovery_zones"><label>RSI-Extrem-Fenster</label><input type="number" step="1" min="1" max="60" id="rz_rsi_win"></div>
  <div data-mode="recovery_zones"><label>RSI überverkauft ≤</label><input type="number" step="1" min="5" max="50" id="rz_rsi_os"></div>
  <div data-mode="recovery_zones"><label>RSI überkauft ≥</label><input type="number" step="1" min="50" max="95" id="rz_rsi_ob"></div>
  <div data-mode="recovery_zones"><label>Zonen-Gewicht · Pivot-Volumen</label><input type="number" step="0.05" min="0" max="1" id="rz_w_vol"></div>
  <div data-mode="recovery_zones"><label>Zonen-Gewicht · Abgang</label><input type="number" step="0.05" min="0" max="1" id="rz_w_dep"></div>
  <div data-mode="recovery_zones"><label>Zonen-Gewicht · Verteidigung</label><input type="number" step="0.05" min="0" max="1" id="rz_w_def"></div>
  <div data-mode="recovery_zones"><label>Zonen-Gewicht · Confluence & Sweeps</label><input type="number" step="0.05" min="0" max="1" id="rz_w_swp"></div>
  <div data-mode="recovery_zones"><label>Confluences + Reclaims für vollen Wert</label><input type="number" step="0.5" min="1" max="20" id="rz_sweep_norm"></div>
  <div data-mode="recovery_zones"><label>Zonen-Score nachlassen, wenn ignoriert</label><select class="cfg" id="rz_decay_on"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="recovery_zones"><label>Voller Verfall nach (Leerlauf-Kerzen)</label><input type="number" step="10" min="20" max="5000" id="rz_decay_bars"></div>
  <div data-mode="recovery_zones"><label>Verfalls-Untergrenze</label><input type="number" step="0.05" min="0.1" max="1" id="rz_decay_floor"></div>
  <div data-mode="recovery_zones"><label>Volumen-Basislänge</label><input type="number" step="1" min="2" max="500" id="rz_vol_len"></div>
  <div data-mode="recovery_zones"><label>Grab-Tiefe Referenz (ATR)</label><input type="number" step="0.1" min="0.2" max="6" id="rz_depth_ref"></div>
  <div data-mode="recovery_zones"><label>Reclaim-Versatz Referenz (ATR)</label><input type="number" step="0.1" min="0.1" max="6" id="rz_disp_ref"></div>
  <div data-mode="recovery_zones"><label>Volumen-Spitze Referenz (x)</label><input type="number" step="0.1" min="1.1" max="8" id="rz_vol_ref"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Grab-Tiefe</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_depth"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Rejection-Docht</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_wick"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Volumen-Spitze</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_vol"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Zonen-Score</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_base"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Versatz</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_disp"></div>
  <div data-mode="recovery_zones"><label>Signal-Gewicht · Tempo</label><input type="number" step="0.1" min="0" max="3" id="rz_tw_speed"></div>
  </div></details>
  <div data-mode="ema_angle"><label>Zeitrahmen</label><select class="cfg" id="ea_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="ea_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;"></div>
  <div data-mode="ema_angle"><label>EMA-Länge</label><input type="number" step="1" min="1" max="500" id="ea_ema_len"></div>
  <div data-mode="ema_angle"><label>Winkel über X Kerzen</label><input type="number" step="1" min="1" max="100" id="ea_lookback"></div>
  <div data-mode="ema_angle"><label>Winkel-Skalierung</label><input type="number" step="0.5" min="0.1" id="ea_factor"></div>
  <div data-mode="ema_angle"><label>Signal ab Winkel (Grad)</label><input type="number" step="1" min="1" max="89" id="ea_entry_deg"></div>
  <div data-mode="ema_angle"><label>ATR-Länge</label><input type="number" step="1" min="1" max="200" id="ea_atr_len"></div>
  <div data-mode="ema_angle"><label>Richtung</label><select class="cfg" id="ea_direction"><option value="both">Long und Short</option><option value="long">Nur Long</option><option value="short">Nur Short</option></select></div>
  <div data-mode="ema_angle"><label>Umdrehen (Long-Signal = Short und umgekehrt)</label><select class="cfg" id="ea_invert"><option value="false">Nein</option><option value="true">Ja (invertiert)</option></select></div>
  <div data-mode="ema_angle"><label>Ausstieg</label><select class="cfg" id="ea_exit_mode"><option value="flip">Wechsel bei Gegensignal (Long ↔ Short)</option><option value="angle">Winkel-Ausstieg (Winkel fällt zurück auf die Ausstiegs-Schwelle)</option><option value="sltp_only">Nur SL/TP (Gegensignal ignorieren)</option></select></div>
  <div data-mode="ema_angle"><label>Winkel-Ausstieg bei Grad (nur im Modus Winkel-Ausstieg, 0 = Nulllinie)</label><input type="number" step="1" min="-89" max="89" id="ea_exit_deg"></div>
  <div data-mode="ema_angle"><label>SL ($ Verlust der Position, 0 = aus)</label><input type="number" step="0.5" min="0" id="ea_sl_usd"></div>
  <div data-mode="ema_angle"><label>Immer nur Wechsel (Long → Short → Long, ein gleiches Signal wie das letzte wird ignoriert)</label><select class="cfg" id="ea_alternate"><option value="true">Ja (wie im Pine-Script)</option><option value="false">Nein (jedes Signal zählt)</option></select></div>
  <div data-mode="ema_angle"><label>Heikin-Ashi-Kerzen (EMA, ATR und Winkel werden auf Heikin-Ashi-Kerzen gerechnet)</label><select class="cfg" id="ea_heikin"><option value="false">Nein (normale Kerzen)</option><option value="true">Ja (Heikin Ashi)</option></select></div>
  <div data-mode="ema_angle"><label>Signal-Zeitpunkt</label><select class="cfg" id="ea_instant"><option value="true">Sofort (schon beim Kreuzen während der laufenden Kerze, schnelle Wechsel)</option><option value="false">Erst bei Kerzenschluss</option></select></div>
  <div data-mode="ema_angle"><label>Immer im Trade (nach Ausstieg sofort Gegenrichtung)</label><select class="cfg" id="ea_always_in"><option value="off">Aus</option><option value="sl">Nach SL / Break-Even</option><option value="all">Nach SL, Break-Even und TP</option></select></div>
  <div data-mode="ema_angle"><label>Take-Profit-Modus</label><select class="cfg" id="ea_tp_mode"><option value="single">Ein TP (Wert unten)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3)</option></select></div>
  <div data-mode="ema_angle"><label>Ein-TP ($ Gewinn der Position, 0 = aus)</label><input type="number" step="0.5" min="0" id="ea_tp_usd"></div>
  <div data-mode="ema_angle"><label>TP1 ($ Gewinn)</label><input type="number" step="0.5" min="0" id="ea_tp1_usd"></div>
  <div data-mode="ema_angle"><label>TP1 Teilverkauf %</label><input type="number" step="1" min="1" max="100" id="ea_tp1_pct"></div>
  <div data-mode="ema_angle"><label>TP2 ($ Gewinn, größer als TP1)</label><input type="number" step="0.5" min="0" id="ea_tp2_usd"></div>
  <div data-mode="ema_angle"><label>TP2 Teilverkauf % der Restposition</label><input type="number" step="1" min="1" max="100" id="ea_tp2_pct"></div>
  <div data-mode="ema_angle"><label>TP3 ($ Gewinn, schließt den Rest)</label><input type="number" step="0.5" min="0" id="ea_tp3_usd"></div>
  <div data-mode="ema_angle"><label>Nach TP1: SL auf Einstieg</label><select class="cfg" id="ea_be_after_tp1"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="ema_angle"><label>Nach TP2: SL auf TP1</label><select class="cfg" id="ea_sl_to_tp1_on_tp2"><option value="true">Ja</option><option value="false">Nein</option></select></div>
  <div data-mode="ema_angle"><label>Break-Even: SL auf Einstieg ab Gewinn $ (0 = aus)</label><input type="number" step="0.5" min="0" id="ea_be_trigger_usd"></div>
  <div data-mode="ema_angle"><label>Break-Even Aufschlag $ ins Plus</label><input type="number" step="0.1" min="0" id="ea_be_plus_usd"></div>
  <div data-mode="ema_angle"><label>Break-Even wenn der Winkel unter … ° fällt (0 = aus; z.B. 10 → SL auf Einstieg, sobald der Winkel von oben unter 10° kreuzt UND die Position im Plus ist; Short gespiegelt)</label><input type="number" step="1" min="0" max="89" id="ea_be_deg"></div>
  <div data-mode="green_grid" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🟩 <b>Green Block Grid</b>: Die Zonen sind die grünen (oder gelben) Blöcke. <b>Berührt der Kurs eine Zone</b>, kauft der Bot (bei „Beide“: von oben in die Zone gefallen = Long, von unten angestiegen = Short). Liegt die Position im Minus und der Kurs berührt eine <b>weitere, noch nicht benutzte Zone</b>, wird nachgekauft (bis zum Maximum). Berührt der Kurs <b>wieder eine Zone</b> und die <b>Gesamtposition ist im Plus</b>, wird <b>alles</b> verkauft - sonst wartet der Bot auf die nächste Zone. Jeder Kauf = Margin × Hebel. Kein fester SL (optional Notausstieg unten). Live zählt der Lighter-Preis, der Backtest rechnet aus dem Kerzenverlauf.</div>
  <div data-mode="green_grid"><label>Richtung</label><select class="cfg" id="gg_direction"><option value="both">Beide (von oben in die Zone = Long, von unten = Short)</option><option value="long_only">Nur Long (jede Zonen-Berührung kauft)</option><option value="short_only">Nur Short (jede Zonen-Berührung verkauft)</option></select></div>
  <div data-mode="green_grid"><label>Zonen-Stufe</label><select class="cfg" id="gg_level"><option value="green">Grün (grobe Zonen)</option><option value="yellow">Gelb (10× feinere Zonen)</option></select></div>
  <div data-mode="green_grid"><label>Zonen-Breite (Faktor, 0,1 = dünne Zone, 1,0 = wie im Pine-Block)</label><input type="number" step="0.05" min="0.01" max="5" id="gg_width"></div>
  <div data-mode="green_grid"><label>Zonen-Feinheit verschieben (Dekaden, +1 = gröber, -1 = feiner)</label><input type="number" step="1" min="-2" max="2" id="gg_fine_shift"></div>
  <div data-mode="green_grid"><label>Max. Käufe je Position (1 = nur der Erst-Kauf, danach Nachkäufe an weiteren Zonen)</label><input type="number" step="1" min="1" max="50" id="gg_max_entries"></div>
  <div data-mode="green_grid"><label>Mindestgewinn ($) der Gesamtposition, damit an einer Zone verkauft wird (0 = jeder Gewinn über 0)</label><input type="number" step="0.1" min="0" id="gg_min_profit_usd"></div>
  <div data-mode="green_grid"><label>Notausstieg bei Verlust ($ der Gesamtposition, 0 = aus, so wie vom Grid gewünscht kein SL)</label><input type="number" step="1" min="0" id="gg_sl_usd"></div>
  <div data-mode="green_grid"><label>Zeitrahmen für Backtest und Chart (live zählt der Preis)</label><select class="cfg" id="gg_resolution"><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option></select></div>
  <div data-mode="green_block" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🟩 <b>Green Block EMA</b> (eigener Pine-Indikator): Um den Kurs liegen „grüne Blöcke“ in festen Preisstufen. Kreuzt die EMA die <b>obere Linie</b> eines Blocks nach oben, ist das <b>BUY (LONG)</b>; kreuzt sie die <b>untere Linie</b> eines Blocks nach unten, ist das <b>SELL (SHORT)</b>. Signal erst bei Kerzenschluss. Gegensignal dreht die Position (Wechsel), dazu SL, Break-Even und Teil-TPs.</div>
  <div data-mode="green_block"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="gb_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="gb_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="green_block"><label>Block-Stufe (Grün = grobe Blöcke mit TP-Optionen; Gelb = 10× feinere Blöcke, NUR Wechsel-Modus ohne TP, dazu fester $-SL und „Break-Even bei Gewinn ($)“ = SL auf Einstieg)</label><select class="cfg" id="gb_level"><option value="green">Grün</option><option value="yellow">Gelb (nur Wechsel, SL auf Einstieg bei Wert)</option></select></div>
  <div data-mode="green_block"><label>Signal umdrehen (invertiert): BUY-Signal eröffnet SHORT, SELL-Signal eröffnet LONG</label><select class="cfg" id="gb_invert"><option value="false">Aus (BUY = Long, SELL = Short)</option><option value="true">An (BUY = Short, SELL = Long)</option></select></div>
  <div data-mode="green_block"><label>🌊 Wellenanker-Filter: Wellenanker über 0 → nur SHORT erlaubt, unter 0 → nur LONG erlaubt, sonst kein Trade (ein gesperrtes Gegensignal schließt die Position nur, ohne neu zu öffnen)</label><select class="cfg" id="gb_wf_on"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Wellenanker-Zeitrahmen (leer = wie die Strategie; es zählt die letzte abgeschlossene Kerze)</label><select class="cfg" id="gb_wf_tf"><option value="">Wie die Strategie</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="100m">100 Minuten</option><option value="110m">110 Minuten</option><option value="120m">120 Minuten</option><option value="130m">130 Minuten</option><option value="140m">140 Minuten</option><option value="150m">150 Minuten</option><option value="160m">160 Minuten</option><option value="170m">170 Minuten</option><option value="180m">180 Minuten</option><option value="190m">190 Minuten</option><option value="200m">200 Minuten</option><option value="210m">210 Minuten</option><option value="220m">220 Minuten</option><option value="230m">230 Minuten</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Welche Linie gegen Null prüfen</label><select class="cfg" id="gb_wf_line"><option value="wt2">wt2 (Signallinie, wie die Zonen im Wellenanker)</option><option value="wt1">wt1 (Welle)</option></select></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Wellenanker Kanal-Länge (Standard 10)</label><input type="number" step="1" min="1" id="gb_wf_n1"></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Wellenanker Durchschnitt-Länge (Standard 21)</label><input type="number" step="1" min="1" id="gb_wf_n2"></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Wellenanker Signallinien-Glättung (Standard 4)</label><input type="number" step="1" min="1" id="gb_wf_sig"></div>
  <div data-mode="green_block" data-requires="gb_wf_on" data-requires-value="true"><label>Wellenanker Wellen-Skalierung (Standard 1,35)</label><input type="number" step="0.05" min="0.1" max="5" id="gb_wf_scale"></div>
  <div data-mode="green_block"><label>EMA-Länge (Pine: 9)</label><input type="number" step="1" min="1" id="gb_ema_len"></div>
  <div data-mode="green_block"><label>Signal-Zeitpunkt</label><select class="cfg" id="gb_instant"><option value="true">Sofort: sobald die EMA während der laufenden Kerze die Linie kreuzt</option><option value="false">Erst bei Kerzenschluss</option></select></div>
  <div data-mode="green_block"><label>SL relativ zum echten Einstieg (nur mit „SL an der Linie“: der Puffer gilt ab dem tatsächlichen Fill statt ab der Linie)</label><select class="cfg" id="gb_sl_fill"><option value="true">An</option><option value="false">Aus (SL fest an der Linie)</option></select></div>
  <div data-mode="green_block"><label>Backtest: realistischer Einstieg (Kurslücke → Einstieg zum Eröffnungskurs statt an der Linie)</label><select class="cfg" id="gb_real_entry"><option value="true">An (realistisch, wie eine Stop-Order)</option><option value="false">Aus (genau an der Linie, optimistisch)</option></select></div>
  <div data-mode="green_block"><label>Nur abwechselnd BUY / SELL (Pine: an)</label><select class="cfg" id="gb_only_flip"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="green_block"><label>Block-Feinheit verschieben (Dekaden, +1 = gröbere Blöcke, -1 = feinere; Pine: 0)</label><input type="number" step="1" min="-2" max="2" id="gb_fine_shift"></div>
  <div data-mode="green_block"><label>Blockbreite (Faktor, Pine: 1,0)</label><input type="number" step="0.1" min="0.1" max="5" id="gb_width"></div>
  <div data-mode="green_block"><label>Ausstieg</label><select class="cfg" id="gb_exit_mode"><option value="flip">Wechsel: Gegensignal dreht die Position (BUY↔SELL in einer Order)</option><option value="sltp_only">Nur SL/TP (Gegensignale ignoriert)</option></select></div>
  <div data-mode="green_block"><label>Richtung</label><select class="cfg" id="gb_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="green_block"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="gb_sl_usd"></div>
  <div data-mode="green_block"><label>Break-Even bei Gewinn ($): erreicht die Position diesen Gewinn, springt der SL auf den Einstieg (0 = aus)</label><input type="number" step="0.5" min="0" id="gb_be_trigger_usd"></div>
  <div data-mode="green_block"><label>Immer im Trade (direkter Wechsel nach Ausstieg)</label><select class="cfg" id="gb_always_in"><option value="off">Aus (nach SL/TP flach bis zum nächsten Signal)</option><option value="sl">Nach SL / Break-Even sofort Gegenrichtung</option><option value="all">Nach jedem SL / Break-Even / TP sofort Gegenrichtung</option></select></div>
  <div data-mode="green_block"><label>Break-Even Aufschlag ($ ins Plus): der Break-Even-SL liegt um diesen Gewinn über (Long) bzw. unter (Short) dem Einstieg, damit er nicht leicht im Minus ausstoppt (0 = genau Einstieg)</label><input type="number" step="0.1" min="0" id="gb_be_plus_usd"></div>
  <div data-mode="green_block"><label>SL an der Trigger-Linie</label><select class="cfg" id="gb_sl_line"><option value="false">Aus (nur fester $-SL)</option><option value="true">An: Long-SL unter der oberen Linie, Short-SL über der unteren Linie</option></select></div>
  <div data-mode="green_block"><label>Abstand zur Linie ($): SL liegt um diesen Verlust-Betrag jenseits der Linie (0 = direkt auf der Linie)</label><input type="number" step="0.1" min="0" id="gb_sl_line_buf_usd"></div>
  <div data-mode="green_block"><label>Take-Profit-Art</label><select class="cfg" id="gb_tp_mode"><option value="single">Ein TP (schließt alles)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3, feste $-Werte)</option><option value="zones">Zonen: TP1 = Mitte bis zur nächsten Zone, TP2 = Mitte der Zone danach, Rest läuft bis Gegensignal</option></select></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-value="single"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="gb_tp_usd"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-value="partial"><label>TP1 ($ Gewinn der ganzen Position, 0 = aus)</label><input type="number" step="0.1" min="0" id="gb_tp1_usd"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-not="single"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="100" id="gb_tp1_pct"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-value="partial"><label>TP2 ($ Gewinn, muss größer als TP1 sein, 0 = aus)</label><input type="number" step="0.1" min="0" id="gb_tp2_usd"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-not="single"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="100" id="gb_tp2_pct"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-value="partial"><label>TP3 ($ Gewinn, muss größer als TP2 sein, 0 = aus) - schließt den Rest</label><input type="number" step="0.1" min="0" id="gb_tp3_usd"></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-not="single"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="gb_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="green_block" data-requires="gb_tp_mode" data-requires-not="single"><label>SL auf TP1 nach TP2</label><select class="cfg" id="gb_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="green_block"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="gb_sl_cooldown_seconds"></div>
  <div data-mode="pivot_reversal" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">🔀 <b>Pivot Reversal</b> (Pine „ACW Pivot Reversal v3“): Der Bot merkt sich das letzte <b>Pivot-Hoch</b> und <b>Pivot-Tief</b>. Bricht eine Kerze über das Pivot-Hoch aus, ist das <b>BUY (LONG)</b>, bricht sie unter das Pivot-Tief, ist das <b>SELL (SHORT)</b> – Signale kommen nur abwechselnd. Der Bot wertet nur geschlossene Kerzen aus und dreht die Position in <b>einer</b> Order (Flip). Kerzenart wählbar: normal, <b>Heikin-Ashi</b> oder <b>Renko</b> (die Signale werden auf diesen Kerzen berechnet, SL/TP laufen auf den echten Preisen).</div>
  <div data-mode="pivot_reversal"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="pv_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="pv_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="pivot_reversal"><label>Pivot links (Pine: 1)</label><input type="number" step="1" min="1" id="pv_left"></div>
  <div data-mode="pivot_reversal"><label>Pivot rechts (Pine: 1; größer = Pivot später bestätigt)</label><input type="number" step="1" min="1" id="pv_right"></div>
  <div data-mode="pivot_reversal"><label>Puffer über/unter dem Pivot in % (ersetzt Pine „mintick“, 0 = Level selbst)</label><input type="number" step="0.01" min="0" id="pv_buffer_pct"></div>
  <div data-mode="pivot_reversal"><label>Kerzenart für die Signale</label><select class="cfg" id="pv_candle_type"><option value="normal">Normal</option><option value="heikinashi">Heikin-Ashi</option><option value="renko">Renko</option></select></div>
  <div data-mode="pivot_reversal"><label>Renko: Ziegelgröße nach</label><select class="cfg" id="pv_renko_mode"><option value="atr">ATR × Faktor</option><option value="pct">Prozent vom Kurs</option></select></div>
  <div data-mode="pivot_reversal"><label>Renko: ATR-Länge (nur bei „ATR × Faktor“)</label><input type="number" step="1" min="1" id="pv_renko_atr_len"></div>
  <div data-mode="pivot_reversal"><label>Renko: ATR-Faktor (Ziegelgröße = ATR × Faktor)</label><input type="number" step="0.1" min="0.05" id="pv_renko_mult"></div>
  <div data-mode="pivot_reversal"><label>Renko: Ziegelgröße in % vom Kurs (nur bei „Prozent“)</label><input type="number" step="0.01" min="0.001" id="pv_renko_pct"></div>
  <div data-mode="pivot_reversal"><label>Gegensignal (Flip) nur im Plus ausführen (im Minus wartet der Bot auf das nächste Signal oder den SL)</label><select class="cfg" id="pv_profit_only_close"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="pivot_reversal"><label>Ausstieg</label><select class="cfg" id="pv_exit_mode"><option value="flip">Gegensignal = Flip (BUY↔SELL in einer Order)</option><option value="sltp_only">Nur SL/TP (Gegensignale ignoriert)</option></select></div>
  <div data-mode="pivot_reversal"><label>Richtung</label><select class="cfg" id="pv_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="pivot_reversal"><label>Break-Even bei Gewinn ($): erreicht die Position diesen Gewinn, springt der SL auf den Einstieg (0 = aus). Danach schließt sie am Gegensignal – oder früher am Einstieg, falls der Kurs zurückkommt</label><input type="number" step="0.5" min="0" id="pv_be_trigger_usd"></div>
  <div data-mode="pivot_reversal"><label>Stop-Loss (fester $-Verlust der Position, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="pv_sl_usd"></div>
  <div data-mode="pivot_reversal"><label>Take-Profit (fester $-Gewinn der Position, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="pv_tp_usd"></div>
  <div data-mode="pivot_reversal"><label>Take-Profit-Art</label><select class="cfg" id="pv_tp_mode"><option value="single">Ein TP (schließt alles)</option><option value="partial">Teil-TPs (TP1 / TP2 / TP3)</option></select></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>TP1 ($ Gewinn der ganzen Position, 0 = aus)</label><input type="number" step="0.1" min="0" id="pv_tp1_usd"></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>TP1 Teilverkauf (% der Position)</label><input type="number" step="1" min="1" max="100" id="pv_tp1_pct"></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>TP2 ($ Gewinn, muss größer als TP1 sein, 0 = aus)</label><input type="number" step="0.1" min="0" id="pv_tp2_usd"></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>TP2 Teilverkauf (% der verbleibenden Position)</label><input type="number" step="1" min="1" max="100" id="pv_tp2_pct"></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>TP3 ($ Gewinn, muss größer als TP2 sein, 0 = aus) - schließt den Rest</label><input type="number" step="0.1" min="0" id="pv_tp3_usd"></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="pv_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="pivot_reversal" data-requires="pv_tp_mode" data-requires-value="partial"><label>SL auf TP1 nach TP2</label><select class="cfg" id="pv_sl_to_tp1_on_tp2"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="pivot_reversal"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="pv_sl_cooldown_seconds"></div>

  <div data-mode="lsob" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📦 <b>LSOB</b> (Regeln aus dem Bootcamp-Video): <b>Sweep</b> (neues Tief/Hoch) → 1–2 Reaktionskerzen → <b>Box</b> um die extreme Kerze → <b>Ausbruch</b> (Kerze schließt jenseits der Box) → <b>Retest</b> (Docht sticht hinein und/oder Körper schließt am Rand, höchstens 10 % der Boxhöhe tief, tiefer = ungültig) → <b>Ablehnungskerze</b> mit Docht (Long: unten) → Einstieg zum <b>Open der nächsten Kerze</b>. <b>SL</b> = Boxende oder Docht der Ablehnungskerze (wählbar), <b>TP</b> = Risiko × RR (1:2), bei halbem Weg SL auf Einstieg (+ Aufschlag für Gebühren). Mindest-TP-Abstand 0,5 %, optional Handelszeit. Nicht enthalten: Risiko-Positionsgröße, Limit-TP, Widerstands-Filter. Kein Signal-Ausstieg.
  </div>
  <div data-mode="lsob"><label>Zeitrahmen (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="lb_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="custom">Eigene Minuten...</option></select>
    <input type="number" step="1" min="1" id="lb_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="lsob"><label>Pivot links (Kerzen; die Kerze muss das tiefste/höchste dieser Kerzen davor sein)</label><input type="number" step="1" min="1" id="lb_pivot_left"></div>
  <div data-mode="lsob"><label>Pivot rechts (Bestätigung, Kerzen)</label><input type="number" step="1" min="1" id="lb_pivot_right"></div>
  <div data-mode="lsob"><label>Nur „neues“ Tief/Hoch (muss unter dem vorigen Tief bzw. über dem vorigen Hoch liegen)</label><select class="cfg" id="lb_require_sweep"><option value="true">An</option><option value="false">Aus (jeder Pivot macht eine Box)</option></select></div>
  <div data-mode="lsob"><label>Box aus</label><select class="cfg" id="lb_box_mode"><option value="range">ganzer Kerze (Tief bis Hoch)</option><option value="body">nur Kerzenkörper</option></select></div>
  <div data-mode="lsob"><label>Einstieg, wenn der Kurs …</label><select class="cfg" id="lb_entry_mode"><option value="both">in die Box sticht ODER in ihr schließt</option><option value="touch">nur in die Box sticht (Docht)</option><option value="close_in">nur in der Box schließt</option></select></div>
  <div data-mode="lsob"><label>Invalidierungs-Toleranz (% der Boxhöhe: so weit darf der Schluss über das Boxende hinaus, bevor die Box gebrochen ist; Original: 20)</label><input type="number" step="1" min="0" id="lb_inval_tol_pct"></div>
  <div data-mode="lsob"><label>Retest-Toleranz (max. Tiefe des Schlusses in der Box, % der Boxhöhe; Video/Original: 10, tiefer = Box ungültig)</label><input type="number" step="1" min="0" id="lb_retest_tol_pct"></div>
  <div data-mode="lsob"><label>Strenge Docht-Invalidierung (schon ein Docht jenseits der Toleranz bricht die Box)</label><select class="cfg" id="lb_strict_wick"><option value="false">Aus</option><option value="true">An</option></select></div>
  <div data-mode="lsob"><label>Max. Docht-Eindringtiefe (% der Boxhöhe: stößt ein Docht so weit oder weiter in die Box oder ganz durch, ist die Box ungültig; Original: 50)</label><input type="number" step="1" min="0" id="lb_max_pen_pct"></div>
  <div data-mode="lsob"><label>Box gültig für (Kerzen, danach verfällt sie; Original: Max. Historie 2000)</label><input type="number" step="1" min="5" id="lb_max_age"></div>
  <div data-mode="lsob"><label>Richtung</label><select class="cfg" id="lb_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="lsob"><label>Take-Profit: Verhältnis zum Risiko (2 = 1:2)</label><input type="number" step="0.1" min="0.1" id="lb_rr"></div>
  <div data-mode="lsob"><label>SL auf Einstieg (Break-Even) bei diesem Anteil des Wegs zum TP (0,5 = Hälfte, 0 = aus)</label><input type="number" step="0.05" min="0" max="0.99" id="lb_be_frac"></div>
  <div data-mode="lsob"><label>SL-Puffer jenseits des Box-Endes (%, 0 = genau am Boxende)</label><input type="number" step="0.01" min="0" id="lb_sl_buffer_pct"></div>
  <div data-mode="lsob"><label>Mindest-Risiko (SL-Abstand in % vom Einstieg, 0 = aus; zu kleine Boxen überspringen)</label><input type="number" step="0.01" min="0" id="lb_min_risk_pct"></div>
  <div data-mode="lsob"><label>Maximal-Risiko (SL-Abstand in % vom Einstieg, 0 = aus; zu große Boxen überspringen)</label><input type="number" step="0.01" min="0" id="lb_max_risk_pct"></div>
  <div data-mode="lsob"><label>Reaktion nötig (1–2 bullische/bärische Kerzen nach dem Sweep)</label><select class="cfg" id="lb_need_reaction"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="lsob"><label>Ausbruch nötig (Kerze schließt jenseits der Box, bevor ein Retest zählt)</label><select class="cfg" id="lb_need_breakout"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="lsob"><label>Ablehnungskerze nötig (bullisch mit Docht unten / short: bärisch mit Docht oben); Einstieg zum Open der nächsten Kerze</label><select class="cfg" id="lb_need_rejection"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="lsob"><label>Stop-Loss</label><select class="cfg" id="lb_sl_mode"><option value="box">Boxende (unten bei Long, oben bei Short)</option><option value="wick">Docht der Ablehnungskerze (Video)</option></select></div>
  <div data-mode="lsob"><label>Mindest-Abstand zum TP (% vom Einstieg, Video: 0,5; 0 = aus; auf kleinen Timeframes filtert 0,5 fast alles weg)</label><input type="number" step="0.05" min="0" id="lb_min_tp_pct"></div>
  <div data-mode="lsob"><label>TP1: Anteil der Position, der beim Break-Even-Schritt (Hälfte des Wegs zum TP) verkauft wird (%, 0 = kein Teilverkauf); danach SL auf Break-Even</label><input type="number" step="5" min="0" max="99" id="lb_tp1_pct"></div>
  <div data-mode="lsob"><label>Break-Even-Aufschlag (% im Gewinn, deckt Gebühren; 0 = genau Einstieg)</label><input type="number" step="0.01" min="0" id="lb_be_offset_pct"></div>
  <div data-mode="lsob"><label>Handelszeit-Filter (Europe/Berlin)</label><select class="cfg" id="lb_session_on"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="lsob"><label>Handelszeit von (Uhr)</label><input type="number" step="1" min="0" max="23" id="lb_session_from"></div>
  <div data-mode="lsob"><label>Handelszeit bis (Uhr)</label><input type="number" step="1" min="0" max="24" id="lb_session_to"></div>
  <div data-mode="lsob"><label>Cooldown nach SL (Sek.)</label><input type="number" step="1" id="lb_sl_cooldown_seconds"></div>

  <div data-mode="trendfolge" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🧭 <b>Trendfolge</b>: Der Trend kommt aus der Marktstruktur (BOS/CHoCH). <b>Aufwärtstrend: bei jeder roten Kerze Kauf</b> (Nachkauf, solange die Position läuft), <b>Abwärtstrend: bei jeder grünen Kerze Short</b>. Ausstieg: fester $-TP auf die gesamte Position, optional fester $-SL. <b>Trendwechsel = Position drehen</b> (beenden und sofort im neuen Trend einsteigen, oder nur schließen). Kerzen- und Trend-Zeitebene sind getrennt wählbar (ab 10 Sekunden).
  </div>
  <div data-mode="trendfolge"><label>Kerzen-Zeitebene (rot/grün wird hier gezählt)</label><select class="cfg" id="tfl_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="1d">Tageschart</option></select></div>
  <div data-mode="trendfolge"><label>Trend-Zeitebene (Marktstruktur)</label><select class="cfg" id="tfl_trend_tf"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="1d">Tageschart</option></select></div>
  <div data-mode="trendfolge"><label>Trend-Art</label><select class="cfg" id="tfl_trend_mode"><option value="swing">Swing-Struktur (größere Wellen)</option><option value="intern">Interne Struktur (kleinere Wellen)</option></select></div>
  <div data-mode="trendfolge"><label>Pivot-Länge intern</label><input type="number" step="1" min="2" id="tfl_trend_ilen"></div>
  <div data-mode="trendfolge"><label>Pivot-Länge swing</label><input type="number" step="1" min="2" id="tfl_trend_slen"></div>
  <div data-mode="trendfolge"><label>Richtung</label><select class="cfg" id="tfl_direction_mode"><option value="both">Beide (Trend bestimmt)</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="trendfolge"><label>Take-Profit (fester $-Gewinn der Gesamtposition, 0 = kein TP)</label><input type="number" step="0.1" min="0" id="tfl_tp_usd"></div>
  <div data-mode="trendfolge"><label>Stop-Loss (fester $-Verlust der Gesamtposition, 0 = kein SL)</label><input type="number" step="0.1" min="0" id="tfl_sl_usd"></div>
  <div data-mode="trendfolge"><label>Bei Trendwechsel</label><select class="cfg" id="tfl_flip_mode"><option value="reverse">Drehen: Position beenden und sofort im neuen Trend einsteigen (eine Order)</option><option value="close">Nur schließen (neuer Einstieg bei der nächsten passenden Kerze)</option></select></div>
  <div data-mode="trendfolge"><label>Max. Käufe pro Position (0 = unbegrenzt)</label><input type="number" step="1" min="0" id="tfl_max_entries"></div>

  <div data-mode="vwap_cross" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📈 <b>EMA 9 + VWAP</b>: <b>Long</b>, wenn die EMA den VWAP nach oben kreuzt, <b>Short</b> bei Kreuzung nach unten – <b>jede</b> Kreuzung bei Kerzenschluss ist ein Signal. Der VWAP läuft über die gewählte Quelle (hlc3, Schluss, hl2, ohlc4) mal Volumen und beginnt je Tag, Woche oder Monat neu (UTC, Woche ab Montag); sein Sprung beim Periodenstart zählt nie als Kreuzung. Dazu zeichnet der Chart die Standardabweichungs-Bänder um den VWAP. <b>Stop-Loss</b>: hinter der vorletzten Kerze – Long unter ihrem Tief, Short über ihrem Hoch (plus Puffer); liegt dieses Extrem auf der falschen Seite des Einstiegs, zählt ersatzweise die Signalkerze. <b>Breakeven</b>: Sobald der Kurs den eingestellten Prozentsatz im Plus ist (z.&nbsp;B. 0,5&nbsp;%), wandert der Stop-Loss auf den Einstieg und bleibt dort. <b>TP1</b> (wählbar): bei einem Vielfachen des Risikos wird der eingestellte Anteil verkauft und der Stop-Loss wandert ebenfalls auf den Einstieg; der Rest läuft bis TP, Kreuzung oder SL weiter. <b>Gegen Sägezahn</b>: Eine Kreuzung zählt erst, wenn die EMA den eingestellten Mindestabstand zum VWAP hat und/oder N Kerzen auf der neuen Seite geblieben ist – das gilt für Einstieg und Kreuzungs-Ausstieg. <b>ADX-Filter</b>: Signale zählen nur, wenn der ADX über der eingestellten Schwelle liegt (z.&nbsp;B. 25), wahlweise zusätzlich mit passender +DI/−DI-Richtung. Daten: Binance (Spot/Futures laut Einstellung), nur Coins mit Binance-Paar.
  </div>
  <div data-mode="vwap_cross"><label>Zeitebene (Signal bei Kerzenschluss)</label>
    <select class="cfg" id="vc_resolution">
      <option value="5s">5 Sekunden (aus Binance-1s-Kerzen)</option><option value="10s">10 Sekunden (aus Binance-1s-Kerzen)</option>
      <option value="15s">15 Sekunden</option>
      <option value="30s">30 Sekunden</option>
      <option value="45s">45 Sekunden</option>
      <option value="1m">1 Minute</option>
      <option value="3m">3 Minuten</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="2h">2 Stunden</option>
      <option value="4h">4 Stunden</option>
      <option value="6h">6 Stunden</option>
      <option value="8h">8 Stunden</option>
      <option value="12h">12 Stunden</option>
      <option value="1d">1 Tag</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="vc_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="vwap_cross"><label>EMA-Länge</label><input type="number" step="1" min="2" max="200" id="vc_ema_len"></div>
  <div data-mode="vwap_cross"><label>VWAP-Quelle (Pine-Eingabe „Source“)</label><select class="cfg" id="vc_source"><option value="hlc3">hlc3 (Hoch+Tief+Schluss)/3</option><option value="close">Schlusskurs</option><option value="hl2">hl2 (Hoch+Tief)/2</option><option value="ohlc4">ohlc4 (alle vier)</option></select></div>
  <div data-mode="vwap_cross"><label>VWAP-Periode (Reset)</label><select class="cfg" id="vc_anchor"><option value="d">Tag</option><option value="w">Woche</option><option value="m">Monat</option></select></div>
  <div data-mode="vwap_cross"><label>Bänder: Standardabweichungen (nur Anzeige im Chart)</label><input type="number" step="0.1" min="0.1" id="vc_band_mult"></div>
  <div data-mode="vwap_cross"><label><input type="checkbox" id="vc_band_volume" style="width:auto; vertical-align:middle;"> Bänder zusätzlich volumengewichtet</label></div>
  <div data-mode="vwap_cross"><label>Richtung</label><select class="cfg" id="vc_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="vwap_cross"><label>Puffer hinter der vorletzten Kerze (%) – der Stop-Loss liegt Long unter ihrem Tief, Short über ihrem Hoch</label><input type="number" step="0.01" min="0" id="vc_sl_buffer_pct"></div>
  <div data-mode="vwap_cross"><label>Breakeven ab (% Kursbewegung, 0 = aus) – danach liegt der SL auf dem Einstieg</label><input type="number" step="0.1" min="0" id="vc_be_pct"></div>
  <div data-mode="vwap_cross"><label><input type="checkbox" id="vc_tp1_on" style="width:auto; vertical-align:middle;"> TP1 verwenden (Teilgewinn, danach SL auf den Einstieg)</label></div>
  <div data-mode="vwap_cross" data-requires="vc_tp1_on" data-requires-value="true"><label>TP1 bei Chance-Risiko-Verhältnis (1 = so weit wie der SL entfernt ist)</label><input type="number" step="0.1" min="0.1" id="vc_tp1_rr"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp1_on" data-requires-value="true"><label>Bei TP1 verkaufen (% der Position, 100 = ganz raus)</label><input type="number" step="1" min="0" max="100" id="vc_tp1_pct"></div>
  <div data-mode="vwap_cross"><label>Mindestabstand der Kreuzung (% EMA vom VWAP, 0 = aus) – gilt für Einstieg und Kreuzungs-Ausstieg</label><input type="number" step="0.01" min="0" id="vc_cross_min_pct"></div>
  <div data-mode="vwap_cross"><label>Bestätigung: Kerzen auf der neuen Seite (1 = sofort bei der Kreuzung)</label><input type="number" step="1" min="1" max="20" id="vc_cross_confirm"></div>
  <div data-mode="vwap_cross"><label>ADX-Filter: nur handeln ab ADX über (0 = aus, üblich 20–25)</label><input type="number" step="1" min="0" id="vc_adx_min"></div>
  <div data-mode="vwap_cross"><label>ADX-Periode</label><input type="number" step="1" min="2" id="vc_adx_len"></div>
  <div data-mode="vwap_cross"><label><input type="checkbox" id="vc_adx_directional" style="width:auto; vertical-align:middle;"> Zusätzlich die Richtung prüfen (Long nur bei +DI über −DI, Short umgekehrt)</label></div>
  <div data-mode="vwap_cross"><label>Take-Profit</label><select class="cfg" id="vc_tp_mode"><option value="kreuzung">Kreuzung der EMA mit dem VWAP in Gegenrichtung (Long: nach unten, Short: nach oben)</option><option value="wellenanker">Wellenanker-Kreuzung (wt1 × wt2 gegen die Position)</option><option value="fester_betrag">Fester $-Gewinn</option><option value="gegentrade">Gegentrade (Gegen-Signal dreht die Position)</option><option value="aus">Kein TP (nur SL)</option></select></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    Der Wellenanker läuft auf seiner eigenen Zeiteinheit (leer = wie die Strategie), der Einstieg bleibt auf der Zeitebene oben. <b>Long</b> wird geschlossen, wenn wt1 die Signallinie wt2 nach unten kreuzt, <b>Short</b> bei Kreuzung nach oben. Die Werte entsprechen denen der Wellenanker-Strategie.</div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Zeiteinheit des Wellenankers</label>
    <select class="cfg" id="vc_wa_tf"><option value="">wie die Strategie</option><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="2m">2 Minuten</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="2h">2 Stunden</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Quelle der Welle</label>
    <select class="cfg" id="vc_wa_src"><option value="close">Schlusskurs</option><option value="hlc3">hlc3</option><option value="ohlc4">ohlc4</option><option value="hl2">hl2</option></select></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Kanal-Länge</label><input type="number" step="1" min="1" id="vc_wa_n1"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Durchschnitt-Länge</label><input type="number" step="1" min="1" id="vc_wa_n2"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Signallinien-Glättung</label><input type="number" step="1" min="1" id="vc_wa_sig_len"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Wellen-Skalierung</label><input type="number" step="0.05" min="0.5" max="3.0" id="vc_wa_wave_scale"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="wellenanker"><label>Zonen-Filter: nur kreuzen lassen, wenn wt2 weiter als ± dieser Wert von der Null weg ist (0 = jede Kreuzung)</label><input type="number" step="1" min="0" id="vc_wa_zone"></div>
  <div data-mode="vwap_cross" data-requires="vc_tp_mode" data-requires-value="fester_betrag"><label>TP-Betrag ($ Gewinn der Position)</label><input type="number" step="any" min="0" id="vc_tp_usd"></div>

  <div data-mode="rlm" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📐 <b>Reaction Level Matrix</b>: Aus bestätigten Swing-Hochs/-Tiefs entstehen Preis-Level (Bänder) mit Score 0–100 (mehr Berührungen = stärker, alte Level verblassen). <b>Long</b>, wenn eine Kerze in eine Unterstützung eintaucht, wieder darüber schließt und im oberen Teil ihrer Spanne endet; <b>Short</b> spiegelbildlich am Widerstand. Signal erst bei Kerzenschluss. Ausstieg: SL, TP1/TP2/TP3 mit Teilverkäufen, Break-Even nach TP1; ein Gegen-Signal dreht die Position.
  </div>
  <div data-mode="rlm"><label>Kerzen-Zeitebene (Signal bei Kerzenschluss)</label><select class="cfg" id="rlm_resolution"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option></select></div>
  <div data-mode="rlm"><label>Kerzenart (Signale berechnen auf …)</label><select class="cfg" id="rlm_candle_type"><option value="normal">Normale Kerzen</option><option value="heikin">Heikin-Ashi-Kerzen (geglättet; Ein-/Ausstiege, SL und TP laufen auf echten Kursen)</option></select></div>
  <div data-mode="rlm"><label>Swing-Länge (Kerzen links/rechts, 2–30)</label><input type="number" step="1" min="2" max="30" id="rlm_swing_len"></div>
  <div data-mode="rlm"><label>Level-Toleranz (× ATR, 0.2–2)</label><input type="number" step="0.05" min="0.2" max="2" id="rlm_level_tol"></div>
  <div data-mode="rlm"><label>Berührungen bis ein Level aktiv ist</label><input type="number" step="1" min="2" max="10" id="rlm_min_touches"></div>
  <div data-mode="rlm"><label>Halbwertszeit der Level (Kerzen)</label><input type="number" step="50" min="50" max="5000" id="rlm_half_life"></div>
  <div data-mode="rlm"><label>Level je Seite (nächste über / unter dem Kurs)</label><input type="number" step="1" min="1" max="8" id="rlm_levels_per_side"></div>
  <div data-mode="rlm"><label>Mindest-Score eines Levels für Signale (0–100)</label><input type="number" step="1" min="0" max="100" id="rlm_min_score"></div>
  <div data-mode="rlm"><label>Ablehnungs-Stärke des Schlusses (0.5–0.9)</label><input type="number" step="0.05" min="0.5" max="0.9" id="rlm_reject_clv"></div>
  <div data-mode="rlm"><label>Pause je Level nach einem Signal (Kerzen)</label><input type="number" step="1" min="0" id="rlm_cooldown"></div>
  <div data-mode="rlm"><label>Richtung</label><select class="cfg" id="rlm_direction_mode"><option value="both">Beide</option><option value="long_only">Nur Long</option><option value="short_only">Nur Short</option></select></div>
  <div data-mode="rlm"><label>Stop-Loss</label><select class="cfg" id="rlm_sl_mode"><option value="usd">Fester $-Betrag (Verlust der Position)</option><option value="wick">Hinter dem Docht der Signalkerze (ATR-Puffer wie im Original)</option></select></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="usd"><label>Fester SL: Verlust der Position in $ (0 = kein SL)</label><input type="number" step="any" min="0" id="rlm_sl_usd"></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="usd"><label>TP-Schritt: Gewinn der Position in $ (TP1 = 1×, TP2 = 2×, TP3 = 3×)</label><input type="number" step="any" min="0" id="rlm_tp_usd"></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="wick"><label>ATR-Länge (nur Docht-SL)</label><input type="number" step="1" min="5" max="50" id="rlm_atr_len"></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="wick"><label>TP1 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="rlm_tp1_r"></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="wick"><label>TP2 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="rlm_tp2_r"></div>
  <div data-mode="rlm" data-requires="rlm_sl_mode" data-requires-value="wick"><label>TP3 (× Risiko)</label><input type="number" step="0.1" min="0.1" id="rlm_tp3_r"></div>
  <div data-mode="rlm"><label>TP1 Teilverkauf (% der Position, 100 = alles)</label><input type="number" step="1" min="1" max="100" id="rlm_tp1_close_pct"></div>
  <div data-mode="rlm"><label>TP2 Teilverkauf (% der verbleibenden Position, 100 = alles)</label><input type="number" step="1" min="1" max="100" id="rlm_tp2_close_pct"></div>
  <div data-mode="rlm"><label>SL auf Break-Even nach TP1</label><select class="cfg" id="rlm_be_after_tp1"><option value="true">An</option><option value="false">Aus</option></select></div>
  <div data-mode="rlm"><label>Trend-Filter (Marktstruktur BOS/CHoCH)</label><select class="cfg" id="rlm_trend_filter"><option value="off">Aus</option><option value="entry">Nur Signale in Trendrichtung (Long nur im Aufwärtstrend, Short nur im Abwärtstrend)</option><option value="entry_close">Wie oben + Position schließen, wenn die Struktur dagegen dreht</option></select></div>
  <div data-mode="rlm" data-requires="rlm_trend_filter" data-requires-not="off"><label>Trend-Zeitebene</label><select class="cfg" id="rlm_trend_tf"><option value="5s">5 Sekunden</option><option value="10s">10 Sekunden</option><option value="15s">15 Sekunden</option><option value="30s">30 Sekunden</option><option value="45s">45 Sekunden</option><option value="1m">1 Minute</option><option value="3m">3 Minuten</option><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="30m">30 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="1d">Tageschart</option></select></div>
  <div data-mode="rlm" data-requires="rlm_trend_filter" data-requires-not="off"><label>Trend-Art</label><select class="cfg" id="rlm_trend_mode"><option value="swing">Swing-Struktur (größere Wellen)</option><option value="intern">Interne Struktur (kleinere Wellen)</option></select></div>
  <div data-mode="rlm" data-requires="rlm_trend_filter" data-requires-not="off"><label>Pivot-Länge intern</label><input type="number" step="1" min="2" id="rlm_trend_ilen"></div>
  <div data-mode="rlm" data-requires="rlm_trend_filter" data-requires-not="off"><label>Pivot-Länge swing</label><input type="number" step="1" min="2" id="rlm_trend_slen"></div>
  <div data-mode="rlm"><label>Gegen-Signal dreht die Position</label><select class="cfg" id="rlm_reverse"><option value="true">Ja (wie im Original)</option><option value="false">Nein (Position bleibt bis SL/TP)</option></select></div>












  <div data-mode="scalp_vwap_obv_rsi" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    📉 <b>Scalp VWAP OBV RSI</b>: Mean-Reversion. Long, wenn eine Kerze im grünen Band (Dev2-Dev3-Zone) schließt ODER der Docht mind. die Hälfte des Bandes durchbricht UND der OBV-RSI unter dem unteren Schwellenwert liegt (Short spiegelbildlich im roten Band). Solange dasselbe Signal weiter gilt, legt der Bot bis zu "Max. Nachkäufe" weitere Stufen nach. TP1 (50%) am Mittelband zieht den SL auf Einstieg, TP2 (Rest) am Gegenband. SL ist ein fester %-Abstand vom Ø-Einstieg.
  </div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Zeitrahmen</label>
    <select class="cfg" id="scalp_timeframe">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="scalp_timeframe_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="scalp_vwap_obv_rsi"><label>VWAP-Deviation Länge (Kerzen)</label><input type="number" step="1" min="10" id="scalp_vwap_length"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>OBV-RSI Länge</label><input type="number" step="1" min="2" id="scalp_rsi_length"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>OBV-RSI oberer Schwellenwert (Short)</label><input type="number" step="1" min="50" max="100" id="scalp_rsi_upper"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>OBV-RSI unterer Schwellenwert (Long)</label><input type="number" step="1" min="0" max="50" id="scalp_rsi_lower"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Docht-Schwelle (Anteil des Bandes, 0.5 = 50%)</label><input type="number" step="0.05" min="0" max="1" id="scalp_docht_threshold"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>SL-Modus</label>
    <select class="cfg" id="scalp_sl_mode">
      <option value="pct">Prozent vom Ø-Einstieg</option>
      <option value="usd">Fester $-Verlust</option>
    </select>
  </div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Stop-Loss (% vom Ø-Einstieg)</label><input type="number" step="0.05" min="0.05" id="scalp_sl_pct"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Stop-Loss ($ Verlust ab Ø-Einstieg)</label><input type="number" step="0.5" min="0.1" id="scalp_sl_usd"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Max. Nachkäufe (0 = kein Nachkauf)</label><input type="number" step="1" min="0" max="10" id="scalp_max_nachkauf"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Mindestabstand zum letzten Einstieg/Nachkauf ($, 0 = aus)</label>
    <input type="number" step="0.01" min="0" id="scalp_nachkauf_min_abstand_usd">
  </div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Mindestabstand zum letzten Einstieg/Nachkauf (Kerzen, 0 = aus)</label>
    <input type="number" step="1" min="0" id="scalp_nachkauf_min_candles">
  </div>
  <div data-mode="scalp_vwap_obv_rsi">
    <label><input type="checkbox" id="scalp_nachkauf_require_reversal" style="width:auto; vertical-align:middle;"> Nachkauf erst, wenn seit dem letzten Fill eine Kerze NICHT im Band geschlossen hat (statt bei jeder Kerze im Band nachzukaufen, obwohl der Kurs einfach weiter durchläuft)</label>
  </div>
  <div data-mode="scalp_vwap_obv_rsi">
    <label><input type="checkbox" id="scalp_tp1_require_profit" style="width:auto; vertical-align:middle;"> TP1 nur wenn mindestens Breakeven (sonst warten, statt mit kleinem Verlust zu schließen)</label>
  </div>
  <div data-mode="scalp_vwap_obv_rsi">
    <label><input type="checkbox" id="scalp_tp1_full_close" style="width:auto; vertical-align:middle;"> TP1 komplett schließen (100% statt 50%) - danach kein TP2 mehr</label>
  </div>
  <div data-mode="scalp_vwap_obv_rsi">
    <label><input type="checkbox" id="scalp_halfway_sl_enabled" style="width:auto; vertical-align:middle;"> Nach TP1: SL auf halbem Weg zur TP2-Linie auf die Mittellinie nachziehen</label>
  </div>

  <div data-mode="scalp_vwap_obv_rsi"><label>SuperTrend-Trendfilter (übergeordnete, höhere Zeiteinheit)</label>
    <select class="cfg" id="scalp_supertrend_filter_enabled">
      <option value="false">Aus</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="scalp_vwap_obv_rsi" data-requires="scalp_supertrend_filter_enabled"><label>Trendfilter-Zeiteinheit</label>
    <select class="cfg" id="scalp_supertrend_filter_resolution">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="scalp_supertrend_filter_resolution_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="scalp_vwap_obv_rsi" data-requires="scalp_supertrend_filter_enabled"><label>SuperTrend-Multiplikator</label><input type="number" step="0.1" min="0.1" id="scalp_supertrend_filter_multiplier"></div>
  <div data-mode="scalp_vwap_obv_rsi" data-requires="scalp_supertrend_filter_enabled"><label>SuperTrend ATR-Periode</label><input type="number" step="1" min="1" id="scalp_supertrend_filter_atr_period"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>🧭 Marktstruktur-Trend (BOS/CHoCH): Long nur im Aufwärtstrend, Short nur im Abwärtstrend</label>
    <select class="cfg" id="scalp_ms_trend_mode">
      <option value="off">Aus</option>
      <option value="intern">Intern (kurze Pivots)</option>
      <option value="swing">Swing (lange Pivots)</option>
    </select></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Trend-Zeitebene</label>
    <select class="cfg" id="scalp_ms_trend_tf">
      <option value="5s">5s</option><option value="10s">10s</option><option value="30s">30s</option><option value="1m">1m</option>
      <option value="5m">5m</option><option value="15m">15m</option><option value="30m">30m</option>
      <option value="1h">1h</option><option value="4h">4h</option>
    </select></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Pivot-Länge intern</label><input type="number" step="1" min="2" id="scalp_ms_trend_ilen"></div>
  <div data-mode="scalp_vwap_obv_rsi"><label>Pivot-Länge swing</label><input type="number" step="1" min="2" id="scalp_ms_trend_slen"></div>

  <div data-mode="liquidity_waves" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🌊 <b>Liquidity Waves</b>: Kerzen mit kleinem Körper (relativ zur Spanne) markieren "Sweep"-Level - Hoch bei bärischer, Tief bei bullischer Sweep-Kerze. Von den neuesten "Levels betrachten" zählen nur die noch gültigen (Short-Level über, Long-Level unter dem Kurs) als Buyers%/Sellers%. Long wenn Buyers% unter der Einstiegs-Schwelle fällt (Short spiegelbildlich mit Sellers%). TP1 (50%, SL → Einstieg) sobald der Wert wieder beim TP1-Schwellenwert steht, TP2 (Rest) beim TP2-Schwellenwert. SL ist ein fester $-Verlust ab Ø-Einstieg, kein Nachkauf.
  </div>
  <div data-mode="liquidity_waves"><label>Zeitrahmen</label>
    <select class="cfg" id="liq_timeframe">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="liq_timeframe_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="liquidity_waves"><label>Max. Körper (% der Kerzenspanne) für Sweep-Kerze</label><input type="number" step="1" min="1" max="100" id="liq_body_max_pct"></div>
  <div data-mode="liquidity_waves"><label>Levels betrachten (neueste N)</label><input type="number" step="1" min="1" max="100" id="liq_max_levels"></div>
  <div data-mode="liquidity_waves"><label>Long-Sweep nur unter, Short-Sweep nur über dem Kurs zählen</label>
    <select class="cfg" id="liq_side_filter">
      <option value="true">An</option>
      <option value="false">Aus (alle Levels zählen, unabhängig von der Kursrichtung)</option>
    </select>
  </div>
  <div data-mode="liquidity_waves"><label>Älteres Level ungültig bei späterem Sweep auf gleicher Höhe</label>
    <select class="cfg" id="liq_dup_remove">
      <option value="true">An</option>
      <option value="false">Aus</option>
    </select>
  </div>
  <div data-mode="liquidity_waves" data-requires="liq_dup_remove"><label>Toleranz für "gleiche Höhe" ($)</label><input type="number" step="0.01" min="0" id="liq_dup_tolerance_usd"></div>
  <div data-mode="liquidity_waves"><label>Einstiegs-Schwelle (Buyers%/Sellers% unter diesem Wert)</label><input type="number" step="0.5" min="0" max="49" id="liq_entry_threshold_pct"></div>
  <div data-mode="liquidity_waves"><label>TP1-Schwelle (%, 50% Teil-Exit, SL → Einstieg)</label><input type="number" step="1" min="1" max="99" id="liq_tp1_pct"></div>
  <div data-mode="liquidity_waves"><label>TP2-Schwelle (%, Rest-Exit)</label><input type="number" step="1" min="1" max="100" id="liq_tp2_pct"></div>
  <div data-mode="liquidity_waves"><label>Stop-Loss ($ Verlust ab Ø-Einstieg)</label><input type="number" step="0.5" min="0.1" id="liq_sl_usd"></div>
  <div data-mode="liquidity_waves" style="grid-column:1/-1;">
    <label><input type="checkbox" id="liq_tp1_require_profit" style="width:auto; vertical-align:middle;"> TP1 nur wenn mindestens Breakeven (sonst warten auf TP2 oder SL, statt mit Verlust zu schließen)</label>
  </div>
  <div data-mode="liquidity_waves"><label>Max. Nachkäufe (0 = aus)</label><input type="number" step="1" min="0" max="2" id="liq_max_nachkauf"></div>
  <div data-mode="liquidity_waves"><label>Nachkauf-Trigger: Fortschritt Richtung TP1 (%), danach zurück unter Einstiegs-Schwelle (nur bei Max. Nachkäufe &gt; 0)</label><input type="number" step="1" min="1" max="99" id="liq_nachkauf_progress_pct"></div>

  <div data-mode="wellenanker" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🌊 <b>Wellenanker</b>: Nachbau der WaveTrend-Punkte (ohne Geldfluss/Divergenzen/Panel). Long-Punkt,
    wenn die Welle die Signallinie von unten kreuzt, während die Signallinie unter -Zone1 steht
    (Short spiegelbildlich über +Zone1). TP wählbar: Gegentrade (Exit beim entgegengesetzten Punkt),
    Überlauflinie (Exit sobald die Signallinie wieder bis dahin zurückgelaufen ist) oder fester
    $-Betrag. SL ist immer ein fester $-Verlust ab Ø-Einstieg. Nachkauf bei jedem weiteren Punkt in
    dieselbe Richtung (bis zu 4).
  </div>
  <div data-mode="wellenanker"><label>Zeitrahmen</label>
    <select class="cfg" id="wa_timeframe">
      <option value="5s">5 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option><option value="10s">10 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="15s">15 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="30s">30 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="45s">45 Sekunden (aus echten Binance-1s-Kerzen zusammengesetzt)</option>
      <option value="1m">1 Minute</option>
      <option value="5m">5 Minuten</option>
      <option value="15m">15 Minuten</option>
      <option value="30m">30 Minuten</option>
      <option value="1h">1 Stunde</option>
      <option value="4h">4 Stunden</option>
      <option value="custom">Eigene Minuten...</option>
    </select>
    <input type="number" step="1" min="1" id="wa_timeframe_custom_minutes" placeholder="z.B. 8 oder 24" style="display:none; margin-top:6px; width:140px;">
  </div>
  <div data-mode="wellenanker"><label>Quelle der Welle</label>
    <select class="cfg" id="wa_src">
      <option value="close">Close</option>
      <option value="hlc3">HLC3</option>
      <option value="ohlc4">OHLC4</option>
      <option value="hl2">HL2</option>
    </select>
  </div>
  <div data-mode="wellenanker"><label>Kanal-Länge</label><input type="number" step="1" min="1" id="wa_n1"></div>
  <div data-mode="wellenanker"><label>Durchschnitt-Länge</label><input type="number" step="1" min="1" id="wa_n2"></div>
  <div data-mode="wellenanker"><label>Signallinien-Glättung</label><input type="number" step="1" min="1" id="wa_sig_len"></div>
  <div data-mode="wellenanker"><label>Wellen-Skalierung</label><input type="number" step="0.05" min="0.5" max="3.0" id="wa_wave_scale"></div>
  <div data-mode="wellenanker"><label>Einstiegs-Modus</label>
    <select class="cfg" id="wa_entry_mode">
      <option value="zone">Zone: Kreuzung der Linien außerhalb ±Zone 1</option>
      <option value="level">Level: Durchbruch durch −X (Long) / +X (Short)</option>
      <option value="cross">Kreuzung zu Kreuzung: jede Kreuzung der beiden Linien (egal wo) = Wechsel Long ↔ Short</option>
    </select>
  </div>
  <div data-mode="wellenanker"><label>Signal-Zeitpunkt</label>
    <select class="cfg" id="wa_signal_timing">
      <option value="live">Sofort beim Kreis (laufende Kerze, Signal kann wieder verschwinden)</option>
      <option value="close">Erst bei Kerzenschluss (voller Punkt, kein Zurücknehmen)</option>
    </select>
  </div>
  <div data-mode="wellenanker" data-requires="wa_entry_mode" data-requires-value="cross"><label>Nulllinien-Filter für die Kreuzung</label>
    <select class="cfg" id="wa_cross_zero">
      <option value="off">Aus: jede Kreuzung zählt</option>
      <option value="reversal">Long nur wenn die Linien UNTER 0 kreuzen, Short nur ÜBER 0</option>
      <option value="trend">Long nur wenn die Linien ÜBER 0 kreuzen, Short nur UNTER 0 (Trendfolge)</option>
    </select>
  </div>
  <div data-mode="wellenanker" data-requires="wa_entry_mode" data-requires-value="zone"><label>Zone 1 (Long &lt; -X, Short &gt; X)</label><input type="number" step="1" min="1" max="100" id="wa_zone1"></div>
  <div data-mode="wellenanker" data-requires="wa_entry_mode" data-requires-value="level"><label>Level-Abstand ± (0 bis 30): Long bricht −X nach oben durch, Short bricht +X nach unten durch</label><input type="number" step="0.5" min="0" max="30" id="wa_level"></div>
  <div data-mode="wellenanker" data-requires="wa_entry_mode" data-requires-value="level"><label>Welche Linie zählt</label>
    <select class="cfg" id="wa_level_line">
      <option value="signal">Signallinie</option>
      <option value="wave">Welle</option>
      <option value="both">Beide (beide müssen durch das Level)</option>
    </select>
  </div>
  <div data-mode="wellenanker"><label>Max. Nachkäufe (0 = aus)</label><input type="number" step="1" min="0" max="20" id="wa_max_nachkauf"></div>
  <div data-mode="wellenanker"><label><input type="checkbox" id="wa_reverse_only_profit" style="width:auto; vertical-align:middle;"> Gegentrade nur wenn die Position im Plus ist (nie mit Verlust schließen/drehen)</label></div>
  <div data-mode="wellenanker"><label>Nachkauf-Abstand zum letzten Einstieg (%, 0 = aus) – bei „Kreuzung zu Kreuzung": nachkaufen, wenn der Kurs so viel % GEGEN die Position läuft</label><input type="number" step="0.01" min="0" id="wa_nachkauf_min_pct"></div>
  <div data-mode="wellenanker"><label>TP-Modus</label>
    <select class="cfg" id="wa_tp_mode">
      <option value="gegentrade">Gegentrade (Exit beim entgegengesetzten Punkt)</option>
      <option value="ueberlauf">Überlauflinie (Exit bei Rücklauf zur Linie)</option>
      <option value="fester_betrag">Fester $-Betrag</option>
      <option value="kreuzung">Gegenkreuzung der beiden Linien (egal wo sie sich kreuzen)</option>
    </select>
  </div>
  <div data-mode="wellenanker" data-requires="wa_tp_mode" data-requires-value="kreuzung"><label>Nulllinien-Filter für die TP-Kreuzung (gilt nicht bei „Kreuzung zu Kreuzung“ – dort zählt der Filter oben)</label>
    <select class="cfg" id="wa_tp_cross_zero">
      <option value="off">Aus: Gegenkreuzung egal wo</option>
      <option value="reversal">Long schließt nur bei einer Kreuzung ÜBER 0, Short nur UNTER 0</option>
      <option value="trend">Long schließt nur bei einer Kreuzung UNTER 0, Short nur ÜBER 0</option>
    </select>
  </div>
  <div data-mode="wellenanker" data-requires="wa_tp_mode" data-requires-value="ueberlauf"><label>Überlauflinie (±)</label><input type="number" step="1" min="1" max="100" id="wa_ueberlauf_level"></div>
  <div data-mode="wellenanker" data-requires="wa_tp_mode" data-requires-value="fester_betrag"><label>TP-Betrag ($ Gewinn der Position)</label><input type="number" step="0.1" min="0.1" id="wa_tp_usd"></div>
  <div data-mode="wellenanker"><label>Stop-Loss ($ Verlust ab Ø-Einstieg)</label><input type="number" step="0.5" min="0.1" id="wa_sl_usd"></div>
  <div data-mode="wellenanker"><label>🔢 Nur jedes N-te Signal öffnet (1 = jedes; Schließen bleibt beim ersten Gegensignal; Long und Short werden getrennt gezählt)</label><input type="number" step="1" min="1" max="10" id="wa_open_every"></div>
  <div data-mode="wellenanker"><label>🧭 Trendfilter (Marktstruktur: nur Trades in Trendrichtung)</label>
    <select class="cfg" id="wa_trend_mode">
      <option value="off">Aus</option>
      <option value="intern">Intern (kurze Pivots)</option>
      <option value="swing">Swing (lange Pivots)</option>
    </select></div>
  <div data-mode="wellenanker"><label>Trend-Zeitebene</label>
    <select class="cfg" id="wa_trend_tf">
      <option value="5m">5m</option><option value="15m">15m</option><option value="30m">30m</option>
      <option value="1h">1h</option><option value="4h">4h</option><option value="1d">1d</option><option value="1w">1w</option>
    </select></div>
  <div data-mode="wellenanker"><label>Pivot-Länge intern</label><input type="number" step="1" min="2" id="wa_trend_ilen"></div>
  <div data-mode="wellenanker"><label>Pivot-Länge swing</label><input type="number" step="1" min="2" id="wa_trend_slen"></div>























  <div data-mode="grid"><label>Richtung</label>
    <select class="cfg" id="grid_direction_mode">
      <option value="both">Beide (Long unter Anker, Short über Anker)</option>
      <option value="long_only">Nur Long</option>
      <option value="short_only">Nur Short</option>
    </select>
  </div>
  <div data-mode="grid"><label>Grid-Modus</label>
    <select class="cfg" id="grid_mode">
      <option value="pct">Prozent (%)</option>
      <option value="usd">Fester $-Betrag</option>
    </select>
  </div>
  <div data-mode="grid"><label>Grid-Stufe (%)</label><input type="number" step="any" id="grid_step_pct"></div>
  <div data-mode="grid"><label>TP-Stufe (%)</label><input type="number" step="any" id="tp_step_pct"></div>
  <div data-mode="grid"><label>Grid-Stufe ($)</label><input type="number" step="any" id="grid_step_usd"></div>
  <div data-mode="grid"><label>TP-Stufe ($)</label><input type="number" step="any" id="tp_step_usd"></div>
  <div data-mode="grid"><label>Max. Nachkauf</label><input type="number" step="1" id="max_nachkauf"></div>
  <div data-mode="grid"><label>Cooldown nach Grid-SL (Min., 0 = aus)</label><input type="number" step="any" id="grid_sl_cooldown_min"></div>
  <div data-mode="grid_scalp"><label>Notional pro Stufe ($) - Obergrenze kommt vom Spread!</label><input type="number" step="any" id="gs_step_notional_usd"></div>
  <div data-mode="grid_scalp"><label>Max. Stufen</label><input type="number" step="1" id="gs_max_levels"></div>
  <div data-mode="grid_scalp"><label>Stufen-Abstand (%)</label><input type="number" step="any" id="gs_step_pct"></div>
  <div data-mode="grid_scalp"><label>TP ($ echter Gewinn auf Gesamtposition)</label><input type="number" step="any" id="gs_tp_usd"></div>
  <div data-mode="grid_scalp"><label>Notausstieg bei uPnL ($)</label><input type="number" step="any" id="gs_flatten_usd"></div>
  <div data-mode="grid_scalp"><label>Cooldown nach Notausstieg (Min.)</label><input type="number" step="any" id="gs_cooldown_min"></div>
  <div data-mode="grid_scalp"><label>Anker-Nachf&uuml;hrung ab (%)</label><input type="number" step="any" id="gs_anchor_follow_pct"></div>
  <div data-mode="grid_scalp"><label>Requote-Drift (Ticks)</label><input type="number" step="1" id="gs_requote_ticks"></div>
  <div data-mode="grid_scalp"><label>Max. offene Orders</label><input type="number" step="1" id="gs_max_open_orders"></div>
  <div data-mode="grid_scalp"><label>Poll-Intervall (Sek.)</label><input type="number" step="any" id="gs_poll_seconds"></div>
  <div data-mode="mm_snipe"><label>Quote-Größe je Seite ($ Notional)</label><input type="number" step="any" id="mm_notional_usd"></div>
  <div data-mode="mm_snipe"><label>Risikoaversion γ</label><input type="number" step="any" id="mm_gamma"></div>
  <div data-mode="mm_snipe"><label>Orderbuch-Liquidität k (1/bps)</label><input type="number" step="any" id="mm_k"></div>
  <div data-mode="mm_snipe"><label>Horizont T (Sek.)</label><input type="number" step="any" id="mm_horizon_s"></div>
  <div data-mode="mm_snipe"><label>Volatilitäts-Fenster (Sek.)</label><input type="number" step="1" id="mm_vol_window_s"></div>
  <div data-mode="mm_snipe"><label>Mindest-σ (bps)</label><input type="number" step="any" id="mm_sigma_floor_bps"></div>
  <div data-mode="mm_snipe"><label>Mindest-Halbspread (bps)</label><input type="number" step="any" id="mm_min_half_spread_bps"></div>
  <div data-mode="mm_snipe"><label>Quote neu setzen ab Verschiebung (bps)</label><input type="number" step="any" id="mm_requote_bps"></div>
  <div data-mode="mm_snipe"><label>Snipe-Schutz: Binance-Bewegung ab (bps)</label><input type="number" step="any" id="mm_snipe_bps"></div>
  <div data-mode="mm_snipe"><label>Snipe-Fenster (ms)</label><input type="number" step="1" id="mm_snipe_window_ms"></div>
  <div data-mode="mm_snipe"><label>Pause nach Snipe-Alarm (ms)</label><input type="number" step="1" id="mm_snipe_pause_ms"></div>
  <div data-mode="mm_snipe"><label>Kill-Switch Max-Loss ($)</label><input type="number" step="any" id="mm_max_loss_usd"></div>
  <div data-mode="mm_snipe"><label>Positionslimit ($ Notional)</label><input type="number" step="any" id="mm_pos_limit_usd"></div>
  <div data-mode="mm_snipe"><label>Circuit-Breaker: Ø-Verlust je Trade ($)</label><input type="number" step="any" id="mm_cb_avg_loss"></div>
  <div data-mode="mm_snipe"><label>Circuit-Breaker: über die letzten N Trades</label><input type="number" step="1" id="mm_cb_trades"></div>
  <div data-mode="mm_snipe"><label>Circuit-Breaker-Pause (Sek.)</label><input type="number" step="1" id="mm_cb_pause_s"></div>
  <div data-mode="mm_snipe"><label>Binance-Daten veraltet ab (ms) → Quotes weg / Panik-Schließen</label><input type="number" step="1" id="mm_stale_ms"></div>
  <div data-mode="mm_snipe"><label>Poll-Intervall Lighter (Sek.)</label><input type="number" step="any" id="mm_poll_seconds"></div>
  <div data-mode="mm_snipe"><label>Position/Orders lesen alle (Sek.)</label><input type="number" step="any" id="mm_sync_seconds"></div>
  <div data-mode="mm_snipe"><label>Binance-Quelle für den Snipe-Schutz</label><select class="cfg" id="mm_feed"><option value="futures">Futures</option><option value="spot">Spot</option></select></div>
  <div data-mode="mm_snipe"><label>Hinweis: erst mit Dry-Run testen. Nach den Angaben des Rust-Bots "Protector Engine" (nur Market-Maker-Teil). Max-Loss/Breaker/Stale schließen die Position per Markt-Order.</label></div>
  <div data-mode="grid_classic"><label>Richtung</label><select class="cfg" id="gc_direction"><option value="long">Long-Grid (kauft Dips, verkauft 1 Stufe höher)</option><option value="short">Short-Grid</option></select></div>
  <div data-mode="grid_classic"><label>Untere Grenze (0 = auto)</label><input type="number" step="any" id="gc_lower"></div>
  <div data-mode="grid_classic"><label>Obere Grenze (0 = auto)</label><input type="number" step="any" id="gc_upper"></div>
  <div data-mode="grid_classic"><label>Auto-Spanne &plusmn; % um Startkurs</label><input type="number" step="any" id="gc_auto_pct"></div>
  <div data-mode="grid_classic"><label>Anzahl Stufen</label><input type="number" step="1" id="gc_levels"></div>
  <div data-mode="grid_classic"><label>Abstand</label><select class="cfg" id="gc_spacing"><option value="arith">gleiche Abstände ($)</option><option value="geo">gleiche Prozent</option></select></div>
  <div data-mode="grid_classic"><label>Notional je Stufe ($)</label><input type="number" step="any" id="gc_size_usd"></div>
  <div data-mode="grid_classic"><label><input type="checkbox" id="gc_initial_buy" style="width:auto; vertical-align:middle;"> Standard-Grid: beim Start per Markt-Order für jede Stufe über dem Kurs eine Position kaufen (Short: unter dem Kurs verkaufen) und die Verkaufs-Orders setzen. Unter dem Kurs liegen Kauf-Orders.</label></div>
  <div data-mode="grid_classic"><label>Max. gleichzeitige Positionen (0 = unbegrenzt = Standard-Grid)</label><input type="number" step="1" id="gc_max_lots"></div>
  <div data-mode="grid_classic"><label>Einstiegs-Orders im Buch</label><input type="number" step="1" id="gc_open_each_side"></div>
  <div data-mode="grid_classic"><label>Verkaufs-Orders im Buch (nur für die nächsten Positionen, 0 = alle)</label><input type="number" step="1" min="0" id="gc_exit_orders"></div>
  <div data-mode="grid_classic"><label>Notbremse: % außerhalb (0 = aus)</label><input type="number" step="any" id="gc_stop_pct"></div>
  <div data-mode="grid_classic"><label>Poll (Sek.)</label><input type="number" step="any" id="gc_poll_seconds"></div>
  <div data-mode="grid_classic"><label>🧭 Richtung automatisch: Marktstruktur-Trend (BOS/CHoCH) oder Wellenanker-Signal – Aufwärts/Long = Long-Gitter, Abwärts/Short = Short-Gitter</label>
    <select class="cfg" id="gc_trend_mode"><option value="off">Aus (feste Richtung oben)</option><option value="swing">An – Swing-Struktur (größere Wellen)</option><option value="intern">An – interne Struktur (kleinere Wellen)</option><option value="wave">An – Wellenanker-Signal (Long-/Short-Signal = Richtung, Einstellungen wie Wellenanker)</option></select>
  </div>
  <div data-mode="grid_classic"><label>Trend-Zeitebene</label>
    <select class="cfg" id="gc_trend_tf"><option value="5m">5 Minuten</option><option value="15m">15 Minuten</option><option value="1h">1 Stunde</option><option value="4h">4 Stunden</option><option value="1d">Tageschart</option></select>
  </div>
  <div data-mode="grid_classic"><label>Pivot-Länge intern</label><input type="number" step="1" min="2" id="gc_trend_ilen"></div>
  <div data-mode="grid_classic"><label>Pivot-Länge swing</label><input type="number" step="1" min="2" id="gc_trend_slen"></div>
  <div data-mode="grid_classic"><label>Bei Trendwechsel mit offenen Lots</label>
    <select class="cfg" id="gc_trend_on_flip"><option value="wait">Lots auslaufen lassen (keine neuen Käufe), dann Richtung wechseln</option><option value="close">Sofort alles schließen und Richtung wechseln</option></select>
  </div>
  <div data-mode="grid"><label>Stop-Loss (fester $-Betrag auf die Gesamtposition, unabhängig von Nachkauf)</label>
    <select class="cfg" id="grid_sl_enabled">
      <option value="false">Aus (Standard)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="grid"><label>SL Fester $-Betrag</label><input type="number" step="0.5" id="grid_sl_manual_usd"></div>
  <div data-mode="grid" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Nur relevant bei "Nur Long"/"Nur Short": läuft der Kurs weit in die GESPERRTE Richtung weg
    (z.B. Kurs steigt bei "Nur Long" immer weiter über den Anker), würde der Bot sonst endlos auf
    eine Rückkehr in die alte Zone warten. Ist der Abstand größer als der eingestellte Prozentwert,
    wird der Anker auf den aktuellen Kurs nachgezogen - die Entry-Schwelle bleibt so erreichbar.
    Bei "Beide" ohne Wirkung (dort wird irgendwann immer eine Seite erreicht).
  </div>
  <div data-mode="grid"><label>Anker-Nachführung</label>
    <select class="cfg" id="grid_anchor_follow_enabled">
      <option value="false">Aus (Standard - Anker bleibt fest, bis eine Position schließt)</option>
      <option value="true">An - Anker folgt dem Kurs bei zu großem Abstand in gesperrter Richtung</option>
    </select>
  </div>
  <div data-mode="grid"><label>Nachführ-Schwelle (%)</label><input type="number" step="0.1" min="0.1" id="grid_anchor_follow_pct"></div>
  <div data-mode="grid"><label>Nach TP sofort drehen</label>
    <select class="cfg" id="auto_reverse">
      <option value="true">Ja - sofort Gegenposition</option>
      <option value="false">Nein - warten auf neues Gitter-Signal</option>
    </select>
  </div>

  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:6px 0;">
    🔁 Grid 2: identische Grundmechanik wie das erste Grid (Anker, Nachkauf, TP, SL, Richtung,
    Anker-Nachführung) - eigene, komplett unabhängige Einstellungen, plus zwei zusätzliche
    Optionen weiter unten (wiederkehrende Nachkauf-Level + Verdopplung).
  </div>
  <div data-mode="grid_v2"><label>Richtung</label>
    <select class="cfg" id="g2_direction_mode">
      <option value="both">Beide (Long unter Anker, Short über Anker)</option>
      <option value="long_only">Nur Long</option>
      <option value="short_only">Nur Short</option>
      <option value="smart">Smart (24h-Binance-Trend entscheidet, alle 5 Min. neu geprüft)</option>
    </select>
  </div>
  <div data-mode="grid_v2"><label>Grid-Modus</label>
    <select class="cfg" id="g2_mode">
      <option value="pct">Prozent (%)</option>
      <option value="usd">Fester $-Betrag</option>
    </select>
  </div>
  <div data-mode="grid_v2"><label>Grid-Stufe (%)</label><input type="number" step="any" id="g2_step_pct"></div>
  <div data-mode="grid_v2"><label>TP-Stufe (%)</label><input type="number" step="any" id="g2_tp_step_pct"></div>
  <div data-mode="grid_v2"><label>Grid-Stufe ($)</label><input type="number" step="any" id="g2_step_usd"></div>
  <div data-mode="grid_v2"><label>TP-Stufe ($)</label><input type="number" step="any" id="g2_tp_step_usd"></div>
  <div data-mode="grid_v2"><label>Max. Nachkauf</label><input type="number" step="1" id="g2_max_nachkauf"></div>
  <div data-mode="grid_v2"><label>Stop-Loss (auf die Gesamtposition, unabhängig von Nachkauf)</label>
    <select class="cfg" id="g2_sl_enabled">
      <option value="false">Aus (Standard)</option>
      <option value="true">An</option>
    </select>
  </div>
  <div data-mode="grid_v2" data-requires="g2_sl_enabled"><label>SL-Modus</label>
    <select class="cfg" id="g2_sl_mode">
      <option value="usd">Fester $-Betrag</option>
      <option value="pct">Prozent vom Ø-Einstieg</option>
    </select>
  </div>
  <div data-mode="grid_v2" data-requires="g2_sl_enabled"><label>SL Fester $-Betrag</label><input type="number" step="0.5" id="g2_sl_manual_usd"></div>
  <div data-mode="grid_v2" data-requires="g2_sl_enabled"><label>SL (%)</label><input type="number" step="0.1" id="g2_sl_pct"></div>
  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Relevant bei "Nur Long"/"Nur Short" UND bei "Smart": läuft der Kurs weit in die aktuell NICHT
    gehandelte Richtung weg (bei Smart: die Richtung, die der 24h-Trend gerade NICHT vorschlägt),
    würde der Bot sonst endlos auf eine Rückkehr in die alte Zone warten. Ist der Abstand größer
    als der eingestellte Prozentwert, wird der Anker auf den aktuellen Kurs nachgezogen. Bei
    "Beide" ohne Wirkung (dort bleibt immer irgendeine Seite erreichbar).
  </div>
  <div data-mode="grid_v2"><label>Anker-Nachführung</label>
    <select class="cfg" id="g2_anchor_follow_enabled">
      <option value="false">Aus (Standard - Anker bleibt fest, bis eine Position schließt)</option>
      <option value="true">An - Anker folgt dem Kurs bei zu großem Abstand in gesperrter Richtung</option>
    </select>
  </div>
  <div data-mode="grid_v2"><label>Nachführ-Schwelle (%)</label><input type="number" step="0.1" min="0.1" id="g2_anchor_follow_pct"></div>
  <div data-mode="grid_v2"><label>Nach TP sofort drehen</label>
    <select class="cfg" id="g2_auto_reverse">
      <option value="true">Ja - sofort Gegenposition</option>
      <option value="false">Nein - warten auf neues Gitter-Signal</option>
    </select>
  </div>
  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Wiederkehrende Nachkauf-Level: läuft GENAUSO wie beim ersten Grid weiter absteigend (jeder
    neue, tiefere Level braucht einen NEUEN, weiter entfernten Kurs) - AUS (Standard) ändert daran
    nichts. AN = zusätzlich kann JEDES bereits gekaufte Level nochmal auslösen, wenn der Kurs
    zwischenzeitlich ausreichend darüber (Long) bzw. darunter (Short) zurückgekehrt ist - "ausreichend"
    steuerst du über die Mindest-Erholung darunter, damit reines Kurs-Rauschen ein Level nicht
    ständig scharf/entschärft schaltet. Beispiel: Kurs fällt von 1$ auf 90 Cent (Nachkauf), weiter
    auf 80 Cent (Nachkauf, neuer Level). Kurs steigt auf 87 Cent (nur das 80-Cent-Level wird wieder
    scharf), fällt zurück auf 80 Cent -> Nachkauf ERNEUT dort (nicht erst bei 70 Cent nötig) - bis
    die maximale Nachkauf-Anzahl erreicht ist.
  </div>
  <div data-mode="grid_v2"><label>Wiederkehrende Nachkauf-Level</label>
    <select class="cfg" id="g2_revisit_enabled">
      <option value="false">Aus (Standard - wie Grid 1, nur neue, tiefere Level)</option>
      <option value="true">An - zuletzt gekauftes Level kann zusätzlich erneut auslösen</option>
    </select>
  </div>
  <div data-mode="grid_v2" data-requires="g2_revisit_enabled"><label>Mindest-Erholung für "wieder scharf" (% der Grid-Stufe)</label><input type="number" step="1" min="1" max="200" id="g2_revisit_rearm_pct"></div>
  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Nachkauf-Größe verdoppeln: AUS (Standard) = jeder Nachkauf nutzt dieselbe Positionsgröße
    (Margin × Hebel). AN = jede weitere Nachkauf-Stufe verdoppelt die Größe der vorherigen
    (1x, 2x, 4x, 8x, ...) - z.B. bei 100$ Basisgröße: 1. Nachkauf 100$, 2. Nachkauf 200$,
    3. Nachkauf 400$, 4. Nachkauf 800$, begrenzt durch "Max. Nachkauf" oben.
  </div>
  <div data-mode="grid_v2"><label>Nachkauf-Größe verdoppeln</label>
    <select class="cfg" id="g2_double_enabled">
      <option value="false">Aus (Standard - immer gleiche Größe)</option>
      <option value="true">An - jede Stufe verdoppelt die vorherige</option>
    </select>
  </div>
  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Alternative zur festen Verdopplung oben: frei wählbarer Faktor statt fix ×2 - greift nur,
    wenn "Nachkauf-Größe verdoppeln" AUS ist. 1.0 = aus (gleiche Größe, Standard), z.B. 1.5 = jede
    Stufe 50% größer als die vorherige.
  </div>
  <div data-mode="grid_v2"><label>Nachkauf-Größe Multiplikator</label><input type="number" step="0.01" min="1" id="g2_size_multiplier"></div>
  <div data-mode="grid_v2" style="grid-column:1/-1; font-size:12px; color:var(--text-dim); padding:2px 0;">
    Nachkauf-Abstand-Multiplikator: 1.0 = fixer Abstand wie bisher (Standard). Größer als 1.0 =
    jeder weitere Nachkauf braucht einen größeren Abstand als der vorherige (z.B. 1.3 = jede Stufe
    30% weiter entfernt) - verteilt die Nachkäufe über eine größere Preisspanne statt sie am Anfang
    zu stapeln.
  </div>
  <div data-mode="grid_v2"><label>Nachkauf-Abstand Multiplikator</label><input type="number" step="0.01" min="1" id="g2_deviation_multiplier"></div>
  <div><label>Modus</label>
    <select class="cfg" id="dry_run">
      <option value="true">DRY RUN (Simulation)</option>
      <option value="false">LIVE (echte Orders!)</option>
    </select>
  </div>
  <div><label>Binance-Datenquelle (für alle Kerzen-Strategien, Backtest + Live)</label>
    <select class="cfg" id="binance_market_type">
      <option value="spot">Spot</option>
      <option value="futures">Futures (USD-M Perpetual - zum 1:1-Vergleich mit TradingView ".P"-Charts)</option>
    </select>
  </div>
  <button type="submit">Speichern</button>
  <button type="button" id="btn-reset-defaults" title="Trägt die Grundeinstellungen der gewählten Strategie ins Formular ein (erst nach Klick auf Speichern aktiv). Margin, Hebel, Strategie-Auswahl, Konto und Datenquelle bleiben unverändert." style="margin-left:8px; background:transparent; border:1px solid var(--border, #444); color:var(--text-dim);">↺ Auf Standard zurücksetzen</button>
</form>
<div class="warn" id="live-warn">⚠️ LIVE-Modus aktiv - echte Orders werden platziert!</div>
<div style="font-size:12px; color:var(--text-dim); margin-top:8px;" id="abs-distances"></div>
</div>

<div data-mode-section="grid_classic" style="display:none;">
<h2 class="section-title">🧱 Grid-Bot</h2>
<div class="panel-card">
  <div id="gc-kpis" style="display:grid; grid-template-columns:repeat(auto-fit,minmax(130px,1fr)); gap:8px; margin-bottom:10px;"></div>
  <div id="gc-info" style="font-size:12px; color:var(--text-dim); margin-bottom:8px;">Warte auf Daten…</div>
  <div id="gc-trend-box" style="display:none; margin-bottom:10px; padding:10px; border:1px solid var(--panel-border); border-radius:12px;">
    <div style="font-size:12px; font-weight:700; margin-bottom:6px;">🧭 Richtung · oben intern, mitte swing (Marktstruktur), unten 〰 Wellenanker · <span id="gc-trend-state"></span></div>
    <div id="gc-trend-tfs" style="display:flex; gap:8px; flex-wrap:wrap;"></div>
  </div>
  <div style="display:flex; gap:8px; flex-wrap:wrap; margin-bottom:8px;">
    <button type="button" id="gc-bt">📊 Backtest (14 Tage)</button>
    <button type="button" id="gc-bt28">📊 Backtest (4 Wochen)</button>
    <button type="button" id="gc-reset">♻️ Gitter &amp; Positionen zurücksetzen</button>
    <button type="button" id="gc-initbuy">🟢 Start-Kauf jetzt ausführen</button>
  </div>
  <div id="gc-bt-out" style="font-size:12px; white-space:pre-wrap;"></div>
</div>
</div>
<div id="backtest-zone">
<h2 class="section-title">📊 Backtest (mit den oben gespeicherten Einstellungen)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die aktuell gespeicherten Strategie-Einstellungen gegen echte historische Binance-Kerzen.
    Nur für Al-Shatri Breakout und RSI Signal (Grid braucht historische Orderbuch-/Tick-Daten,
    die es nicht gibt). SL/TP werden pro Kerze am Schlusskurs geprüft,
    nicht Tick-für-Tick wie live. Lighter ist gebührenfrei, es werden also keine Gebühren simuliert.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:16px;">
    <div><label>Zeitraum</label>
      <div style="display:flex; gap:6px;">
        <input type="number" step="0.1" min="0.1" id="backtest-period" value="30" style="width:90px;">
        <select class="cfg" id="backtest-period-unit" style="width:100px;">
          <option value="days">Tage</option>
          <option value="hours">Stunden</option>
        </select>
      </div>
    </div>
    <div><label>Robustheits-Check: beste N Trades ausschließen</label><input type="number" step="1" min="0" id="backtest-exclude-top-n" value="1" style="width:100px;"></div>
    <button id="btn-backtest" style="padding:12px 24px;">▶️ Backtest starten</button>
  </div>
  <div style="font-size:12px; color:var(--text-dim); margin-top:-10px; margin-bottom:16px;">
    "Stunden" eignet sich für kleine Zeiteinheiten (Sekunden-Auflösungen, 1-3 Minuten) - so lässt
    sich z.B. gezielt "die letzten 6 Stunden" statt zwangsweise ganzer Tage testen.
  </div>
  <div id="backtest-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="backtest-results" style="display:none; margin-top:16px;">
    <div style="display:flex; gap:20px; flex-wrap:wrap; margin-bottom:12px;">
      <div><div class="label">Kerzen verarbeitet</div><div class="value" id="bt-candles">-</div></div>
      <div><div class="label">Zeitraum tatsächlich</div><div class="value" id="bt-days">-</div></div>
      <div><div class="label">Trades</div><div class="value" id="bt-trades">-</div></div>
      <div><div class="label">davon Teilverkäufe (Fills)</div><div class="value" id="bt-fills">-</div></div>
      <div><div class="label">Trefferquote</div><div class="value" id="bt-winrate">-</div></div>
      <div><div class="label">Summe aller Gewinne / Verluste $</div><div class="value" id="bt-gross">-</div></div>
      <div style="flex-basis:100%;"><div class="label">Wie oft welcher TP / SL erreicht wurde (in % der Trades)</div><div class="value" id="bt-hits" style="font-size:13px; line-height:1.7; font-weight:500;">-</div></div>
      <div><div class="label">Gesamt-PnL $</div><div class="value" id="bt-pnl">-</div></div>
      <div><div class="label">Max Drawdown $</div><div class="value" id="bt-dd">-</div></div>
      <div><div class="label">Ø Gewinn / Ø Verlust $</div><div class="value" id="bt-avg">-</div></div>
      <div><div class="label">Bester Einzel-Trade $</div><div class="value" id="bt-best-trade">-</div></div>
      <div><div class="label">PnL ohne beste N Trades $ <span style="font-weight:400;">(Robustheits-Check)</span></div><div class="value" id="bt-pnl-excl-best">-</div></div>
      <div><div class="label">Median-Trade $</div><div class="value" id="bt-median-trade">-</div></div>
    </div>
    <div style="display:flex; gap:24px; flex-wrap:wrap; margin-top:8px; padding-top:12px; border-top:1px solid var(--border);">
      <div>
        <div class="label" style="margin-bottom:6px;">🟢 Nur Long</div>
        <div style="display:flex; gap:16px; flex-wrap:wrap;">
          <div><div class="label">Trades</div><div class="value" id="bt-long-trades">-</div></div>
          <div><div class="label">Trefferquote</div><div class="value" id="bt-long-winrate">-</div></div>
          <div><div class="label">PnL $</div><div class="value" id="bt-long-pnl">-</div></div>
          <div><div class="label">Ø Gewinn / Ø Verlust $</div><div class="value" id="bt-long-avg">-</div></div>
        </div>
      </div>
      <div>
        <div class="label" style="margin-bottom:6px;">🔴 Nur Short</div>
        <div style="display:flex; gap:16px; flex-wrap:wrap;">
          <div><div class="label">Trades</div><div class="value" id="bt-short-trades">-</div></div>
          <div><div class="label">Trefferquote</div><div class="value" id="bt-short-winrate">-</div></div>
          <div><div class="label">PnL $</div><div class="value" id="bt-short-pnl">-</div></div>
          <div><div class="label">Ø Gewinn / Ø Verlust $</div><div class="value" id="bt-short-avg">-</div></div>
        </div>
      </div>
    </div>
    <div class="label" style="margin-top:16px; margin-bottom:8px;">Alle Trades (neueste zuerst)</div>
    <table id="bt-trades-table">
      <thead><tr>
        <th class="sortable" data-key="entry_ts">Start ⇅</th>
        <th class="sortable" data-key="dir">Richtung ⇅</th>
        <th class="sortable" data-key="entry">Einstieg $ ⇅</th>
        <th class="sortable" data-key="exit_ts">Ende ⇅</th>
        <th class="sortable" data-key="exit">Ausstieg $ ⇅</th>
        <th class="sortable" data-key="reason">Grund ⇅</th>
        <th class="sortable" data-key="pnl">PnL $ ⇅</th>
        <th class="sortable" data-key="mae_usd" title="Tiefster Stand des offenen PnL während der Position (aus 1m-Kerzen, Näherung)">Tiefster Stand $ ⇅</th>
        <th class="sortable" data-key="mfe_usd" title="Höchster Stand des offenen PnL während der Position (aus 1m-Kerzen, Näherung)">Höchster Stand $ ⇅</th>
      </tr></thead>
      <tbody></tbody>
    </table>
  </div>
</div>









<div data-mode-section="ab_breakout" style="display:none;">
<h2 class="section-title">🎲 Al-Shatri Breakout Sweep (SuperTrend-Zeiteinheit × Multiplikator)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet den übergeordneten SuperTrend-Trendfilter über alle gewählten Zeiteinheiten und einen Bereich
    von Multiplikatoren gegeneinander. Der Filter ist dabei für jede Kombination fest eingeschaltet; alles
    andere (Signal-Parameter, Ausstiegs-Modus mit SL/TP, Richtung, ASO-Filter, ATR-Periode des SuperTrends) kommt aus den
    Einstellungen oben. Die Roh-Signale werden nur EINMAL berechnet.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="ab-sweep-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="ab-sweep-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Multiplikator von</label><input type="number" step="0.1" min="0.1" id="ab-sweep-st-mult-min" value="0.1" style="width:90px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="ab-sweep-st-mult-max" value="3.0" style="width:90px;"></div>
    <div><label>Schritt</label><input type="number" step="0.01" min="0.01" id="ab-sweep-st-mult-step" value="0.1" style="width:90px;"></div>
  </div>
  <div style="margin-bottom:12px;">
    <label>SuperTrend-Zeiteinheiten (übergeordnet)</label><br>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="1m" checked> 1m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="5m" checked> 5m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="6m"> 6m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="7m"> 7m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="8m"> 8m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="9m"> 9m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="10m"> 10m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="11m"> 11m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="12m"> 12m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="13m"> 13m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="14m"> 14m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="15m" checked> 15m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="16m"> 16m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="17m"> 17m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="18m"> 18m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="19m"> 19m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="20m"> 20m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="30m" checked> 30m</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="1h" checked> 1h</label>
    <label style="display:inline-flex; gap:4px; align-items:center; margin-right:10px;"><input type="checkbox" class="ab-sweep-tf" value="4h" checked> 4h</label>
    <div style="margin-top:6px;"><button type="button" id="btn-ab-sweep-tf-6-20" style="padding:4px 10px; font-size:12px;">6–20 min alle an/aus</button></div>
    <div style="margin-top:6px;"><label>weitere (kommagetrennt, z.B. 3m,8m,2h)</label> <input type="text" id="ab-sweep-tf-extra" placeholder="optional" style="width:180px;"></div>
  </div>
  <div style="font-size:12px; color:var(--text-dim); padding:2px 0; margin-bottom:8px;">
    Minuten-Zeiteinheiten außerhalb von 1/3/5/15/30 Minuten (6–14, 16–20 usw.) setzt der Bot selbst aus 1m-Kerzen
    zusammen - die 1m-Historie wird dafür nur EINMAL geladen und für alle gewählten Zeiteinheiten wiederverwendet (der erste Lauf
    lädt bei 30 Tagen etwa 45 Anfragen, danach ist sie im Cache). Alle 20 Boxen × 30 Multiplikatoren = 600 Kombinationen = das Limit.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-ab-sweep" style="padding:12px 24px;">🎲 Sweep starten</button>
  </div>
  <div id="ab-sweep-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:16px; font-size:14px; color:var(--text-dim); display:none;" id="ab-sweep-best-tf-title">🏁 Bester Multiplikator je Zeiteinheit</h3>
  <table id="ab-sweep-best-tf-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="ab_trend_filter_resolution">ST-Zeiteinheit ⇅</th>
      <th class="sortable" data-key="ab_trend_filter_multiplier">ST-Multiplikator ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="ab-sweep-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="ab-sweep-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="ab_trend_filter_resolution">ST-Zeiteinheit ⇅</th>
      <th class="sortable" data-key="ab_trend_filter_multiplier">ST-Multiplikator ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="ab-sweep-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="ab-sweep-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="ab_trend_filter_resolution">ST-Zeiteinheit ⇅</th>
      <th class="sortable" data-key="ab_trend_filter_multiplier">ST-Multiplikator ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="ab_breakout" style="display:none;">
<h2 class="section-title">🎲 Al-Shatri Signal-Sweep (Breakout-Range × EMAs, unabhängig vom SuperTrend)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Breakout-Range (Kerzen), schnelle EMA und langsame EMA gegeneinander. Der SuperTrend-
    Trendfilter wird hier NICHT mitvariiert - er bleibt genau so an oder aus, wie oben im Strategie-
    Panel eingestellt (für den SuperTrend selbst gibt es den separaten Sweep darüber). RSI, Volumen,
    ATR-Periode, Ausstiegs-Modus, Richtung und ASO-Filter kommen ebenfalls aus den Einstellungen oben.
    Kombinationen mit schneller ≥ langsamer EMA werden automatisch übersprungen.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="ab-sig-sweep-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="ab-sig-sweep-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Breakout-Range von</label><input type="number" step="1" min="2" id="ab-sig-sweep-lb-min" value="10" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="2" id="ab-sig-sweep-lb-max" value="60" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="ab-sig-sweep-lb-step" value="10" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Schnelle EMA von</label><input type="number" step="1" min="2" id="ab-sig-sweep-fast-min" value="10" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="2" id="ab-sig-sweep-fast-max" value="60" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="ab-sig-sweep-fast-step" value="10" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Langsame EMA von</label><input type="number" step="1" min="2" id="ab-sig-sweep-slow-min" value="30" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="2" id="ab-sig-sweep-slow-max" value="150" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="ab-sig-sweep-slow-step" value="20" style="width:80px;"></div>
  </div>
  <div style="font-size:12px; color:var(--text-dim); padding:2px 0; margin-bottom:8px;">
    Limit 600 gültige Kombinationen (nur fast &lt; slow zählt). Bei den Standardwerten sind das
    6 × 6 × 7 = 252 mögliche, davon ein Teil ungültig (fast ≥ slow) und übersprungen.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-ab-sig-sweep" style="padding:12px 24px;">🎲 Sweep starten</button>
  </div>
  <div id="ab-sig-sweep-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="ab-sig-sweep-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="ab-sig-sweep-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="ab_lookback">Breakout-Range ⇅</th>
      <th class="sortable" data-key="ab_fast_len">Schnelle EMA ⇅</th>
      <th class="sortable" data-key="ab_slow_len">Langsame EMA ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="ab-sig-sweep-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="ab-sig-sweep-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="ab_lookback">Breakout-Range ⇅</th>
      <th class="sortable" data-key="ab_fast_len">Schnelle EMA ⇅</th>
      <th class="sortable" data-key="ab_slow_len">Langsame EMA ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="ema_rsi" style="display:none;">
<h2 class="section-title">🎲 EMA + RSI Sweep (EMA-Länge × RSI-Länge)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet EMA-Länge und RSI-Länge gegeneinander. Mittellinie, SL-Kerzen, TP-Schritt, Ausstiegs-Modus und Richtung kommen aus den Einstellungen oben. SL und TP in derselben Kerze: der SL gewinnt.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="er-sweep-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="er-sweep-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>EMA von</label><input type="number" step="1" min="1" id="er-sweep-ema-min" value="5" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="1" id="er-sweep-ema-max" value="50" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="er-sweep-ema-step" value="5" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>RSI von</label><input type="number" step="1" min="2" id="er-sweep-rsi-min" value="7" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="2" id="er-sweep-rsi-max" value="28" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="er-sweep-rsi-step" value="7" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-er-sweep" style="padding:12px 24px;">🎲 Sweep starten</button>
  </div>
  <div id="er-sweep-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="er-sweep-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="er-sweep-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="er_ema_len">EMA-Länge ⇅</th>
      <th class="sortable" data-key="er_rsi_len">RSI-Länge ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="er-sweep-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="er-sweep-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="er_ema_len">EMA-Länge ⇅</th>
      <th class="sortable" data-key="er_rsi_len">RSI-Länge ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="wellenanker" style="display:none;">
<h2 class="section-title">🎲 Wellenanker Sweep (Zone 1 × Max. Nachkäufe × Stop-Loss $)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Zone 1 gegen Max. Nachkäufe (0-20) und Stop-Loss ($). TP-Modus (samt Überlauflinie/TP-
    Betrag) sowie die Wellen-Parameter (Kanal-/Durchschnitt-Länge, Signallinien-Glättung, Quelle,
    Wellen-Skalierung) kommen unverändert aus den Einstellungen oben.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="wa-sweep-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="wa-sweep-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zone 1 von</label><input type="number" step="1" min="1" id="wa-sweep-zone1-min" value="30" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="1" id="wa-sweep-zone1-max" value="80" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="wa-sweep-zone1-step" value="1" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div style="color:var(--text-dim); font-size:12px; max-width:200px;">Nur im Modus „Level" (statt Zone 1):</div>
    <div><label>Level-Abstand von</label><input type="number" step="0.5" min="0" max="30" id="wa-sweep-lvl-min" value="0" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.5" min="0" max="30" id="wa-sweep-lvl-max" value="30" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="0.5" min="0.5" id="wa-sweep-lvl-step" value="2" style="width:80px;"></div>
    <label style="font-size:13px;"><input type="checkbox" id="wa-sweep-line-signal" checked style="width:auto; vertical-align:middle;"> Signallinie</label>
    <label style="font-size:13px;"><input type="checkbox" id="wa-sweep-line-wave" checked style="width:auto; vertical-align:middle;"> Welle</label>
    <label style="font-size:13px;"><input type="checkbox" id="wa-sweep-line-both" checked style="width:auto; vertical-align:middle;"> Beide</label>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Max. Nachkäufe von</label><input type="number" step="1" min="0" max="20" id="wa-sweep-nachkauf-min" value="0" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="0" max="20" id="wa-sweep-nachkauf-max" value="4" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Stop-Loss ($) von</label><input type="number" step="0.5" min="0.1" id="wa-sweep-sl-min" value="5" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.5" min="0.1" id="wa-sweep-sl-max" value="25" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="0.5" min="0.1" id="wa-sweep-sl-step" value="2" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-wa-sweep" style="padding:12px 24px;">🎲 Sweep starten</button>
  </div>
  <div id="wa-sweep-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wa-sweep-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="wa-sweep-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="wa_zone1">Zone 1 / Level ⇅</th>
      <th class="sortable" data-key="wa_level_line">Linie ⇅</th>
      <th class="sortable" data-key="wa_max_nachkauf">Max. Nachkäufe ⇅</th>
      <th class="sortable" data-key="wa_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wa-sweep-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="wa-sweep-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="wa_zone1">Zone 1 / Level ⇅</th>
      <th class="sortable" data-key="wa_level_line">Linie ⇅</th>
      <th class="sortable" data-key="wa_max_nachkauf">Max. Nachkäufe ⇅</th>
      <th class="sortable" data-key="wa_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="dollar701" style="display:none;">
<h2 class="section-title">🎲 Dollar701 Monte-Carlo (Sensitivity × Stop-Loss $ × Take-Profit $)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Zieht zufällige Kombinationen aus den Bereichen unten (Sensitivity mit 2 Nachkommastellen, SL/TP in 0,1-$-Schritten) und
    simuliert jede auf denselben Kerzen. Zeitrahmen, Richtung, Cooldown, Margin und Hebel kommen aus den Einstellungen oben.
    Wichtig: einen sehr guten Einzelwert nicht blind übernehmen – die Spalte „PnL ohne beste N“ und die Trade-Zahl zeigen, ob er stabil ist.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="dv-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 2000)</label><input type="number" step="50" min="1" max="2000" id="dv-mc-runs" value="300" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="dv-mc-seed" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="dv-mc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Ausstieg im Test</label><select id="dv-mc-exit-mode"><option value="">wie in den Einstellungen</option><option value="sltp">SL / TP / Trailing</option><option value="reverse">Flip / Reverse (nur Sensitivity)</option></select></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Sensitivity von</label><input type="number" step="0.01" min="1" max="15" id="dv-mc-sens-min" value="3" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.01" min="1" max="15" id="dv-mc-sens-max" value="12" style="width:80px;"></div>
    <div><label>Stop-Loss ($) von</label><input type="number" step="0.1" min="0.1" id="dv-mc-sl-min" value="1" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="dv-mc-sl-max" value="10" style="width:80px;"></div>
    <div><label>Take-Profit ($) von</label><input type="number" step="0.1" min="0.1" id="dv-mc-tp-min" value="1" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="dv-mc-tp-max" value="10" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-dv-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="dv-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="dv-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="dv-mc-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="dv_sens">Sensitivity ⇅</th>
      <th class="sortable" data-key="dv_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="dv_tp_usd">TP $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="dv-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="dv-mc-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="dv_sens">Sensitivity ⇅</th>
      <th class="sortable" data-key="dv_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="dv_tp_usd">TP $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="zero_lag" style="display:none;">
<h2 class="section-title">🎲 Zero Lag Monte-Carlo</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Kombinationen aus Länge, Band-Faktor, Wellenanker-Kreuzung (Zone ±) und Wellenanker-Kerzen zurück (wie weit die Kreuzung zurückliegen darf). Jede Achse ist einzeln zuschaltbar: Haken weg heißt „Wert aus den Einstellungen“.
    Der Wellenanker-Filter ist im Test an, sobald eine seiner beiden Achsen aktiv ist. Zeitebene, Einstiegs-Art, Ausstieg, SL/TP, ADX, Breakeven, Trailing, Richtung, Margin und Hebel kommen aus den Einstellungen oben.
    Sind es mehr Kombinationen als „Durchläufe“, werden zufällige gezogen – dann lohnen mehrere Seeds.
    Je Zahlen-Achse werden höchstens 40 Werte gebildet; die tatsächlich getesteten Werte stehen nach dem Lauf in der Zeile unter dem Knopf.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="zl-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 2000)</label><input type="number" step="50" min="1" max="2000" id="zl-mc-runs" value="500" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="zl-mc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20)</label><input type="number" step="1" id="zl-mc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="zl-mc-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label><input type="checkbox" id="zl-mc-use-len" checked style="width:auto; vertical-align:middle;"> Länge: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="1" min="2" id="zl-mc-len-min" value="30" style="width:70px;"><input type="number" step="1" min="2" id="zl-mc-len-max" value="100" style="width:70px;"><input type="number" step="1" min="1" id="zl-mc-len-step" value="10" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="zl-mc-use-mult" checked style="width:auto; vertical-align:middle;"> Band-Faktor: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="0.1" min="0.1" id="zl-mc-mult-min" value="0.8" style="width:70px;"><input type="number" step="0.1" min="0.1" id="zl-mc-mult-max" value="2" style="width:70px;"><input type="number" step="0.1" min="0.1" id="zl-mc-mult-step" value="0.2" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="zl-mc-use-wfz" checked style="width:auto; vertical-align:middle;"> Wellenanker-Kreuzung (Zone ±): von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="1" min="0" max="90" id="zl-mc-wfz-min" value="20" style="width:70px;"><input type="number" step="1" min="0" max="90" id="zl-mc-wfz-max" value="50" style="width:70px;"><input type="number" step="1" min="1" id="zl-mc-wfz-step" value="10" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="zl-mc-use-wfb" checked style="width:auto; vertical-align:middle;"> Wellenanker: Kerzen zurück: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="1" min="1" max="200" id="zl-mc-wfb-min" value="3" style="width:70px;"><input type="number" step="1" min="1" max="200" id="zl-mc-wfb-max" value="30" style="width:70px;"><input type="number" step="1" min="1" id="zl-mc-wfb-step" value="3" style="width:70px;"></span></div>
    <button id="btn-zl-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="zl-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="zl-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="zl-mc-results-table" style="display:none; margin-top:8px;"><thead><tr>
      <th class="sortable" data-key="zl_length">Länge ⇅</th>
      <th class="sortable" data-key="zl_mult">Faktor ⇅</th>
      <th class="sortable" data-key="zl_wf_zone">WA Zone ± ⇅</th>
      <th class="sortable" data-key="zl_wf_bars">WA Kerzen ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen ⇅</th>
      <th></th></tr></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="zl-mc-worst-title">📉 Die 20 schlechtesten</h3>
  <table id="zl-mc-worst-table" style="display:none; margin-top:8px;"><thead><tr>
      <th class="sortable" data-key="zl_length">Länge ⇅</th>
      <th class="sortable" data-key="zl_mult">Faktor ⇅</th>
      <th class="sortable" data-key="zl_wf_zone">WA Zone ± ⇅</th>
      <th class="sortable" data-key="zl_wf_bars">WA Kerzen ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen ⇅</th>
      <th></th></tr></thead><tbody></tbody></table>
</div>
</div>

<div data-mode-section="sar_ema" style="display:none;">
<h2 class="section-title">🎲 SAR + EMA Monte-Carlo</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Kombinationen aus SAR Start, SAR Schritt, SAR Maximum und EMA-Länge. Jede Achse ist einzeln zuschaltbar: Haken weg heißt „Wert aus den Einstellungen“.
    Zeitebene, Fenster (erste N Kerzen), Richtung, SAR-Ende, SL/TP, Margin und Hebel kommen aus den Einstellungen oben.
    Sind es mehr Kombinationen als „Durchläufe“, werden zufällige gezogen – dann lohnen mehrere Seeds.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="sa-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 2000)</label><input type="number" step="50" min="1" max="2000" id="sa-mc-runs" value="500" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="sa-mc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20)</label><input type="number" step="1" id="sa-mc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="sa-mc-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label><input type="checkbox" id="sa-mc-use-start" checked style="width:auto; vertical-align:middle;"> SAR Start: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="0.01" min="0.001" id="sa-mc-start-min" value="0.01" style="width:70px;"><input type="number" step="0.01" min="0.001" id="sa-mc-start-max" value="0.03" style="width:70px;"><input type="number" step="0.01" min="0.001" id="sa-mc-start-step" value="0.01" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="sa-mc-use-inc" checked style="width:auto; vertical-align:middle;"> SAR Schritt: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="0.01" min="0.001" id="sa-mc-inc-min" value="0.01" style="width:70px;"><input type="number" step="0.01" min="0.001" id="sa-mc-inc-max" value="0.03" style="width:70px;"><input type="number" step="0.01" min="0.001" id="sa-mc-inc-step" value="0.01" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="sa-mc-use-max" checked style="width:auto; vertical-align:middle;"> SAR Maximum: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="0.05" min="0.001" id="sa-mc-max-min" value="0.1" style="width:70px;"><input type="number" step="0.05" min="0.001" id="sa-mc-max-max" value="0.3" style="width:70px;"><input type="number" step="0.05" min="0.001" id="sa-mc-max-step" value="0.1" style="width:70px;"></span></div>
    <div><label><input type="checkbox" id="sa-mc-use-ema" checked style="width:auto; vertical-align:middle;"> EMA Länge: von / bis / Schritt</label>
      <span style="display:flex; gap:4px;"><input type="number" step="1" min="1" id="sa-mc-ema-min" value="5" style="width:70px;"><input type="number" step="1" min="1" id="sa-mc-ema-max" value="20" style="width:70px;"><input type="number" step="1" min="1" id="sa-mc-ema-step" value="1" style="width:70px;"></span></div>
    <div><label>Ausstiege testen (Breakeven/Trailing-Werte aus den Einstellungen)</label>
      <span style="display:flex; flex-wrap:wrap; gap:10px; font-size:12px;">
        <label><input type="checkbox" id="sa-mc-ex-none" style="width:auto; vertical-align:middle;"> nur Wechsel</label>
        <label><input type="checkbox" id="sa-mc-ex-sar" checked style="width:auto; vertical-align:middle;"> SAR-Ende</label>
        <label><input type="checkbox" id="sa-mc-ex-be" style="width:auto; vertical-align:middle;"> Breakeven</label>
        <label><input type="checkbox" id="sa-mc-ex-trail" style="width:auto; vertical-align:middle;"> Trailing</label>
        <label><input type="checkbox" id="sa-mc-ex-combo" style="width:auto; vertical-align:middle;"> + alle Mischungen</label>
      </span></div>
    <button id="btn-sa-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="sa-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="sa-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="sa-mc-results-table" style="display:none; margin-top:8px;"><thead><tr>
      <th class="sortable" data-key="sa_start">SAR Start ⇅</th>
      <th class="sortable" data-key="sa_inc">SAR Schritt ⇅</th>
      <th class="sortable" data-key="sa_max">SAR Max ⇅</th>
      <th class="sortable" data-key="sa_ema_len">EMA ⇅</th>
      <th class="sortable" data-key="sa_exits">Ausstieg ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen ⇅</th>
      <th></th></tr></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="sa-mc-worst-title">📉 Die 20 schlechtesten</h3>
  <table id="sa-mc-worst-table" style="display:none; margin-top:8px;"><thead><tr>
      <th class="sortable" data-key="sa_start">SAR Start ⇅</th>
      <th class="sortable" data-key="sa_inc">SAR Schritt ⇅</th>
      <th class="sortable" data-key="sa_max">SAR Max ⇅</th>
      <th class="sortable" data-key="sa_ema_len">EMA ⇅</th>
      <th class="sortable" data-key="sa_exits">Ausstieg ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen ⇅</th>
      <th></th></tr></thead><tbody></tbody></table>
</div>
</div>

<div data-mode-section="vwap_cross" style="display:none;">
<h2 class="section-title">🎲 EMA 9 + VWAP Monte-Carlo</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Kombinationen der Werte, die das <b>Signal</b> verändern. Jede Achse ist einzeln zuschaltbar: Haken weg heißt „Wert aus den Einstellungen“, also nur ein Wert auf dieser Achse.
    Alles andere (VWAP-Quelle und -Periode, Stop-Loss, TP, TP1, Breakeven, Richtung, Margin, Hebel) kommt aus den Einstellungen oben.
    Sind es mehr Kombinationen als „Durchläufe“, werden zufällige gezogen – dann lohnen mehrere Seeds.
    Nicht den besten Einzelwert blind übernehmen: Die Spalte „PnL ohne beste N“ und die Trade-Zahl zeigen, ob er stabil ist.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="vc-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 2000)</label><input type="number" step="50" min="1" max="2000" id="vc-mc-runs" value="500" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="vc-mc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="vc-mc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="vc-mc-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label><input type="checkbox" id="vc-mc-use-res" checked style="width:auto; vertical-align:middle;"> Zeitebene</label><input type="text" id="vc-mc-res" value="1m, 3m, 5m, 15m" style="width:190px;"></div>
    <div><label><input type="checkbox" id="vc-mc-use-ema" checked style="width:auto; vertical-align:middle;"> EMA-Länge</label><input type="text" id="vc-mc-ema" value="5, 9, 14, 21" style="width:160px;"></div>
    <div><label><input type="checkbox" id="vc-mc-use-minpct" checked style="width:auto; vertical-align:middle;"> Mindestabstand %</label><input type="text" id="vc-mc-minpct" value="0, 0.02, 0.05, 0.1" style="width:170px;"></div>
    <div><label><input type="checkbox" id="vc-mc-use-confirm" checked style="width:auto; vertical-align:middle;"> Bestätigung (Kerzen)</label><input type="text" id="vc-mc-confirm" value="1, 2, 3" style="width:130px;"></div>
    <div><label><input type="checkbox" id="vc-mc-use-adx" style="width:auto; vertical-align:middle;"> ADX-Schwelle</label><input type="text" id="vc-mc-adx" value="0, 20, 25" style="width:130px;"></div>
    <button id="btn-vc-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="vc-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="vc-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="vc-mc-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="vc_resolution">Zeitebene ⇅</th>
      <th class="sortable" data-key="vc_ema_len">EMA ⇅</th>
      <th class="sortable" data-key="vc_cross_min_pct">Mindestabstand % ⇅</th>
      <th class="sortable" data-key="vc_cross_confirm">Bestätigung ⇅</th>
      <th class="sortable" data-key="vc_adx_min">ADX ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="vc-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="vc-mc-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="vc_resolution">Zeitebene ⇅</th>
      <th class="sortable" data-key="vc_ema_len">EMA ⇅</th>
      <th class="sortable" data-key="vc_cross_min_pct">Mindestabstand % ⇅</th>
      <th class="sortable" data-key="vc_cross_confirm">Bestätigung ⇅</th>
      <th class="sortable" data-key="vc_adx_min">ADX ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="gold_scalper" style="display:none;">
<h2 class="section-title">🎲 Gold Scalper Monte-Carlo (Referenz-Zeitrahmen × ATR-Bänder)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet Kombinationen aus <b>Referenz-Zeitrahmen</b> (das „Resolution“ des Indikators: Hoch/Tief der letzten abgeschlossenen Kerze), <b>Stop-Loss-Band</b> (= Risiko R, TP1 liegt bei R × Faktor) und <b>mitlaufendem Band</b> für den Rest nach TP1
    (Standard 1 bis 3 in 0,2er-Schritten) auf denselben Kerzen. Sind es mehr Kombinationen als „Durchläufe“, werden zufällige gezogen.
    Der <b>Basis-Zeitrahmen</b> (auf dem gehandelt wird) kommt aus den Einstellungen oben; optional kannst du unten mehrere angeben. Richtung, RSI/Banker, ATR-Länge, TP1-Anteil, Cooldown, Margin und Hebel kommen ebenfalls aus den Einstellungen. Im Test „Von Signal zu Signal“ variieren nur die Zeitrahmen.
    Einen sehr guten Einzelwert nicht blind übernehmen – die Spalte „PnL ohne beste N“ und die Trade-Zahl zeigen, ob er stabil ist.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="gq-mc-days" value="30" style="width:90px;"></div>
    <div><label>Referenz-Zeitrahmen (kommagetrennt; erlaubt: 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d)</label><input type="text" id="gq-mc-htf" value="1h, 2h, 4h, 1d" style="width:240px;"></div>
    <div><label>Basis-Zeitrahmen (leer = wie in den Einstellungen)</label><input type="text" id="gq-mc-res" value="" placeholder="z. B. 30s, 1m, 5m" style="width:200px;"></div>
    <div><label>Durchläufe (max. 2000)</label><input type="number" step="50" min="1" max="2000" id="gq-mc-runs" value="500" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="gq-mc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="gq-mc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="gq-mc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Ausstieg im Test</label><select id="gq-mc-exit-mode"><option value="">wie in den Einstellungen</option><option value="bands">ATR-Bänder</option><option value="signal">Von Signal zu Signal (nur Zeitrahmen)</option></select></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>ATR-Bänder von</label><input type="number" step="0.1" min="0.1" id="gq-mc-mult-min" value="1" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="gq-mc-mult-max" value="3" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="0.05" min="0.05" id="gq-mc-mult-step" value="0.2" style="width:80px;"></div>
    <button id="btn-gq-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="gq-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gq-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="gq-mc-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="gq_htf_resolution">Referenz ⇅</th>
      <th class="sortable" data-key="gq_resolution">Basis ⇅</th>
      <th class="sortable" data-key="gq_sl_mult">SL-Band ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gq-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="gq-mc-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="gq_htf_resolution">Referenz ⇅</th>
      <th class="sortable" data-key="gq_resolution">Basis ⇅</th>
      <th class="sortable" data-key="gq_sl_mult">SL-Band ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="wt_div" style="display:none;">
<h2 class="section-title">🎲 WT-Divergenz Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Regulär/Hidden, Ausstieg, Richtung, SL/TP, Margin, Hebel). Die aktuellen Einstellungen laufen immer als Referenz mit und entsprechen dem Backtest.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, die Welle läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades.
    Tipp: nur 2–3 Werte gleichzeitig variieren; Divergenz-Signale sind selten, nimm also genug Tage (60+ bei 15m). Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="wdmc-on-n1"></td><td>Kanal-Länge n1 (10)</td>
      <td><input type="number" step="1" id="wdmc-min-n1" value="6" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-n1" value="16" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-n2"></td><td>Durchschnitt-Länge n2 (21)</td>
      <td><input type="number" step="1" id="wdmc-min-n2" value="14" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-n2" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-sig"></td><td>Signallinie-Glättung (4)</td>
      <td><input type="number" step="1" id="wdmc-min-sig" value="2" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-sig" value="8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-scale"></td><td>Wellen-Skalierung (1,35)</td>
      <td><input type="number" step="0.05" id="wdmc-min-scale" value="1.0" style="width:80px;"></td>
      <td><input type="number" step="0.05" id="wdmc-max-scale" value="2.0" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-pl" checked></td><td>Pivot links (5)</td>
      <td><input type="number" step="1" id="wdmc-min-pl" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-pl" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-pr" checked></td><td>Pivot rechts (3)</td>
      <td><input type="number" step="1" id="wdmc-min-pr" value="2" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-pr" value="6" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-minr"></td><td>Min. Abstand der Pivots (5)</td>
      <td><input type="number" step="1" id="wdmc-min-minr" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-minr" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-maxr" checked></td><td>Max. Abstand der Pivots (60)</td>
      <td><input type="number" step="1" id="wdmc-min-maxr" value="30" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-maxr" value="120" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-os"></td><td>Bullisch ab Welle ≤ (Pine: -65)</td>
      <td><input type="number" step="1" id="wdmc-min-os" value="-80" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-os" value="-40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-ob"></td><td>Bärisch ab Welle ≥ (Pine: 45)</td>
      <td><input type="number" step="1" id="wdmc-min-ob" value="30" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-ob" value="70" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-exit_zone"></td><td>Ausstiegs-Zone (nur bei „Cross auf der anderen Seite", Wellenanker: 53)</td>
      <td><input type="number" step="1" id="wdmc-min-exit_zone" value="30" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-exit_zone" value="70" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-cross_zone"></td><td>Cross-Zone für den Einstieg (nur bei Einstiegs-Art Cross/Beides, 0 = überall)</td>
      <td><input type="number" step="1" id="wdmc-min-cross_zone" value="30" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-cross_zone" value="70" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-max_entries"></td><td>Max. Einstiege (Nachkäufe, 1 = keine)</td>
      <td><input type="number" step="1" id="wdmc-min-max_entries" value="1" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-max_entries" value="4" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-add_dist_pct"></td><td>Mindestabstand der Nachkäufe in % (0 = aus; nur sinnvoll bei Max. Einstiege &gt; 1)</td>
      <td><input type="number" step="0.01" id="wdmc-min-add_dist_pct" value="0" style="width:80px;"></td>
      <td><input type="number" step="0.01" id="wdmc-max-add_dist_pct" value="1" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-sl_usd"></td><td>Stop-Loss $ pro Position (0 = kein SL)</td>
      <td><input type="number" step="1" id="wdmc-min-sl_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-sl_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp_usd"></td><td>Take-Profit $ pro Position (0 = kein TP)</td>
      <td><input type="number" step="1" id="wdmc-min-tp_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp1_usd"></td><td>Teil-TPs: TP1 $ (nur bei Take-Profit-Art „Teil-TPs“)</td>
      <td><input type="number" step="1" id="wdmc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (muss größer als TP1 sein)</td>
      <td><input type="number" step="1" id="wdmc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest, größer als TP2)</td>
      <td><input type="number" step="1" id="wdmc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp1_pct"></td><td>Teil-TPs: TP1 Teilverkauf % der Position</td>
      <td><input type="number" step="1" id="wdmc-min-tp1_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp1_pct" value="50" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="wdmc-on-tp2_pct"></td><td>Teil-TPs: TP2 Teilverkauf % der Restposition</td>
      <td><input type="number" step="1" id="wdmc-min-tp2_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="wdmc-max-tp2_pct" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="wdmc-days" value="60" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="wdmc-runs" value="200" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="wdmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="wdmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="wdmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="wdmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-wd-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="wdmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="wdmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wdmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="wdmc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wdmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="wdmc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wdmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="wdmc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="wdmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="wdmc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="auction_trend" style="display:none;">
<h2 class="section-title">🎲 Auction Range Migration Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Ausstieg, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, der Trend-Score läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einen einzelnen Spitzenwert.
    Tipp: Variiere 2–3 Werte gleichzeitig (z. B. Wechsel-Schwelle × Migration-Glättung × Persistence). Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="armc-on-atr"></td><td>ATR-Länge (14)</td>
      <td><input type="number" step="1" id="armc-min-atr" value="10" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-atr" value="20" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-center"></td><td>Range-Center-Einfluss (0,35)</td>
      <td><input type="number" step="0.05" id="armc-min-center" value="0.1" style="width:80px;"></td>
      <td><input type="number" step="0.05" id="armc-max-center" value="0.8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-terr"></td><td>New-Territory-Einfluss (0,45)</td>
      <td><input type="number" step="0.05" id="armc-min-terr" value="0.1" style="width:80px;"></td>
      <td><input type="number" step="0.05" id="armc-max-terr" value="1.0" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-shock"></td><td>Max. Kerzen-Impact (2,0)</td>
      <td><input type="number" step="0.25" id="armc-min-shock" value="1.0" style="width:80px;"></td>
      <td><input type="number" step="0.25" id="armc-max-shock" value="3.5" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-drive" checked></td><td>Migration-Glättung (20)</td>
      <td><input type="number" step="1" id="armc-min-drive" value="6" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-drive" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-persist" checked></td><td>Directional Persistence (13)</td>
      <td><input type="number" step="1" id="armc-min-persist" value="4" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-persist" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-min_mig"></td><td>Meaningful Migration (0,03)</td>
      <td><input type="number" step="0.01" id="armc-min-min_mig" value="0.0" style="width:80px;"></td>
      <td><input type="number" step="0.01" id="armc-max-min_mig" value="0.15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-persist_inf"></td><td>Persistence-Einfluss (0,40)</td>
      <td><input type="number" step="0.05" id="armc-min-persist_inf" value="0.1" style="width:80px;"></td>
      <td><input type="number" step="0.05" id="armc-max-persist_inf" value="0.8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-thr" checked></td><td>Wechsel-Schwelle / Reversal Threshold (0,19)</td>
      <td><input type="number" step="0.01" id="armc-min-thr" value="0.06" style="width:80px;"></td>
      <td><input type="number" step="0.01" id="armc-max-thr" value="0.4" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-overlap"></td><td>Range-Overlap-Länge (2)</td>
      <td><input type="number" step="1" id="armc-min-overlap" value="2" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-overlap" value="8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-prot"></td><td>Overlap-Schutz (0,25)</td>
      <td><input type="number" step="0.05" id="armc-min-prot" value="0.0" style="width:80px;"></td>
      <td><input type="number" step="0.05" id="armc-max-prot" value="0.7" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-be_usd"></td><td>Break-Even bei Gewinn $ (0 = aus)</td>
      <td><input type="number" step="0.5" id="armc-min-be_usd" value="2" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="armc-max-be_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-trail_start"></td><td>Trailing-Stop Start ab Gewinn $ (0 = ab Abstand)</td>
      <td><input type="number" step="0.5" id="armc-min-trail_start" value="1" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="armc-max-trail_start" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-trail_usd"></td><td>Trailing-Stop Abstand $ (0 = kein Trail)</td>
      <td><input type="number" step="0.5" id="armc-min-trail_usd" value="1" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="armc-max-trail_usd" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-sl_usd"></td><td>Stop-Loss $ pro Position (0 = kein SL)</td>
      <td><input type="number" step="1" id="armc-min-sl_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-sl_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp_usd"></td><td>Take-Profit $ pro Position (0 = kein TP)</td>
      <td><input type="number" step="1" id="armc-min-tp_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp1_usd"></td><td>Teil-TPs: TP1 $ (nur bei „Teil-TPs“)</td>
      <td><input type="number" step="1" id="armc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (größer als TP1)</td>
      <td><input type="number" step="1" id="armc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest)</td>
      <td><input type="number" step="1" id="armc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp1_pct"></td><td>Teil-TPs: TP1 Teilverkauf %</td>
      <td><input type="number" step="1" id="armc-min-tp1_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp1_pct" value="50" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="armc-on-tp2_pct"></td><td>Teil-TPs: TP2 Teilverkauf % der Restposition</td>
      <td><input type="number" step="1" id="armc-min-tp2_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="armc-max-tp2_pct" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="armc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="armc-runs" value="200" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="armc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="armc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="armc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="armc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-ar-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="armc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="armc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="armc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="armc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="armc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="armc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="armc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="armc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="armc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="armc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="green_block" style="display:none;">
<h2 class="section-title">🎲 Green Block EMA Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Signal-Zeitpunkt, Ausstieg, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, die EMA läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einen einzelnen Spitzenwert.
    <b>Raster statt Zufall:</b> passt der ganze Raum in die Durchläufe (z. B. EMA 3–12 × Blockbreite 1,0–4,0 in 0,1-Schritten = 310 Kombinationen bei Durchläufen ≥ 310), wird <b>jede</b> Kombination getestet. Tipp: Variiere erst EMA × Blockbreite, setze die besten Werte oben und variiere danach SL/Break-Even/TP. Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="gbmc-on-ema" checked></td><td>EMA-Länge (aktuell Einstellung)</td>
      <td><input type="number" step="1" id="gbmc-min-ema" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-ema" value="12" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-width" checked></td><td>Blockbreite (Linien-Dicke)</td>
      <td><input type="number" step="0.1" id="gbmc-min-width" value="1.0" style="width:80px;"></td>
      <td><input type="number" step="0.1" id="gbmc-max-width" value="4.0" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-sl_usd"></td><td>Stop-Loss $ pro Position (0 = kein SL)</td>
      <td><input type="number" step="1" id="gbmc-min-sl_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-sl_usd" value="20" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-sl_line_buf"></td><td>SL-Abstand zur Trigger-Linie $ (nur bei „SL an der Linie“ = An)</td>
      <td><input type="number" step="0.1" id="gbmc-min-sl_line_buf" value="0" style="width:80px;"></td>
      <td><input type="number" step="0.1" id="gbmc-max-sl_line_buf" value="5" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-be_usd"></td><td>Break-Even bei Gewinn $ (0 = aus)</td>
      <td><input type="number" step="0.5" id="gbmc-min-be_usd" value="2" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="gbmc-max-be_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-be_plus"></td><td>Break-Even Aufschlag $ ins Plus</td>
      <td><input type="number" step="0.1" id="gbmc-min-be_plus" value="0" style="width:80px;"></td>
      <td><input type="number" step="0.1" id="gbmc-max-be_plus" value="2" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp_usd"></td><td>Take-Profit $ pro Position (0 = kein TP; nur Modus „Ein TP“)</td>
      <td><input type="number" step="1" id="gbmc-min-tp_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp1_usd"></td><td>Teil-TPs: TP1 $ (nur bei „Teil-TPs“)</td>
      <td><input type="number" step="1" id="gbmc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (größer als TP1)</td>
      <td><input type="number" step="1" id="gbmc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest)</td>
      <td><input type="number" step="1" id="gbmc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp1_pct"></td><td>Teil-TPs: TP1 Teilverkauf %</td>
      <td><input type="number" step="1" id="gbmc-min-tp1_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp1_pct" value="50" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="gbmc-on-tp2_pct"></td><td>Teil-TPs: TP2 Teilverkauf % der Restposition</td>
      <td><input type="number" step="1" id="gbmc-min-tp2_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="gbmc-max-tp2_pct" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="gbmc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="gbmc-runs" value="400" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="gbmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="gbmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="gbmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="gbmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-gb-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="gbmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="gbmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gbmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="gbmc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gbmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="gbmc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gbmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="gbmc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="gbmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="gbmc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="green_block" style="display:none;">
<h2 class="section-title">🕒 Green Block EMA Zeiteinheiten-Test (Monte-Carlo)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die <b>aktuellen Einstellungen</b> oben (EMA, Blockstufe Grün/Gelb, Invertiert, SL/Break-Even/TP, Wellenanker-Filter ...) auf <b>jeder angehakten Zeiteinheit</b> und sortiert nach PnL. Alle Zeiteinheiten werden aus 1m-Kerzen gebildet und handeln im <b>selben Zeitfenster</b> (die Einlaufzeit der EMA richtet sich nach der langsamsten Zeiteinheit - bei 4h sind das einige Tage, wähle daher genug Tage). <b>Training/Test:</b> die ersten 70 % des Fensters sind „Training“, die letzten 30 % „Test“; „robust“ = in beiden im Plus, mit mindestens 3 Test-Trades. Achte auf <b>benachbarte Zeiteinheiten mit ähnlich gutem Ergebnis</b>, nicht auf einen einzelnen Ausreißer.
  </div>
  <div style="margin-bottom:12px;"><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="1m" checked style="width:auto;"> 1m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="3m" checked style="width:auto;"> 3m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="5m" checked style="width:auto;"> 5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="15m" checked style="width:auto;"> 15m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="30m" checked style="width:auto;"> 30m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="1h" checked style="width:auto;"> 1h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="100m" checked style="width:auto;"> 100m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="110m" checked style="width:auto;"> 110m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="120m" checked style="width:auto;"> 120m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="130m" checked style="width:auto;"> 130m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="140m" checked style="width:auto;"> 140m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="150m" checked style="width:auto;"> 150m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="160m" checked style="width:auto;"> 160m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="170m" checked style="width:auto;"> 170m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="180m" checked style="width:auto;"> 180m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="190m" checked style="width:auto;"> 190m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="200m" checked style="width:auto;"> 200m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="210m" checked style="width:auto;"> 210m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="220m" checked style="width:auto;"> 220m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="230m" checked style="width:auto;"> 230m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="gbtf-on" value="4h" checked style="width:auto;"> 4h</label>
    <div style="margin-top:6px;"><button type="button" id="gbtf-all" style="padding:4px 10px; font-size:12px;">alle</button> <button type="button" id="gbtf-none" style="padding:4px 10px; font-size:12px;">keine</button></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="gbtf-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="gbtf-exclude-top-n" value="1" style="width:90px;"></div>
    <button id="btn-gb-tf-mc" style="padding:12px 24px;">🕒 Zeiteinheiten testen</button>
  </div>
  <div id="gbtf-status" style="color:var(--text-dim); font-size:13px;"></div>
  <table id="gbtf-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="minutes">Zeiteinheit ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Test-Trades ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th class="sortable" data-key="robust">Robust ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="ema_angle" style="display:none;">
<h2 class="section-title">🎲 EMA Winkel Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Signal-Zeitpunkt, Ausstieg, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, die EMA läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einen einzelnen Spitzenwert.
    <b>Raster statt Zufall:</b> passt der ganze Raum in die Durchläufe, wird <b>jede</b> Kombination getestet. Tipp: variiere erst EMA × Winkel × Schwelle, setze die besten Werte oben und variiere danach SL/Break-Even/TP. Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="eamc-on-ema" checked></td><td>EMA-Länge</td>
      <td><input type="number" step="1" id="eamc-min-ema" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-ema" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-lookback" checked></td><td>Winkel über X Kerzen</td>
      <td><input type="number" step="1" id="eamc-min-lookback" value="2" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-lookback" value="6" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-factor"></td><td>Winkel-Skalierung</td>
      <td><input type="number" step="1" id="eamc-min-factor" value="6" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-factor" value="16" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-deg" checked></td><td>Signal ab Winkel (Grad)</td>
      <td><input type="number" step="1" id="eamc-min-deg" value="55" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-deg" value="80" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-sl_usd"></td><td>Stop-Loss $ pro Position (0 = kein SL)</td>
      <td><input type="number" step="1" id="eamc-min-sl_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-sl_usd" value="20" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-be_usd"></td><td>Break-Even bei Gewinn $ (0 = aus)</td>
      <td><input type="number" step="0.5" id="eamc-min-be_usd" value="2" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="eamc-max-be_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp_usd"></td><td>Ein-TP $ (nur Modus „Ein TP“)</td>
      <td><input type="number" step="1" id="eamc-min-tp_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp1_usd"></td><td>Teil-TPs: TP1 $ (nur bei „Teil-TPs“)</td>
      <td><input type="number" step="1" id="eamc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (größer als TP1)</td>
      <td><input type="number" step="1" id="eamc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest)</td>
      <td><input type="number" step="1" id="eamc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp1_pct"></td><td>Teil-TPs: TP1 Teilverkauf %</td>
      <td><input type="number" step="1" id="eamc-min-tp1_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp1_pct" value="50" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="eamc-on-tp2_pct"></td><td>Teil-TPs: TP2 Teilverkauf % der Restposition</td>
      <td><input type="number" step="1" id="eamc-min-tp2_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="eamc-max-tp2_pct" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="eamc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="eamc-runs" value="400" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="eamc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="eamc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="eamc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="eamc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-ea-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="eamc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="eamc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="eamc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="eamc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="eamc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="eamc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="eamc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="eamc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="eamc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="eamc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="ema_angle" style="display:none;">
<h2 class="section-title">🕒 EMA Winkel Zeiteinheiten-Test (Monte-Carlo)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die <b>aktuellen Einstellungen</b> oben (EMA, Winkel, Schwelle, Sofort-Signal, SL/Break-Even/TP ...) auf <b>jeder angehakten Zeiteinheit</b> und sortiert nach PnL. Alle Zeiteinheiten werden aus 1m-Kerzen gebildet und handeln im <b>selben Zeitfenster</b> (die Einlaufzeit der EMA richtet sich nach der langsamsten Zeiteinheit - bei 4h sind das einige Tage, wähle daher genug Tage). <b>Training/Test:</b> die ersten 70 % des Fensters sind „Training“, die letzten 30 % „Test“; „robust“ = in beiden im Plus, mit mindestens 3 Test-Trades. Achte auf <b>benachbarte Zeiteinheiten mit ähnlich gutem Ergebnis</b>, nicht auf einen einzelnen Ausreißer.
  </div>
  <div style="margin-bottom:12px;"><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="1m" checked style="width:auto;"> 1m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="3m" checked style="width:auto;"> 3m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="5m" checked style="width:auto;"> 5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="15m" checked style="width:auto;"> 15m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="30m" checked style="width:auto;"> 30m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="1h" checked style="width:auto;"> 1h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="100m" checked style="width:auto;"> 100m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="110m" checked style="width:auto;"> 110m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="120m" checked style="width:auto;"> 120m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="130m" checked style="width:auto;"> 130m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="140m" checked style="width:auto;"> 140m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="150m" checked style="width:auto;"> 150m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="160m" checked style="width:auto;"> 160m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="170m" checked style="width:auto;"> 170m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="180m" checked style="width:auto;"> 180m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="190m" checked style="width:auto;"> 190m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="200m" checked style="width:auto;"> 200m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="210m" checked style="width:auto;"> 210m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="220m" checked style="width:auto;"> 220m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="230m" checked style="width:auto;"> 230m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="eatf-on" value="4h" checked style="width:auto;"> 4h</label>
    <div style="margin-top:6px;"><button type="button" id="eatf-all" style="padding:4px 10px; font-size:12px;">alle</button> <button type="button" id="eatf-none" style="padding:4px 10px; font-size:12px;">keine</button></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="eatf-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="eatf-exclude-top-n" value="1" style="width:90px;"></div>
    <button id="btn-ea-tf-mc" style="padding:12px 24px;">🕒 Zeiteinheiten testen</button>
  </div>
  <div id="eatf-status" style="color:var(--text-dim); font-size:13px;"></div>
  <table id="eatf-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="minutes">Zeiteinheit ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Test-Trades ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th class="sortable" data-key="robust">Robust ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="phenomenon" style="display:none;">
<h2 class="section-title">🎲 PHENOMENON Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Signal-Zeitpunkt, Ausstieg, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, die EMA läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einen einzelnen Spitzenwert.
    <b>Raster statt Zufall:</b> passt der ganze Raum in die Durchläufe, wird <b>jede</b> Kombination getestet. Tipp: variiere erst RSI-Länge × Level × Pivots, setze die besten Werte oben und variiere danach SL/Break-Even/TP. Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="phmc-on-rsi" checked></td><td>RSI-Länge</td>
      <td><input type="number" step="any" id="phmc-min-rsi" value="8" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-rsi" value="16" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-low" checked></td><td>Unteres Level</td>
      <td><input type="number" step="any" id="phmc-min-low" value="30" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-low" value="45" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-high" checked></td><td>Oberes Level</td>
      <td><input type="number" step="any" id="phmc-min-high" value="55" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-high" value="70" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-pl" checked></td><td>Pivot links</td>
      <td><input type="number" step="any" id="phmc-min-pl" value="2" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-pl" value="6" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-pr" checked></td><td>Pivot rechts</td>
      <td><input type="number" step="any" id="phmc-min-pr" value="1" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-pr" value="4" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-gap" checked></td><td>Max. Abstand Punkt 1 → letzter Punkt (Kerzen)</td>
      <td><input type="number" step="any" id="phmc-min-gap" value="50" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-gap" value="150" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-wait" checked></td><td>Max. Warten auf Level-Kreuzung (Kerzen)</td>
      <td><input type="number" step="any" id="phmc-min-wait" value="30" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-wait" value="90" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-big" checked></td><td>Größe „großer Punkt“ (RSI-Punkte)</td>
      <td><input type="number" step="any" id="phmc-min-big" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-big" value="8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-sl_usd"></td><td>Stop-Loss $ (0 = aus)</td>
      <td><input type="number" step="any" id="phmc-min-sl_usd" value="2" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-sl_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-tp_usd"></td><td>Ein-TP $ (nur Modus „Ein TP“)</td>
      <td><input type="number" step="any" id="phmc-min-tp_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-tp_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-be_usd"></td><td>Break-Even ab $</td>
      <td><input type="number" step="any" id="phmc-min-be_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-be_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-tp1_usd"></td><td>Teil-TPs: TP1 $</td>
      <td><input type="number" step="any" id="phmc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (größer als TP1)</td>
      <td><input type="number" step="any" id="phmc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="phmc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest)</td>
      <td><input type="number" step="any" id="phmc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="any" id="phmc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="phmc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="phmc-runs" value="400" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="phmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="phmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="phmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="phmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-ph-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="phmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="phmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="phmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="phmc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="phmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="phmc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="phmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="phmc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="phmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="phmc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="phenomenon" style="display:none;">
<h2 class="section-title">🕒 PHENOMENON Zeiteinheiten-Test (Monte-Carlo)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die <b>aktuellen Einstellungen</b> oben (EMA, Winkel, Schwelle, Sofort-Signal, SL/Break-Even/TP ...) auf <b>jeder angehakten Zeiteinheit</b> und sortiert nach PnL. Alle Zeiteinheiten werden aus 1m-Kerzen gebildet und handeln im <b>selben Zeitfenster</b> (die Einlaufzeit der EMA richtet sich nach der langsamsten Zeiteinheit - bei 4h sind das einige Tage, wähle daher genug Tage). <b>Training/Test:</b> die ersten 70 % des Fensters sind „Training“, die letzten 30 % „Test“; „robust“ = in beiden im Plus, mit mindestens 3 Test-Trades. Achte auf <b>benachbarte Zeiteinheiten mit ähnlich gutem Ergebnis</b>, nicht auf einen einzelnen Ausreißer.
  </div>
  <div style="margin-bottom:12px;"><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="1m" checked style="width:auto;"> 1m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="3m" checked style="width:auto;"> 3m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="5m" checked style="width:auto;"> 5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="15m" checked style="width:auto;"> 15m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="30m" checked style="width:auto;"> 30m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="1h" checked style="width:auto;"> 1h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="100m" checked style="width:auto;"> 100m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="110m" checked style="width:auto;"> 110m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="120m" checked style="width:auto;"> 120m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="130m" checked style="width:auto;"> 130m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="140m" checked style="width:auto;"> 140m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="150m" checked style="width:auto;"> 150m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="160m" checked style="width:auto;"> 160m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="170m" checked style="width:auto;"> 170m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="180m" checked style="width:auto;"> 180m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="190m" checked style="width:auto;"> 190m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="200m" checked style="width:auto;"> 200m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="210m" checked style="width:auto;"> 210m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="220m" checked style="width:auto;"> 220m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="230m" checked style="width:auto;"> 230m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="phtf-on" value="4h" checked style="width:auto;"> 4h</label>
    <div style="margin-top:6px;"><button type="button" id="phtf-all" style="padding:4px 10px; font-size:12px;">alle</button> <button type="button" id="phtf-none" style="padding:4px 10px; font-size:12px;">keine</button></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="phtf-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="phtf-exclude-top-n" value="1" style="width:90px;"></div>
    <button id="btn-ph-tf-mc" style="padding:12px 24px;">🕒 Zeiteinheiten testen</button>
  </div>
  <div id="phtf-status" style="color:var(--text-dim); font-size:13px;"></div>
  <table id="phtf-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="minutes">Zeiteinheit ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Test-Trades ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th class="sortable" data-key="robust">Robust ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="ema_target" style="display:none;">
<h2 class="section-title">🎲 EMA Target Monte-Carlo (EMAs frei variieren)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Die schnelle EMA bleibt dabei immer kürzer als die langsame (Kombinationen mit gedrehter Reihenfolge werden übersprungen). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades.
    Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einzelne Spitzen. Passt der ganze Raum in die Durchläufe, wird <b>jede</b> Kombination getestet. Zeitlimit etwa 70 Sekunden. Bei halben Minuten (z. B. 90 s) werden höchstens 30 Tage getestet (1-Sekunden-Daten, der erste Abruf kann mehrere Minuten dauern: bei „wird noch geladen“ einfach nochmal starten).
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="etmc-on-fast" checked></td><td>Schnelle EMA (Länge)</td>
      <td><input type="number" step="any" id="etmc-min-fast" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-fast" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-slow" checked></td><td>Langsame EMA (Länge)</td>
      <td><input type="number" step="any" id="etmc-min-slow" value="16" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-slow" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-tp1_usd"></td><td>TP1 $ (0 = aus)</td>
      <td><input type="number" step="any" id="etmc-min-tp1_usd" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-tp1_usd" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-tp1_pct"></td><td>TP1 Teilverkauf %</td>
      <td><input type="number" step="any" id="etmc-min-tp1_pct" value="25" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-tp1_pct" value="100" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-be_plus"></td><td>SL nach TP1: Aufschlag ins Plus $ (0 = Einstieg)</td>
      <td><input type="number" step="any" id="etmc-min-be_plus" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-be_plus" value="2" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-sl_usd"></td><td>Fester SL $ (0 = kein SL)</td>
      <td><input type="number" step="any" id="etmc-min-sl_usd" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-sl_usd" value="5" style="width:80px;"></td></tr>

    <tr><td><input type="checkbox" id="etmc-on-cross_buf"></td><td>Puffer % gegen Hin-und-her (nur „In der Kerze“)</td>
      <td><input type="number" step="any" id="etmc-min-cross_buf" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-cross_buf" value="0.05" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-exit_fast"></td><td>Ausstiegs-EMA schnell (Länge, nur wenn Ausstieg „An“)</td>
      <td><input type="number" step="any" id="etmc-min-exit_fast" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-exit_fast" value="10" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-exit_slow"></td><td>Ausstiegs-EMA langsam (Länge, nur wenn Ausstieg „An“)</td>
      <td><input type="number" step="any" id="etmc-min-exit_slow" value="11" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-exit_slow" value="30" style="width:80px;"></td></tr>



    <tr><td><input type="checkbox" id="etmc-on-pre_gap"></td><td>Vor-Kreuz: max. Abstand % (nur wenn „Einstieg vor der Kreuzung“ an)</td>
      <td><input type="number" step="any" id="etmc-min-pre_gap" value="0.02" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-pre_gap" value="0.2" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="etmc-on-pre_speed"></td><td>Vor-Kreuz: min. Annäherung % je Kerze</td>
      <td><input type="number" step="any" id="etmc-min-pre_speed" value="0.005" style="width:80px;"></td>
      <td><input type="number" step="any" id="etmc-max-pre_speed" value="0.05" style="width:80px;"></td></tr>

    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="etmc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="etmc-runs" value="400" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="etmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="etmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="etmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="etmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-et-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="etmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="etmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="etmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="etmc-lowdd-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="etmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="etmc-robust-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="etmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="etmc-top-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="etmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="etmc-worst-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
</div>
</div>

<div data-mode-section="ema_target" style="display:none;">
<h2 class="section-title">🕒 EMA Target Zeiteinheiten-Test (1m bis 10m, auch halbe Minuten)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die <b>aktuellen Einstellungen</b> oben (EMAs, TP1, Richtung ...) auf <b>jeder angehakten Zeiteinheit</b> und sortiert nach PnL. Alle Zeiteinheiten handeln im <b>selben Zeitfenster</b>. Ganze Minuten kommen aus 1m-Kerzen; sind halbe Minuten (1,5m, 2,5m ...) angehakt, werden <b>alle</b> aus 1-Sekunden-Kerzen gebaut und es werden höchstens 30 Tage getestet.
  </div>
  <div style="margin-bottom:12px;"><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="1m" checked style="width:auto;"> 1m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="90s" checked style="width:auto;"> 1,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="2m" checked style="width:auto;"> 2m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="150s" checked style="width:auto;"> 2,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="3m" checked style="width:auto;"> 3m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="210s" checked style="width:auto;"> 3,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="4m" checked style="width:auto;"> 4m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="270s" checked style="width:auto;"> 4,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="5m" checked style="width:auto;"> 5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="330s" checked style="width:auto;"> 5,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="6m" checked style="width:auto;"> 6m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="390s" checked style="width:auto;"> 6,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="7m" checked style="width:auto;"> 7m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="450s" checked style="width:auto;"> 7,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="8m" checked style="width:auto;"> 8m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="510s" checked style="width:auto;"> 8,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="9m" checked style="width:auto;"> 9m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="570s" checked style="width:auto;"> 9,5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="10m" checked style="width:auto;"> 10m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="ettf-on" value="15m" checked style="width:auto;"> 15m</label>
    <div style="margin-top:6px;"><button type="button" id="ettf-all" style="padding:4px 10px; font-size:12px;">alle</button> <button type="button" id="ettf-none" style="padding:4px 10px; font-size:12px;">keine</button></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="ettf-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="ettf-exclude-top-n" value="1" style="width:90px;"></div>
    <button id="btn-et-tf-mc" style="padding:12px 24px;">🕒 Zeiteinheiten testen</button>
  </div>
  <div id="ettf-status" style="color:var(--text-dim); font-size:13px;"></div>
  <table id="ettf-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="minutes">Zeiteinheit ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Test-Trades ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th class="sortable" data-key="robust">Robust ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="tmo_scalper" style="display:none;">
<h2 class="section-title">🎲 TMO Scalper Monte-Carlo (Werte frei variieren)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Signale, Aufstocken, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit. Alle drei Zeitrahmen werden aus 1m-Kerzen gebildet; ein Lauf braucht je höheren Zeitrahmen genug Einlaufzeit (bei 30m etwa 3 Tage), die zusätzlich zum Zeitraum geladen wird.
    <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einzelne Spitzen. Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="tmmc-on-len" checked></td><td>TMO Länge (Length)</td>
      <td><input type="number" step="any" id="tmmc-min-len" value="8" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-len" value="24" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-calc" checked></td><td>Calc Length</td>
      <td><input type="number" step="any" id="tmmc-min-calc" value="3" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-calc" value="8" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-smooth"></td><td>Smooth Length</td>
      <td><input type="number" step="any" id="tmmc-min-smooth" value="2" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-smooth" value="5" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-ob"></td><td>OB-Schwelle (nur bei „nur Extremwerte“)</td>
      <td><input type="number" step="any" id="tmmc-min-ob" value="5" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-ob" value="14" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-os"></td><td>OS-Schwelle als Betrag (nur bei „nur Extremwerte“)</td>
      <td><input type="number" step="any" id="tmmc-min-os" value="5" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-os" value="14" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-be_usd"></td><td>SL auf den Einstieg ab $ Gewinn (0 = aus)</td>
      <td><input type="number" step="any" id="tmmc-min-be_usd" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-be_usd" value="5" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="tmmc-on-sl_usd"></td><td>Fester SL in $ (0 = aus)</td>
      <td><input type="number" step="any" id="tmmc-min-sl_usd" value="0" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-sl_usd" value="5" style="width:80px;"></td></tr>

    <tr><td><input type="checkbox" id="tmmc-on-max_entries"></td><td>Max. Einstiege (nur bei Aufstocken)</td>
      <td><input type="number" step="any" id="tmmc-min-max_entries" value="1" style="width:80px;"></td>
      <td><input type="number" step="any" id="tmmc-max-max_entries" value="8" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="tmmc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="tmmc-runs" value="400" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="tmmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="tmmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="tmmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="tmmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-tm-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="tmmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="tmmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="tmmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="tmmc-lowdd-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="tmmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="tmmc-robust-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="tmmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="tmmc-top-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="tmmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="tmmc-worst-table" style="display:none; margin-top:8px;"><thead></thead><tbody></tbody></table>
</div>
</div>

<div data-mode-section="tmo_scalper" style="display:none;">
<h2 class="section-title">🕒 TMO Scalper Zeitrahmen-Test (TMO 1)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die <b>aktuellen Einstellungen</b> oben auf <b>jedem angehakten Zeitrahmen für TMO 1</b> (TMO 2 und TMO 3 bleiben wie eingestellt) und sortiert nach PnL. Alle Zeitrahmen handeln im <b>selben Zeitfenster</b>, gebildet aus 1m-Kerzen.
  </div>
  <div style="margin-bottom:12px;"><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="1m" checked style="width:auto;"> 1m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="2m" checked style="width:auto;"> 2m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="3m" checked style="width:auto;"> 3m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="4m" style="width:auto;"> 4m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="5m" checked style="width:auto;"> 5m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="6m" style="width:auto;"> 6m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="7m" style="width:auto;"> 7m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="8m" style="width:auto;"> 8m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="9m" style="width:auto;"> 9m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="10m" style="width:auto;"> 10m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="12m" style="width:auto;"> 12m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="15m" style="width:auto;"> 15m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="20m" style="width:auto;"> 20m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="30m" style="width:auto;"> 30m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="45m" style="width:auto;"> 45m</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="1h" style="width:auto;"> 1h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="2h" style="width:auto;"> 2h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="3h" style="width:auto;"> 3h</label><label style="display:inline-flex; gap:4px; align-items:center; margin:2px 10px 2px 0; font-size:13px;"><input type="checkbox" class="tmtf-on" value="4h" style="width:auto;"> 4h</label>
    <div style="margin-top:6px;"><button type="button" id="tmtf-all" style="padding:4px 10px; font-size:12px;">alle</button> <button type="button" id="tmtf-none" style="padding:4px 10px; font-size:12px;">keine</button></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="tmtf-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="tmtf-exclude-top-n" value="1" style="width:90px;"></div>
    <button id="btn-tm-tf-mc" style="padding:12px 24px;">🕒 Zeiteinheiten testen</button>
  </div>
  <div id="tmtf-status" style="color:var(--text-dim); font-size:13px;"></div>
  <table id="tmtf-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="minutes">Zeiteinheit ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Test-Trades ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th class="sortable" data-key="robust">Robust ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>


<div data-mode-section="pivot_reversal" style="display:none;">
<h2 class="section-title">🎲 Pivot Reversal Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Kerzenart, Ausstieg, Richtung, Margin, Hebel). Die aktuellen Einstellungen laufen immer als <b>Referenz</b> mit.
    Alle Kombinationen handeln im selben Fenster (letzte N Tage, der Trend-Score läuft vorher ein). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades. Achte auf eine <b>breite Hochebene</b> guter Werte, nicht auf einen einzelnen Spitzenwert.
    Tipp: Variiere 2–3 Werte gleichzeitig (z. B. Pivot links × Pivot rechts × Stop-Loss). Kerzenart und Renko-Größe bleiben wie in den Einstellungen oben. Zeitlimit etwa 70 Sekunden.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="pvmc-on-left" checked></td><td>Pivot links (1)</td>
      <td><input type="number" step="1" id="pvmc-min-left" value="1" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-left" value="6" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-right" checked></td><td>Pivot rechts (1)</td>
      <td><input type="number" step="1" id="pvmc-min-right" value="1" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-right" value="6" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-buffer"></td><td>Puffer in % (0)</td>
      <td><input type="number" step="0.01" id="pvmc-min-buffer" value="0.0" style="width:80px;"></td>
      <td><input type="number" step="0.01" id="pvmc-max-buffer" value="0.3" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-be_usd"></td><td>Break-Even bei Gewinn $ (0 = aus)</td>
      <td><input type="number" step="0.5" id="pvmc-min-be_usd" value="2" style="width:80px;"></td>
      <td><input type="number" step="0.5" id="pvmc-max-be_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-sl_usd"></td><td>Stop-Loss $ pro Position (0 = kein SL)</td>
      <td><input type="number" step="1" id="pvmc-min-sl_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-sl_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp_usd"></td><td>Take-Profit $ pro Position (0 = kein TP)</td>
      <td><input type="number" step="1" id="pvmc-min-tp_usd" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp_usd" value="40" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp1_usd"></td><td>Teil-TPs: TP1 $ (nur bei „Teil-TPs“)</td>
      <td><input type="number" step="1" id="pvmc-min-tp1_usd" value="3" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp1_usd" value="15" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp2_usd"></td><td>Teil-TPs: TP2 $ (größer als TP1)</td>
      <td><input type="number" step="1" id="pvmc-min-tp2_usd" value="8" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp2_usd" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp3_usd"></td><td>Teil-TPs: TP3 $ (schließt den Rest)</td>
      <td><input type="number" step="1" id="pvmc-min-tp3_usd" value="15" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp3_usd" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp1_pct"></td><td>Teil-TPs: TP1 Teilverkauf %</td>
      <td><input type="number" step="1" id="pvmc-min-tp1_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp1_pct" value="50" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="pvmc-on-tp2_pct"></td><td>Teil-TPs: TP2 Teilverkauf % der Restposition</td>
      <td><input type="number" step="1" id="pvmc-min-tp2_pct" value="20" style="width:80px;"></td>
      <td><input type="number" step="1" id="pvmc-max-tp2_pct" value="60" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="pvmc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="pvmc-runs" value="200" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="pvmc-seed" style="width:110px;"></div>
    <div><label>bis Seed (leer = nur einer, max. 20 Seeds)</label><input type="number" step="1" id="pvmc-seed-to" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="pvmc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="pvmc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-pv-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="pvmc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="pvmc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pvmc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="pvmc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pvmc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="pvmc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pvmc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="pvmc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pvmc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="pvmc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="wae_ema" style="display:none;">
<h2 class="section-title">🎲 WAE-Zonen Monte-Carlo (frei wählbare Werte)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Hake an, <b>welche Werte</b> zufällig variiert werden sollen, und gib je einen Bereich an. Alles, was nicht angehakt ist, bleibt wie in den Einstellungen oben (Zeitrahmen, Zonen-Modus, Ausstieg, Richtung, SL/TP, Margin, Hebel). Die aktuellen Einstellungen laufen immer als Referenz mit.
    Alle Kombinationen handeln im selben Zeitfenster (ab der Einlaufzeit der Zone). <b>Gegen Überanpassung:</b> die ersten 70 % sind „Training“, die letzten 30 % „Test“; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades.
    Tipp: nur 2–3 Werte gleichzeitig variieren und mindestens 30 Tage testen. Das Zeitlimit liegt bei etwa 70 Sekunden, bei zu vielen Durchläufen werden weniger getestet.
  </div>
  <table style="margin-bottom:12px;">
    <thead><tr><th>Variieren</th><th>Wert</th><th>von</th><th>bis</th></tr></thead>
    <tbody>
    <tr><td><input type="checkbox" id="we-mc-on-ema_len" checked></td><td>EMA-Länge (Pine 9)</td>
      <td><input type="number" step="1" id="we-mc-min-ema_len" value="5" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-ema_len" value="21" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-sens" checked></td><td>Sensitivity (Pine 150)</td>
      <td><input type="number" step="1" id="we-mc-min-sens" value="80" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-sens" value="250" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-fast"></td><td>Fast-EMA (Pine 20)</td>
      <td><input type="number" step="1" id="we-mc-min-fast" value="10" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-fast" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-slow"></td><td>Slow-EMA (Pine 40)</td>
      <td><input type="number" step="1" id="we-mc-min-slow" value="30" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-slow" value="60" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-chan"></td><td>BB-Kanal-Länge (Pine 20)</td>
      <td><input type="number" step="1" id="we-mc-min-chan" value="10" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-chan" value="30" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-bbm"></td><td>BB-Multiplikator (Pine 2,0)</td>
      <td><input type="number" step="0.1" id="we-mc-min-bbm" value="1.0" style="width:80px;"></td>
      <td><input type="number" step="0.1" id="we-mc-max-bbm" value="3.0" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-dlen"></td><td>Dead-Zone RMA-Länge (Pine 100)</td>
      <td><input type="number" step="1" id="we-mc-min-dlen" value="50" style="width:80px;"></td>
      <td><input type="number" step="1" id="we-mc-max-dlen" value="150" style="width:80px;"></td></tr>
    <tr><td><input type="checkbox" id="we-mc-on-dmult" checked></td><td>Dead-Zone-Multiplikator (Pine 3,7)</td>
      <td><input type="number" step="0.1" id="we-mc-min-dmult" value="2.0" style="width:80px;"></td>
      <td><input type="number" step="0.1" id="we-mc-max-dmult" value="5.0" style="width:80px;"></td></tr>
    </tbody>
  </table>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="we-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="we-mc-runs" value="200" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="we-mc-seed" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="we-mc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="we-mc-max-dd" value="0" style="width:90px;"></div>
    <button id="btn-we-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="we-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="we-mc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="we-mc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="we-mc-lowdd-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="we-mc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="we-mc-robust-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="we-mc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="we-mc-top-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="we-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="we-mc-worst-table" style="display:none; margin-top:8px;">
    <thead></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="punk_algo" style="display:none;">
<h2 class="section-title">🎲 Punk Algo Monte-Carlo (Periode 1 × Multiplikator 1 × Periode 2 × Multiplikator 2)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Zieht zufällige Kombinationen der vier Range-Filter-Werte aus den Bereichen unten und simuliert jede auf denselben Kerzen. Die Pine-Standardwerte (27 / 9,1 / 55 / 1,3) laufen immer als Referenz mit
    (einmal mit, einmal ohne WaveTrend-X). Zeitrahmen, WT-X, Richtung, SL/TP, Cooldown, Margin und Hebel kommen aus den Einstellungen oben.
    <b>Gegen Überanpassung:</b> der Zeitraum wird geteilt – die ersten 70 % sind „Training“, die letzten 30 % „Test“. Eine Kombination, die im Training glänzt und im Test einbricht, ist überangepasst; „robust“ heißt: in Training UND Test im Plus, mit mindestens 3 Test-Trades.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="pa-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="pa-mc-runs" value="300" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="pa-mc-seed" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="pa-mc-exclude-top-n" value="1" style="width:90px;"></div>
    <div><label>Max. Drawdown $ (0 = egal)</label><input type="number" step="1" min="0" id="pa-mc-max-dd" value="0" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Periode 1 von</label><input type="number" step="1" min="2" id="pa-mc-p1-min" value="10" style="width:80px;"></div><div><label>bis</label><input type="number" step="1" min="2" id="pa-mc-p1-max" value="50" style="width:80px;"></div>
    <div><label>Mult. 1 von</label><input type="number" step="0.1" min="0.1" id="pa-mc-m1-min" value="3" style="width:80px;"></div><div><label>bis</label><input type="number" step="0.1" min="0.1" id="pa-mc-m1-max" value="12" style="width:80px;"></div>
    <div><label>Periode 2 von</label><input type="number" step="1" min="2" id="pa-mc-p2-min" value="20" style="width:80px;"></div><div><label>bis</label><input type="number" step="1" min="2" id="pa-mc-p2-max" value="100" style="width:80px;"></div>
    <div><label>Mult. 2 von</label><input type="number" step="0.05" min="0.1" id="pa-mc-m2-min" value="0.5" style="width:80px;"></div><div><label>bis</label><input type="number" step="0.05" min="0.1" id="pa-mc-m2-max" value="3" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-pa-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="pa-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <div id="pa-mc-baseline" style="color:var(--text-dim); font-size:13px; margin-top:6px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pa-mc-lowdd-title">🧯 Geringes Risiko (nur Gewinn-Kombinationen, sortiert nach PnL / Max-Drawdown)</h3>
  <table id="pa-mc-lowdd-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="pa_period1">Periode 1 ⇅</th><th class="sortable" data-key="pa_mult1">Mult. 1 ⇅</th><th class="sortable" data-key="pa_period2">Periode 2 ⇅</th><th class="sortable" data-key="pa_mult2">Mult. 2 ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pa-mc-robust-title">🛡️ Robuste Kombinationen (Training UND Test im Plus, sortiert nach Test-PnL)</h3>
  <table id="pa-mc-robust-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="pa_period1">Periode 1 ⇅</th><th class="sortable" data-key="pa_mult1">Mult. 1 ⇅</th><th class="sortable" data-key="pa_period2">Periode 2 ⇅</th><th class="sortable" data-key="pa_mult2">Mult. 2 ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pa-mc-top-title">📈 Die 30 besten Kombinationen (nach Gesamt-PnL)</h3>
  <table id="pa-mc-top-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="pa_period1">Periode 1 ⇅</th><th class="sortable" data-key="pa_mult1">Mult. 1 ⇅</th><th class="sortable" data-key="pa_period2">Periode 2 ⇅</th><th class="sortable" data-key="pa_mult2">Mult. 2 ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="pa-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="pa-mc-worst-table" style="display:none; margin-top:8px;">
    <thead><tr><th class="sortable" data-key="pa_period1">Periode 1 ⇅</th><th class="sortable" data-key="pa_mult1">Mult. 1 ⇅</th><th class="sortable" data-key="pa_period2">Periode 2 ⇅</th><th class="sortable" data-key="pa_mult2">Mult. 2 ⇅</th><th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th><th></th></tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="rlm" style="display:none;">
<h2 class="section-title">🎲 Reaction Level Matrix Monte-Carlo (Score × Swing × Toleranz × Berührungen × Ablehnung)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Zieht zufällige Kombinationen aus den Bereichen unten und simuliert jede auf denselben Kerzen. Zeitebene, Richtung, SL/TP, Trend-Filter, Margin und Hebel kommen aus den Einstellungen oben.
    Einen Spitzenwert nicht blind übernehmen: Die Spalte „PnL ohne beste N“, die Trade-Zahl und die Tabelle „Einfluss je Parameter“ zeigen, ob es ein stabiles Plateau gibt.
    Tipp: auf einem Zeitraum suchen und danach auf einem anderen (z. B. letzte 30 Tage) mit den übernommenen Werten per Backtest gegenprüfen.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="rlm-mc-days" value="30" style="width:90px;"></div>
    <div><label>Durchläufe (max. 1000)</label><input type="number" step="50" min="1" max="1000" id="rlm-mc-runs" value="150" style="width:90px;"></div>
    <div><label>Zufalls-Seed (leer = zufällig)</label><input type="number" step="1" id="rlm-mc-seed" style="width:110px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="rlm-mc-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Mindest-Score von</label><input type="number" step="1" min="0" max="100" id="rlm-mc-score-min" value="30" style="width:80px;"></div><div><label>bis</label><input type="number" step="1" min="0" max="100" id="rlm-mc-score-max" value="80" style="width:80px;"></div>
    <div><label>Swing-Länge von</label><input type="number" step="1" min="2" max="30" id="rlm-mc-swing-min" value="3" style="width:80px;"></div><div><label>bis</label><input type="number" step="1" min="2" max="30" id="rlm-mc-swing-max" value="12" style="width:80px;"></div>
    <div><label>Toleranz von</label><input type="number" step="0.05" min="0.2" max="2" id="rlm-mc-tol-min" value="0.3" style="width:80px;"></div><div><label>bis</label><input type="number" step="0.05" min="0.2" max="2" id="rlm-mc-tol-max" value="1.0" style="width:80px;"></div>
    <div><label>Berührungen von</label><input type="number" step="1" min="2" max="10" id="rlm-mc-touches-min" value="2" style="width:80px;"></div><div><label>bis</label><input type="number" step="1" min="2" max="10" id="rlm-mc-touches-max" value="4" style="width:80px;"></div>
    <div><label>Ablehnung von</label><input type="number" step="0.05" min="0.5" max="0.9" id="rlm-mc-clv-min" value="0.55" style="width:80px;"></div><div><label>bis</label><input type="number" step="0.05" min="0.5" max="0.9" id="rlm-mc-clv-max" value="0.8" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label><input type="checkbox" id="rlm-mc-sl-on" style="width:auto; vertical-align:middle;"> Stop-Loss ($) variieren von</label><input type="number" step="0.1" min="0.1" id="rlm-mc-sl-min" value="3" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="rlm-mc-sl-max" value="15" style="width:80px;"></div>
    <div><label><input type="checkbox" id="rlm-mc-tp-on" style="width:auto; vertical-align:middle;"> TP-Schritt ($) variieren von</label><input type="number" step="0.1" min="0.1" id="rlm-mc-tp-min" value="2" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.1" min="0.1" id="rlm-mc-tp-max" value="15" style="width:80px;"></div>
    <div><label>Kerzenart im Test</label><select id="rlm-mc-candle"><option value="">wie in den Einstellungen</option><option value="normal">Normale Kerzen</option><option value="heikin">Heikin-Ashi</option></select></div>
  </div>
  <div style="font-size:12px; color:var(--text-dim); margin-bottom:12px;">Ohne Haken gelten SL und TP-Schritt aus den Einstellungen oben (nur bei SL-Modus „Fester $-Betrag").</div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-rlm-mc" style="padding:12px 24px;">🎲 Monte-Carlo starten</button>
  </div>
  <div id="rlm-mc-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="rlm-mc-effect-title">🧭 Einfluss je Parameter (Median-PnL im unteren / mittleren / oberen Drittel des Bereichs)</h3>
  <table id="rlm-mc-effect-table" style="display:none; margin-top:8px;">
    <thead><tr><th>Parameter</th><th>unteres Drittel</th><th>mittleres Drittel</th><th>oberes Drittel</th></tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="rlm-mc-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="rlm-mc-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="rlm_min_score">Score ⇅</th>
      <th class="sortable" data-key="rlm_swing_len">Swing ⇅</th>
      <th class="sortable" data-key="rlm_level_tol">Toleranz ⇅</th>
      <th class="sortable" data-key="rlm_min_touches">Berührungen ⇅</th>
      <th class="sortable" data-key="rlm_reject_clv">Ablehnung ⇅</th>
      <th class="sortable" data-key="rlm_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="rlm_tp_usd">TP-Schritt $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="rlm-mc-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="rlm-mc-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="rlm_min_score">Score ⇅</th>
      <th class="sortable" data-key="rlm_swing_len">Swing ⇅</th>
      <th class="sortable" data-key="rlm_level_tol">Toleranz ⇅</th>
      <th class="sortable" data-key="rlm_min_touches">Berührungen ⇅</th>
      <th class="sortable" data-key="rlm_reject_clv">Ablehnung ⇅</th>
      <th class="sortable" data-key="rlm_sl_usd">SL $ ⇅</th>
      <th class="sortable" data-key="rlm_tp_usd">TP-Schritt $ ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>

<div data-mode-section="liquidity_waves" style="display:none;">
<h2 class="section-title">🎲 Liquidity Waves Sweep (Einstiegs-Schwelle × Levels keep alive)</h2>
<div class="panel-card">
  <div style="font-size:13px; color:var(--text-dim); margin-bottom:12px;">
    Testet die Einstiegs-Schwelle (Buyers%/Sellers%) gegen "Levels keep alive". TP1/TP2/SL,
    Nachkauf-Einstellungen, Sweep-Erkennung (max. Körper-%), Side-Filter und Duplikat-Entfernung
    kommen unverändert aus den Einstellungen oben.
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Zeitraum (Tage)</label><input type="number" step="1" id="liq-sweep-days" value="30" style="width:90px;"></div>
    <div><label>Robustheits-Check: beste N ausschließen</label><input type="number" step="1" min="0" id="liq-sweep-exclude-top-n" value="1" style="width:90px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Einstiegs-Schwelle (%) von</label><input type="number" step="0.5" min="0.1" id="liq-sweep-entry-min" value="1" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="0.5" min="0.1" id="liq-sweep-entry-max" value="10" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="0.5" min="0.1" id="liq-sweep-entry-step" value="1" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <div><label>Levels keep alive von</label><input type="number" step="1" min="1" id="liq-sweep-levels-min" value="30" style="width:80px;"></div>
    <div><label>bis</label><input type="number" step="1" min="1" id="liq-sweep-levels-max" value="100" style="width:80px;"></div>
    <div><label>Schritt</label><input type="number" step="1" min="1" id="liq-sweep-levels-step" value="5" style="width:80px;"></div>
  </div>
  <div style="display:flex; gap:12px; align-items:end; flex-wrap:wrap; margin-bottom:12px;">
    <button id="btn-liq-sweep" style="padding:12px 24px;">🎲 Sweep starten</button>
  </div>
  <div id="liq-sweep-status" style="color:var(--text-dim); font-size:13px;"></div>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="liq-sweep-top-title">📈 Die 30 besten Kombinationen</h3>
  <table id="liq-sweep-results-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="liq_entry_threshold_pct">Einstiegs-Schwelle % ⇅</th>
      <th class="sortable" data-key="liq_max_levels">Levels keep alive ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
  <h3 style="margin-top:20px; font-size:14px; color:var(--text-dim); display:none;" id="liq-sweep-worst-title">📉 Die 20 schlechtesten Werte (nach PnL, unabhängig von der Trade-Anzahl)</h3>
  <table id="liq-sweep-worst-table" style="display:none; margin-top:8px;">
    <thead><tr>
      <th class="sortable" data-key="liq_entry_threshold_pct">Einstiegs-Schwelle % ⇅</th>
      <th class="sortable" data-key="liq_max_levels">Levels keep alive ⇅</th>
      <th class="sortable" data-key="trades">Trades ⇅</th>
      <th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th>
      <th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th>
      <th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th>
      <th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>
      <th class="sortable" data-key="avg_bars_held">Ø Kerzen gehalten ⇅</th>
      <th></th>
    </tr></thead>
    <tbody></tbody>
  </table>
</div>
</div>




</div>

</details>

<h2 class="section-title">Laufende Nachkäufe (aktuelle Position) <span id="entries-debug" style="font-size:11px; color:var(--text-dim); font-weight:normal;"></span></h2>
<div class="panel-card">
<table id="entries-table"><thead><tr><th>Zeit</th><th>Stufe</th><th>Preis</th><th>Größe (Coins)</th><th>Typ</th></tr></thead><tbody></tbody></table>
</div>

<h2 class="section-title">Letzte abgeschlossene Trades <span id="trades-debug" style="font-size:11px; color:var(--text-dim); font-weight:normal;"></span></h2>
<div class="panel-card">
<table id="trades-table"><thead><tr><th>Eröffnet</th><th>Geschlossen</th><th>Seite</th><th>Ø-Einstieg</th><th>Exit</th><th>Stufen</th><th>Grund</th><th>PnL $</th></tr></thead><tbody></tbody></table>
</div>
</div>

<script>

// === Traffic sparen (Render rechnet ausgehende Daten ab): Aktualisierungen pausieren, solange der Tab NICHT sichtbar ist ===
(() => {
  const _si = window.setInterval.bind(window);
  window.setInterval = (fn, ms, ...args) => _si(() => { if (!document.hidden) fn(...args); }, ms);
  document.addEventListener('visibilitychange', () => { if (!document.hidden && typeof refresh === 'function') { try { refresh(); } catch (e) {} } });
})();
let priceChart;
let obiChart;
let quadStochChart;

// Manuelles Trading (BUY/SELL/TP) - fest im Dashboard, nicht mehr Teil eines verschiebbaren
// Kacheln-Systems (das frueher hier alle Diagnose-Widgets fuer OBI-Momentum-Scalp/Scalp-Board
// enthielt - mit deren Entfernung ist das jetzt ein einfaches statisches Panel).
let allSymbols = [];

function computeEMA(values, period) {
  if (!values.length) return [];
  const k = 2 / (period + 1);
  const out = [values[0]];
  for (let i = 1; i < values.length; i++) out.push(values[i] * k + out[i-1] * (1 - k));
  return out;
}

function renderMiniCandles(hist) {
  const container = document.getElementById('mini-candles');
  if (!container) return;
  if (!hist || hist.length < 2) { container.innerHTML = '<span style="color:#6b7280;">noch nicht genug Daten</span>'; return; }
  const numCandles = 10;
  const chunkSize = Math.max(1, Math.floor(hist.length / numCandles));
  const candles = [];
  for (let i = 0; i < hist.length; i += chunkSize) {
    const chunk = hist.slice(i, i + chunkSize).map(p => p.price);
    if (!chunk.length) continue;
    candles.push({ open: chunk[0], close: chunk[chunk.length-1], high: Math.max(...chunk), low: Math.min(...chunk) });
  }
  const last10 = candles.slice(-numCandles);
  const globalMin = Math.min(...last10.map(c => c.low));
  const globalMax = Math.max(...last10.map(c => c.high));
  const range = (globalMax - globalMin) || 1;
  const maxPx = 60;
  container.innerHTML = last10.map(c => {
    const isGreen = c.close >= c.open;
    const bodyTop = maxPx * (1 - (Math.max(c.open, c.close) - globalMin) / range);
    const bodyHeight = Math.max(2, maxPx * (Math.abs(c.close - c.open) / range));
    const wickTop = maxPx * (1 - (c.high - globalMin) / range);
    const wickHeight = Math.max(1, maxPx * ((c.high - c.low) / range));
    const color = isGreen ? '#4ade80' : '#f87171';
    return `<div style="position:relative; width:18px; height:${maxPx}px;">
      <div style="position:absolute; left:8px; top:${wickTop}px; width:2px; height:${wickHeight}px; background:${color};"></div>
      <div style="position:absolute; left:2px; top:${bodyTop}px; width:14px; height:${bodyHeight}px; background:${color}; border-radius:2px;"></div>
    </div>`;
  }).join('');
}

const HK_NUM = ['hk_mid_band_pct', 'hk_sl_usd', 'hk_tp1_pct', 'hk_length', 'hk_rsi_len', 'hk_rsi_hi', 'hk_rsi_lo', 'hk_rsi_look', 'hk_wa_lvl', 'hk_wa_look', 'hk_n1', 'hk_n2', 'hk_sig', 'hk_wscale', 'hk_sl_buf_pct'];
const BK_NUM = ['bk_sl_usd', 'bk_be_min', 'bk_inv_sl_mult', 'bk_be_plus_usd', 'bk_nt_before', 'bk_nt_after', 'bk_tp1_pct', 'bk_tp2_pct', 'bk_tp3_pct', 'bk_ema_len', 'bk_fine_shift', 'bk_width_g', 'bk_width_y'];
const BK_SEL = ['bk_exec', 'bk_trigger', 'bk_skip_past', 'bk_real_entry', 'bk_sl_fill', 'bk_invert', 'bk_nt_ny', 'bk_nt_asia', 'bk_nt_aus', 'bk_nt_lon', 'bk_sl0_on', 'bk_level', 'bk_instant', 'bk_hit_mode', 'bk_only_flip', 'bk_autostart'];
const PH_NUM = ['ph_rsi_len', 'ph_lvl_low', 'ph_lvl_high', 'ph_piv_left', 'ph_piv_right', 'ph_max_gap', 'ph_max_wait', 'ph_big_pt', 'ph_sl_usd', 'ph_tp_usd', 'ph_tp1_usd', 'ph_tp2_usd', 'ph_tp3_usd', 'ph_tp1_pct', 'ph_tp2_pct', 'ph_be_usd', 'ph_be_plus_usd'];
const ET_NUM = ['et_fast', 'et_slow', 'et_tp1_usd', 'et_tp1_pct', 'et_be_plus_usd', 'et_sl_usd', 'et_cross_buf', 'et_exit_fast', 'et_exit_slow', 'et_pre_gap', 'et_pre_speed'];
const ET_SEL = ['et_direction', 'et_autostart', 'et_signal', 'et_pre', 'et_exit'];
const TM_NUM = ['tm_len', 'tm_calc', 'tm_smooth', 'tm_ob', 'tm_os', 'tm_max_entries', 'tm_be_usd', 'tm_sl_usd'];
const TM_SEL = ['tm_resolution', 'tm_chart_tf', 'tm_tf2', 'tm_tf3', 'tm_src', 'tm_ext1', 'tm_ext2', 'tm_first', 'tm_stack', 'tm_direction', 'tm_autostart'];
const PH_SEL = ['ph_exit', 'ph_direction', 'ph_alternate', 'ph_autostart', 'ph_req_both', 'ph_tp_mode'];
const RZ_NUM = ['rz_sl_buf_pct', 'rz_strong_min', 'rz_tp1_pct', 'rz_be_plus_usd', 'rz_sl_usd', 'rz_tp_usd', 'rz_left', 'rz_right', 'rz_min_vol', 'rz_vol_hi_len', 'rz_height_atr', 'rz_min_h', 'rz_max_h', 'rz_atr_len', 'rz_max_zones', 'rz_max_life', 'rz_merge_atr', 'rz_break_tol', 'rz_rec_atr', 'rz_test_win', 'rz_sweep_atr', 'rz_wick_min', 'rz_rsi_len', 'rz_rsi_win', 'rz_rsi_os', 'rz_rsi_ob', 'rz_w_vol', 'rz_w_dep', 'rz_w_def', 'rz_w_swp', 'rz_sweep_norm', 'rz_decay_bars', 'rz_decay_floor', 'rz_sig_min', 'rz_sig_zone_min', 'rz_vol_len', 'rz_depth_ref', 'rz_disp_ref', 'rz_vol_ref', 'rz_tw_depth', 'rz_tw_wick', 'rz_tw_vol', 'rz_tw_base', 'rz_tw_disp', 'rz_tw_speed'];
const RZ_SEL = ['rz_sl_mode', 'rz_autostart', 'rz_trade_recl', 'rz_trade_rej', 'rz_trade_hold', 'rz_zone_resolution', 'rz_zone_tp', 'rz_alternate', 'rz_side', 'rz_height_mode', 'rz_flip', 'rz_reclaim', 'rz_rsi_on', 'rz_decay_on'];
const HK_SEL = ['hk_be_half', 'hk_alternate', 'hk_tp_band', 'hk_dev_type', 'hk_ls', 'hk_beyond3', 'hk_rsi_on', 'hk_wave_on', 'hk_wa_mode', 'hk_wsrc', 'hk_sl_mode'];

function updateModeFields() {
  const mode = document.getElementById('entry_mode').value;
  document.querySelectorAll('[data-mode]').forEach(el => {
    el.style.display = (el.dataset.mode || '').split(/\\s+/).includes(mode) ? '' : 'none';
  });
  document.querySelectorAll('[data-mode-section]').forEach(el => {
    el.style.display = (el.dataset.modeSection === mode) ? '' : 'none';
  });
  applyFilterRequires();
}

// Generischer "Filter aufklappen"-Mechanismus: jedes Element mit data-requires="checkbox_id"
// blendet sich aus, solange die referenzierte Checkbox/Auswahl nicht auf "true" steht - so
// zeigt jede Strategie nur die Unterfelder der Filter, die man tatsaechlich aktiviert hat,
// statt immer alle Filter-Unterfelder gleichzeitig anzuzeigen. Rein Anzeige, aendert nichts
// an gespeicherten Werten oder der Backend-Logik.
function applyFilterRequires() {
  const mode = document.getElementById('entry_mode').value;
  document.querySelectorAll('[data-requires]').forEach(el => {
    // Wenn das Feld ohnehin zu einer anderen Strategie gehoert, nicht anfassen -
    // updateModeFields() hat es schon per data-mode ausgeblendet.
    if (el.dataset.mode && !el.dataset.mode.split(/\\s+/).includes(mode)) return;
    const ctrl = document.getElementById(el.dataset.requires);
    // Standard: Checkbox-Auswahl (true/false). Optional data-requires-value="wert" fuer
    // Mehrwert-Selects (z.B. mv_sl_mode: "fixed"/"guide_trail") - dann zaehlt Gleichheit mit
    // diesem Wert statt 'true'.
    const expected = el.dataset.requiresValue;
    const notExpected = el.dataset.requiresNot;
    let active = ctrl && (notExpected !== undefined ? ctrl.value !== notExpected : expected !== undefined ? ctrl.value === expected : ctrl.value === 'true');
    // Optional zweite Bedingung "data-requires-also=\"id=wert\"" (z.B. Feld gilt nur bei Preset Custom UND
    // Ausstiegs-Modus Plan) - beide muessen erfuellt sein.
    if (active && el.dataset.requiresAlso) {
      const [alsoId, alsoVal] = el.dataset.requiresAlso.split('=');
      const alsoCtrl = document.getElementById(alsoId);
      active = !!alsoCtrl && alsoCtrl.value === alsoVal;
    }
    el.style.display = active ? '' : 'none';
  });
}
document.getElementById('config-form').addEventListener('change', () => {
  applyFilterRequires();
});

document.getElementById('entry_mode').addEventListener('change', () => {
  window.formTouched = true;
  updateModeFields();
});

async function loadSymbols() {
  const res = await fetch('/api/symbols');
  const data = await res.json();
  allSymbols = data.symbols;
  const sel = document.getElementById('symbol-select');
  sel.innerHTML = allSymbols.map(s => `<option value="${s}">${s}</option>`).join('');
  currentSymbol = allSymbols[0];
  sel.value = currentSymbol;
  sel.addEventListener('change', () => {
    if (window.formTouched && !confirm(`Ungespeicherte Änderungen für ${currentSymbol} gehen verloren, wenn du jetzt wechselst. Trotzdem wechseln (ohne zu speichern)?`)) {
      sel.value = currentSymbol;  // Auswahl zurücksetzen, Wechsel abgebrochen
      return;
    }
    currentSymbol = sel.value;
    window.formTouched = false;
    resetBacktestUI();
    refresh();
  });
}


// ===== Grid-Bot Anzeige =====
async function gcPoll() {
  try {
    if (document.getElementById('entry_mode').value !== 'grid_classic') return;
    const r = await fetch(`/api/status?symbol=${currentSymbol}`); const d = await r.json(); const v = d.gc_view;
    const k = document.getElementById('gc-kpis'), inf = document.getElementById('gc-info');
    if (!v) { const ga0 = d.grid_account; inf.textContent = 'Bot gestoppt oder noch kein Gitter. Start drücken.' + (ga0 ? (ga0.sub ? ` · 🟢 Unterkonto ${ga0.index}` : ` · Hauptkonto ${ga0.index}`) : ''); k.innerHTML=''; return; }
    const c = (x) => x >= 0 ? 'var(--green,#1fcf6e)' : 'var(--red,#f0354b)';
    const box = (t, val, col) => `<div style="background:rgba(255,255,255,.04);border-radius:12px;padding:8px 10px;"><div style="font-size:11px;opacity:.6">${t}</div><div style="font-size:16px;font-weight:700;${col?'color:'+col:''}">${val}</div></div>`;
    k.innerHTML = box('Stufengewinn (realisiert)', '$'+v.realized.toFixed(2), c(v.realized)) + box('Stufen', v.cycles) +
      box('Offene Position (unreal.)', '$'+v.upnl.toFixed(2), c(v.upnl)) + box('Positionen', v.lots.length + (v.max_lots > 0 ? ' / '+v.max_lots : '')) +
      box('Gewinn je Stufe', '≈ $'+v.step_profit.toFixed(3));
    const ga = d.grid_account; const acc = ga ? (ga.sub ? ` · 🟢 Unterkonto ${ga.index}` : ` · Hauptkonto ${ga.index}`) : '';
    inf.textContent = `${v.dir.toUpperCase()}-Gitter ${v.lower.toPrecision(6)} … ${v.upper.toPrecision(6)}, ${v.n} Stufen, ${v.orders.length} Orders im Buch` + acc + (v.stopped ? ' · ⛔ ' + v.stopped : '');
    const ts_ = document.getElementById('gc-trend-state');
    if (ts_) {
      if (v.trend === null || v.trend === undefined) { ts_.textContent = 'Trend-Automatik aus'; }
      else {
        const tx = v.trend > 0 ? '▲ AUFWÄRTS' : v.trend < 0 ? '▼ ABWÄRTS' : '– unbekannt';
        ts_.textContent = `Auswahl: ${v.trend_tf} ${v.trend_mode} → ${tx}` + (v.want_dir && v.want_dir !== v.dir ? ` · wechselt auf ${v.want_dir.toUpperCase()}` + (v.pause ? ' (keine neuen Käufe, Lots laufen aus)' : '') : '');
        ts_.style.color = v.trend > 0 ? 'var(--green,#1fcf6e)' : v.trend < 0 ? 'var(--red,#f0354b)' : '';
      }
    }
  } catch (e) {}
}
setInterval(gcPoll, 3000);
async function gcTrendPoll() {
  try {
    const box = document.getElementById('gc-trend-box');
    if (document.getElementById('entry_mode').value !== 'grid_classic') return;
    const r = await fetch(`/api/gc/trend?symbol=${currentSymbol}`); const d = await r.json();
    if (!d.rows) return;
    box.style.display = '';
    const cell = (v) => v === 1 ? '<span style="color:#1fcf6e">▲ BULL</span>' : v === -1 ? '<span style="color:#f0354b">▼ BEAR</span>' : '<span style="color:#7d8696">–</span>';
    document.getElementById('gc-trend-tfs').innerHTML = d.rows.map(x => {
      const sel = d.mode !== 'off' && x.tf === d.tf;
      return `<div style="min-width:78px;padding:6px 8px;border-radius:10px;background:rgba(255,255,255,.04);${sel ? 'outline:2px solid #3b82f6;' : ''}"><div style="font-size:11px;letter-spacing:.08em;opacity:.7">${x.tf}${sel ? ' ★' : ''}</div><div style="font-size:12px;font-weight:700">${cell(x.intern)}</div><div style="font-size:12px;font-weight:700">${cell(x.swing)}</div><div style="font-size:12px;font-weight:700;opacity:.9">〰 ${cell(x.wave)}</div></div>`;
    }).join('');
  } catch (e) {}
}
setInterval(gcTrendPoll, 15000);
setTimeout(gcTrendPoll, 1500);
async function gcRunBacktest(days) {
  const o = document.getElementById('gc-bt-out'); o.textContent = 'Läuft…';
  const res = await fetch(`/api/gc/backtest?symbol=${currentSymbol}`, {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({days:days, config: buildConfigPayload()})});
  const d = await res.json();
  if (d.error) { o.textContent = '❌ ' + d.error; return; }
  let t = `${d.direction}-Grid ${d.lower.toPrecision(6)}…${d.upper.toPrecision(6)} · ${d.n} Stufen · ${d.days} Tage\\nStufen: ${d.cycles} → realisiert $${d.realized} ($${d.per_day}/Tag)\\nOffen am Ende: ${d.open_lots} Lots, $${d.open_float}\\nGesamt: $${d.total} · max. Lots ${d.max_lots} (Notional ${d.margin_peak_notional}$) · schlimmster Buchverlust $${d.worst_float}` + (d.stopped_at ? '\\n⛔ Notbremse ausgelöst' : '');
  if (d.trend_mode && d.trend_mode !== 'off') {
    t += `\\n🧭 Trend-Automatik (${d.trend_tf}, ${d.trend_mode}): ${d.flips} Richtungswechsel, am Ende ${d.direction.toUpperCase()}`;
    const fl = d.flip_log || [];
    if (fl.length) {
      const f2 = (x) => (x >= 0 ? '+' : '') + x.toFixed(2);
      t += '\\n\\nWechsel (Ergebnis der beendeten Phase = Stufengewinne + Verlust beim Schließen):';
      t += '\\n' + fl.map(x => `${new Date(x.ts).toLocaleString('de-DE', {day:'2-digit', month:'2-digit', hour:'2-digit', minute:'2-digit'})}  ${x.from.toUpperCase()} → ${x.to.toUpperCase()} @ ${x.price.toPrecision(6)}  Phase: $${f2(x.phase_pnl)} (${x.phase_cycles} Stufen)` + (x.close_loss ? `  · davon Schließen: $${f2(x.close_loss)}` : '') + `  [${x.how}]`).join('\\n');
      t += `\\nLetzte Phase (läuft noch, ${d.direction.toUpperCase()}): $${f2(d.last_phase_pnl)}`;
      const sumClose = fl.reduce((a, x) => a + (x.close_loss || 0), 0);
      if (sumClose) t += `\\nSumme Verluste/Gewinne durch Schließen beim Wechsel: $${f2(sumClose)}`;
    }
  }
  o.textContent = t;
}
document.getElementById('gc-bt').addEventListener('click', () => gcRunBacktest(14));
document.getElementById('gc-bt28').addEventListener('click', () => gcRunBacktest(28));
document.getElementById('gc-reset').addEventListener('click', async () => {
  if (!(await uiConfirm('Gitter und Lot-Buch zurücksetzen? (Bot muss gestoppt sein. Offene Börsen-Position bleibt bestehen und wird NICHT geschlossen.)')))  return;
  const res = await fetch(`/api/gc/reset?symbol=${currentSymbol}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
  const d = await res.json(); showToast(d.error ? '❌ ' + d.error : '✅ Zurückgesetzt');
});

document.getElementById('gc-initbuy').addEventListener('click', async () => {
  if (!(await uiConfirm('Start-Kauf jetzt ausführen? Der Bot kauft sofort (Markt-Order) je ein Lot für die Stufen über dem Kurs (Long) bzw. verkauft für die Stufen darunter (Short). Nur wenn keine Position und keine Lots da sind. Bot muss laufen (Start), Modus Grid Classic, nicht Dry-Run für echte Orders.')))  return;
  const res = await fetch(`/api/gc/initbuy?symbol=${currentSymbol}`, {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
  const d = await res.json(); showToast(d.error ? '❌ ' + d.error : '✅ Start-Kauf wird im nächsten Tick ausgeführt - siehe Log');
});

document.getElementById('btn-start').addEventListener('click', async () => {
  // Erst die aktuellen Formular-Einstellungen speichern (Backtest speichert NICHT dauerhaft,
  // nur bot_active zu setzen wuerde sonst mit der zuletzt GESPEICHERTEN Config starten statt
  // mit dem, was gerade im Formular steht - genau das fuehrte zu "startet mit alter Strategie").
  try {
    const cfgRes = await fetch(`/api/config?symbol=${currentSymbol}`, { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(buildConfigPayload()) });
    const cfgData = await cfgRes.json().catch(() => null);
    if (!cfgRes.ok || !cfgData || cfgData.success !== true) {
      showToast(`❌ Speichern fehlgeschlagen (${cfgRes.status}): ${cfgData?.error || 'unbekannter Fehler'} - Bot NICHT gestartet.`);
      return;
    }
    window.formTouched = false;
    const ctrlRes = await fetch(`/api/control?symbol=${currentSymbol}`, { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({bot_active:true}) });
    if (!ctrlRes.ok) {
      showToast(`❌ Gespeichert, aber Start fehlgeschlagen (${ctrlRes.status}).`);
      return;
    }
    showToast(`✅ Gespeichert & gestartet für ${currentSymbol} (${cfgData.config.entry_mode})!`);
  } catch (e) {
    showToast(`❌ Netzwerkfehler beim Speichern/Starten: ${e}`);
  }
});
document.getElementById('btn-stop').addEventListener('click', async () => {
  await fetch(`/api/control?symbol=${currentSymbol}`, { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({bot_active:false}) });
});
document.getElementById('btn-close').addEventListener('click', async () => {
  if (!(await uiConfirm(`Position für ${currentSymbol} jetzt zum aktuellen Preis schließen?`)))  return;
  const res = await fetch(`/api/close?symbol=${currentSymbol}`, { method:'POST' });
  const data = await res.json();
  if (data.error) uiAlert(data.error);
  refresh();
});
document.getElementById('btn-reverse').addEventListener('click', async () => {
  if (!(await uiConfirm(`Position für ${currentSymbol} jetzt in die Gegenrichtung drehen (gleiche Größe)?`)))  return;
  const res = await fetch(`/api/reverse?symbol=${currentSymbol}`, { method:'POST' });
  const data = await res.json();
  if (data.error) uiAlert(data.error);
  refresh();
});
document.getElementById('btn-reset').addEventListener('click', async () => {
  if (!(await uiConfirm(`Statistik/Trade-Log für ${currentSymbol} zurücksetzen? (nur möglich wenn flach)`)))  return;
  const res = await fetch(`/api/reset?symbol=${currentSymbol}`, { method:'POST' });
  const data = await res.json();
  if (data.error) uiAlert(data.error);
  refresh();
});

async function manualTrade(direction) {
  const res = await fetch(`/api/manual_trade?symbol=${currentSymbol}`, {
    method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({direction})
  });
  const data = await res.json();
  if (data.error) uiAlert(data.error);
  refresh();
}
// btn-manual-buy/sell/tp werden jetzt in initOmsGrid() verdrahtet, da diese Buttons dort
// dynamisch per innerHTML erzeugt werden (Teil der verschiebbaren Pocket-Trading-Kachel)

document.getElementById('btn-backtest').addEventListener('click', async () => {
  const period = parseFloat(document.getElementById('backtest-period').value) || 30;
  const unit = document.getElementById('backtest-period-unit').value;
  const days = unit === 'hours' ? period / 24 : period;
  const excludeTopN = parseInt(document.getElementById('backtest-exclude-top-n').value) || 0;
  const btn = document.getElementById('btn-backtest');
  const statusEl = document.getElementById('backtest-status');
  const resultsEl = document.getElementById('backtest-results');
  const btSymbol = currentSymbol;
  btn.disabled = true;
  resultsEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade Kerzen von Binance und simuliere... kann bei langen Zeiträumen 1-2 Minuten dauern.`;
  try {
    const res = await fetch(`/api/backtest?symbol=${btSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({days, exclude_top_n: excludeTopN, config: buildConfigPayload()})
    });
    const data = await res.json();
    if (btSymbol !== currentSymbol) return;  // Coin wurde gewechselt während der Backtest lief
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      const coveredLabel = unit === 'hours' ? `${(data.actual_days_covered * 24).toFixed(1)} Stunden` : `${data.actual_days_covered} Tage`;
      statusEl.innerText = `${data.cache_used ? '⚡ aus Cache' : '📡 neu von Binance geladen'} - ${data.candles_processed} Kerzen verarbeitet (${coveredLabel}, Zeitrahmen ${data.resolution})` +
        (data.candles_processed >= data.candle_cap ? ` - auf ${data.candle_cap} Kerzen begrenzt (Performance-Schutz)` : '') +
        (data.note ? ` | ${data.note}` : '');
      document.getElementById('bt-candles').innerText = data.candles_processed;
      document.getElementById('bt-days').innerText = coveredLabel;
      document.getElementById('bt-trades').innerText = data.stats.trades;
      document.getElementById('bt-fills').innerText = data.stats.fills ?? data.stats.trades;
      document.getElementById('bt-winrate').innerText = data.stats.win_rate_pct + '%';
      document.getElementById('bt-hits').innerHTML = (data.stats.bk_hits || []).length ? `${data.stats.bk_positions} Trades · ` + data.stats.bk_hits.map(h => `<b>${h.name}</b> ${h.n}× (${h.pct}%)`).join(' · ') : '-';
      document.getElementById('bt-gross').innerHTML = data.stats.gross_profit_usd === undefined ? '-' : `<span class="green">+${data.stats.gross_profit_usd}</span> / <span class="red">${data.stats.gross_loss_usd}</span>`;
      const pnlEl = document.getElementById('bt-pnl');
      pnlEl.innerText = data.stats.total_pnl_usd;
      pnlEl.className = data.stats.total_pnl_usd >= 0 ? 'value green' : 'value red';
      document.getElementById('bt-dd').innerText = data.stats.max_drawdown_usd;
      document.getElementById('bt-avg').innerText = `${data.stats.avg_win_usd} / ${data.stats.avg_loss_usd}`;
      document.getElementById('bt-best-trade').innerText = data.stats.best_trade_pnl_usd;
      const pnlExclEl = document.getElementById('bt-pnl-excl-best');
      pnlExclEl.innerText = `${data.stats.total_pnl_excl_top_n_usd} (ohne ${data.stats.top_n_excluded_count} Trade${data.stats.top_n_excluded_count === 1 ? '' : 's'})`;
      pnlExclEl.className = data.stats.total_pnl_excl_top_n_usd >= 0 ? 'value green' : 'value red';
      document.getElementById('bt-median-trade').innerText = data.stats.median_trade_pnl_usd;
      document.getElementById('bt-long-trades').innerText = data.stats_long.trades;
      document.getElementById('bt-long-winrate').innerText = data.stats_long.win_rate_pct + '%';
      const longPnlEl = document.getElementById('bt-long-pnl');
      longPnlEl.innerText = data.stats_long.total_pnl_usd;
      longPnlEl.className = data.stats_long.total_pnl_usd >= 0 ? 'value green' : 'value red';
      document.getElementById('bt-long-avg').innerText = `${data.stats_long.avg_win_usd} / ${data.stats_long.avg_loss_usd}`;
      document.getElementById('bt-short-trades').innerText = data.stats_short.trades;
      document.getElementById('bt-short-winrate').innerText = data.stats_short.win_rate_pct + '%';
      const shortPnlEl = document.getElementById('bt-short-pnl');
      shortPnlEl.innerText = data.stats_short.total_pnl_usd;
      shortPnlEl.className = data.stats_short.total_pnl_usd >= 0 ? 'value green' : 'value red';
      document.getElementById('bt-short-avg').innerText = `${data.stats_short.avg_win_usd} / ${data.stats_short.avg_loss_usd}`;
      window.btTradesData = [...(data.trades || [])].reverse();  // neueste zuerst
      renderBtTrades();
      if (data.chart) { WAC.bt = data; document.getElementById('wac-tab-bt').style.display = ''; wacShowBacktest(); } else { WAC.bt = null; }
      resultsEl.style.display = 'block';
    }
  } catch (e) {
    if (btSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (btSymbol === currentSymbol) btn.disabled = false;
});

// ===== Wellenanker Chart (Live + Backtest) =====
const WAC = {mode: 'live', price: null, wt: null, cs: null, l1: null, l2: null, lines: [], timer: null, bt: null, inited: false, sym: null, fitted: false};
function wacInit() {
  if (WAC.inited || !window.LightweightCharts) return;
  const LW = window.LightweightCharts;
  const opt = {layout: {background: {color: 'transparent'}, textColor: '#6d5f50'}, grid: {vertLines: {color: 'rgba(90,65,40,0.10)'}, horzLines: {color: 'rgba(90,65,40,0.10)'}},
               rightPriceScale: {borderColor: '#242932'},
               localization: {timeFormatter: t => new Date(t * 1000).toLocaleString('de-DE', {day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', second: (WAC.tf && /s$/.test(WAC.tf)) ? '2-digit' : undefined, hour12: false})},
               timeScale: {borderColor: '#242932', timeVisible: true, secondsVisible: true, rightOffset: 25,
                 tickMarkFormatter: (t, type) => { const d = new Date(t * 1000); return type <= 1 ? d.toLocaleDateString('de-DE', {month: '2-digit', year: '2-digit'}) : type === 2 ? d.toLocaleDateString('de-DE', {day: '2-digit', month: '2-digit'}) : d.toLocaleTimeString('de-DE', type >= 4 ? {hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false} : {hour: '2-digit', minute: '2-digit', hour12: false}); }},
               crosshair: {mode: 0},
               handleScroll: {mouseWheel: true, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: true},
               handleScale: {mouseWheel: true, pinch: true, axisPressedMouseMove: true, axisDoubleClickReset: true}};
  WAC.price = LW.createChart(document.getElementById('wac-price'), Object.assign({autoSize: true}, opt));
  WAC.wt = LW.createChart(document.getElementById('wac-wt'), Object.assign({autoSize: true}, opt));
  // Hintergrund-Felder (Momentum-Feld): Histogramm ueber die volle Hoehe, VOR den Kerzen angelegt -> liegt dahinter
  WAC.bg = WAC.price.addHistogramSeries({priceScaleId: 'bgf', priceLineVisible: false, lastValueVisible: false, base: 0, autoscaleInfoProvider: () => ({priceRange: {minValue: 0, maxValue: 1}})});
  WAC.price.priceScale('bgf').applyOptions({scaleMargins: {top: 0, bottom: 0}, visible: false});
  WAC.cs = WAC.price.addCandlestickSeries({upColor: '#1fcf6e', downColor: '#f0354b', borderVisible: false, wickUpColor: '#1fcf6e', wickDownColor: '#f0354b'});
  WAC.l1 = WAC.wt.addLineSeries({color: '#3b82f6', lineWidth: 2, priceLineVisible: false});
  WAC.l2 = WAC.wt.addLineSeries({color: '#eab308', lineWidth: 1, priceLineVisible: false});
  let busy = false;
  const sync = (from, to) => from.timeScale().subscribeVisibleLogicalRangeChange(r => { if (busy || !r) return; busy = true; try { to.timeScale().setVisibleLogicalRange(r); } catch (e) {} busy = false; });
  sync(WAC.price, WAC.wt); sync(WAC.wt, WAC.price);
  WAC.inited = true;
}
let wacBoxSeries = [];
function wacSetBoxes(list) {
  const sig = JSON.stringify(list || []); if (sig === WAC.boxSig) return; WAC.boxSig = sig;
  wacBoxSeries.forEach(s => { try { WAC.price.removeSeries(s); } catch (e) {} }); wacBoxSeries = [];
  (list || []).forEach(b => {
    const col = b.kind === 'long' ? '34,197,94' : '239,68,68';
    const live = b.state === 'open', a = live ? (b.armed ? 0.26 : 0.12) : 0.08, e = live ? (b.armed ? 0.95 : 0.55) : 0.4;
    const bs = WAC.price.addBaselineSeries({baseValue: {type: 'price', price: b.bottom}, topFillColor1: `rgba(${col},${a})`, topFillColor2: `rgba(${col},${a})`,
      bottomFillColor1: 'rgba(0,0,0,0)', bottomFillColor2: 'rgba(0,0,0,0)', topLineColor: `rgba(${col},${e})`, bottomLineColor: 'rgba(0,0,0,0)', lineWidth: 1,
      priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false});
    bs.setData([{time: b.t1, value: b.top}, {time: b.t2, value: b.top}]); wacBoxSeries.push(bs);
    const ls = WAC.price.addLineSeries({color: `rgba(${col},${e})`, lineWidth: 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false});
    ls.setData([{time: b.t1, value: b.bottom}, {time: b.t2, value: b.bottom}]); wacBoxSeries.push(ls);
  });
}
let wacTradeSeries = [];
function wacSetLbTrades(list, t0) {
  // t0 = Zeit der ersten Kerze im Chart. Trades, die davor eingestiegen sind, bleiben weg: ihre Linien
  // wuerden sonst quer ueber den ganzen Chart laufen und die Zeitachse nach links aufreissen.
  if (t0) list = (list || []).filter(t => t.t1 >= t0);
  const sig = JSON.stringify(list || []); if (sig === WAC.tradeSig) return; WAC.tradeSig = sig;
  wacTradeSeries.forEach(s => { try { WAC.price.removeSeries(s); } catch (e) {} }); wacTradeSeries = [];
  const few = (list || []).length <= 5;    // bei wenigen Trades darf das Ergebnis an der Achse stehen, sonst wird die Preisachse mit SL/TRAIL-Schildern zugepflastert
  (list || []).forEach((t, ti) => {
    const lab = ti === (list.length - 1);   // nur beim letzten Trade die Achsen-Beschriftung (sonst klebt sie bei jedem Trade an der Preisachse)
    const zone = (val, col, title) => {
      const bs = WAC.price.addBaselineSeries({baseValue: {type: 'price', price: t.entry}, topFillColor1: `rgba(${col},0.18)`, topFillColor2: `rgba(${col},0.18)`,
        bottomFillColor1: `rgba(${col},0.18)`, bottomFillColor2: `rgba(${col},0.18)`, topLineColor: `rgba(${col},0.9)`, bottomLineColor: `rgba(${col},0.9)`, lineWidth: 1,
        priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, title: title || ''});
      bs.setData([{time: t.t1, value: val}, {time: t.t2 > t.t1 ? t.t2 : t.t1 + 1, value: val}]); wacTradeSeries.push(bs);
    };
    if (t.tp !== null && t.tp !== undefined) zone(t.tp, '34,197,94', lab ? 'TP1' : '');
    if (t.tp2 !== null && t.tp2 !== undefined) zone(t.tp2, '34,197,94', lab ? 'TP2' : '');
    if (t.tp3 !== null && t.tp3 !== undefined) zone(t.tp3, '34,197,94', lab ? 'TP3' : '');
    if (t.tpf !== null && t.tpf !== undefined) zone(t.tpf, '16,185,129', lab ? 'End-TP' : '');
    if (t.sl !== null && t.sl !== undefined) zone(t.sl, '239,68,68', lab ? 'SL' : '');
    if (t.box_t) {   // die Box dieses Trades: von der Sweep-Kerze bis zum Einstieg, gelb umrandet
      const cb = t.kind === 'long' ? '34,197,94' : '239,68,68';
      const bb = WAC.price.addBaselineSeries({baseValue: {type: 'price', price: t.box_bottom}, topFillColor1: 'rgba(250,204,21,0.18)', topFillColor2: 'rgba(250,204,21,0.18)',
        bottomFillColor1: 'rgba(0,0,0,0)', bottomFillColor2: 'rgba(0,0,0,0)', topLineColor: 'rgba(250,204,21,0.95)', bottomLineColor: 'rgba(0,0,0,0)', lineWidth: 1,
        priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false});
      bb.setData([{time: t.box_t, value: t.box_top}, {time: t.t1, value: t.box_top}]); wacTradeSeries.push(bb);
      const bl = WAC.price.addLineSeries({color: 'rgba(250,204,21,0.95)', lineWidth: 1, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false});
      bl.setData([{time: t.box_t, value: t.box_bottom}, {time: t.t1, value: t.box_bottom}]); wacTradeSeries.push(bl);
    }
    const ls = WAC.price.addLineSeries({color: 'rgba(230,230,230,0.9)', lineWidth: 1, lineStyle: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, title: lab ? 'Einstieg' : (few ? t.result : '')});
    ls.setData([{time: t.t1, value: t.entry}, {time: t.t2 > t.t1 ? t.t2 : t.t1 + 1, value: t.entry}]); wacTradeSeries.push(ls);
    if (t.trail && t.trail.length) {   // mitlaufendes Band (Stufenlinie, orange) ab TP1; Ende = Ausstieg
      const pts = []; let lastT = 0;
      t.trail.forEach(q => { const tm = q[0] > lastT ? q[0] : lastT + 1; pts.push({time: tm, value: q[1]}); lastT = tm; });
      const endT = t.t2 > lastT ? t.t2 : lastT + 1; pts.push({time: endT, value: pts[pts.length - 1].value});
      const ts2 = WAC.price.addLineSeries({color: 'rgba(249,115,22,0.95)', lineWidth: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, lineType: 1, title: lab ? 'Band' : ''});
      ts2.setData(pts); wacTradeSeries.push(ts2);
    }
  });
}
let wacPathSeries = null;
function wacSetPath(list) {
  if (!list || !list.length) { if (wacPathSeries) { try { wacPathSeries.setData([]); } catch (e) {} } return; }
  if (!wacPathSeries) wacPathSeries = WAC.price.addLineSeries({lineWidth: 3, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, title: 'Auction Path'});
  wacPathSeries.setData(list);
}
function wacSetBgFields(fields, candles) {
  if (!WAC.bg) return;
  if (!fields && !WAC.bgOn) return;
  WAC.bgOn = !!(fields && fields.length);
  const out = [];
  let k = 0;
  const fl = fields || [];
  (candles || []).forEach(c => {
    while (k < fl.length && fl[k].t2 < c.time) k++;
    const f = (k < fl.length && fl[k].t1 <= c.time && c.time <= fl[k].t2) ? fl[k] : null;
    out.push(f ? {time: c.time, value: 1, color: f.kind === 'long' ? 'rgba(34,197,94,0.16)' : 'rgba(239,68,68,0.16)'} : {time: c.time});
  });
  WAC.bg.setData(out);
}
function wacSetLevels(levels) {
  WAC.lines.forEach(x => WAC.l1.removePriceLine(x)); WAC.lines = [];
  (levels || []).concat([0]).forEach(v => WAC.lines.push(WAC.l1.createPriceLine({price: v, color: v === 0 ? '#3a4466' : '#6b7280', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: String(v)})));
}

// ===== Chart-Linien (VWAP / EMA / Swing) - Farben + Sichtbarkeit pro Browser gespeichert =====
const OV_DEF = [
  ['vwap_d','VWAP Day','#f5b83d',true], ['vwap_w','VWAP Week','#3b82f6',true], ['vwap_m','VWAP Month','#a855f7',true],
  ['vc_vwap','VWAP der Strategie','#c67600',true], ['vc_bup','VWAP Band oben','#a69b33',true], ['vc_blo','VWAP Band unten','#a69b33',true],
  ['zl_basis','Zero-Lag-Linie','#8b5cf6',true], ['zl_up','Zero-Lag Band oben','#ff1100',true], ['zl_dn','Zero-Lag Band unten','#00ffbb',true],
  ['sa_ema','SAR-Strategie EMA','#22d3ee',true], ['gb_ema','Green-Block-EMA','#f59e0b',true], ['sa_up','SAR (Aufwärts)','#22c55e',true], ['sa_dn','SAR (Abwärts)','#ef4444',true],
  ['ema9','9 EMA','#e5e7eb',false], ['ema21','21 EMA','#22d3ee',true], ['ema50','50 EMA','#f97316',true],
  ['swing_h','Swing High','#f0354b',true], ['swing_l','Swing Low','#1fcf6e',true],
  ['ea_ema','EMA Winkel: EMA','#f59e0b',true],
  ['et_fast','EMA Target: schnelle EMA','#22d3ee',true], ['et_slow','EMA Target: langsame EMA','#f59e0b',true],
      ['et_xfast','EMA Target: Ausstiegs-EMA schnell','#f472b6',true],
      ['et_xslow','EMA Target: Ausstiegs-EMA langsam','#a78bfa',true],
  ['hk_mid','Hoss: VWAP-Mittellinie','#b7b7b7',true], ['hk_midlo','Hoss: Band um Mittellinie unten (Long-TP1)','#60a5fa',true], ['hk_midhi','Hoss: Band um Mittellinie oben (Short-TP1)','#60a5fa',true],
  ['hk_up2','Hoss: Upper Dev 2','#b20000',true], ['hk_lo2','Hoss: Lower Dev 2','#008000',true], ['hk_up3','Hoss: Upper Dev 3','#ff6666',true], ['hk_lo3','Hoss: Lower Dev 3','#00cc00',true]];
let OV = {};
try { OV = JSON.parse(localStorage.getItem('ov_cfg') || '{}') || {}; } catch (e) { OV = {}; }
OV_DEF.forEach(([k,,col,on]) => { if (!OV[k]) OV[k] = {c: col, on: on}; });
function ovSave() { try { localStorage.setItem('ov_cfg', JSON.stringify(OV)); } catch (e) {} }
(function ovBuild() {
  const box = document.getElementById('ov-list'); if (!box) return;
  box.innerHTML = OV_DEF.map(([k, name]) => `<label><input type="checkbox" data-k="${k}" ${OV[k].on ? 'checked' : ''}><input type="color" data-c="${k}" value="${OV[k].c}">${name}</label>`).join('');
  box.addEventListener('input', ev => {
    const t = ev.target;
    if (t.dataset.k) OV[t.dataset.k].on = t.checked;
    if (t.dataset.c) OV[t.dataset.c].c = t.value;
    ovSave(); WAC.lastOv && wacSetOverlays(WAC.lastOv);
  });
})();
const wacOvSeries = {};
function wacSetOverlays(list) {
  WAC.lastOv = list;
  const seen = {};
  (list || []).forEach(o => {
    const cfg = OV[o.key]; if (!cfg) return;
    seen[o.key] = 1;
    let s = wacOvSeries[o.key];
    if (!s) { s = wacOvSeries[o.key] = WAC.price.addLineSeries({lineWidth: o.key.startsWith('swing') ? 1 : 2, priceLineVisible: false, lastValueVisible: true, crosshairMarkerVisible: false, lineStyle: o.key.startsWith('swing') ? 2 : 0}); }
    s.applyOptions({color: cfg.c, visible: cfg.on, title: o.label});
    if (o.key === 'sa_up' || o.key === 'sa_dn') s.applyOptions({lineVisible: false, pointMarkersVisible: true, pointMarkersRadius: 2});   // SAR als Punkte wie im Original
    s.setData(o.data);
  });
  Object.keys(wacOvSeries).forEach(k => { if (!seen[k]) wacOvSeries[k].setData([]); });
}
// Divergenz-Linien (WT-Divergenz): je Divergenz eine Linie im Kurs-Fenster und eine im Wellen-Fenster
let wacDivSeries = [];
function wacSetDivLines(list) {
  const sig = JSON.stringify(list || []); if (sig === WAC.divSig) return; WAC.divSig = sig;
  wacDivSeries.forEach(([chart, s]) => { try { chart.removeSeries(s); } catch (e) {} }); wacDivSeries = [];
  (list || []).forEach(dv => {
    const col = dv.kind === 'long' ? '#22c55e' : '#ef4444';
    const opt = {color: col, lineWidth: 2, lineStyle: dv.hidden ? 2 : 0, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false};
    const sp = WAC.price.addLineSeries(opt); sp.setData([{time: dv.t1, value: dv.p1}, {time: dv.t2, value: dv.p2}]); wacDivSeries.push([WAC.price, sp]);
    const sw = WAC.wt.addLineSeries(opt); sw.setData([{time: dv.t1, value: dv.w1}, {time: dv.t2, value: dv.w2}]); wacDivSeries.push([WAC.wt, sw]);
  });
}
let wacPosLines = [], wacGridLines = [];
function wacSetPosition(p) {
  wacPosLines.forEach(x => WAC.cs.removePriceLine(x)); wacPosLines = [];
  if (!p) return;
  wacPosLines.push(WAC.cs.createPriceLine({price: p.avg, color: p.dir === 'long' ? '#22c55e' : '#ef4444', lineWidth: 2, lineStyle: 0, axisLabelVisible: true, title: p.dir.toUpperCase() + ' Ø'}));
  if (p.sl) wacPosLines.push(WAC.cs.createPriceLine({price: p.sl, color: '#f97316', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: 'SL'}));
  (p.tps || []).forEach((v, i) => wacPosLines.push(WAC.cs.createPriceLine({price: v, color: '#66bb6a', lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: 'TP' + (i + 1)})));
}
let wacRlmLines = [];
function wacSetRlm(list) {
  wacRlmLines.forEach(x => WAC.cs.removePriceLine(x)); wacRlmLines = [];
  (list || []).forEach(v => wacRlmLines.push(WAC.cs.createPriceLine({price: v.mid, color: v.side === 'support' ? '#089981' : '#f23645', lineWidth: 1, lineStyle: 0, axisLabelVisible: true, title: v.score + ' · ' + v.touches + 'T' + (v.polar ? ' ⇅' : '')})));
}
function wacSetGrid(g) {
  wacGridLines.forEach(x => WAC.cs.removePriceLine(x)); wacGridLines = [];
  if (!g) return;
  const ord = {}; (g.orders || []).forEach(o => { ord[o.tag] = o; });
  (g.levels || []).forEach((v, i) => wacGridLines.push(WAC.cs.createPriceLine({price: v, color: '#2a3140', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: ''})));
  (g.orders || []).forEach(o => wacGridLines.push(WAC.cs.createPriceLine({price: o.price, color: o.is_ask ? '#f0354b' : '#1fcf6e', lineWidth: 1, lineStyle: 0, axisLabelVisible: true, title: o.is_ask ? 'Verkauf' : 'Kauf'})));
  (g.lots || []).forEach(l => wacGridLines.push(WAC.cs.createPriceLine({price: l.px, color: '#f5c542', lineWidth: 2, lineStyle: 3, axisLabelVisible: false, title: 'Lot'})));
}
function wacRender(d, markers, keepRange) {
  WAC.cs.setData(d.candles); WAC.lastN = d.candles.length;
  // WT-Reihen auf dieselben Kerzen auffuellen (leere Punkte vorne) -> gleiche Indizes = beide Fenster lassen sich frei (auch nach rechts) verschieben
  const padWt = arr => { const m = {}; (arr || []).forEach(p => { m[p.time] = p.value; }); return d.candles.map(c => (m[c.time] === undefined ? {time: c.time} : {time: c.time, value: m[c.time]})); };
  WAC.l1.setData(padWt(d.wt1)); WAC.l2.setData(padWt(d.wt2));
  WAC.cs.setMarkers(markers);
  wacSetLevels(d.levels);
}
function wacSigMarkers(d) {
  const sig = (d.markers || []).map(m => m.kind === 'pivot_low' ? {time: m.time, position: 'belowBar', color: '#facc15', shape: 'circle', text: m.text || ''}
    : m.kind === 'pivot_high' ? {time: m.time, position: 'aboveBar', color: '#facc15', shape: 'circle', text: m.text || ''}
    : m.kind === 'bk_tp' || m.kind === 'bk_sl'
    ? {time: m.time, position: (m.kind === 'bk_tp') === (m.dir === 'long') ? 'aboveBar' : 'belowBar', color: m.kind === 'bk_tp' ? '#22c55e' : '#ef4444', shape: 'circle', text: m.text || ''}
    : m.kind === 'exit_x'
    ? {time: m.time, position: m.dir === 'long' ? 'aboveBar' : 'belowBar', color: '#9ca3af', shape: 'circle', text: m.text || ''}
    : m.kind === 'hold_long' || m.kind === 'hold_short'
    ? {time: m.time, position: m.kind === 'hold_long' ? 'belowBar' : 'aboveBar', color: m.kind === 'hold_long' ? '#21c997' : '#cc24e2', shape: 'circle', size: 0, text: m.text || '◆'}
    : m.kind === 'long'
    ? {time: m.time, position: 'belowBar', color: m.color || '#22c55e', shape: 'arrowUp', text: m.text || ''}
    : {time: m.time, position: 'aboveBar', color: m.color || '#ef4444', shape: 'arrowDown', text: m.text || ''});
  const st = (d.structure || []).map(e => ({time: e.time, position: e.dir > 0 ? 'belowBar' : 'aboveBar', color: e.dir > 0 ? '#1fcf6e' : '#f0354b',
    shape: e.kind === 'CHoCH' ? 'square' : 'circle', text: e.kind}));
  const tm = (d.trade_marks || []).map(m => m.kind === 'entry'
    ? {time: m.time, position: m.dir === 'long' ? 'belowBar' : 'aboveBar', color: '#facc15', shape: m.dir === 'long' ? 'arrowUp' : 'arrowDown', text: 'Einstieg'}
    : {time: m.time, position: m.dir === 'long' ? 'aboveBar' : 'belowBar', color: (m.pnl || 0) >= 0 ? '#22c55e' : '#ef4444', shape: 'circle', text: ((m.pnl || 0) >= 0 ? '+' : '') + (m.pnl === null || m.pnl === undefined ? '' : Number(m.pnl).toFixed(1)) + (m.reason ? ' ' + m.reason : '')});
  return sig.concat(st, tm).sort((a, b) => a.time - b.time);
}
async function wacPollLive() {
  if (WAC.mode !== 'live' || (typeof TVW !== 'undefined' && TVW.on)) return;
  const sec = document.querySelector('#wac-price');
  if (!sec || sec.offsetParent === null) return;   // nicht sichtbar -> nichts abfragen
  const isWa = document.getElementById('entry_mode').value === 'wellenanker';
  const isPm = document.getElementById('entry_mode').value === 'pure_momentum';
  const isMt = document.getElementById('entry_mode').value === 'mtf_spread' || isPm;
  const isWd = document.getElementById('entry_mode').value === 'wt_div';
  const isMf = document.getElementById('entry_mode').value === 'mom_field';
  const isAr = document.getElementById('entry_mode').value === 'auction_trend';
  document.getElementById('wac-wtbox').style.display = (isWa || isMt || isWd || isMf || isAr) ? '' : 'none';
  document.getElementById('wac-tab-bt').style.display = (isWa || document.getElementById('entry_mode').value === 'gold_scalper' || WAC.bt) ? '' : 'none';
  const wtLab = document.querySelector('#wac-wtbox > div');
  if (wtLab) wtLab.textContent = isAr ? 'TREND-SCORE (blau) und Wechsel-Schwelle (gelb, positiv/negativ spiegelt sich) – Zustand wechselt, wenn der Score die Schwelle der Gegenrichtung überschreitet · Hintergrund grün = LONG, rot = SHORT · Pfad: grün/lila' : isMf ? 'MOMENTUM (blau, Nulllinie) – grüner Hintergrund = Wert über 0 (BUY), roter Hintergrund = Wert unter 0 (SELL)' : isPm ? 'MOMENTUM (Pure Momentum Oscillator) – gestrichelt: Short-/Long-Schwelle, Pfeil bei jedem Farbwechsel' : isMt ? 'TREND % (Ø der Blöcke, MTF Spread) – gestrichelt: Schwellen Rot/Grün bzw. Buy-/Sell-Level' : (isWd ? 'WaveTrend (Welle blau, Signallinie gelb) – gestrichelt: Divergenz-Schwellen · Divergenz-Linien: grün = bullisch, rot = bärisch, gestrichelt = hidden' : 'WaveTrend (Welle blau, Signallinie gelb) – gestrichelt: Levels');
  wacInit(); if (!WAC.inited) return;
  const sym = currentSymbol, tf = document.getElementById('wac-tf').value;
  try {
    const r = await fetch(`/api/wa/live_chart?symbol=${sym}` + (tf ? `&tf=${tf}` : ''));
    const d = await r.json();
    if (WAC.mode !== 'live' || sym !== currentSymbol) return;
    const info = document.getElementById('wac-info');
    if (!d.ok) { info.innerText = d.reason || 'keine Daten'; return; }
    const first = WAC.sym !== sym || !WAC.fitted || WAC.tf !== d.resolution;
    WAC.tf = d.resolution;
    wacRender(d, wacSigMarkers(d));
    wacSetPosition(d.position);
    wacSetGrid(d.grid);
    wacSetRlm(d.rlm_levels);
    wacSetOverlays(d.overlays);
    wacSetDivLines(d.div_lines);
    wacSetBgFields(d.bg_fields, d.candles);
    wacSetBoxes(d.boxes);
    wacSetPath(d.ar_path);
    wacSetLbTrades(d.lb_trades, (d.candles && d.candles.length) ? d.candles[0].time : 0);
    if (first) { WAC.price.timeScale().setVisibleLogicalRange({from: d.candles.length - 110, to: d.candles.length + 40}); WAC.fitted = true; WAC.sym = sym; }
    const wtTxt = isAr ? ` · Trend-Score ${d.wt1v} (Schwelle ${d.wt2v})` : isMf ? ` · Momentum ${d.wt1v} (vorher ${d.wt2v})` : (isWa || isWd) ? ` · WT1 ${d.wt1v} / WT2 ${d.wt2v}` : (isMt ? (isPm ? ` · Momentum ${d.wt1v}` : ` · Trend % ${d.wt1v}`) : '');
    const p = d.position;
    info.innerText = `${sym} ${d.resolution} · Kurs ${d.price ?? '-'}` + wtTxt + (p ? ` · ${p.dir.toUpperCase()} Ø ${p.avg.toFixed(2)} PnL ${p.pnl.toFixed(2)} $` : ' · flat') + (d.active ? '' : ' · Bot nicht aktiv (nur Anzeige)');
  } catch (e) { /* naechster Versuch */ }
}
function wacBtMarkers(trades) {
  const out = [];
  (trades || []).forEach(t => {
    const long = t.dir === 'long';
    if (t.exit === null || t.exit === undefined) {
      const ts = t.row_ts || t.entry_ts;
      if (ts) out.push({time: Math.floor(ts / 1000), position: long ? 'belowBar' : 'aboveBar', color: long ? '#22c55e' : '#ef4444', shape: long ? 'arrowUp' : 'arrowDown', text: t.reason && t.reason.startsWith('NACHKAUF') ? '+' : ''});
    } else if (t.exit_ts) {
      const win = t.pnl >= 0;
      out.push({time: Math.floor(t.exit_ts / 1000), position: long ? 'aboveBar' : 'belowBar', color: win ? '#22c55e' : '#ef4444', shape: 'circle', text: (t.pnl >= 0 ? '+' : '') + t.pnl.toFixed(1)});
    }
  });
  out.sort((a, b) => a.time - b.time);
  return out;
}
function wacShowBacktest() {
  WAC.mode = 'bt';
  document.getElementById('wac-tab-bt').classList.add('on'); document.getElementById('wac-tab-live').classList.remove('on');
  wacInit(); if (!WAC.inited) return;
  wacSetPosition(null); wacSetOverlays([]); wacSetGrid(null);
  const b = WAC.bt, info = document.getElementById('wac-info');
  if (!b) { info.innerText = 'Noch kein Backtest – unten „Backtest starten“ klicken.'; return; }
  const t0 = (b.chart.candles && b.chart.candles.length) ? b.chart.candles[0].time : 0;
  // nur Trades aus dem gezeigten Ausschnitt - sonst stapeln sich alle aelteren Ausstiegs-Punkte auf der ersten Kerze
  const inView = (b.chart_trades || b.trades || []).filter(t => { const x = t.exit_ts || t.row_ts || t.entry_ts; return !x || Math.floor(x / 1000) >= t0; });
  wacRender(b.chart, wacBtMarkers(inView));
  try { wacSetLbTrades((b.chart && b.chart.lb_trades) || [], t0); } catch (e) { console.error(e); }
  WAC.price.timeScale().fitContent();
  const n = inView.filter(t => t.pnl !== null && t.pnl !== undefined).length;
  info.innerText = `Backtest ${b.symbol} ${b.resolution}: ${n} Trades im Chart (letzte ${b.chart.candles.length} Kerzen)`;
}
function wacShowLive() {
  WAC.mode = 'live'; WAC.fitted = false;
  document.getElementById('wac-tab-live').classList.add('on'); document.getElementById('wac-tab-bt').classList.remove('on');
  wacPollLive();
}
function wacZoomTrade(t) {
  if (!WAC.inited || WAC.mode !== 'bt' || !t) return;
  const a = Math.floor((t.entry_ts || t.row_ts) / 1000), z = Math.floor((t.exit_ts || t.row_ts || t.entry_ts) / 1000);
  const cc = (WAC.bt && WAC.bt.chart.candles) || [], bar = cc.length > 1 ? cc[1].time - cc[0].time : 60;
  const pad = Math.max(bar * 20, (z - a) * 0.6);
  WAC.price.timeScale().setVisibleRange({from: a - pad, to: z + pad});
  document.getElementById('wac-price').scrollIntoView({behavior: 'smooth', block: 'center'});
}
document.getElementById('wac-tab-live').addEventListener('click', wacShowLive);
function wacCenter() {
  if (!WAC.inited) return;
  const n = (WAC.cs.data ? WAC.cs.data().length : 0) || (WAC.lastN || 0); if (!n) return;
  const r = WAC.price.timeScale().getVisibleLogicalRange(); const w = r ? Math.max(20, r.to - r.from) : 120;
  WAC.price.timeScale().setVisibleLogicalRange({from: n - 1 - w / 2, to: n - 1 + w / 2});
  try { WAC.price.priceScale('right').applyOptions({autoScale: true}); } catch (e) {}
}
document.getElementById('wac-center').addEventListener('click', wacCenter);

// ===== Original-TradingView-Chart (Advanced-Chart-Widget) zum Scrollen/Zoomen =====
const TVW = {on: false, key: null};
function tvInterval(tf) {
  const m = {'1m': '1', '3m': '3', '5m': '5', '15m': '15', '30m': '30', '1h': '60', '4h': '240', '1d': 'D'};
  if (m[tf]) return m[tf];
  const mm = /^([0-9]+)m$/.exec(tf || ''); if (mm) return mm[1];
  return '1';   // Sekunden-Kerzen gibt es im freien Widget nicht
}
function tvRender() {
  const box = document.getElementById('wac-tv'); if (!box) return;
  const tfSel = document.getElementById('wac-tf').value;
  const mode = document.getElementById('entry_mode').value;
  const fallback = {lsob: 'lb_resolution', mom_field: 'mf_resolution', auction_trend: 'ar_resolution', pivot_reversal: 'pv_resolution', wt_div: 'wd_resolution', wellenanker: 'wa_timeframe', gold_scalper: 'gq_resolution'}[mode];
  const tf = tfSel || (fallback && document.getElementById(fallback) ? document.getElementById(fallback).value : '15m');
  const key = currentSymbol + '|' + tvInterval(tf);
  if (TVW.key === key && box.firstChild) return;
  TVW.key = key; box.innerHTML = '';
  const mk = () => new TradingView.widget({container_id: 'wac-tv', autosize: true, symbol: 'BINANCE:' + currentSymbol + 'USDT.P', interval: tvInterval(tf),
    timezone: 'Europe/Berlin', theme: 'dark', style: '1', locale: 'de_DE', toolbar_bg: '#11141a', enable_publishing: false, allow_symbol_change: true, hide_side_toolbar: false, withdateranges: true, save_image: true});
  if (window.TradingView) { mk(); return; }
  const s = document.createElement('script'); s.src = 'https://s3.tradingview.com/tv.js'; s.onload = mk; document.head.appendChild(s);
}
document.getElementById('wac-tvbtn').addEventListener('click', () => {
  TVW.on = !TVW.on;
  document.getElementById('wac-tv').style.display = TVW.on ? '' : 'none';
  document.getElementById('wac-price').style.display = TVW.on ? 'none' : '';
  if (TVW.on) document.getElementById('wac-wtbox').style.display = 'none';
  document.getElementById('wac-tvbtn').classList.toggle('on', TVW.on);
  document.getElementById('wac-tvbtn').textContent = TVW.on ? '🤖 Bot-Chart' : '📈 TradingView';
  if (TVW.on) tvRender();
});
document.getElementById('wac-tf').addEventListener('change', () => { if (TVW.on) tvRender(); });
setInterval(() => { if (TVW.on) tvRender(); }, 3000);   // Symbolwechsel im Bot uebernehmen
document.getElementById('wac-fit').addEventListener('click', () => { if (WAC.inited) { WAC.price.timeScale().fitContent(); try { WAC.price.priceScale('right').applyOptions({autoScale: true}); } catch (e) {} } });
document.getElementById('wac-tf').addEventListener('change', () => { WAC.fitted = false; wacPollLive(); });
document.getElementById('wac-tab-bt').addEventListener('click', wacShowBacktest);
async function wacPollTrend() {
  const box = document.getElementById('wac-trend');
  const isWa = document.getElementById('entry_mode').value === 'wellenanker';
  if (box) box.style.display = isWa ? 'flex' : 'none';
  if (!box || !isWa) return;
  try {
    const r = await fetch(`/api/wa/trend?symbol=${currentSymbol}`);
    const d = await r.json();
    if (!d.rows) return;
    const cell = (v) => v === 1 ? '<b style="color:#22c55e">▲ BULLISH</b>' : v === -1 ? '<b style="color:#ef4444">▼ BEARISH</b>' : '<span style="color:#6b7280">–</span>';
    const pick = d.mode === 'swing' ? 'swing' : 'intern';
    box.innerHTML = '<span style="color:var(--text-dim)">🧭 Trend (Marktstruktur):</span>' + d.rows.map(x =>
      `<span style="padding:4px 8px; border:1px solid ${d.mode !== 'off' && x.tf === d.tf ? '#3b82f6' : 'var(--panel-border)'}; border-radius:8px;">${x.tf} · intern ${cell(x.intern)} · swing ${cell(x.swing)}</span>`).join('') +
      `<span style="color:var(--text-dim)">${d.mode === 'off' ? 'Filter aus' : 'Filter: ' + d.mode + ' ' + d.tf + ' → ' + (d.active === 1 ? 'nur Long' : d.active === -1 ? 'nur Short' : 'beide')}</span>`;
  } catch (e) {}
}
async function scalpPollTrend() {
  const box = document.getElementById('scalp-trend');
  const isSc = document.getElementById('entry_mode').value === 'scalp_vwap_obv_rsi';
  if (box) box.style.display = isSc ? 'flex' : 'none';
  if (!box || !isSc) return;
  try {
    const r = await fetch(`/api/scalp/trend?symbol=${currentSymbol}`);
    const d = await r.json();
    if (!d.rows) return;
    const cell = (v) => v === 1 ? '<b style="color:#22c55e">▲</b>' : v === -1 ? '<b style="color:#ef4444">▼</b>' : '<span style="color:#6b7280">–</span>';
    box.innerHTML = '<span style="color:var(--text-dim)">🧭 Trend (Marktstruktur):</span>' + d.rows.map(x =>
      `<span style="padding:4px 8px; border:1px solid ${d.mode !== 'off' && x.tf === d.tf ? '#3b82f6' : 'var(--panel-border)'}; border-radius:8px;">${x.tf} · intern ${cell(x.intern)} · swing ${cell(x.swing)}</span>`).join('') +
      `<span style="color:var(--text-dim)">${d.mode === 'off' ? 'Filter aus' : 'Filter: ' + d.mode + ' ' + d.tf}</span>`;
  } catch (e) {}
}
setInterval(scalpPollTrend, 10000); setTimeout(scalpPollTrend, 3000);
setInterval(wacPollLive, 4000);   // war 2000: Live-Chart sendet bis zu 1000 Kerzen je Abruf (Render rechnet ausgehenden Traffic ab)
setInterval(wacPollTrend, 30000); setTimeout(wacPollTrend, 3000);
document.getElementById('bt-trades-table').addEventListener('click', ev => {
  const tr = ev.target.closest('tbody tr'); if (!tr) return;
  const i = Array.from(tr.parentNode.children).indexOf(tr);
  if (window.btTradesShown && window.btTradesShown[i]) { if (WAC.mode !== 'bt') wacShowBacktest(); wacZoomTrade(window.btTradesShown[i]); }
});

function makeSortableTable(tableId, getData, rowHtml) {
  let sortKey = null, sortAsc = true;
  function render() {
    let rows = [...getData()];
    if (sortKey) {
      rows.sort((a, b) => {
        let av = a[sortKey], bv = b[sortKey];
        if (av === null || av === undefined) av = -Infinity;
        if (bv === null || bv === undefined) bv = -Infinity;
        if (av < bv) return sortAsc ? -1 : 1;
        if (av > bv) return sortAsc ? 1 : -1;
        return 0;
      });
    }
    document.querySelector(`#${tableId} tbody`).innerHTML = rows.map(rowHtml).join('');
  }
  document.querySelectorAll(`#${tableId} th.sortable`).forEach(th => {
    th.addEventListener('click', () => {
      const key = th.dataset.key;
      if (sortKey === key) { sortAsc = !sortAsc; } else { sortKey = key; sortAsc = true; }
      render();
    });
  });
  return render;
}

function fmtTs(ts) {
  if (!ts) return '-';
  return new Date(ts).toLocaleString('de-DE', {timeZone: 'Europe/Berlin', day:'2-digit', month:'2-digit', hour:'2-digit', minute:'2-digit', second:'2-digit'});
}

window.btTradesData = [];
// Stabile Gruppen-Farbe je Trade (entry_ts) - haengt NICHT von der Zeilen-Reihenfolge ab,
// bleibt also auch nach Sortieren nach einer anderen Spalte konsistent zugeordnet
const BT_GROUP_COLORS = ['#60a5fa', '#f472b6', '#34d399', '#fbbf24', '#a78bfa', '#fb923c', '#22d3ee', '#f87171'];
// Gruppen-Farbe nach ERSCHEINUNGSREIHENFOLGE in der aktuell angezeigten Sortierung vergeben,
// nicht per Hash - Hash-Kollisionen liessen bei vielen Trades zu haeufig benachbarte, aber
// UNTERSCHIEDLICHE Positionen dieselbe Farbe bekommen (sah aus wie ein einziger großer Trade).
// Mit Reihenfolge-Vergabe bekommt garantiert jede neue Gruppe eine andere Farbe als die direkt
// vorherige, unabhaengig davon, wonach gerade sortiert ist.
let btColorMap = {};
function computeBtColorMap(rows) {
  const map = {};
  let idx = 0;
  for (const r of rows) {
    const key = String(r.entry_ts);
    if (!(key in map)) {
      map[key] = BT_GROUP_COLORS[idx % BT_GROUP_COLORS.length];
      idx++;
    }
  }
  return map;
}
const renderBtTrades = makeSortableTable('bt-trades-table', () => window.btTradesData, (r, i, allRows) => {
  if (i === 0) { btColorMap = computeBtColorMap(allRows); window.btTradesShown = allRows; }
  const groupColor = btColorMap[String(r.entry_ts)];
  // Ersteinstiegs-/Nachkauf-Zeilen (siehe _bt_record_addon) sind noch offen - kein Exit/PnL
  // bis die Position tatsaechlich schliesst (eigene Zeile aus _bt_close_trade).
  const isOpenRow = r.pnl === null || r.pnl === undefined;
  const pnlClass = isOpenRow ? '' : (r.pnl > 0 ? 'green' : r.pnl < 0 ? 'red' : '');
  const rowStyle = isOpenRow
    ? `border-left: 4px solid ${groupColor}; opacity: 0.75;`
    : `border-left: 4px solid ${groupColor};`;
  // Bei EINSTIEG/NACHKAUF-Zeilen den TATSAECHLICHEN Kerzenzeitpunkt dieser Stufe zeigen
  // (row_ts), nicht den urspruenglichen Einstiegszeitpunkt der Position (entry_ts) - sonst
  // sehen alle Stufen einer Position faelschlich nach demselben Zeitpunkt aus.
  const startTs = isOpenRow ? r.row_ts : r.entry_ts;
  return `
  <tr style="${rowStyle}; cursor:pointer;" title="Klick: im Chart anzeigen">
    <td>${fmtTs(startTs)}</td>
    <td>${r.dir === 'long' ? '🟢 Long' : '🔴 Short'}</td>
    <td>${r.entry}</td>
    <td>${isOpenRow ? '–' : fmtTs(r.exit_ts)}</td>
    <td>${isOpenRow ? '–' : r.exit}</td>
    <td>${r.reason}</td>
    <td class="${pnlClass}">${isOpenRow ? '–' : r.pnl.toFixed(2)}</td>
    <td class="${r.mae_usd < 0 ? 'red' : ''}">${(isOpenRow || r.mae_usd === undefined) ? '–' : r.mae_usd.toFixed(2)}</td>
    <td class="${r.mfe_usd > 0 ? 'green' : ''}">${(isOpenRow || r.mfe_usd === undefined) ? '–' : r.mfe_usd.toFixed(2)}</td>
  </tr>`;
});

// Setzt einen Zeitrahmen-Dropdown (da_/es_/ht_resolution) korrekt, auch wenn der gespeicherte
// Wert eine EIGENE Minutenzahl ist (z.B. "8m"), die keine feste <option> im Dropdown hat -
// dann wird "custom" ausgewaehlt und das Zahlenfeld daneben eingeblendet/befuellt.
function setResolutionField(fieldId, value) {
  const select = document.getElementById(fieldId);
  const customInput = document.getElementById(fieldId + '_custom_minutes');
  // Defensiv: manche Zeitrahmen-Selects (z.B. Maverick Edge) haben bewusst KEINE "Eigene
  // Minuten"-Option und damit auch kein customInput-Element - ohne diese Absicherung wuerde
  // das die komplette Formular-Befuellung fuer JEDEN Aufruf danach abbrechen (live beobachtet:
  // dadurch blieb tp_step_pct dauerhaft leer, was spaeter beim Speichern zu einem serverseitigen
  // Absturz fuehrte, weil ein leerer Wert als 'null' ankam).
  if (!customInput) {
    select.value = value;
    return;
  }
  const hasOption = Array.from(select.options).some(o => o.value === value);
  if (hasOption) {
    select.value = value;
    customInput.style.display = 'none';
  } else {
    const m = /^(\d+)m$/.exec(value || '');
    select.value = 'custom';
    customInput.style.display = '';
    customInput.value = m ? m[1] : '';
  }
}
function getResolutionField(fieldId) {
  const select = document.getElementById(fieldId);
  if (select.value === 'custom') {
    const n = document.getElementById(fieldId + '_custom_minutes').value;
    return (n && parseInt(n) > 0) ? `${parseInt(n)}m` : '1m';
  }
  return select.value;
}
document.querySelectorAll('#et_resolution, #ph_resolution, #sa_resolution, #zl_resolution, #vc_resolution, #gq_resolution, #da_resolution, #es_resolution, #ht_resolution, #cp_resolution, #utb_resolution, #wtc_resolution, #pk_resolution, #pk_mtf_tf1, #pk_mtf_tf2, #pk_mtf_tf3, #utb_mtf_tf1, #utb_mtf_tf2, #utb_mtf_tf3, #fr_resolution, #cd_resolution, #fr_zscore_resolution, #cd_zscore_resolution, #rf_resolution, #rf_zscore_resolution, #utb_zscore_resolution, #fr_mtf_tf1, #fr_adx_resolution, #sr_resolution, #sr_adx_resolution, #sr_ema_resolution, #hvd_resolution, #hvd_adx_filter_resolution, #ab_resolution, #er_resolution, #mt_resolution, #pm_resolution, #wd_resolution, #mf_resolution, #ar_resolution, #gb_resolution, #ea_resolution, #hk_resolution, #rz_resolution, #bk_resolution, #pv_resolution, #lb_resolution, #we_resolution, #pa_resolution, #dv_resolution, #ab_trend_filter_resolution, #hvd_trend_filter_resolution, #scalp_timeframe, #scalp_supertrend_filter_resolution, #liq_timeframe, #wa_timeframe').forEach(sel => {
  sel.addEventListener('change', () => {
    const customInput = document.getElementById(sel.id + '_custom_minutes');
    customInput.style.display = sel.value === 'custom' ? '' : 'none';
  });
});

function resetBacktestUI() {
  document.getElementById('backtest-results').style.display = 'none';
  document.getElementById('backtest-status').innerText = '';
  window.btTradesData = [];
  document.getElementById('ht-sweep-status').innerText = '';
  document.getElementById('ht-sweep-results-table').style.display = 'none';
  document.getElementById('ht-sweep-worst-table').style.display = 'none';
  document.getElementById('ht-sweep-worst-title').style.display = 'none';
  window.htSweepResultsData = [];
  window.htSweepWorstData = [];
  document.getElementById('da-sweep-status').innerText = '';
  document.getElementById('da-sweep-results-table').style.display = 'none';
  document.getElementById('da-sweep-worst-table').style.display = 'none';
  document.getElementById('da-sweep-worst-title').style.display = 'none';
  window.daSweepResultsData = [];
  window.daSweepWorstData = [];
  document.getElementById('es-sweep-status').innerText = '';
  document.getElementById('es-sweep-results-table').style.display = 'none';
  document.getElementById('es-sweep-worst-table').style.display = 'none';
  document.getElementById('es-sweep-worst-title').style.display = 'none';
  window.esSweepResultsData = [];
  window.esSweepWorstData = [];
  document.getElementById('pk-sweep-status').innerText = '';
  document.getElementById('pk-sweep-results-table').style.display = 'none';
  document.getElementById('pk-sweep-worst-table').style.display = 'none';
  document.getElementById('pk-sweep-worst-title').style.display = 'none';
  window.pkSweepResultsData = [];
  window.pkSweepWorstData = [];
  document.getElementById('mo7-sweep-status').innerText = '';
  document.getElementById('mo7-sweep-results-table').style.display = 'none';
  document.getElementById('mo7-sweep-worst-table').style.display = 'none';
  document.getElementById('mo7-sweep-worst-title').style.display = 'none';
  window.mo7SweepResultsData = [];
  window.mo7SweepWorstData = [];
  document.getElementById('utb-sweep-status').innerText = '';
  document.getElementById('utb-sweep-results-table').style.display = 'none';
  document.getElementById('utb-sweep-worst-table').style.display = 'none';
  document.getElementById('utb-sweep-worst-title').style.display = 'none';
  window.utbSweepResultsData = [];
  window.utbSweepWorstData = [];
  document.getElementById('rf-sweep-status').innerText = '';
  document.getElementById('rf-sweep-results-table').style.display = 'none';
  document.getElementById('rf-sweep-worst-table').style.display = 'none';
  document.getElementById('rf-sweep-worst-title').style.display = 'none';
  window.rfSweepResultsData = [];
  window.rfSweepWorstData = [];
  document.getElementById('liq-sweep-status').innerText = '';
  document.getElementById('liq-sweep-results-table').style.display = 'none';
  document.getElementById('liq-sweep-worst-table').style.display = 'none';
  document.getElementById('liq-sweep-worst-title').style.display = 'none';
  window.liqSweepResultsData = [];
  window.liqSweepWorstData = [];
  document.getElementById('wa-sweep-status').innerText = '';
  document.getElementById('wa-sweep-results-table').style.display = 'none';
  document.getElementById('wa-sweep-worst-table').style.display = 'none';
  document.getElementById('wa-sweep-worst-title').style.display = 'none';
  window.waSweepResultsData = [];
  window.waSweepWorstData = [];
}

document.getElementById('btn-ab-sig-sweep').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ab-sig-sweep');
  const statusEl = document.getElementById('ab-sig-sweep-status');
  const tables = {top: document.getElementById('ab-sig-sweep-results-table'), worst: document.getElementById('ab-sig-sweep-worst-table')};
  const titles = {top: document.getElementById('ab-sig-sweep-top-title'), worst: document.getElementById('ab-sig-sweep-worst-title')};
  const sweepSymbol = currentSymbol;
  const payload = {
    days: parseInt(document.getElementById('ab-sig-sweep-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('ab-sig-sweep-exclude-top-n').value) || 0,
    lookback_min: parseInt(document.getElementById('ab-sig-sweep-lb-min').value),
    lookback_max: parseInt(document.getElementById('ab-sig-sweep-lb-max').value),
    lookback_step: parseInt(document.getElementById('ab-sig-sweep-lb-step').value),
    fast_min: parseInt(document.getElementById('ab-sig-sweep-fast-min').value),
    fast_max: parseInt(document.getElementById('ab-sig-sweep-fast-max').value),
    fast_step: parseInt(document.getElementById('ab-sig-sweep-fast-step').value),
    slow_min: parseInt(document.getElementById('ab-sig-sweep-slow-min').value),
    slow_max: parseInt(document.getElementById('ab-sig-sweep-slow-max').value),
    slow_step: parseInt(document.getElementById('ab-sig-sweep-slow-step').value),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste alle Kombinationen...`;
  try {
    const res = await fetch(`/api/ab_signal_sweep?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      const tf = data.trend_filter_enabled ? `SuperTrend an (${data.trend_filter_resolution}, unverändert)` : 'SuperTrend aus';
      statusEl.innerText = `${data.combos_tested} gültige Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}), ${tf}, Ausstieg: ${data.exit_mode === 'plan' ? 'Plan (ATR-SL + TP1/2/3)' : 'Wechsel, SL ' + (data.sl_enabled ? '$' + data.sl_usd : 'aus')} - Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      window.abSigSweepResultsData = data.results || [];
      window.abSigSweepWorstData = data.worst_results || [];
      renderAbSigSweepResults();
      renderAbSigSweepWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.abSigSweepResultsData = [];
window.abSigSweepWorstData = [];
const abSigSweepRowHtml = (r) => `
  <tr>
    <td>${r.ab_lookback}</td>
    <td>${r.ab_fast_len}</td>
    <td>${r.ab_slow_len}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({ab_lookback: r.ab_lookback, ab_fast_len: r.ab_fast_len, ab_slow_len: r.ab_slow_len})}
  </tr>`;
const renderAbSigSweepResults = makeSortableTable('ab-sig-sweep-results-table', () => window.abSigSweepResultsData, abSigSweepRowHtml);
const renderAbSigSweepWorst = makeSortableTable('ab-sig-sweep-worst-table', () => window.abSigSweepWorstData, abSigSweepRowHtml);

document.getElementById('btn-er-sweep').addEventListener('click', async () => {
  const btn = document.getElementById('btn-er-sweep');
  const statusEl = document.getElementById('er-sweep-status');
  const tables = {top: document.getElementById('er-sweep-results-table'), worst: document.getElementById('er-sweep-worst-table')};
  const titles = {top: document.getElementById('er-sweep-top-title'), worst: document.getElementById('er-sweep-worst-title')};
  const sweepSymbol = currentSymbol;
  const payload = {
    days: parseInt(document.getElementById('er-sweep-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('er-sweep-exclude-top-n').value) || 0,
    ema_min: parseInt(document.getElementById('er-sweep-ema-min').value),
    ema_max: parseInt(document.getElementById('er-sweep-ema-max').value),
    ema_step: parseInt(document.getElementById('er-sweep-ema-step').value),
    rsi_min: parseInt(document.getElementById('er-sweep-rsi-min').value),
    rsi_max: parseInt(document.getElementById('er-sweep-rsi-max').value),
    rsi_step: parseInt(document.getElementById('er-sweep-rsi-step').value),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste alle Kombinationen...`;
  try {
    const res = await fetch(`/api/er_sweep?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}), Ausstieg: ${data.exit_mode === 'plan' ? 'Plan (SL + TP1/2/3)' : 'Wechsel'} - Ergebnisse mit weniger als ${data.min_reliable_trades} Trades sind unzuverlässig.`;
      window.erSweepResultsData = data.results || [];
      window.erSweepWorstData = data.worst_results || [];
      renderErSweepResults();
      renderErSweepWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.erSweepResultsData = [];
window.erSweepWorstData = [];
const erSweepRowHtml = (r) => `
  <tr>
    <td>${r.er_ema_len}</td>
    <td>${r.er_rsi_len}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({er_ema_len: r.er_ema_len, er_rsi_len: r.er_rsi_len})}
  </tr>`;
const renderErSweepResults = makeSortableTable('er-sweep-results-table', () => window.erSweepResultsData, erSweepRowHtml);
const renderErSweepWorst = makeSortableTable('er-sweep-worst-table', () => window.erSweepWorstData, erSweepRowHtml);

document.getElementById('btn-liq-sweep').addEventListener('click', async () => {
  const btn = document.getElementById('btn-liq-sweep');
  const statusEl = document.getElementById('liq-sweep-status');
  const tables = {top: document.getElementById('liq-sweep-results-table'), worst: document.getElementById('liq-sweep-worst-table')};
  const titles = {top: document.getElementById('liq-sweep-top-title'), worst: document.getElementById('liq-sweep-worst-title')};
  const sweepSymbol = currentSymbol;
  const payload = {
    days: parseInt(document.getElementById('liq-sweep-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('liq-sweep-exclude-top-n').value) || 0,
    entry_min: parseFloat(document.getElementById('liq-sweep-entry-min').value),
    entry_max: parseFloat(document.getElementById('liq-sweep-entry-max').value),
    entry_step: parseFloat(document.getElementById('liq-sweep-entry-step').value),
    levels_min: parseInt(document.getElementById('liq-sweep-levels-min').value),
    levels_max: parseInt(document.getElementById('liq-sweep-levels-max').value),
    levels_step: parseInt(document.getElementById('liq-sweep-levels-step').value),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste alle Kombinationen...`;
  try {
    const res = await fetch(`/api/liq_sweep?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}) - Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      window.liqSweepResultsData = data.results || [];
      window.liqSweepWorstData = data.worst_results || [];
      renderLiqSweepResults();
      renderLiqSweepWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.liqSweepResultsData = [];
window.liqSweepWorstData = [];
const liqSweepRowHtml = (r) => `
  <tr>
    <td>${r.liq_entry_threshold_pct}</td>
    <td>${r.liq_max_levels}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({liq_entry_threshold_pct: r.liq_entry_threshold_pct, liq_max_levels: r.liq_max_levels})}
  </tr>`;
const renderLiqSweepResults = makeSortableTable('liq-sweep-results-table', () => window.liqSweepResultsData, liqSweepRowHtml);
const renderLiqSweepWorst = makeSortableTable('liq-sweep-worst-table', () => window.liqSweepWorstData, liqSweepRowHtml);

window.dvMcResultsData = [];
window.dvMcWorstData = [];
const dvMcRowHtml = (r) => `
  <tr>
    <td>${r.dv_sens}</td>
    <td>${r.dv_sl_usd > 0 ? r.dv_sl_usd : '–'}</td>
    <td>${r.dv_tp_usd > 0 ? r.dv_tp_usd : '–'}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn(r.dv_sl_usd > 0 ? {dv_sens: r.dv_sens, dv_exit_mode: 'sltp', dv_sl_usd: r.dv_sl_usd, dv_tp_usd: r.dv_tp_usd} : {dv_sens: r.dv_sens, dv_exit_mode: 'reverse'})}
  </tr>`;
const renderDvMcResults = makeSortableTable('dv-mc-results-table', () => window.dvMcResultsData, dvMcRowHtml);
const renderDvMcWorst = makeSortableTable('dv-mc-worst-table', () => window.dvMcWorstData, dvMcRowHtml);

document.getElementById('btn-dv-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-dv-mc');
  const statusEl = document.getElementById('dv-mc-status');
  const tables = {top: document.getElementById('dv-mc-results-table'), worst: document.getElementById('dv-mc-worst-table')};
  const titles = {top: document.getElementById('dv-mc-top-title'), worst: document.getElementById('dv-mc-worst-title')};
  const sweepSymbol = currentSymbol;
  const num = (id) => parseFloat(document.getElementById(id).value);
  const payload = {
    days: parseInt(document.getElementById('dv-mc-days').value) || 30,
    runs: parseInt(document.getElementById('dv-mc-runs').value) || 300,
    seed: document.getElementById('dv-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('dv-mc-exclude-top-n').value) || 0,
    sens_min: num('dv-mc-sens-min'), sens_max: num('dv-mc-sens-max'),
    sl_min: num('dv-mc-sl-min'), sl_max: num('dv-mc-sl-max'),
    tp_min: num('dv-mc-tp-min'), tp_max: num('dv-mc-tp-max'),
    config: Object.assign(buildConfigPayload(), document.getElementById('dv-mc-exit-mode').value ? {dv_exit_mode: document.getElementById('dv-mc-exit-mode').value} : {}),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const res = await fetch(`/api/dv_mc?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}) - ${data.profitable_pct}% der Kombinationen im Plus, Median ${data.median_pnl_usd} $, bester ${data.best_pnl_usd} $, schlechtester ${data.worst_pnl_usd} $. Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      window.dvMcResultsData = data.results || [];
      window.dvMcWorstData = data.worst_results || [];
      renderDvMcResults();
      renderDvMcWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.zlMcResultsData = [];
window.zlMcWorstData = [];
const zlMcRowHtml = (r) => `
  <tr>
    <td>${r.zl_length}</td><td>${r.zl_mult}</td><td>${r.zl_wf_zone}</td><td>${r.zl_wf_bars}</td>
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td><td>${r.avg_bars_held}</td>
    ${applyBtn({zl_length: r.zl_length, zl_mult: r.zl_mult, zl_wf_on: true, zl_wf_zone: r.zl_wf_zone, zl_wf_bars: r.zl_wf_bars})}
  </tr>`;
const renderZlMcResults = makeSortableTable('zl-mc-results-table', () => window.zlMcResultsData, zlMcRowHtml);
const renderZlMcWorst = makeSortableTable('zl-mc-worst-table', () => window.zlMcWorstData, zlMcRowHtml);

function zlMergeMc(a, b) {
  const key = r => [r.zl_length, r.zl_mult, r.zl_wf_zone, r.zl_wf_bars].join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  const ok = r => r.trades >= (a.min_reliable_trades || 5) ? 1 : 0;
  a.results = merge(a.results, b.results, (p, q) => (ok(q) - ok(p)) || (q.total_pnl_usd - p.total_pnl_usd), 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  a.best_pnl_usd = Math.max(a.best_pnl_usd, b.best_pnl_usd); a.worst_pnl_usd = Math.min(a.worst_pnl_usd, b.worst_pnl_usd);
  return a;
}

document.getElementById('btn-zl-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-zl-mc');
  const statusEl = document.getElementById('zl-mc-status');
  const tables = {top: document.getElementById('zl-mc-results-table'), worst: document.getElementById('zl-mc-worst-table')};
  const titles = {top: document.getElementById('zl-mc-top-title'), worst: document.getElementById('zl-mc-worst-title')};
  const sweepSymbol = currentSymbol;
  const axis = (use, id) => document.getElementById(use).checked ? document.getElementById(id).value : '';
  // Zahlen-Achse: von / bis / Schritt. Haken weg -> null, dann nimmt der Server den Wert aus den Einstellungen.
  const rng = (use, id) => document.getElementById(use).checked ? {
    min: parseFloat(document.getElementById(id + '-min').value),
    max: parseFloat(document.getElementById(id + '-max').value),
    step: parseFloat(document.getElementById(id + '-step').value),
  } : null;
  const payload = {
    days: parseInt(document.getElementById('zl-mc-days').value) || 30,
    runs: parseInt(document.getElementById('zl-mc-runs').value) || 500,
    seed: document.getElementById('zl-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('zl-mc-exclude-top-n').value) || 0,
    lengths: rng('zl-mc-use-len', 'zl-mc-len'),
    mults: rng('zl-mc-use-mult', 'zl-mc-mult'),
    wf_zones: rng('zl-mc-use-wfz', 'zl-mc-wfz'),
    wf_bars: rng('zl-mc-use-wfb', 'zl-mc-wfb'),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = '⏳ Lade Kerzen und teste die Kombinationen...';
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('zl-mc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/zl_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : zlMergeMc(data, d);
    }
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet (Zeitebene ${data.resolution}, Längen ${data.lengths.join(', ')}, Faktoren ${data.mults.join(', ')}, WA-Zonen ${data.wf_zones.join(', ')}, WA-Kerzen ${data.wf_bars.join(', ')}) - ${data.profitable_pct}% im Plus, Median ${data.median_pnl_usd} $, bester ${data.best_pnl_usd} $, schlechtester ${data.worst_pnl_usd} $. Mindestens ${data.min_reliable_trades} Trades gelten als aussagekräftig.`;
      window.zlMcResultsData = data.results || [];
      window.zlMcWorstData = data.worst_results || [];
      renderZlMcResults();
      renderZlMcWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.saMcResultsData = [];
window.saMcWorstData = [];
const saMcRowHtml = (r) => `
  <tr>
    <td>${r.sa_start}</td><td>${r.sa_inc}</td><td>${r.sa_max}</td><td>${r.sa_ema_len}</td><td>${r.sa_exits}</td>
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td><td>${r.avg_bars_held}</td>
    ${applyBtn({sa_start: r.sa_start, sa_inc: r.sa_inc, sa_max: r.sa_max, sa_ema_len: r.sa_ema_len, sa_exit_on_flip: r.sa_exit_on_flip, sa_be_on: r.sa_be_on, sa_trail_on: r.sa_trail_on})}
  </tr>`;
const renderSaMcResults = makeSortableTable('sa-mc-results-table', () => window.saMcResultsData, saMcRowHtml);
const renderSaMcWorst = makeSortableTable('sa-mc-worst-table', () => window.saMcWorstData, saMcRowHtml);

function saMergeMc(a, b) {
  const key = r => [r.sa_start, r.sa_inc, r.sa_max, r.sa_ema_len, r.sa_exits].join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  const ok = r => r.trades >= (a.min_reliable_trades || 5) ? 1 : 0;
  a.results = merge(a.results, b.results, (p, q) => (ok(q) - ok(p)) || (q.total_pnl_usd - p.total_pnl_usd), 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  a.best_pnl_usd = Math.max(a.best_pnl_usd, b.best_pnl_usd); a.worst_pnl_usd = Math.min(a.worst_pnl_usd, b.worst_pnl_usd);
  return a;
}

document.getElementById('btn-sa-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-sa-mc');
  const statusEl = document.getElementById('sa-mc-status');
  const tables = {top: document.getElementById('sa-mc-results-table'), worst: document.getElementById('sa-mc-worst-table')};
  const titles = {top: document.getElementById('sa-mc-top-title'), worst: document.getElementById('sa-mc-worst-title')};
  const sweepSymbol = currentSymbol;
  const axis = (use, id) => document.getElementById(use).checked ? document.getElementById(id).value : '';
  // Zahlen-Achse: von / bis / Schritt. Haken weg -> null, dann nimmt der Server den Wert aus den Einstellungen.
  const rng = (use, id) => document.getElementById(use).checked ? {
    min: parseFloat(document.getElementById(id + '-min').value),
    max: parseFloat(document.getElementById(id + '-max').value),
    step: parseFloat(document.getElementById(id + '-step').value),
  } : null;
  const payload = {
    days: parseInt(document.getElementById('sa-mc-days').value) || 30,
    runs: parseInt(document.getElementById('sa-mc-runs').value) || 500,
    seed: document.getElementById('sa-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('sa-mc-exclude-top-n').value) || 0,
    starts: rng('sa-mc-use-start', 'sa-mc-start'),
    incs: rng('sa-mc-use-inc', 'sa-mc-inc'),
    maxs: rng('sa-mc-use-max', 'sa-mc-max'),
    emas: rng('sa-mc-use-ema', 'sa-mc-ema'),
    exits: (() => {
      const on = id => document.getElementById(id).checked;
      const l = [];
      if (on('sa-mc-ex-none')) l.push('none');
      if (on('sa-mc-ex-sar')) l.push('sar');
      if (on('sa-mc-ex-be')) l.push('be');
      if (on('sa-mc-ex-trail')) l.push('trail');
      if (on('sa-mc-ex-combo')) l.push('sar+be', 'sar+trail', 'be+trail', 'sar+be+trail');
      return l;
    })(),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = '⏳ Lade Kerzen und teste die Kombinationen...';
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('sa-mc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/sa_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : saMergeMc(data, d);
    }
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet (Zeitebene ${data.resolution}, SAR Start ${data.starts.join(', ')}, Schritt ${data.incs.join(', ')}, Maximum ${data.maxs.join(', ')}, EMA ${data.emas.join(', ')}, Ausstiege: ${(data.exits || []).join(' | ')}) · ${data.profitable_pct}% im Plus · Median ${data.median_pnl_usd} $ · bester ${data.best_pnl_usd} $`;
      window.saMcResultsData = data.results || [];
      window.saMcWorstData = data.worst_results || [];
      renderSaMcResults();
      renderSaMcWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.vcMcResultsData = [];
window.vcMcWorstData = [];
const vcMcRowHtml = (r) => `
  <tr>
    <td>${r.vc_resolution}</td>
    <td>${r.vc_ema_len}</td>
    <td>${r.vc_cross_min_pct}</td>
    <td>${r.vc_cross_confirm}</td>
    <td>${r.vc_adx_min > 0 ? r.vc_adx_min : '–'}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({vc_resolution: r.vc_resolution, vc_ema_len: r.vc_ema_len, vc_cross_min_pct: r.vc_cross_min_pct, vc_cross_confirm: r.vc_cross_confirm, vc_adx_min: r.vc_adx_min})}
  </tr>`;
const renderVcMcResults = makeSortableTable('vc-mc-results-table', () => window.vcMcResultsData, vcMcRowHtml);
const renderVcMcWorst = makeSortableTable('vc-mc-worst-table', () => window.vcMcWorstData, vcMcRowHtml);

function vcMergeMc(a, b) {
  const key = r => [r.vc_resolution, r.vc_ema_len, r.vc_cross_min_pct, r.vc_cross_confirm, r.vc_adx_min].join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  const ok = r => r.trades >= (a.min_reliable_trades || 5) ? 1 : 0;
  a.results = merge(a.results, b.results, (p, q) => (ok(q) - ok(p)) || (q.total_pnl_usd - p.total_pnl_usd), 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  a.best_pnl_usd = Math.max(a.best_pnl_usd, b.best_pnl_usd); a.worst_pnl_usd = Math.min(a.worst_pnl_usd, b.worst_pnl_usd);
  return a;
}

document.getElementById('btn-vc-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-vc-mc');
  const statusEl = document.getElementById('vc-mc-status');
  const tables = {top: document.getElementById('vc-mc-results-table'), worst: document.getElementById('vc-mc-worst-table')};
  const titles = {top: document.getElementById('vc-mc-top-title'), worst: document.getElementById('vc-mc-worst-title')};
  const sweepSymbol = currentSymbol;
  const axis = (use, id) => document.getElementById(use).checked ? document.getElementById(id).value : '';
  const payload = {
    days: parseInt(document.getElementById('vc-mc-days').value) || 30,
    runs: parseInt(document.getElementById('vc-mc-runs').value) || 500,
    seed: document.getElementById('vc-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('vc-mc-exclude-top-n').value) || 0,
    resolutions: axis('vc-mc-use-res', 'vc-mc-res'),
    ema_lens: axis('vc-mc-use-ema', 'vc-mc-ema'),
    min_pcts: axis('vc-mc-use-minpct', 'vc-mc-minpct'),
    confirms: axis('vc-mc-use-confirm', 'vc-mc-confirm'),
    adx_mins: axis('vc-mc-use-adx', 'vc-mc-adx'),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = '⏳ Lade Kerzen und teste die Kombinationen...';
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('vc-mc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/vc_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : vcMergeMc(data, d);
    }
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      const skip = (data.skipped_resolutions || []).length ? ` (ohne genug Kerzen, übersprungen: ${data.skipped_resolutions.join(', ')})` : '';
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet (Zeitebenen ${data.resolutions.join(', ')}${skip}, EMA ${data.ema_lens.join(', ')}, Abstand ${data.min_pcts.join(', ')} %, Bestätigung ${data.confirms.join(', ')}, ADX ${data.adx_mins.join(', ')}) - ${data.profitable_pct}% im Plus, Median ${data.median_pnl_usd} $, bester ${data.best_pnl_usd} $, schlechtester ${data.worst_pnl_usd} $. Mindestens ${data.min_reliable_trades} Trades gelten als aussagekräftig.`;
      window.vcMcResultsData = data.results || [];
      window.vcMcWorstData = data.worst_results || [];
      renderVcMcResults();
      renderVcMcWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.gqMcResultsData = [];
window.gqMcWorstData = [];
const gqMcRowHtml = (r) => `
  <tr>
    <td>${r.gq_htf_resolution}</td>
    <td>${r.gq_resolution}</td>
    <td>${r.gq_sl_mult > 0 ? r.gq_sl_mult : '–'}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn(r.gq_sl_mult > 0 ? {gq_htf_resolution: r.gq_htf_resolution, gq_resolution: r.gq_resolution, gq_exit_mode: 'bands', gq_sl_mult: r.gq_sl_mult} : {gq_htf_resolution: r.gq_htf_resolution, gq_resolution: r.gq_resolution, gq_exit_mode: 'signal'})}
  </tr>`;
const renderGqMcResults = makeSortableTable('gq-mc-results-table', () => window.gqMcResultsData, gqMcRowHtml);
const renderGqMcWorst = makeSortableTable('gq-mc-worst-table', () => window.gqMcWorstData, gqMcRowHtml);

function gqMergeMc(a, b) {
  const key = r => [r.gq_htf_resolution, r.gq_resolution, r.gq_sl_mult].join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  const ok = r => r.trades >= (a.min_reliable_trades || 5) ? 1 : 0;
  a.results = merge(a.results, b.results, (p, q) => (ok(q) - ok(p)) || (q.total_pnl_usd - p.total_pnl_usd), 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  a.best_pnl_usd = Math.max(a.best_pnl_usd, b.best_pnl_usd); a.worst_pnl_usd = Math.min(a.worst_pnl_usd, b.worst_pnl_usd);
  return a;
}
document.getElementById('btn-gq-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-gq-mc');
  const statusEl = document.getElementById('gq-mc-status');
  const tables = {top: document.getElementById('gq-mc-results-table'), worst: document.getElementById('gq-mc-worst-table')};
  const titles = {top: document.getElementById('gq-mc-top-title'), worst: document.getElementById('gq-mc-worst-title')};
  const sweepSymbol = currentSymbol;
  const num = (id) => parseFloat(document.getElementById(id).value);
  const payload = {
    days: parseInt(document.getElementById('gq-mc-days').value) || 30,
    resolutions: document.getElementById('gq-mc-res').value,
    htf_resolutions: document.getElementById('gq-mc-htf').value,
    runs: parseInt(document.getElementById('gq-mc-runs').value) || 500,
    seed: document.getElementById('gq-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('gq-mc-exclude-top-n').value) || 0,
    mult_min: num('gq-mc-mult-min'), mult_max: num('gq-mc-mult-max'), mult_step: num('gq-mc-mult-step'),
    config: Object.assign(buildConfigPayload(), document.getElementById('gq-mc-exit-mode').value ? {gq_exit_mode: document.getElementById('gq-mc-exit-mode').value} : {}),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste die Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('gq-mc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gq_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : gqMergeMc(data, d);
    }
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      const skip = ((data.skipped_resolutions || []).length ? ` (Basis ohne genug Kerzen, übersprungen: ${data.skipped_resolutions.join(', ')})` : '')
        + ((data.skipped_htf || []).length ? ` (Referenz ohne Kerzen, übersprungen: ${data.skipped_htf.join(', ')})` : '');
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet (Referenz ${data.htf_resolutions.join(', ')}, Basis ${data.resolutions.join(', ')}${skip}, Ausstieg: ${data.exit_mode === 'signal' ? 'Signal zu Signal' : 'ATR-Bänder'}) - ${data.profitable_pct}% im Plus, Median ${data.median_pnl_usd} $, bester ${data.best_pnl_usd} $, schlechtester ${data.worst_pnl_usd} $. Mindestens ${data.min_reliable_trades} Trades gelten als aussagekräftig.`;
      window.gqMcResultsData = data.results || [];
      window.gqMcWorstData = data.worst_results || [];
      renderGqMcResults();
      renderGqMcWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const WD_MC_PARAMS = [["n1", "wd_n1", "Kanal-Länge n1"], ["n2", "wd_n2", "Durchschnitt-Länge n2"], ["sig", "wd_sig_len", "Signallinie-Glättung"], ["scale", "wd_wave_scale", "Wellen-Skalierung"], ["pl", "wd_pivot_left", "Pivot links"], ["pr", "wd_pivot_right", "Pivot rechts"], ["minr", "wd_min_range", "Min. Abstand der Pivots"], ["maxr", "wd_max_range", "Max. Abstand der Pivots"], ["os", "wd_div_os", "Bullisch ab Welle ≤"], ["ob", "wd_div_ob", "Bärisch ab Welle ≥"], ["exit_zone", "wd_exit_zone", "Ausstiegs-Zone"], ["cross_zone", "wd_cross_zone", "Cross-Zone (Einstieg)"], ["max_entries", "wd_max_entries", "Max. Einstiege"], ["add_dist_pct", "wd_add_dist_pct", "Mindestabstand Nachkauf %"], ["sl_usd", "wd_sl_usd", "Stop-Loss $"], ["tp_usd", "wd_tp_usd", "Take-Profit $"], ["tp1_usd", "wd_tp1_usd", "TP1 $"], ["tp2_usd", "wd_tp2_usd", "TP2 $"], ["tp3_usd", "wd_tp3_usd", "TP3 $"], ["tp1_pct", "wd_tp1_pct", "TP1 %"], ["tp2_pct", "wd_tp2_pct", "TP2 %"]];
window.wdMcData = {lowdd: [], robust: [], top: [], worst: []};
window.wdMcVaried = [];
const wdMcHead = (withRatio) => WD_MC_PARAMS.filter(p => window.wdMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const wdMcRowHtml = (r) => {
  const vk = WD_MC_PARAMS.filter(p => window.wdMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const wdMcKinds = ['lowdd', 'robust', 'top', 'worst'];
function wdMergeMc(a, b) {
  const vk = (b.varied || a.varied || []);
  const key = r => vk.map(k => r[k]).join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  a.lowdd_results = merge(a.lowdd_results, b.lowdd_results, (p, q) => q.pnl_dd_ratio - p.pnl_dd_ratio, 30);
  a.robust_results = merge(a.robust_results, b.robust_results, (p, q) => q.pnl_test - p.pnl_test, 30);
  a.results = merge(a.results, b.results, (p, q) => q.total_pnl_usd - p.total_pnl_usd, 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.robust_count += b.robust_count; a.lowdd_count += b.lowdd_count;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  return a;
}
document.getElementById('btn-wd-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-wd-mc');
  const statusEl = document.getElementById('wdmc-status');
  const baseEl = document.getElementById('wdmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  WD_MC_PARAMS.forEach(p => {
    if (document.getElementById(`wdmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`wdmc-min-${p[0]}`).value), parseFloat(document.getElementById(`wdmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    vary, days: parseInt(document.getElementById('wdmc-days').value) || 60,
    runs: parseInt(document.getElementById('wdmc-runs').value) || 200,
    seed: document.getElementById('wdmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('wdmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('wdmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  wdMcKinds.forEach(k => { document.getElementById(`wdmc-${k}-table`).style.display = 'none'; document.getElementById(`wdmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('wdmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/wd_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.wdMcVaried = data.varied || [];
      window.wdMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      wdMcKinds.forEach(k => {
        document.querySelector(`#wdmc-${k}-table thead`).innerHTML = `<tr>${wdMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`wdmc-${k}-table`, () => window.wdMcData[k], wdMcRowHtml)();
        if (window.wdMcData[k].length) {
          document.getElementById(`wdmc-${k}-table`).style.display = '';
          document.getElementById(`wdmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const AR_MC_PARAMS = [["atr", "ar_atr_len", "ATR-Länge"], ["center", "ar_center_inf", "Range-Center"], ["terr", "ar_territory_inf", "New-Territory"], ["shock", "ar_shock", "Max. Impact"], ["drive", "ar_drive_len", "Migration-Glättung"], ["persist", "ar_persist_len", "Persistence"], ["min_mig", "ar_min_migration", "Meaningful Migration"], ["persist_inf", "ar_persist_inf", "Persistence-Einfluss"], ["thr", "ar_reversal_thr", "Wechsel-Schwelle"], ["overlap", "ar_overlap_len", "Overlap-Länge"], ["prot", "ar_overlap_prot", "Overlap-Schutz"], ["be_usd", "ar_be_trigger_usd", "Break-Even ab $"], ["trail_start", "ar_trail_start_usd", "Trail-Start $"], ["trail_usd", "ar_trail_usd", "Trail-Abstand $"], ["sl_usd", "ar_sl_usd", "Stop-Loss $"], ["tp_usd", "ar_tp_usd", "Take-Profit $"], ["tp1_usd", "ar_tp1_usd", "TP1 $"], ["tp2_usd", "ar_tp2_usd", "TP2 $"], ["tp3_usd", "ar_tp3_usd", "TP3 $"], ["tp1_pct", "ar_tp1_pct", "TP1 %"], ["tp2_pct", "ar_tp2_pct", "TP2 %"]];
window.arMcData = {lowdd: [], robust: [], top: [], worst: []};
window.arMcVaried = [];
const arMcHead = (withRatio) => AR_MC_PARAMS.filter(p => window.arMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const arMcRowHtml = (r) => {
  const vk = AR_MC_PARAMS.filter(p => window.arMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const arMcKinds = ['lowdd', 'robust', 'top', 'worst'];
function wdMergeMc(a, b) {
  const vk = (b.varied || a.varied || []);
  const key = r => vk.map(k => r[k]).join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  a.lowdd_results = merge(a.lowdd_results, b.lowdd_results, (p, q) => q.pnl_dd_ratio - p.pnl_dd_ratio, 30);
  a.robust_results = merge(a.robust_results, b.robust_results, (p, q) => q.pnl_test - p.pnl_test, 30);
  a.results = merge(a.results, b.results, (p, q) => q.total_pnl_usd - p.total_pnl_usd, 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.robust_count += b.robust_count; a.lowdd_count += b.lowdd_count;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  return a;
}
document.getElementById('btn-ar-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ar-mc');
  const statusEl = document.getElementById('armc-status');
  const baseEl = document.getElementById('armc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  AR_MC_PARAMS.forEach(p => {
    if (document.getElementById(`armc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`armc-min-${p[0]}`).value), parseFloat(document.getElementById(`armc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    vary, days: parseInt(document.getElementById('armc-days').value) || 60,
    runs: parseInt(document.getElementById('armc-runs').value) || 200,
    seed: document.getElementById('armc-seed').value,
    exclude_top_n: parseInt(document.getElementById('armc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('armc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  arMcKinds.forEach(k => { document.getElementById(`armc-${k}-table`).style.display = 'none'; document.getElementById(`armc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('armc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/ar_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.arMcVaried = data.varied || [];
      window.arMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      arMcKinds.forEach(k => {
        document.querySelector(`#armc-${k}-table thead`).innerHTML = `<tr>${arMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`armc-${k}-table`, () => window.arMcData[k], arMcRowHtml)();
        if (window.arMcData[k].length) {
          document.getElementById(`armc-${k}-table`).style.display = '';
          document.getElementById(`armc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const GB_MC_PARAMS = [["ema", "gb_ema_len", "EMA-Länge"], ["width", "gb_width", "Blockbreite"], ["sl_usd", "gb_sl_usd", "Stop-Loss $"], ["sl_line_buf", "gb_sl_line_buf_usd", "SL-Abstand $"], ["be_usd", "gb_be_trigger_usd", "Break-Even ab $"], ["be_plus", "gb_be_plus_usd", "BE-Aufschlag $"], ["tp_usd", "gb_tp_usd", "Take-Profit $"], ["tp1_usd", "gb_tp1_usd", "TP1 $"], ["tp2_usd", "gb_tp2_usd", "TP2 $"], ["tp3_usd", "gb_tp3_usd", "TP3 $"], ["tp1_pct", "gb_tp1_pct", "TP1 %"], ["tp2_pct", "gb_tp2_pct", "TP2 %"]];
window.gbMcData = {lowdd: [], robust: [], top: [], worst: []};
window.gbMcVaried = [];
const gbMcHead = (withRatio) => GB_MC_PARAMS.filter(p => window.gbMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const gbMcRowHtml = (r) => {
  const vk = GB_MC_PARAMS.filter(p => window.gbMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const gbMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-gb-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-gb-mc');
  const statusEl = document.getElementById('gbmc-status');
  const baseEl = document.getElementById('gbmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  GB_MC_PARAMS.forEach(p => {
    if (document.getElementById(`gbmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`gbmc-min-${p[0]}`).value), parseFloat(document.getElementById(`gbmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    vary, days: parseInt(document.getElementById('gbmc-days').value) || 60,
    runs: parseInt(document.getElementById('gbmc-runs').value) || 200,
    seed: document.getElementById('gbmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('gbmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('gbmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  gbMcKinds.forEach(k => { document.getElementById(`gbmc-${k}-table`).style.display = 'none'; document.getElementById(`gbmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('gbmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.gbMcVaried = data.varied || [];
      window.gbMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      gbMcKinds.forEach(k => {
        document.querySelector(`#gbmc-${k}-table thead`).innerHTML = `<tr>${gbMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`gbmc-${k}-table`, () => window.gbMcData[k], gbMcRowHtml)();
        if (window.gbMcData[k].length) {
          document.getElementById(`gbmc-${k}-table`).style.display = '';
          document.getElementById(`gbmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const gbTfRowHtml = (r) => `<tr${r.current ? ' style="outline:1px solid #1fcf6e;"' : ''}>
    <td>${r.resolution}${r.current ? ' (aktuell)' : ''}</td><td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td><td>${r.pnl_dd_ratio === null || r.pnl_dd_ratio === undefined ? '-' : r.pnl_dd_ratio}</td>
    <td>${r.robust ? '✅' : '–'}</td>
    ${applyBtn({gb_resolution: r.resolution})}
  </tr>`;
window.gbTfData = [];
const gbTfRender = makeSortableTable('gbtf-table', () => window.gbTfData, gbTfRowHtml);
document.getElementById('gbtf-all').addEventListener('click', () => document.querySelectorAll('.gbtf-on').forEach(e => { e.checked = true; }));
document.getElementById('gbtf-none').addEventListener('click', () => document.querySelectorAll('.gbtf-on').forEach(e => { e.checked = false; }));
document.getElementById('btn-gb-tf-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-gb-tf-mc');
  const statusEl = document.getElementById('gbtf-status');
  const tableEl = document.getElementById('gbtf-table');
  const sweepSymbol = currentSymbol;
  const resolutions = Array.from(document.querySelectorAll('.gbtf-on')).filter(e => e.checked).map(e => e.value);
  if (!resolutions.length) { statusEl.innerText = '❌ Bitte mindestens eine Zeiteinheit anhaken.'; return; }
  const payload = {
    mode: 'tf', resolutions, days: parseInt(document.getElementById('gbtf-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('gbtf-exclude-top-n').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tableEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade 1m-Kerzen und teste ${resolutions.length} Zeiteinheiten...`;
  try {
    const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const d = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (d.error) {
      statusEl.innerText = `❌ ${d.error}`;
    } else {
      statusEl.innerText = `${d.tested} von ${d.requested} Zeiteinheiten getestet (${d.days_loaded} Tage geladen, getestet wird das Fenster der letzten ${d.window_days} Tage - der Rest ist Einlaufzeit; Test = letzte ${d.test_fraction_pct}%, ${d.robust_count} robust). ${d.note || ''}`;
      window.gbTfData = d.results || [];
      gbTfRender();
      if (window.gbTfData.length) tableEl.style.display = '';
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const EA_MC_PARAMS = [["ema", "ea_ema_len", "EMA-Länge"], ["lookback", "ea_lookback", "Winkel über Kerzen"], ["factor", "ea_factor", "Skalierung"], ["deg", "ea_entry_deg", "Schwelle °"], ["sl_usd", "ea_sl_usd", "Stop-Loss $"], ["be_usd", "ea_be_trigger_usd", "Break-Even ab $"], ["tp_usd", "ea_tp_usd", "Take-Profit $"], ["tp1_usd", "ea_tp1_usd", "TP1 $"], ["tp2_usd", "ea_tp2_usd", "TP2 $"], ["tp3_usd", "ea_tp3_usd", "TP3 $"], ["tp1_pct", "ea_tp1_pct", "TP1 %"], ["tp2_pct", "ea_tp2_pct", "TP2 %"]];
window.eaMcData = {lowdd: [], robust: [], top: [], worst: []};
window.eaMcVaried = [];
const eaMcHead = (withRatio) => EA_MC_PARAMS.filter(p => window.eaMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const eaMcRowHtml = (r) => {
  const vk = EA_MC_PARAMS.filter(p => window.eaMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const eaMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-ea-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ea-mc');
  const statusEl = document.getElementById('eamc-status');
  const baseEl = document.getElementById('eamc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  EA_MC_PARAMS.forEach(p => {
    if (document.getElementById(`eamc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`eamc-min-${p[0]}`).value), parseFloat(document.getElementById(`eamc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    strategy: 'ea', vary, days: parseInt(document.getElementById('eamc-days').value) || 60,
    runs: parseInt(document.getElementById('eamc-runs').value) || 200,
    seed: document.getElementById('eamc-seed').value,
    exclude_top_n: parseInt(document.getElementById('eamc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('eamc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  eaMcKinds.forEach(k => { document.getElementById(`eamc-${k}-table`).style.display = 'none'; document.getElementById(`eamc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('eamc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.eaMcVaried = data.varied || [];
      window.eaMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      eaMcKinds.forEach(k => {
        document.querySelector(`#eamc-${k}-table thead`).innerHTML = `<tr>${eaMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`eamc-${k}-table`, () => window.eaMcData[k], eaMcRowHtml)();
        if (window.eaMcData[k].length) {
          document.getElementById(`eamc-${k}-table`).style.display = '';
          document.getElementById(`eamc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const eaTfRowHtml = (r) => `<tr${r.current ? ' style="outline:1px solid #1fcf6e;"' : ''}>
    <td>${r.resolution}${r.current ? ' (aktuell)' : ''}</td><td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td><td>${r.pnl_dd_ratio === null || r.pnl_dd_ratio === undefined ? '-' : r.pnl_dd_ratio}</td>
    <td>${r.robust ? '✅' : '–'}</td>
    ${applyBtn({ea_resolution: r.resolution})}
  </tr>`;
window.eaTfData = [];
const eaTfRender = makeSortableTable('eatf-table', () => window.eaTfData, eaTfRowHtml);
document.getElementById('eatf-all').addEventListener('click', () => document.querySelectorAll('.eatf-on').forEach(e => { e.checked = true; }));
document.getElementById('eatf-none').addEventListener('click', () => document.querySelectorAll('.eatf-on').forEach(e => { e.checked = false; }));
document.getElementById('btn-ea-tf-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ea-tf-mc');
  const statusEl = document.getElementById('eatf-status');
  const tableEl = document.getElementById('eatf-table');
  const sweepSymbol = currentSymbol;
  const resolutions = Array.from(document.querySelectorAll('.eatf-on')).filter(e => e.checked).map(e => e.value);
  if (!resolutions.length) { statusEl.innerText = '❌ Bitte mindestens eine Zeiteinheit anhaken.'; return; }
  const payload = {
    strategy: 'ea', mode: 'tf', resolutions, days: parseInt(document.getElementById('eatf-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('eatf-exclude-top-n').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tableEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade 1m-Kerzen und teste ${resolutions.length} Zeiteinheiten...`;
  try {
    const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const d = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (d.error) {
      statusEl.innerText = `❌ ${d.error}`;
    } else {
      statusEl.innerText = `${d.tested} von ${d.requested} Zeiteinheiten getestet (${d.days_loaded} Tage geladen, getestet wird das Fenster der letzten ${d.window_days} Tage - der Rest ist Einlaufzeit; Test = letzte ${d.test_fraction_pct}%, ${d.robust_count} robust). ${d.note || ''}`;
      window.eaTfData = d.results || [];
      eaTfRender();
      if (window.eaTfData.length) tableEl.style.display = '';
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const PH_MC_PARAMS = [["rsi", "ph_rsi_len", "RSI-Länge"], ["low", "ph_lvl_low", "Unteres Level"], ["high", "ph_lvl_high", "Oberes Level"], ["pl", "ph_piv_left", "Pivot links"], ["pr", "ph_piv_right", "Pivot rechts"], ["gap", "ph_max_gap", "Max. Abstand"], ["wait", "ph_max_wait", "Max. Warten"], ["big", "ph_big_pt", "Großer Punkt"], ["sl_usd", "ph_sl_usd", "Stop-Loss $"], ["tp_usd", "ph_tp_usd", "Take-Profit $"], ["be_usd", "ph_be_usd", "Break-Even ab $"], ["tp1_usd", "ph_tp1_usd", "TP1 $"], ["tp2_usd", "ph_tp2_usd", "TP2 $"], ["tp3_usd", "ph_tp3_usd", "TP3 $"]];
window.phMcData = {lowdd: [], robust: [], top: [], worst: []};
window.phMcVaried = [];
const phMcHead = (withRatio) => PH_MC_PARAMS.filter(p => window.phMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const phMcRowHtml = (r) => {
  const vk = PH_MC_PARAMS.filter(p => window.phMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const phMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-ph-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ph-mc');
  const statusEl = document.getElementById('phmc-status');
  const baseEl = document.getElementById('phmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  PH_MC_PARAMS.forEach(p => {
    if (document.getElementById(`phmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`phmc-min-${p[0]}`).value), parseFloat(document.getElementById(`phmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    strategy: 'ph', vary, days: parseInt(document.getElementById('phmc-days').value) || 60,
    runs: parseInt(document.getElementById('phmc-runs').value) || 200,
    seed: document.getElementById('phmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('phmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('phmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  phMcKinds.forEach(k => { document.getElementById(`phmc-${k}-table`).style.display = 'none'; document.getElementById(`phmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('phmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.phMcVaried = data.varied || [];
      window.phMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      phMcKinds.forEach(k => {
        document.querySelector(`#phmc-${k}-table thead`).innerHTML = `<tr>${phMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`phmc-${k}-table`, () => window.phMcData[k], phMcRowHtml)();
        if (window.phMcData[k].length) {
          document.getElementById(`phmc-${k}-table`).style.display = '';
          document.getElementById(`phmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const phTfRowHtml = (r) => `<tr${r.current ? ' style="outline:1px solid #1fcf6e;"' : ''}>
    <td>${r.resolution}${r.current ? ' (aktuell)' : ''}</td><td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td><td>${r.pnl_dd_ratio === null || r.pnl_dd_ratio === undefined ? '-' : r.pnl_dd_ratio}</td>
    <td>${r.robust ? '✅' : '–'}</td>
    ${applyBtn({ph_resolution: r.resolution})}
  </tr>`;
window.phTfData = [];
const phTfRender = makeSortableTable('phtf-table', () => window.phTfData, phTfRowHtml);
document.getElementById('phtf-all').addEventListener('click', () => document.querySelectorAll('.phtf-on').forEach(e => { e.checked = true; }));
document.getElementById('phtf-none').addEventListener('click', () => document.querySelectorAll('.phtf-on').forEach(e => { e.checked = false; }));
document.getElementById('btn-ph-tf-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ph-tf-mc');
  const statusEl = document.getElementById('phtf-status');
  const tableEl = document.getElementById('phtf-table');
  const sweepSymbol = currentSymbol;
  const resolutions = Array.from(document.querySelectorAll('.phtf-on')).filter(e => e.checked).map(e => e.value);
  if (!resolutions.length) { statusEl.innerText = '❌ Bitte mindestens eine Zeiteinheit anhaken.'; return; }
  const payload = {
    strategy: 'ph', mode: 'tf', resolutions, days: parseInt(document.getElementById('phtf-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('phtf-exclude-top-n').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tableEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade 1m-Kerzen und teste ${resolutions.length} Zeiteinheiten...`;
  try {
    const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const d = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (d.error) {
      statusEl.innerText = `❌ ${d.error}`;
    } else {
      statusEl.innerText = `${d.tested} von ${d.requested} Zeiteinheiten getestet (${d.days_loaded} Tage geladen, getestet wird das Fenster der letzten ${d.window_days} Tage - der Rest ist Einlaufzeit; Test = letzte ${d.test_fraction_pct}%, ${d.robust_count} robust). ${d.note || ''}`;
      window.phTfData = d.results || [];
      phTfRender();
      if (window.phTfData.length) tableEl.style.display = '';
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const ET_MC_PARAMS = [["fast", "et_fast", "Schnelle EMA"], ["slow", "et_slow", "Langsame EMA"], ["tp1_usd", "et_tp1_usd", "TP1 $"], ["tp1_pct", "et_tp1_pct", "TP1 Teilverkauf %"], ["be_plus", "et_be_plus_usd", "SL nach TP1: Aufschlag $"], ["sl_usd", "et_sl_usd", "Fester SL $"], ["cross_buf", "et_cross_buf", "Puffer % (in der Kerze)"], ["exit_fast", "et_exit_fast", "Ausstiegs-EMA schnell"], ["exit_slow", "et_exit_slow", "Ausstiegs-EMA langsam"], ["pre_gap", "et_pre_gap", "Vor-Kreuz: Abstand %"], ["pre_speed", "et_pre_speed", "Vor-Kreuz: Annäherung %"]];
window.etMcData = {lowdd: [], robust: [], top: [], worst: []};
window.etMcVaried = [];
const etMcHead = (withRatio) => ET_MC_PARAMS.filter(p => window.etMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const etMcRowHtml = (r) => {
  const vk = ET_MC_PARAMS.filter(p => window.etMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const etMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-et-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-et-mc');
  const statusEl = document.getElementById('etmc-status');
  const baseEl = document.getElementById('etmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  ET_MC_PARAMS.forEach(p => {
    if (document.getElementById(`etmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`etmc-min-${p[0]}`).value), parseFloat(document.getElementById(`etmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    strategy: 'et', vary, days: parseInt(document.getElementById('etmc-days').value) || 60,
    runs: parseInt(document.getElementById('etmc-runs').value) || 200,
    seed: document.getElementById('etmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('etmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('etmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  etMcKinds.forEach(k => { document.getElementById(`etmc-${k}-table`).style.display = 'none'; document.getElementById(`etmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('etmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.etMcVaried = data.varied || [];
      window.etMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      etMcKinds.forEach(k => {
        document.querySelector(`#etmc-${k}-table thead`).innerHTML = `<tr>${etMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`etmc-${k}-table`, () => window.etMcData[k], etMcRowHtml)();
        if (window.etMcData[k].length) {
          document.getElementById(`etmc-${k}-table`).style.display = '';
          document.getElementById(`etmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const etTfRowHtml = (r) => `<tr${r.current ? ' style="outline:1px solid #1fcf6e;"' : ''}>
    <td>${r.resolution}${r.current ? ' (aktuell)' : ''}</td><td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td><td>${r.pnl_dd_ratio === null || r.pnl_dd_ratio === undefined ? '-' : r.pnl_dd_ratio}</td>
    <td>${r.robust ? '✅' : '–'}</td>
    ${applyBtn({et_resolution: r.resolution})}
  </tr>`;
window.etTfData = [];
const etTfRender = makeSortableTable('ettf-table', () => window.etTfData, etTfRowHtml);
document.getElementById('ettf-all').addEventListener('click', () => document.querySelectorAll('.ettf-on').forEach(e => { e.checked = true; }));
document.getElementById('ettf-none').addEventListener('click', () => document.querySelectorAll('.ettf-on').forEach(e => { e.checked = false; }));
document.getElementById('btn-et-tf-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-et-tf-mc');
  const statusEl = document.getElementById('ettf-status');
  const tableEl = document.getElementById('ettf-table');
  const sweepSymbol = currentSymbol;
  const resolutions = Array.from(document.querySelectorAll('.ettf-on')).filter(e => e.checked).map(e => e.value);
  if (!resolutions.length) { statusEl.innerText = '❌ Bitte mindestens eine Zeiteinheit anhaken.'; return; }
  const payload = {
    strategy: 'et', mode: 'tf', resolutions, days: parseInt(document.getElementById('ettf-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('ettf-exclude-top-n').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tableEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade 1m-Kerzen und teste ${resolutions.length} Zeiteinheiten...`;
  try {
    const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const d = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (d.error) {
      statusEl.innerText = `❌ ${d.error}`;
    } else {
      statusEl.innerText = `${d.tested} von ${d.requested} Zeiteinheiten getestet (${d.days_loaded} Tage geladen, getestet wird das Fenster der letzten ${d.window_days} Tage - der Rest ist Einlaufzeit; Test = letzte ${d.test_fraction_pct}%, ${d.robust_count} robust). ${d.note || ''}`;
      window.etTfData = d.results || [];
      etTfRender();
      if (window.etTfData.length) tableEl.style.display = '';
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});
const TM_MC_PARAMS = [["len", "tm_len", "TMO Länge"], ["calc", "tm_calc", "Calc Length"], ["smooth", "tm_smooth", "Smooth Length"], ["ob", "tm_ob", "OB-Schwelle"], ["os", "tm_os", "OS-Schwelle (Betrag)"], ["be_usd", "tm_be_usd", "SL auf Einstieg ab $"], ["sl_usd", "tm_sl_usd", "Fester SL $"], ["max_entries", "tm_max_entries", "Max. Einstiege"]];
window.tmMcData = {lowdd: [], robust: [], top: [], worst: []};
window.tmMcVaried = [];
const tmMcHead = (withRatio) => TM_MC_PARAMS.filter(p => window.tmMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const tmMcRowHtml = (r) => {
  const vk = TM_MC_PARAMS.filter(p => window.tmMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const tmMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-tm-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-tm-mc');
  const statusEl = document.getElementById('tmmc-status');
  const baseEl = document.getElementById('tmmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  TM_MC_PARAMS.forEach(p => {
    if (document.getElementById(`tmmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`tmmc-min-${p[0]}`).value), parseFloat(document.getElementById(`tmmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    strategy: 'tm', vary, days: parseInt(document.getElementById('tmmc-days').value) || 60,
    runs: parseInt(document.getElementById('tmmc-runs').value) || 200,
    seed: document.getElementById('tmmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('tmmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('tmmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tmMcKinds.forEach(k => { document.getElementById(`tmmc-${k}-table`).style.display = 'none'; document.getElementById(`tmmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('tmmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.tmMcVaried = data.varied || [];
      window.tmMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      tmMcKinds.forEach(k => {
        document.querySelector(`#tmmc-${k}-table thead`).innerHTML = `<tr>${tmMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`tmmc-${k}-table`, () => window.tmMcData[k], tmMcRowHtml)();
        if (window.tmMcData[k].length) {
          document.getElementById(`tmmc-${k}-table`).style.display = '';
          document.getElementById(`tmmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const tmTfRowHtml = (r) => `<tr${r.current ? ' style="outline:1px solid #1fcf6e;"' : ''}>
    <td>${r.resolution}${r.current ? ' (aktuell)' : ''}</td><td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td><td>${r.pnl_dd_ratio === null || r.pnl_dd_ratio === undefined ? '-' : r.pnl_dd_ratio}</td>
    <td>${r.robust ? '✅' : '–'}</td>
    ${applyBtn({tm_resolution: r.resolution})}
  </tr>`;
window.tmTfData = [];
const tmTfRender = makeSortableTable('tmtf-table', () => window.tmTfData, tmTfRowHtml);
document.getElementById('tmtf-all').addEventListener('click', () => document.querySelectorAll('.tmtf-on').forEach(e => { e.checked = true; }));
document.getElementById('tmtf-none').addEventListener('click', () => document.querySelectorAll('.tmtf-on').forEach(e => { e.checked = false; }));
document.getElementById('btn-tm-tf-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-tm-tf-mc');
  const statusEl = document.getElementById('tmtf-status');
  const tableEl = document.getElementById('tmtf-table');
  const sweepSymbol = currentSymbol;
  const resolutions = Array.from(document.querySelectorAll('.tmtf-on')).filter(e => e.checked).map(e => e.value);
  if (!resolutions.length) { statusEl.innerText = '❌ Bitte mindestens eine Zeiteinheit anhaken.'; return; }
  const payload = {
    strategy: 'tm', mode: 'tf', resolutions, days: parseInt(document.getElementById('tmtf-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('tmtf-exclude-top-n').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  tableEl.style.display = 'none';
  statusEl.innerText = `⏳ Lade 1m-Kerzen und teste ${resolutions.length} Zeiteinheiten...`;
  try {
    const res = await fetch(`/api/gb_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const d = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (d.error) {
      statusEl.innerText = `❌ ${d.error}`;
    } else {
      statusEl.innerText = `${d.tested} von ${d.requested} Zeiteinheiten getestet (${d.days_loaded} Tage geladen, getestet wird das Fenster der letzten ${d.window_days} Tage - der Rest ist Einlaufzeit; Test = letzte ${d.test_fraction_pct}%, ${d.robust_count} robust). ${d.note || ''}`;
      window.tmTfData = d.results || [];
      tmTfRender();
      if (window.tmTfData.length) tableEl.style.display = '';
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const PV_MC_PARAMS = [["left", "pv_left", "Pivot links"], ["right", "pv_right", "Pivot rechts"], ["buffer", "pv_buffer_pct", "Puffer %"], ["be_usd", "pv_be_trigger_usd", "Break-Even ab $"], ["sl_usd", "pv_sl_usd", "Stop-Loss $"], ["tp_usd", "pv_tp_usd", "Take-Profit $"], ["tp1_usd", "pv_tp1_usd", "TP1 $"], ["tp2_usd", "pv_tp2_usd", "TP2 $"], ["tp3_usd", "pv_tp3_usd", "TP3 $"], ["tp1_pct", "pv_tp1_pct", "TP1 %"], ["tp2_pct", "pv_tp2_pct", "TP2 %"]];
window.pvMcData = {lowdd: [], robust: [], top: [], worst: []};
window.pvMcVaried = [];
const pvMcHead = (withRatio) => PV_MC_PARAMS.filter(p => window.pvMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const pvMcRowHtml = (r) => {
  const vk = PV_MC_PARAMS.filter(p => window.pvMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const pvMcKinds = ['lowdd', 'robust', 'top', 'worst'];
function wdMergeMc(a, b) {
  const vk = (b.varied || a.varied || []);
  const key = r => vk.map(k => r[k]).join('|');
  const merge = (x, y, cmp, lim) => {
    const seen = new Set(), out = [];
    [...(x || []), ...(y || [])].forEach(r => { const k = key(r); if (!seen.has(k)) { seen.add(k); out.push(r); } });
    return out.sort(cmp).slice(0, lim);
  };
  a.lowdd_results = merge(a.lowdd_results, b.lowdd_results, (p, q) => q.pnl_dd_ratio - p.pnl_dd_ratio, 30);
  a.robust_results = merge(a.robust_results, b.robust_results, (p, q) => q.pnl_test - p.pnl_test, 30);
  a.results = merge(a.results, b.results, (p, q) => q.total_pnl_usd - p.total_pnl_usd, 30);
  a.worst_results = merge(a.worst_results, b.worst_results, (p, q) => p.total_pnl_usd - q.total_pnl_usd, 20);
  a.combos_tested += b.combos_tested; a.combos_requested += b.combos_requested;
  a.robust_count += b.robust_count; a.lowdd_count += b.lowdd_count;
  a.profitable_pct = Math.round((a.profitable_pct + b.profitable_pct) * 5) / 10;
  return a;
}
document.getElementById('btn-pv-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-pv-mc');
  const statusEl = document.getElementById('pvmc-status');
  const baseEl = document.getElementById('pvmc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  PV_MC_PARAMS.forEach(p => {
    if (document.getElementById(`pvmc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`pvmc-min-${p[0]}`).value), parseFloat(document.getElementById(`pvmc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    vary, days: parseInt(document.getElementById('pvmc-days').value) || 60,
    runs: parseInt(document.getElementById('pvmc-runs').value) || 200,
    seed: document.getElementById('pvmc-seed').value,
    exclude_top_n: parseInt(document.getElementById('pvmc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('pvmc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  pvMcKinds.forEach(k => { document.getElementById(`pvmc-${k}-table`).style.display = 'none'; document.getElementById(`pvmc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const s1 = parseInt(payload.seed), s2 = parseInt(document.getElementById('pvmc-seed-to').value);
    const seeds = (!isNaN(s1) && !isNaN(s2) && s2 > s1) ? Array.from({length: Math.min(s2 - s1 + 1, 20)}, (_, i) => s1 + i) : [payload.seed];
    let data = null;
    for (let si = 0; si < seeds.length; si++) {
      if (seeds.length > 1) statusEl.innerText = `⏳ Seed ${seeds[si]} (${si + 1} von ${seeds.length})...`;
      const res = await fetch(`/api/pv_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({...payload, seed: seeds[si]})});
      const d = await res.json();
      if (sweepSymbol !== currentSymbol) return;
      if (d.error) { data = d; break; }
      data = si === 0 ? d : wdMergeMc(data, d);
    }
    if (seeds.length > 1 && data && !data.error) data.note = `Seeds ${seeds[0]} bis ${seeds[seeds.length - 1]} zusammengeführt (Listen = die besten über alle Seeds, doppelte Kombinationen entfernt). ` + (data.note || '');
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit; ${data.resolution}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.pvMcVaried = data.varied || [];
      window.pvMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      pvMcKinds.forEach(k => {
        document.querySelector(`#pvmc-${k}-table thead`).innerHTML = `<tr>${pvMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`pvmc-${k}-table`, () => window.pvMcData[k], pvMcRowHtml)();
        if (window.pvMcData[k].length) {
          document.getElementById(`pvmc-${k}-table`).style.display = '';
          document.getElementById(`pvmc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

const WE_MC_PARAMS = [["ema_len", "we_ema_len", "EMA-Länge"], ["sens", "we_sensitivity", "Sensitivity"], ["fast", "we_fast_len", "Fast-EMA"], ["slow", "we_slow_len", "Slow-EMA"], ["chan", "we_channel_len", "BB-Kanal-Länge"], ["bbm", "we_bb_mult", "BB-Multiplikator"], ["dlen", "we_dead_len", "Dead-Zone RMA-Länge"], ["dmult", "we_dead_mult", "Dead-Zone-Multiplikator"]];
window.weMcData = {lowdd: [], robust: [], top: [], worst: []};
window.weMcVaried = [];
const weMcHead = (withRatio) => WE_MC_PARAMS.filter(p => window.weMcVaried.includes(p[1])).map(p => `<th class="sortable" data-key="${p[1]}">${p[2]} ⇅</th>`).join('')
  + '<th class="sortable" data-key="trades">Trades ⇅</th><th class="sortable" data-key="win_rate_pct">Trefferquote ⇅</th><th class="sortable" data-key="total_pnl_usd">PnL $ ⇅</th><th class="sortable" data-key="total_pnl_excl_top_n_usd">PnL ohne beste N $ ⇅</th><th class="sortable" data-key="pnl_train">PnL Training $ ⇅</th><th class="sortable" data-key="pnl_test">PnL Test $ ⇅</th><th class="sortable" data-key="trades_test">Trades Test ⇅</th><th class="sortable" data-key="max_drawdown_usd">Max DD $ ⇅</th>'
  + (withRatio ? '<th class="sortable" data-key="pnl_dd_ratio">PnL / DD ⇅</th>' : '') + '<th></th>';
const weMcRowHtml = (r) => {
  const vk = WE_MC_PARAMS.filter(p => window.weMcVaried.includes(p[1])).map(p => p[1]);
  const apply = {}; vk.forEach(k => { apply[k] = r[k]; });
  return `<tr>${vk.map(k => `<td>${r[k]}</td>`).join('')}
    <td>${r.trades}</td><td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td><td>${r.max_drawdown_usd}</td>
    ${r.pnl_dd_ratio !== undefined ? `<td>${r.pnl_dd_ratio}</td>` : ''}
    ${applyBtn(apply)}
  </tr>`;
};
const weMcKinds = ['lowdd', 'robust', 'top', 'worst'];
document.getElementById('btn-we-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-we-mc');
  const statusEl = document.getElementById('we-mc-status');
  const baseEl = document.getElementById('we-mc-baseline');
  const sweepSymbol = currentSymbol;
  const vary = {};
  WE_MC_PARAMS.forEach(p => {
    if (document.getElementById(`we-mc-on-${p[0]}`).checked) {
      vary[p[0]] = [parseFloat(document.getElementById(`we-mc-min-${p[0]}`).value), parseFloat(document.getElementById(`we-mc-max-${p[0]}`).value)];
    }
  });
  if (!Object.keys(vary).length) { statusEl.innerText = '❌ Bitte mindestens einen Wert zum Variieren anhaken.'; return; }
  const payload = {
    vary, days: parseInt(document.getElementById('we-mc-days').value) || 30,
    runs: parseInt(document.getElementById('we-mc-runs').value) || 200,
    seed: document.getElementById('we-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('we-mc-exclude-top-n').value) || 0,
    max_dd_usd: parseFloat(document.getElementById('we-mc-max-dd').value) || 0,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  weMcKinds.forEach(k => { document.getElementById(`we-mc-${k}-table`).style.display = 'none'; document.getElementById(`we-mc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const res = await fetch(`/api/we_mc?symbol=${sweepSymbol}`, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)});
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage geladen, getestet wird das Fenster der letzten ${data.usable_days} Tage - der Rest ist Einlaufzeit der Zone; ${data.resolution}, Zone ${data.zone_tf} ${data.zone_mode}, Ausstieg ${data.exit_mode}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''}Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b = data.baseline;
      baseEl.innerText = `Referenz (aktuelle Einstellungen): ${b.trades} Trades, PnL ${b.total_pnl_usd} $ (Training ${b.pnl_train} / Test ${b.pnl_test}), Max DD ${b.max_drawdown_usd} $`;
      window.weMcVaried = data.varied || [];
      window.weMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      weMcKinds.forEach(k => {
        document.querySelector(`#we-mc-${k}-table thead`).innerHTML = `<tr>${weMcHead(k === 'lowdd')}</tr>`;
        makeSortableTable(`we-mc-${k}-table`, () => window.weMcData[k], weMcRowHtml)();
        if (window.weMcData[k].length) {
          document.getElementById(`we-mc-${k}-table`).style.display = '';
          document.getElementById(`we-mc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.paMcData = {lowdd: [], robust: [], top: [], worst: []};
const paMcRowHtml = (r) => `
  <tr>
    <td>${r.pa_period1}</td><td>${r.pa_mult1}</td><td>${r.pa_period2}</td><td>${r.pa_mult2}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td class="${r.pnl_train >= 0 ? 'green' : 'red'}">${r.pnl_train}</td>
    <td class="${r.pnl_test >= 0 ? 'green' : 'red'}">${r.pnl_test}</td>
    <td>${r.trades_test}</td>
    <td>${r.max_drawdown_usd}</td>
    ${applyBtn({pa_period1: r.pa_period1, pa_mult1: r.pa_mult1, pa_period2: r.pa_period2, pa_mult2: r.pa_mult2})}
  </tr>`;
const paMcRowHtmlDD = (r) => paMcRowHtml(r).replace(/<td class="[^"]*"[^>]*>\s*<button|<td[^>]*>\s*<button/, (m) => `<td>${r.pnl_dd_ratio}</td>` + m);
const renderPaMc = {
  lowdd: makeSortableTable('pa-mc-lowdd-table', () => window.paMcData.lowdd, paMcRowHtmlDD),
  robust: makeSortableTable('pa-mc-robust-table', () => window.paMcData.robust, paMcRowHtml),
  top: makeSortableTable('pa-mc-top-table', () => window.paMcData.top, paMcRowHtml),
  worst: makeSortableTable('pa-mc-worst-table', () => window.paMcData.worst, paMcRowHtml),
};

document.getElementById('btn-pa-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-pa-mc');
  const statusEl = document.getElementById('pa-mc-status');
  const baseEl = document.getElementById('pa-mc-baseline');
  const kinds = ['lowdd', 'robust', 'top', 'worst'];
  const sweepSymbol = currentSymbol;
  const num = (id) => parseFloat(document.getElementById(id).value);
  const payload = {
    max_dd_usd: parseFloat(document.getElementById('pa-mc-max-dd').value) || 0,
    days: parseInt(document.getElementById('pa-mc-days').value) || 30,
    runs: parseInt(document.getElementById('pa-mc-runs').value) || 300,
    seed: document.getElementById('pa-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('pa-mc-exclude-top-n').value) || 0,
    p1_min: num('pa-mc-p1-min'), p1_max: num('pa-mc-p1-max'), m1_min: num('pa-mc-m1-min'), m1_max: num('pa-mc-m1-max'),
    p2_min: num('pa-mc-p2-min'), p2_max: num('pa-mc-p2-max'), m2_min: num('pa-mc-m2-min'), m2_max: num('pa-mc-m2-max'),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  kinds.forEach(k => { document.getElementById(`pa-mc-${k}-table`).style.display = 'none'; document.getElementById(`pa-mc-${k}-title`).style.display = 'none'; });
  baseEl.innerText = '';
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen...`;
  try {
    const res = await fetch(`/api/pa_mc?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}) - ${data.profitable_pct}% der Kombinationen (mit mind. ${data.min_reliable_trades} Trades) im Plus, Median ${data.median_pnl_usd} $. Test = letzte ${data.test_fraction_pct}% des Zeitraums. ${data.note ? data.note + ' ' : ''} Robust (Training UND Test im Plus): ${data.robust_count}. Gewinn-Kombinationen${data.max_dd_limit > 0 ? ' mit Max-DD ≤ ' + data.max_dd_limit + ' $' : ''}: ${data.lowdd_count}.`;
      const b1 = data.baseline_wt_on, b0 = data.baseline_wt_off;
      baseEl.innerText = `Referenz Pine-Standard 27 / 9,1 / 55 / 1,3 → mit WaveTrend-X: ${b1.trades} Trades, PnL ${b1.total_pnl_usd} $ (Training ${b1.pnl_train} / Test ${b1.pnl_test}) | ohne WaveTrend-X: ${b0.trades} Trades, PnL ${b0.total_pnl_usd} $ (Training ${b0.pnl_train} / Test ${b0.pnl_test})`;
      window.paMcData = {lowdd: data.lowdd_results || [], robust: data.robust_results || [], top: data.results || [], worst: data.worst_results || []};
      kinds.forEach(k => {
        renderPaMc[k]();
        if ((k !== 'robust' && k !== 'lowdd') || window.paMcData[k].length) {
          document.getElementById(`pa-mc-${k}-table`).style.display = '';
          document.getElementById(`pa-mc-${k}-title`).style.display = '';
        }
      });
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.rlmMcResultsData = [];
window.rlmMcWorstData = [];
const rlmMcRowHtml = (r) => `
  <tr>
    <td>${r.rlm_min_score}</td>
    <td>${r.rlm_swing_len}</td>
    <td>${r.rlm_level_tol}</td>
    <td>${r.rlm_min_touches}</td>
    <td>${r.rlm_reject_clv}</td>
    <td>${r.rlm_sl_usd > 0 ? r.rlm_sl_usd : '–'}</td>
    <td>${r.rlm_tp_usd > 0 ? r.rlm_tp_usd : '–'}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn(Object.assign({rlm_min_score: r.rlm_min_score, rlm_swing_len: r.rlm_swing_len, rlm_level_tol: r.rlm_level_tol, rlm_min_touches: r.rlm_min_touches, rlm_reject_clv: r.rlm_reject_clv}, window.rlmMcVaried && window.rlmMcVaried.sl ? {rlm_sl_usd: r.rlm_sl_usd} : {}, window.rlmMcVaried && window.rlmMcVaried.tp ? {rlm_tp_usd: r.rlm_tp_usd} : {}, window.rlmMcCandle ? {rlm_candle_type: window.rlmMcCandle} : {}))}
  </tr>`;
const renderRlmMcResults = makeSortableTable('rlm-mc-results-table', () => window.rlmMcResultsData, rlmMcRowHtml);
const renderRlmMcWorst = makeSortableTable('rlm-mc-worst-table', () => window.rlmMcWorstData, rlmMcRowHtml);

document.getElementById('btn-rlm-mc').addEventListener('click', async () => {
  const btn = document.getElementById('btn-rlm-mc');
  const statusEl = document.getElementById('rlm-mc-status');
  const tables = {top: document.getElementById('rlm-mc-results-table'), worst: document.getElementById('rlm-mc-worst-table'), eff: document.getElementById('rlm-mc-effect-table')};
  const titles = {top: document.getElementById('rlm-mc-top-title'), worst: document.getElementById('rlm-mc-worst-title'), eff: document.getElementById('rlm-mc-effect-title')};
  const sweepSymbol = currentSymbol;
  const num = (id) => parseFloat(document.getElementById(id).value);
  const payload = {
    days: parseInt(document.getElementById('rlm-mc-days').value) || 30,
    runs: parseInt(document.getElementById('rlm-mc-runs').value) || 150,
    seed: document.getElementById('rlm-mc-seed').value,
    exclude_top_n: parseInt(document.getElementById('rlm-mc-exclude-top-n').value) || 0,
    score_min: num('rlm-mc-score-min'), score_max: num('rlm-mc-score-max'),
    swing_min: num('rlm-mc-swing-min'), swing_max: num('rlm-mc-swing-max'),
    tol_min: num('rlm-mc-tol-min'), tol_max: num('rlm-mc-tol-max'),
    touches_min: num('rlm-mc-touches-min'), touches_max: num('rlm-mc-touches-max'),
    clv_min: num('rlm-mc-clv-min'), clv_max: num('rlm-mc-clv-max'),
    sl_min: document.getElementById('rlm-mc-sl-on').checked ? num('rlm-mc-sl-min') : null, sl_max: num('rlm-mc-sl-max'),
    tp_min: document.getElementById('rlm-mc-tp-on').checked ? num('rlm-mc-tp-min') : null, tp_max: num('rlm-mc-tp-max'),
    config: Object.assign(buildConfigPayload(), document.getElementById('rlm-mc-candle').value ? {rlm_candle_type: document.getElementById('rlm-mc-candle').value} : {}),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste die Zufalls-Kombinationen (kann einige Minuten dauern)...`;
  try {
    const res = await fetch(`/api/rlm_mc?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `${data.combos_tested} von ${data.combos_requested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}) - ${data.profitable_pct}% der Kombinationen im Plus, Median ${data.median_pnl_usd} $, bester ${data.best_pnl_usd} $, schlechtester ${data.worst_pnl_usd} $. Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      window.rlmMcVaried = data.varied || {};
      window.rlmMcCandle = document.getElementById('rlm-mc-candle').value;
      if (data.sl_tp_ignored) statusEl.innerText += ' Hinweis: SL/TP wurden nicht variiert, weil der SL-Modus „Hinter dem Docht" ist.';
      window.rlmMcResultsData = data.results || [];
      window.rlmMcWorstData = data.worst_results || [];
      renderRlmMcResults();
      renderRlmMcWorst();
      const fmt = (v) => v === null || v === undefined ? '–' : `<span class="${v >= 0 ? 'green' : 'red'}">${v} $</span>`;
      tables.eff.querySelector('tbody').innerHTML = (data.effects || []).map(e => `<tr><td>${e.param}</td><td>${e.low_range}: ${fmt(e.low)}</td><td>${e.mid_range}: ${fmt(e.mid)}</td><td>${e.high_range}: ${fmt(e.high)}</td></tr>`).join('');
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
      if (!(data.effects || []).length) { tables.eff.style.display = 'none'; titles.eff.style.display = 'none'; }
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

document.getElementById('btn-wa-sweep').addEventListener('click', async () => {
  const btn = document.getElementById('btn-wa-sweep');
  const statusEl = document.getElementById('wa-sweep-status');
  const tables = {top: document.getElementById('wa-sweep-results-table'), worst: document.getElementById('wa-sweep-worst-table')};
  const titles = {top: document.getElementById('wa-sweep-top-title'), worst: document.getElementById('wa-sweep-worst-title')};
  const sweepSymbol = currentSymbol;
  const payload = {
    days: parseInt(document.getElementById('wa-sweep-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('wa-sweep-exclude-top-n').value) || 0,
    zone1_min: parseFloat(document.getElementById('wa-sweep-zone1-min').value),
    zone1_max: parseFloat(document.getElementById('wa-sweep-zone1-max').value),
    zone1_step: parseFloat(document.getElementById('wa-sweep-zone1-step').value),
    level_min: parseFloat(document.getElementById('wa-sweep-lvl-min').value),
    level_max: parseFloat(document.getElementById('wa-sweep-lvl-max').value),
    level_step: parseFloat(document.getElementById('wa-sweep-lvl-step').value),
    level_lines: ['signal', 'wave', 'both'].filter(k => document.getElementById('wa-sweep-line-' + k).checked),
    nachkauf_min: parseInt(document.getElementById('wa-sweep-nachkauf-min').value),
    nachkauf_max: parseInt(document.getElementById('wa-sweep-nachkauf-max').value),
    sl_min: parseFloat(document.getElementById('wa-sweep-sl-min').value),
    sl_max: parseFloat(document.getElementById('wa-sweep-sl-max').value),
    sl_step: parseFloat(document.getElementById('wa-sweep-sl-step').value),
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste alle Kombinationen...`;
  try {
    const res = await fetch(`/api/wa_sweep?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      statusEl.innerText = `[Modus: ${({zone:'Zone 1', level:'Level', cross:'Kreuzung zu Kreuzung (ohne Zone/Level)'})[data.entry_mode] || data.entry_mode}] ${data.combos_tested} Kombinationen getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}) - Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      window.waSweepResultsData = data.results || [];
      window.waSweepWorstData = data.worst_results || [];
      renderWaSweepResults();
      renderWaSweepWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.waSweepResultsData = [];
window.waSweepWorstData = [];
const waSweepRowHtml = (r) => `
  <tr>
    <td>${r.wa_zone1}</td>
    <td>${({signal:'Signallinie', wave:'Welle', both:'Beide'})[r.wa_level_line] || '–'}</td>
    <td>${r.wa_max_nachkauf}</td>
    <td>${r.wa_sl_usd}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({[document.getElementById('wa_entry_mode').value === 'level' ? 'wa_level' : 'wa_zone1']: r.wa_zone1, wa_level_line: r.wa_level_line, wa_max_nachkauf: r.wa_max_nachkauf, wa_sl_usd: r.wa_sl_usd})}
  </tr>`;
const renderWaSweepResults = makeSortableTable('wa-sweep-results-table', () => window.waSweepResultsData, waSweepRowHtml);
const renderWaSweepWorst = makeSortableTable('wa-sweep-worst-table', () => window.waSweepWorstData, waSweepRowHtml);

document.getElementById('btn-ab-sweep-tf-6-20').addEventListener('click', () => {
  const boxes = Array.from(document.querySelectorAll('.ab-sweep-tf')).filter(x => { const m = parseInt(x.value); return x.value.endsWith('m') && m >= 6 && m <= 20 && m !== 15; });
  const allOn = boxes.every(x => x.checked);
  boxes.forEach(x => x.checked = !allOn);
});

document.getElementById('btn-ab-sweep').addEventListener('click', async () => {
  const btn = document.getElementById('btn-ab-sweep');
  const statusEl = document.getElementById('ab-sweep-status');
  const els = ['best-tf', 'top', 'worst'].map(k => k);
  const tables = {best: document.getElementById('ab-sweep-best-tf-table'), top: document.getElementById('ab-sweep-results-table'), worst: document.getElementById('ab-sweep-worst-table')};
  const titles = {best: document.getElementById('ab-sweep-best-tf-title'), top: document.getElementById('ab-sweep-top-title'), worst: document.getElementById('ab-sweep-worst-title')};
  const sweepSymbol = currentSymbol;
  const tfs = Array.from(document.querySelectorAll('.ab-sweep-tf:checked')).map(x => x.value);
  document.getElementById('ab-sweep-tf-extra').value.split(',').map(x => x.trim()).filter(x => x).forEach(x => { if (!tfs.includes(x)) tfs.push(x); });
  const payload = {
    days: parseInt(document.getElementById('ab-sweep-days').value) || 30,
    exclude_top_n: parseInt(document.getElementById('ab-sweep-exclude-top-n').value) || 0,
    st_mult_min: parseFloat(document.getElementById('ab-sweep-st-mult-min').value),
    st_mult_max: parseFloat(document.getElementById('ab-sweep-st-mult-max').value),
    st_mult_step: parseFloat(document.getElementById('ab-sweep-st-mult-step').value),
    timeframes: tfs,
    config: buildConfigPayload(),
  };
  btn.disabled = true;
  Object.values(tables).forEach(t => t.style.display = 'none');
  Object.values(titles).forEach(t => t.style.display = 'none');
  statusEl.innerText = `⏳ Lade Kerzen und teste alle Kombinationen... kann bei vielen Werten etwas dauern.`;
  try {
    const res = await fetch(`/api/ab_sweep?symbol=${sweepSymbol}`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload)
    });
    const data = await res.json();
    if (sweepSymbol !== currentSymbol) return;
    if (data.error) {
      statusEl.innerText = `❌ ${data.error}`;
    } else {
      let msg = `${data.combos_tested} Kombinationen (${data.multipliers_tested} Multiplikatoren × ${data.timeframes_tested.length} Zeiteinheiten: ${data.timeframes_tested.join(', ')}) getestet auf ${data.candles_processed} Kerzen (${data.actual_days_covered} Tage, ${data.resolution}), Ausstieg: ${data.exit_mode === 'plan' ? 'Plan (ATR-SL + TP1/2/3)' : 'Wechsel, SL ' + (data.sl_enabled ? '$' + data.sl_usd : 'aus')} - Ergebnisse mit weniger als ${data.min_reliable_trades} Trades stehen unten in den Listen.`;
      if (data.skipped_timeframes && data.skipped_timeframes.length) {
        msg += ` ⚠️ Übersprungen: ` + data.skipped_timeframes.map(x => `${x.timeframe} (${x.reason})`).join(' | ');
      }
      statusEl.innerText = msg;
      window.abSweepBestTfData = data.best_per_timeframe || [];
      window.abSweepResultsData = data.results || [];
      window.abSweepWorstData = data.worst_results || [];
      renderAbSweepBestTf();
      renderAbSweepResults();
      renderAbSweepWorst();
      Object.values(tables).forEach(t => t.style.display = '');
      Object.values(titles).forEach(t => t.style.display = '');
    }
  } catch (e) {
    if (sweepSymbol !== currentSymbol) return;
    statusEl.innerText = `❌ Fehler: ${e}`;
  }
  if (sweepSymbol === currentSymbol) btn.disabled = false;
});

window.abSweepBestTfData = [];
window.abSweepResultsData = [];
window.abSweepWorstData = [];
const abSweepRowHtml = (r) => `
  <tr>
    <td>${r.ab_trend_filter_resolution}</td>
    <td>${r.ab_trend_filter_multiplier}</td>
    <td>${r.trades}</td>
    <td>${r.win_rate_pct}%</td>
    <td class="${r.total_pnl_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_usd}</td>
    <td class="${r.total_pnl_excl_top_n_usd >= 0 ? 'green' : 'red'}">${r.total_pnl_excl_top_n_usd}</td>
    <td>${r.max_drawdown_usd}</td>
    <td>${r.avg_bars_held}</td>
    ${applyBtn({ab_trend_filter_resolution: r.ab_trend_filter_resolution, ab_trend_filter_multiplier: r.ab_trend_filter_multiplier})}
  </tr>`;
const renderAbSweepBestTf = makeSortableTable('ab-sweep-best-tf-table', () => window.abSweepBestTfData, abSweepRowHtml);
const renderAbSweepResults = makeSortableTable('ab-sweep-results-table', () => window.abSweepResultsData, abSweepRowHtml);
const renderAbSweepWorst = makeSortableTable('ab-sweep-worst-table', () => window.abSweepWorstData, abSweepRowHtml);






function renderOmsGauge(fast, medium, slow, threshold) {
  const t = threshold ?? 0.35;
  const clamp = v => Math.max(-1, Math.min(1, v ?? 0));
  const pctOf = v => (clamp(v) + 1) / 2 * 100;
  const stageLabel = v => {
    if (v == null) return 'Keine Daten';
    if (v >= t) return 'STARK LONG';
    if (v >= t / 2) return 'Vor-Long';
    if (v > -t / 2) return 'Neutral';
    if (v > -t) return 'Vor-Short';
    return 'STARK SHORT';
  };
  const zoneStop1 = ((1 - t) / 2 * 100).toFixed(0);
  const zoneStop2 = (50 + t / 2 * 50).toFixed(0);
  return `<div class="panel-card" style="padding:14px;">
    <div style="font-size:12px; color:var(--text-dim); margin-bottom:8px;">Orderbuch-Ungleichgewicht (OBI) — Stufe: <b style="color:var(--text);">${stageLabel(fast)}</b></div>
    <div style="position:relative; height:28px; border-radius:6px; background:linear-gradient(90deg, #f0526b 0%, #7c3f47 ${zoneStop1}%, #3a3f52 48%, #3a3f52 52%, #2f6b45 ${zoneStop2}%, #22c55e 100%);">
      <div style="position:absolute; top:-4px; left:${pctOf(fast)}%; width:2px; height:36px; background:#fff; transform:translateX(-1px);" title="schnelles Fenster"></div>
      <div style="position:absolute; top:11px; left:${pctOf(medium)}%; width:6px; height:6px; border-radius:50%; background:#fff; opacity:0.6; transform:translateX(-3px);" title="mittleres Fenster"></div>
      <div style="position:absolute; top:11px; left:${pctOf(slow)}%; width:6px; height:6px; border-radius:50%; background:#fff; opacity:0.35; transform:translateX(-3px);" title="langsames Fenster"></div>
    </div>
    <div style="display:flex; justify-content:space-between; font-size:10px; color:var(--text-dim); margin-top:4px;">
      <span>Stark Short</span><span>Neutral</span><span>Stark Long</span>
    </div>
    <div style="font-size:11px; color:var(--text-dim); margin-top:6px;">Weiße Linie = schnelles Fenster (jetzt) · Punkte = mittel/langsam (blasser = älteres Fenster) - alle drei müssen in dieselbe Zone zeigen, damit ein Signal entsteht.</div>
  </div>`;
}

function _omsGaugeStageLabel(v, t) {
  if (v == null) return 'Keine Daten';
  if (v >= t) return 'STARK LONG';
  if (v >= t / 2) return 'Vor-Long';
  if (v > -t / 2) return 'Neutral';
  if (v > -t) return 'Vor-Short';
  return 'STARK SHORT';
}

function renderOmsSimpleGauge(value, threshold, title, explanation) {
  const t = threshold ?? 0.15;
  const clamp = v => Math.max(-1, Math.min(1, v ?? 0));
  const pctOf = v => (clamp(v) + 1) / 2 * 100;
  const zoneStop1 = ((1 - t) / 2 * 100).toFixed(0);
  const zoneStop2 = (50 + t / 2 * 50).toFixed(0);
  return `<div class="panel-card" style="padding:14px;">
    <div style="font-size:12px; color:var(--text-dim); margin-bottom:8px;">${title} — Stufe: <b style="color:var(--text);">${_omsGaugeStageLabel(value, t)}</b></div>
    <div style="position:relative; height:28px; border-radius:6px; background:linear-gradient(90deg, #f0526b 0%, #7c3f47 ${zoneStop1}%, #3a3f52 48%, #3a3f52 52%, #2f6b45 ${zoneStop2}%, #22c55e 100%);">
      <div style="position:absolute; top:-4px; left:${pctOf(value)}%; width:2px; height:36px; background:#fff; transform:translateX(-1px);"></div>
    </div>
    <div style="display:flex; justify-content:space-between; font-size:10px; color:var(--text-dim); margin-top:4px;">
      <span>Stark Short</span><span>Neutral</span><span>Stark Long</span>
    </div>
    <div style="font-size:11px; color:var(--text-dim); margin-top:6px;">${explanation}</div>
  </div>`;
}

function renderOmsCvdGauge(cvdRatio, minRatio) {
  return renderOmsSimpleGauge(cvdRatio, minRatio ?? 0.15, 'Cumulative Volume Delta (CVD)',
    'Zeigt, wer gerade aktiv (aggressiv) kauft/verkauft - anders als OBI, das nur zeigt, wer im Orderbuch bereitsteht. Muss "Vor-Long"/"Stark Long" (bzw. Short) erreichen, um ein OBI-Signal zu bestätigen.');
}

function renderOmsOiGauge(oiScore, minScore) {
  return renderOmsSimpleGauge(oiScore, minScore ?? 0.3, 'Open Interest (Preis + OI kombiniert)',
    'Stark Long/Short = Preis UND offene Positionen laufen in dieselbe Richtung (neues Geld, echte Überzeugung). Vor-Long/Vor-Short = nur Eindeckung/Kapitulation der Gegenseite (schwächer, kann schnell drehen). Neutral = OI ändert sich kaum.');
}

function renderOmsLiqGauge(liqRatio, minRatio, liqCount) {
  const note = (liqCount ?? 0) === 0 ? '<br><i>Keine Liquidationen im aktuellen Zeitfenster.</i>' : '';
  return renderOmsSimpleGauge(liqRatio, minRatio ?? 0.2, 'Liquidationen (Zwangs-Events)',
    'Forcierte Short-Liquidation (Zwangskauf) = bullischer Druck, forcierte Long-Liquidation (Zwangsverkauf) = bärischer Druck. Anders als CVD sind das keine freiwilligen Trades, sondern echte Zwangsereignisse - oft Vorbote kurzer, heftiger Gegenbewegungen (Squeeze).' + note);
}

function renderScalpBoard(board) {
  const tfs = [['10s','10s'], ['30s','30s'], ['45s','45s'], ['60s','60s']];
  if (!board || tfs.every(([k]) => !board[k])) {
    return '<div style="padding:14px; color:var(--text-dim); font-size:13px;">Sammelt noch Daten... (60 Sek. sollte binnen weniger Sekunden erscheinen, egal ob der Bot aktiv ist - 10/30/45 Sek. brauchen zusätzlich den Bot einmal im aktiven Zustand, damit der Sekunden-Kerzen-Puffer gefüllt wird)</div>';
  }
  const rsiCell = v => {
    if (v == null) return '<td>-</td>';
    const color = v >= 70 ? 'red' : v <= 30 ? 'green' : '';
    return `<td class="${color}">${v}</td>`;
  };
  const stochCell = tf => {
    if (!tf) return '<td>-</td>';
    const color = tf.stoch_k >= 80 ? 'red' : tf.stoch_k <= 20 ? 'green' : '';
    return `<td class="${color}">${tf.stoch_k} / ${tf.stoch_d}</td>`;
  };
  const macdCell = v => {
    if (v == null) return '<td>-</td>';
    return `<td class="${v >= 0 ? 'green' : 'red'}">${v >= 0 ? '▲' : '▼'} ${v}</td>`;
  };
  const cvdCell = v => {
    if (v == null) return '<td>-</td>';
    const color = v >= 0.15 ? 'green' : v <= -0.15 ? 'red' : '';
    return `<td class="${color}">${v}</td>`;
  };
  const mo7Cell = v => {
    if (v == null) return '<td>-</td>';
    const color = v <= 20 ? 'green' : v >= 80 ? 'red' : '';
    return `<td class="${color}">${v}</td>`;
  };
  const obiCell = v => {
    if (v == null) return '<td>-</td>';
    const color = v >= 0.15 ? 'green' : v <= -0.15 ? 'red' : '';
    return `<td class="${color}">${v}</td>`;
  };
  const row = (label, cells) => `<tr><td style="color:var(--text-dim); text-align:left;">${label}</td>${cells}</tr>`;
  const obi = board.obi || {};
  return `<div style="padding:4px 10px;">
    <div style="font-size:11px; color:var(--text-dim); margin-bottom:8px;">Rein manuell zur Entscheidungshilfe - RSI(8) rot ≥70/grün ≤30 · Stochastic(5,3,3) K/D rot ≥80/grün ≤20 · MACD-Histogramm(5,13,3) grün=positiv · MO7 (ohne Volumen-Anteil) grün ≤20/rot ≥80 · CVD/OBI grün/rot ab ±0.15</div>
    <table style="width:100%; text-align:center;">
      <thead><tr><th style="text-align:left;"></th><th>10 Sek.</th><th>30 Sek.</th><th>45 Sek.</th><th>60 Sek.</th></tr></thead>
      <tbody>
        ${row('RSI(8)', tfs.map(([k]) => rsiCell(board[k]?.rsi)).join(''))}
        ${row('Stochastic %K/%D', tfs.map(([k]) => stochCell(board[k])).join(''))}
        ${row('MACD-Hist', tfs.map(([k]) => macdCell(board[k]?.macd_hist)).join(''))}
        ${row('MO7', tfs.map(([k]) => mo7Cell(board[k]?.mo7)).join(''))}
        ${row('CVD', tfs.map(([k]) => cvdCell(board[k]?.cvd)).join(''))}
      </tbody>
    </table>
    <table style="width:100%; text-align:center; margin-top:10px;">
      <thead><tr><th style="text-align:left;"></th><th>OBI schnell</th><th>OBI mittel</th><th>OBI langsam</th></tr></thead>
      <tbody>${row('Orderbuch', [obiCell(obi.fast), obiCell(obi.medium), obiCell(obi.slow)].join(''))}</tbody>
    </table>
  </div>`;
}

function renderOmsChart(history, markers, pos) {
  if (!history || history.length < 2) {
    return '<div class="panel-card" style="padding:10px; color:var(--text-dim); font-size:12px;">Preisverlauf sammelt noch Daten...</div>';
  }
  const prices = history.map(h => h[1]);
  const times = history.map(h => h[0]);
  let minP = Math.min(...prices), maxP = Math.max(...prices);
  const minT = times[0], maxT = times[times.length - 1];

  // SL-/TP1-/Trailing-Linien mit einrechnen, damit sie nicht aus dem sichtbaren Bereich fallen
  let slPrice = null, tp1Price = null, trailPrice = null;
  if (pos && pos.position && pos.size) {
    const slDist = pos.sl_usd / pos.size, tp1Dist = pos.tp1_usd / pos.size;
    slPrice = pos.position === 'long' ? pos.avg_entry_price - slDist : pos.avg_entry_price + slDist;
    if (!pos.tp1_done) tp1Price = pos.position === 'long' ? pos.avg_entry_price + tp1Dist : pos.avg_entry_price - tp1Dist;
    else if (pos.trail_price != null) trailPrice = pos.trail_price;
    [slPrice, tp1Price, trailPrice].forEach(v => { if (v != null) { minP = Math.min(minP, v); maxP = Math.max(maxP, v); } });
  }

  const w = 800, h = 130, pad = 10;
  const pRange = (maxP - minP) || (maxP * 0.001) || 1;
  const tRange = (maxT - minT) || 1;
  const xOf = t => pad + (t - minT) / tRange * (w - 2 * pad);
  const yOf = p => h - pad - (p - minP) / pRange * (h - 2 * pad);
  const points = history.map(([t, p]) => `${xOf(t).toFixed(1)},${yOf(p).toFixed(1)}`).join(' ');

  let levelLines = '';
  if (slPrice != null) levelLines += `<line x1="${pad}" y1="${yOf(slPrice).toFixed(1)}" x2="${w-pad}" y2="${yOf(slPrice).toFixed(1)}" stroke="#f0526b" stroke-width="1" stroke-dasharray="4,3"/><text x="${w-pad}" y="${(yOf(slPrice)-3).toFixed(1)}" fill="#f0526b" font-size="9" text-anchor="end">SL</text>`;
  if (tp1Price != null) levelLines += `<line x1="${pad}" y1="${yOf(tp1Price).toFixed(1)}" x2="${w-pad}" y2="${yOf(tp1Price).toFixed(1)}" stroke="#22c55e" stroke-width="1" stroke-dasharray="4,3"/><text x="${w-pad}" y="${(yOf(tp1Price)-3).toFixed(1)}" fill="#22c55e" font-size="9" text-anchor="end">${pos && pos.exit_mode === 'single_tp' ? 'TP' : 'TP1'}</text>`;
  if (trailPrice != null) levelLines += `<line x1="${pad}" y1="${yOf(trailPrice).toFixed(1)}" x2="${w-pad}" y2="${yOf(trailPrice).toFixed(1)}" stroke="#3b82f6" stroke-width="1" stroke-dasharray="4,3"/><text x="${w-pad}" y="${(yOf(trailPrice)-3).toFixed(1)}" fill="#3b82f6" font-size="9" text-anchor="end">Trail</text>`;

  const styles = {
    entry_long: { shape: 'triUp', color: '#22c55e', label: 'LONG' },
    entry_short: { shape: 'triDown', color: '#f0526b', label: 'SHORT' },
    dca_long: { shape: 'circle', color: '#86efac', r: 3, label: '+' },
    dca_short: { shape: 'circle', color: '#fca5a5', r: 3, label: '+' },
    exit_sl: { shape: 'x', color: '#f0526b', label: 'SL' },
    exit_tp1: { shape: 'circle', color: '#22c55e', r: 4, label: 'TP1' },
    exit_tp: { shape: 'circle', color: '#22c55e', r: 5, label: 'TP' },
    exit_trail: { shape: 'circle', color: '#3b82f6', r: 4, label: 'Exit' },
    exit_reverse: { shape: 'x', color: '#a855f7', label: 'Reverse' },
  };
  const markerSvgs = (markers || []).filter(m => m.ts >= minT && m.ts <= maxT).map(m => {
    const x = xOf(m.ts), y = yOf(m.price);
    const st = styles[m.kind] || { shape: 'circle', color: '#888', r: 3, label: '' };
    let shape = '';
    if (st.shape === 'triUp') shape = `<polygon points="${x},${y-6} ${x-5},${y+4} ${x+5},${y+4}" fill="${st.color}"/>`;
    else if (st.shape === 'triDown') shape = `<polygon points="${x},${y+6} ${x-5},${y-4} ${x+5},${y-4}" fill="${st.color}"/>`;
    else if (st.shape === 'x') shape = `<line x1="${x-4}" y1="${y-4}" x2="${x+4}" y2="${y+4}" stroke="${st.color}" stroke-width="2"/><line x1="${x-4}" y1="${y+4}" x2="${x+4}" y2="${y-4}" stroke="${st.color}" stroke-width="2"/>`;
    else shape = `<circle cx="${x}" cy="${y}" r="${st.r||3}" fill="${st.color}"/>`;
    // Textlabel nur bei Ein-/Ausstieg (nicht bei Nachkauf-Kreisen), damit es nicht zu voll wird
    const label = (st.shape === 'triUp' || st.shape === 'triDown')
      ? `<text x="${x}" y="${st.shape==='triUp' ? y-9 : y+15}" fill="${st.color}" font-size="9" font-weight="700" text-anchor="middle">${st.label}</text>` : '';
    return shape + label;
  }).join('');

  return `<div class="panel-card" style="padding:8px 10px;">
    <div style="font-size:11px; color:var(--text-dim); margin-bottom:4px;">Preisverlauf (15 Min) · 🔺LONG · 🔻SHORT · ⭕Nachkauf · ✖️SL · 🟢TP1 · 🔵Trail-Exit · 🟣Reverse</div>
    <svg viewBox="0 0 ${w} ${h}" style="width:100%; height:130px; display:block;">
      ${levelLines}
      <polyline points="${points}" fill="none" stroke="var(--accent)" stroke-width="1.5"/>
      ${markerSvgs}
    </svg>
  </div>`;
}

async function refresh() {
  if (!currentSymbol) return;
  const requestedSymbol = currentSymbol;
  const res = await fetch(`/api/status?symbol=${requestedSymbol}`);
  const data = await res.json();
  // Race-Condition-Schutz: waehrend die Antwort unterwegs war, koennte der Nutzer schon auf
  // einen anderen Coin gewechselt haben (z.B. schnell BTC -> ETH -> BTC). Ohne diese Pruefung
  // wuerde die verspaetete Antwort fuer den ALTEN Coin die Formularfelder des inzwischen
  // angezeigten Coins ueberschreiben - genau das fuehrte zu falsch angezeigten Werten
  // (z.B. entry_mode) nach schnellem Hin- und Herwechseln.
  if (requestedSymbol !== currentSymbol) return;

  // Uebersichts-Pills fuer alle Coins
  const overviewRes = await fetch('/api/overview');
  const overview = await overviewRes.json();
  // Start-Zustand je Coin: laeuft (gruen) / gestoppt / "nach Deploy NICHT gestartet" (rot - gespeichert aktiv, aber laeuft in diesem Prozess nicht)
  const stateOf = o => !o.bot_active ? 'stopped' : (o.session_started ? 'running' : 'pending');
  const pendingCoins = Object.entries(overview).filter(([s, o]) => stateOf(o) === 'pending');
  const pendingWithPos = pendingCoins.filter(([s, o]) => o.position).map(([s]) => s);
  const startBanner = pendingCoins.length ? `<div class="start-banner">⚠️ <b>${pendingCoins.length} Bot${pendingCoins.length>1?'s sind':' ist'} nach dem Deploy NICHT gestartet:</b> ${pendingCoins.map(([s]) => s).join(', ')}.
      Sie sind als „aktiv“ gespeichert, laufen aber erst nach einem Klick auf <b>Start</b> (Coin wählen → Start).${pendingWithPos.length ? ` <b>Achtung: offene Position ohne laufenden Bot bei ${pendingWithPos.join(', ')}</b> – TP/SL/Strategie werden nicht überwacht!` : ''}</div>` : '';
  document.getElementById('coin-overview').innerHTML = startBanner + Object.entries(overview).map(([sym, o]) => {
    const stt = stateOf(o);
    const icon = stt === 'running' ? '🟢' : stt === 'pending' ? '⚠️' : '⏸️';
    const tip = stt === 'running' ? 'Bot läuft' : stt === 'pending' ? 'Nach Deploy NICHT gestartet – Start klicken' : 'Bot gestoppt';
    return `
    <div class="coin-pill ${sym===currentSymbol?'selected':''} ${stt==='pending'?'pending':''}" title="${tip}" onclick="document.getElementById('symbol-select').value='${sym}'; document.getElementById('symbol-select').dispatchEvent(new Event('change'));">
      ${icon} ${sym}: ${o.position || 'flach'} | PnL $${o.total_pnl_usd}
    </div>`;
  }).join('');

  document.getElementById('mode-badge').innerHTML =
    data.config.dry_run ? '<span class="badge dry">DRY RUN</span>' : '<span class="badge live">LIVE</span>';
  document.getElementById('active-badge').innerHTML =
    !data.config.bot_active ? '<span class="badge paused">GESTOPPT</span>'
      : (data.session_started ? '<span class="badge active">AKTIV</span>'
        : '<span class="badge pending" title="Als aktiv gespeichert, läuft aber erst nach Klick auf Start">⚠️ NICHT GESTARTET – Start klicken</span>');
  document.getElementById('live-warn').style.display = data.config.dry_run ? 'none' : 'block';

  const gl = data.grid_levels || {};
  const mode = data.config.entry_mode;
  // Nachkauf-Stufe: die generische max_nachkauf-Einstellung gilt eigentlich nur fuer Grid -
  let nachkaufMax = data.config.max_nachkauf || '∞';

  // Uebersicht: nur noch die Kern-Kacheln (immer relevant, egal welche Strategie) plus
  // GENAU die Diagnose-Kacheln der aktuell gewaehlten Strategie - vorher standen hier
  // IMMER alle Kacheln aller Strategien gleichzeitig (nur mit "(aktiv/inaktiv)"-Text),
  // das war der groesste Uebersichtlichkeits-Kritikpunkt.
  const coreCards = [
    `<div class="card"><div class="label">Symbol</div><div class="value">${data.symbol}</div></div>`,
    `<div class="card"><div class="label">Preis</div><div class="value">${data.last_price ?? '-'}</div></div>`,
    `<div class="card"><div class="label">Position</div><div class="value ${data.position==='long'?'green':data.position==='short'?'red':'yellow'}">${data.position || 'flach'}</div></div>`,
    `<div class="card"><div class="label">Ø-Einstieg</div><div class="value">${data.avg_entry_price ?? '-'}</div></div>`,
    `<div class="card"><div class="label">Unrealisiert $</div><div class="value ${data.unrealized_pnl_usd>=0?'green':'red'}">${data.unrealized_pnl_usd}</div></div>`,
    `<div class="card"><div class="label">Nachkauf-Stufe</div><div class="value">${data.entry_count} / ${nachkaufMax}</div></div>`,
    `<div class="card"><div class="label">Geschätzter Liq.-Preis</div><div class="value red">${data.liquidation_price ?? '-'}</div></div>`,
    `<div class="card"><div class="label">Realisiert (gesamt) $</div><div class="value ${data.stats.total_pnl_usd>=0?'green':'red'}">${data.stats.total_pnl_usd}</div></div>`,
    `<div class="card"><div class="label">Trades / Trefferquote</div><div class="value">${data.stats.trades} / ${data.stats.win_rate_pct}%</div></div>`,
  ];

  const diagnosticCards = [
    `<div class="card"><div class="label">Binance-1s-Puffer (Diagnose)</div><div class="value">${data.binance_1s_buffer_size ?? 0} Kerzen / ${Math.round((data.binance_1s_buffer_span_sec ?? 0)/60)} Min</div></div>`,
    `<div class="card"><div class="label">Lighter-Tick-Fallback-Puffer (Diagnose)</div><div class="value">${data.local_1s_buffer_size ?? 0} Kerzen</div></div>`,
  ];

  document.getElementById('status-grid').innerHTML = coreCards.concat(diagnosticCards).join('');

  const realConfig = data.config;
  if (window.resetCfg) data.config = Object.assign({}, data.config, window.resetCfg);   // "Auf Standard zurücksetzen": Standardwerte statt gespeicherter Werte ins Formular
  if (!window.formTouched) {
    document.getElementById('margin').value = data.config.margin;
    document.getElementById('leverage').value = data.config.leverage;
    document.getElementById('entry_mode').value = data.config.entry_mode;
    document.getElementById('trade_account').value = data.config.trade_account || 'main';
    document.getElementById('ab_preset').value = data.config.ab_preset;
    setResolutionField('ab_resolution', data.config.ab_resolution);
    document.getElementById('ab_lookback').value = data.config.ab_lookback;
    document.getElementById('ab_fast_len').value = data.config.ab_fast_len;
    document.getElementById('ab_slow_len').value = data.config.ab_slow_len;
    document.getElementById('ab_rsi_len').value = data.config.ab_rsi_len;
    document.getElementById('ab_rsi_gate').value = data.config.ab_rsi_gate;
    document.getElementById('ab_use_volume').value = String(data.config.ab_use_volume);
    document.getElementById('ab_vol_mult').value = data.config.ab_vol_mult;
    document.getElementById('ab_direction_mode').value = data.config.ab_direction_mode;
    document.getElementById('ab_exit_mode').value = data.config.ab_exit_mode || 'flip';
    document.getElementById('ab_sl_enabled').value = String(data.config.ab_sl_enabled);
    document.getElementById('ab_be_enabled').value = String(data.config.ab_be_enabled);
    document.getElementById('ab_be_trigger_usd').value = data.config.ab_be_trigger_usd;
    document.getElementById('ab_atr_len').value = data.config.ab_atr_len;
    document.getElementById('ab_atr_mult').value = data.config.ab_atr_mult;
    document.getElementById('ab_r1').value = data.config.ab_r1;
    document.getElementById('ab_r2').value = data.config.ab_r2;
    document.getElementById('ab_r3').value = data.config.ab_r3;
    document.getElementById('ab_tp1_close_pct').value = data.config.ab_tp1_close_pct;
    document.getElementById('ab_tp2_close_pct').value = data.config.ab_tp2_close_pct;
    document.getElementById('ab_sl_to_breakeven_on_tp1').value = String(data.config.ab_sl_to_breakeven_on_tp1);
    document.getElementById('ab_sl_to_tp1_on_tp2').value = String(data.config.ab_sl_to_tp1_on_tp2);
    document.getElementById('ab_sl_manual_usd').value = data.config.ab_sl_manual_usd;
    document.getElementById('ab_sl_cooldown_seconds').value = data.config.ab_sl_cooldown_seconds;
    document.getElementById('ab_use_heikin_ashi').value = String(data.config.ab_use_heikin_ashi);

    setResolutionField('er_resolution', data.config.er_resolution);
    document.getElementById('er_ema_len').value = data.config.er_ema_len;
    document.getElementById('er_rsi_len').value = data.config.er_rsi_len;
    document.getElementById('er_rsi_mid').value = data.config.er_rsi_mid;
    document.getElementById('er_invert').value = String(data.config.er_invert);
    document.getElementById('er_direction_mode').value = data.config.er_direction_mode;
    document.getElementById('er_exit_mode').value = data.config.er_exit_mode || 'plan';
    document.getElementById('er_sl_lookback').value = data.config.er_sl_lookback;
    document.getElementById('er_sl_buffer_pct').value = data.config.er_sl_buffer_pct;
    document.getElementById('er_tp_mode').value = data.config.er_tp_mode || 'atr';
    document.getElementById('er_tp_step_usd').value = data.config.er_tp_step_usd;
    document.getElementById('er_tp_step_atr_mult').value = data.config.er_tp_step_atr_mult;
    document.getElementById('er_atr_len').value = data.config.er_atr_len;
    document.getElementById('er_tp1_close_pct').value = data.config.er_tp1_close_pct;
    document.getElementById('er_tp2_close_pct').value = data.config.er_tp2_close_pct;
    document.getElementById('er_sl_to_breakeven_on_tp1').value = String(data.config.er_sl_to_breakeven_on_tp1);
    document.getElementById('er_sl_to_tp1_on_tp2').value = String(data.config.er_sl_to_tp1_on_tp2);
    document.getElementById('er_sl_cooldown_seconds').value = data.config.er_sl_cooldown_seconds;
    setResolutionField('mt_resolution', data.config.mt_resolution);
    document.getElementById('mt_use_b1').value = String(data.config.mt_use_b1);
    document.getElementById('mt_block1').value = data.config.mt_block1;
    document.getElementById('mt_use_b2').value = String(data.config.mt_use_b2);
    document.getElementById('mt_block2').value = data.config.mt_block2;
    document.getElementById('mt_use_b3').value = String(data.config.mt_use_b3);
    document.getElementById('mt_block3').value = data.config.mt_block3;
    document.getElementById('mt_n1').value = data.config.mt_n1;
    document.getElementById('mt_n2').value = data.config.mt_n2;
    document.getElementById('mt_sig').value = data.config.mt_sig;
    document.getElementById('mt_scale').value = data.config.mt_scale;
    document.getElementById('mt_src').value = data.config.mt_src || 'close';
    document.getElementById('mt_spread_full').value = data.config.mt_spread_full;
    document.getElementById('mt_signal_mode').value = data.config.mt_signal_mode || 'zone';
    document.getElementById('mt_confirm_bars').value = data.config.mt_confirm_bars || 3;
    document.getElementById('mt_red_below').value = data.config.mt_red_below;
    document.getElementById('mt_green_above').value = data.config.mt_green_above;
    document.getElementById('mt_buy_level').value = data.config.mt_buy_level;
    document.getElementById('mt_sell_level').value = data.config.mt_sell_level;
    document.getElementById('mt_lookback').value = data.config.mt_lookback;
    document.getElementById('mt_use_accel').value = String(data.config.mt_use_accel);
    document.getElementById('mt_accel').value = data.config.mt_accel;
    document.getElementById('mt_force_change').value = String(data.config.mt_force_change);
    document.getElementById('mt_direction_mode').value = data.config.mt_direction_mode || 'both';
    document.getElementById('mt_exit_mode').value = data.config.mt_exit_mode || 'flip';
    document.getElementById('mt_sl_usd').value = data.config.mt_sl_usd ?? 5;
    document.getElementById('mt_tp_usd').value = data.config.mt_tp_usd ?? 5;
    document.getElementById('mt_tp1_close_pct').value = data.config.mt_tp1_close_pct;
    document.getElementById('mt_tp2_close_pct').value = data.config.mt_tp2_close_pct;
    document.getElementById('mt_sl_to_breakeven_on_tp1').value = String(data.config.mt_sl_to_breakeven_on_tp1);
    document.getElementById('mt_sl_to_tp1_on_tp2').value = String(data.config.mt_sl_to_tp1_on_tp2);
    document.getElementById('mt_sl_cooldown_seconds').value = data.config.mt_sl_cooldown_seconds;

    setResolutionField('pm_resolution', data.config.pm_resolution);
    document.getElementById('pm_len').value = data.config.pm_len;
    document.getElementById('pm_long').value = data.config.pm_long;
    document.getElementById('pm_short').value = data.config.pm_short;
    document.getElementById('pm_direction_mode').value = data.config.pm_direction_mode || 'both';
    document.getElementById('pm_sl_usd').value = data.config.pm_sl_usd;
    document.getElementById('pm_tp_usd').value = data.config.pm_tp_usd;
    document.getElementById('pm_trail_usd').value = data.config.pm_trail_usd || 0;
    document.getElementById('pm_sl_cooldown_seconds').value = data.config.pm_sl_cooldown_seconds;

    setResolutionField('sa_resolution', data.config.sa_resolution);
    document.getElementById('sa_start').value = data.config.sa_start;
    document.getElementById('sa_inc').value = data.config.sa_inc;
    document.getElementById('sa_max').value = data.config.sa_max;
    document.getElementById('sa_ema_len').value = data.config.sa_ema_len;
    document.getElementById('sa_max_bars').value = data.config.sa_max_bars;
    document.getElementById('sa_direction_mode').value = data.config.sa_direction_mode || 'both';
    document.getElementById('sa_exit_on_flip').checked = data.config.sa_exit_on_flip !== false;
    document.getElementById('sa_be_on').checked = !!data.config.sa_be_on;
    document.getElementById('sa_be_usd').value = data.config.sa_be_usd ?? 0;
    document.getElementById('sa_trail_on').checked = !!data.config.sa_trail_on;
    document.getElementById('sa_trail_start_usd').value = data.config.sa_trail_start_usd ?? 0;
    document.getElementById('sa_trail_usd').value = data.config.sa_trail_usd ?? 0;
    document.getElementById('sa_sl_usd').value = data.config.sa_sl_usd || 0;
    document.getElementById('sa_tp_usd').value = data.config.sa_tp_usd || 0;

    setResolutionField('dv_resolution', data.config.dv_resolution);
    document.getElementById('dv_sens').value = data.config.dv_sens;
    document.getElementById('dv_direction_mode').value = data.config.dv_direction_mode || 'both';
    document.getElementById('dv_exit_mode').value = data.config.dv_exit_mode || 'sltp';
    document.getElementById('dv_sl_usd').value = data.config.dv_sl_usd;
    document.getElementById('dv_tp_usd').value = data.config.dv_tp_usd;
    document.getElementById('dv_trail_usd').value = data.config.dv_trail_usd || 0;
    document.getElementById('dv_invert').checked = !!data.config.dv_invert;
    document.getElementById('dv_sl_cooldown_seconds').value = data.config.dv_sl_cooldown_seconds;
    setResolutionField('zl_resolution', data.config.zl_resolution);
    document.getElementById('zl_length').value = data.config.zl_length ?? 70;
    document.getElementById('zl_mult').value = data.config.zl_mult ?? 1.2;
    document.getElementById('zl_entry_mode').value = data.config.zl_entry_mode || 'signal';
    document.getElementById('zl_direction_mode').value = data.config.zl_direction_mode || 'both';
    document.getElementById('zl_be_usd').value = data.config.zl_be_usd ?? 0;
    document.getElementById('zl_trail_usd').value = data.config.zl_trail_usd ?? 0;
    document.getElementById('zl_trail_start_usd').value = data.config.zl_trail_start_usd ?? 0;
    document.getElementById('zl_ema_on').checked = !!data.config.zl_ema_on;
    document.getElementById('zl_ema_len').value = data.config.zl_ema_len ?? 50;
    document.getElementById('zl_ema_tf').value = data.config.zl_ema_tf || '';
    document.getElementById('zl_adx_min').value = data.config.zl_adx_min ?? 0;
    document.getElementById('zl_adx_len').value = data.config.zl_adx_len ?? 14;
    document.getElementById('zl_adx_directional').checked = !!data.config.zl_adx_directional;
    document.getElementById('zl_invert').checked = !!data.config.zl_invert;
    document.getElementById('zl_wf_on').checked = !!data.config.zl_wf_on;
    document.getElementById('zl_wf_zone').value = data.config.zl_wf_zone ?? 30;
    document.getElementById('zl_wf_bars').value = data.config.zl_wf_bars ?? 10;
    document.getElementById('zl_exit_mode').value = data.config.zl_exit_mode || 'trend_flip';
    document.getElementById('zl_flip_on_exit').checked = !!data.config.zl_flip_on_exit;
    document.getElementById('zl_sl_mode').value = data.config.zl_sl_mode || 'band';
    document.getElementById('zl_sl_trail').checked = !!data.config.zl_sl_trail;
    document.getElementById('zl_sl_usd').value = data.config.zl_sl_usd ?? 5;
    document.getElementById('zl_tp1_usd').value = data.config.zl_tp1_usd ?? 0;
    document.getElementById('zl_tp1_pct').value = data.config.zl_tp1_pct ?? 50;
    document.getElementById('zl_tp2_usd').value = data.config.zl_tp2_usd ?? 0;
    document.getElementById('zl_tp2_pct').value = data.config.zl_tp2_pct ?? 100;
    setResolutionField('gq_resolution', data.config.gq_resolution);
    document.getElementById('gq_htf_resolution').value = data.config.gq_htf_resolution || '4h';
    document.getElementById('gq_rsi_len').value = data.config.gq_rsi_len;
    document.getElementById('gq_ma_len').value = data.config.gq_ma_len;
    document.getElementById('gq_buy_level').value = data.config.gq_buy_level;
    document.getElementById('gq_sell_level').value = data.config.gq_sell_level;
    document.getElementById('gq_direction_mode').value = data.config.gq_direction_mode || 'both';
    document.getElementById('gq_atr_len').value = data.config.gq_atr_len;
    document.getElementById('gq_entry_cond').value = data.config.gq_entry_cond || 'banker';
    document.getElementById('gq_exit_mode').value = data.config.gq_exit_mode || 'bands';
    document.getElementById('gq_sl_mult').value = data.config.gq_sl_mult;
    document.getElementById('gq_tp1_rr').value = data.config.gq_tp1_rr;
    document.getElementById('gq_tp1_pct').value = data.config.gq_tp1_pct;
    document.getElementById('gq_sl_cooldown_seconds').value = data.config.gq_sl_cooldown_seconds;
    setResolutionField('pa_resolution', data.config.pa_resolution);
    document.getElementById('pa_period1').value = data.config.pa_period1;
    document.getElementById('pa_mult1').value = data.config.pa_mult1;
    document.getElementById('pa_period2').value = data.config.pa_period2;
    document.getElementById('pa_mult2').value = data.config.pa_mult2;
    document.getElementById('pa_direction_mode').value = data.config.pa_direction_mode || 'both';
    document.getElementById('pa_wt_exit_enabled').value = String(data.config.pa_wt_exit_enabled !== false);
    document.getElementById('pa_wt_level').value = data.config.pa_wt_level;
    document.getElementById('pa_sl_usd').value = data.config.pa_sl_usd || 0;
    document.getElementById('pa_tp_usd').value = data.config.pa_tp_usd || 0;
    document.getElementById('pa_sl_cooldown_seconds').value = data.config.pa_sl_cooldown_seconds;
    setResolutionField('we_resolution', data.config.we_resolution);
    document.getElementById('we_ema_len').value = data.config.we_ema_len;
    document.getElementById('we_sensitivity').value = data.config.we_sensitivity;
    document.getElementById('we_fast_len').value = data.config.we_fast_len;
    document.getElementById('we_slow_len').value = data.config.we_slow_len;
    document.getElementById('we_channel_len').value = data.config.we_channel_len;
    document.getElementById('we_bb_mult').value = data.config.we_bb_mult;
    document.getElementById('we_dead_len').value = data.config.we_dead_len;
    document.getElementById('we_dead_mult').value = data.config.we_dead_mult;
    document.getElementById('we_sl_usd').value = data.config.we_sl_usd;
    document.getElementById('we_tp_usd').value = data.config.we_tp_usd;
    document.getElementById('we_sl_cooldown_seconds').value = data.config.we_sl_cooldown_seconds;
    document.getElementById('we_zone_tf').value = data.config.we_zone_tf;
    document.getElementById('we_zone_mode').value = data.config.we_zone_mode;
    document.getElementById('we_exit_mode').value = data.config.we_exit_mode;
    document.getElementById('we_direction_mode').value = data.config.we_direction_mode;
    setResolutionField('wd_resolution', data.config.wd_resolution);
    document.getElementById('wd_n1').value = data.config.wd_n1;
    document.getElementById('wd_n2').value = data.config.wd_n2;
    document.getElementById('wd_sig_len').value = data.config.wd_sig_len;
    document.getElementById('wd_wave_scale').value = data.config.wd_wave_scale;
    document.getElementById('wd_pivot_left').value = data.config.wd_pivot_left;
    document.getElementById('wd_pivot_right').value = data.config.wd_pivot_right;
    document.getElementById('wd_min_range').value = data.config.wd_min_range;
    document.getElementById('wd_max_range').value = data.config.wd_max_range;
    document.getElementById('wd_div_ob').value = data.config.wd_div_ob;
    document.getElementById('wd_exit_zone').value = data.config.wd_exit_zone;
    document.getElementById('wd_entry_type').value = data.config.wd_entry_type || 'divergence';
    document.getElementById('wd_cross_zone').value = data.config.wd_cross_zone;
    document.getElementById('wd_max_entries').value = data.config.wd_max_entries || 1;
    document.getElementById('wd_profit_only_close').value = String(!!data.config.wd_profit_only_close);
    document.getElementById('wd_add_dist_pct').value = data.config.wd_add_dist_pct;
    document.getElementById('wd_add_dist_dir').value = data.config.wd_add_dist_dir || 'any';
    document.getElementById('wd_tp_mode').value = data.config.wd_tp_mode || 'single';
    ['wd_tp1_usd', 'wd_tp2_usd', 'wd_tp3_usd', 'wd_tp1_pct', 'wd_tp2_pct'].forEach(k => { document.getElementById(k).value = data.config[k]; });
    document.getElementById('wd_be_after_tp1').value = String(data.config.wd_be_after_tp1 !== false);
    document.getElementById('wd_sl_to_tp1_on_tp2').value = String(data.config.wd_sl_to_tp1_on_tp2 !== false);
    document.getElementById('wd_div_os').value = data.config.wd_div_os;
    document.getElementById('wd_sl_usd').value = data.config.wd_sl_usd;
    document.getElementById('wd_tp_usd').value = data.config.wd_tp_usd;
    document.getElementById('wd_sl_cooldown_seconds').value = data.config.wd_sl_cooldown_seconds;
    document.getElementById('wd_src').value = data.config.wd_src;
    document.getElementById('wd_line').value = data.config.wd_line;
    document.getElementById('wd_exit_mode').value = data.config.wd_exit_mode;
    document.getElementById('wd_direction_mode').value = data.config.wd_direction_mode;
    document.getElementById('wd_use_regular').value = String(data.config.wd_use_regular !== false);
    document.getElementById('wd_use_hidden').value = String(!!data.config.wd_use_hidden);
    setResolutionField('ar_resolution', data.config.ar_resolution);
    setResolutionField('gb_resolution', data.config.gb_resolution);
    ['gb_ema_len', 'gb_fine_shift', 'gb_width', 'gb_sl_usd', 'gb_be_trigger_usd', 'gb_be_plus_usd', 'gb_sl_line_buf_usd', 'gb_tp_usd', 'gb_tp1_usd', 'gb_tp1_pct', 'gb_tp2_usd', 'gb_tp2_pct', 'gb_tp3_usd', 'gb_sl_cooldown_seconds', 'gb_wf_n1', 'gb_wf_n2', 'gb_wf_sig', 'gb_wf_scale'].forEach(id => {
      const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id];
    });
    document.getElementById('gb_level').value = data.config.gb_level === 'yellow' ? 'yellow' : 'green';
    document.getElementById('gb_invert').value = String(!!data.config.gb_invert);
    document.getElementById('gb_wf_on').value = String(!!data.config.gb_wf_on);
    document.getElementById('gb_wf_tf').value = data.config.gb_wf_tf || '';
    document.getElementById('gb_wf_line').value = data.config.gb_wf_line === 'wt1' ? 'wt1' : 'wt2';
    ['gg_width', 'gg_fine_shift', 'gg_max_entries', 'gg_min_profit_usd', 'gg_sl_usd'].forEach(id => {
      const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id];
    });
    document.getElementById('gg_direction').value = data.config.gg_direction || 'both';
    document.getElementById('gg_level').value = data.config.gg_level === 'yellow' ? 'yellow' : 'green';
    document.getElementById('gg_resolution').value = data.config.gg_resolution || '1m';
    ['ea_ema_len', 'ea_lookback', 'ea_factor', 'ea_entry_deg', 'ea_atr_len', 'ea_exit_deg', 'ea_sl_usd', 'ea_tp_usd', 'ea_tp1_usd', 'ea_tp2_usd', 'ea_tp3_usd', 'ea_tp1_pct', 'ea_tp2_pct', 'ea_be_trigger_usd', 'ea_be_plus_usd', 'ea_be_deg'].forEach(id => {
      const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id];
    });
    setResolutionField('ea_resolution', data.config.ea_resolution || '5m');
    document.getElementById('ea_direction').value = data.config.ea_direction || 'both';
    document.getElementById('ea_invert').value = String(data.config.ea_invert).toLowerCase() === 'true' ? 'true' : 'false';
    document.getElementById('ea_exit_mode').value = data.config.ea_exit_mode || 'flip';
    document.getElementById('ea_alternate').value = String(data.config.ea_alternate).toLowerCase() === 'false' ? 'false' : 'true';
    document.getElementById('ea_heikin').value = String(data.config.ea_heikin).toLowerCase() === 'true' ? 'true' : 'false';
    setResolutionField('hk_resolution', data.config.hk_resolution || '5m');
    setResolutionField('rz_resolution', data.config.rz_resolution || '5m');
    setResolutionField('ph_resolution', data.config.ph_resolution || '5m');
    setResolutionField('et_resolution', data.config.et_resolution || '5m');
    ET_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    ET_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    TM_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    TM_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    PH_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    PH_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    setResolutionField('bk_resolution', data.config.bk_resolution || '5m');
    BK_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    BK_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    RZ_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    RZ_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    HK_NUM.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = data.config[id]; });
    HK_SEL.forEach(id => { const el = document.getElementById(id); if (el && data.config[id] !== undefined && data.config[id] !== null) el.value = String(data.config[id]).toLowerCase(); });
    document.getElementById('ea_instant').value = String(data.config.ea_instant).toLowerCase() === 'false' ? 'false' : 'true';
    document.getElementById('ea_always_in').value = data.config.ea_always_in || 'off';
    document.getElementById('ea_tp_mode').value = data.config.ea_tp_mode === 'partial' ? 'partial' : 'single';
    document.getElementById('ea_be_after_tp1').value = String(data.config.ea_be_after_tp1).toLowerCase() === 'false' ? 'false' : 'true';
    document.getElementById('ea_sl_to_tp1_on_tp2').value = String(data.config.ea_sl_to_tp1_on_tp2).toLowerCase() === 'false' ? 'false' : 'true';
    document.getElementById('gb_only_flip').value = String(data.config.gb_only_flip !== false);
    document.getElementById('gb_instant').value = String(data.config.gb_instant !== false);
    document.getElementById('gb_real_entry').value = String(data.config.gb_real_entry !== false);
    document.getElementById('gb_sl_fill').value = String(data.config.gb_sl_fill !== false);
    document.getElementById('gb_sl_line').value = String(!!data.config.gb_sl_line);
    document.getElementById('gb_always_in').value = data.config.gb_always_in || 'off';
    document.getElementById('gb_exit_mode').value = data.config.gb_exit_mode || 'flip';
    document.getElementById('gb_direction_mode').value = data.config.gb_direction_mode || 'both';
    document.getElementById('gb_tp_mode').value = data.config.gb_tp_mode || 'single';
    document.getElementById('gb_be_after_tp1').value = String(data.config.gb_be_after_tp1 !== false);
    document.getElementById('gb_sl_to_tp1_on_tp2').value = String(data.config.gb_sl_to_tp1_on_tp2 !== false);
    ['ar_atr_len', 'ar_center_inf', 'ar_territory_inf', 'ar_shock', 'ar_drive_len', 'ar_persist_len', 'ar_min_migration', 'ar_persist_inf', 'ar_reversal_thr', 'ar_overlap_len', 'ar_overlap_prot',
     'ar_be_trigger_usd', 'ar_trail_start_usd', 'ar_trail_usd', 'ar_tp1_usd', 'ar_tp2_usd', 'ar_tp3_usd', 'ar_tp1_pct', 'ar_tp2_pct', 'ar_sl_usd', 'ar_tp_usd', 'ar_sl_cooldown_seconds'].forEach(k => { document.getElementById(k).value = data.config[k]; });
    document.getElementById('ar_exit_mode').value = data.config.ar_exit_mode || 'flip';
    document.getElementById('ar_direction_mode').value = data.config.ar_direction_mode || 'both';
    document.getElementById('ar_profit_only_close').value = String(!!data.config.ar_profit_only_close);
    document.getElementById('ar_tp_mode').value = data.config.ar_tp_mode || 'single';
    document.getElementById('ar_be_after_tp1').value = String(data.config.ar_be_after_tp1 !== false);
    document.getElementById('ar_sl_to_tp1_on_tp2').value = String(data.config.ar_sl_to_tp1_on_tp2 !== false);
    setResolutionField('pv_resolution', data.config.pv_resolution);
    ['pv_left', 'pv_right', 'pv_buffer_pct', 'pv_renko_atr_len', 'pv_renko_mult', 'pv_renko_pct', 'pv_be_trigger_usd', 'pv_tp1_usd', 'pv_tp2_usd', 'pv_tp3_usd', 'pv_tp1_pct', 'pv_tp2_pct', 'pv_sl_usd', 'pv_tp_usd', 'pv_sl_cooldown_seconds'].forEach(k => { document.getElementById(k).value = data.config[k]; });
    document.getElementById('pv_candle_type').value = data.config.pv_candle_type || 'normal';
    document.getElementById('pv_renko_mode').value = data.config.pv_renko_mode || 'atr';
    document.getElementById('pv_exit_mode').value = data.config.pv_exit_mode || 'flip';
    document.getElementById('pv_direction_mode').value = data.config.pv_direction_mode || 'both';
    document.getElementById('pv_profit_only_close').value = String(!!data.config.pv_profit_only_close);
    document.getElementById('pv_tp_mode').value = data.config.pv_tp_mode || 'single';
    document.getElementById('pv_be_after_tp1').value = String(data.config.pv_be_after_tp1 !== false);
    document.getElementById('pv_sl_to_tp1_on_tp2').value = String(data.config.pv_sl_to_tp1_on_tp2 !== false);
    setResolutionField('mf_resolution', data.config.mf_resolution);
    setResolutionField('lb_resolution', data.config.lb_resolution);
    ['lb_pivot_left', 'lb_pivot_right', 'lb_inval_tol_pct', 'lb_retest_tol_pct', 'lb_max_pen_pct', 'lb_max_age', 'lb_rr', 'lb_be_frac', 'lb_sl_buffer_pct', 'lb_min_risk_pct', 'lb_max_risk_pct', 'lb_min_tp_pct', 'lb_be_offset_pct', 'lb_tp1_pct', 'lb_session_from', 'lb_session_to', 'lb_sl_cooldown_seconds'].forEach(k => { document.getElementById(k).value = data.config[k]; });
    document.getElementById('lb_strict_wick').value = String(!!data.config.lb_strict_wick);
    document.getElementById('lb_require_sweep').value = String(data.config.lb_require_sweep !== false);
    ['lb_need_reaction', 'lb_need_breakout', 'lb_need_rejection'].forEach(k => { document.getElementById(k).value = String(data.config[k] !== false); });
    document.getElementById('lb_session_on').value = String(!!data.config.lb_session_on);
    document.getElementById('lb_sl_mode').value = data.config.lb_sl_mode || 'box';
    document.getElementById('lb_box_mode').value = data.config.lb_box_mode || 'range';
    document.getElementById('lb_entry_mode').value = data.config.lb_entry_mode || 'both';
    document.getElementById('lb_direction_mode').value = data.config.lb_direction_mode || 'both';
    document.getElementById('mf_entry_mode').value = data.config.mf_entry_mode || 'candle';
    document.getElementById('mf_early_max').value = data.config.mf_early_max ?? 30;
    document.getElementById('mf_mom_len').value = data.config.mf_mom_len;
    document.getElementById('mf_smooth_len').value = data.config.mf_smooth_len;
    document.getElementById('mf_exit_mode').value = data.config.mf_exit_mode || 'flip';
    document.getElementById('mf_direction_mode').value = data.config.mf_direction_mode || 'both';
    document.getElementById('mf_profit_only_close').value = String(!!data.config.mf_profit_only_close);
    document.getElementById('mf_tp_mode').value = data.config.mf_tp_mode || 'single';
    ['mf_tp1_usd', 'mf_tp2_usd', 'mf_tp3_usd', 'mf_tp1_pct', 'mf_tp2_pct', 'mf_sl_usd', 'mf_tp_usd', 'mf_sl_cooldown_seconds'].forEach(k => { document.getElementById(k).value = data.config[k]; });
    document.getElementById('mf_be_after_tp1').value = String(data.config.mf_be_after_tp1 !== false);
    document.getElementById('mf_sl_to_tp1_on_tp2').value = String(data.config.mf_sl_to_tp1_on_tp2 !== false);
    document.getElementById('tfl_resolution').value = data.config.tfl_resolution || '1m';
    document.getElementById('tfl_trend_tf').value = data.config.tfl_trend_tf || '5m';
    document.getElementById('tfl_trend_mode').value = data.config.tfl_trend_mode || 'swing';
    document.getElementById('tfl_trend_ilen').value = data.config.tfl_trend_ilen ?? 4;
    document.getElementById('tfl_trend_slen').value = data.config.tfl_trend_slen ?? 50;
    document.getElementById('tfl_direction_mode').value = data.config.tfl_direction_mode || 'both';
    document.getElementById('tfl_tp_usd').value = data.config.tfl_tp_usd ?? 3;
    document.getElementById('tfl_sl_usd').value = data.config.tfl_sl_usd ?? 0;
    document.getElementById('tfl_max_entries').value = data.config.tfl_max_entries ?? 10;
    document.getElementById('tfl_flip_mode').value = data.config.tfl_flip_mode || 'reverse';
    document.getElementById('rlm_swing_len').value = data.config.rlm_swing_len ?? '';
    document.getElementById('rlm_level_tol').value = data.config.rlm_level_tol ?? '';
    document.getElementById('rlm_min_touches').value = data.config.rlm_min_touches ?? '';
    document.getElementById('rlm_half_life').value = data.config.rlm_half_life ?? '';
    document.getElementById('rlm_levels_per_side').value = data.config.rlm_levels_per_side ?? '';
    document.getElementById('rlm_min_score').value = data.config.rlm_min_score ?? '';
    document.getElementById('rlm_reject_clv').value = data.config.rlm_reject_clv ?? '';
    document.getElementById('rlm_cooldown').value = data.config.rlm_cooldown ?? '';
    document.getElementById('rlm_sl_usd').value = data.config.rlm_sl_usd ?? '';
    document.getElementById('rlm_tp_usd').value = data.config.rlm_tp_usd ?? '';
    document.getElementById('rlm_atr_len').value = data.config.rlm_atr_len ?? '';
    document.getElementById('rlm_tp1_r').value = data.config.rlm_tp1_r ?? '';
    document.getElementById('rlm_tp2_r').value = data.config.rlm_tp2_r ?? '';
    document.getElementById('rlm_tp3_r').value = data.config.rlm_tp3_r ?? '';
    document.getElementById('rlm_tp1_close_pct').value = data.config.rlm_tp1_close_pct ?? '';
    document.getElementById('rlm_tp2_close_pct').value = data.config.rlm_tp2_close_pct ?? '';
    document.getElementById('rlm_resolution').value = data.config.rlm_resolution || '';
    setResolutionField('vc_resolution', data.config.vc_resolution);
    document.getElementById('vc_ema_len').value = data.config.vc_ema_len ?? 9;
    document.getElementById('vc_source').value = data.config.vc_source || 'hlc3';
    document.getElementById('vc_anchor').value = data.config.vc_anchor || 'd';
    document.getElementById('vc_band_mult').value = data.config.vc_band_mult ?? 1;
    document.getElementById('vc_band_volume').checked = data.config.vc_band_volume !== false;
    document.getElementById('vc_direction_mode').value = data.config.vc_direction_mode || 'both';
    document.getElementById('vc_sl_buffer_pct').value = data.config.vc_sl_buffer_pct ?? 0;
    document.getElementById('vc_be_pct').value = data.config.vc_be_pct ?? 0;
    document.getElementById('vc_tp1_on').checked = !!data.config.vc_tp1_on;
    document.getElementById('vc_tp1_rr').value = data.config.vc_tp1_rr ?? 1;
    document.getElementById('vc_tp1_pct').value = data.config.vc_tp1_pct ?? 50;
    document.getElementById('vc_cross_min_pct').value = data.config.vc_cross_min_pct ?? 0;
    document.getElementById('vc_cross_confirm').value = data.config.vc_cross_confirm ?? 1;
    document.getElementById('vc_adx_min').value = data.config.vc_adx_min ?? 0;
    document.getElementById('vc_adx_len').value = data.config.vc_adx_len ?? 14;
    document.getElementById('vc_adx_directional').checked = !!data.config.vc_adx_directional;
    document.getElementById('vc_tp_mode').value = data.config.vc_tp_mode || 'kreuzung';
    document.getElementById('vc_wa_tf').value = data.config.vc_wa_tf || '';
    document.getElementById('vc_wa_src').value = data.config.vc_wa_src || 'close';
    document.getElementById('vc_wa_n1').value = data.config.vc_wa_n1 ?? 10;
    document.getElementById('vc_wa_n2').value = data.config.vc_wa_n2 ?? 21;
    document.getElementById('vc_wa_sig_len').value = data.config.vc_wa_sig_len ?? 4;
    document.getElementById('vc_wa_wave_scale').value = data.config.vc_wa_wave_scale ?? 1.35;
    document.getElementById('vc_wa_zone').value = data.config.vc_wa_zone ?? 0;
    document.getElementById('vc_tp_usd').value = data.config.vc_tp_usd ?? '';
    document.getElementById('rlm_direction_mode').value = data.config.rlm_direction_mode || 'both';
    document.getElementById('rlm_candle_type').value = data.config.rlm_candle_type || 'normal';
    document.getElementById('rlm_trend_filter').value = data.config.rlm_trend_filter || 'off';
    document.getElementById('rlm_trend_tf').value = data.config.rlm_trend_tf || '15m';
    document.getElementById('rlm_trend_mode').value = data.config.rlm_trend_mode || 'swing';
    document.getElementById('rlm_trend_ilen').value = data.config.rlm_trend_ilen ?? 4;
    document.getElementById('rlm_trend_slen').value = data.config.rlm_trend_slen ?? 50;
    document.getElementById('rlm_sl_mode').value = data.config.rlm_sl_mode || '';
    document.getElementById('rlm_be_after_tp1').value = String(data.config.rlm_be_after_tp1 !== false);
    document.getElementById('rlm_reverse').value = String(data.config.rlm_reverse !== false);


    setResolutionField('scalp_timeframe', data.config.scalp_timeframe);
    document.getElementById('scalp_vwap_length').value = data.config.scalp_vwap_length;
    document.getElementById('scalp_rsi_length').value = data.config.scalp_rsi_length;
    document.getElementById('scalp_rsi_upper').value = data.config.scalp_rsi_upper;
    document.getElementById('scalp_rsi_lower').value = data.config.scalp_rsi_lower;
    document.getElementById('scalp_docht_threshold').value = data.config.scalp_docht_threshold;
    document.getElementById('scalp_sl_mode').value = data.config.scalp_sl_mode;
    document.getElementById('scalp_sl_pct').value = data.config.scalp_sl_pct;
    document.getElementById('scalp_sl_usd').value = data.config.scalp_sl_usd;
    document.getElementById('scalp_max_nachkauf').value = data.config.scalp_max_nachkauf;
    document.getElementById('scalp_nachkauf_require_reversal').checked = !!data.config.scalp_nachkauf_require_reversal;
    document.getElementById('scalp_tp1_require_profit').checked = !!data.config.scalp_tp1_require_profit;
    document.getElementById('scalp_tp1_full_close').checked = !!data.config.scalp_tp1_full_close;
    document.getElementById('scalp_halfway_sl_enabled').checked = !!data.config.scalp_halfway_sl_enabled;
    document.getElementById('scalp_nachkauf_min_abstand_usd').value = data.config.scalp_nachkauf_min_abstand_usd;
    document.getElementById('scalp_nachkauf_min_candles').value = data.config.scalp_nachkauf_min_candles;
    document.getElementById('scalp_supertrend_filter_enabled').value = String(data.config.scalp_supertrend_filter_enabled);
    setResolutionField('scalp_supertrend_filter_resolution', data.config.scalp_supertrend_filter_resolution);
    document.getElementById('scalp_supertrend_filter_multiplier').value = data.config.scalp_supertrend_filter_multiplier;
    document.getElementById('scalp_supertrend_filter_atr_period').value = data.config.scalp_supertrend_filter_atr_period;
    document.getElementById('scalp_ms_trend_mode').value = data.config.scalp_ms_trend_mode || 'off';
    document.getElementById('scalp_ms_trend_tf').value = data.config.scalp_ms_trend_tf || '5m';
    document.getElementById('scalp_ms_trend_ilen').value = data.config.scalp_ms_trend_ilen || 4;
    document.getElementById('scalp_ms_trend_slen').value = data.config.scalp_ms_trend_slen || 50;
    setResolutionField('liq_timeframe', data.config.liq_timeframe);
    document.getElementById('liq_body_max_pct').value = data.config.liq_body_max_pct;
    document.getElementById('liq_max_levels').value = data.config.liq_max_levels;
    document.getElementById('liq_side_filter').value = String(data.config.liq_side_filter);
    document.getElementById('liq_dup_remove').value = String(data.config.liq_dup_remove);
    document.getElementById('liq_dup_tolerance_usd').value = data.config.liq_dup_tolerance_usd;
    document.getElementById('liq_entry_threshold_pct').value = data.config.liq_entry_threshold_pct;
    document.getElementById('liq_tp1_pct').value = data.config.liq_tp1_pct;
    document.getElementById('liq_tp2_pct').value = data.config.liq_tp2_pct;
    document.getElementById('liq_sl_usd').value = data.config.liq_sl_usd;
    document.getElementById('liq_tp1_require_profit').checked = !!data.config.liq_tp1_require_profit;
    document.getElementById('liq_max_nachkauf').value = data.config.liq_max_nachkauf;
    document.getElementById('liq_nachkauf_progress_pct').value = data.config.liq_nachkauf_progress_pct;
    setResolutionField('wa_timeframe', data.config.wa_timeframe);
    document.getElementById('wa_src').value = data.config.wa_src;
    document.getElementById('wa_n1').value = data.config.wa_n1;
    document.getElementById('wa_n2').value = data.config.wa_n2;
    document.getElementById('wa_sig_len').value = data.config.wa_sig_len;
    document.getElementById('wa_wave_scale').value = data.config.wa_wave_scale;
    document.getElementById('wa_zone1').value = data.config.wa_zone1;
    document.getElementById('wa_entry_mode').value = data.config.wa_entry_mode || 'zone';
    document.getElementById('wa_level').value = data.config.wa_level ?? 10;
    document.getElementById('wa_level_line').value = data.config.wa_level_line || 'signal';
    document.getElementById('wa_cross_zero').value = data.config.wa_cross_zero || 'off';
    document.getElementById('wa_signal_timing').value = data.config.wa_signal_timing || 'live';
    document.getElementById('wa_tp_cross_zero').value = data.config.wa_tp_cross_zero || 'off';
    document.getElementById('wa_max_nachkauf').value = data.config.wa_max_nachkauf;
    document.getElementById('wa_nachkauf_min_pct').value = data.config.wa_nachkauf_min_pct ?? 0;
    document.getElementById('wa_reverse_only_profit').checked = !!data.config.wa_reverse_only_profit;
    document.getElementById('wa_tp_mode').value = data.config.wa_tp_mode;
    document.getElementById('wa_ueberlauf_level').value = data.config.wa_ueberlauf_level;
    document.getElementById('wa_tp_usd').value = data.config.wa_tp_usd;
    document.getElementById('wa_sl_usd').value = data.config.wa_sl_usd;
    document.getElementById('wa_open_every').value = data.config.wa_open_every ?? 1;
    document.getElementById('wa_trend_mode').value = data.config.wa_trend_mode || 'off';
    document.getElementById('wa_trend_tf').value = data.config.wa_trend_tf || '1h';
    document.getElementById('wa_trend_ilen').value = data.config.wa_trend_ilen ?? 4;
    document.getElementById('wa_trend_slen').value = data.config.wa_trend_slen ?? 50;
    document.getElementById('ab_trend_filter_enabled').value = String(data.config.ab_trend_filter_enabled);
    setResolutionField('ab_trend_filter_resolution', data.config.ab_trend_filter_resolution);
    document.getElementById('ab_trend_filter_atr_period').value = data.config.ab_trend_filter_atr_period;
    document.getElementById('ab_trend_filter_multiplier').value = data.config.ab_trend_filter_multiplier;
    document.getElementById('ab_aso_filter_enabled').value = String(data.config.ab_aso_filter_enabled);
    document.getElementById('ab_aso_filter_length').value = data.config.ab_aso_filter_length;
    document.getElementById('ab_aso_filter_mode').value = data.config.ab_aso_filter_mode;
    document.getElementById('ab_aso_filter_confirm_bars').value = data.config.ab_aso_filter_confirm_bars;
    document.getElementById('grid_direction_mode').value = data.config.grid_direction_mode;
    document.getElementById('grid_mode').value = data.config.grid_mode;
    document.getElementById('grid_step_pct').value = data.config.grid_step_pct;
    document.getElementById('tp_step_pct').value = data.config.tp_step_pct;
    document.getElementById('grid_step_usd').value = data.config.grid_step_usd;
    document.getElementById('tp_step_usd').value = data.config.tp_step_usd;
    document.getElementById('max_nachkauf').value = data.config.max_nachkauf;
    document.getElementById('grid_sl_enabled').value = String(data.config.grid_sl_enabled);
    document.getElementById('grid_sl_manual_usd').value = data.config.grid_sl_manual_usd;
    document.getElementById('grid_anchor_follow_enabled').value = String(data.config.grid_anchor_follow_enabled);
    document.getElementById('grid_sl_cooldown_min').value = data.config.grid_sl_cooldown_min;
    document.getElementById('gs_step_notional_usd').value = data.config.gs_step_notional_usd;
    document.getElementById('gs_max_levels').value = data.config.gs_max_levels;
    document.getElementById('gs_step_pct').value = data.config.gs_step_pct;
    document.getElementById('gs_tp_usd').value = data.config.gs_tp_usd;
    document.getElementById('gs_flatten_usd').value = data.config.gs_flatten_usd;
    document.getElementById('gs_cooldown_min').value = data.config.gs_cooldown_min;
    document.getElementById('gs_anchor_follow_pct').value = data.config.gs_anchor_follow_pct;
    document.getElementById('gs_requote_ticks').value = data.config.gs_requote_ticks;
    document.getElementById('gs_max_open_orders').value = data.config.gs_max_open_orders;
    document.getElementById('gs_poll_seconds').value = data.config.gs_poll_seconds;
    document.getElementById('mm_notional_usd').value = data.config.mm_notional_usd;
    document.getElementById('mm_gamma').value = data.config.mm_gamma;
    document.getElementById('mm_k').value = data.config.mm_k;
    document.getElementById('mm_horizon_s').value = data.config.mm_horizon_s;
    document.getElementById('mm_vol_window_s').value = data.config.mm_vol_window_s;
    document.getElementById('mm_sigma_floor_bps').value = data.config.mm_sigma_floor_bps;
    document.getElementById('mm_min_half_spread_bps').value = data.config.mm_min_half_spread_bps;
    document.getElementById('mm_requote_bps').value = data.config.mm_requote_bps;
    document.getElementById('mm_snipe_bps').value = data.config.mm_snipe_bps;
    document.getElementById('mm_snipe_window_ms').value = data.config.mm_snipe_window_ms;
    document.getElementById('mm_snipe_pause_ms').value = data.config.mm_snipe_pause_ms;
    document.getElementById('mm_max_loss_usd').value = data.config.mm_max_loss_usd;
    document.getElementById('mm_pos_limit_usd').value = data.config.mm_pos_limit_usd;
    document.getElementById('mm_cb_avg_loss').value = data.config.mm_cb_avg_loss;
    document.getElementById('mm_cb_trades').value = data.config.mm_cb_trades;
    document.getElementById('mm_cb_pause_s').value = data.config.mm_cb_pause_s;
    document.getElementById('mm_stale_ms').value = data.config.mm_stale_ms;
    document.getElementById('mm_poll_seconds').value = data.config.mm_poll_seconds;
    document.getElementById('mm_sync_seconds').value = data.config.mm_sync_seconds;
    document.getElementById('mm_feed').value = data.config.mm_feed || 'futures';
    { const e=document.getElementById('gc_lower'); if(e && data.config.gc_lower!==undefined) e.value = data.config.gc_lower; }
    { const e=document.getElementById('gc_upper'); if(e && data.config.gc_upper!==undefined) e.value = data.config.gc_upper; }
    { const e=document.getElementById('gc_auto_pct'); if(e && data.config.gc_auto_pct!==undefined) e.value = data.config.gc_auto_pct; }
    { const e=document.getElementById('gc_levels'); if(e && data.config.gc_levels!==undefined) e.value = data.config.gc_levels; }
    { const e=document.getElementById('gc_size_usd'); if(e && data.config.gc_size_usd!==undefined) e.value = data.config.gc_size_usd; }
    { const e=document.getElementById('gc_max_lots'); if(e && data.config.gc_max_lots!==undefined) e.value = data.config.gc_max_lots; }
    { const e=document.getElementById('gc_open_each_side'); if(e && data.config.gc_open_each_side!==undefined) e.value = data.config.gc_open_each_side; }
    { const e=document.getElementById('gc_exit_orders'); if(e && data.config.gc_exit_orders!==undefined) e.value = data.config.gc_exit_orders; }
    { const e=document.getElementById('gc_stop_pct'); if(e && data.config.gc_stop_pct!==undefined) e.value = data.config.gc_stop_pct; }
    { const e=document.getElementById('gc_poll_seconds'); if(e && data.config.gc_poll_seconds!==undefined) e.value = data.config.gc_poll_seconds; }
    { const e=document.getElementById('gc_trend_mode'); if(e) e.value = data.config.gc_trend_mode || 'off'; }
    { const e=document.getElementById('gc_trend_tf'); if(e) e.value = data.config.gc_trend_tf || '1h'; }
    { const e=document.getElementById('gc_trend_ilen'); if(e) e.value = data.config.gc_trend_ilen ?? 4; }
    { const e=document.getElementById('gc_trend_slen'); if(e) e.value = data.config.gc_trend_slen ?? 50; }
    { const e=document.getElementById('gc_trend_on_flip'); if(e) e.value = data.config.gc_trend_on_flip || 'wait'; }
    { const e=document.getElementById('gc_initial_buy'); if(e) e.checked = !!data.config.gc_initial_buy; }
    { const e=document.getElementById('gc_direction'); if(e && data.config.gc_direction!==undefined) e.value = data.config.gc_direction; }
    { const e=document.getElementById('gc_spacing'); if(e && data.config.gc_spacing!==undefined) e.value = data.config.gc_spacing; }

    document.getElementById('grid_anchor_follow_pct').value = data.config.grid_anchor_follow_pct;
    document.getElementById('dry_run').value = String(data.config.dry_run);
    document.getElementById('binance_market_type').value = data.config.binance_market_type;
    document.getElementById('auto_reverse').value = String(data.config.auto_reverse);
    document.getElementById('g2_direction_mode').value = data.config.g2_direction_mode;
    document.getElementById('g2_mode').value = data.config.g2_mode;
    document.getElementById('g2_step_pct').value = data.config.g2_step_pct;
    document.getElementById('g2_tp_step_pct').value = data.config.g2_tp_step_pct;
    document.getElementById('g2_step_usd').value = data.config.g2_step_usd;
    document.getElementById('g2_tp_step_usd').value = data.config.g2_tp_step_usd;
    document.getElementById('g2_max_nachkauf').value = data.config.g2_max_nachkauf;
    document.getElementById('g2_sl_enabled').value = String(data.config.g2_sl_enabled);
    document.getElementById('g2_sl_mode').value = data.config.g2_sl_mode;
    document.getElementById('g2_sl_manual_usd').value = data.config.g2_sl_manual_usd;
    document.getElementById('g2_sl_pct').value = data.config.g2_sl_pct;
    document.getElementById('g2_anchor_follow_enabled').value = String(data.config.g2_anchor_follow_enabled);
    document.getElementById('g2_anchor_follow_pct').value = data.config.g2_anchor_follow_pct;
    document.getElementById('g2_auto_reverse').value = String(data.config.g2_auto_reverse);
    document.getElementById('g2_revisit_enabled').value = String(data.config.g2_revisit_enabled);
    document.getElementById('g2_revisit_rearm_pct').value = data.config.g2_revisit_rearm_pct;
    document.getElementById('g2_double_enabled').value = String(data.config.g2_double_enabled);
    document.getElementById('g2_size_multiplier').value = data.config.g2_size_multiplier;
    document.getElementById('g2_deviation_multiplier').value = data.config.g2_deviation_multiplier;
  }
  data.config = realConfig;
  updateModeFields();

  document.getElementById('abs-distances').innerText =
    `Aktuelle Abstände in $: Grid-Stufe ≈ ${gl.grid_step_abs ?? '-'} | TP-Stufe ≈ ${gl.tp_step_abs ?? '-'}`;

  const hist = data.price_history || [];
  const labels = hist.map(p => new Date(p.ts).toLocaleTimeString());
  const prices = hist.map(p => p.price);
  const n = labels.length;

  const datasets = [{ label: 'Preis', data: prices, borderColor:'#60a5fa', pointRadius:0, borderWidth:2 }];
  if (gl.anchor) datasets.push({ label:'Anker', data: Array(n).fill(gl.anchor), borderColor:'#9ca3af', borderDash:[4,4], pointRadius:0, borderWidth:1 });
  if (gl.tp_price) datasets.push({ label:'TP', data: Array(n).fill(gl.tp_price), borderColor:'#4ade80', borderDash:[6,3], pointRadius:0, borderWidth:1 });
  if (gl.next_nachkauf_price) datasets.push({ label:'Nächster Nachkauf', data: Array(n).fill(gl.next_nachkauf_price), borderColor:'#f87171', borderDash:[6,3], pointRadius:0, borderWidth:1 });
  if (gl.next_entry_long) datasets.push({ label:'Entry Long ab', data: Array(n).fill(gl.next_entry_long), borderColor:'#4ade80', borderDash:[2,2], pointRadius:0, borderWidth:1 });
  if (gl.next_entry_short) datasets.push({ label:'Entry Short ab', data: Array(n).fill(gl.next_entry_short), borderColor:'#f87171', borderDash:[2,2], pointRadius:0, borderWidth:1 });

  // Scalp VWAP OBV RSI: Mittellinie (=TP1) + obere/untere TP2-Baender als Verlauf ueber die Zeit
  // einblenden (nicht als starre Linie wie bei Grid oben, weil sich die Baender mit jeder neu
  // geschlossenen Kerze verschieben), plus die tatsaechlichen Einstiege als Marker im Kursverlauf.
  if (data.config.entry_mode === 'scalp_vwap_obv_rsi') {
    const bandHist = (data.scalp_band_history || []).slice().sort((a, b) => a.ts - b.ts);
    const lookupBand = (ts, key) => {
      let val = null;
      for (const b of bandHist) {
        if (b.ts <= ts) val = b[key]; else break;
      }
      return val;
    };
    datasets.push({ label:'Mittellinie (TP1)', data: hist.map(p => lookupBand(p.ts, 'mean')), borderColor:'#facc15', borderDash:[5,3], pointRadius:0, borderWidth:1.5, spanGaps:true });
    datasets.push({ label:'TP2 oben', data: hist.map(p => lookupBand(p.ts, 'upper')), borderColor:'#4ade80', borderDash:[3,3], pointRadius:0, borderWidth:1, spanGaps:true });
    datasets.push({ label:'TP2 unten', data: hist.map(p => lookupBand(p.ts, 'lower')), borderColor:'#f87171', borderDash:[3,3], pointRadius:0, borderWidth:1, spanGaps:true });

    // Trigger-Preis (Binance-Live, siehe scalp_poll_loop) als eigene Linie - WEICHT vom Lighter-
    // Preis oben ab und ist der Preis, an dem SL/TP tatsaechlich ausgeloest werden. Ohne diese
    // Linie sieht ein Trigger im Chart faelschlich aus wie "Preis hat die Linie nicht beruehrt".
    const scalpPriceHist = (data.scalp_price_history || []).slice().sort((a, b) => a.ts - b.ts);
    const lookupPrice = (ts) => {
      let val = null;
      for (const p of scalpPriceHist) {
        if (p.ts <= ts) val = p.price; else break;
      }
      return val;
    };
    datasets.push({ label:'Preis (Binance-Live, Trigger)', data: hist.map(p => lookupPrice(p.ts)), borderColor:'#c084fc', pointRadius:0, borderWidth:1.5, spanGaps:true });

    const scalpEntries = data.current_position_entries || [];
    const entryArr = Array(n).fill(null);
    scalpEntries.forEach(e => {
      const eTs = new Date(e.time).getTime();
      let bestIdx = -1, bestDiff = Infinity;
      hist.forEach((p, i) => {
        const d = Math.abs(p.ts - eTs);
        if (d < bestDiff) { bestDiff = d; bestIdx = i; }
      });
      if (bestIdx >= 0) entryArr[bestIdx] = e.price;
    });
    datasets.push({ label:'Einstiege', data: entryArr, borderColor:'#60a5fa', backgroundColor:'#facc15', pointRadius:6, pointStyle:'triangle', showLine:false });
  }

  try {
    const resSelect = document.getElementById('quad-stoch-resolution-select');
    if (resSelect && document.activeElement !== resSelect) {
      resSelect.value = data.config.quad_stoch_resolution || '1m';
    }
    const qHist = data.quad_stoch_history || [];
    if (qHist.length > 0) {
      const qLabels = qHist.map(p => new Date(p.ts).toLocaleTimeString());
      const qDatasets = [
        { label:'Stoch 1 (9,3)', data: qHist.map(p=>p.s1), borderColor:'#f87171', pointRadius:0, borderWidth:2 },
        { label:'Stoch 2 (14,3)', data: qHist.map(p=>p.s2), borderColor:'#4ade80', pointRadius:0, borderWidth:1 },
        { label:'Stoch 3 (40,4)', data: qHist.map(p=>p.s3), borderColor:'#22d3ee', pointRadius:0, borderWidth:1 },
        { label:'Stoch 4 (60,10)', data: qHist.map(p=>p.s4), borderColor:'#e879f9', pointRadius:0, borderWidth:1 },
        { label:'Überkauft', data: Array(qHist.length).fill(80), borderColor:'#6b7280', borderDash:[4,4], pointRadius:0, borderWidth:1 },
        { label:'Überverkauft', data: Array(qHist.length).fill(20), borderColor:'#6b7280', borderDash:[4,4], pointRadius:0, borderWidth:1 },
      ];
      const qCanvas = document.getElementById('quadStochChart');
      if (qCanvas) {
        if (!quadStochChart) {
          quadStochChart = new Chart(qCanvas, {
            type: 'line',
            data: { labels: qLabels, datasets: qDatasets },
            options: {
              responsive:true, maintainAspectRatio:false, animation:false,
              scales: { x:{ display:false }, y:{ min:0, max:100, ticks:{color:'#6d5f50'} } },
              plugins:{legend:{labels:{color:'#e5e7eb', boxWidth:10, font:{size:10}}}}
            }
          });
          requestAnimationFrame(() => quadStochChart && quadStochChart.resize());
        } else {
          quadStochChart.data.labels = qLabels;
          quadStochChart.data.datasets = qDatasets;
          quadStochChart.update('none');
        }
      }
    }
  } catch (e) {
    console.error('Quad-Stochastic-Chart-Fehler:', e);
  }

  try {
    const entries = (data.current_position_entries || []).slice().reverse();
    document.getElementById('entries-debug').innerText = entries.length ? `(${entries.length} bisher)` : '';
    const fmtTime2 = (iso) => iso ? new Date(iso).toLocaleString('de-DE', {day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}) : '-';
    document.querySelector('#entries-table tbody').innerHTML = entries.map(e => `
      <tr><td>${fmtTime2(e.time)}</td><td>${e.stufe}</td><td>${e.price}</td><td>${e.size}</td><td>${e.is_add_on ? 'Nachkauf' : 'Ersteinstieg'}</td></tr>
    `).join('') || '<tr><td colspan="5" style="color:var(--text-dim);">Aktuell keine offene Position</td></tr>';
  } catch (e) {
    console.error('Nachkauf-Tabelle-Fehler:', e);
    const dbg = document.getElementById('entries-debug');
    if (dbg) dbg.innerText = `(Fehler: ${e})`;
  }

  try {
    const trades = (data.trade_log || []).slice(-15).reverse();
    document.getElementById('trades-debug').innerText = '';
    const fmtTime = (iso) => iso ? new Date(iso).toLocaleString('de-DE', {day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}) : '-';
    document.querySelector('#trades-table tbody').innerHTML = trades.map(t => `
      <tr><td>${fmtTime(t.opened_at)}</td><td>${fmtTime(t.closed_at)}</td><td>${t.side}</td><td>${t.avg_entry}</td><td>${t.exit}</td><td>${t.entries}</td><td>${t.reason ?? '-'}</td>
      <td class="${t.pnl_usd>=0?'green':'red'}" title="${t.pnl_estimated ? 'Außerhalb des Bots geschlossen - PnL aus dem letzten bekannten Kurs geschätzt' : ''}">${t.pnl_estimated ? 'ca. ' : ''}${t.pnl_usd}</td></tr>
    `).join('') || '<tr><td colspan="8" style="color:var(--text-dim);">Noch keine abgeschlossenen Trades</td></tr>';
  } catch (e) {
    console.error('Trade-Tabelle-Fehler:', e);
    const dbg = document.getElementById('trades-debug');
    if (dbg) dbg.innerText = `(Fehler: ${e})`;
  }
}

function buildConfigPayload() {
  return {
    margin: parseFloat(document.getElementById('margin').value),
    leverage: parseInt(document.getElementById('leverage').value),
    entry_mode: document.getElementById('entry_mode').value,
    trade_account: document.getElementById('trade_account').value,
    ab_preset: document.getElementById('ab_preset').value,
    ab_resolution: getResolutionField('ab_resolution'),
    ab_lookback: parseInt(document.getElementById('ab_lookback').value),
    ab_fast_len: parseInt(document.getElementById('ab_fast_len').value),
    ab_slow_len: parseInt(document.getElementById('ab_slow_len').value),
    ab_rsi_len: parseInt(document.getElementById('ab_rsi_len').value),
    ab_rsi_gate: parseFloat(document.getElementById('ab_rsi_gate').value),
    ab_use_volume: document.getElementById('ab_use_volume').value === 'true',
    ab_vol_mult: parseFloat(document.getElementById('ab_vol_mult').value),
    ab_direction_mode: document.getElementById('ab_direction_mode').value,
    ab_exit_mode: document.getElementById('ab_exit_mode').value,
    ab_sl_enabled: document.getElementById('ab_sl_enabled').value === 'true',
    ab_be_enabled: document.getElementById('ab_be_enabled').value === 'true',
    ab_be_trigger_usd: parseFloat(document.getElementById('ab_be_trigger_usd').value),
    ab_atr_len: parseInt(document.getElementById('ab_atr_len').value),
    ab_atr_mult: parseFloat(document.getElementById('ab_atr_mult').value),
    ab_r1: parseFloat(document.getElementById('ab_r1').value),
    ab_r2: parseFloat(document.getElementById('ab_r2').value),
    ab_r3: parseFloat(document.getElementById('ab_r3').value),
    ab_tp1_close_pct: parseFloat(document.getElementById('ab_tp1_close_pct').value),
    ab_tp2_close_pct: parseFloat(document.getElementById('ab_tp2_close_pct').value),
    ab_sl_to_breakeven_on_tp1: document.getElementById('ab_sl_to_breakeven_on_tp1').value === 'true',
    ab_sl_to_tp1_on_tp2: document.getElementById('ab_sl_to_tp1_on_tp2').value === 'true',
    ab_sl_manual_usd: parseFloat(document.getElementById('ab_sl_manual_usd').value),
    ab_sl_cooldown_seconds: parseFloat(document.getElementById('ab_sl_cooldown_seconds').value),
    ab_use_heikin_ashi: document.getElementById('ab_use_heikin_ashi').value === 'true',
    er_resolution: getResolutionField('er_resolution'),
    er_ema_len: parseInt(document.getElementById('er_ema_len').value),
    er_rsi_len: parseInt(document.getElementById('er_rsi_len').value),
    er_rsi_mid: parseFloat(document.getElementById('er_rsi_mid').value),
    er_invert: document.getElementById('er_invert').value === 'true',
    er_direction_mode: document.getElementById('er_direction_mode').value,
    er_exit_mode: document.getElementById('er_exit_mode').value,
    er_sl_lookback: parseInt(document.getElementById('er_sl_lookback').value),
    er_sl_buffer_pct: parseFloat(document.getElementById('er_sl_buffer_pct').value),
    er_tp_mode: document.getElementById('er_tp_mode').value,
    er_tp_step_usd: parseFloat(document.getElementById('er_tp_step_usd').value),
    er_tp_step_atr_mult: parseFloat(document.getElementById('er_tp_step_atr_mult').value),
    er_atr_len: parseInt(document.getElementById('er_atr_len').value),
    er_tp1_close_pct: parseFloat(document.getElementById('er_tp1_close_pct').value),
    er_tp2_close_pct: parseFloat(document.getElementById('er_tp2_close_pct').value),
    er_sl_to_breakeven_on_tp1: document.getElementById('er_sl_to_breakeven_on_tp1').value === 'true',
    er_sl_to_tp1_on_tp2: document.getElementById('er_sl_to_tp1_on_tp2').value === 'true',
    er_sl_cooldown_seconds: parseFloat(document.getElementById('er_sl_cooldown_seconds').value),
    mt_resolution: getResolutionField('mt_resolution'),
    mt_use_b1: document.getElementById('mt_use_b1').value === 'true',
    mt_block1: document.getElementById('mt_block1').value,
    mt_use_b2: document.getElementById('mt_use_b2').value === 'true',
    mt_block2: document.getElementById('mt_block2').value,
    mt_use_b3: document.getElementById('mt_use_b3').value === 'true',
    mt_block3: document.getElementById('mt_block3').value,
    mt_n1: parseInt(document.getElementById('mt_n1').value),
    mt_n2: parseInt(document.getElementById('mt_n2').value),
    mt_sig: parseInt(document.getElementById('mt_sig').value),
    mt_scale: parseFloat(document.getElementById('mt_scale').value),
    mt_src: document.getElementById('mt_src').value,
    mt_spread_full: parseFloat(document.getElementById('mt_spread_full').value),
    mt_signal_mode: document.getElementById('mt_signal_mode').value,
    mt_confirm_bars: parseInt(document.getElementById('mt_confirm_bars').value) || 1,
    mt_red_below: parseFloat(document.getElementById('mt_red_below').value),
    mt_green_above: parseFloat(document.getElementById('mt_green_above').value),
    mt_buy_level: parseFloat(document.getElementById('mt_buy_level').value),
    mt_sell_level: parseFloat(document.getElementById('mt_sell_level').value),
    mt_lookback: parseInt(document.getElementById('mt_lookback').value),
    mt_use_accel: document.getElementById('mt_use_accel').value === 'true',
    mt_accel: parseFloat(document.getElementById('mt_accel').value),
    mt_force_change: document.getElementById('mt_force_change').value === 'true',
    mt_direction_mode: document.getElementById('mt_direction_mode').value,
    mt_exit_mode: document.getElementById('mt_exit_mode').value,
    mt_sl_usd: parseFloat(document.getElementById('mt_sl_usd').value) || 0,
    mt_tp_usd: parseFloat(document.getElementById('mt_tp_usd').value) || 0,
    mt_tp1_close_pct: parseFloat(document.getElementById('mt_tp1_close_pct').value),
    mt_tp2_close_pct: parseFloat(document.getElementById('mt_tp2_close_pct').value),
    mt_sl_to_breakeven_on_tp1: document.getElementById('mt_sl_to_breakeven_on_tp1').value === 'true',
    mt_sl_to_tp1_on_tp2: document.getElementById('mt_sl_to_tp1_on_tp2').value === 'true',
    mt_sl_cooldown_seconds: parseFloat(document.getElementById('mt_sl_cooldown_seconds').value),

    pm_resolution: getResolutionField('pm_resolution'),
    pm_len: parseInt(document.getElementById('pm_len').value) || 45,
    pm_long: parseFloat(document.getElementById('pm_long').value),
    pm_short: parseFloat(document.getElementById('pm_short').value),
    pm_direction_mode: document.getElementById('pm_direction_mode').value,
    pm_sl_usd: parseFloat(document.getElementById('pm_sl_usd').value) || 0,
    pm_tp_usd: parseFloat(document.getElementById('pm_tp_usd').value) || 0,
    pm_trail_usd: parseFloat(document.getElementById('pm_trail_usd').value) || 0,
    pm_sl_cooldown_seconds: parseFloat(document.getElementById('pm_sl_cooldown_seconds').value),
    sa_resolution: getResolutionField('sa_resolution'),
    sa_start: parseFloat(document.getElementById('sa_start').value) || 0.02,
    sa_inc: parseFloat(document.getElementById('sa_inc').value) || 0.02,
    sa_max: parseFloat(document.getElementById('sa_max').value) || 0.2,
    sa_ema_len: parseInt(document.getElementById('sa_ema_len').value) || 10,
    sa_max_bars: parseInt(document.getElementById('sa_max_bars').value) || 3,
    sa_direction_mode: document.getElementById('sa_direction_mode').value,
    sa_exit_on_flip: document.getElementById('sa_exit_on_flip').checked,
    sa_be_on: document.getElementById('sa_be_on').checked,
    sa_be_usd: parseFloat(document.getElementById('sa_be_usd').value) || 0,
    sa_trail_on: document.getElementById('sa_trail_on').checked,
    sa_trail_start_usd: parseFloat(document.getElementById('sa_trail_start_usd').value) || 0,
    sa_trail_usd: parseFloat(document.getElementById('sa_trail_usd').value) || 0,
    sa_sl_usd: parseFloat(document.getElementById('sa_sl_usd').value) || 0,
    sa_tp_usd: parseFloat(document.getElementById('sa_tp_usd').value) || 0,
    dv_resolution: getResolutionField('dv_resolution'),
    dv_sens: parseFloat(document.getElementById('dv_sens').value) || 7,
    dv_direction_mode: document.getElementById('dv_direction_mode').value,
    dv_exit_mode: document.getElementById('dv_exit_mode').value,
    dv_sl_usd: parseFloat(document.getElementById('dv_sl_usd').value) || 0,
    dv_tp_usd: parseFloat(document.getElementById('dv_tp_usd').value) || 0,
    dv_trail_usd: parseFloat(document.getElementById('dv_trail_usd').value) || 0,
    dv_invert: document.getElementById('dv_invert').checked,
    dv_sl_cooldown_seconds: parseFloat(document.getElementById('dv_sl_cooldown_seconds').value),
    zl_resolution: getResolutionField('zl_resolution'),
    zl_length: parseInt(document.getElementById('zl_length').value) || 70,
    zl_mult: parseFloat(document.getElementById('zl_mult').value) || 1.2,
    zl_entry_mode: document.getElementById('zl_entry_mode').value,
    zl_direction_mode: document.getElementById('zl_direction_mode').value,
    zl_be_usd: parseFloat(document.getElementById('zl_be_usd').value) || 0,
    zl_trail_usd: parseFloat(document.getElementById('zl_trail_usd').value) || 0,
    zl_trail_start_usd: parseFloat(document.getElementById('zl_trail_start_usd').value) || 0,
    zl_ema_on: document.getElementById('zl_ema_on').checked,
    zl_ema_len: parseInt(document.getElementById('zl_ema_len').value) || 50,
    zl_ema_tf: document.getElementById('zl_ema_tf').value,
    zl_adx_min: parseFloat(document.getElementById('zl_adx_min').value) || 0,
    zl_adx_len: parseInt(document.getElementById('zl_adx_len').value) || 14,
    zl_adx_directional: document.getElementById('zl_adx_directional').checked,
    zl_invert: document.getElementById('zl_invert').checked,
    zl_wf_on: document.getElementById('zl_wf_on').checked,
    zl_wf_zone: parseFloat(document.getElementById('zl_wf_zone').value) || 0,
    zl_wf_bars: parseInt(document.getElementById('zl_wf_bars').value) || 10,
    zl_exit_mode: document.getElementById('zl_exit_mode').value,
    zl_flip_on_exit: document.getElementById('zl_flip_on_exit').checked,
    zl_sl_mode: document.getElementById('zl_sl_mode').value,
    zl_sl_trail: document.getElementById('zl_sl_trail').checked,
    zl_sl_usd: parseFloat(document.getElementById('zl_sl_usd').value) || 0,
    zl_tp1_usd: parseFloat(document.getElementById('zl_tp1_usd').value) || 0,
    zl_tp1_pct: parseFloat(document.getElementById('zl_tp1_pct').value) || 0,
    zl_tp2_usd: parseFloat(document.getElementById('zl_tp2_usd').value) || 0,
    zl_tp2_pct: parseFloat(document.getElementById('zl_tp2_pct').value) || 0,
    gq_resolution: getResolutionField('gq_resolution'),
    gq_htf_resolution: document.getElementById('gq_htf_resolution').value,
    gq_rsi_len: parseInt(document.getElementById('gq_rsi_len').value) || 50,
    gq_ma_len: parseInt(document.getElementById('gq_ma_len').value) || 8,
    gq_buy_level: parseFloat(document.getElementById('gq_buy_level').value),
    gq_sell_level: parseFloat(document.getElementById('gq_sell_level').value),
    gq_direction_mode: document.getElementById('gq_direction_mode').value,
    gq_atr_len: parseInt(document.getElementById('gq_atr_len').value) || 14,
    gq_entry_cond: document.getElementById('gq_entry_cond').value,
    gq_exit_mode: document.getElementById('gq_exit_mode').value,
    gq_sl_mult: parseFloat(document.getElementById('gq_sl_mult').value) || 1,
    gq_tp1_rr: parseFloat(document.getElementById('gq_tp1_rr').value) || 1,
    gq_tp1_pct: Number.isFinite(parseFloat(document.getElementById('gq_tp1_pct').value)) ? parseFloat(document.getElementById('gq_tp1_pct').value) : 50,
    gq_sl_cooldown_seconds: parseFloat(document.getElementById('gq_sl_cooldown_seconds').value),
    pa_resolution: getResolutionField('pa_resolution'),
    pa_period1: parseInt(document.getElementById('pa_period1').value) || 27,
    pa_mult1: parseFloat(document.getElementById('pa_mult1').value) || 9.1,
    pa_period2: parseInt(document.getElementById('pa_period2').value) || 55,
    pa_mult2: parseFloat(document.getElementById('pa_mult2').value) || 1.3,
    pa_direction_mode: document.getElementById('pa_direction_mode').value,
    pa_wt_exit_enabled: document.getElementById('pa_wt_exit_enabled').value === 'true',
    pa_wt_level: parseFloat(document.getElementById('pa_wt_level').value) || 53,
    pa_sl_usd: parseFloat(document.getElementById('pa_sl_usd').value) || 0,
    pa_tp_usd: parseFloat(document.getElementById('pa_tp_usd').value) || 0,
    pa_sl_cooldown_seconds: parseFloat(document.getElementById('pa_sl_cooldown_seconds').value),
    we_resolution: getResolutionField('we_resolution'),
    we_ema_len: parseInt(document.getElementById('we_ema_len').value) || 9,
    we_fast_len: parseInt(document.getElementById('we_fast_len').value) || 20,
    we_slow_len: parseInt(document.getElementById('we_slow_len').value) || 40,
    we_channel_len: parseInt(document.getElementById('we_channel_len').value) || 20,
    we_dead_len: parseInt(document.getElementById('we_dead_len').value) || 100,
    we_sensitivity: parseFloat(document.getElementById('we_sensitivity').value) || 150,
    we_bb_mult: parseFloat(document.getElementById('we_bb_mult').value) || 2.0,
    we_dead_mult: parseFloat(document.getElementById('we_dead_mult').value) || 3.7,
    we_zone_tf: document.getElementById('we_zone_tf').value,
    we_zone_mode: document.getElementById('we_zone_mode').value,
    we_exit_mode: document.getElementById('we_exit_mode').value,
    we_direction_mode: document.getElementById('we_direction_mode').value,
    we_sl_usd: parseFloat(document.getElementById('we_sl_usd').value) || 0,
    we_tp_usd: parseFloat(document.getElementById('we_tp_usd').value) || 0,
    we_sl_cooldown_seconds: parseFloat(document.getElementById('we_sl_cooldown_seconds').value),
    wd_resolution: getResolutionField('wd_resolution'),
    wd_n1: parseInt(document.getElementById('wd_n1').value) || 10,
    wd_n2: parseInt(document.getElementById('wd_n2').value) || 21,
    wd_sig_len: parseInt(document.getElementById('wd_sig_len').value) || 4,
    wd_pivot_left: parseInt(document.getElementById('wd_pivot_left').value) || 5,
    wd_pivot_right: parseInt(document.getElementById('wd_pivot_right').value) || 3,
    wd_min_range: parseInt(document.getElementById('wd_min_range').value) || 5,
    wd_max_range: parseInt(document.getElementById('wd_max_range').value) || 60,
    wd_wave_scale: parseFloat(document.getElementById('wd_wave_scale').value) || 1.35,
    wd_div_ob: parseFloat(document.getElementById('wd_div_ob').value),
    wd_exit_zone: parseFloat(document.getElementById('wd_exit_zone').value),
    wd_entry_type: document.getElementById('wd_entry_type').value,
    wd_cross_zone: parseFloat(document.getElementById('wd_cross_zone').value) || 0,
    wd_max_entries: parseInt(document.getElementById('wd_max_entries').value) || 1,
    wd_profit_only_close: document.getElementById('wd_profit_only_close').value === 'true',
    wd_add_dist_pct: parseFloat(document.getElementById('wd_add_dist_pct').value) || 0,
    wd_add_dist_dir: document.getElementById('wd_add_dist_dir').value,
    wd_tp_mode: document.getElementById('wd_tp_mode').value,
    wd_tp1_usd: parseFloat(document.getElementById('wd_tp1_usd').value) || 0, wd_tp2_usd: parseFloat(document.getElementById('wd_tp2_usd').value) || 0, wd_tp3_usd: parseFloat(document.getElementById('wd_tp3_usd').value) || 0,
    wd_tp1_pct: parseFloat(document.getElementById('wd_tp1_pct').value) || 33, wd_tp2_pct: parseFloat(document.getElementById('wd_tp2_pct').value) || 33,
    wd_be_after_tp1: document.getElementById('wd_be_after_tp1').value === 'true',
    wd_sl_to_tp1_on_tp2: document.getElementById('wd_sl_to_tp1_on_tp2').value === 'true',
    wd_div_os: parseFloat(document.getElementById('wd_div_os').value),
    wd_src: document.getElementById('wd_src').value,
    wd_line: document.getElementById('wd_line').value,
    wd_exit_mode: document.getElementById('wd_exit_mode').value,
    wd_direction_mode: document.getElementById('wd_direction_mode').value,
    wd_use_regular: document.getElementById('wd_use_regular').value === 'true',
    wd_use_hidden: document.getElementById('wd_use_hidden').value === 'true',
    ar_resolution: getResolutionField('ar_resolution'),
    gb_resolution: getResolutionField('gb_resolution'),
    gb_level: document.getElementById('gb_level').value,
    gb_invert: document.getElementById('gb_invert').value === 'true',
    gb_wf_on: document.getElementById('gb_wf_on').value === 'true',
    gb_wf_tf: document.getElementById('gb_wf_tf').value,
    gb_wf_line: document.getElementById('gb_wf_line').value,
    gb_wf_n1: parseInt(document.getElementById('gb_wf_n1').value) || 10,
    gb_wf_n2: parseInt(document.getElementById('gb_wf_n2').value) || 21,
    gb_wf_sig: parseInt(document.getElementById('gb_wf_sig').value) || 4,
    gb_wf_scale: parseFloat(document.getElementById('gb_wf_scale').value) || 1.35,
    gg_direction: document.getElementById('gg_direction').value,
    gg_level: document.getElementById('gg_level').value,
    gg_width: parseFloat(document.getElementById('gg_width').value) || 0.1,
    gg_fine_shift: parseInt(document.getElementById('gg_fine_shift').value) || 0,
    gg_max_entries: parseInt(document.getElementById('gg_max_entries').value) || 5,
    gg_min_profit_usd: parseFloat(document.getElementById('gg_min_profit_usd').value) || 0,
    gg_sl_usd: parseFloat(document.getElementById('gg_sl_usd').value) || 0,
    gg_resolution: document.getElementById('gg_resolution').value,
    ea_resolution: getResolutionField('ea_resolution'),
    ea_ema_len: parseInt(document.getElementById('ea_ema_len').value) || 9,
    ea_lookback: parseInt(document.getElementById('ea_lookback').value) || 3,
    ea_factor: parseFloat(document.getElementById('ea_factor').value) || 10,
    ea_entry_deg: parseFloat(document.getElementById('ea_entry_deg').value) || 75,
    ea_exit_deg: parseFloat(document.getElementById('ea_exit_deg').value) || 0,
    ea_atr_len: parseInt(document.getElementById('ea_atr_len').value) || 14,
    ea_direction: document.getElementById('ea_direction').value,
    ea_invert: document.getElementById('ea_invert').value,
    ea_exit_mode: document.getElementById('ea_exit_mode').value,
    ea_sl_usd: parseFloat(document.getElementById('ea_sl_usd').value) || 0,
    ea_tp_usd: parseFloat(document.getElementById('ea_tp_usd').value) || 0,
    ea_instant: document.getElementById('ea_instant').value,
    ea_alternate: document.getElementById('ea_alternate').value,
    ea_heikin: document.getElementById('ea_heikin').value,
    hk_resolution: getResolutionField('hk_resolution'),
    rz_resolution: getResolutionField('rz_resolution'),
    ph_resolution: getResolutionField('ph_resolution'),
    et_resolution: getResolutionField('et_resolution'),
    ...Object.fromEntries(ET_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(ET_SEL.map(id => [id, document.getElementById(id).value])),
    ...Object.fromEntries(TM_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(TM_SEL.map(id => [id, document.getElementById(id).value])),
    ...Object.fromEntries(PH_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(PH_SEL.map(id => [id, document.getElementById(id).value])),
    bk_resolution: getResolutionField('bk_resolution'),
    ...Object.fromEntries(BK_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(BK_SEL.map(id => [id, document.getElementById(id).value])),
    ...Object.fromEntries(RZ_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(RZ_SEL.map(id => [id, document.getElementById(id).value])),
    ...Object.fromEntries(HK_NUM.map(id => [id, parseFloat(document.getElementById(id).value) || 0])),
    ...Object.fromEntries(HK_SEL.map(id => [id, document.getElementById(id).value])),
    ea_always_in: document.getElementById('ea_always_in').value,
    ea_tp_mode: document.getElementById('ea_tp_mode').value,
    ea_tp1_usd: parseFloat(document.getElementById('ea_tp1_usd').value) || 0,
    ea_tp2_usd: parseFloat(document.getElementById('ea_tp2_usd').value) || 0,
    ea_tp3_usd: parseFloat(document.getElementById('ea_tp3_usd').value) || 0,
    ea_tp1_pct: parseFloat(document.getElementById('ea_tp1_pct').value) || 33,
    ea_tp2_pct: parseFloat(document.getElementById('ea_tp2_pct').value) || 33,
    ea_be_trigger_usd: parseFloat(document.getElementById('ea_be_trigger_usd').value) || 0,
    ea_be_plus_usd: parseFloat(document.getElementById('ea_be_plus_usd').value) || 0,
    ea_be_deg: parseFloat(document.getElementById('ea_be_deg').value) || 0,
    ea_be_after_tp1: document.getElementById('ea_be_after_tp1').value,
    ea_sl_to_tp1_on_tp2: document.getElementById('ea_sl_to_tp1_on_tp2').value,
    gb_ema_len: parseInt(document.getElementById('gb_ema_len').value) || 9,
    gb_only_flip: document.getElementById('gb_only_flip').value === 'true',
    gb_instant: document.getElementById('gb_instant').value === 'true',
    gb_real_entry: document.getElementById('gb_real_entry').value === 'true',
    gb_sl_fill: document.getElementById('gb_sl_fill').value === 'true',
    gb_fine_shift: parseInt(document.getElementById('gb_fine_shift').value) || 0,
    gb_width: parseFloat(document.getElementById('gb_width').value) || 1,
    gb_exit_mode: document.getElementById('gb_exit_mode').value,
    gb_direction_mode: document.getElementById('gb_direction_mode').value,
    gb_sl_usd: parseFloat(document.getElementById('gb_sl_usd').value) || 0,
    gb_be_trigger_usd: parseFloat(document.getElementById('gb_be_trigger_usd').value) || 0,
    gb_be_plus_usd: parseFloat(document.getElementById('gb_be_plus_usd').value) || 0,
    gb_sl_line: document.getElementById('gb_sl_line').value === 'true',
    gb_always_in: document.getElementById('gb_always_in').value,
    gb_sl_line_buf_usd: parseFloat(document.getElementById('gb_sl_line_buf_usd').value) || 0,
    gb_tp_mode: document.getElementById('gb_tp_mode').value,
    gb_tp_usd: parseFloat(document.getElementById('gb_tp_usd').value) || 0,
    gb_tp1_usd: parseFloat(document.getElementById('gb_tp1_usd').value) || 0,
    gb_tp1_pct: parseFloat(document.getElementById('gb_tp1_pct').value) || 33,
    gb_tp2_usd: parseFloat(document.getElementById('gb_tp2_usd').value) || 0,
    gb_tp2_pct: parseFloat(document.getElementById('gb_tp2_pct').value) || 33,
    gb_tp3_usd: parseFloat(document.getElementById('gb_tp3_usd').value) || 0,
    gb_be_after_tp1: document.getElementById('gb_be_after_tp1').value === 'true',
    gb_sl_to_tp1_on_tp2: document.getElementById('gb_sl_to_tp1_on_tp2').value === 'true',
    gb_sl_cooldown_seconds: parseFloat(document.getElementById('gb_sl_cooldown_seconds').value),
    ar_atr_len: parseInt(document.getElementById('ar_atr_len').value) || 14,
    ar_center_inf: parseFloat(document.getElementById('ar_center_inf').value) || 0.35,
    ar_territory_inf: parseFloat(document.getElementById('ar_territory_inf').value) || 0.45,
    ar_shock: parseFloat(document.getElementById('ar_shock').value) || 2,
    ar_drive_len: parseInt(document.getElementById('ar_drive_len').value) || 20,
    ar_persist_len: parseInt(document.getElementById('ar_persist_len').value) || 13,
    ar_min_migration: parseFloat(document.getElementById('ar_min_migration').value) || 0.03,
    ar_persist_inf: parseFloat(document.getElementById('ar_persist_inf').value) || 0.4,
    ar_reversal_thr: parseFloat(document.getElementById('ar_reversal_thr').value) || 0.19,
    ar_overlap_len: parseInt(document.getElementById('ar_overlap_len').value) || 2,
    ar_overlap_prot: parseFloat(document.getElementById('ar_overlap_prot').value) || 0.25,
    ar_be_trigger_usd: parseFloat(document.getElementById('ar_be_trigger_usd').value) || 0,
    ar_trail_start_usd: parseFloat(document.getElementById('ar_trail_start_usd').value) || 0,
    ar_trail_usd: parseFloat(document.getElementById('ar_trail_usd').value) || 0,
    ar_tp1_usd: parseFloat(document.getElementById('ar_tp1_usd').value) || 0,
    ar_tp2_usd: parseFloat(document.getElementById('ar_tp2_usd').value) || 0,
    ar_tp3_usd: parseFloat(document.getElementById('ar_tp3_usd').value) || 0,
    ar_tp1_pct: parseFloat(document.getElementById('ar_tp1_pct').value) || 33,
    ar_tp2_pct: parseFloat(document.getElementById('ar_tp2_pct').value) || 33,
    ar_sl_usd: parseFloat(document.getElementById('ar_sl_usd').value) || 0,
    ar_tp_usd: parseFloat(document.getElementById('ar_tp_usd').value) || 0,
    ar_exit_mode: document.getElementById('ar_exit_mode').value,
    ar_direction_mode: document.getElementById('ar_direction_mode').value,
    ar_profit_only_close: document.getElementById('ar_profit_only_close').value === 'true',
    ar_tp_mode: document.getElementById('ar_tp_mode').value,
    ar_be_after_tp1: document.getElementById('ar_be_after_tp1').value === 'true',
    ar_sl_to_tp1_on_tp2: document.getElementById('ar_sl_to_tp1_on_tp2').value === 'true',
    ar_sl_cooldown_seconds: parseFloat(document.getElementById('ar_sl_cooldown_seconds').value),
    pv_resolution: getResolutionField('pv_resolution'),
    pv_left: parseInt(document.getElementById('pv_left').value) || 1,
    pv_right: parseInt(document.getElementById('pv_right').value) || 1,
    pv_buffer_pct: parseFloat(document.getElementById('pv_buffer_pct').value) || 0,
    pv_candle_type: document.getElementById('pv_candle_type').value,
    pv_renko_mode: document.getElementById('pv_renko_mode').value,
    pv_renko_atr_len: parseInt(document.getElementById('pv_renko_atr_len').value) || 14,
    pv_renko_mult: parseFloat(document.getElementById('pv_renko_mult').value) || 1,
    pv_renko_pct: parseFloat(document.getElementById('pv_renko_pct').value) || 0.1,
    pv_be_trigger_usd: parseFloat(document.getElementById('pv_be_trigger_usd').value) || 0,
    pv_tp1_usd: parseFloat(document.getElementById('pv_tp1_usd').value) || 0,
    pv_tp2_usd: parseFloat(document.getElementById('pv_tp2_usd').value) || 0,
    pv_tp3_usd: parseFloat(document.getElementById('pv_tp3_usd').value) || 0,
    pv_tp1_pct: parseFloat(document.getElementById('pv_tp1_pct').value) || 33,
    pv_tp2_pct: parseFloat(document.getElementById('pv_tp2_pct').value) || 33,
    pv_sl_usd: parseFloat(document.getElementById('pv_sl_usd').value) || 0,
    pv_tp_usd: parseFloat(document.getElementById('pv_tp_usd').value) || 0,
    pv_exit_mode: document.getElementById('pv_exit_mode').value,
    pv_direction_mode: document.getElementById('pv_direction_mode').value,
    pv_profit_only_close: document.getElementById('pv_profit_only_close').value === 'true',
    pv_tp_mode: document.getElementById('pv_tp_mode').value,
    pv_be_after_tp1: document.getElementById('pv_be_after_tp1').value === 'true',
    pv_sl_to_tp1_on_tp2: document.getElementById('pv_sl_to_tp1_on_tp2').value === 'true',
    pv_sl_cooldown_seconds: parseFloat(document.getElementById('pv_sl_cooldown_seconds').value),
    mf_resolution: getResolutionField('mf_resolution'),
    lb_resolution: getResolutionField('lb_resolution'),
    lb_pivot_left: parseInt(document.getElementById('lb_pivot_left').value) || 5,
    lb_pivot_right: parseInt(document.getElementById('lb_pivot_right').value) || 5,
    lb_inval_tol_pct: parseFloat(document.getElementById('lb_inval_tol_pct').value) || 0,
    lb_retest_tol_pct: parseFloat(document.getElementById('lb_retest_tol_pct').value) || 0,
    lb_strict_wick: document.getElementById('lb_strict_wick').value === 'true',
    lb_max_pen_pct: parseFloat(document.getElementById('lb_max_pen_pct').value) || 0,
    lb_require_sweep: document.getElementById('lb_require_sweep').value === 'true',
    lb_box_mode: document.getElementById('lb_box_mode').value,
    lb_need_reaction: document.getElementById('lb_need_reaction').value === 'true',
    lb_need_breakout: document.getElementById('lb_need_breakout').value === 'true',
    lb_need_rejection: document.getElementById('lb_need_rejection').value === 'true',
    lb_sl_mode: document.getElementById('lb_sl_mode').value,
    lb_min_tp_pct: parseFloat(document.getElementById('lb_min_tp_pct').value) || 0,
    lb_be_offset_pct: parseFloat(document.getElementById('lb_be_offset_pct').value) || 0,
    lb_tp1_pct: parseFloat(document.getElementById('lb_tp1_pct').value) || 0,
    lb_session_on: document.getElementById('lb_session_on').value === 'true',
    lb_session_from: parseInt(document.getElementById('lb_session_from').value) || 0,
    lb_session_to: parseInt(document.getElementById('lb_session_to').value) || 0,
    lb_entry_mode: document.getElementById('lb_entry_mode').value,
    lb_max_age: parseInt(document.getElementById('lb_max_age').value) || 2000,
    lb_direction_mode: document.getElementById('lb_direction_mode').value,
    lb_rr: parseFloat(document.getElementById('lb_rr').value) || 2,
    lb_be_frac: parseFloat(document.getElementById('lb_be_frac').value) || 0,
    lb_sl_buffer_pct: parseFloat(document.getElementById('lb_sl_buffer_pct').value) || 0,
    lb_min_risk_pct: parseFloat(document.getElementById('lb_min_risk_pct').value) || 0,
    lb_max_risk_pct: parseFloat(document.getElementById('lb_max_risk_pct').value) || 0,
    lb_sl_cooldown_seconds: parseFloat(document.getElementById('lb_sl_cooldown_seconds').value),
    mf_entry_mode: document.getElementById('mf_entry_mode').value,
    mf_early_max: parseFloat(document.getElementById('mf_early_max').value) || 30,
    mf_mom_len: parseInt(document.getElementById('mf_mom_len').value) || 12,
    mf_smooth_len: parseInt(document.getElementById('mf_smooth_len').value) || 21,
    mf_exit_mode: document.getElementById('mf_exit_mode').value,
    mf_direction_mode: document.getElementById('mf_direction_mode').value,
    mf_profit_only_close: document.getElementById('mf_profit_only_close').value === 'true',
    mf_tp_mode: document.getElementById('mf_tp_mode').value,
    mf_tp1_usd: parseFloat(document.getElementById('mf_tp1_usd').value) || 0, mf_tp2_usd: parseFloat(document.getElementById('mf_tp2_usd').value) || 0, mf_tp3_usd: parseFloat(document.getElementById('mf_tp3_usd').value) || 0,
    mf_tp1_pct: parseFloat(document.getElementById('mf_tp1_pct').value) || 33, mf_tp2_pct: parseFloat(document.getElementById('mf_tp2_pct').value) || 33,
    mf_be_after_tp1: document.getElementById('mf_be_after_tp1').value === 'true',
    mf_sl_to_tp1_on_tp2: document.getElementById('mf_sl_to_tp1_on_tp2').value === 'true',
    mf_sl_usd: parseFloat(document.getElementById('mf_sl_usd').value) || 0,
    mf_tp_usd: parseFloat(document.getElementById('mf_tp_usd').value) || 0,
    mf_sl_cooldown_seconds: parseFloat(document.getElementById('mf_sl_cooldown_seconds').value),
    wd_sl_usd: parseFloat(document.getElementById('wd_sl_usd').value) || 0,
    wd_tp_usd: parseFloat(document.getElementById('wd_tp_usd').value) || 0,
    wd_sl_cooldown_seconds: parseFloat(document.getElementById('wd_sl_cooldown_seconds').value),
    tfl_resolution: document.getElementById('tfl_resolution').value,
    tfl_trend_tf: document.getElementById('tfl_trend_tf').value,
    tfl_trend_mode: document.getElementById('tfl_trend_mode').value,
    tfl_trend_ilen: parseInt(document.getElementById('tfl_trend_ilen').value) || 4,
    tfl_trend_slen: parseInt(document.getElementById('tfl_trend_slen').value) || 50,
    tfl_direction_mode: document.getElementById('tfl_direction_mode').value,
    tfl_tp_usd: parseFloat(document.getElementById('tfl_tp_usd').value) || 0,
    tfl_sl_usd: parseFloat(document.getElementById('tfl_sl_usd').value) || 0,
    tfl_max_entries: parseInt(document.getElementById('tfl_max_entries').value) || 0,
    tfl_flip_mode: document.getElementById('tfl_flip_mode').value,
    rlm_swing_len: parseInt(document.getElementById('rlm_swing_len').value) || 0,
    rlm_level_tol: parseFloat(document.getElementById('rlm_level_tol').value) || 0,
    rlm_min_touches: parseInt(document.getElementById('rlm_min_touches').value) || 0,
    rlm_half_life: parseInt(document.getElementById('rlm_half_life').value) || 0,
    rlm_levels_per_side: parseInt(document.getElementById('rlm_levels_per_side').value) || 0,
    rlm_min_score: parseFloat(document.getElementById('rlm_min_score').value) || 0,
    rlm_reject_clv: parseFloat(document.getElementById('rlm_reject_clv').value) || 0,
    rlm_cooldown: parseInt(document.getElementById('rlm_cooldown').value) || 0,
    rlm_sl_usd: parseFloat(document.getElementById('rlm_sl_usd').value) || 0,
    rlm_tp_usd: parseFloat(document.getElementById('rlm_tp_usd').value) || 0,
    rlm_atr_len: parseInt(document.getElementById('rlm_atr_len').value) || 0,
    rlm_tp1_r: parseFloat(document.getElementById('rlm_tp1_r').value) || 0,
    rlm_tp2_r: parseFloat(document.getElementById('rlm_tp2_r').value) || 0,
    rlm_tp3_r: parseFloat(document.getElementById('rlm_tp3_r').value) || 0,
    rlm_tp1_close_pct: parseFloat(document.getElementById('rlm_tp1_close_pct').value) || 0,
    rlm_tp2_close_pct: parseFloat(document.getElementById('rlm_tp2_close_pct').value) || 0,
    rlm_resolution: document.getElementById('rlm_resolution').value,
    vc_resolution: getResolutionField('vc_resolution'),
    vc_ema_len: parseInt(document.getElementById('vc_ema_len').value) || 9,
    vc_source: document.getElementById('vc_source').value,
    vc_anchor: document.getElementById('vc_anchor').value,
    vc_band_mult: parseFloat(document.getElementById('vc_band_mult').value) || 1,
    vc_band_volume: document.getElementById('vc_band_volume').checked,
    vc_direction_mode: document.getElementById('vc_direction_mode').value,
    vc_sl_buffer_pct: parseFloat(document.getElementById('vc_sl_buffer_pct').value) || 0,
    vc_be_pct: parseFloat(document.getElementById('vc_be_pct').value) || 0,
    vc_tp1_on: document.getElementById('vc_tp1_on').checked,
    vc_tp1_rr: parseFloat(document.getElementById('vc_tp1_rr').value) || 1,
    vc_tp1_pct: parseFloat(document.getElementById('vc_tp1_pct').value) || 0,
    vc_cross_min_pct: parseFloat(document.getElementById('vc_cross_min_pct').value) || 0,
    vc_cross_confirm: parseInt(document.getElementById('vc_cross_confirm').value) || 1,
    vc_adx_min: parseFloat(document.getElementById('vc_adx_min').value) || 0,
    vc_adx_len: parseInt(document.getElementById('vc_adx_len').value) || 14,
    vc_adx_directional: document.getElementById('vc_adx_directional').checked,
    vc_tp_mode: document.getElementById('vc_tp_mode').value,
    vc_wa_tf: document.getElementById('vc_wa_tf').value,
    vc_wa_src: document.getElementById('vc_wa_src').value,
    vc_wa_n1: parseInt(document.getElementById('vc_wa_n1').value) || 10,
    vc_wa_n2: parseInt(document.getElementById('vc_wa_n2').value) || 21,
    vc_wa_sig_len: parseInt(document.getElementById('vc_wa_sig_len').value) || 4,
    vc_wa_wave_scale: parseFloat(document.getElementById('vc_wa_wave_scale').value) || 1.35,
    vc_wa_zone: parseFloat(document.getElementById('vc_wa_zone').value) || 0,
    vc_tp_usd: parseFloat(document.getElementById('vc_tp_usd').value) || 0,
    rlm_direction_mode: document.getElementById('rlm_direction_mode').value,
    rlm_candle_type: document.getElementById('rlm_candle_type').value,
    rlm_trend_filter: document.getElementById('rlm_trend_filter').value,
    rlm_trend_tf: document.getElementById('rlm_trend_tf').value,
    rlm_trend_mode: document.getElementById('rlm_trend_mode').value,
    rlm_trend_ilen: parseInt(document.getElementById('rlm_trend_ilen').value) || 4,
    rlm_trend_slen: parseInt(document.getElementById('rlm_trend_slen').value) || 50,
    rlm_sl_mode: document.getElementById('rlm_sl_mode').value,
    rlm_be_after_tp1: document.getElementById('rlm_be_after_tp1').value === 'true',
    rlm_reverse: document.getElementById('rlm_reverse').value === 'true',

    scalp_timeframe: getResolutionField('scalp_timeframe'),
    scalp_vwap_length: parseInt(document.getElementById('scalp_vwap_length').value),
    scalp_rsi_length: parseInt(document.getElementById('scalp_rsi_length').value),
    scalp_rsi_upper: parseFloat(document.getElementById('scalp_rsi_upper').value),
    scalp_rsi_lower: parseFloat(document.getElementById('scalp_rsi_lower').value),
    scalp_docht_threshold: parseFloat(document.getElementById('scalp_docht_threshold').value),
    scalp_sl_mode: document.getElementById('scalp_sl_mode').value,
    scalp_sl_pct: parseFloat(document.getElementById('scalp_sl_pct').value),
    scalp_sl_usd: parseFloat(document.getElementById('scalp_sl_usd').value),
    scalp_max_nachkauf: parseInt(document.getElementById('scalp_max_nachkauf').value),
    scalp_nachkauf_require_reversal: document.getElementById('scalp_nachkauf_require_reversal').checked,
    scalp_tp1_require_profit: document.getElementById('scalp_tp1_require_profit').checked,
    scalp_tp1_full_close: document.getElementById('scalp_tp1_full_close').checked,
    scalp_halfway_sl_enabled: document.getElementById('scalp_halfway_sl_enabled').checked,
    scalp_nachkauf_min_abstand_usd: parseFloat(document.getElementById('scalp_nachkauf_min_abstand_usd').value),
    scalp_nachkauf_min_candles: parseInt(document.getElementById('scalp_nachkauf_min_candles').value),
    scalp_supertrend_filter_enabled: document.getElementById('scalp_supertrend_filter_enabled').value === 'true',
    scalp_supertrend_filter_resolution: getResolutionField('scalp_supertrend_filter_resolution'),
    scalp_supertrend_filter_multiplier: parseFloat(document.getElementById('scalp_supertrend_filter_multiplier').value),
    scalp_supertrend_filter_atr_period: parseInt(document.getElementById('scalp_supertrend_filter_atr_period').value),
    scalp_ms_trend_mode: document.getElementById('scalp_ms_trend_mode').value,
    scalp_ms_trend_tf: document.getElementById('scalp_ms_trend_tf').value,
    scalp_ms_trend_ilen: parseInt(document.getElementById('scalp_ms_trend_ilen').value) || 4,
    scalp_ms_trend_slen: parseInt(document.getElementById('scalp_ms_trend_slen').value) || 50,
    liq_timeframe: getResolutionField('liq_timeframe'),
    liq_body_max_pct: parseFloat(document.getElementById('liq_body_max_pct').value),
    liq_max_levels: parseInt(document.getElementById('liq_max_levels').value),
    liq_side_filter: document.getElementById('liq_side_filter').value === 'true',
    liq_dup_remove: document.getElementById('liq_dup_remove').value === 'true',
    liq_dup_tolerance_usd: parseFloat(document.getElementById('liq_dup_tolerance_usd').value),
    liq_entry_threshold_pct: parseFloat(document.getElementById('liq_entry_threshold_pct').value),
    liq_tp1_pct: parseFloat(document.getElementById('liq_tp1_pct').value),
    liq_tp2_pct: parseFloat(document.getElementById('liq_tp2_pct').value),
    liq_sl_usd: parseFloat(document.getElementById('liq_sl_usd').value),
    liq_tp1_require_profit: document.getElementById('liq_tp1_require_profit').checked,
    liq_max_nachkauf: parseInt(document.getElementById('liq_max_nachkauf').value),
    liq_nachkauf_progress_pct: parseFloat(document.getElementById('liq_nachkauf_progress_pct').value),
    wa_timeframe: getResolutionField('wa_timeframe'),
    wa_src: document.getElementById('wa_src').value,
    wa_n1: parseInt(document.getElementById('wa_n1').value),
    wa_n2: parseInt(document.getElementById('wa_n2').value),
    wa_sig_len: parseInt(document.getElementById('wa_sig_len').value),
    wa_wave_scale: parseFloat(document.getElementById('wa_wave_scale').value),
    wa_zone1: parseFloat(document.getElementById('wa_zone1').value),
    wa_entry_mode: document.getElementById('wa_entry_mode').value,
    wa_level: parseFloat(document.getElementById('wa_level').value),
    wa_level_line: document.getElementById('wa_level_line').value,
    wa_cross_zero: document.getElementById('wa_cross_zero').value,
    wa_signal_timing: document.getElementById('wa_signal_timing').value,
    wa_tp_cross_zero: document.getElementById('wa_tp_cross_zero').value,
    wa_max_nachkauf: parseInt(document.getElementById('wa_max_nachkauf').value),
    wa_nachkauf_min_pct: parseFloat(document.getElementById('wa_nachkauf_min_pct').value) || 0,
    wa_reverse_only_profit: document.getElementById('wa_reverse_only_profit').checked,
    wa_tp_mode: document.getElementById('wa_tp_mode').value,
    wa_ueberlauf_level: parseFloat(document.getElementById('wa_ueberlauf_level').value),
    wa_tp_usd: parseFloat(document.getElementById('wa_tp_usd').value),
    wa_sl_usd: parseFloat(document.getElementById('wa_sl_usd').value),
    wa_open_every: Math.max(1, parseInt(document.getElementById('wa_open_every').value) || 1),
    wa_trend_mode: document.getElementById('wa_trend_mode').value,
    wa_trend_tf: document.getElementById('wa_trend_tf').value,
    wa_trend_ilen: parseInt(document.getElementById('wa_trend_ilen').value) || 4,
    wa_trend_slen: parseInt(document.getElementById('wa_trend_slen').value) || 50,
    ab_trend_filter_enabled: document.getElementById('ab_trend_filter_enabled').value === 'true',
    ab_trend_filter_resolution: getResolutionField('ab_trend_filter_resolution'),
    ab_trend_filter_atr_period: parseInt(document.getElementById('ab_trend_filter_atr_period').value),
    ab_trend_filter_multiplier: parseFloat(document.getElementById('ab_trend_filter_multiplier').value),
    ab_aso_filter_enabled: document.getElementById('ab_aso_filter_enabled').value === 'true',
    ab_aso_filter_length: parseInt(document.getElementById('ab_aso_filter_length').value),
    ab_aso_filter_mode: parseInt(document.getElementById('ab_aso_filter_mode').value),
    ab_aso_filter_confirm_bars: parseInt(document.getElementById('ab_aso_filter_confirm_bars').value),
    grid_direction_mode: document.getElementById('grid_direction_mode').value,
    grid_mode: document.getElementById('grid_mode').value,
    grid_step_pct: parseFloat(document.getElementById('grid_step_pct').value),
    tp_step_pct: parseFloat(document.getElementById('tp_step_pct').value),
    grid_step_usd: parseFloat(document.getElementById('grid_step_usd').value),
    tp_step_usd: parseFloat(document.getElementById('tp_step_usd').value),
    max_nachkauf: parseInt(document.getElementById('max_nachkauf').value),
    grid_sl_enabled: document.getElementById('grid_sl_enabled').value === 'true',
    grid_sl_manual_usd: parseFloat(document.getElementById('grid_sl_manual_usd').value),
    grid_anchor_follow_enabled: document.getElementById('grid_anchor_follow_enabled').value === 'true',
    grid_sl_cooldown_min: parseFloat(document.getElementById('grid_sl_cooldown_min').value),
    gs_step_notional_usd: parseFloat(document.getElementById('gs_step_notional_usd').value),
    gs_max_levels: parseInt(document.getElementById('gs_max_levels').value),
    gs_step_pct: parseFloat(document.getElementById('gs_step_pct').value),
    gs_tp_usd: parseFloat(document.getElementById('gs_tp_usd').value),
    gs_flatten_usd: parseFloat(document.getElementById('gs_flatten_usd').value),
    gs_cooldown_min: parseFloat(document.getElementById('gs_cooldown_min').value),
    gs_anchor_follow_pct: parseFloat(document.getElementById('gs_anchor_follow_pct').value),
    gs_requote_ticks: parseInt(document.getElementById('gs_requote_ticks').value),
    gs_max_open_orders: parseInt(document.getElementById('gs_max_open_orders').value),
    gs_poll_seconds: parseFloat(document.getElementById('gs_poll_seconds').value),
    mm_notional_usd: parseFloat(document.getElementById('mm_notional_usd').value),
    mm_gamma: parseFloat(document.getElementById('mm_gamma').value),
    mm_k: parseFloat(document.getElementById('mm_k').value),
    mm_horizon_s: parseFloat(document.getElementById('mm_horizon_s').value),
    mm_vol_window_s: parseFloat(document.getElementById('mm_vol_window_s').value),
    mm_sigma_floor_bps: parseFloat(document.getElementById('mm_sigma_floor_bps').value),
    mm_min_half_spread_bps: parseFloat(document.getElementById('mm_min_half_spread_bps').value),
    mm_requote_bps: parseFloat(document.getElementById('mm_requote_bps').value),
    mm_snipe_bps: parseFloat(document.getElementById('mm_snipe_bps').value),
    mm_snipe_window_ms: parseFloat(document.getElementById('mm_snipe_window_ms').value),
    mm_snipe_pause_ms: parseFloat(document.getElementById('mm_snipe_pause_ms').value),
    mm_max_loss_usd: parseFloat(document.getElementById('mm_max_loss_usd').value),
    mm_pos_limit_usd: parseFloat(document.getElementById('mm_pos_limit_usd').value),
    mm_cb_avg_loss: parseFloat(document.getElementById('mm_cb_avg_loss').value),
    mm_cb_trades: parseFloat(document.getElementById('mm_cb_trades').value),
    mm_cb_pause_s: parseFloat(document.getElementById('mm_cb_pause_s').value),
    mm_stale_ms: parseFloat(document.getElementById('mm_stale_ms').value),
    mm_poll_seconds: parseFloat(document.getElementById('mm_poll_seconds').value),
    mm_sync_seconds: parseFloat(document.getElementById('mm_sync_seconds').value),
    mm_feed: document.getElementById('mm_feed').value,
    gc_lower: parseFloat(document.getElementById('gc_lower').value),
    gc_upper: parseFloat(document.getElementById('gc_upper').value),
    gc_auto_pct: parseFloat(document.getElementById('gc_auto_pct').value),
    gc_levels: parseInt(document.getElementById('gc_levels').value),
    gc_size_usd: parseFloat(document.getElementById('gc_size_usd').value),
    gc_max_lots: parseInt(document.getElementById('gc_max_lots').value),
    gc_open_each_side: parseInt(document.getElementById('gc_open_each_side').value),
    gc_exit_orders: parseInt(document.getElementById('gc_exit_orders').value),
    gc_stop_pct: parseFloat(document.getElementById('gc_stop_pct').value),
    gc_poll_seconds: parseFloat(document.getElementById('gc_poll_seconds').value),
    gc_trend_mode: document.getElementById('gc_trend_mode').value,
    gc_trend_tf: document.getElementById('gc_trend_tf').value,
    gc_trend_ilen: parseInt(document.getElementById('gc_trend_ilen').value) || 4,
    gc_trend_slen: parseInt(document.getElementById('gc_trend_slen').value) || 50,
    gc_trend_on_flip: document.getElementById('gc_trend_on_flip').value,
    gc_initial_buy: document.getElementById('gc_initial_buy').checked,
    gc_direction: document.getElementById('gc_direction').value,
    gc_spacing: document.getElementById('gc_spacing').value,
    grid_anchor_follow_pct: parseFloat(document.getElementById('grid_anchor_follow_pct').value),
    dry_run: document.getElementById('dry_run').value === 'true',
    binance_market_type: document.getElementById('binance_market_type').value,
    auto_reverse: document.getElementById('auto_reverse').value === 'true',
    g2_direction_mode: document.getElementById('g2_direction_mode').value,
    g2_mode: document.getElementById('g2_mode').value,
    g2_step_pct: parseFloat(document.getElementById('g2_step_pct').value),
    g2_tp_step_pct: parseFloat(document.getElementById('g2_tp_step_pct').value),
    g2_step_usd: parseFloat(document.getElementById('g2_step_usd').value),
    g2_tp_step_usd: parseFloat(document.getElementById('g2_tp_step_usd').value),
    g2_max_nachkauf: parseInt(document.getElementById('g2_max_nachkauf').value),
    g2_sl_enabled: document.getElementById('g2_sl_enabled').value === 'true',
    g2_sl_mode: document.getElementById('g2_sl_mode').value,
    g2_sl_manual_usd: parseFloat(document.getElementById('g2_sl_manual_usd').value),
    g2_sl_pct: parseFloat(document.getElementById('g2_sl_pct').value),
    g2_anchor_follow_enabled: document.getElementById('g2_anchor_follow_enabled').value === 'true',
    g2_anchor_follow_pct: parseFloat(document.getElementById('g2_anchor_follow_pct').value),
    g2_auto_reverse: document.getElementById('g2_auto_reverse').value === 'true',
    g2_revisit_enabled: document.getElementById('g2_revisit_enabled').value === 'true',
    g2_revisit_rearm_pct: parseFloat(document.getElementById('g2_revisit_rearm_pct').value),
    g2_double_enabled: document.getElementById('g2_double_enabled').value === 'true',
    g2_size_multiplier: parseFloat(document.getElementById('g2_size_multiplier').value),
    g2_deviation_multiplier: parseFloat(document.getElementById('g2_deviation_multiplier').value),
  };
}

document.getElementById('btn-reset-defaults').addEventListener('click', async () => {
  const mode = document.getElementById('entry_mode').value;
  if (!confirm('Alle Einstellungen der gewählten Strategie (' + mode + ') für ' + currentSymbol + ' auf die Grundeinstellung zurücksetzen?\\nMargin, Hebel, Strategie, Konto und Datenquelle bleiben unverändert. Gespeichert wird erst, wenn du auf Speichern klickst.')) return;
  try {
    const res = await fetch('/api/config/defaults');
    const defaults = await res.json();
    const subset = {};
    document.querySelectorAll('[data-mode="' + mode + '"]').forEach(box => {
      const fields = box.matches('input,select,textarea') ? [box] : box.querySelectorAll('input,select,textarea');
      fields.forEach(f => { if (f.id && Object.prototype.hasOwnProperty.call(defaults, f.id)) subset[f.id] = defaults[f.id]; });
    });
    ['margin', 'leverage', 'entry_mode', 'trade_account', 'binance_market_type'].forEach(id => { const el = document.getElementById(id); if (el) subset[id] = el.value; });   // diese bleiben, wie im Formular eingestellt
    window.resetCfg = subset;
    window.formTouched = false;
    await refresh();
    window.resetCfg = null;
    window.formTouched = true;
    showToast('↺ ' + (Object.keys(subset).length - 5) + ' Felder auf Standard gesetzt - zum Übernehmen auf Speichern klicken.');
  } catch (e) {
    window.resetCfg = null;
    showToast('❌ Zurücksetzen fehlgeschlagen: ' + e);
  }
});

document.getElementById('config-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const payload = buildConfigPayload();
  try {
    const res = await fetch(`/api/config?symbol=${currentSymbol}`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
    const data = await res.json().catch(() => null);
    if (!res.ok || !data || data.success !== true) {
      showToast(`❌ Speichern fehlgeschlagen (${res.status}): ${data?.error || 'unbekannter Fehler'}`);
      return;
    }
    window.formTouched = false;
    showToast(`✅ Gespeichert für ${currentSymbol} (${data.config.entry_mode})!`);
  } catch (e) {
    showToast(`❌ Netzwerkfehler beim Speichern: ${e}`);
  }
});

// --- Ergebnis einer Sweep-/Monte-Carlo-Zeile in die Einstellungen uebernehmen (nur das Formular fuellen, Speichern bleibt manuell) ---
const applyBtn = (obj) => `<td><button type="button" class="apply-row" data-apply="${encodeURIComponent(JSON.stringify(obj))}" style="padding:4px 10px; font-size:12px; white-space:nowrap;">↩ Übernehmen</button></td>`;
function applySweepRow(vals) {
  let n = 0, first = null;
  for (const [id, v] of Object.entries(vals)) {
    const el = document.getElementById(id);
    if (!el || v === undefined || v === null || v === '-') continue;
    if (el.tagName === 'SELECT' && document.getElementById(id + '_custom_minutes')) setResolutionField(id, String(v));
    else if (el.type === 'checkbox') el.checked = !!v;
    else el.value = String(v);
    el.style.outline = '2px solid #1fcf6e';
    setTimeout(() => { el.style.outline = ''; }, 6000);
    if (!first) first = el;
    n++;
  }
  document.getElementById('config-form').dispatchEvent(new Event('change'));
  window.formTouched = true;
  if (first) first.scrollIntoView({behavior: 'smooth', block: 'center'});
  showToast(n ? `↩ ${n} Werte in die Einstellungen übernommen (grün markiert) – jetzt „Speichern“ klicken.` : '⚠️ Keine passenden Felder gefunden.');
}
document.addEventListener('click', (ev) => {
  const btn = ev.target.closest('button.apply-row');
  if (!btn) return;
  try { applySweepRow(JSON.parse(decodeURIComponent(btn.dataset.apply))); } catch (e) { showToast('⚠️ Übernehmen fehlgeschlagen: ' + e); }
});

// Eigene Dialoge statt confirm()/alert(): der Browser unterdrueckt native Dialoge ("Weitere Dialoge verhindern" oder
// Hintergrund-Tab) - dann tut ein Klick auf "Position schliessen" scheinbar nichts und es erscheint auch keine Fehlermeldung.
function uiConfirm(msg) {
  return new Promise((resolve) => {
    const ov = document.createElement('div');
    ov.className = 'ui-ov';
    const box = document.createElement('div');
    box.className = 'ui-box';
    const p = document.createElement('div'); p.textContent = msg; p.style.cssText = 'white-space:pre-wrap;margin-bottom:14px;';
    const row = document.createElement('div'); row.style.cssText = 'display:flex;gap:10px;justify-content:flex-end;';
    const mk = (t, ok) => { const b = document.createElement('button'); b.type = 'button'; b.textContent = t; b.onclick = () => { ov.remove(); resolve(ok); }; return b; };
    row.appendChild(mk('Abbrechen', false)); row.appendChild(mk('OK', true));
    box.appendChild(p); box.appendChild(row); ov.appendChild(box); document.body.appendChild(ov);
  });
}
function uiAlert(msg) { return uiConfirm(String(msg)).then(() => {}); }
function showToast(msg) {
  let el = document.getElementById('save-toast');
  if (!el) {
    el = document.createElement('div');
    el.id = 'save-toast';
    el.className = 'ui-toast';
    document.body.appendChild(el);
  }
  el.textContent = msg;
  el.style.opacity = '1';
  clearTimeout(el._hideTimer);
  el._hideTimer = setTimeout(() => { el.style.opacity = '0'; }, 1500);
}

// GENERISCHER Schutz vor dem 3-Sekunden-Refresh: JEDES Formularfeld (alle <select class="cfg">
// UND alle Zahlen-/Text-Eingabefelder mit id) setzt formTouched, sobald es beruehrt wird - vorher
// gab es dafuer nur eine HANDGEPFLEGTE Liste (~100 Felder per 'input'-Event), die weder die ~48
// Dropdown-Felder (die 'change' statt 'input' feuern) noch neu hinzugekommene Felder wie die
// "Eigene Minuten"-Eingabe abdeckte - beim Tippen/Auswaehlen in einem nicht gelisteten Feld hat
// der naechste Refresh (alle 3s) die Eingabe deshalb einfach wieder ueberschrieben, bevor
// gespeichert werden konnte. Jetzt: JEDES Feld auf der Seite mit id ist automatisch geschuetzt.
document.querySelectorAll('select.cfg, input[id]').forEach(el => {
  const markTouched = (e) => {
    window.formTouched = true;
    if (typeof e.target.value === 'string' && e.target.value.includes(',')) {
      e.target.value = e.target.value.replace(',', '.');
    }
  };
  el.addEventListener('input', markTouched);
  el.addEventListener('change', markTouched);
});

async function loadGlobalSettings() {
  try {
    const res = await fetch('/api/global_settings');
    const data = await res.json();
  } catch (e) {
    console.error('Globale Einstellungen konnten nicht geladen werden:', e);
  }
}

(async () => {
  await loadSymbols();
  await loadGlobalSettings();
  refresh();
  setInterval(refresh, 6000);
})();
// --- Backtest- und Sweep-/Monte-Carlo-Bereiche aufklappbar (Zustand wird gemerkt, Standard: zugeklappt) ---
(function() {
  let state = {};
  try { state = JSON.parse(localStorage.getItem('collapsed_sections') || '{}'); } catch (e) {}
  document.querySelectorAll('h2.section-title').forEach(h => {
    if (!/Backtest|Sweep|Monte-Carlo/.test(h.textContent)) return;
    const card = h.nextElementSibling;
    if (!card || !card.classList.contains('panel-card')) return;
    const key = h.textContent.trim().slice(0, 40);
    const chev = document.createElement('span');
    chev.style.marginRight = '8px';
    h.prepend(chev);
    h.style.cursor = 'pointer';
    const setOpen = (open) => { card.style.display = open ? '' : 'none'; chev.textContent = open ? '▾' : '▸'; };
    setOpen(state[key] === true);
    h.addEventListener('click', () => {
      const open = card.style.display === 'none';
      setOpen(open);
      state[key] = open;
      try { localStorage.setItem('collapsed_sections', JSON.stringify(state)); } catch (e) {}
    });
  });
})();
</script>
</body>
</html>
"""


async def handle_index(request):
    return web.Response(text=DASHBOARD_HTML, content_type="text/html", headers={"Cache-Control": "no-store, max-age=0"})


async def handle_symbols(request):
    return web.json_response({"symbols": SYMBOLS})


async def handle_overview(request):
    result = {}
    for s in SYMBOLS:
        st = BOTS[s]["state"]
        result[s] = {"position": st["position"], "total_pnl_usd": round(st["stats"]["total_pnl_usd"], 3),
                     # Start-Zustand: bot_active = gespeicherter Wunsch, session_started = laeuft in DIESEM Prozess wirklich
                     # (faellt nach jedem Deploy/Neustart auf False, siehe handle_control)
                     "bot_active": bool(BOTS[s]["config"].get("bot_active")), "session_started": bool(st.get("session_started"))}
    return web.json_response(result)


async def handle_config_defaults(request):
    """Grundeinstellungen (Standardwerte) - fuer den Knopf 'Auf Standard zuruecksetzen' im Dashboard."""
    return web.json_response(default_config())


async def handle_status(request):
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    b = BOTS[symbol]
    st, cfg, stats = b["state"], b["config"], b["state"]["stats"]
    win_rate = round(stats["wins"] / stats["trades"] * 100, 1) if stats["trades"] else 0
    payload = {
        "symbol": symbol, "last_price": st["last_price"], "anchor_price": st["anchor_price"],
        "session_started": bool(st.get("session_started")),
        "gc_view": st.get("gc_view"), "grid_account": st.get("gs_account"),
        "position": st["position"], "avg_entry_price": round(st["avg_entry_price"], 2) if st["avg_entry_price"] else None,
        "total_coin_size": st["total_coin_size"],
        "entry_count": st["entry_count"], "liquidation_price": estimate_liquidation_price(symbol),
        "unrealized_pnl_usd": calc_unrealized_pnl(symbol),
        "grid_levels": calc_grid_levels(symbol),
        "current_position_entries": st.get("current_position_entries", []),
        "ht_direction": st.get("ht_direction"), "ht_sl_price": st.get("ht_sl_price"),
        "ht_tp1_price": st.get("ht_tp1_price"), "ht_tp2_price": st.get("ht_tp2_price"), "ht_tp3_price": st.get("ht_tp3_price"),
        "ht_tp1_done": st.get("ht_tp1_done"), "ht_tp2_done": st.get("ht_tp2_done"),
        "ab_sl_price": st.get("ab_sl_price"), "ab_tp1_price": st.get("ab_tp1_price"),
        "ab_tp2_price": st.get("ab_tp2_price"), "ab_tp3_price": st.get("ab_tp3_price"),
        "ab_tp1_done": st.get("ab_tp1_done"), "ab_tp2_done": st.get("ab_tp2_done"),
        "ab_be_done": st.get("ab_be_done"),
        "ab_atr_last": st.get("ab_atr_last"),
        "scalp_sl_price": st.get("scalp_sl_price"), "scalp_tp1_done": st.get("scalp_tp1_done"),
        "scalp_mean_price": st.get("scalp_mean_price"), "scalp_upper_band": st.get("scalp_upper_band"),
        "scalp_lower_band": st.get("scalp_lower_band"), "scalp_obv_rsi": st.get("scalp_obv_rsi"),
        "scalp_band_history": st.get("scalp_band_history", [])[-500:],
        "scalp_price_history": st.get("scalp_price_history", [])[-500:],
        "liq_sl_price": st.get("liq_sl_price"), "liq_tp1_done": st.get("liq_tp1_done"),
        "liq_buyers_pct": st.get("liq_buyers_pct"), "liq_sellers_pct": st.get("liq_sellers_pct"),
        "liq_peak_pct": st.get("liq_peak_pct"), "liq_nachkauf_count": st.get("liq_nachkauf_count"),
        "wa_sl_price": st.get("wa_sl_price"), "wa_tp_price": st.get("wa_tp_price"), "wa_wt2_last": st.get("wa_wt2_last"),
        "binance_1s_buffer_size": len(st.get("binance_1s_buffer", [])),
        "binance_1s_buffer_span_sec": (
            (st["binance_1s_buffer"][-1]["ts"] - st["binance_1s_buffer"][0]["ts"]) // 1000
            if len(st.get("binance_1s_buffer", [])) > 1 else 0
        ),
        "local_1s_buffer_size": len(st.get("local_1s_buffer", [])),
        "config": cfg,
        "stats": {"trades": stats["trades"], "win_rate_pct": win_rate, "total_pnl_usd": round(stats["total_pnl_usd"], 3)},
        "trade_log": st["trade_log"][-20:],
        "price_history": st["price_history"][-100:],
    }
    return web.json_response(payload)


async def handle_config_update(request):
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    cfg = BOTS[symbol]["config"]
    for key in ["margin", "leverage", "trade_account", "entry_mode", "grid_mode", "grid_direction_mode", "grid_step_pct", "tp_step_pct",
                "grid_step_usd", "tp_step_usd", "max_nachkauf", "grid_sl_enabled", "grid_sl_manual_usd",
                "grid_anchor_follow_enabled", "grid_anchor_follow_pct", "grid_sl_cooldown_min",
                "gs_step_notional_usd", "gs_max_levels", "gs_step_pct", "gs_tp_usd",
                "gs_flatten_usd", "gs_cooldown_min", "gs_anchor_follow_pct",
                "gs_requote_ticks", "gs_max_open_orders", "gs_poll_seconds",
                "mm_notional_usd", "mm_gamma", "mm_k", "mm_horizon_s", "mm_vol_window_s", "mm_sigma_floor_bps", "mm_min_half_spread_bps", "mm_requote_bps", "mm_snipe_bps", "mm_snipe_window_ms", "mm_snipe_pause_ms", "mm_max_loss_usd", "mm_pos_limit_usd", "mm_cb_avg_loss", "mm_cb_trades", "mm_cb_pause_s", "mm_stale_ms", "mm_poll_seconds", "mm_sync_seconds", "mm_feed",
                "gc_direction", "gc_lower", "gc_upper", "gc_auto_pct", "gc_levels", "gc_spacing", "gc_size_usd",
                "gc_max_lots", "gc_open_each_side", "gc_exit_orders", "gc_stop_pct", "gc_poll_seconds",
                "gc_trend_mode", "gc_trend_tf", "gc_trend_ilen", "gc_trend_slen", "gc_trend_on_flip", "gc_initial_buy",
                "dry_run", "auto_reverse", "binance_market_type",
                "g2_direction_mode", "g2_mode", "g2_step_pct", "g2_tp_step_pct", "g2_step_usd", "g2_tp_step_usd",
                "g2_max_nachkauf", "g2_sl_enabled", "g2_sl_mode", "g2_sl_manual_usd", "g2_sl_pct",
                "g2_anchor_follow_enabled", "g2_anchor_follow_pct",
                "g2_auto_reverse", "g2_revisit_enabled", "g2_revisit_rearm_pct", "g2_double_enabled",
                "g2_size_multiplier", "g2_deviation_multiplier",
                "ab_resolution", "ab_preset", "ab_lookback", "ab_fast_len", "ab_slow_len", "ab_rsi_len", "ab_rsi_gate",
                "ab_use_volume", "ab_vol_mult", "ab_atr_len", "ab_atr_mult", "ab_r1", "ab_r2", "ab_r3", "ab_direction_mode",
                "ab_exit_mode", "ab_sl_enabled", "ab_sl_manual_usd", "ab_be_enabled", "ab_be_trigger_usd", "ab_tp1_close_pct", "ab_tp2_close_pct",
                "ab_sl_to_breakeven_on_tp1", "ab_sl_to_tp1_on_tp2", "ab_sl_cooldown_seconds", "ab_use_heikin_ashi",
                "er_resolution", "er_ema_len", "er_rsi_len", "er_rsi_mid", "er_invert", "er_direction_mode", "er_exit_mode",
                "er_sl_lookback", "er_sl_buffer_pct", "er_tp_mode", "er_tp_step_usd", "er_tp_step_atr_mult", "er_atr_len",
                "er_tp1_close_pct", "er_tp2_close_pct", "er_sl_to_breakeven_on_tp1", "er_sl_to_tp1_on_tp2", "er_sl_cooldown_seconds",
                "dv_resolution", "dv_sens", "dv_direction_mode", "dv_exit_mode", "dv_sl_usd", "dv_tp_usd", "dv_trail_usd", "dv_invert", "zl_resolution", "zl_length", "zl_mult", "zl_entry_mode", "zl_direction_mode", "zl_adx_min", "zl_adx_len", "zl_adx_directional", "zl_be_usd", "zl_trail_usd", "zl_trail_start_usd", "zl_ema_on", "zl_ema_len", "zl_ema_tf", "zl_invert", "zl_wf_on", "zl_wf_zone", "zl_wf_bars", "zl_exit_mode",
                "zl_flip_on_exit", "zl_sl_mode", "zl_sl_trail", "zl_sl_usd", "zl_tp1_usd", "zl_tp1_pct", "zl_tp2_usd", "zl_tp2_pct",
                "dv_sl_cooldown_seconds", "gb_real_entry", "gb_sl_fill", "ea_instant", "ea_alternate", "ea_heikin", "bk_resolution", "et_resolution", "et_direction", "et_autostart", "et_signal", "et_fast", "et_slow", "et_tp1_usd", "et_tp1_pct", "et_be_plus_usd", "et_sl_usd", "tm_resolution", "tm_tf2", "tm_tf3", "tm_len", "tm_calc", "tm_smooth", "tm_ob", "tm_os", "tm_src", "tm_ext1", "tm_ext2", "tm_first", "tm_stack", "tm_max_entries", "tm_be_usd", "tm_sl_usd", "tm_chart_tf", "tm_direction", "tm_autostart", "et_cross_buf", "et_exit", "et_exit_fast", "et_exit_slow", "et_pre", "et_pre_gap", "et_pre_speed", "ph_resolution", "ph_exit", "ph_direction", "ph_alternate", "ph_autostart", "ph_rsi_len", "ph_lvl_low", "ph_lvl_high", "ph_req_both", "ph_piv_left", "ph_piv_right", "ph_max_gap", "ph_max_wait", "ph_big_pt", "ph_sl_usd", "ph_tp_mode", "ph_tp_usd", "ph_tp1_usd", "ph_tp2_usd", "ph_tp3_usd", "ph_tp1_pct", "ph_tp2_pct", "ph_be_usd", "ph_be_plus_usd", "bk_level", "bk_sl0_on", "bk_trigger", "bk_skip_past", "bk_real_entry", "bk_sl_fill", "bk_invert", "bk_exec", "bk_be_min", "bk_sl_usd", "bk_inv_sl_mult", "bk_be_plus_usd", "bk_nt_ny", "bk_nt_asia", "bk_nt_aus", "bk_nt_lon", "bk_nt_before", "bk_nt_after", "bk_ema_len", "bk_tp1_pct", "bk_tp2_pct", "bk_tp3_pct", "bk_instant", "bk_only_flip", "bk_fine_shift", "bk_width_g", "bk_width_y", "bk_hit_mode", "bk_autostart", "rz_resolution", "rz_sl_mode", "rz_sl_buf_pct", "rz_autostart", "rz_trade_recl", "rz_trade_rej", "rz_strong_min", "rz_trade_hold", "rz_zone_resolution", "rz_zone_tp", "rz_tp1_pct", "rz_be_plus_usd", "rz_sl_usd", "rz_tp_usd", "rz_left", "rz_right", "rz_min_vol", "rz_vol_hi_len", "rz_height_atr", "rz_min_h", "rz_max_h", "rz_atr_len", "rz_max_zones", "rz_max_life", "rz_merge_atr", "rz_break_tol", "rz_rec_atr", "rz_test_win", "rz_sweep_atr", "rz_wick_min", "rz_rsi_len", "rz_rsi_win", "rz_rsi_os", "rz_rsi_ob", "rz_w_vol", "rz_w_dep", "rz_w_def", "rz_w_swp", "rz_sweep_norm", "rz_decay_bars", "rz_decay_floor", "rz_sig_min", "rz_sig_zone_min", "rz_vol_len", "rz_depth_ref", "rz_disp_ref", "rz_vol_ref", "rz_tw_depth", "rz_tw_wick", "rz_tw_vol", "rz_tw_base", "rz_tw_disp", "rz_tw_speed", "rz_alternate", "rz_side", "rz_height_mode", "rz_flip", "rz_reclaim", "rz_rsi_on", "rz_decay_on", "hk_resolution", "hk_ema_len", "hk_lookback", "hk_factor", "hk_entry_deg", "hk_sl_usd", "hk_alternate", "hk_be_half", "hk_mid_band_pct", "hk_sl_mode", "hk_sl_buf_pct", "hk_tp1_pct", "hk_cloud_look", "hk_length", "hk_rsi_len", "hk_rsi_hi", "hk_rsi_lo", "hk_rsi_look", "hk_wa_lvl", "hk_wa_look", "hk_n1", "hk_n2", "hk_sig", "hk_wscale", "hk_tp_band", "hk_cloud_on", "hk_dev_type", "hk_ls", "hk_beyond3", "hk_rsi_on", "hk_wave_on", "hk_wa_mode", "hk_wsrc", "ea_always_in", "ea_tp_mode", "ea_tp1_usd", "ea_tp2_usd", "ea_tp3_usd", "ea_tp1_pct", "ea_tp2_pct", "ea_be_trigger_usd", "ea_be_plus_usd", "ea_be_deg", "ea_be_after_tp1", "ea_sl_to_tp1_on_tp2", "ea_resolution", "ea_ema_len", "ea_lookback", "ea_factor", "ea_entry_deg", "ea_exit_deg", "ea_atr_len", "ea_exit_mode", "ea_direction", "ea_invert", "ea_sl_usd", "ea_tp_usd", "gg_direction", "gg_level", "gg_fine_shift", "gg_width", "gg_max_entries", "gg_min_profit_usd", "gg_sl_usd", "gg_resolution", "gb_resolution", "gb_level", "gb_invert", "gb_wf_on", "gb_wf_tf", "gb_wf_line", "gb_wf_n1", "gb_wf_n2", "gb_wf_sig", "gb_wf_scale", "gb_ema_len", "gb_only_flip", "gb_instant", "gb_sl_line", "gb_always_in", "gb_be_plus_usd", "gb_sl_line_buf_usd", "gb_fine_shift", "gb_width", "gb_exit_mode", "gb_direction_mode", "gb_sl_usd", "gb_tp_usd", "gb_tp_mode", "gb_tp1_usd", "gb_tp2_usd", "gb_tp3_usd", "gb_tp1_pct", "gb_tp2_pct", "gb_be_trigger_usd", "gb_be_after_tp1", "gb_sl_to_tp1_on_tp2", "gb_sl_cooldown_seconds", "gq_resolution", "gq_htf_resolution", "gq_rsi_len", "gq_ma_len", "gq_buy_level", "gq_sell_level", "gq_direction_mode", "gq_atr_len", "gq_entry_cond", "gq_exit_mode", "gq_sl_mult", "gq_tp1_rr", "gq_tp1_pct", "gq_sl_cooldown_seconds", "pa_resolution", "pa_period1", "pa_mult1", "pa_period2", "pa_mult2", "pa_direction_mode", "pa_wt_exit_enabled", "pa_wt_level", "pa_sl_usd", "pa_tp_usd", "pa_sl_cooldown_seconds", "we_resolution", "we_zone_tf", "we_zone_mode", "we_ema_len", "we_sensitivity", "we_fast_len", "we_slow_len", "we_channel_len", "we_bb_mult", "we_dead_len", "we_dead_mult", "we_exit_mode", "we_direction_mode", "we_sl_usd", "we_tp_usd", "we_sl_cooldown_seconds", "lb_resolution", "lb_pivot_left", "lb_pivot_right", "lb_inval_tol_pct", "lb_retest_tol_pct", "lb_strict_wick", "lb_max_pen_pct", "lb_require_sweep", "lb_box_mode", "lb_entry_mode", "lb_max_age", "lb_direction_mode", "lb_rr", "lb_be_frac", "lb_sl_buffer_pct", "lb_min_risk_pct", "lb_max_risk_pct", "lb_need_reaction", "lb_need_breakout", "lb_need_rejection", "lb_sl_mode", "lb_min_tp_pct", "lb_be_offset_pct", "lb_tp1_pct", "lb_session_on", "lb_session_from", "lb_session_to", "lb_sl_cooldown_seconds", "pv_resolution", "pv_left", "pv_right", "pv_buffer_pct", "pv_candle_type", "pv_renko_mode", "pv_renko_atr_len", "pv_renko_mult", "pv_renko_pct", "pv_exit_mode", "pv_direction_mode", "pv_sl_usd", "pv_tp_usd", "pv_profit_only_close", "pv_tp_mode", "pv_be_trigger_usd", "pv_tp1_usd", "pv_tp2_usd", "pv_tp3_usd", "pv_tp1_pct", "pv_tp2_pct", "pv_be_after_tp1", "pv_sl_to_tp1_on_tp2", "pv_sl_cooldown_seconds", "ar_resolution", "ar_atr_len", "ar_center_inf", "ar_territory_inf", "ar_shock", "ar_drive_len", "ar_persist_len", "ar_min_migration", "ar_persist_inf", "ar_reversal_thr", "ar_overlap_len", "ar_overlap_prot", "ar_exit_mode", "ar_direction_mode", "ar_sl_usd", "ar_tp_usd", "ar_profit_only_close", "ar_tp_mode", "ar_be_trigger_usd", "ar_trail_start_usd", "ar_trail_usd", "ar_tp1_usd", "ar_tp2_usd", "ar_tp3_usd", "ar_tp1_pct", "ar_tp2_pct", "ar_be_after_tp1", "ar_sl_to_tp1_on_tp2", "ar_sl_cooldown_seconds", "mf_resolution", "mf_entry_mode", "mf_early_max", "mf_mom_len", "mf_smooth_len", "mf_exit_mode", "mf_direction_mode", "mf_sl_usd", "mf_tp_usd", "mf_profit_only_close", "mf_tp_mode", "mf_tp1_usd", "mf_tp2_usd", "mf_tp3_usd", "mf_tp1_pct", "mf_tp2_pct", "mf_be_after_tp1", "mf_sl_to_tp1_on_tp2", "mf_sl_cooldown_seconds", "wd_resolution", "wd_src", "wd_n1", "wd_n2", "wd_sig_len", "wd_wave_scale", "wd_line", "wd_pivot_left", "wd_pivot_right", "wd_min_range", "wd_max_range", "wd_div_ob", "wd_div_os", "wd_exit_zone", "wd_entry_type", "wd_cross_zone", "wd_max_entries", "wd_profit_only_close", "wd_add_dist_pct", "wd_add_dist_dir", "wd_tp_mode", "wd_tp1_usd", "wd_tp2_usd", "wd_tp3_usd", "wd_tp1_pct", "wd_tp2_pct", "wd_be_after_tp1", "wd_sl_to_tp1_on_tp2", "wd_use_regular", "wd_use_hidden", "wd_exit_mode", "wd_direction_mode", "wd_sl_usd", "wd_tp_usd", "wd_sl_cooldown_seconds",
                "vc_resolution","vc_ema_len","vc_source","vc_anchor","vc_band_mult","vc_band_volume","vc_direction_mode","vc_sl_buffer_pct","vc_be_pct","vc_tp_mode","vc_tp_usd","vc_wa_tf","vc_wa_src","vc_wa_n1","vc_wa_n2","vc_wa_sig_len","vc_wa_wave_scale","vc_wa_zone","vc_tp1_on","vc_tp1_rr","vc_tp1_pct","vc_adx_min","vc_adx_len","vc_adx_directional","vc_cross_min_pct","vc_cross_confirm","rlm_resolution","rlm_swing_len","rlm_level_tol","rlm_min_touches","rlm_half_life","rlm_levels_per_side","rlm_min_score","rlm_reject_clv","rlm_cooldown","rlm_sl_usd","rlm_tp_usd","rlm_atr_len","rlm_tp1_r","rlm_tp2_r","rlm_tp3_r","rlm_tp1_close_pct","rlm_tp2_close_pct","rlm_direction_mode","rlm_candle_type","rlm_trend_filter","rlm_trend_tf","rlm_trend_mode","rlm_trend_ilen","rlm_trend_slen","rlm_sl_mode","rlm_be_after_tp1","rlm_reverse",
                "tfl_resolution", "tfl_trend_tf", "tfl_trend_mode", "tfl_trend_ilen", "tfl_trend_slen", "tfl_direction_mode", "tfl_tp_usd", "tfl_sl_usd", "tfl_max_entries", "tfl_flip_mode",
                "pm_resolution", "pm_len", "pm_long", "pm_short", "pm_direction_mode", "pm_sl_usd", "pm_tp_usd", "pm_trail_usd", "pm_sl_cooldown_seconds",
                "sa_resolution", "sa_start", "sa_inc", "sa_max", "sa_ema_len", "sa_max_bars", "sa_direction_mode", "sa_exit_on_flip", "sa_be_on", "sa_be_usd", "sa_trail_on", "sa_trail_start_usd", "sa_trail_usd", "sa_sl_usd", "sa_tp_usd",
                "mt_resolution", "mt_use_b1", "mt_block1", "mt_use_b2", "mt_block2", "mt_use_b3", "mt_block3", "mt_n1", "mt_n2", "mt_sig", "mt_scale", "mt_src", "mt_spread_full", "mt_signal_mode", "mt_confirm_bars", "mt_red_below", "mt_green_above", "mt_buy_level", "mt_sell_level", "mt_lookback", "mt_use_limit_filter", "mt_long_limit", "mt_short_limit", "mt_use_accel", "mt_accel", "mt_force_change", "mt_direction_mode", "mt_exit_mode", "mt_sl_usd", "mt_tp_usd", "mt_tp1_close_pct", "mt_tp2_close_pct", "mt_sl_to_breakeven_on_tp1", "mt_sl_to_tp1_on_tp2", "mt_sl_cooldown_seconds",
                "ab_trend_filter_enabled", "ab_trend_filter_resolution", "ab_trend_filter_atr_period", "ab_trend_filter_multiplier",
                "ab_aso_filter_enabled", "ab_aso_filter_length", "ab_aso_filter_mode", "ab_aso_filter_confirm_bars",
                "scalp_timeframe", "scalp_vwap_length", "scalp_rsi_length", "scalp_rsi_upper", "scalp_rsi_lower",
                "scalp_docht_threshold", "scalp_sl_mode", "scalp_sl_pct", "scalp_sl_usd", "scalp_max_nachkauf", "scalp_nachkauf_min_abstand_usd", "scalp_nachkauf_min_candles", "scalp_nachkauf_require_reversal", "scalp_tp1_require_profit", "scalp_tp1_full_close", "scalp_halfway_sl_enabled",
                "scalp_supertrend_filter_enabled", "scalp_supertrend_filter_resolution", "scalp_supertrend_filter_multiplier", "scalp_supertrend_filter_atr_period",
                "scalp_ms_trend_mode", "scalp_ms_trend_tf", "scalp_ms_trend_ilen", "scalp_ms_trend_slen",
                "liq_timeframe", "liq_body_max_pct", "liq_max_levels", "liq_side_filter", "liq_dup_remove", "liq_dup_tolerance_usd",
                "liq_entry_threshold_pct", "liq_tp1_pct", "liq_tp2_pct", "liq_sl_usd", "liq_tp1_require_profit",
                "liq_max_nachkauf", "liq_nachkauf_progress_pct",
                "wa_timeframe", "wa_src", "wa_n1", "wa_n2", "wa_sig_len", "wa_wave_scale", "wa_zone1", "wa_entry_mode", "wa_level", "wa_level_line", "wa_cross_zero", "wa_signal_timing", "wa_tp_cross_zero", "wa_max_nachkauf", "wa_nachkauf_min_pct", "wa_reverse_only_profit",
                "wa_tp_mode", "wa_ueberlauf_level", "wa_tp_usd", "wa_sl_usd",
                "wa_open_every", "wa_trend_mode", "wa_trend_tf", "wa_trend_ilen", "wa_trend_slen"]:
        if key in body:
            cfg[key] = body[key]
    debug_log(f"⚙️ [{symbol}] Konfiguration aktualisiert", cfg)
    await save_bot_configs()
    return web.json_response({"success": True, "config": cfg})


async def handle_control(request):
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    cfg = BOTS[symbol]["config"]
    if "bot_active" in body:
        cfg["bot_active"] = bool(body["bot_active"])
        # session_started: rein prozessinterner Flag (NICHT gespeichert, faellt bei jedem
        # Neustart/Deploy automatisch auf False zurueck) - erst ein manueller Klick auf Start HIER
        # setzt ihn auf True und gibt damit die REST-Kerzen-Abfrage in den Poll-Loops frei (siehe
        # dortige "session_started"-Checks). So loesen nach einem Deploy nicht mehr ALLE vorher
        # aktiven Coins gleichzeitig ihre erste Abfrage aus (das war der IP-Bann-Burst) - jeder
        # Coin bleibt stumm, bis er hier im Panel explizit neu gestartet wird, unabhaengig vom
        # gespeicherten bot_active-Wert.
        BOTS[symbol]["state"]["session_started"] = cfg["bot_active"]
        debug_log(f"{'▶️' if cfg['bot_active'] else '⏸️'} [{symbol}] Bot {'gestartet' if cfg['bot_active'] else 'gestoppt'}")
        await save_bot_configs()  # sonst geht bot_active bei Neustart/Redeploy verloren
    return web.json_response({"success": True, "bot_active": cfg["bot_active"]})


BACKTEST_TIMEOUT_SECONDS = 90  # siehe Kommentar in handle_backtest - verhindert unbegrenzt
# haengende Backtest-Tasks, die den globalen Binance-Throttle fuer alle Live-Coins blockieren


async def handle_wa_trend(request):
    """Trend (Marktstruktur BOS/CHoCH) aller Zeitebenen fuers Dashboard - 60 s gecacht."""
    from strategies import wa_trend_table, _wa_trend_cfg
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    cfg = BOTS[symbol]["config"]
    ent = _wa_trend_ui_cache.get(symbol)
    if ent and time.time() - ent[0] < 60 and ent[2] == (cfg.get("wa_trend_ilen"), cfg.get("wa_trend_slen")):
        rows = ent[1]
    else:
        rows = await wa_trend_table(symbol, cfg)
        _wa_trend_ui_cache[symbol] = (time.time(), rows, (cfg.get("wa_trend_ilen"), cfg.get("wa_trend_slen")))
    mode, tf, _i, _s = _wa_trend_cfg(cfg)
    return web.json_response({"rows": rows, "mode": mode, "tf": tf, "active": BOTS[symbol]["state"].get("wa_trend", 0)})


_wa_trend_ui_cache = {}


_gc_trend_ui_cache = {}


async def handle_gc_trend(request):
    """Trend (Marktstruktur BOS/CHoCH) aller Zeitebenen fuer das Grid-Bot-Panel - 30 s gecacht."""
    from strategies import gc_trend_table, _gc_trend_cfg
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    cfg = BOTS[symbol]["config"]
    sig = (cfg.get("gc_trend_ilen"), cfg.get("gc_trend_slen"), cfg.get("wa_n1"), cfg.get("wa_n2"), cfg.get("wa_sig_len"), cfg.get("wa_entry_mode"), cfg.get("wa_zone1"), cfg.get("wa_level"), cfg.get("wa_level_line"), cfg.get("wa_cross_zero"))
    ent = _gc_trend_ui_cache.get(symbol)
    if ent and time.time() - ent[0] < 30 and ent[2] == sig:
        rows = ent[1]
    else:
        rows = await gc_trend_table(symbol, cfg)
        _gc_trend_ui_cache[symbol] = (time.time(), rows, sig)
    mode, tf, _i, _s = _gc_trend_cfg(cfg)
    return web.json_response({"rows": rows, "mode": mode, "tf": tf, "active": BOTS[symbol]["state"].get("gc_trend", 0)})

_scalp_trend_ui_cache = {}


async def handle_scalp_trend(request):
    """Marktstruktur-Trend (10s/30s/1m/5m/...) fuers Scalp-Dashboard - 10 s gecacht."""
    from strategies import scalp_trend_table
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    cfg = BOTS[symbol]["config"]
    ent = _scalp_trend_ui_cache.get(symbol)
    sig = (cfg.get("scalp_ms_trend_ilen"), cfg.get("scalp_ms_trend_slen"))
    if ent and time.time() - ent[0] < 10 and ent[2] == sig:
        rows = ent[1]
    else:
        rows = await scalp_trend_table(symbol, BOTS[symbol]["state"], cfg)
        _scalp_trend_ui_cache[symbol] = (time.time(), rows, sig)
    return web.json_response({"rows": rows, "mode": cfg.get("scalp_ms_trend_mode", "off"), "tf": cfg.get("scalp_ms_trend_tf", "5m")})


async def handle_wa_live_chart(request):
    """Live-Chart fuer Wellenanker im Dashboard: Kerzen (inkl. laufender Kerze), Wellenlinien, Signale, Position."""
    from strategies import fetch_candles_binance_multi, wa_chart_payload, mt_chart_payload
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    cfg = BOTS[symbol]["config"]
    st = BOTS[symbol]["state"]
    n1, n2, sl = int(cfg.get("wa_n1", 10)), int(cfg.get("wa_n2", 21)), int(cfg.get("wa_sig_len", 4))
    bars = max(300, (n1 + n2 + sl + 20) * 3)
    is_wa = cfg.get("entry_mode") == "wellenanker"
    is_mt = cfg.get("entry_mode") == "mtf_spread"
    is_pm = cfg.get("entry_mode") == "pure_momentum"
    is_dv = cfg.get("entry_mode") == "dollar701"
    is_gq = cfg.get("entry_mode") == "gold_scalper"
    is_pa = cfg.get("entry_mode") == "punk_algo"
    is_we = cfg.get("entry_mode") == "wae_ema"
    is_wd = cfg.get("entry_mode") == "wt_div"
    is_mf = cfg.get("entry_mode") == "mom_field"
    is_ar = cfg.get("entry_mode") == "auction_trend"
    is_gb = cfg.get("entry_mode") == "green_block"
    is_gg = cfg.get("entry_mode") == "green_grid"
    is_ea = cfg.get("entry_mode") == "ema_angle"
    is_hk = cfg.get("entry_mode") == "hoss_kombi"
    is_rz = cfg.get("entry_mode") == "recovery_zones"
    is_ph = cfg.get("entry_mode") == "phenomenon"
    is_et = cfg.get("entry_mode") == "ema_target"
    is_tm = cfg.get("entry_mode") == "tmo_scalper"
    is_bk = cfg.get("entry_mode") == "block_ema"
    is_pv = cfg.get("entry_mode") == "pivot_reversal"
    is_lb = cfg.get("entry_mode") == "lsob"
    is_tfl = cfg.get("entry_mode") == "trendfolge"
    is_rlm = cfg.get("entry_mode") == "rlm"
    is_vc = cfg.get("entry_mode") == "vwap_cross"
    is_zl = cfg.get("entry_mode") == "zero_lag"
    is_sa = cfg.get("entry_mode") == "sar_ema"
    tf = request.query.get("tf", "")
    SUBMIN = {"5s": 5, "10s": 10, "15s": 15, "30s": 30, "45s": 45}
    _tm_tf_ok = is_tm and tf in ("1m", "2m", "3m", "4m", "5m", "6m", "7m", "8m", "9m", "10m", "12m", "15m", "20m", "30m", "45m", "1h", "2h", "3h", "4h")
    if tf not in ("1m", "3m", "5m", "15m", "30m", "1h", "4h", "1d") and tf not in SUBMIN and not _tm_tf_ok:
        tf = cfg.get("ea_resolution", "5m") if is_ea else cfg.get("hk_resolution", "5m") if is_hk else cfg.get("rz_resolution", "5m") if is_rz else cfg.get("ph_resolution", "5m") if is_ph else cfg.get("et_resolution", "5m") if is_et else cfg.get("tm_resolution", "1m") if is_tm else cfg.get("bk_resolution", "5m") if is_bk else cfg.get("gg_resolution", "1m") if is_gg else cfg.get("gb_resolution", "5m") if is_gb else cfg.get("pv_resolution", "15m") if is_pv else cfg.get("ar_resolution", "15m") if is_ar else cfg.get("lb_resolution", "15m") if is_lb else cfg.get("mf_resolution", "15m") if is_mf else cfg.get("wd_resolution", "15m") if is_wd else cfg.get("we_resolution", "5m") if is_we else cfg.get("pa_resolution", "5m") if is_pa else cfg.get("zl_resolution", "5m") if is_zl else cfg.get("sa_resolution", "5m") if is_sa else cfg.get("vc_resolution", "15m") if is_vc else cfg.get("rlm_resolution", "5m") if is_rlm else cfg.get("tfl_resolution", "1m") if is_tfl else cfg.get("wa_timeframe", "15m") if is_wa else (cfg.get("mt_resolution", "5m") if is_mt else cfg.get("pm_resolution", "5m") if is_pm else cfg.get("dv_resolution", "5m") if is_dv else cfg.get("gq_resolution", "1m") if is_gq else "5m")
        if tf not in ("1m", "3m", "5m", "15m", "30m", "1h", "4h") and tf not in SUBMIN and not re.match(r"^\d{1,4}m$", str(tf)) and not (is_et and re.match(r"^\d{2,4}s$", str(tf)) and int(str(tf)[:-1]) >= 60 and int(str(tf)[:-1]) % 30 == 0):   # eigene Minuten (8m, 24m ...) werden aus 1m-Kerzen zusammengesetzt
            tf = "5m"
    if is_et and re.match(r"^\d{2,4}s$", str(tf)) and tf not in SUBMIN:       # halbe Minuten (90s, 150s ...) aus 1s-Kerzen von Binance
        from ema_target import _fetch_half
        data = await _fetch_half(symbol, tf, 600)
        if not data:
            return web.json_response({"ok": False, "reason": f"lädt noch … (1s-Kerzen von Binance für {tf} fehlen)"})
    elif tf in SUBMIN and (is_hk or is_rz or is_bk or is_ph or is_et):
        from hosskombi import hk_fetch_vol
        _vd = await hk_fetch_vol(symbol, tf, 1000, SUBMIN[tf], "spot")
        data = tuple(_vd[:5]) if _vd else None
        if not data:
            return web.json_response({"ok": False, "reason": f"lädt noch … (1s-Kerzen von Binance für {tf} fehlen)"})
    elif tf in SUBMIN:
        from strategies import get_seconds_candles
        data = get_seconds_candles(st, SUBMIN[tf], 1000)   # aus dem 1s-Puffer des Bots
        if not data:
            return web.json_response({"ok": False, "reason": f"sammelt noch Sekunden-Kerzen für {tf} … (der Puffer füllt sich nach dem Start; Bot einmal aktiv starten)"})
    else:
        data = await fetch_candles_binance_multi(symbol, "1m" if is_tm else tf, count_back=1000, market_type=cfg.get("binance_market_type", "spot"))
    if not data:
        return web.json_response({"ok": False, "reason": "lädt noch … (keine Kerzen erhalten)"})
    ts, o, h, l, c = data
    if len(c) < n1 + n2 + sl + 21:
        return web.json_response({"ok": False, "reason": "lädt noch … (zu wenig Kerzen)"})
    payload = None
    if is_bk:
        from blockema import bk_chart_payload
        payload = await bk_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen fehlen)"})
    elif is_et:
        from ema_target import et_chart_payload
        payload = await et_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen fehlen)"})
    elif is_tm:
        from tmo_scalper import tm_chart_payload
        payload = await tm_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen der drei TMO-Zeitrahmen fehlen)"})
    elif is_ph:
        from phenomenon import ph_chart_payload
        payload = await ph_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen fehlen)"})
    elif is_rz:
        from recoveryzones import rz_chart_payload
        payload = await rz_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen mit Volumen fehlen)"})
    elif is_hk:
        from hosskombi import hk_chart_payload
        payload = await hk_chart_payload(symbol, cfg, tf)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Kerzen mit Volumen fehlen)"})
    elif is_vc:
        from vwap_cross import vc_chart_payload
        payload = await vc_chart_payload(symbol, cfg, ts, o, h, l, c, tf)
    elif is_rlm:
        from rlm import rlm_chart_payload
        payload = await asyncio.to_thread(rlm_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_tfl:
        from trendfolge import tfl_chart_payload
        payload = await asyncio.to_thread(tfl_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_lb:
        from lsob import lb_chart_payload
        payload = await asyncio.to_thread(lb_chart_payload, ts, o, h, l, c, cfg, 1000)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (zu wenig Kerzen für LSOB)"})
    elif is_pv:
        from pivot import pv_chart_payload
        payload = await asyncio.to_thread(pv_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_ar:
        from auction import ar_chart_payload
        payload = await asyncio.to_thread(ar_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_ea:
        from greenblock import ea_chart_payload
        payload = await asyncio.to_thread(ea_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_gg:
        from greenblock import gg_chart_payload
        payload = await asyncio.to_thread(gg_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_gb:
        from greenblock import gb_chart_payload
        payload = await asyncio.to_thread(gb_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_mf:
        from mom_field import mf_chart_payload
        payload = await asyncio.to_thread(mf_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_wd:
        from wt_div import wd_chart_payload
        payload = await asyncio.to_thread(wd_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_we:
        from wae_ema import we_chart_payload
        payload = await we_chart_payload(symbol, cfg, ts, o, h, l, c, tf)
    elif is_pa:
        from punk_algo import pa_chart_payload
        payload = await asyncio.to_thread(pa_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_sa:
        from sar_ema import sa_chart_payload
        payload = await asyncio.to_thread(sa_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_zl:
        from zerolag import zl_chart_payload
        payload = await zl_chart_payload(symbol, cfg, ts, o, h, l, c, tf)
    elif is_gq:
        from goldscalper import gq_chart_payload
        payload = await gq_chart_payload(symbol, cfg, ts, o, h, l, c, 1000)
    elif is_dv:
        from dollar701 import dv_chart_payload
        payload = await asyncio.to_thread(dv_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_pm:
        from pure_momentum import pm_chart_payload
        payload = await asyncio.to_thread(pm_chart_payload, ts, o, h, l, c, cfg, 1000)
    elif is_mt:
        payload = await mt_chart_payload(symbol, ts, o, h, l, c, cfg, 1000)
        if payload is None:
            return web.json_response({"ok": False, "reason": "lädt noch … (Daten der Zeitebenen fehlen)"})
    else:
        payload = await asyncio.to_thread(wa_chart_payload, ts, o, h, l, c, cfg, 1000)
    pos = None
    if st.get("position") and st.get("avg_entry_price"):
        size = st.get("total_coin_size") or 0
        avg = st["avg_entry_price"]
        sl_usd = float(cfg.get("wa_sl_usd", 5.0))
        d = (sl_usd / size) if size else 0
        pos = {"dir": st["position"], "avg": avg, "size": size, "pnl": ((st.get("last_price") or avg) - avg) * size * (1 if st["position"] == "long" else -1),
               "sl": ((avg - d) if st["position"] == "long" else (avg + d)) if is_wa else (st.get("gb_sl_price") if is_gb else st.get("rlm_sl") if is_rlm else st.get("vc_sl") if is_vc else st.get("wd_sl_price") if is_wd else st.get("mf_sl_price") if is_mf else st.get("pv_sl_price") if is_pv else st.get("ar_sl_price") if is_ar else st.get("lb_sl_price") if is_lb else st.get("ea_sl_price") if (is_ea or is_hk or is_rz or is_bk or is_ph or is_et or is_tm) else None),
               "tps": (list((st.get("gb_tps") or [])[int(st.get("gb_tp_done") or 0):]) or ([st["gb_tp_price"]] if st.get("gb_tp_price") else [])) if is_gb else (st.get("rlm_tps") or []) if is_rlm else ((list((st.get("wd_tps") or [])[int(st.get("wd_tp_done") or 0):]) or ([st["wd_tp_price"]] if st.get("wd_tp_price") else [])) if is_wd else (list((st.get("mf_tps") or [])[int(st.get("mf_tp_done") or 0):]) or ([st["mf_tp_price"]] if st.get("mf_tp_price") else [])) if is_mf else ((list((st.get("pv_tps") or [])[int(st.get("pv_tp_done") or 0):]) or ([st["pv_tp_price"]] if st.get("pv_tp_price") else [])) if is_pv else ((list((st.get("ar_tps") or [])[int(st.get("ar_tp_done") or 0):]) or ([st["ar_tp_price"]] if st.get("ar_tp_price") else [])) if is_ar else ([st["lb_tp_price"]] if (is_lb and st.get("lb_tp_price")) else (list((st.get("ea_tps") or [])[int(st.get("ea_tp_done") or 0):]) or ([st["ea_tp_price"]] if st.get("ea_tp_price") else [])) if (is_ea or is_hk or is_rz or is_bk or is_ph or is_et or is_tm) else []))))}
    gv = st.get("gc_view") if cfg.get("entry_mode") == "grid_classic" else None
    grid = {"levels": gv["levels"], "orders": gv["orders"], "lots": gv["lots"]} if gv else None
    structure = []
    if cfg.get("entry_mode") == "grid_classic" and cfg.get("gc_trend_mode", "off") in ("intern", "swing"):
        try:
            from strategies import gc_structure_events
            structure = await gc_structure_events(symbol, cfg, ts)
        except Exception as e:
            debug_log(f"⚠️ Marktstruktur-Overlay fehlgeschlagen: {e}")
    elif is_tfl:
        try:
            from trendfolge import tfl_structure_events
            structure = await tfl_structure_events(symbol, cfg, st, ts)
        except Exception as e:
            debug_log(f"⚠️ Marktstruktur-Overlay (Trendfolge) fehlgeschlagen: {e}")
    overlays = []
    try:
        if tf in SUBMIN:
            raise RuntimeError("keine Overlays für Sekunden-Zeitebenen")
        from strategies import fetch_candles_binance_vol, chart_overlays
        vd, h1 = await asyncio.gather(fetch_candles_binance_vol(symbol, tf, count_back=1000), fetch_candles_binance_vol(symbol, "1h", count_back=1000))
        if vd:
            vmap = dict(zip(vd[0], vd[5]))
            vol = [vmap.get(t, 0.0) for t in ts]
            overlays = await asyncio.to_thread(chart_overlays, ts, h, l, c, vol, h1)
    except Exception as e:
        if tf not in SUBMIN:
            debug_log(f"⚠️ Chart-Overlays fehlgeschlagen: {e}")
    # echte Ein-/Ausstiege des Bots (aus dem Trade-Log und der offenen Position) fuer den Chart
    trade_marks = []
    try:
        import bisect
        ct = [cd["time"] for cd in payload.get("candles", [])]

        def _snap(iso):
            if not iso or not ct:
                return None
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=DISPLAY_TZ) if DISPLAY_TZ is not None else dt
            t = int(dt.timestamp())
            if t < ct[0]:
                return None
            return ct[max(0, bisect.bisect_right(ct, t) - 1)]
        seen_open = set()
        for tr in (st.get("trade_log") or [])[-40:]:
            d = "long" if tr.get("side") == "long" else "short"
            key = (tr.get("opened_at"), d)
            t_in, t_out = _snap(tr.get("opened_at")), _snap(tr.get("closed_at"))
            if t_in and key not in seen_open:
                seen_open.add(key)
                trade_marks.append({"time": t_in, "kind": "entry", "dir": d, "price": tr.get("avg_entry")})
            if t_out:
                trade_marks.append({"time": t_out, "kind": "exit", "dir": d, "price": tr.get("exit"), "pnl": tr.get("pnl_usd"), "reason": tr.get("reason"), "partial": bool(tr.get("partial"))})
        for en in (st.get("current_position_entries") or []):
            t_in = _snap(en.get("time"))
            if t_in and st.get("position"):
                trade_marks.append({"time": t_in, "kind": "entry", "dir": st["position"], "price": en.get("price")})
    except Exception as e:
        debug_log(f"⚠️ Chart-Trade-Markierungen fehlgeschlagen: {e}")
    for ln in (payload.pop("vc_lines", None) or []) + (payload.pop("zl_lines", None) or []) + (payload.pop("sa_lines", None) or []) + (payload.pop("gb_lines", None) or []):   # Linien der Strategie
        if ln.get("data"):
            overlays.append(ln)
    payload.update({"trade_marks": trade_marks, "ok": True, "price": st.get("last_price"), "position": pos, "resolution": tf, "grid": grid, "overlays": overlays, "structure": structure,
                    "active": bool(cfg.get("bot_active"))})
    return web.json_response(payload)


async def _enrich_trade_excursions(symbol, cfg, result, max_days=60):
    """Ergaenzt jeden geschlossenen Backtest-Trade um den tiefsten (mae_usd, <= 0) und hoechsten (mfe_usd, >= 0) Stand
    des offenen PnL waehrend der Haltedauer - berechnet aus 1-Minuten-Kerzen (Hoch/Tief). Generisch fuer alle Strategien:
    Positionsgroesse = pnl / (Ausstieg - Einstieg), Kerzenlaenge = Median aus (exit_ts - entry_ts) / bars_held.
    Annahme: Einstieg zum Schluss der Signalkerze (entry_ts + Kerzenlaenge) - wie bei den Strategien ueblich; es ist eine NAEHERUNG
    (1m-Kerzen, keine Ticks). Gibt einen Hinweistext (oder '') zurueck; Fehler brechen den Backtest nie ab."""
    import bisect, statistics, time as _t
    trades = result.get("trades") if isinstance(result, dict) else None
    closed = [t for t in (trades or []) if t.get("pnl") is not None and t.get("exit") is not None and t.get("entry_ts") and t.get("exit_ts")]
    if not closed:
        return ""
    first = min(t["entry_ts"] for t in closed)
    need_days = (_t.time() * 1000 - first) / 86400000 + 0.2
    if need_days > max_days:
        return f"Tiefster/höchster Stand je Trade: nur bis {max_days} Tage verfügbar."
    lens = [(t["exit_ts"] - t["entry_ts"]) / t["bars_held"] for t in closed if t.get("bars_held")]
    bar_ms = statistics.median(lens) if lens else 0
    from wae_ema import _we_candles
    candles, err, _src = await _we_candles(symbol, "1m", need_days, 100_000, market_type=cfg.get("binance_market_type", "spot"))
    if err or not candles or not candles[0]:
        return "Tiefster/höchster Stand je Trade: 1-Minuten-Kerzen nicht verfügbar."
    ts, hi, lo = candles[0], candles[2], candles[3]   # Kerzen-Tupel hat 6 Felder (ts, o, h, l, c, Volumen)
    n_ok = 0
    for t in closed:
        entry, ex, pnl = float(t["entry"]), float(t["exit"]), float(t["pnl"])
        long_ = t.get("dir") == "long"
        diff = (ex - entry) if long_ else (entry - ex)
        if abs(diff) > 1e-12 and abs(pnl) > 0:
            size = pnl / diff
        else:
            m, lev = cfg.get("margin"), cfg.get("leverage")
            size = (float(m) * float(lev) / entry) if (m and lev and entry) else 0.0
        a = bisect.bisect_left(ts, t["entry_ts"] + bar_ms)
        b = bisect.bisect_right(ts, t["exit_ts"] + bar_ms - 1)
        if size <= 0 or b <= a:
            continue
        hmax, lmin = max(hi[a:b]), min(lo[a:b])
        best = (hmax - entry) * size if long_ else (entry - lmin) * size
        worst = (lmin - entry) * size if long_ else (entry - hmax) * size
        t["mfe_usd"] = round(max(best, pnl, 0.0), 2)
        t["mae_usd"] = round(min(worst, pnl, 0.0), 2)
        n_ok += 1
    if not n_ok:
        return ""
    w = [t["mae_usd"] for t in closed if "mae_usd" in t and t["pnl"] > 0]
    l = [t["mfe_usd"] for t in closed if "mfe_usd" in t and t["pnl"] < 0]
    txt = "Tiefster/höchster Stand je Trade aus 1m-Kerzen (Näherung)."
    if w:
        txt += f" Gewinner-Trades waren im Schnitt bis {round(sum(w) / len(w), 2)} $ im Minus (SL darunter würde sie abschneiden)."
    if l:
        txt += f" Verlierer-Trades waren im Schnitt bis +{round(sum(l) / len(l), 2)} $ im Plus."
    return txt


async def handle_backtest(request):
    from strategies import run_backtest
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    days = body.get("days", 30)
    try:
        days = max(1 / 24, min(365, float(days)))  # Untergrenze 1 Stunde statt 1 Tag - fuer kleine Zeiteinheiten per "Zeitraum-Einheit: Stunden" im Formular
    except (TypeError, ValueError):
        days = 30
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1
    cfg = dict(BOTS[symbol]["config"])  # Kopie - Backtest darf die Live-Config nicht veraendern
    overrides = body.get("config")
    if isinstance(overrides, dict):
        # Nur bekannte Config-Felder uebernehmen (das Formular schickt ohnehin nur solche) -
        # so testet der Backtest immer das, was gerade im Formular steht, auch wenn noch
        # nicht auf "Speichern" geklickt wurde.
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    entry_mode = cfg["entry_mode"]
    # BACKTEST_TIMEOUT_SECONDS: ohne dieses Limit kann ein Backtest (v.a. bei Sekunden-
    # Aufloesungen wie 5s/10s/15s/30s/45s ueber mehrere Tage/Wochen) im schlimmsten Fall
    # unbegrenzt lange im Hintergrund weiterlaufen - selbst wenn der Browser-Tab laengst
    # geschlossen wurde, der aiohttp-Request also niemand mehr zuhoert. Beobachtet: ein
    # solcher haengender Task blockierte ueber eine Stunde denselben globalen Binance-
    # Throttle/Lock, den auch die LIVE-Strategien aller anderen Coins benutzen - die
    # bekamen in der Zeit "zu wenig Kerzen" bzw. "keine Kerzen erhalten". asyncio.wait_for
    # bricht die Coroutine nach Ablauf hart ab (CancelledError propagiert nach innen),
    # damit sowas nie wieder unbegrenzt weiterlaufen und Ressourcen binden kann.
    try:
        if entry_mode == "green_grid":
            from greenblock import run_gg_backtest
            _bt_job = run_gg_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "ema_angle":
            from greenblock import run_ea_backtest
            _bt_job = run_ea_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "hoss_kombi":
            from hosskombi import run_hk_backtest
            _bt_job = run_hk_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "block_ema":
            from blockema import run_bk_backtest
            _bt_job = run_bk_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "ema_target":
            from ema_target import run_et_backtest
            _bt_job = run_et_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "tmo_scalper":
            from tmo_scalper import run_tm_backtest
            _bt_job = run_tm_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "phenomenon":
            from phenomenon import run_ph_backtest
            _bt_job = run_ph_backtest(symbol, cfg, days, exclude_top_n)
        elif entry_mode == "recovery_zones":
            from recoveryzones import run_rz_backtest
            _bt_job = run_rz_backtest(symbol, cfg, days, exclude_top_n)
        else:
            _bt_job = run_backtest(symbol, entry_mode, cfg, days, exclude_top_n)
        result = await asyncio.wait_for(
            _bt_job,
            timeout=BACKTEST_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        debug_log(f"⏱️ [{symbol}] Backtest ({entry_mode}) nach {BACKTEST_TIMEOUT_SECONDS}s abgebrochen (Timeout)",
                  {"days": days})
        return web.json_response({
            "error": f"Backtest nach {BACKTEST_TIMEOUT_SECONDS}s abgebrochen (Timeout) - "
                     f"wahrscheinlich zu viele Kerzen fuer den gewaehlten Zeitraum/Aufloesung. "
                     f"Bei Sekunden-Aufloesungen (5s/10s/15s/30s/45s) einen kuerzeren Zeitraum wählen."
        }, status=504)
    except Exception as e:
        # Ohne dieses try/except wuerde ein unerwarteter Fehler (z.B. bei sehr kurzen Zeitraeumen
        # mit zu wenig Kerzen fuer die Einschwingphase eines Filters) als rohe aiohttp-Fehlerseite
        # statt JSON beim Frontend ankommen - der Browser bricht dann mit einem kryptischen
        # "JSON.parse"-Fehler ab, statt die eigentliche Ursache anzuzeigen.
        debug_log(f"⚠️ [{symbol}] Backtest ({entry_mode}) fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Backtest fehlgeschlagen: {e}"}, status=500)
    if isinstance(result, dict) and not result.get("error") and isinstance(result.get("stats"), dict) and result["stats"].get("gross_profit_usd") is None:
        _tr = [t for t in (result.get("trades") or []) if isinstance(t, dict) and isinstance(t.get("pnl"), (int, float))]
        result["stats"]["gross_profit_usd"] = round(sum(t["pnl"] for t in _tr if t["pnl"] > 0), 2)    # Summe aller Gewinne
        result["stats"]["gross_loss_usd"] = round(sum(t["pnl"] for t in _tr if t["pnl"] < 0), 2)      # Summe aller Verluste
    if isinstance(result, dict) and not result.get("error"):
        try:
            extra = await asyncio.wait_for(_enrich_trade_excursions(symbol, cfg, result), timeout=25)
            if extra:
                result["note"] = (result.get("note", "") + " " + extra).strip()
        except asyncio.TimeoutError:
            result["note"] = (result.get("note", "") + " Tiefster/höchster Stand je Trade: 1m-Kerzen laden dauert noch (beim nächsten Backtest aus dem Cache).").strip()
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] Trade-Extremwerte fehlgeschlagen", {"error": str(e)})
    return web.json_response(result)


async def handle_ab_signal_sweep(request):
    """'Monte-Carlo'-Sweep fuer Al-Shatri Breakout: Breakout-Range x schnelle EMA x langsame EMA,
    unabhaengig vom SuperTrend-Trendfilter (der bleibt unveraendert wie konfiguriert), siehe
    run_ab_signal_sweep."""
    from strategies import run_ab_signal_sweep
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        lookback_min = max(2, int(body.get("lookback_min", 10)))
        lookback_max = max(lookback_min, int(body.get("lookback_max", 60)))
        lookback_step = max(1, int(body.get("lookback_step", 10)))
        fast_min = max(2, int(body.get("fast_min", 10)))
        fast_max = max(fast_min, int(body.get("fast_max", 60)))
        fast_step = max(1, int(body.get("fast_step", 10)))
        slow_min = max(2, int(body.get("slow_min", 30)))
        slow_max = max(slow_min, int(body.get("slow_max", 150)))
        slow_step = max(1, int(body.get("slow_step", 20)))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1

    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})

    result = await run_ab_signal_sweep(symbol, cfg, days, lookback_min, lookback_max, lookback_step,
                                        fast_min, fast_max, fast_step, slow_min, slow_max, slow_step, exclude_top_n)
    return web.json_response(result)


async def handle_er_sweep(request):
    """Sweep EMA-Laenge x RSI-Laenge fuer die Strategie EMA + RSI, siehe run_er_sweep."""
    from strategies import run_er_sweep
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        ema_min = max(1, int(body.get("ema_min", 5)))
        ema_max = max(ema_min, int(body.get("ema_max", 50)))
        ema_step = max(1, int(body.get("ema_step", 5)))
        rsi_min = max(2, int(body.get("rsi_min", 7)))
        rsi_max = max(rsi_min, int(body.get("rsi_max", 28)))
        rsi_step = max(1, int(body.get("rsi_step", 7)))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await run_er_sweep(symbol, cfg, days, ema_min, ema_max, ema_step, rsi_min, rsi_max, rsi_step, exclude_top_n)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] EMA+RSI-Sweep fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Sweep fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_liq_sweep(request):
    """'Monte-Carlo'-Sweep fuer Liquidity Waves: Einstiegs-Schwelle x Levels keep alive,
    siehe run_liq_sweep."""
    from strategies import run_liq_sweep
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        entry_min = max(0.1, float(body.get("entry_min", 1.0)))
        entry_max = max(entry_min, float(body.get("entry_max", 10.0)))
        entry_step = max(0.1, float(body.get("entry_step", 1.0)))
        levels_min = max(1, int(body.get("levels_min", 30)))
        levels_max = max(levels_min, int(body.get("levels_max", 100)))
        levels_step = max(1, int(body.get("levels_step", 5)))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1

    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})

    try:
        result = await run_liq_sweep(symbol, cfg, days, entry_min, entry_max, entry_step,
                                      levels_min, levels_max, levels_step, exclude_top_n)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Liquidity-Waves-Sweep fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Sweep fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_wa_sweep(request):
    """'Monte-Carlo'-Sweep fuer Wellenanker: Zone 1 x Max. Nachkäufe (0-20) x Stop-Loss ($),
    siehe run_wa_sweep."""
    from strategies import run_wa_sweep
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        zone1_min = max(1.0, float(body.get("zone1_min", 30.0)))
        zone1_max = max(zone1_min, float(body.get("zone1_max", 80.0)))
        zone1_step = max(0.1, float(body.get("zone1_step", 1.0)))
        level_min = max(0.0, min(30.0, float(body.get("level_min", 0.0))))
        level_max = max(level_min, min(30.0, float(body.get("level_max", 30.0))))
        level_step = max(0.1, float(body.get("level_step", 2.0)))
        nachkauf_min = max(0, min(20, int(body.get("nachkauf_min", 0))))
        nachkauf_max = max(nachkauf_min, min(20, int(body.get("nachkauf_max", 4))))
        sl_min = max(0.1, float(body.get("sl_min", 5.0)))
        sl_max = max(sl_min, float(body.get("sl_max", 25.0)))
        sl_step = max(0.1, float(body.get("sl_step", 2.0)))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1

    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})

    try:
        if cfg.get("wa_entry_mode") == "level":
            zone1_min, zone1_max, zone1_step = level_min, level_max, level_step   # im Level-Modus wird der Abstand 0-30 getestet
        lines = body.get("level_lines")
        result = await run_wa_sweep(symbol, cfg, days, zone1_min, zone1_max, zone1_step,
                                     nachkauf_min, nachkauf_max, sl_min, sl_max, sl_step, exclude_top_n,
                                     lines if isinstance(lines, list) else None)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Wellenanker-Sweep fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Sweep fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_dv_montecarlo(request):
    """Monte-Carlo-Backtest fuer Dollar701: zufaellige Kombinationen aus Sensitivity x SL x TP, siehe run_dv_montecarlo."""
    from dollar701 import run_dv_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(2000, int(body.get("runs", 300))))
        sens_min = float(body.get("sens_min", 3.0)); sens_max = float(body.get("sens_max", 12.0))
        sl_min = float(body.get("sl_min", 1.0)); sl_max = float(body.get("sl_max", 10.0))
        tp_min = float(body.get("tp_min", 1.0)); tp_max = float(body.get("tp_max", 10.0))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(
            run_dv_montecarlo(symbol, cfg, days, runs, sens_min, sens_max, sl_min, sl_max, tp_min, tp_max, exclude_top_n, seed),
            timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Dollar701-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_zl_montecarlo(request):
    """Monte-Carlo fuer Zero Lag Trend: Laenge x Band-Faktor x Wellenanker-Zone x Wellenanker-Kerzen (siehe run_zl_montecarlo)."""
    from zerolag import run_zl_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(2000, int(body.get("runs", 500))))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(
            run_zl_montecarlo(symbol, cfg, days, body.get("lengths", ""), body.get("mults", ""),
                              body.get("wf_zones", ""), body.get("wf_bars", ""), runs, exclude_top_n, seed),
            timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe, weniger Werte je Achse oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Zero-Lag-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_sa_montecarlo(request):
    """Monte-Carlo fuer SAR + EMA: SAR Start x Schritt x Maximum x EMA-Laenge (siehe run_sa_montecarlo)."""
    from sar_ema import run_sa_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(2000, int(body.get("runs", 500))))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(
            run_sa_montecarlo(symbol, cfg, days, body.get("starts", ""), body.get("incs", ""),
                              body.get("maxs", ""), body.get("emas", ""), body.get("exits"), runs, exclude_top_n, seed),
            timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe, weniger Werte je Achse oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] SAR-EMA-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_vc_montecarlo(request):
    """Monte-Carlo fuer EMA 9 + VWAP: Zeitebene x EMA x Mindestabstand x Bestaetigung x ADX, siehe run_vc_montecarlo."""
    from vwap_cross import run_vc_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(2000, int(body.get("runs", 500))))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(
            run_vc_montecarlo(symbol, cfg, days, body.get("resolutions", ""), body.get("ema_lens", ""),
                              body.get("min_pcts", ""), body.get("confirms", ""), body.get("adx_mins", ""),
                              runs, exclude_top_n, seed),
            timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe, weniger Werte je Achse oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] EMA9+VWAP-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_gq_montecarlo(request):
    """Monte-Carlo-Backtest fuer den Gold Scalper: Zeitrahmen x ATR-Baender, siehe run_gq_montecarlo."""
    from goldscalper import run_gq_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(2000, int(body.get("runs", 500))))
        mult_min = float(body.get("mult_min", 1.0)); mult_max = float(body.get("mult_max", 3.0))
        mult_step = float(body.get("mult_step", 0.2))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(
            run_gq_montecarlo(symbol, cfg, days, body.get("resolutions", ""), mult_min, mult_max, mult_step, runs, exclude_top_n, seed,
                               htf_resolutions=body.get("htf_resolutions", "")),
            timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe, weniger Zeitrahmen oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Gold-Scalper-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_pa_montecarlo(request):
    """Monte-Carlo fuer Punk Algo: zufaellige Kombinationen aus Periode 1/2 und Multiplikator 1/2 mit Training/Test-Trennung."""
    from punk_algo import run_pa_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(1000, int(body.get("runs", 300))))
        ranges = {k: (float(body.get(k + "_min")), float(body.get(k + "_max"))) for k in ("p1", "m1", "p2", "m2")}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_pa_montecarlo(symbol, cfg, days, runs, ranges, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Punk-Algo-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_wd_montecarlo(request):
    """Monte-Carlo fuer WT-Divergenz: zufaellige Kombinationen der ausgewaehlten Werte mit Training/Test-Trennung."""
    from wt_div import run_wd_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 60))))
        runs = max(1, min(1000, int(body.get("runs", 200))))
        vary = {str(k): (float(v[0]), float(v[1])) for k, v in (body.get("vary") or {}).items()}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError, IndexError, AttributeError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_wd_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] WT-Divergenz-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_ar_montecarlo(request):
    """Monte-Carlo fuer Auction Range Migration: zufaellige Kombinationen der ausgewaehlten Werte mit Training/Test-Trennung."""
    from auction import run_ar_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 60))))
        runs = max(1, min(1000, int(body.get("runs", 200))))
        vary = {str(k): (float(v[0]), float(v[1])) for k, v in (body.get("vary") or {}).items()}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError, IndexError, AttributeError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_ar_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Auction-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_gb_montecarlo(request):
    """Monte-Carlo fuer Green Block: zufaellige Kombinationen der ausgewaehlten Werte mit Training/Test-Trennung."""
    from greenblock import run_gb_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 60))))
        runs = max(1, min(1000, int(body.get("runs", 200))))
        vary = {str(k): (float(v[0]), float(v[1])) for k, v in (body.get("vary") or {}).items()}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError, IndexError, AttributeError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    if body.get("strategy") == "ph":   # PHENOMENON: Monte-Carlo der Werte bzw. der Zeiteinheiten
        from phenomenon import run_ph_montecarlo, run_ph_tf_montecarlo
        try:
            if body.get("mode") == "tf":
                result = await asyncio.wait_for(run_ph_tf_montecarlo(symbol, cfg, days, [str(x) for x in (body.get("resolutions") or [])], exclude_top_n), timeout=BACKTEST_TIMEOUT_SECONDS)
            else:
                result = await asyncio.wait_for(run_ph_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            return web.json_response({"error": "PHENOMENON-Test abgebrochen (Zeitlimit) - weniger Durchläufe, kürzeren Zeitraum oder weniger Zeiteinheiten wählen."}, status=504)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] PHENOMENON-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
            return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
        return web.json_response(result)
    if body.get("strategy") == "tm":   # TMO Scalper: Monte-Carlo der Werte bzw. der TMO-1-Zeitrahmen
        from tmo_scalper import run_tm_montecarlo, run_tm_tf_montecarlo
        try:
            if body.get("mode") == "tf":
                result = await asyncio.wait_for(run_tm_tf_montecarlo(symbol, cfg, days, [str(x) for x in (body.get("resolutions") or [])], exclude_top_n), timeout=BACKTEST_TIMEOUT_SECONDS)
            else:
                result = await asyncio.wait_for(run_tm_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            return web.json_response({"error": "TMO-Scalper-Test abgebrochen (Zeitlimit) - weniger Durchläufe, kürzeren Zeitraum oder weniger Zeitrahmen wählen."}, status=504)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] TMO-Scalper-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
            return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
        return web.json_response(result)
    if body.get("strategy") == "et":   # EMA Target: Monte-Carlo der EMAs/TP1 bzw. der Zeiteinheiten (auch halbe Minuten)
        from ema_target import run_et_montecarlo, run_et_tf_montecarlo
        try:
            if body.get("mode") == "tf":
                result = await asyncio.wait_for(run_et_tf_montecarlo(symbol, cfg, days, [str(x) for x in (body.get("resolutions") or [])], exclude_top_n), timeout=BACKTEST_TIMEOUT_SECONDS)
            else:
                result = await asyncio.wait_for(run_et_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            return web.json_response({"error": "EMA-Target-Test abgebrochen (Zeitlimit) - weniger Durchläufe, kürzeren Zeitraum oder weniger Zeiteinheiten wählen."}, status=504)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] EMA-Target-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
            return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
        return web.json_response(result)
    if body.get("strategy") == "ea":   # EMA Winkel: Monte-Carlo der Werte bzw. der Zeiteinheiten
        from greenblock import run_ea_montecarlo, run_ea_tf_montecarlo
        try:
            if body.get("mode") == "tf":
                result = await asyncio.wait_for(run_ea_tf_montecarlo(symbol, cfg, days, [str(x) for x in (body.get("resolutions") or [])], exclude_top_n), timeout=BACKTEST_TIMEOUT_SECONDS)
            else:
                result = await asyncio.wait_for(run_ea_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            return web.json_response({"error": "EMA-Winkel-Test abgebrochen (Zeitlimit) - weniger Durchläufe, kürzeren Zeitraum oder weniger Zeiteinheiten wählen."}, status=504)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] EMA-Winkel-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
            return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
        return web.json_response(result)
    if body.get("mode") == "tf":   # Zeiteinheiten-Test (gleiche Einstellungen auf mehreren Zeiteinheiten)
        from greenblock import run_gb_tf_montecarlo
        try:
            result = await asyncio.wait_for(run_gb_tf_montecarlo(symbol, cfg, days, [str(x) for x in (body.get("resolutions") or [])], exclude_top_n), timeout=BACKTEST_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            return web.json_response({"error": "Zeiteinheiten-Test abgebrochen (Zeitlimit) - kürzeren Zeitraum oder weniger Zeiteinheiten wählen."}, status=504)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] Green-Block-Zeiteinheiten-Test fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
            return web.json_response({"error": f"Zeiteinheiten-Test fehlgeschlagen: {e}"}, status=500)
        return web.json_response(result)
    try:
        result = await asyncio.wait_for(run_gb_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Green-Block-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_pv_montecarlo(request):
    """Monte-Carlo fuer Pivot Reversal: zufaellige Kombinationen der ausgewaehlten Werte mit Training/Test-Trennung."""
    from pivot import run_pv_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 60))))
        runs = max(1, min(1000, int(body.get("runs", 200))))
        vary = {str(k): (float(v[0]), float(v[1])) for k, v in (body.get("vary") or {}).items()}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError, IndexError, AttributeError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_pv_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] Pivot-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_we_montecarlo(request):
    """Monte-Carlo fuer WAE-Zonen + EMA: zufaellige Kombinationen der ausgewaehlten Werte mit Training/Test-Trennung."""
    from wae_ema import run_we_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(1000, int(body.get("runs", 200))))
        vary = {str(k): (float(v[0]), float(v[1])) for k, v in (body.get("vary") or {}).items()}
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        max_dd_usd = max(0.0, float(body.get("max_dd_usd") or 0))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError, IndexError, AttributeError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_we_montecarlo(symbol, cfg, days, runs, vary, exclude_top_n, seed, max_dd_usd), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] WAE-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_rlm_montecarlo(request):
    """Monte-Carlo fuer die Reaction Level Matrix: zufaellige Kombinationen aus Score, Swing, Toleranz, Beruehrungen, Ablehnungs-Staerke."""
    from rlm import run_rlm_montecarlo
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        runs = max(1, min(1000, int(body.get("runs", 150))))
        ranges = {k: (float(body.get(k + "_min")), float(body.get(k + "_max"))) for k in ("score", "swing", "tol", "touches", "clv")}
        for k in ("sl", "tp"):
            if body.get(k + "_min") not in (None, ""):
                ranges[k] = (float(body.get(k + "_min")), float(body.get(k + "_max")))
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
        seed = body.get("seed")
        seed = int(seed) if seed not in (None, "") else None
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte in den Bereichen."}, status=400)
    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})
    try:
        result = await asyncio.wait_for(run_rlm_montecarlo(symbol, cfg, days, runs, ranges, exclude_top_n, seed), timeout=BACKTEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Monte-Carlo-Test abgebrochen (Zeitlimit) - weniger Durchläufe oder kürzeren Zeitraum wählen."}, status=504)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] RLM-Monte-Carlo fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Monte-Carlo fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_ab_sweep(request):
    """'Monte-Carlo'-Sweep fuer Al-Shatri Breakout: uebergeordnete SuperTrend-Zeiteinheit(en) x
    Multiplikator-Bereich (Standard 0.1-3.0 in 0.1-Schritten), siehe run_ab_sweep."""
    from strategies import run_ab_sweep
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    try:
        days = max(1, min(365, int(body.get("days", 30))))
        st_mult_min = max(0.1, float(body.get("st_mult_min", 0.1)))
        st_mult_max = max(st_mult_min, float(body.get("st_mult_max", 3.0)))
        st_mult_step = max(0.01, float(body.get("st_mult_step", 0.1)))
    except (TypeError, ValueError):
        return web.json_response({"error": "Ungültige Zahlenwerte im Multiplikator-Bereich."}, status=400)
    try:
        exclude_top_n = max(0, min(50, int(body.get("exclude_top_n", 1))))
    except (TypeError, ValueError):
        exclude_top_n = 1
    timeframes = body.get("timeframes")
    if not isinstance(timeframes, list) or len(timeframes) > 20:
        return web.json_response({"error": "Bitte 1-20 SuperTrend-Zeiteinheiten auswählen."}, status=400)

    cfg = dict(BOTS[symbol]["config"])
    overrides = body.get("config")
    if isinstance(overrides, dict):
        cfg.update({k: v for k, v in overrides.items() if k in cfg})

    try:
        result = await run_ab_sweep(symbol, cfg, days, [str(t) for t in timeframes], st_mult_min, st_mult_max, st_mult_step, exclude_top_n)
    except Exception as e:
        debug_log(f"⚠️ [{symbol}] SuperTrend-Sweep fehlgeschlagen", {"error": str(e), "traceback": traceback.format_exc()})
        return web.json_response({"error": f"Sweep fehlgeschlagen: {e}"}, status=500)
    return web.json_response(result)


async def handle_manual_trade(request):
    """Manueller Buy/Sell-Button (Pocket-Trading-Panel, laeuft parallel zur Automatik):
    - flach -> neue Position in die geklickte Richtung
    - gleiche Richtung bereits offen -> Nachkauf (Ø-Einstieg wird angepasst)
    - Gegenrichtung offen -> erst schliessen, dann in die geklickte Richtung neu eroeffnen"""
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    body = await request.json()
    direction = body.get("direction")
    if direction not in ("long", "short"):
        return web.json_response({"error": "direction muss 'long' oder 'short' sein"}, status=400)
    st = BOTS[symbol]["state"]
    if st["last_price"] is None:
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    price = st["last_price"]

    if st["position"] is not None and st["position"] != direction:
        await execute_exit(symbol, price, "MANUAL-REVERSE")
        price = st["last_price"]

    is_add_on = st["position"] == direction
    ok = await execute_entry(symbol, direction, price, is_add_on=is_add_on)
    if not ok:
        return web.json_response({"error": "Order fehlgeschlagen - siehe Log"}, status=500)
    return web.json_response({"success": True, "position": st["position"], "avg_entry_price": st["avg_entry_price"]})


async def handle_close_position(request):
    """Manuelles sofortiges Schliessen der offenen Position (Market-Order, egal ob TP/SL erreicht)."""
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    st = BOTS[symbol]["state"]
    debug_log(f"🖱️ [{symbol}] Dashboard: 'Position schließen' angefordert (Modus {BOTS[symbol]['config'].get('entry_mode')}, Position {st.get('position')}, "
              f"Größe {st.get('total_coin_size')}, Preis {st.get('last_price')})")
    if BOTS[symbol]["config"].get("entry_mode") == "grid_classic":
        # Grid Classic: Lots sind ein virtuelles Buch - echte Boersen-Position schliessen, Lots leeren, Bot stoppen
        from grid_scalp import gc_manual_close
        try:
            ok, msg = await gc_manual_close(symbol)
        except Exception as e:
            debug_log(f"⚠️ [{symbol}] Grid-Bot: manuelles Schließen fehlgeschlagen", {"error": str(e)})
            return web.json_response({"error": f"Fehler: {e}"}, status=500)
        if not ok:
            return web.json_response({"error": msg}, status=500)
        return web.json_response({"success": True, "message": msg})
    if st["position"] is None:
        debug_log(f"ℹ️ [{symbol}] Schließen abgelehnt: der Bot kennt keine offene Position (st.position ist leer)")
        return web.json_response({"error": "keine offene Position"}, status=400)
    if st["last_price"] is None:
        debug_log(f"ℹ️ [{symbol}] Schließen abgelehnt: kein aktueller Preis bekannt")
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    res = await execute_exit(symbol, st["last_price"], "MANUAL")
    if res is False:
        return web.json_response({"error": "Schließen nicht ausgeführt - Grund steht im Log (Zeile mit dem Coin)"}, status=500)
    return web.json_response({"success": True})


async def handle_reverse_position(request):
    """Manueller Reverse: laufende Position mit EINER Order in die Gegenrichtung drehen (gleiche Groesse)."""
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    st = BOTS[symbol]["state"]
    if st["position"] is None:
        return web.json_response({"error": "keine offene Position zum Umkehren"}, status=400)
    if st["last_price"] is None:
        return web.json_response({"error": "kein aktueller Preis bekannt"}, status=400)
    ok = await execute_reverse(symbol, st["last_price"], "MANUAL-REVERSE")
    if not ok:
        return web.json_response({"error": "Reverse fehlgeschlagen - siehe Log"}, status=500)
    return web.json_response({"success": True, "position": st["position"]})


async def handle_reset(request):
    """Setzt Statistik/Trade-Log/Anker zurueck - nur erlaubt wenn der Bot gerade flach ist."""
    symbol = request.query.get("symbol", SYMBOLS[0]).upper()
    if symbol not in BOTS:
        return web.json_response({"error": "unknown symbol"}, status=404)
    st = BOTS[symbol]["state"]
    if st["position"] is not None:
        return web.json_response({"error": "Position ist noch offen - erst schliessen, dann reset"}, status=400)
    st["stats"] = {"trades": 0, "wins": 0, "losses": 0, "total_pnl_usd": 0.0}
    st["trade_log"] = []
    st["anchor_price"] = st["last_price"]
    st["entry_count"] = 0
    debug_log(f"🔄 [{symbol}] Zurückgesetzt (Statistik, Trade-Log, neuer Anker)")
    await save_bot_state()
    return web.json_response({"success": True})


