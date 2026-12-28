
import os
import json
import time
import asyncio
import socket
from collections import defaultdict

import aiohttp

# ============================================================
# GOLD + SEVEN FOREX PAIRS
# DYNAMIC SL + TP1 + TP2 SIGNAL BOT
# SIGNAL ONLY - NO AUTOMATIC TRADING
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

DERIV_HOST = "api.derivws.com"
DERIV_URL = f"wss://{DERIV_HOST}/trading/v1/options/ws/public"

MARKETS = {
    "frxXAUUSD": "XAUUSD",
    "frxEURUSD": "EURUSD",
    "frxGBPUSD": "GBPUSD",
    "frxUSDJPY": "USDJPY",
    "frxUSDCHF": "USDCHF",
    "frxUSDCAD": "USDCAD",
    "frxAUDUSD": "AUDUSD",
    "frxNZDUSD": "NZDUSD",
}

PIP_SIZE = {
    "frxXAUUSD": 0.10,
    "frxEURUSD": 0.0001,
    "frxGBPUSD": 0.0001,
    "frxUSDJPY": 0.01,
    "frxUSDCHF": 0.0001,
    "frxUSDCAD": 0.0001,
    "frxAUDUSD": 0.0001,
    "frxNZDUSD": 0.0001,
}

HISTORY_COUNT = 5000
M5 = 300
M15 = 900

SCAN_INTERVAL = 60
RECONNECT_SECONDS = 20
REQUEST_TIMEOUT = 30
COOLDOWN_SECONDS = 1800

MIN_ADX = 16.0
ATR_PERIOD = 14
SWING_LOOKBACK = 10

MIN_SL_ATR = 0.80
MAX_SL_ATR = 2.50
SL_BUFFER_ATR = 0.15

TP1_R = 1.0
TP2_R = 2.0

MAX_TRADE_CANDLES = 48

request_id = 1000
last_signal_time = defaultdict(float)
last_signal_candle = {}
last_result_candle = {}
pending_signals = {}


# ============================================================
# LOGGING
# ============================================================

def log(*args):
    print(
        time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        *args,
        flush=True
    )


def market_name(symbol):
    return MARKETS.get(symbol, symbol)


def format_price(symbol, price):
    if "JPY" in symbol:
        return f"{price:.3f}"
    if "XAU" in symbol:
        return f"{price:.2f}"
    return f"{price:.5f}"


def format_pips(symbol, distance):
    pip = PIP_SIZE[symbol]
    return f"{distance / pip:.1f}"


# ============================================================
# TELEGRAM
# ============================================================

async def telegram_send(session, channel, message):

    if not channel or not BOT_TOKEN:
        log("TELEGRAM_CONFIGURATION_ERROR")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={
                "chat_id": channel,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=aiohttp.ClientTimeout(total=20)
        ) as response:

            body = await response.text()

            if response.status != 200:
                log("TELEGRAM_HTTP_ERROR:", response.status, body[:300])
                return False

            data = json.loads(body)

            if not data.get("ok"):
                log("TELEGRAM_API_ERROR:", body[:300])
                return False

            log("TELEGRAM_SENT:", channel)
            return True

    except Exception as exc:
        log("TELEGRAM_ERROR:", repr(exc))
        return False


async def send_signal(session, symbol, signal):

    name = market_name(symbol)

    message = (
        "🚨 GOLD + FOREX SIGNAL\n\n"
        f"Market: {name}\n"
        f"Direction: {signal['direction']}\n"
        "Timeframe: M5\n\n"
        f"Entry: {format_price(symbol, signal['entry'])}\n"
        f"Stop Loss: {format_price(symbol, signal['sl'])}\n"
        f"SL Distance: {signal['sl_pips']} pips\n\n"
        f"🎯 TP1: {format_price(symbol, signal['tp1'])}\n"
        f"🎯 TP2: {format_price(symbol, signal['tp2'])}\n\n"
        "Risk/Reward:\n"
        "TP1 = 1R\n"
        "TP2 = 2R\n\n"
        "SL calculated from market structure + ATR.\n"
        "Signal only. Manage risk carefully."
    )

    return await telegram_send(session, PRIVATE_CHANNEL, message)


async def send_result(session, symbol, direction, result, price):

    message = (
        "📊 TRADE UPDATE\n\n"
        f"Market: {market_name(symbol)}\n"
        f"Direction: {direction}\n"
        f"Result: {result}\n"
        f"Price: {format_price(symbol, price)}\n"
        "Timeframe: M5"
    )

    await telegram_send(session, PRIVATE_CHANNEL, message)

    if PUBLIC_CHANNEL:
        await telegram_send(session, PUBLIC_CHANNEL, message)


# ============================================================
# DERIV REQUEST
# ============================================================

async def deriv_request(ws, payload):

    global request_id

    if ws.closed:
        raise ConnectionError("WebSocket closed")

    request_id += 1
    rid = request_id

    outgoing = dict(payload)
    outgoing["req_id"] = rid

    await ws.send_json(outgoing)

    deadline = time.monotonic() + REQUEST_TIMEOUT

    while True:

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError("Deriv request timeout")

        msg = await asyncio.wait_for(
            ws.receive(),
            timeout=remaining
        )

        if msg.type == aiohttp.WSMsgType.TEXT:

            data = json.loads(msg.data)

            if data.get("req_id") != rid:
                continue

            if data.get("error"):
                raise RuntimeError(str(data["error"]))

            return data

        if msg.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.ERROR
        ):
            raise ConnectionError("Deriv connection lost")


# ============================================================
# MARKET DISCOVERY
# ============================================================

async def load_markets(ws):

    response = await deriv_request(
        ws,
        {"active_symbols": "brief"}
    )

    found = {}

    for item in response.get("active_symbols", []):

        symbol = item.get("symbol")

        if symbol in MARKETS:
            found[symbol] = MARKETS[symbol]

    log("ACTIVE_MARKETS_FOUND:", json.dumps(found))

    if not found:
        raise RuntimeError("No configured markets found")

    missing = set(MARKETS) - set(found)

    if missing:
        log("MARKETS_NOT_AVAILABLE:", list(missing))

    return found


# ============================================================
# CANDLE DATA
# ============================================================

async def get_candles(ws, symbol, granularity):

    response = await deriv_request(
        ws,
        {
            "ticks_history": symbol,
            "count": HISTORY_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity
        }
    )

    candles = []

    for item in response.get("candles", []):

        try:
            candles.append({
                "epoch": int(item["epoch"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"])
            })
        except (KeyError, ValueError, TypeError):
            continue

    candles.sort(key=lambda x: x["epoch"])

    # Exclude the candle that may still be forming.
    if len(candles) >= 2:
        candles = candles[:-1]

    return candles


# ============================================================
# EMA
# ============================================================

def ema(values, period):

    if len(values) < period:
        return []

    multiplier = 2 / (period + 1)

    result = [sum(values[:period]) / period]

    for value in values[period:]:
        result.append(
            result[-1] + multiplier * (value - result[-1])
        )

    return result


# ============================================================
# RSI
# ============================================================

def calculate_rsi(values, period=14):

    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(changes)):

        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


# ============================================================
# ATR
# ============================================================

def calculate_atr(candles, period=ATR_PERIOD):

    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        ranges.append(tr)

    value = sum(ranges[:period]) / period

    for item in ranges[period:]:

        value = (
            value * (period - 1) + item
        ) / period

    return value


# ============================================================
# ADX
# ============================================================

def calculate_adx(candles, period=14):

    if len(candles) < period * 2 + 2:
        return None

    trs = []
    plus_values = []
    minus_values = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        up = current["high"] - previous["high"]
        down = previous["low"] - current["low"]

        plus_values.append(
            up if up > down and up > 0 else 0.0
        )

        minus_values.append(
            down if down > up and down > 0 else 0.0
        )

        trs.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        ))

    smooth_tr = sum(trs[:period])
    smooth_plus = sum(plus_values[:period])
    smooth_minus = sum(minus_values[:period])

    dx_values = []

    for i in range(period, len(trs)):

        if i > period:

            smooth_tr += trs[i] - smooth_tr / period

            smooth_plus += (
                plus_values[i] - smooth_plus / period
            )

            smooth_minus += (
                minus_values[i] - smooth_minus / period
            )

        if smooth_tr <= 0:
            continue

        plus_di = 100 * smooth_plus / smooth_tr
        minus_di = 100 * smooth_minus / smooth_tr

        total = plus_di + minus_di

        dx = (
            100 * abs(plus_di - minus_di) / total
            if total else 0
        )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx = sum(dx_values[:period]) / period

    for dx in dx_values[period:]:

        adx = (
            adx * (period - 1) + dx
        ) / period

    return adx


# ============================================================
# DYNAMIC STOP LOSS AND TARGETS
# ============================================================

def calculate_dynamic_levels(symbol, direction, entry, candles):

    atr = calculate_atr(candles)

    if atr is None or atr <= 0:
        return None

    recent = candles[-SWING_LOOKBACK:]

    swing_low = min(c["low"] for c in recent)
    swing_high = max(c["high"] for c in recent)

    buffer = atr * SL_BUFFER_ATR

    if direction == "BUY":

        structural_sl = swing_low - buffer

        risk_distance = entry - structural_sl

    else:

        structural_sl = swing_high + buffer

        risk_distance = structural_sl - entry

    min_distance = atr * MIN_SL_ATR
    max_distance = atr * MAX_SL_ATR

    # Reject setups where market structure makes the SL too wide.
    if risk_distance <= 0 or risk_distance > max_distance:
        return None

    # Avoid an excessively tight stop.
    risk_distance = max(risk_distance, min_distance)

    if direction == "BUY":

        sl = entry - risk_distance
        tp1 = entry + risk_distance * TP1_R
        tp2 = entry + risk_distance * TP2_R

    else:

        sl = entry + risk_distance
        tp1 = entry - risk_distance * TP1_R
        tp2 = entry - risk_distance * TP2_R

    pip = PIP_SIZE[symbol]

    return {
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "sl_pips": round(risk_distance / pip, 1),
        "tp1_pips": round(risk_distance * TP1_R / pip, 1),
        "tp2_pips": round(risk_distance * TP2_R / pip, 1),
        "atr": atr
    }


# ============================================================
# SIGNAL ANALYSIS
# M15 TREND + M5 ENTRY
# ============================================================

def analyze_market(symbol, m5, m15):

    if len(m5) < 60 or len(m15) < 60:
        return None

    close5 = [c["close"] for c in m5]
    close15 = [c["close"] for c in m15]

    fast15 = ema(close15, 20)
    slow15 = ema(close15, 50)

    fast5 = ema(close5, 9)
    slow5 = ema(close5, 21)

    if not all((fast15, slow15, fast5, slow5)):
        return None

    rsi = calculate_rsi(close5)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)

    if rsi is None or atr is None or adx is None:
        return None

    if adx < MIN_ADX:
        return None

    current = m5[-1]

    uptrend = fast15[-1] > slow15[-1]
    downtrend = fast15[-1] < slow15[-1]

    bullish = (
        fast5[-1] > slow5[-1]
        and current["close"] > fast5[-1]
        and current["close"] > current["open"]
        and 50 <= rsi <= 68
    )

    bearish = (
        fast5[-1] < slow5[-1]
        and current["close"] < fast5[-1]
        and current["close"] < current["open"]
        and 32 <= rsi <= 50
    )

    direction = None

    if uptrend and bullish:
        direction = "BUY"

    elif downtrend and bearish:
        direction = "SELL"

    if direction is None:
        return None

    entry = current["close"]

    levels = calculate_dynamic_levels(
        symbol,
        direction,
        entry,
        m5
    )

    if not levels:
        return None

    return {
        "direction": direction,
        "entry": entry,
        "sl": levels["sl"],
        "tp1": levels["tp1"],
        "tp2": levels["tp2"],
        "sl_pips": levels["sl_pips"],
        "tp1_pips": levels["tp1_pips"],
        "tp2_pips": levels["tp2_pips"],
        "epoch": current["epoch"]
    }


# ============================================================
# TRADE RESULT TRACKING
# ============================================================

async def check_trade_result(session, symbol, candle):

    trade = pending_signals.get(symbol)

    if not trade:
        return

    if candle["epoch"] <= trade["signal_epoch"]:
        return

    if last_result_candle.get(symbol) == candle["epoch"]:
        return

    last_result_candle[symbol] = candle["epoch"]

    direction = trade["direction"]

    if direction == "BUY":

        sl_hit = candle["low"] <= trade["sl"]
        tp1_hit = candle["high"] >= trade["tp1"]
        tp2_hit = candle["high"] >= trade["tp2"]

    else:

        sl_hit = candle["high"] >= trade["sl"]
        tp1_hit = candle["low"] <= trade["tp1"]
        tp2_hit = candle["low"] <= trade["tp2"]

    # Conservative: if SL and a target are both touched
    # in the same candle, assume SL happened first.

    if sl_hit:

        if trade["tp1_done"]:

            result = "SL HIT AFTER TP1 — FIRST TARGET ACHIEVED"

        else:

            result = "STOP LOSS HIT"

        await send_result(
            session,
            symbol,
            direction,
            result,
            trade["sl"]
        )

        pending_signals.pop(symbol, None)
        return

    if tp1_hit and not trade["tp1_done"]:

        trade["tp1_done"] = True

        await send_result(
            session,
            symbol,
            direction,
            "🏆 TP1 HIT — 1R TARGET ACHIEVED",
            trade["tp1"]
        )

    if tp2_hit:

        await send_result(
            session,
            symbol,
            direction,
            "🏆 TP2 HIT — 2R TARGET ACHIEVED",
            trade["tp2"]
        )

        pending_signals.pop(symbol, None)
        return

    elapsed = (
        candle["epoch"] - trade["signal_epoch"]
    ) // M5

    if elapsed >= MAX_TRADE_CANDLES:

        await send_result(
            session,
            symbol,
            direction,
            "TIME EXIT — TARGET NOT COMPLETED",
            candle["close"]
        )

        pending_signals.pop(symbol, None)


# ============================================================
# SCAN ONE MARKET
# ============================================================

async def scan_one_market(ws, session, symbol):

    m5 = await get_candles(ws, symbol, M5)
    m15 = await get_candles(ws, symbol, M15)

    log(
        "CANDLE_COUNTS:",
        symbol,
        "M5", len(m5),
        "M15", len(m15)
    )

    if len(m5) < 60 or len(m15) < 60:
        log("INSUFFICIENT_CANDLES:", symbol)
        return

    await check_trade_result(session, symbol, m5[-1])

    if symbol in pending_signals:
        return

    if time.time() - last_signal_time[symbol] < COOLDOWN_SECONDS:
        return

    signal = analyze_market(symbol, m5, m15)

    if not signal:
        log("NO_SETUP:", symbol)
        return

    if last_signal_candle.get(symbol) == signal["epoch"]:
        return

    sent = await send_signal(session, symbol, signal)

    if not sent:
        log("SIGNAL_NOT_DELIVERED:", symbol)
        return

    pending_signals[symbol] = {
        "direction": signal["direction"],
        "sl": signal["sl"],
        "tp1": signal["tp1"],
        "tp2": signal["tp2"],
        "signal_epoch": signal["epoch"],
        "tp1_done": False
    }

    last_signal_time[symbol] = time.time()
    last_signal_candle[symbol] = signal["epoch"]

    log(
        "SIGNAL_CREATED:",
        symbol,
        signal["direction"],
        "ENTRY", format_price(symbol, signal["entry"]),
        "SL", format_price(symbol, signal["sl"]),
        "TP1", format_price(symbol, signal["tp1"]),
        "TP2", format_price(symbol, signal["tp2"]),
        "SL_PIPS", signal["sl_pips"],
        "RR", "1:1 / 1:2"
    )


# ============================================================
# CONNECTION SESSION
# ============================================================

async def run_connected_session(session):

    log("DERIV_CONNECTING:", DERIV_URL)

    async with session.ws_connect(
        DERIV_URL,
        heartbeat=25,
        autoping=True,
        receive_timeout=90,
        max_msg_size=2 * 1024 * 1024
    ) as ws:

        log("DERIV_CONNECTED: WebSocket successful")

        await deriv_request(ws, {"ping": 1})
        log("DERIV_PING_OK")

        markets = await load_markets(ws)

        log("SCANNING_MARKETS:", list(markets.values()))

        while True:

            for symbol in list(markets):

                try:
                    await scan_one_market(
                        ws,
                        session,
                        symbol
                    )

                except Exception as exc:

                    log(
                        "MARKET_SCAN_ERROR:",
                        symbol,
                        type(exc).__name__,
                        repr(exc)
                    )

                    if ws.closed:
                        raise

                await asyncio.sleep(0.5)

            await deriv_request(ws, {"ping": 1})

            log("SCAN_CYCLE_COMPLETE")

            await asyncio.sleep(SCAN_INTERVAL)


# ============================================================
# MAIN BOT
# ============================================================

async def run_bot():

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN missing")

    if not PRIVATE_CHANNEL:
        raise RuntimeError("PRIVATE_CHANNEL missing")

    log("GOLD + SEVEN FOREX DYNAMIC BOT STARTING")
    log("TRADING_MODE: SIGNAL ONLY")
    log("TIMEFRAMES: M5 ENTRY + M15 TREND")
    log("STOP_LOSS: DYNAMIC SWING + ATR")
    log("TP1: 1R")
    log("TP2: 2R")
    log("MIN_SL_ATR:", MIN_SL_ATR)
    log("MAX_SL_ATR:", MAX_SL_ATR)
    log("SL_BUFFER_ATR:", SL_BUFFER_ATR)
    log("MIN_ADX:", MIN_ADX)
    log("COOLDOWN_SECONDS:", COOLDOWN_SECONDS)
    log("MARKETS:", list(MARKETS.values()))
    log("NOTICE: Open trades reset after restart")

    try:
        loop = asyncio.get_running_loop()

        addresses = await loop.getaddrinfo(
            DERIV_HOST,
            443,
            type=socket.SOCK_STREAM
        )

        log(
            "DERIV_DNS_OK:",
            sorted({x[4][0] for x in addresses})
        )

    except Exception as exc:
        log("DERIV_DNS_ERROR:", repr(exc))

    connector = aiohttp.TCPConnector(
        keepalive_timeout=30,
        enable_cleanup_closed=True
    )

    timeout = aiohttp.ClientTimeout(total=60)

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout
    ) as session:

        await telegram_send(
            session,
            PRIVATE_CHANNEL,
            "✅ GOLD + FOREX DYNAMIC SIGNAL BOT ONLINE\n"
            "M5 Entry + M15 Trend\n"
            "Dynamic SL + TP1 + TP2\n"
            "Signal-only mode"
        )

        while True:

            try:

                await run_connected_session(session)

            except asyncio.CancelledError:
                raise

            except aiohttp.WSServerHandshakeError as exc:

                log(
                    "DERIV_HANDSHAKE_ERROR:",
                    exc.status,
                    exc.message
                )

            except Exception as exc:

                log(
                    "DERIV_SESSION_ERROR:",
                    type(exc).__name__,
                    repr(exc)
                )

            log("RECONNECTING_IN_SECONDS:", RECONNECT_SECONDS)

            await asyncio.sleep(RECONNECT_SECONDS)


if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        log("BOT_STOPPED")
