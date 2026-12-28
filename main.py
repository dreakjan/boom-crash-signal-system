
import os
import json
import time
import asyncio
import socket
from collections import defaultdict

import aiohttp

# ============================================================
# GOLD + 7 FOREX SIGNAL BOT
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

STOP_LOSS_PIPS = 5.0
TAKE_PROFIT_PIPS = 15.0
RISK_REWARD = "1:3"

M5_SECONDS = 300
M15_SECONDS = 900

# Count means ticks, not candles.
HISTORY_TICK_COUNT = 5000

MIN_M5_CANDLES = 60
MIN_M15_CANDLES = 60

SCAN_INTERVAL = 60
COOLDOWN_SECONDS = 2700
RECONNECT_SECONDS = 20
REQUEST_TIMEOUT = 35

MIN_ADX = 18.0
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
        flush=True,
    )


def format_price(symbol, price):
    if "JPY" in symbol:
        return f"{price:.3f}"
    if "XAU" in symbol:
        return f"{price:.2f}"
    return f"{price:.5f}"


# ============================================================
# TELEGRAM
# ============================================================

async def telegram_send(session, channel, message):

    if not BOT_TOKEN or not channel:
        log("TELEGRAM_CONFIG_ERROR")
        return False

    url = (
        f"https://api.telegram.org/"
        f"bot{BOT_TOKEN}/sendMessage"
    )

    try:
        async with session.post(
            url,
            json={
                "chat_id": channel,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=aiohttp.ClientTimeout(total=20),
        ) as response:

            body = await response.text()

            try:
                data = json.loads(body)
            except json.JSONDecodeError:
                log("TELEGRAM_INVALID_RESPONSE:", body[:300])
                return False

            if response.status != 200 or not data.get("ok"):
                log(
                    "TELEGRAM_SEND_FAILED:",
                    response.status,
                    body[:400],
                )
                return False

            log("TELEGRAM_SENT:", channel)
            return True

    except Exception as exc:
        log("TELEGRAM_CONNECTION_ERROR:", repr(exc))
        return False


async def send_signal(session, symbol, signal):

    message = (
        "🚨 GOLD + FOREX SIGNAL\n\n"
        f"Market: {MARKETS[symbol]}\n"
        f"Direction: {signal['direction']}\n"
        "Timeframe: M5\n\n"
        f"Entry: {format_price(symbol, signal['entry'])}\n"
        f"Stop Loss: {format_price(symbol, signal['sl'])}\n"
        f"Risk: {STOP_LOSS_PIPS:g} pips\n\n"
        f"Take Profit: {format_price(symbol, signal['tp'])}\n"
        f"Reward: {TAKE_PROFIT_PIPS:g} pips\n\n"
        f"Risk/Reward: {RISK_REWARD}\n\n"
        "Signal only - no automatic trading."
    )

    return await telegram_send(
        session, PRIVATE_CHANNEL, message
    )


async def send_result(session, symbol, direction, result, price):

    message = (
        "📊 TRADE RESULT\n\n"
        f"Market: {MARKETS[symbol]}\n"
        f"Direction: {direction}\n"
        f"Result: {result}\n"
        f"Price: {format_price(symbol, price)}\n"
        "Timeframe: M5\n"
        f"Risk/Reward: {RISK_REWARD}"
    )

    await telegram_send(
        session, PRIVATE_CHANNEL, message
    )

    if PUBLIC_CHANNEL:
        await telegram_send(
            session, PUBLIC_CHANNEL, message
        )


# ============================================================
# DERIV WEBSOCKET
# ============================================================

async def deriv_request(ws, payload):

    global request_id

    if ws.closed:
        raise ConnectionError("WebSocket closed")

    request_id += 1
    current_id = request_id

    outgoing = dict(payload)
    outgoing["req_id"] = current_id

    await ws.send_json(outgoing)

    deadline = time.monotonic() + REQUEST_TIMEOUT

    while True:

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError("Deriv response timeout")

        message = await asyncio.wait_for(
            ws.receive(),
            timeout=remaining,
        )

        if message.type == aiohttp.WSMsgType.TEXT:

            data = json.loads(message.data)

            if data.get("req_id") != current_id:
                if data.get("error"):
                    log("DERIV_ASYNC_ERROR:", data["error"])
                continue

            if data.get("error"):
                raise RuntimeError(
                    "DERIV API ERROR: "
                    + str(data["error"])
                )

            return data

        if message.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.ERROR,
        ):
            raise ConnectionError("Deriv disconnected")


# ============================================================
# MARKET DISCOVERY
# ============================================================

async def load_markets(ws):

    response = await deriv_request(
        ws,
        {"active_symbols": "brief"},
    )

    found = {}

    for row in response.get("active_symbols", []):

        if not isinstance(row, dict):
            continue

        symbol = (
            row.get("symbol")
            or row.get("underlying_symbol")
        )

        if symbol in MARKETS:
            found[symbol] = MARKETS[symbol]

    log("ACTIVE_MARKETS_FOUND:", json.dumps(found))

    missing = [
        symbol for symbol in MARKETS
        if symbol not in found
    ]

    if missing:
        log("MARKETS_NOT_AVAILABLE:", ",".join(missing))

    if not found:
        raise RuntimeError("No configured markets available")

    return found


# ============================================================
# CANDLE HISTORY
# IMPORTANT: 5000 TICKS, NO START PARAMETER
# ============================================================

async def get_candles(ws, symbol, granularity):

    response = await deriv_request(
        ws,
        {
            "ticks_history": symbol,
            "count": HISTORY_TICK_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity,
            "adjust_start_time": 1,
        },
    )

    raw = response.get("candles", [])
    candles = []

    for item in raw:

        try:
            candles.append({
                "epoch": int(item["epoch"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"]),
            })

        except (KeyError, TypeError, ValueError):
            continue

    candles.sort(key=lambda x: x["epoch"])

    now = int(time.time())

    # Exclude unfinished candles.
    candles = [
        c for c in candles
        if c["epoch"] + granularity <= now
    ]

    # Remove duplicate epochs.
    unique = {c["epoch"]: c for c in candles}

    return sorted(
        unique.values(),
        key=lambda x: x["epoch"],
    )


# ============================================================
# EMA
# ============================================================

def ema(values, period):

    if len(values) < period:
        return []

    multiplier = 2.0 / (period + 1.0)

    result = [
        sum(values[:period]) / period
    ]

    for value in values[period:]:

        result.append(
            result[-1]
            + multiplier * (value - result[-1])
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

    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]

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

    return 100.0 - 100.0 / (1.0 + rs)


# ============================================================
# ATR
# ============================================================

def calculate_atr(candles, period=14):

    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        ranges.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))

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
    plus_dm = []
    minus_dm = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        up = current["high"] - previous["high"]
        down = previous["low"] - current["low"]

        plus_dm.append(
            up if up > down and up > 0 else 0.0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0.0
        )

        trs.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))

    smooth_tr = sum(trs[:period])
    smooth_plus = sum(plus_dm[:period])
    smooth_minus = sum(minus_dm[:period])

    dx_values = []

    for i in range(period, len(trs)):

        smooth_tr += trs[i] - smooth_tr / period
        smooth_plus += plus_dm[i] - smooth_plus / period
        smooth_minus += minus_dm[i] - smooth_minus / period

        if smooth_tr <= 0:
            continue

        plus_di = 100.0 * smooth_plus / smooth_tr
        minus_di = 100.0 * smooth_minus / smooth_tr

        total = plus_di + minus_di

        dx = (
            100.0 * abs(plus_di - minus_di) / total
            if total > 0 else 0.0
        )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx = sum(dx_values[:period]) / period

    for value in dx_values[period:]:

        adx = (
            adx * (period - 1) + value
        ) / period

    return adx


# ============================================================
# SIGNAL ANALYSIS
# M15 TREND + M5 ENTRY
# ============================================================

def analyze_market(symbol, m5, m15):

    if len(m5) < MIN_M5_CANDLES:
        return None

    if len(m15) < MIN_M15_CANDLES:
        return None

    closes_5 = [c["close"] for c in m5]
    closes_15 = [c["close"] for c in m15]

    fast_15 = ema(closes_15, 20)
    slow_15 = ema(closes_15, 50)

    fast_5 = ema(closes_5, 9)
    slow_5 = ema(closes_5, 21)

    if not all((fast_15, slow_15, fast_5, slow_5)):
        return None

    rsi = calculate_rsi(closes_5)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)

    if rsi is None or atr is None or adx is None:
        return None

    if atr <= 0 or adx < MIN_ADX:
        return None

    current = m5[-1]

    uptrend = fast_15[-1] > slow_15[-1]
    downtrend = fast_15[-1] < slow_15[-1]

    bullish_alignment = fast_5[-1] > slow_5[-1]
    bearish_alignment = fast_5[-1] < slow_5[-1]

    bullish_cross = False
    bearish_cross = False

    # Recent crossover within last 3 candles.
    for offset in range(1, 4):

        if len(fast_5) <= offset:
            break

        if (
            fast_5[-offset] > slow_5[-offset]
            and fast_5[-offset - 1] <= slow_5[-offset - 1]
        ):
            bullish_cross = True

        if (
            fast_5[-offset] < slow_5[-offset]
            and fast_5[-offset - 1] >= slow_5[-offset - 1]
        ):
            bearish_cross = True

    direction = None

    if (
        uptrend
        and bullish_alignment
        and bullish_cross
        and 52 <= rsi <= 68
        and current["close"] > current["open"]
    ):
        direction = "BUY"

    elif (
        downtrend
        and bearish_alignment
        and bearish_cross
        and 32 <= rsi <= 48
        and current["close"] < current["open"]
    ):
        direction = "SELL"

    if direction is None:
        return None

    pip = PIP_SIZE.get(symbol)

    if not pip or pip <= 0:
        log("PIP_SIZE_ERROR:", symbol)
        return None

    entry = current["close"]

    risk = STOP_LOSS_PIPS * pip
    reward = TAKE_PROFIT_PIPS * pip

    if atr < risk * 0.5:
        return None

    if direction == "BUY":
        stop = entry - risk
        target = entry + reward
    else:
        stop = entry + risk
        target = entry - reward

    return {
        "direction": direction,
        "entry": entry,
        "sl": stop,
        "tp": target,
        "epoch": current["epoch"],
    }


# ============================================================
# RESULT TRACKING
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
        stop_hit = candle["low"] <= trade["sl"]
        tp_hit = candle["high"] >= trade["tp"]
    else:
        stop_hit = candle["high"] >= trade["sl"]
        tp_hit = candle["low"] <= trade["tp"]

    # Conservative: SL first if both levels touched.
    if stop_hit:

        await send_result(
            session,
            symbol,
            direction,
            "❌ STOP LOSS HIT",
            trade["sl"],
        )

        pending_signals.pop(symbol, None)
        return

    if tp_hit:

        await send_result(
            session,
            symbol,
            direction,
            "🏆 TAKE PROFIT HIT - 3R",
            trade["tp"],
        )

        pending_signals.pop(symbol, None)
        return

    elapsed = (
        candle["epoch"] - trade["signal_epoch"]
    ) // M5_SECONDS

    if elapsed >= MAX_TRADE_CANDLES:

        await send_result(
            session,
            symbol,
            direction,
            "⌛ TIME EXIT - TP/SL NOT REACHED",
            candle["close"],
        )

        pending_signals.pop(symbol, None)


# ============================================================
# SCAN ONE MARKET
# ============================================================

async def scan_one_market(ws, session, symbol):

    m5 = await get_candles(
        ws, symbol, M5_SECONDS
    )

    m15 = await get_candles(
        ws, symbol, M15_SECONDS
    )

    log(
        "CANDLE_COUNTS:",
        symbol,
        "M5=", len(m5),
        "M15=", len(m15),
    )

    if (
        len(m5) < MIN_M5_CANDLES
        or len(m15) < MIN_M15_CANDLES
    ):

        log(
            "INSUFFICIENT_CANDLES:",
            symbol,
            len(m5),
            len(m15),
        )

        return

    await check_trade_result(
        session, symbol, m5[-1]
    )

    if symbol in pending_signals:
        return

    if (
        time.time() - last_signal_time[symbol]
        < COOLDOWN_SECONDS
    ):
        return

    signal = analyze_market(symbol, m5, m15)

    if not signal:
        log("NO_SETUP:", symbol)
        return

    if last_signal_candle.get(symbol) == signal["epoch"]:
        return

    sent = await send_signal(
        session, symbol, signal
    )

    if not sent:
        log("SIGNAL_NOT_SENT:", symbol)
        return

    pending_signals[symbol] = {
        "direction": signal["direction"],
        "sl": signal["sl"],
        "tp": signal["tp"],
        "signal_epoch": signal["epoch"],
    }

    last_signal_time[symbol] = time.time()
    last_signal_candle[symbol] = signal["epoch"]

    log(
        "SIGNAL_CREATED:",
        symbol,
        signal["direction"],
        "ENTRY", format_price(symbol, signal["entry"]),
        "SL", format_price(symbol, signal["sl"]),
        "TP", format_price(symbol, signal["tp"]),
        "RR", RISK_REWARD,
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
        max_msg_size=2 * 1024 * 1024,
        ssl=True,
    ) as ws:

        log("DERIV_CONNECTED: WebSocket successful")

        await deriv_request(ws, {"ping": 1})

        log("DERIV_PING_OK")

        markets = await load_markets(ws)

        log(
            "SCANNING_MARKETS:",
            ",".join(markets.values()),
        )

        while True:

            for symbol in list(markets.keys()):

                try:

                    await scan_one_market(
                        ws, session, symbol
                    )

                except Exception as exc:

                    log(
                        "MARKET_SCAN_ERROR:",
                        symbol,
                        type(exc).__name__,
                        repr(exc),
                    )

                    if ws.closed:
                        raise

                await asyncio.sleep(1)

            await deriv_request(ws, {"ping": 1})

            log(
                "SCAN_CYCLE_COMPLETE:",
                time.strftime(
                    "%Y-%m-%d %H:%M:%S UTC",
                    time.gmtime(),
                ),
            )

            await asyncio.sleep(SCAN_INTERVAL)


# ============================================================
# MAIN BOT
# ============================================================

async def run_bot():

    missing = []

    if not BOT_TOKEN:
        missing.append("BOT_TOKEN")

    if not PRIVATE_CHANNEL:
        missing.append("PRIVATE_CHANNEL")

    if missing:
        raise RuntimeError(
            "Missing Railway variables: "
            + ", ".join(missing)
        )

    log("BOT_STARTING: GOLD + SEVEN FOREX")

    log("TRADING_MODE: SIGNAL ONLY")

    log("SIGNALS_CHANNEL: PRIVATE")

    log("RESULTS_CHANNELS: PRIVATE + PUBLIC")

    log("TIMEFRAMES: M5 + M15")

    log(
        "FIXED_RISK_REWARD:",
        "SL", STOP_LOSS_PIPS,
        "TP", TAKE_PROFIT_PIPS,
        "RR", RISK_REWARD,
    )

    log(
        "HISTORY_TICK_COUNT:",
        HISTORY_TICK_COUNT,
    )

    log(
        "MINIMUM_CANDLES:",
        MIN_M5_CANDLES,
        "M5 /",
        MIN_M15_CANDLES,
        "M15",
    )

    log(
        "PIP_SIZES:",
        json.dumps(PIP_SIZE, sort_keys=True),
    )

    log("NOTICE: Pending signals reset after restart")

    try:

        loop = asyncio.get_running_loop()

        records = await loop.getaddrinfo(
            DERIV_HOST,
            443,
            type=socket.SOCK_STREAM,
        )

        addresses = sorted({
            item[4][0]
            for item in records
        })

        log("DERIV_DNS_OK:", ",".join(addresses))

    except Exception as exc:
        log("DERIV_DNS_ERROR:", repr(exc))

    connector = aiohttp.TCPConnector(
        keepalive_timeout=30,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=aiohttp.ClientTimeout(total=60),
        trust_env=False,
    ) as session:

        startup_message = (
            "🟢 GOLD + FOREX SIGNAL BOT ONLINE\n\n"
            "Markets: Gold + 7 Forex pairs\n"
            "Timeframes: M5 + M15\n"
            "Stop Loss: 5 pips\n"
            "Take Profit: 15 pips\n"
            "Risk/Reward: 1:3\n"
            "Mode: Signal only"
        )

        await telegram_send(
            session,
            PRIVATE_CHANNEL,
            startup_message,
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
                    exc.message,
                )

                await asyncio.sleep(RECONNECT_SECONDS)

            except Exception as exc:

                log(
                    "SESSION_ERROR:",
                    type(exc).__name__,
                    repr(exc),
                )

                log(
                    "RECONNECTING_IN:",
                    RECONNECT_SECONDS,
                )

                await asyncio.sleep(RECONNECT_SECONDS)


if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        log("BOT_STOPPED_BY_USER")
