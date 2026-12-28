
import os
import json
import time
import asyncio
import socket
from collections import defaultdict

import aiohttp

# ============================================================
# GOLD + 7 FOREX SIGNAL BOT
# SIGNAL ONLY - NEVER PLACES TRADES
#
# RISK REWARD: 1:3
# STOP LOSS: 5 PIPS
# TAKE PROFIT: 15 PIPS
#
# Railway Variables:
# BOT_TOKEN
# PRIVATE_CHANNEL
# PUBLIC_CHANNEL (optional)
#
# Required package: aiohttp
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

DERIV_HOST = "api.derivws.com"
DERIV_PATH = "/trading/v1/options/ws/public"
DERIV_URL = f"wss://{DERIV_HOST}{DERIV_PATH}"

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

# Pip sizes
# Gold: 1 pip = $0.10 (broker convention must match)
# JPY: 1 pip = 0.01
# Other forex: 1 pip = 0.0001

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

HISTORY_COUNT = 5000
M5_SECONDS = 300
M15_SECONDS = 900

SCAN_INTERVAL = 60
REQUEST_TIMEOUT = 30
RECONNECT_SECONDS = 20
COOLDOWN_SECONDS = 2700
MAX_TRADE_CANDLES = 48

MIN_ADX = 16.0
MIN_BODY_RATIO = 0.30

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

    if not BOT_TOKEN:
        log("TELEGRAM_ERROR: BOT_TOKEN missing")
        return False

    if not channel:
        log("TELEGRAM_ERROR: channel missing")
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

            if response.status != 200:
                log(
                    "TELEGRAM_HTTP_ERROR:",
                    response.status,
                    body[:400],
                )
                return False

            data = json.loads(body)

            if not data.get("ok"):
                log("TELEGRAM_API_ERROR:", body[:400])
                return False

            log("TELEGRAM_SENT:", channel)
            return True

    except Exception as exc:
        log("TELEGRAM_CONNECTION_ERROR:", repr(exc))
        return False


async def send_startup_message(session):

    message = (
        "🟢 GOLD + FOREX SIGNAL BOT ONLINE\n\n"
        "Markets: Gold + 7 Forex pairs\n"
        "Timeframe: M5 / M15\n"
        "Stop Loss: 5 Pips\n"
        "Take Profit: 15 Pips\n"
        "Risk Reward: 1:3\n"
        "Mode: Signal Only\n\n"
        "Waiting for valid market setups."
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message,
    )


async def send_signal(session, symbol, signal):

    market = MARKETS.get(symbol, symbol)

    message = (
        "🚨 GOLD + FOREX SIGNAL\n\n"
        f"Market: {market}\n"
        f"Direction: {signal['direction']}\n"
        "Timeframe: M5\n\n"
        f"Entry: {format_price(symbol, signal['entry'])}\n"
        f"Stop Loss: {format_price(symbol, signal['sl'])}\n"
        f"Take Profit: {format_price(symbol, signal['tp'])}\n\n"
        f"SL: {STOP_LOSS_PIPS:g} Pips\n"
        f"TP: {TAKE_PROFIT_PIPS:g} Pips\n"
        f"Risk/Reward: {RISK_REWARD}\n\n"
        "⚠️ Signal only. No automatic trades."
    )

    return await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message,
    )


async def send_result(
    session,
    symbol,
    direction,
    result,
    price,
):

    market = MARKETS.get(symbol, symbol)

    message = (
        "📊 TRADE RESULT\n\n"
        f"Market: {market}\n"
        f"Direction: {direction}\n"
        f"Result: {result}\n"
        f"Exit Price: {format_price(symbol, price)}\n"
        "Timeframe: M5\n"
        f"Risk/Reward: {RISK_REWARD}"
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message,
    )

    if PUBLIC_CHANNEL:
        await telegram_send(
            session,
            PUBLIC_CHANNEL,
            message,
        )


# ============================================================
# NETWORK DIAGNOSTICS
# ============================================================

async def diagnose_dns():

    try:
        loop = asyncio.get_running_loop()

        records = await loop.getaddrinfo(
            DERIV_HOST,
            443,
            type=socket.SOCK_STREAM,
        )

        addresses = sorted({
            item[4][0] for item in records
        })

        log(
            "DERIV_DNS_OK:",
            ",".join(addresses),
        )

        return True

    except Exception as exc:

        log("DERIV_DNS_FAILED:", repr(exc))
        return False


# ============================================================
# DERIV REQUEST HANDLER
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

        if ws.closed:
            raise ConnectionError(
                "Deriv WebSocket disconnected"
            )

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                f"Deriv request timeout: {current_id}"
            )

        message = await asyncio.wait_for(
            ws.receive(),
            timeout=remaining,
        )

        if message.type == aiohttp.WSMsgType.TEXT:

            try:
                data = json.loads(message.data)
            except json.JSONDecodeError:
                continue

            if data.get("req_id") != current_id:

                if data.get("error"):
                    log(
                        "DERIV_ASYNC_NOTICE:",
                        data["error"],
                    )

                continue

            if data.get("error"):

                error = data["error"]

                raise RuntimeError(
                    str(error.get("code", "API_ERROR"))
                    + ": "
                    + str(error.get("message", "Unknown"))
                )

            return data

        if message.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.ERROR,
        ):

            raise ConnectionError(
                "Deriv WebSocket connection lost"
            )


# ============================================================
# MARKET DISCOVERY
# ============================================================

async def load_markets(ws):

    response = await deriv_request(
        ws,
        {"active_symbols": "brief"},
    )

    rows = response.get("active_symbols", [])

    found = {}

    for row in rows:

        if not isinstance(row, dict):
            continue

        symbol = (
            row.get("symbol")
            or row.get("underlying_symbol")
        )

        if symbol in MARKETS:
            found[symbol] = MARKETS[symbol]

    log(
        "ACTIVE_MARKETS_FOUND:",
        json.dumps(found),
    )

    missing = [
        symbol
        for symbol in MARKETS
        if symbol not in found
    ]

    if missing:
        log(
            "MARKETS_NOT_AVAILABLE:",
            ",".join(missing),
        )

    if not found:
        raise RuntimeError(
            "No configured markets found"
        )

    return found


# ============================================================
# CANDLE HISTORY
# ============================================================

async def get_candles(ws, symbol, granularity):

    response = await deriv_request(
        ws,
        {
            "ticks_history": symbol,
            "count": HISTORY_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity,
        },
    )

    raw = response.get("candles", [])

    candles = []

    for item in raw:

        try:

            candle = {
                "epoch": int(item["epoch"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"]),
            }

            candles.append(candle)

        except (
            KeyError,
            TypeError,
            ValueError,
        ):
            continue

    candles.sort(
        key=lambda candle: candle["epoch"]
    )

    # Exclude the latest possibly-forming candle.
    if len(candles) >= 2:
        candles = candles[:-1]

    return candles


# ============================================================
# EMA
# ============================================================

def ema(values, period):

    if len(values) < period:
        return []

    multiplier = 2.0 / (period + 1.0)

    initial = sum(values[:period]) / period

    result = [initial]

    for value in values[period:]:

        next_value = (
            result[-1]
            + multiplier * (value - result[-1])
        )

        result.append(next_value)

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

    gains = [
        max(change, 0.0)
        for change in changes
    ]

    losses = [
        max(-change, 0.0)
        for change in changes
    ]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(changes)):

        avg_gain = (
            avg_gain * (period - 1)
            + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1)
            + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100.0 - (
        100.0 / (1.0 + rs)
    )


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

        tr = max(
            current["high"] - current["low"],
            abs(
                current["high"]
                - previous["close"]
            ),
            abs(
                current["low"]
                - previous["close"]
            ),
        )

        ranges.append(tr)

    if len(ranges) < period:
        return None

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

        up_move = (
            current["high"] - previous["high"]
        )

        down_move = (
            previous["low"] - current["low"]
        )

        plus_dm.append(
            up_move
            if up_move > down_move and up_move > 0
            else 0.0
        )

        minus_dm.append(
            down_move
            if down_move > up_move and down_move > 0
            else 0.0
        )

        trs.append(max(
            current["high"] - current["low"],
            abs(
                current["high"] - previous["close"]
            ),
            abs(
                current["low"] - previous["close"]
            ),
        ))

    smooth_tr = sum(trs[:period])
    smooth_plus = sum(plus_dm[:period])
    smooth_minus = sum(minus_dm[:period])

    dx_values = []

    for i in range(period, len(trs)):

        if i > period:

            smooth_tr += (
                trs[i] - smooth_tr / period
            )

            smooth_plus += (
                plus_dm[i] - smooth_plus / period
            )

            smooth_minus += (
                minus_dm[i] - smooth_minus / period
            )

        if smooth_tr <= 0:
            continue

        plus_di = (
            100.0 * smooth_plus / smooth_tr
        )

        minus_di = (
            100.0 * smooth_minus / smooth_tr
        )

        total = plus_di + minus_di

        dx = (
            100.0 * abs(plus_di - minus_di) / total
            if total > 0
            else 0.0
        )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx_value = (
        sum(dx_values[:period]) / period
    )

    for dx in dx_values[period:]:

        adx_value = (
            adx_value * (period - 1) + dx
        ) / period

    return adx_value


# ============================================================
# SIGNAL STRATEGY
# M15 TREND + M5 ENTRY
# ============================================================

def analyze_market(symbol, m5, m15):

    if len(m5) < 100 or len(m15) < 100:
        return None

    closes_5 = [
        candle["close"]
        for candle in m5
    ]

    closes_15 = [
        candle["close"]
        for candle in m15
    ]

    fast_15 = ema(closes_15, 20)
    slow_15 = ema(closes_15, 50)

    fast_5 = ema(closes_5, 9)
    slow_5 = ema(closes_5, 21)

    if not all((
        fast_15,
        slow_15,
        fast_5,
        slow_5,
    )):
        return None

    rsi = calculate_rsi(closes_5)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)

    if rsi is None or atr is None or adx is None:
        return None

    pip = PIP_SIZE.get(symbol)

    if pip is None or pip <= 0:
        log("INVALID_PIP_SIZE:", symbol)
        return None

    if adx < MIN_ADX:
        return None

    if atr < pip * 2:
        return None

    current = m5[-1]

    candle_range = (
        current["high"] - current["low"]
    )

    if candle_range <= 0:
        return None

    body_ratio = (
        abs(current["close"] - current["open"])
        / candle_range
    )

    if body_ratio < MIN_BODY_RATIO:
        return None

    # M15 trend confirmation
    uptrend = (
        fast_15[-1] > slow_15[-1]
        and closes_15[-1] > fast_15[-1]
    )

    downtrend = (
        fast_15[-1] < slow_15[-1]
        and closes_15[-1] < fast_15[-1]
    )

    # M5 trend alignment
    bullish_m5 = (
        fast_5[-1] > slow_5[-1]
        and current["close"] > fast_5[-1]
    )

    bearish_m5 = (
        fast_5[-1] < slow_5[-1]
        and current["close"] < fast_5[-1]
    )

    direction = None

    # BUY conditions
    if (
        uptrend
        and bullish_m5
        and 50 <= rsi <= 67
        and current["close"] > current["open"]
    ):

        direction = "BUY"

    # SELL conditions
    elif (
        downtrend
        and bearish_m5
        and 33 <= rsi <= 50
        and current["close"] < current["open"]
    ):

        direction = "SELL"

    if direction is None:
        return None

    entry = current["close"]

    risk_distance = (
        STOP_LOSS_PIPS * pip
    )

    reward_distance = (
        TAKE_PROFIT_PIPS * pip
    )

    if direction == "BUY":

        stop = entry - risk_distance
        target = entry + reward_distance

    else:

        stop = entry + risk_distance
        target = entry - reward_distance

    return {
        "direction": direction,
        "entry": entry,
        "sl": stop,
        "tp": target,
        "epoch": current["epoch"],
        "rsi": rsi,
        "adx": adx,
    }


# ============================================================
# TRADE RESULT TRACKING
# ============================================================

async def check_trade_result(
    session,
    symbol,
    candle,
):

    trade = pending_signals.get(symbol)

    if not trade:
        return

    if candle["epoch"] <= trade["signal_epoch"]:
        return

    if (
        last_result_candle.get(symbol)
        == candle["epoch"]
    ):
        return

    last_result_candle[symbol] = candle["epoch"]

    direction = trade["direction"]

    if direction == "BUY":

        stop_hit = (
            candle["low"] <= trade["sl"]
        )

        tp_hit = (
            candle["high"] >= trade["tp"]
        )

    else:

        stop_hit = (
            candle["high"] >= trade["sl"]
        )

        tp_hit = (
            candle["low"] <= trade["tp"]
        )

    # Conservative rule:
    # If SL and TP both hit in one candle,
    # report SL first because tick order is unknown.

    if stop_hit:

        await send_result(
            session,
            symbol,
            direction,
            "❌ STOP LOSS HIT",
            trade["sl"],
        )

        pending_signals.pop(symbol, None)
        log("TRADE_LOSS:", symbol)
        return

    if tp_hit:

        await send_result(
            session,
            symbol,
            direction,
            "🏆 TAKE PROFIT HIT — 3R",
            trade["tp"],
        )

        pending_signals.pop(symbol, None)
        log("TRADE_WIN:", symbol)
        return

    elapsed = (
        candle["epoch"] - trade["signal_epoch"]
    ) // M5_SECONDS

    if elapsed >= MAX_TRADE_CANDLES:

        await send_result(
            session,
            symbol,
            direction,
            "⌛ TIME EXIT — TP/SL NOT REACHED",
            candle["close"],
        )

        pending_signals.pop(symbol, None)
        log("TRADE_TIME_EXIT:", symbol)


# ============================================================
# SCAN ONE MARKET
# ============================================================

async def scan_one_market(
    ws,
    session,
    symbol,
):

    m5 = await get_candles(
        ws,
        symbol,
        M5_SECONDS,
    )

    m15 = await get_candles(
        ws,
        symbol,
        M15_SECONDS,
    )

    log(
        "CANDLE_COUNTS:",
        symbol,
        "M5",
        len(m5),
        "M15",
        len(m15),
    )

    if len(m5) < 100 or len(m15) < 100:

        log(
            "INSUFFICIENT_CANDLES:",
            symbol,
        )

        return

    await check_trade_result(
        session,
        symbol,
        m5[-1],
    )

    # One pending signal per market
    if symbol in pending_signals:
        return

    # Cooldown
    now = time.time()

    if (
        now - last_signal_time[symbol]
        < COOLDOWN_SECONDS
    ):
        return

    signal = analyze_market(
        symbol,
        m5,
        m15,
    )

    if signal is None:

        log("NO_SETUP:", symbol)
        return

    if (
        last_signal_candle.get(symbol)
        == signal["epoch"]
    ):
        return

    # Register the trade before sending
    pending_signals[symbol] = {
        "direction": signal["direction"],
        "entry": signal["entry"],
        "sl": signal["sl"],
        "tp": signal["tp"],
        "signal_epoch": signal["epoch"],
    }

    last_signal_time[symbol] = now
    last_signal_candle[symbol] = signal["epoch"]

    sent = await send_signal(
        session,
        symbol,
        signal,
    )

    log(
        "SIGNAL_CREATED:",
        symbol,
        signal["direction"],
        "TELEGRAM_SENT",
        sent,
        "ENTRY",
        format_price(symbol, signal["entry"]),
        "SL",
        format_price(symbol, signal["sl"]),
        "TP",
        format_price(symbol, signal["tp"]),
        "RR",
        RISK_REWARD,
        "RSI",
        round(signal["rsi"], 2),
        "ADX",
        round(signal["adx"], 2),
    )


# ============================================================
# CONNECTED SESSION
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

        await deriv_request(
            ws,
            {"ping": 1},
        )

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
                        ws,
                        session,
                        symbol,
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

                await asyncio.sleep(0.5)

            await deriv_request(
                ws,
                {"ping": 1},
            )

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

    log("================================")
    log("GOLD + SEVEN FOREX BOT STARTING")
    log("SIGNALS_CHANNEL: PRIVATE")
    log("RESULTS_CHANNELS: PRIVATE + PUBLIC")
    log("TRADING_MODE: SIGNAL ONLY")
    log("TIMEFRAMES: M5 ENTRY + M15 TREND")
    log("STOP_LOSS: 5 PIPS")
    log("TAKE_PROFIT: 15 PIPS")
    log("RISK_REWARD: 1:3")
    log("MIN_ADX:", MIN_ADX)
    log("COOLDOWN_SECONDS:", COOLDOWN_SECONDS)
    log(
        "PIP_SIZES:",
        json.dumps(PIP_SIZE, sort_keys=True),
    )
    log("NOTICE: Pending signals reset after restart")
    log("================================")

    await diagnose_dns()

    connector = aiohttp.TCPConnector(
        keepalive_timeout=30,
        enable_cleanup_closed=True,
    )

    timeout = aiohttp.ClientTimeout(
        total=60,
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        trust_env=False,
    ) as session:

        await send_startup_message(session)

        while True:

            try:

                await run_connected_session(
                    session,
                )

            except asyncio.CancelledError:
                raise

            except aiohttp.WSServerHandshakeError as exc:

                log("DERIV_HANDSHAKE_FAILED")
                log("HTTP_STATUS:", exc.status)
                log("HTTP_MESSAGE:", exc.message)

                log(
                    "RECONNECTING_IN_SECONDS:",
                    RECONNECT_SECONDS,
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )

                await diagnose_dns()

            except aiohttp.ClientConnectorError as exc:

                log(
                    "DERIV_CONNECTOR_ERROR:",
                    repr(exc),
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )

                await diagnose_dns()

            except asyncio.TimeoutError as exc:

                log(
                    "DERIV_TIMEOUT_ERROR:",
                    repr(exc),
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )

            except (
                ConnectionError,
                RuntimeError,
            ) as exc:

                log(
                    "DERIV_SESSION_ERROR:",
                    type(exc).__name__,
                    repr(exc),
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )

            except aiohttp.ClientError as exc:

                log(
                    "DERIV_CLIENT_ERROR:",
                    repr(exc),
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )

            except Exception as exc:

                log(
                    "UNEXPECTED_ERROR:",
                    type(exc).__name__,
                    repr(exc),
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS,
                )


# ============================================================
# START
# ============================================================

if __name__ == "__main__":

    try:

        asyncio.run(run_bot())

    except KeyboardInterrupt:

        log("BOT_STOPPED_BY_USER")
