
import os
import json
import time
import asyncio
from collections import defaultdict

import aiohttp
import websockets


# =====================================================
# BOOM CRASH + VOLATILITY + STEP SIGNAL BOT
# MAIN MARKETS ONLY | 1 MINUTE
# =====================================================

APP_ID = os.getenv("DERIV_APP_ID", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

DERIV_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

TIMEFRAME = 60
HISTORY_COUNT = 500
MAX_CANDLES = 1500

COOLDOWN = 900
RECONNECT_SECONDS = 10
MAX_RESULT_CANDLES = 10

MIN_CANDLES = 100
MIN_ADX = 22
MIN_SIGNAL_SCORE = 5

SUBSCRIBE_DELAY = 0.3

# ONLY SELECTED MAIN MARKETS
ALLOWED_MARKETS = {
    "BOOM500": "BOOM",
    "BOOM1000": "BOOM",
    "CRASH500": "CRASH",
    "CRASH1000": "CRASH",

    "R_10": "VOLATILITY",
    "R_25": "VOLATILITY",
    "R_50": "VOLATILITY",
    "R_75": "VOLATILITY",
    "R_100": "VOLATILITY",

    "stpRNG": "STEP",
    "stpRNG2": "STEP",
    "stpRNG3": "STEP",
    "stpRNG4": "STEP",
    "stpRNG5": "STEP",
}

market_data = defaultdict(list)
symbol_names = {}
request_symbols = {}
pending_signals = {}
last_signal_time = {}


def market_type(symbol):
    return ALLOWED_MARKETS.get(symbol)


# =====================================================
# TELEGRAM
# =====================================================

async def telegram_send(session, channel, message):

    if not BOT_TOKEN or not channel:
        print("Telegram configuration missing.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={
                "chat_id": channel,
                "text": message
            },
            timeout=aiohttp.ClientTimeout(total=20)
        ) as response:

            result = await response.text()

            if response.status != 200:
                print("Telegram error:", result)
                return False

            print("Telegram message sent.")
            return True

    except Exception as error:
        print("Telegram error:", error)
        return False


async def send_signal(session, symbol, signal):

    name = symbol_names.get(symbol, symbol)

    message = (
        "🚨 NEW SIGNAL\n"
        "━━━━━━━━━━━━━━\n"
        f"Market: {name}\n"
        f"Symbol: {symbol}\n"
        f"Strategy: {signal['type']}\n"
        f"Signal: {signal['direction']}\n"
        f"Entry: {signal['entry']}\n"
        f"Stop Loss: {signal['sl']}\n"
        f"Take Profit: {signal['tp'] if signal['tp'] is not None else 'Spike Confirmation'}\n"
        f"Quality: {signal['score']}/6\n"
        "Timeframe: 1 Minute\n"
        "━━━━━━━━━━━━━━"
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )


async def send_result(session, symbol, signal, exit_price, result):

    name = symbol_names.get(symbol, symbol)

    message = (
        "📊 TRADE RESULT\n"
        "━━━━━━━━━━━━━━\n"
        f"Market: {name}\n"
        f"Symbol: {symbol}\n"
        f"Strategy: {signal['type']}\n"
        f"Signal: {signal['direction']}\n"
        f"Entry: {signal['entry']}\n"
        f"Exit: {exit_price}\n"
        f"Result: {result}\n"
        "Timeframe: 1 Minute\n"
        "━━━━━━━━━━━━━━"
    )

    # PRIVATE: WIN AND LOSS
    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )

    # PUBLIC: WIN ONLY
    if result == "WIN":
        await telegram_send(
            session,
            PUBLIC_CHANNEL,
            message
        )


# =====================================================
# EMA
# =====================================================

def ema(values, period):

    if len(values) < period:
        return None

    result = sum(values[:period]) / period
    multiplier = 2 / (period + 1)

    for value in values[period:]:
        result = (
            value * multiplier
            + result * (1 - multiplier)
        )

    return result


# =====================================================
# RSI
# =====================================================

def rsi(values, period=14):

    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):

        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period

        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


# =====================================================
# ATR
# =====================================================

def atr(candles, period=14):

    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):

        c = candles[i]
        p = candles[i - 1]

        ranges.append(max(
            c["high"] - c["low"],
            abs(c["high"] - p["close"]),
            abs(c["low"] - p["close"])
        ))

    result = sum(ranges[:period]) / period

    for value in ranges[period:]:
        result = (
            result * (period - 1) + value
        ) / period

    return result


# =====================================================
# ADX
# =====================================================

def adx(candles, period=14):

    if len(candles) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    tr_values = []

    for i in range(1, len(candles)):

        c = candles[i]
        p = candles[i - 1]

        up = c["high"] - p["high"]
        down = p["low"] - c["low"]

        plus_dm.append(
            up if up > down and up > 0 else 0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0
        )

        tr_values.append(max(
            c["high"] - c["low"],
            abs(c["high"] - p["close"]),
            abs(c["low"] - p["close"])
        ))

    dx = []

    for i in range(period - 1, len(tr_values)):

        start = i - period + 1
        tr_sum = sum(tr_values[start:i + 1])

        if tr_sum <= 0:
            continue

        pdi = 100 * sum(
            plus_dm[start:i + 1]
        ) / tr_sum

        mdi = 100 * sum(
            minus_dm[start:i + 1]
        ) / tr_sum

        denominator = pdi + mdi

        if denominator == 0:
            continue

        dx.append(
            100 * abs(pdi - mdi) / denominator
        )

    if len(dx) < period:
        return None

    return sum(dx[-period:]) / period


# =====================================================
# BOLLINGER BANDS
# =====================================================

def bollinger(values, period=20):

    if len(values) < period:
        return None

    sample = values[-period:]
    middle = sum(sample) / period

    variance = sum(
        (x - middle) ** 2 for x in sample
    ) / period

    deviation = variance ** 0.5

    return (
        middle + 2 * deviation,
        middle,
        middle - 2 * deviation
    )


# =====================================================
# MACD
# =====================================================

def macd(values):

    if len(values) < 35:
        return None

    fast_values = []
    slow_values = []

    for i in range(1, len(values) + 1):

        subset = values[:i]

        fast_values.append(ema(subset, 12))
        slow_values.append(ema(subset, 26))

    macd_values = []

    for f, s in zip(fast_values, slow_values):

        if f is not None and s is not None:
            macd_values.append(f - s)

    if len(macd_values) < 9:
        return None

    signal_line = ema(macd_values, 9)

    if signal_line is None:
        return None

    return macd_values[-1], signal_line


# =====================================================
# HIGHER TIMEFRAME
# =====================================================

def aggregate(candles, minutes):

    seconds = minutes * 60
    groups = {}

    for candle in candles:

        bucket = candle["epoch"] // seconds

        groups.setdefault(bucket, []).append(candle)

    result = []

    for bucket in sorted(groups):

        group = sorted(
            groups[bucket],
            key=lambda x: x["epoch"]
        )

        if len(group) != minutes:
            continue

        expected = [
            bucket * seconds + i * 60
            for i in range(minutes)
        ]

        actual = [
            item["epoch"] for item in group
        ]

        if actual != expected:
            continue

        result.append({
            "epoch": group[0]["epoch"],
            "open": group[0]["open"],
            "high": max(x["high"] for x in group),
            "low": min(x["low"] for x in group),
            "close": group[-1]["close"]
        })

    return result


# =====================================================
# CANDLE QUALITY
# =====================================================

def candle_body_ratio(candle):

    candle_range = candle["high"] - candle["low"]

    if candle_range <= 0:
        return 0

    return (
        abs(candle["close"] - candle["open"])
        / candle_range
    )


# =====================================================
# BOOM STRATEGY
# =====================================================

def boom_strategy(candles, values, current, a, r):

    fast = ema(values, 9)
    slow = ema(values, 21)
    trend = ema(values, 50)

    if any(x is None for x in [fast, slow, trend]):
        return None

    recent = candles[-6:-1]

    if len(recent) < 5:
        return None

    compression = all(
        (x["high"] - x["low"]) < a * 1.5
        for x in recent
    )

    bullish = current["close"] > current["open"]

    score = sum([
        fast > slow,
        slow > trend,
        current["close"] > fast,
        50 <= r <= 68,
        compression,
        bullish and candle_body_ratio(current) >= 0.45
    ])

    if score < MIN_SIGNAL_SCORE:
        return None

    return {
        "direction": "BUY",
        "score": score,
        "sl": current["close"] - a * 1.5,
        "tp": None
    }


# =====================================================
# CRASH STRATEGY
# =====================================================

def crash_strategy(candles, values, current, a, r):

    fast = ema(values, 9)
    slow = ema(values, 21)
    trend = ema(values, 50)

    if any(x is None for x in [fast, slow, trend]):
        return None

    recent = candles[-6:-1]

    if len(recent) < 5:
        return None

    compression = all(
        (x["high"] - x["low"]) < a * 1.5
        for x in recent
    )

    bearish = current["close"] < current["open"]

    score = sum([
        fast < slow,
        slow < trend,
        current["close"] < fast,
        32 <= r <= 50,
        compression,
        bearish and candle_body_ratio(current) >= 0.45
    ])

    if score < MIN_SIGNAL_SCORE:
        return None

    return {
        "direction": "SELL",
        "score": score,
        "sl": current["close"] + a * 1.5,
        "tp": None
    }


# =====================================================
# VOLATILITY STRATEGY
# =====================================================

def volatility_strategy(candles, values, current, a, r, adx_value):

    fast = ema(values, 9)
    slow = ema(values, 21)
    trend = ema(values, 50)

    bands = bollinger(values)
    macd_value = macd(values)

    five = aggregate(candles, 5)

    if len(five) < 25:
        return None

    five_values = [
        x["close"] for x in five
    ]

    fast5 = ema(five_values, 9)
    slow5 = ema(five_values, 21)

    if any(x is None for x in [
        fast, slow, trend, bands,
        macd_value, fast5, slow5
    ]):
        return None

    macd_line, signal_line = macd_value

    upper, middle, lower = bands

    bullish_score = sum([
        fast > slow,
        slow > trend,
        current["close"] > fast,
        52 <= r <= 68,
        adx_value >= MIN_ADX,
        fast5 > slow5 and macd_line > signal_line
    ])

    bearish_score = sum([
        fast < slow,
        slow < trend,
        current["close"] < fast,
        32 <= r <= 48,
        adx_value >= MIN_ADX,
        fast5 < slow5 and macd_line < signal_line
    ])

    if (
        bullish_score >= MIN_SIGNAL_SCORE
        and current["close"] > middle
        and current["close"] < upper
    ):

        return {
            "direction": "BUY",
            "score": bullish_score,
            "sl": current["close"] - a * 1.2,
            "tp": current["close"] + a * 1.8
        }

    if (
        bearish_score >= MIN_SIGNAL_SCORE
        and current["close"] < middle
        and current["close"] > lower
    ):

        return {
            "direction": "SELL",
            "score": bearish_score,
            "sl": current["close"] + a * 1.2,
            "tp": current["close"] - a * 1.8
        }

    return None


# =====================================================
# STEP STRATEGY
# =====================================================

def step_strategy(candles, values, current, a, r, adx_value):

    fast = ema(values, 9)
    slow = ema(values, 21)
    trend = ema(values, 50)

    macd_value = macd(values)

    if any(x is None for x in [
        fast, slow, trend, macd_value
    ]):
        return None

    macd_line, signal_line = macd_value

    previous = candles[-21:-1]

    if len(previous) < 20:
        return None

    resistance = max(
        x["high"] for x in previous
    )

    support = min(
        x["low"] for x in previous
    )

    bullish_score = sum([
        fast > slow,
        slow > trend,
        current["close"] > resistance,
        52 <= r <= 70,
        adx_value >= MIN_ADX,
        macd_line > signal_line
    ])

    bearish_score = sum([
        fast < slow,
        slow < trend,
        current["close"] < support,
        30 <= r <= 48,
        adx_value >= MIN_ADX,
        macd_line < signal_line
    ])

    if bullish_score >= MIN_SIGNAL_SCORE:

        return {
            "direction": "BUY",
            "score": bullish_score,
            "sl": current["close"] - a * 1.2,
            "tp": current["close"] + a * 2.0
        }

    if bearish_score >= MIN_SIGNAL_SCORE:

        return {
            "direction": "SELL",
            "score": bearish_score,
            "sl": current["close"] + a * 1.2,
            "tp": current["close"] - a * 2.0
        }

    return None


# =====================================================
# MARKET ANALYSIS
# =====================================================

def analyze_market(symbol):

    candles = market_data[symbol]

    if len(candles) < MIN_CANDLES:
        return None

    current = candles[-1]

    values = [
        x["close"] for x in candles
    ]

    a = atr(candles)
    r = rsi(values)
    adx_value = adx(candles)

    if any(x is None for x in [a, r, adx_value]):
        return None

    if a <= 0 or adx_value < MIN_ADX:
        return None

    if current["close"] <= 0:
        return None

    if candle_body_ratio(current) < 0.35:
        return None

    if (
        current["high"] - current["low"]
        > a * 2.5
    ):
        return None

    kind = market_type(symbol)

    result = None

    if kind == "BOOM":

        result = boom_strategy(
            candles, values, current, a, r
        )

    elif kind == "CRASH":

        result = crash_strategy(
            candles, values, current, a, r
        )

    elif kind == "VOLATILITY":

        result = volatility_strategy(
            candles, values, current, a, r, adx_value
        )

    elif kind == "STEP":

        result = step_strategy(
            candles, values, current, a, r, adx_value
        )

    if result is None:
        return None

    result["type"] = kind
    result["entry"] = current["close"]
    result["signal_epoch"] = current["epoch"]
    result["bars_waited"] = 0

    return result


# =====================================================
# SPIKE CONFIRMATION
# =====================================================

def spike_confirmed(candle, signal, previous_atr):

    if previous_atr is None or previous_atr <= 0:
        return False

    if signal["type"] == "BOOM":

        upward_spike = (
            candle["high"] - max(
                candle["open"], candle["close"]
            )
        )

        upward_move = candle["high"] - candle["open"]

        return (
            upward_spike >= previous_atr * 0.8
            or upward_move >= previous_atr * 1.5
        )

    if signal["type"] == "CRASH":

        downward_spike = (
            min(candle["open"], candle["close"])
            - candle["low"]
        )

        downward_move = candle["open"] - candle["low"]

        return (
            downward_spike >= previous_atr * 0.8
            or downward_move >= previous_atr * 1.5
        )

    return False


# =====================================================
# RESULT CHECK
# =====================================================

async def check_result(session, symbol, candle):

    signal = pending_signals.get(symbol)

    if not signal:
        return

    if candle["epoch"] <= signal["signal_epoch"]:
        return

    signal["bars_waited"] += 1

    direction = signal["direction"]
    sl = signal["sl"]

    previous_candles = market_data[symbol][:-1]
    previous_atr = atr(previous_candles)

    result = None
    exit_price = candle["close"]

    if direction == "BUY":

        stop_hit = candle["low"] <= sl

        if signal["type"] in ("VOLATILITY", "STEP"):

            target_hit = candle["high"] >= signal["tp"]

            if stop_hit:
                result = "LOSS"
                exit_price = sl

            elif target_hit:
                result = "WIN"
                exit_price = signal["tp"]

        else:

            spike_hit = spike_confirmed(
                candle, signal, previous_atr
            )

            if stop_hit:
                result = "LOSS"
                exit_price = sl

            elif spike_hit:
                result = "WIN"
                exit_price = candle["high"]

    else:

        stop_hit = candle["high"] >= sl

        if signal["type"] in ("VOLATILITY", "STEP"):

            target_hit = candle["low"] <= signal["tp"]

            if stop_hit:
                result = "LOSS"
                exit_price = sl

            elif target_hit:
                result = "WIN"
                exit_price = signal["tp"]

        else:

            spike_hit = spike_confirmed(
                candle, signal, previous_atr
            )

            if stop_hit:
                result = "LOSS"
                exit_price = sl

            elif spike_hit:
                result = "WIN"
                exit_price = candle["low"]

    if result is None:

        if signal["bars_waited"] >= MAX_RESULT_CANDLES:

            result = "EXPIRED"
            exit_price = candle["close"]

        else:
            return

    await send_result(
        session,
        symbol,
        signal,
        exit_price,
        result
    )

    print(f"RESULT {symbol}: {result}")

    del pending_signals[symbol]


# =====================================================
# PROCESS CLOSED CANDLE
# =====================================================

async def process_closed_candle(session, symbol, candle):

    await check_result(
        session,
        symbol,
        candle
    )

    if symbol in pending_signals:
        return

    now = time.time()

    previous_time = last_signal_time.get(symbol, 0)

    if now - previous_time < COOLDOWN:
        return

    signal = analyze_market(symbol)

    if signal is None:
        return

    pending_signals[symbol] = signal
    last_signal_time[symbol] = now

    await send_signal(
        session,
        symbol,
        signal
    )

    print(
        f"SIGNAL {symbol}: "
        f"{signal['direction']} "
        f"Score={signal['score']}/6"
    )


# =====================================================
# CANDLE MANAGEMENT
# =====================================================

async def save_candle(session, symbol, candle):

    data = market_data[symbol]
    epoch = candle["epoch"]

    if not data:
        data.append(candle)
        return

    previous_epoch = data[-1]["epoch"]

    if epoch == previous_epoch:
        data[-1] = candle
        return

    if epoch < previous_epoch:
        return

    closed_candle = data[-1]

    await process_closed_candle(
        session,
        symbol,
        closed_candle
    )

    data.append(candle)

    if len(data) > MAX_CANDLES:
        market_data[symbol] = data[-MAX_CANDLES:]


# =====================================================
# MARKET DISCOVERY
# =====================================================

async def discover_markets(ws):

    await ws.send(json.dumps({
        "active_symbols": "full",
        "req_id": 1
    }))

    while True:

        message = await asyncio.wait_for(
            ws.recv(),
            timeout=30
        )

        data = json.loads(message)

        if "error" in data:
            raise RuntimeError(
                str(data["error"])
            )

        if data.get("req_id") != 1:
            continue

        selected = []

        for item in data.get("active_symbols", []):

            symbol = (
                item.get("underlying_symbol")
                or item.get("symbol")
            )

            if symbol not in ALLOWED_MARKETS:
                continue

            if item.get("exchange_is_open") == 0:
                continue

            if item.get("is_trading_suspended") in (1, True):
                continue

            symbol_names[symbol] = (
                item.get("underlying_symbol_name")
                or item.get("display_name")
                or symbol
            )

            selected.append(symbol)

        selected = sorted(set(selected))

        if not selected:
            raise RuntimeError(
                "No selected main markets available. "
                "Check Deriv active_symbols response."
            )

        print("SELECTED MAIN MARKETS:")

        for symbol in selected:
            print(symbol, "-", symbol_names[symbol])

        return selected


# =====================================================
# SUBSCRIPTIONS
# =====================================================

async def subscribe_markets(ws, symbols):

    for index, symbol in enumerate(symbols):

        req_id = 1000 + index

        request_symbols[req_id] = symbol

        await ws.send(json.dumps({
            "ticks_history": symbol,
            "style": "candles",
            "granularity": TIMEFRAME,
            "count": HISTORY_COUNT,
            "end": "latest",
            "subscribe": 1,
            "req_id": req_id
        }))

        print("Subscription requested:", symbol)

        await asyncio.sleep(SUBSCRIBE_DELAY)

    print("All subscriptions requested.")


# =====================================================
# DERIV MESSAGE HANDLER
# =====================================================

async def handle_message(session, message):

    try:
        data = json.loads(message)

    except json.JSONDecodeError:
        return

    req_id = data.get("req_id")
    symbol = request_symbols.get(req_id)

    if "error" in data:

        error = data["error"]

        print(
            "Deriv API error:",
            error.get("code", ""),
            error.get("message", "")
        )

        return

    msg_type = data.get("msg_type")

    if msg_type == "candles":

        if not symbol:

            symbol = (
                data.get("echo_req", {})
                .get("ticks_history")
            )

        if symbol not in ALLOWED_MARKETS:
            return

        parsed = []

        for item in data.get("candles", []):

            try:

                parsed.append({
                    "epoch": int(item["epoch"]),
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"])
                })

            except (KeyError, TypeError, ValueError):
                continue

        if parsed:

            parsed.sort(
                key=lambda x: x["epoch"]
            )

            market_data[symbol] = parsed[-MAX_CANDLES:]

            print(
                f"History loaded: {symbol} "
                f"({len(parsed)} candles)"
            )

    elif msg_type == "ohlc":

        item = data.get("ohlc")

        if not item:
            return

        symbol = item.get("symbol") or symbol

        if symbol not in ALLOWED_MARKETS:
            return

        try:

            candle = {
                "epoch": int(item["open_time"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"])
            }

            await save_candle(
                session,
                symbol,
                candle
            )

        except (KeyError, TypeError, ValueError) as error:

            print("Candle error:", str(error))


# =====================================================
# MAIN BOT
# =====================================================

async def run_bot():

    if not APP_ID:
        raise ValueError("DERIV_APP_ID missing.")

    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN missing.")

    if not PRIVATE_CHANNEL:
        raise ValueError("PRIVATE_CHANNEL missing.")

    if not PUBLIC_CHANNEL:
        raise ValueError("PUBLIC_CHANNEL missing.")

    print("===================================")
    print("MAIN MARKET SIGNAL BOT")
    print("BOOM 500 / 1000")
    print("CRASH 500 / 1000")
    print("VOLATILITY 10 / 25 / 50 / 75 / 100")
    print("STEP INDEX MAIN MARKETS")
    print("1 MINUTE TIMEFRAME")
    print("PRIVATE: WIN + LOSS")
    print("PUBLIC: WIN ONLY")
    print("===================================")

    async with aiohttp.ClientSession() as session:

        while True:

            try:

                market_data.clear()
                request_symbols.clear()

                print("Connecting to Deriv...")

                async with websockets.connect(
                    DERIV_URL,
                    ping_interval=20,
                    ping_timeout=30,
                    close_timeout=10,
                    max_size=10000000
                ) as ws:

                    print("Connected to Deriv.")

                    symbols = await discover_markets(ws)

                    await subscribe_markets(
                        ws,
                        symbols
                    )

                    print("Waiting for market data...")

                    while True:

                        try:

                            message = await asyncio.wait_for(
                                ws.recv(),
                                timeout=30
                            )

                            await handle_message(
                                session,
                                message
                            )

                        except asyncio.TimeoutError:

                            await ws.send(json.dumps({
                                "ping": 1
                            }))

            except asyncio.CancelledError:
                raise

            except Exception as error:

                print(
                    "Connection error:",
                    str(error)
                )

                print(
                    f"Reconnecting in {RECONNECT_SECONDS} seconds."
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS
                )


# =====================================================
# START
# =====================================================

if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        print("Bot stopped.")
