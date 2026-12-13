
import os
import json
import asyncio
import time
import aiohttp
from collections import deque

# DERIV SETTINGS
APP_ID = os.getenv("DERIV_APP_ID", "")

SYMBOLS = [
    "BOOM500",
    "BOOM1000",
    "CRASH500",
    "CRASH1000"
]

DERIV_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

# TELEGRAM SETTINGS
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "")

# STRATEGY SETTINGS
FAST_EMA = 9
SLOW_EMA = 21
TREND_EMA = 50
RSI_PERIOD = 14
ADX_PERIOD = 14
MIN_ADX = 20

CANDLE_SECONDS = 60
RESULT_SECONDS = 300
COOLDOWN_SECONDS = 900
MIN_CANDLES = 100
MIN_BODY_RATIO = 0.45

# DATA STORAGE
prices = {s: deque(maxlen=300) for s in SYMBOLS}
pending = {}
last_signal = {s: 0 for s in SYMBOLS}
last_closed_epoch = {s: 0 for s in SYMBOLS}


def ema(values, period):
    if len(values) < period:
        return None

    result = sum(values[:period]) / period
    multiplier = 2 / (period + 1)

    for value in values[period:]:
        result = (value - result) * multiplier + result

    return result


def rsi(values, period=14):
    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]

    gains = sum(max(x, 0) for x in recent) / period
    losses = sum(max(-x, 0) for x in recent) / period

    if losses == 0:
        return 100

    rs = gains / losses
    return 100 - (100 / (1 + rs))


def adx(candles, period=14):
    if len(candles) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    true_ranges = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        up_move = current["high"] - previous["high"]
        down_move = previous["low"] - current["low"]

        plus_dm.append(
            up_move if up_move > down_move and up_move > 0 else 0
        )

        minus_dm.append(
            down_move if down_move > up_move and down_move > 0 else 0
        )

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        true_ranges.append(tr)

    dx_values = []

    for i in range(period - 1, len(true_ranges)):
        start = i - period + 1

        atr_value = sum(true_ranges[start:i + 1]) / period

        if atr_value == 0:
            continue

        plus = sum(plus_dm[start:i + 1]) / period
        minus = sum(minus_dm[start:i + 1]) / period

        plus_di = 100 * plus / atr_value
        minus_di = 100 * minus / atr_value

        total = plus_di + minus_di

        if total == 0:
            continue

        dx = 100 * abs(plus_di - minus_di) / total
        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


async def telegram(session, channel, message):
    if not BOT_TOKEN or not channel:
        print("Telegram settings missing")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={"chat_id": channel, "text": message}
        ) as response:

            result = await response.json()

            if not result.get("ok"):
                print("Telegram error:", result)

            return result.get("ok", False)

    except Exception as error:
        print("Telegram connection error:", error)
        return False


async def send_both(session, message):
    await telegram(session, PRIVATE_CHANNEL, message)
    await telegram(session, PUBLIC_CHANNEL, message)


async def check_result(session, symbol, candle):
    trade = pending.get(symbol)

    if not trade:
        return

    if candle["epoch"] < trade["settle_epoch"]:
        return

    entry = trade["entry"]
    exit_price = candle["close"]
    direction = trade["direction"]

    if abs(exit_price - entry) < 1e-12:
        result = "DRAW"

    elif direction == "UP" and exit_price > entry:
        result = "WIN"

    elif direction == "DOWN" and exit_price < entry:
        result = "WIN"

    else:
        result = "LOSS"

    message = (
        f"📊 SIGNAL RESULT\n"
        f"Market: {symbol}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        f"Exit Price: {exit_price}\n"
        f"Result: {result}\n"
        f"Duration: 5 minutes"
    )

    await send_both(session, message)
    print(message)

    del pending[symbol]


def analyze_market(symbol):
    # Only fully closed candles
    candles = list(prices[symbol])[:-1]

    if len(candles) < MIN_CANDLES:
        return None

    closes = [c["close"] for c in candles]

    fast = ema(closes, FAST_EMA)
    slow = ema(closes, SLOW_EMA)
    trend = ema(closes, TREND_EMA)

    strength = rsi(closes, RSI_PERIOD)
    power = adx(candles, ADX_PERIOD)

    if None in (fast, slow, trend, strength, power):
        return None

    current = candles[-1]
    previous = candles[-2]

    candle_range = current["high"] - current["low"]

    if candle_range <= 0:
        return None

    body = abs(current["close"] - current["open"])
    body_ratio = body / candle_range

    if body_ratio < MIN_BODY_RATIO:
        return None

    if power < MIN_ADX:
        return None

    if (
        fast > slow > trend
        and 52 <= strength <= 68
        and current["close"] > current["open"]
        and current["close"] > previous["close"]
    ):
        return "UP"

    if (
        fast < slow < trend
        and 32 <= strength <= 48
        and current["close"] < current["open"]
        and current["close"] < previous["close"]
    ):
        return "DOWN"

    return None


async def process_closed_candle(session, symbol, candle):
    epoch = candle["epoch"]

    if epoch <= last_closed_epoch[symbol]:
        return

    last_closed_epoch[symbol] = epoch

    await check_result(session, symbol, candle)

    if symbol in pending:
        return

    now = int(time.time())

    if now - last_signal[symbol] < COOLDOWN_SECONDS:
        return

    direction = analyze_market(symbol)

    if not direction:
        return

    entry = candle["close"]

    pending[symbol] = {
        "entry": entry,
        "direction": direction,
        "settle_epoch": epoch + RESULT_SECONDS
    }

    last_signal[symbol] = now

    message = (
        f"🚨 HIGH FILTER SIGNAL\n"
        f"Market: {symbol}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        f"Duration: 5 minutes\n"
        f"Strategy: EMA 9/21/50\n"
        f"RSI: 14\n"
        f"ADX: 14\n"
        f"Confirmation: CLOSED CANDLE\n"
        f"Status: DEMO TEST"
    )

    await send_both(session, message)
    print(message)


def save_candle(symbol, raw):
    candle = {
        "epoch": int(raw["epoch"]),
        "open": float(raw["open"]),
        "high": float(raw["high"]),
        "low": float(raw["low"]),
        "close": float(raw["close"])
    }

    history = prices[symbol]

    if history and candle["epoch"] < history[-1]["epoch"]:
        return None

    if history and candle["epoch"] == history[-1]["epoch"]:
        history[-1] = candle
        return None

    closed = history[-1] if history else None

    history.append(candle)

    return closed


async def run_bot():
    if not APP_ID:
        raise ValueError("DERIV_APP_ID is missing")

    if not BOT_TOKEN or not PRIVATE_CHANNEL or not PUBLIC_CHANNEL:
        raise ValueError("Telegram settings are missing")

    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        while True:
            try:
                print("Connecting to Deriv...")

                async with session.ws_connect(
                    DERIV_URL,
                    heartbeat=30
                ) as ws:

                    print("Connected to Deriv")

                    for number, symbol in enumerate(SYMBOLS, 1):
                        request = {
                            "ticks_history": symbol,
                            "count": 150,
                            "end": "latest",
                            "style": "candles",
                            "granularity": CANDLE_SECONDS,
                            "subscribe": 1,
                            "req_id": number
                        }

                        await ws.send_json(request)

                    print("Subscribed to candle markets")

                    async for raw in ws:

                        if raw.type != aiohttp.WSMsgType.TEXT:
                            if raw.type in (
                                aiohttp.WSMsgType.CLOSED,
                                aiohttp.WSMsgType.ERROR
                            ):
                                break
                            continue

                        data = json.loads(raw.data)

                        if "error" in data:
                            print("Deriv error:", data["error"])
                            continue

                        msg_type = data.get("msg_type")

                        if msg_type == "candles":
                            number = data.get("req_id")

                            if not number:
                                continue

                            index = int(number) - 1

                            if index < 0 or index >= len(SYMBOLS):
                                continue

                            symbol = SYMBOLS[index]

                            for raw_candle in data.get("candles", []):
                                candle = {
                                    "epoch": int(raw_candle["epoch"]),
                                    "open": float(raw_candle["open"]),
                                    "high": float(raw_candle["high"]),
                                    "low": float(raw_candle["low"]),
                                    "close": float(raw_candle["close"])
                                }

                                if (
                                    not prices[symbol]
                                    or candle["epoch"] > prices[symbol][-1]["epoch"]
                                ):
                                    prices[symbol].append(candle)

                            print(
                                symbol,
                                "History loaded:",
                                len(prices[symbol])
                            )

                        elif msg_type == "ohlc":
                            raw_candle = data.get("ohlc")

                            if not raw_candle:
                                continue

                            symbol = raw_candle.get("symbol")

                            if symbol not in SYMBOLS:
                                continue

                            closed = save_candle(symbol, raw_candle)

                            if closed:
                                await process_closed_candle(
                                    session,
                                    symbol,
                                    closed
                                )

            except Exception as error:
                print("Connection problem:", error)
                print("Reconnecting in 10 seconds...")
                await asyncio.sleep(10)


if __name__ == "__main__":
    asyncio.run(run_bot())
