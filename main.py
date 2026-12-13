
import os
import re
import json
import time
import asyncio
from collections import defaultdict

import aiohttp
import websockets


# =====================================================
# CONFIGURATION
# =====================================================

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "")

GRANULARITY = 60
HISTORY_COUNT = 500

SIGNAL_DURATION = 300
COOLDOWN_SECONDS = 900

FAST_EMA = 9
SLOW_EMA = 21
TREND_EMA = 50

RSI_PERIOD = 14
ADX_PERIOD = 14
ATR_PERIOD = 14

MIN_CANDLES = 100
MIN_ADX = 22
MIN_BODY_RATIO = 0.50
MAX_CANDLE_ATR = 2.5

SUBSCRIBE_DELAY = 1.2
RECONNECT_SECONDS = 10

market_data = defaultdict(list)
last_candle_epoch = {}
last_signal_time = {}
pending_signals = {}

symbol_names = {}
request_symbols = {}
active_symbols = set()


# =====================================================
# MARKET FILTER
# Only Boom, Crash, Volatility and Step Index
# =====================================================

def is_wanted_market(symbol):

    if re.fullmatch(r"(BOOM|CRASH)\d+N?", symbol):
        return True

    if re.fullmatch(r"R_(10|25|50|75|100)", symbol):
        return True

    if re.fullmatch(
        r"1HZ(10|25|50|75|100|150|200|250|300)V",
        symbol
    ):
        return True

    if re.fullmatch(r"stpRNG[2-5]?", symbol):
        return True

    if re.fullmatch(
        r"STPIDX(100|200|300|400|500)",
        symbol
    ):
        return True

    return False


# =====================================================
# TELEGRAM
# =====================================================

async def telegram_send(session, channel, message):

    if not BOT_TOKEN or not channel:
        print("Telegram configuration missing.")
        return

    url = (
        f"https://api.telegram.org/bot"
        f"{BOT_TOKEN}/sendMessage"
    )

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
            else:
                print("Telegram message sent.")

    except Exception as error:
        print("Telegram error:", error)


async def send_signal(
    session,
    symbol,
    direction,
    entry
):

    name = symbol_names.get(symbol, symbol)

    message = (
        "🚨 SIGNAL\n"
        f"Market: {name}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        "Duration: 5 Minutes"
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )


async def send_result(
    session,
    symbol,
    direction,
    entry,
    exit_price,
    result
):

    name = symbol_names.get(symbol, symbol)

    message = (
        "📊 RESULT\n"
        f"Market: {name}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        f"Exit Price: {exit_price}\n"
        f"Result: {result}\n"
        "Duration: 5 Minutes"
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )

    await telegram_send(
        session,
        PUBLIC_CHANNEL,
        message
    )


# =====================================================
# EMA
# =====================================================

def calculate_ema(values, period):

    if len(values) < period:
        return None

    result = sum(values[:period]) / period
    multiplier = 2 / (period + 1)

    for value in values[period:]:

        result = (
            (value - result) * multiplier
            + result
        )

    return result


# =====================================================
# RSI
# =====================================================

def calculate_rsi(values, period=14):

    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [
        max(change, 0)
        for change in changes
    ]

    losses = [
        max(-change, 0)
        for change in changes
    ]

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
                current["high"] - previous["close"]
            ),
            abs(
                current["low"] - previous["close"]
            )
        )

        ranges.append(tr)

    if len(ranges) < period:
        return None

    result = sum(ranges[:period]) / period

    for value in ranges[period:]:

        result = (
            result * (period - 1) + value
        ) / period

    return result


# =====================================================
# ADX
# =====================================================

def calculate_adx(candles, period=14):

    if len(candles) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    true_ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        up = (
            current["high"] - previous["high"]
        )

        down = (
            previous["low"] - current["low"]
        )

        plus_dm.append(
            up if up > down and up > 0 else 0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0
        )

        tr = max(
            current["high"] - current["low"],
            abs(
                current["high"] - previous["close"]
            ),
            abs(
                current["low"] - previous["close"]
            )
        )

        true_ranges.append(tr)

    dx_values = []

    for i in range(period - 1, len(true_ranges)):

        start = i - period + 1

        tr_sum = sum(
            true_ranges[start:i + 1]
        )

        if tr_sum <= 0:
            continue

        plus_sum = sum(
            plus_dm[start:i + 1]
        )

        minus_sum = sum(
            minus_dm[start:i + 1]
        )

        plus_di = 100 * plus_sum / tr_sum
        minus_di = 100 * minus_sum / tr_sum

        denominator = plus_di + minus_di

        if denominator == 0:
            continue

        dx = (
            abs(plus_di - minus_di)
            / denominator
        ) * 100

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


# =====================================================
# HIGHER TIMEFRAME CANDLES
# =====================================================

def aggregate_candles(candles, minutes):

    seconds = minutes * 60
    groups = {}

    for candle in candles:

        bucket = candle["epoch"] // seconds

        groups.setdefault(bucket, []).append(candle)

    result = []

    for bucket in sorted(groups):

        group = sorted(
            groups[bucket],
            key=lambda item: item["epoch"]
        )

        if len(group) != minutes:
            continue

        expected = [
            bucket * seconds + i * 60
            for i in range(minutes)
        ]

        actual = [
            item["epoch"]
            for item in group
        ]

        if actual != expected:
            continue

        result.append({
            "epoch": group[0]["epoch"],
            "open": group[0]["open"],
            "high": max(
                item["high"] for item in group
            ),
            "low": min(
                item["low"] for item in group
            ),
            "close": group[-1]["close"]
        })

    return result


# =====================================================
# SIGNAL ANALYSIS
# =====================================================

def analyze_market(symbol):

    candles = market_data[symbol]

    if len(candles) < MIN_CANDLES:
        return None

    closes = [
        item["close"]
        for item in candles
    ]

    current = candles[-1]

    fast = calculate_ema(closes, FAST_EMA)
    slow = calculate_ema(closes, SLOW_EMA)
    trend = calculate_ema(closes, TREND_EMA)

    current_rsi = calculate_rsi(
        closes,
        RSI_PERIOD
    )

    current_adx = calculate_adx(
        candles,
        ADX_PERIOD
    )

    current_atr = calculate_atr(
        candles,
        ATR_PERIOD
    )

    values = [
        fast,
        slow,
        trend,
        current_rsi,
        current_adx,
        current_atr
    ]

    if any(value is None for value in values):
        return None

    if current["close"] <= 0:
        return None

    if current_adx < MIN_ADX:
        return None

    if current_atr <= 0:
        return None

    candle_range = (
        current["high"] - current["low"]
    )

    if candle_range <= 0:
        return None

    body = abs(
        current["close"] - current["open"]
    )

    body_ratio = body / candle_range

    if body_ratio < MIN_BODY_RATIO:
        return None

    if candle_range > current_atr * MAX_CANDLE_ATR:
        return None

    # 5-minute and 15-minute confirmation

    candles_5m = aggregate_candles(
        candles,
        5
    )

    candles_15m = aggregate_candles(
        candles,
        15
    )

    if len(candles_5m) < 25:
        return None

    if len(candles_15m) < 25:
        return None

    close_5m = [
        item["close"]
        for item in candles_5m
    ]

    close_15m = [
        item["close"]
        for item in candles_15m
    ]

    fast_5m = calculate_ema(close_5m, 9)
    slow_5m = calculate_ema(close_5m, 21)

    fast_15m = calculate_ema(close_15m, 9)
    slow_15m = calculate_ema(close_15m, 21)

    if any(
        value is None
        for value in [
            fast_5m,
            slow_5m,
            fast_15m,
            slow_15m
        ]
    ):
        return None

    previous_close = candles[-2]["close"]

    # UP SIGNAL

    if (
        fast > slow > trend
        and current["close"] > fast
        and current["close"] > current["open"]
        and current["close"] > previous_close
        and 52 <= current_rsi <= 68
        and fast_5m > slow_5m
        and fast_15m > slow_15m
    ):
        return "UP"

    # DOWN SIGNAL

    if (
        fast < slow < trend
        and current["close"] < fast
        and current["close"] < current["open"]
        and current["close"] < previous_close
        and 32 <= current_rsi <= 48
        and fast_5m < slow_5m
        and fast_15m < slow_15m
    ):
        return "DOWN"

    return None


# =====================================================
# RESULT CHECK
# =====================================================

async def check_result(session, symbol, candle):

    pending = pending_signals.get(symbol)

    if not pending:
        return

    if candle["epoch"] < pending["settle_epoch"]:
        return

    entry = pending["entry"]
    exit_price = candle["close"]
    direction = pending["direction"]

    if exit_price == entry:
        result = "DRAW"

    elif direction == "UP":
        result = (
            "WIN"
            if exit_price > entry
            else "LOSS"
        )

    else:
        result = (
            "WIN"
            if exit_price < entry
            else "LOSS"
        )

    await send_result(
        session,
        symbol,
        direction,
        entry,
        exit_price,
        result
    )

    print(
        f"RESULT {symbol}: {result}"
    )

    del pending_signals[symbol]


# =====================================================
# PROCESS CLOSED CANDLE
# =====================================================

async def process_closed_candle(
    session,
    symbol,
    candle
):

    await check_result(
        session,
        symbol,
        candle
    )

    if symbol in pending_signals:
        return

    now = time.time()

    previous = last_signal_time.get(
        symbol,
        0
    )

    if now - previous < COOLDOWN_SECONDS:
        return

    direction = analyze_market(symbol)

    if direction is None:
        return

    entry = candle["close"]

    pending_signals[symbol] = {
        "direction": direction,
        "entry": entry,
        "signal_epoch": candle["epoch"],
        "settle_epoch": (
            candle["epoch"] + SIGNAL_DURATION
        )
    }

    last_signal_time[symbol] = now

    await send_signal(
        session,
        symbol,
        direction,
        entry
    )

    print(
        f"SIGNAL {symbol}: {direction}"
    )


# =====================================================
# SAVE LIVE CANDLE
# =====================================================

async def save_candle(
    session,
    symbol,
    candle
):

    data = market_data[symbol]

    epoch = int(candle["epoch"])

    if not data:

        data.append(candle)
        last_candle_epoch[symbol] = epoch
        return

    previous_epoch = last_candle_epoch.get(symbol)

    if previous_epoch is None:

        data.append(candle)
        last_candle_epoch[symbol] = epoch
        return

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

    if len(data) > 1500:
        market_data[symbol] = data[-1500:]

    last_candle_epoch[symbol] = epoch


# =====================================================
# DISCOVER ONLY REQUIRED MARKETS
# =====================================================

async def discover_markets(ws):

    await ws.send(
        json.dumps({
            "active_symbols": "full",
            "req_id": 1
        })
    )

    while True:

        message = await asyncio.wait_for(
            ws.recv(),
            timeout=30
        )

        data = json.loads(message)

        if "error" in data:
            raise RuntimeError(str(data["error"]))

        if data.get("req_id") != 1:
            continue

        results = data.get("active_symbols", [])

        selected = []

        for item in results:

            symbol = (
                item.get("underlying_symbol")
                or item.get("symbol")
            )

            if not symbol:
                continue

            if not is_wanted_market(symbol):
                continue

            # Ignore closed or suspended markets

            if item.get("exchange_is_open") == 0:
                continue

            if item.get("is_trading_suspended") in (
                1,
                True
            ):
                continue

            name = (
                item.get("underlying_symbol_name")
                or item.get("display_name")
                or symbol
            )

            symbol_names[symbol] = name

            selected.append(symbol)

        selected = sorted(set(selected))

        if not selected:
            raise RuntimeError(
                "No open Boom, Crash, Volatility or Step markets found."
            )

        print(
            f"Selected {len(selected)} required markets."
        )

        for symbol in selected:
            print("Selected market:", symbol)

        return selected


# =====================================================
# SUBSCRIBE ONLY SELECTED MARKETS
# =====================================================

async def subscribe_markets(ws, symbols):

    for index, symbol in enumerate(symbols):

        req_id = 1000 + index

        request_symbols[req_id] = symbol

        request = {
            "ticks_history": symbol,
            "style": "candles",
            "granularity": GRANULARITY,
            "count": HISTORY_COUNT,
            "end": "latest",
            "subscribe": 1,
            "req_id": req_id
        }

        await ws.send(
            json.dumps(request)
        )

        print(
            "Subscription requested:",
            symbol
        )

        await asyncio.sleep(
            SUBSCRIBE_DELAY
        )

    print(
        "All selected market requests sent."
    )


# =====================================================
# HANDLE DERIV RESPONSE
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
        code = error.get("code", "")

        print(
            "Deriv API error:",
            code,
            error.get("message", "")
        )

        if code == "MarketIsClosed" and symbol:
            active_symbols.discard(symbol)
            print("Closed market skipped:", symbol)

        return

    msg_type = data.get("msg_type")

    # Historical candles

    if msg_type == "candles":

        if not symbol:

            symbol = (
                data.get("echo_req", {})
                .get("ticks_history")
            )

        if not symbol or not is_wanted_market(symbol):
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

            except (
                KeyError,
                TypeError,
                ValueError
            ):
                continue

        if parsed:

            parsed.sort(
                key=lambda item: item["epoch"]
            )

            market_data[symbol] = parsed[-1500:]

            last_candle_epoch[symbol] = (
                market_data[symbol][-1]["epoch"]
            )

            print(
                f"History loaded: {symbol} "
                f"({len(parsed)} candles)"
            )

    # Live candles

    elif msg_type == "ohlc":

        item = data.get("ohlc")

        if not item:
            return

        if not symbol:
            symbol = item.get("symbol")

        if not symbol or not is_wanted_market(symbol):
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

        except (
            KeyError,
            TypeError,
            ValueError
        ) as error:

            print(
                "Candle error:",
                str(error)
            )


# =====================================================
# MAIN BOT
# =====================================================

async def run_bot():

    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN is missing.")

    if not PRIVATE_CHANNEL:
        raise ValueError("PRIVATE_CHANNEL is missing.")

    if not PUBLIC_CHANNEL:
        raise ValueError("PUBLIC_CHANNEL is missing.")

    print(
        "Boom Crash Volatility Step Signal Bot starting."
    )

    async with aiohttp.ClientSession() as session:

        while True:

            try:

                market_data.clear()
                last_candle_epoch.clear()
                request_symbols.clear()
                active_symbols.clear()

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

                    active_symbols.update(symbols)

                    await subscribe_markets(
                        ws,
                        symbols
                    )

                    print(
                        "Waiting for selected market data..."
                    )

                    async for message in ws:

                        await handle_message(
                            session,
                            message
                        )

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
# START BOT
# =====================================================

if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        print("Bot stopped.")
