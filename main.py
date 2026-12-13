
import os
import json
import time
import asyncio
from collections import defaultdict

import aiohttp
import websockets


# ==================================================
# DERIV PUBLIC MARKET DATA
# ==================================================

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "")

# Scan settings
GRANULARITY = 60
HISTORY_COUNT = 500

# Signal settings
SIGNAL_DURATION = 300
COOLDOWN_SECONDS = 900
MIN_CANDLES = 100

# Indicator settings
FAST_EMA = 9
SLOW_EMA = 21
TREND_EMA = 50
RSI_PERIOD = 14
ADX_PERIOD = 14
ATR_PERIOD = 14

MIN_ADX = 22
MIN_BODY_RATIO = 0.50

# Avoid extremely quiet or unusually large candles
MIN_ATR_RATIO = 0.00001
MAX_CANDLE_ATR = 2.5

# Connection settings
RECONNECT_SECONDS = 10
SUBSCRIBE_DELAY = 0.25

market_data = defaultdict(list)
last_candle_epoch = {}
last_signal_time = {}
pending_signals = {}

active_symbols = set()
symbol_names = {}


# ==================================================
# TELEGRAM
# ==================================================

async def telegram_send(session, channel, message):

    if not channel or not BOT_TOKEN:
        print("Telegram configuration missing.")
        return

    url = (
        f"https://api.telegram.org/bot"
        f"{BOT_TOKEN}/sendMessage"
    )

    payload = {
        "chat_id": channel,
        "text": message
    }

    try:
        async with session.post(
            url,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=20)
        ) as response:

            result = await response.text()

            if response.status != 200:
                print("Telegram error:", result)
            else:
                print("Telegram message sent.")

    except Exception as error:
        print("Telegram error:", error)


async def send_signal(session, symbol, direction, entry):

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


# ==================================================
# EMA
# ==================================================

def ema(values, period):

    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)

    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (
            (value - result) * multiplier
            + result
        )

    return result


# ==================================================
# RSI
# ==================================================

def rsi(values, period=14):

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


# ==================================================
# ATR
# ==================================================

def calculate_atr(candles, period=14):

    if len(candles) < period + 1:
        return None

    true_ranges = []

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

        true_ranges.append(tr)

    if len(true_ranges) < period:
        return None

    value = sum(true_ranges[:period]) / period

    for tr in true_ranges[period:]:
        value = (
            value * (period - 1) + tr
        ) / period

    return value


# ==================================================
# ADX
# ==================================================

def calculate_adx(candles, period=14):

    if len(candles) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    true_ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        up_move = (
            current["high"] - previous["high"]
        )

        down_move = (
            previous["low"] - current["low"]
        )

        plus = (
            up_move
            if up_move > down_move and up_move > 0
            else 0
        )

        minus = (
            down_move
            if down_move > up_move and down_move > 0
            else 0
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

        plus_dm.append(plus)
        minus_dm.append(minus)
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

        if denominator <= 0:
            continue

        dx = (
            abs(plus_di - minus_di)
            / denominator
        ) * 100

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


# ==================================================
# BUILD HIGHER TIMEFRAME CANDLES
# ==================================================

def aggregate_candles(candles, minutes):

    group_size = minutes

    result = []

    usable = candles[
        -(len(candles) // group_size) * group_size:
    ]

    for i in range(0, len(usable), group_size):

        group = usable[i:i + group_size]

        if len(group) != group_size:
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


# ==================================================
# MARKET STRATEGY
# ==================================================

def analyze_market(symbol):

    candles = market_data[symbol]

    if len(candles) < MIN_CANDLES:
        return None

    closes = [
        candle["close"]
        for candle in candles
    ]

    current = candles[-1]

    fast = ema(closes, FAST_EMA)
    slow = ema(closes, SLOW_EMA)
    trend = ema(closes, TREND_EMA)

    current_rsi = rsi(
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

    if any(
        value is None
        for value in [
            fast,
            slow,
            trend,
            current_rsi,
            current_adx,
            current_atr
        ]
    ):
        return None

    if current["close"] <= 0:
        return None

    # Trend strength filter
    if current_adx < MIN_ADX:
        return None

    # ATR volatility filter
    atr_ratio = current_atr / current["close"]

    if atr_ratio < MIN_ATR_RATIO:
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

    closes_5m = [
        candle["close"]
        for candle in candles_5m
    ]

    closes_15m = [
        candle["close"]
        for candle in candles_15m
    ]

    fast_5m = ema(closes_5m, 9)
    slow_5m = ema(closes_5m, 21)

    fast_15m = ema(closes_15m, 9)
    slow_15m = ema(closes_15m, 21)

    if None in (
        fast_5m,
        slow_5m,
        fast_15m,
        slow_15m
    ):
        return None

    previous_close = candles[-2]["close"]

    # UP confirmation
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

    # DOWN confirmation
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


# ==================================================
# SIGNAL RESULT
# ==================================================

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


# ==================================================
# PROCESS CLOSED CANDLE
# ==================================================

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

    previous_time = last_signal_time.get(
        symbol,
        0
    )

    if now - previous_time < COOLDOWN_SECONDS:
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


# ==================================================
# SAVE LIVE CANDLE
# ==================================================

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

    previous_epoch = last_candle_epoch.get(
        symbol
    )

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


# ==================================================
# DISCOVER ALL AVAILABLE MARKETS
# ==================================================

async def discover_markets(ws):

    request = {
        "active_symbols": "brief",
        "req_id": 1
    }

    await ws.send(
        json.dumps(request)
    )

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

        if data.get("req_id") == 1:

            symbols = data.get(
                "active_symbols",
                []
            )

            found = []

            for item in symbols:

                symbol = (
                    item.get("underlying_symbol")
                    or item.get("symbol")
                )

                if not symbol:
                    continue

                if item.get(
                    "is_trading_suspended",
                    False
                ):
                    continue

                name = (
                    item.get("underlying_symbol_name")
                    or item.get("display_name")
                    or symbol
                )

                symbol_names[symbol] = name

                found.append(symbol)

            if not found:
                raise RuntimeError(
                    "No active markets returned by Deriv."
                )

            print(
                f"Discovered {len(found)} active markets."
            )

            return sorted(set(found))


# ==================================================
# LOAD HISTORY AND SUBSCRIBE
# ==================================================

async def subscribe_all_markets(ws, symbols):

    for index, symbol in enumerate(symbols):

        request = {
            "ticks_history": symbol,
            "style": "candles",
            "granularity": GRANULARITY,
            "count": HISTORY_COUNT,
            "end": "latest",
            "subscribe": 1,
            "req_id": 1000 + index
        }

        try:
            await ws.send(
                json.dumps(request)
            )

            await asyncio.sleep(
                SUBSCRIBE_DELAY
            )

        except Exception as error:
            print(
                f"Subscribe error {symbol}: {error}"
            )

    print(
        f"Subscription requests sent for {len(symbols)} markets."
    )


# ==================================================
# HANDLE DERIV MESSAGES
# ==================================================

async def handle_message(session, message):

    try:
        data = json.loads(message)

    except json.JSONDecodeError:
        return

    if "error" in data:

        error = data["error"]

        print(
            "Deriv API error:",
            error
        )

        return

    msg_type = data.get("msg_type")

    # Initial historical candles
    if msg_type == "candles":

        candles = data.get(
            "candles",
            []
        )

        symbol = (
            data.get("echo_req", {})
            .get("ticks_history")
        )

        if not symbol:
            return

        parsed = []

        for item in candles:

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

    # Live candle updates
    elif msg_type == "ohlc":

        item = data.get("ohlc")

        if not item:
            return

        symbol = item.get("symbol")

        if not symbol:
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
                "Candle parsing error:",
                error
            )


# ==================================================
# MAIN CONNECTION
# ==================================================

async def run_bot():

    if not BOT_TOKEN:
        raise ValueError(
            "BOT_TOKEN variable is missing."
        )

    if not PRIVATE_CHANNEL:
        raise ValueError(
            "PRIVATE_CHANNEL variable is missing."
        )

    if not PUBLIC_CHANNEL:
        raise ValueError(
            "PUBLIC_CHANNEL variable is missing."
        )

    print(
        "Deriv All-Market Signal Bot starting..."
    )

    async with aiohttp.ClientSession() as session:

        while True:

            try:

                market_data.clear()
                last_candle_epoch.clear()

                print(
                    "Connecting to Deriv..."
                )

                async with websockets.connect(
                    DERIV_URL,
                    ping_interval=20,
                    ping_timeout=30,
                    close_timeout=10,
                    max_size=10_000_000
                ) as ws:

                    print(
                        "Connected to Deriv."
                    )

                    symbols = await discover_markets(
                        ws
                    )

                    active_symbols.clear()
                    active_symbols.update(symbols)

                    await subscribe_all_markets(
                        ws,
                        symbols
                    )

                    print(
                        "Waiting for market history and live candles..."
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
                    f"Reconnecting in {RECONNECT_SECONDS} seconds..."
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS
                )


# ==================================================
# START
# ==================================================

if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        print("Bot stopped.")
