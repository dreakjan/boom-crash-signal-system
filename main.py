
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
HISTORY_COUNT = 1200

SIGNAL_DURATION = 600
COOLDOWN_SECONDS = 900

FAST_EMA = 10
SLOW_EMA = 30

MIN_CANDLES = 100
MIN_15M_CANDLES = 35

SUBSCRIBE_DELAY = 1.2
RECONNECT_SECONDS = 10

market_data = defaultdict(list)
last_candle_epoch = {}
last_signal_time = {}
pending_signals = {}

symbol_names = {}
request_symbols = {}
active_symbols = set()
latest_prices = {}

tick_subscriptions = {}


# =====================================================
# BOOM AND CRASH ONLY
# =====================================================

def is_wanted_market(symbol):
    return bool(
        re.fullmatch(r"(BOOM|CRASH)\d+N?", symbol)
    )


# =====================================================
# TELEGRAM
# =====================================================

async def telegram_send(session, channel, message):

    if not channel or not BOT_TOKEN:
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


async def send_signal(session, symbol, direction, entry):

    name = symbol_names.get(symbol, symbol)

    message = (
        "🚨 SIGNAL\n"
        f"Market: {name}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        "Duration: 10 Minutes"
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
        "Duration: 10 Minutes"
    )

    # PRIVATE: ALL RESULTS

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
# EXPONENTIAL MOVING AVERAGE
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
# 15 MINUTE CANDLE AGGREGATION
# =====================================================

def aggregate_15m_candles(candles):

    groups = {}

    for candle in candles:
        bucket = candle["epoch"] // 900
        groups.setdefault(bucket, []).append(candle)

    result = []

    for bucket in sorted(groups):

        group = sorted(
            groups[bucket],
            key=lambda item: item["epoch"]
        )

        if len(group) != 15:
            continue

        expected = [
            bucket * 900 + i * 60
            for i in range(15)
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
            "high": max(item["high"] for item in group),
            "low": min(item["low"] for item in group),
            "close": group[-1]["close"]
        })

    return result


# =====================================================
# 15 MINUTE TREND CONFIRMATION
# =====================================================

def check_15m_confirmation(symbol):

    candles = market_data[symbol]

    candles_15m = aggregate_15m_candles(candles)

    if len(candles_15m) < MIN_15M_CANDLES:
        return None

    closes = [
        candle["close"]
        for candle in candles_15m
    ]

    ema10 = calculate_ema(closes, FAST_EMA)
    ema30 = calculate_ema(closes, SLOW_EMA)

    if ema10 is None or ema30 is None:
        return None

    if symbol.startswith("BOOM"):
        if ema10 > ema30:
            return "UP"
        return None

    if symbol.startswith("CRASH"):
        if ema10 < ema30:
            return "DOWN"
        return None

    return None


# =====================================================
# 1 MINUTE ENTRY CROSSOVER
# =====================================================

def check_1m_crossover(symbol):

    candles = market_data[symbol]

    if len(candles) < MIN_CANDLES:
        return None

    closes = [
        candle["close"]
        for candle in candles
    ]

    current_fast = calculate_ema(
        closes,
        FAST_EMA
    )

    current_slow = calculate_ema(
        closes,
        SLOW_EMA
    )

    previous_fast = calculate_ema(
        closes[:-1],
        FAST_EMA
    )

    previous_slow = calculate_ema(
        closes[:-1],
        SLOW_EMA
    )

    values = [
        current_fast,
        current_slow,
        previous_fast,
        previous_slow
    ]

    if any(value is None for value in values):
        return None

    if symbol.startswith("BOOM"):

        if (
            previous_fast <= previous_slow
            and current_fast > current_slow
        ):
            return "UP"

    if symbol.startswith("CRASH"):

        if (
            previous_fast >= previous_slow
            and current_fast < current_slow
        ):
            return "DOWN"

    return None


# =====================================================
# COMPLETE STRATEGY
# =====================================================

def analyze_market(symbol):

    if not is_wanted_market(symbol):
        return None

    confirmation = check_15m_confirmation(symbol)

    if confirmation is None:
        return None

    entry_signal = check_1m_crossover(symbol)

    if entry_signal is None:
        return None

    if confirmation != entry_signal:
        return None

    if symbol.startswith("BOOM") and entry_signal == "UP":
        return "UP"

    if symbol.startswith("CRASH") and entry_signal == "DOWN":
        return "DOWN"

    return None


# =====================================================
# COMPLETE PENDING SIGNAL
# =====================================================

async def finish_signal(
    session,
    symbol,
    exit_price,
    result
):

    pending = pending_signals.get(symbol)

    if not pending:
        return

    direction = pending["direction"]
    entry = pending["entry"]

    await send_result(
        session,
        symbol,
        direction,
        entry,
        exit_price,
        result
    )

    print(
        f"RESULT {symbol}: {result} "
        f"Entry={entry} Exit={exit_price}"
    )

    pending_signals.pop(symbol, None)


# =====================================================
# SPIKE DETECTION AND EXACT PRICE LOCK
# =====================================================

async def process_live_tick(
    session,
    symbol,
    price,
    tick_epoch
):

    if not is_wanted_market(symbol):
        return

    latest_prices[symbol] = price

    pending = pending_signals.get(symbol)

    if not pending:
        return

    # Ignore ticks from before signal creation

    if tick_epoch < pending["signal_epoch"]:
        return

    entry = pending["entry"]
    direction = pending["direction"]

    # -------------------------------------------------
    # BOOM:
    # Save highest price.
    # First downward tick after a favorable move
    # confirms reversal and sends WIN at saved high.
    # -------------------------------------------------

    if direction == "UP":

        if price > pending["best_price"]:

            pending["best_price"] = price
            pending["spike_seen"] = True

            print(
                f"BOOM SPIKE {symbol}: "
                f"Highest={pending['best_price']}"
            )

            return

        if (
            pending["spike_seen"]
            and price < pending["best_price"]
        ):

            locked_price = pending["best_price"]

            print(
                f"BOOM SPIKE LOCKED {symbol}: "
                f"{locked_price}"
            )

            await finish_signal(
                session,
                symbol,
                locked_price,
                "WIN"
            )

            return

    # -------------------------------------------------
    # CRASH:
    # Save lowest price.
    # First upward tick after a favorable move
    # confirms reversal and sends WIN at saved low.
    # -------------------------------------------------

    elif direction == "DOWN":

        if price < pending["best_price"]:

            pending["best_price"] = price
            pending["spike_seen"] = True

            print(
                f"CRASH SPIKE {symbol}: "
                f"Lowest={pending['best_price']}"
            )

            return

        if (
            pending["spike_seen"]
            and price > pending["best_price"]
        ):

            locked_price = pending["best_price"]

            print(
                f"CRASH SPIKE LOCKED {symbol}: "
                f"{locked_price}"
            )

            await finish_signal(
                session,
                symbol,
                locked_price,
                "WIN"
            )

            return


# =====================================================
# 10 MINUTE TIMEOUT MONITOR
# =====================================================

async def timeout_monitor(session):

    while True:

        try:

            now = time.time()

            for symbol in list(pending_signals.keys()):

                pending = pending_signals.get(symbol)

                if not pending:
                    continue

                elapsed = now - pending["created_at"]

                if elapsed < SIGNAL_DURATION:
                    continue

                entry = pending["entry"]
                direction = pending["direction"]

                price = latest_prices.get(symbol)

                # If a favorable spike was already recorded,
                # use its exact best price at timeout.

                if pending["spike_seen"]:

                    best_price = pending["best_price"]

                    await finish_signal(
                        session,
                        symbol,
                        best_price,
                        "WIN"
                    )

                    continue

                if price is None:
                    price = entry

                if price == entry:
                    result = "DRAW"

                elif direction == "UP":
                    result = (
                        "WIN"
                        if price > entry
                        else "LOSS"
                    )

                else:
                    result = (
                        "WIN"
                        if price < entry
                        else "LOSS"
                    )

                await finish_signal(
                    session,
                    symbol,
                    price,
                    result
                )

        except Exception as error:

            print(
                "Timeout monitor error:",
                str(error)
            )

        await asyncio.sleep(0.5)


# =====================================================
# PROCESS CLOSED CANDLE
# =====================================================

async def process_closed_candle(
    session,
    symbol,
    candle
):

    if symbol in pending_signals:
        return

    now = time.time()

    previous = last_signal_time.get(symbol, 0)

    if now - previous < COOLDOWN_SECONDS:
        return

    direction = analyze_market(symbol)

    if direction is None:
        return

    entry = candle["close"]

    pending_signals[symbol] = {

        "direction": direction,

        "entry": entry,

        # Highest price for BOOM,
        # lowest price for CRASH.

        "best_price": entry,

        "spike_seen": False,

        "signal_epoch": candle["epoch"],

        "created_at": now
    }

    last_signal_time[symbol] = now

    await send_signal(
        session,
        symbol,
        direction,
        entry
    )

    print(
        f"SIGNAL {symbol}: {direction} "
        f"Entry={entry}"
    )


# =====================================================
# SAVE LIVE CANDLE
# =====================================================

async def save_candle(session, symbol, candle):

    if not is_wanted_market(symbol):
        return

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

    if len(data) > 2000:
        market_data[symbol] = data[-2000:]

    last_candle_epoch[symbol] = epoch


# =====================================================
# DISCOVER BOOM AND CRASH ONLY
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

            if item.get("exchange_is_open") == 0:
                continue

            if item.get("is_trading_suspended") in (1, True):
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
                "No open Boom or Crash markets found."
            )

        print(
            f"Selected {len(selected)} Boom and Crash markets."
        )

        for symbol in selected:
            print("Selected market:", symbol)

        return selected


# =====================================================
# SUBSCRIBE CANDLES AND LIVE TICKS
# =====================================================

async def subscribe_markets(ws, symbols):

    for index, symbol in enumerate(symbols):

        # CANDLE SUBSCRIPTION

        candle_req_id = 1000 + index

        request_symbols[candle_req_id] = symbol

        request = {

            "ticks_history": symbol,

            "style": "candles",

            "granularity": GRANULARITY,

            "count": HISTORY_COUNT,

            "end": "latest",

            "subscribe": 1,

            "req_id": candle_req_id
        }

        await ws.send(json.dumps(request))

        print("Candle subscription:", symbol)

        await asyncio.sleep(SUBSCRIBE_DELAY)

        # LIVE TICK SUBSCRIPTION

        tick_req_id = 5000 + index

        tick_subscriptions[tick_req_id] = symbol

        tick_request = {

            "ticks": symbol,

            "subscribe": 1,

            "req_id": tick_req_id
        }

        await ws.send(json.dumps(tick_request))

        print("Live tick subscription:", symbol)

        await asyncio.sleep(0.2)

    print(
        "All Boom and Crash subscriptions requested."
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

    symbol = (
        request_symbols.get(req_id)
        or tick_subscriptions.get(req_id)
    )

    if "error" in data:

        error = data["error"]

        print(
            "Deriv API error:",
            error.get("code", ""),
            error.get("message", "")
        )

        return

    msg_type = data.get("msg_type")

    # ================================================
    # LIVE TICKS
    # ================================================

    if msg_type == "tick":

        item = data.get("tick")

        if not item:
            return

        if not symbol:
            symbol = item.get("symbol")

        if not symbol or not is_wanted_market(symbol):
            return

        try:

            price = float(item["quote"])

            tick_epoch = int(item["epoch"])

            await process_live_tick(
                session,
                symbol,
                price,
                tick_epoch
            )

        except (
            KeyError,
            TypeError,
            ValueError
        ) as error:

            print("Tick error:", str(error))

        return

    # ================================================
    # CANDLE HISTORY
    # ================================================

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

            market_data[symbol] = parsed[-2000:]

            last_candle_epoch[symbol] = (
                market_data[symbol][-1]["epoch"]
            )

            print(
                f"History loaded: {symbol} "
                f"({len(parsed)} candles)"
            )

        return

    # ================================================
    # LIVE OHLC
    # ================================================

    if msg_type == "ohlc":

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

            print("Candle error:", str(error))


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

    print("Boom and Crash Signal Bot Starting.")

    async with aiohttp.ClientSession() as session:

        monitor_task = asyncio.create_task(
            timeout_monitor(session)
        )

        try:

            while True:

                try:

                    market_data.clear()

                    last_candle_epoch.clear()

                    request_symbols.clear()

                    tick_subscriptions.clear()

                    active_symbols.clear()

                    latest_prices.clear()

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
                            "Waiting for Boom and Crash data..."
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

        finally:

            monitor_task.cancel()

            try:
                await monitor_task

            except asyncio.CancelledError:
                pass


# =====================================================
# START BOT
# =====================================================

if __name__ == "__main__":

    try:
        asyncio.run(run_bot())

    except KeyboardInterrupt:
        print("Bot stopped.")
