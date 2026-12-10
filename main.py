
import os
import asyncio
import time
import aiohttp
import websockets
from collections import deque

# Deriv settings
APP_ID = os.getenv("DERIV_APP_ID", "")
SYMBOLS = ["BOOM500", "BOOM1000", "CRASH500", "CRASH1000"]

# Telegram settings
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "")

# Signal settings
FAST_EMA = 9
SLOW_EMA = 21
RESULT_SECONDS = 300
COOLDOWN_SECONDS = 900

prices = {s: deque(maxlen=100) for s in SYMBOLS}
previous = {}
pending = {}
last_signal = {s: 0 for s in SYMBOLS}


def ema(values, period):
    if len(values) < period:
        return None
    result = sum(values[:period]) / period
    multiplier = 2 / (period + 1)
    for value in values[period:]:
        result = (value - result) * multiplier + result
    return result


async def telegram(session, channel, message):
    if not BOT_TOKEN or not channel:
        print("Telegram settings missing:", message)
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    try:
        async with session.post(
            url,
            json={"chat_id": channel, "text": message}
        ) as response:
            result = await response.json()
            if not result.get("ok"):
                print("Telegram error:", result)
    except Exception as error:
        print("Telegram connection error:", error)


async def send_result(session, symbol, price, epoch):
    trade = pending.get(symbol)
    if not trade or epoch < trade["settle_at"]:
        return

    entry = trade["entry"]
    direction = trade["direction"]

    if price == entry:
        result = "DRAW"
    elif (direction == "UP" and price > entry) or \
         (direction == "DOWN" and price < entry):
        result = "WIN"
    else:
        result = "LOSS"

    message = (
        f"📊 SIGNAL RESULT\n"
        f"Market: {symbol}\n"
        f"Direction: {direction}\n"
        f"Entry Price: {entry}\n"
        f"Exit Price: {price}\n"
        f"Result: {result}\n"
        f"Duration: 5 minutes"
    )

    await telegram(session, PRIVATE_CHANNEL, message)
    await telegram(session, PUBLIC_CHANNEL, message)

    print(message)
    del pending[symbol]


async def process_tick(session, symbol, price, epoch):
    prices[symbol].append(price)

    await send_result(session, symbol, price, epoch)

    values = list(prices[symbol])

    if len(values) < SLOW_EMA + 2:
        return

    fast_now = ema(values, FAST_EMA)
    slow_now = ema(values, SLOW_EMA)
    fast_before = ema(values[:-1], FAST_EMA)
    slow_before = ema(values[:-1], SLOW_EMA)

    if None in (fast_now, slow_now, fast_before, slow_before):
        return

    if symbol in pending:
        return

    if epoch - last_signal[symbol] < COOLDOWN_SECONDS:
        return

    direction = None

    if fast_before <= slow_before and fast_now > slow_now:
        direction = "UP"

    elif fast_before >= slow_before and fast_now < slow_now:
        direction = "DOWN"

    if direction:
        pending[symbol] = {
            "entry": price,
            "direction": direction,
            "settle_at": epoch + RESULT_SECONDS
        }

        last_signal[symbol] = epoch

        message = (
            f"🚨 NEW ENTRY SIGNAL\n"
            f"Market: {symbol}\n"
            f"Direction: {direction}\n"
            f"Entry Price: {price}\n"
            f"Duration: 5 minutes\n"
            f"Strategy: EMA 9/21"
        )

        await telegram(session, PRIVATE_CHANNEL, message)
        print(message)


async def run_bot():
    if not APP_ID:
        raise ValueError("DERIV_APP_ID is missing")

    if not BOT_TOKEN or not PRIVATE_CHANNEL or not PUBLIC_CHANNEL:
        raise ValueError("Telegram settings are missing")

    url = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20
                ) as ws:

                    print("Connected to Deriv")

                    for number, symbol in enumerate(SYMBOLS, 1):
                        await ws.send(
                            __import__("json").dumps({
                                "ticks": symbol,
                                "subscribe": 1,
                                "req_id": number
                            })
                        )

                    print("Subscribed to all markets")

                    async for raw in ws:
                        import json
                        data = json.loads(raw)

                        if "error" in data:
                            print("Deriv error:", data["error"])
                            continue

                        tick = data.get("tick")
                        if not tick:
                            continue

                        symbol = tick.get("symbol")
                        if symbol not in SYMBOLS:
                            continue

                        price = float(tick["quote"])
                        epoch = int(tick["epoch"])

                        await process_tick(
                            session, symbol, price, epoch
                        )

            except Exception as error:
                print("Connection problem:", error)
                print("Reconnecting in 10 seconds...")
                await asyncio.sleep(10)


if __name__ == "__main__":
    asyncio.run(run_bot())
