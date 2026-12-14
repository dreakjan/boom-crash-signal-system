
import asyncio
import json
import os
import time
from collections import defaultdict, deque

import aiohttp
import websockets

# ==========================================
# BOOM CRASH SIGNAL SYSTEM
# ==========================================

APP_ID = os.getenv("DERIV_APP_ID")
BOT_TOKEN = os.getenv("BOT_TOKEN")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL")

WS_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

RESULT_SECONDS = 300
COOLDOWN_SECONDS = 900
MAX_HISTORY = 150

EMA_FAST = 9
EMA_SLOW = 21
EMA_TREND = 50

TP_ATR = 2.0
SL_ATR = 1.5

# Only selected main indices
INDEX_NAMES = {
    "Boom 500 Index": "BOOM",
    "Boom 1000 Index": "BOOM",
    "Crash 500 Index": "CRASH",
    "Crash 1000 Index": "CRASH",
    "Volatility 10 Index": "VOLATILITY",
    "Volatility 25 Index": "VOLATILITY",
    "Volatility 50 Index": "VOLATILITY",
    "Volatility 75 Index": "VOLATILITY",
    "Volatility 100 Index": "VOLATILITY",
    "Step Index": "STEP",
}

prices = defaultdict(lambda: deque(maxlen=MAX_HISTORY))
active_trades = {}
last_signal = defaultdict(float)

http_session = None


# ==========================================
# TELEGRAM
# ==========================================

async def telegram_send(message):
    global http_session

    if not BOT_TOKEN:
        print("BOT_TOKEN missing")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    channels = [PRIVATE_CHANNEL, PUBLIC_CHANNEL]

    for channel in dict.fromkeys(channels):
        if not channel:
            continue

        try:
            async with http_session.post(
                url,
                json={
                    "chat_id": channel,
                    "text": message,
                    "disable_web_page_preview": True
                },
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:
                result = await response.json()

                if not result.get("ok"):
                    print("Telegram error:", result)

        except Exception as error:
            print("Telegram sending error:", error)


# ==========================================
# INDICATORS
# ==========================================

def ema(values, period):
    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (value * multiplier) + (
            result * (1 - multiplier)
        )

    return result


def rsi(values, period=14):
    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [
        max(change, 0) for change in changes[-period:]
    ]

    losses = [
        max(-change, 0) for change in changes[-period:]
    ]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


def atr(values, period=14):
    if len(values) < period + 1:
        return None

    changes = [
        abs(values[i] - values[i - 1])
        for i in range(1, len(values))
    ]

    return sum(changes[-period:]) / period


# ==========================================
# SIGNAL GENERATOR
# ==========================================

def generate_signal(symbol, name, category):

    data = list(prices[symbol])

    if len(data) < 60:
        return None

    fast = ema(data, EMA_FAST)
    slow = ema(data, EMA_SLOW)
    trend = ema(data, EMA_TREND)

    current_rsi = rsi(data)
    current_atr = atr(data)

    if None in (fast, slow, trend, current_rsi, current_atr):
        return None

    price = data[-1]

    if current_atr <= 0:
        return None

    direction = None

    if category == "BOOM":
        if fast > slow and price > trend and 52 <= current_rsi <= 72:
            direction = "BUY"

    elif category == "CRASH":
        if fast < slow and price < trend and 28 <= current_rsi <= 48:
            direction = "SELL"

    else:
        if fast > slow and price > trend and 52 <= current_rsi <= 70:
            direction = "BUY"

        elif fast < slow and price < trend and 30 <= current_rsi <= 48:
            direction = "SELL"

    if not direction:
        return None

    return {
        "direction": direction,
        "entry": price,
        "atr": current_atr,
        "rsi": current_rsi,
        "ema_fast": fast,
        "ema_slow": slow,
        "ema_trend": trend,
        "name": name,
    }


# ==========================================
# OPEN SIGNAL
# ==========================================

async def open_signal(symbol, signal):

    direction = signal["direction"]
    entry = signal["entry"]
    volatility = signal["atr"]

    if direction == "BUY":
        tp = entry + (volatility * TP_ATR)
        sl = entry - (volatility * SL_ATR)
    else:
        tp = entry - (volatility * TP_ATR)
        sl = entry + (volatility * SL_ATR)

    trade = {
        "symbol": symbol,
        "name": signal["name"],
        "direction": direction,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "start": time.time(),
        "rsi": signal["rsi"],
    }

    active_trades[symbol] = trade
    last_signal[symbol] = time.time()

    message = (
        "📊 NEW TRADING SIGNAL\n\n"
        f"Index: {trade['name']}\n"
        f"Symbol: {symbol}\n"
        f"Direction: {direction}\n\n"
        f"Entry: {entry:.5f}\n"
        f"Take Profit: {tp:.5f}\n"
        f"Stop Loss: {sl:.5f}\n\n"
        f"RSI: {signal['rsi']:.2f}\n"
        "Strategy: EMA + RSI + ATR\n"
        "Mode: Signal Only\n"
        "Status: OPEN"
    )

    print(message)
    await telegram_send(message)


# ==========================================
# RESULT CHECKER
# ==========================================

async def check_result(symbol, price):

    trade = active_trades.get(symbol)

    if not trade:
        return

    direction = trade["direction"]
    result = None

    if direction == "BUY":
        if price >= trade["tp"]:
            result = "TP HIT - PROFIT"
        elif price <= trade["sl"]:
            result = "SL HIT - LOSS"

    else:
        if price <= trade["tp"]:
            result = "TP HIT - PROFIT"
        elif price >= trade["sl"]:
            result = "SL HIT - LOSS"

    elapsed = time.time() - trade["start"]

    if result is None and elapsed >= RESULT_SECONDS:

        if direction == "BUY":
            result = (
                "PROFIT"
                if price > trade["entry"]
                else "LOSS"
            )
        else:
            result = (
                "PROFIT"
                if price < trade["entry"]
                else "LOSS"
            )

        result += " - TIME EXIT"

    if result:

        difference = (
            price - trade["entry"]
            if direction == "BUY"
            else trade["entry"] - price
        )

        message = (
            "📈 SIGNAL RESULT\n\n"
            f"Index: {trade['name']}\n"
            f"Direction: {direction}\n"
            f"Entry: {trade['entry']:.5f}\n"
            f"Exit: {price:.5f}\n"
            f"TP: {trade['tp']:.5f}\n"
            f"SL: {trade['sl']:.5f}\n\n"
            f"Result: {result}\n"
            f"Price Difference: {difference:.5f}\n"
            f"Duration: {int(elapsed)} seconds"
        )

        print(message)

        # Send ALL results to BOTH channels
        await telegram_send(message)

        del active_trades[symbol]


# ==========================================
# SYMBOL DISCOVERY
# ==========================================

async def get_symbols(ws):

    await ws.send(json.dumps({
        "active_symbols": "brief",
        "product_type": "basic"
    }))

    while True:
        response = json.loads(await ws.recv())

        if response.get("msg_type") == "active_symbols":
            break

        if response.get("error"):
            raise RuntimeError(response["error"]["message"])

    available = response.get("active_symbols", [])

    selected = {}

    for item in available:

        display_name = item.get("display_name", "").strip()
        symbol = item.get("symbol")

        if display_name in INDEX_NAMES and symbol:
            selected[symbol] = (
                display_name,
                INDEX_NAMES[display_name]
            )

    missing = [
        name for name in INDEX_NAMES
        if name not in [
            value[0] for value in selected.values()
        ]
    ]

    if missing:
        print("WARNING: Missing indices:", missing)

    if not selected:
        raise RuntimeError(
            "No selected indices found. Check Deriv symbols."
        )

    print("Selected indices:", selected)

    return selected


# ==========================================
# MAIN WEBSOCKET SYSTEM
# ==========================================

async def run_system():

    if not APP_ID:
        raise RuntimeError("DERIV_APP_ID is missing")

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing")

    if not PRIVATE_CHANNEL or not PUBLIC_CHANNEL:
        raise RuntimeError("Telegram channel variables missing")

    while True:

        try:

            print("Connecting to Deriv...")

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=30,
                close_timeout=10
            ) as ws:

                selected = await get_symbols(ws)

                for symbol in selected:
                    await ws.send(json.dumps({
                        "ticks": symbol,
                        "subscribe": 1
                    }))

                await telegram_send(
                    "✅ BOOM CRASH SIGNAL SYSTEM STARTED\n\n"
                    f"Selected indices: {len(selected)}\n"
                    "All results enabled on both channels.\n"
                    "Mode: Signal Only"
                )

                print("System running...")

                while True:

                    raw = await ws.recv()
                    response = json.loads(raw)

                    if response.get("error"):
                        print("Deriv error:", response["error"])
                        continue

                    tick = response.get("tick")

                    if not tick:
                        continue

                    symbol = tick.get("symbol")

                    if symbol not in selected:
                        continue

                    price = float(tick["quote"])

                    prices[symbol].append(price)

                    # Check existing signal first
                    await check_result(symbol, price)

                    # Do not open another signal while one is active
                    if symbol in active_trades:
                        continue

                    if (
                        time.time() - last_signal[symbol]
                        < COOLDOWN_SECONDS
                    ):
                        continue

                    name, category = selected[symbol]

                    signal = generate_signal(
                        symbol,
                        name,
                        category
                    )

                    if signal:
                        await open_signal(symbol, signal)

        except asyncio.CancelledError:
            raise

        except Exception as error:

            print("Connection error:", error)

            await telegram_send(
                "⚠️ SYSTEM CONNECTION ERROR\n"
                f"{str(error)[:500]}\n"
                "Reconnecting in 10 seconds."
            )

            await asyncio.sleep(10)


# ==========================================
# START
# ==========================================

async def main():

    global http_session

    http_session = aiohttp.ClientSession()

    try:
        await run_system()

    finally:
        await http_session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("System stopped.")
