
import asyncio
import json
import os
import random
import time
from collections import defaultdict, deque

import aiohttp
import websockets

# ==========================================
# BOOM CRASH SIGNAL SYSTEM
# ==========================================

APP_ID = os.getenv("DERIV_APP_ID", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

# Current official public market-data endpoint
PUBLIC_WS_URL = (
    "wss://api.derivws.com/trading/v1/options/ws/public"
)

# Legacy endpoint as optional fallback
LEGACY_WS_URL = (
    f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"
    if APP_ID else None
)

RESULT_SECONDS = 300
COOLDOWN_SECONDS = 900
MAX_HISTORY = 200

EMA_FAST = 9
EMA_SLOW = 21
EMA_TREND = 50

RSI_PERIOD = 14
ATR_PERIOD = 14

TP_ATR = 2.0
SL_ATR = 1.5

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

    if not BOT_TOKEN or http_session is None:
        print("Telegram configuration missing.")
        return

    url = (
        f"https://api.telegram.org/"
        f"bot{BOT_TOKEN}/sendMessage"
    )

    for channel in dict.fromkeys(
        [PRIVATE_CHANNEL, PUBLIC_CHANNEL]
    ):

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
                timeout=aiohttp.ClientTimeout(total=20)
            ) as response:

                data = await response.json()

                if not data.get("ok"):
                    print(
                        "Telegram error:",
                        data
                    )

        except Exception as error:

            print(
                "Telegram send error:",
                str(error)
            )


# ==========================================
# EMA
# ==========================================

def ema(values, period):

    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)

    result = sum(values[:period]) / period

    for value in values[period:]:

        result = (
            value * multiplier
            + result * (1 - multiplier)
        )

    return result


# ==========================================
# RSI
# ==========================================

def rsi(values, period=RSI_PERIOD):

    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]

    gains = [
        max(change, 0)
        for change in recent
    ]

    losses = [
        max(-change, 0)
        for change in recent
    ]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_gain == 0 and avg_loss == 0:
        return 50.0

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


# ==========================================
# ATR
# ==========================================

def atr(values, period=ATR_PERIOD):

    if len(values) < period + 1:
        return None

    changes = [
        abs(values[i] - values[i - 1])
        for i in range(1, len(values))
    ]

    return sum(changes[-period:]) / period


# ==========================================
# SIGNAL ENGINE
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

    if any(
        value is None
        for value in [
            fast,
            slow,
            trend,
            current_rsi,
            current_atr
        ]
    ):
        return None

    price = data[-1]

    if current_atr <= 0:
        return None

    direction = None

    if category == "BOOM":

        if (
            fast > slow
            and price > trend
            and 52 <= current_rsi <= 72
        ):
            direction = "BUY"

    elif category == "CRASH":

        if (
            fast < slow
            and price < trend
            and 28 <= current_rsi <= 48
        ):
            direction = "SELL"

    else:

        if (
            fast > slow
            and price > trend
            and 52 <= current_rsi <= 70
        ):
            direction = "BUY"

        elif (
            fast < slow
            and price < trend
            and 30 <= current_rsi <= 48
        ):
            direction = "SELL"

    if direction is None:
        return None

    return {
        "name": name,
        "direction": direction,
        "entry": price,
        "atr": current_atr,
        "rsi": current_rsi,
    }


# ==========================================
# OPEN SIGNAL
# ==========================================

async def open_signal(symbol, signal):

    direction = signal["direction"]

    entry = signal["entry"]
    volatility = signal["atr"]

    if direction == "BUY":

        tp = entry + volatility * TP_ATR
        sl = entry - volatility * SL_ATR

    else:

        tp = entry - volatility * TP_ATR
        sl = entry + volatility * SL_ATR

    trade = {
        "symbol": symbol,
        "name": signal["name"],
        "direction": direction,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "start": time.time(),
    }

    active_trades[symbol] = trade

    last_signal[symbol] = time.time()

    message = (
        "📊 NEW SIGNAL\n\n"
        f"Index: {trade['name']}\n"
        f"Symbol: {symbol}\n"
        f"Direction: {direction}\n\n"
        f"Entry: {entry}\n"
        f"Take Profit: {tp}\n"
        f"Stop Loss: {sl}\n"
        f"RSI: {signal['rsi']:.2f}\n\n"
        "Strategy: EMA + RSI + ATR\n"
        "Mode: SIGNAL ONLY\n"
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

            if price > trade["entry"]:
                result = "TIME EXIT - PROFIT"

            elif price < trade["entry"]:
                result = "TIME EXIT - LOSS"

            else:
                result = "TIME EXIT - BREAKEVEN"

        else:

            if price < trade["entry"]:
                result = "TIME EXIT - PROFIT"

            elif price > trade["entry"]:
                result = "TIME EXIT - LOSS"

            else:
                result = "TIME EXIT - BREAKEVEN"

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
            f"Entry: {trade['entry']}\n"
            f"Exit: {price}\n"
            f"TP: {trade['tp']}\n"
            f"SL: {trade['sl']}\n\n"
            f"Result: {result}\n"
            f"Price Difference: {difference:.5f}\n"
            f"Duration: {int(elapsed)} seconds"
        )

        print(message)

        # Both channels receive every result
        await telegram_send(message)

        del active_trades[symbol]


# ==========================================
# SYMBOL DISCOVERY
# ==========================================

async def get_symbols(ws):

    await ws.send(json.dumps({
        "active_symbols": "brief",
        "req_id": 1
    }))

    while True:

        response = json.loads(
            await ws.recv()
        )

        if response.get("error"):

            raise RuntimeError(
                response["error"].get(
                    "message",
                    "Active symbols error"
                )
            )

        if response.get("msg_type") == "active_symbols":
            break

    selected = {}

    for item in response.get("active_symbols", []):

        name = item.get(
            "display_name", ""
        ).strip()

        symbol = item.get("symbol")

        if name in INDEX_NAMES and symbol:

            selected[symbol] = (
                name,
                INDEX_NAMES[name]
            )

    found_names = [
        value[0]
        for value in selected.values()
    ]

    missing = [
        name
        for name in INDEX_NAMES
        if name not in found_names
    ]

    if missing:
        print(
            "WARNING - Missing selected indices:",
            missing
        )

    if not selected:

        raise RuntimeError(
            "No selected indices found in Deriv API."
        )

    print("Selected indices:")

    for symbol, details in selected.items():
        print(symbol, details[0])

    return selected


# ==========================================
# INITIAL HISTORY
# ==========================================

async def load_history(ws, symbol, req_id):

    await ws.send(json.dumps({
        "ticks_history": symbol,
        "count": 100,
        "end": "latest",
        "style": "ticks",
        "req_id": req_id
    }))

    while True:

        response = json.loads(
            await ws.recv()
        )

        if response.get("req_id") != req_id:
            continue

        if response.get("error"):

            print(
                "History error:",
                symbol,
                response["error"]
            )

            return

        history = response.get("history", {})

        values = history.get("prices", [])

        for value in values:

            prices[symbol].append(
                float(value)
            )

        print(
            f"History loaded: {symbol}, "
            f"{len(values)} prices"
        )

        return


# ==========================================
# KEEP CONNECTION ALIVE
# ==========================================

async def keep_alive(ws):

    while True:

        await asyncio.sleep(30)

        try:

            await ws.send(json.dumps({
                "ping": 1
            }))

        except Exception:
            return


# ==========================================
# CONNECT TO DERIV
# ==========================================

async def run_connection(url):

    print("Using endpoint:", url)

    async with websockets.connect(
        url,
        open_timeout=30,
        close_timeout=15,
        ping_interval=20,
        ping_timeout=30,
        max_queue=1000
    ) as ws:

        print("Connected to Deriv successfully.")

        selected = await get_symbols(ws)

        # Load history
        req_id = 10

        for symbol in selected:

            await load_history(
                ws,
                symbol,
                req_id
            )

            req_id += 1

        # Subscribe only selected indices
        for symbol in selected:

            await ws.send(json.dumps({
                "ticks": symbol,
                "subscribe": 1
            }))

        keepalive_task = asyncio.create_task(
            keep_alive(ws)
        )

        try:

            await telegram_send(
                "✅ SIGNAL SYSTEM CONNECTED\n\n"
                f"Selected indices: {len(selected)}\n"
                "Private channel: ALL SIGNALS + RESULTS\n"
                "Public channel: ALL SIGNALS + RESULTS\n"
                "Mode: SIGNAL ONLY"
            )

            print("Signal system is running.")

            while True:

                raw = await ws.recv()

                response = json.loads(raw)

                if response.get("error"):

                    print(
                        "Deriv API error:",
                        response["error"]
                    )

                    continue

                tick = response.get("tick")

                if not tick:
                    continue

                symbol = tick.get("symbol")

                if symbol not in selected:
                    continue

                price = float(tick["quote"])

                prices[symbol].append(price)

                # Check current trade
                await check_result(
                    symbol,
                    price
                )

                # One active signal per index
                if symbol in active_trades:
                    continue

                # Cooldown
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

                    await open_signal(
                        symbol,
                        signal
                    )

        finally:

            keepalive_task.cancel()

            try:
                await keepalive_task

            except asyncio.CancelledError:
                pass


# ==========================================
# AUTOMATIC RECONNECTION
# ==========================================

async def main():

    global http_session

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing")

    if not PRIVATE_CHANNEL:
        raise RuntimeError("PRIVATE_CHANNEL is missing")

    if not PUBLIC_CHANNEL:
        raise RuntimeError("PUBLIC_CHANNEL is missing")

    # Try new public endpoint first
    endpoints = [PUBLIC_WS_URL]

    # Legacy endpoint is only a fallback
    if LEGACY_WS_URL:
        endpoints.append(LEGACY_WS_URL)

    http_session = aiohttp.ClientSession()

    delay = 5

    try:

        while True:

            connected = False

            for endpoint in endpoints:

                try:

                    print(
                        "Connecting to Deriv..."
                    )

                    await run_connection(endpoint)

                    connected = True
                    delay = 5

                    break

                except asyncio.CancelledError:
                    raise

                except Exception as error:

                    print(
                        "Connection failed:",
                        type(error).__name__,
                        str(error)
                    )

            if not connected:

                wait_time = (
                    delay + random.uniform(0, 3)
                )

                print(
                    f"Reconnecting in "
                    f"{wait_time:.1f} seconds..."
                )

                await asyncio.sleep(wait_time)

                delay = min(
                    delay * 2,
                    120
                )

    finally:

        await http_session.close()


# ==========================================
# START PROGRAM
# ==========================================

if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("System stopped.")
