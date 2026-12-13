
import asyncio
import json
import os
import time
from collections import defaultdict

import aiohttp
import websockets


# ==========================================
# CONFIGURATION
# ==========================================

APP_ID = os.getenv("DERIV_APP_ID")
BOT_TOKEN = os.getenv("BOT_TOKEN")
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL")
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL")

SYMBOLS = [
    "BOOM500",
    "BOOM1000",
    "CRASH500",
    "CRASH1000"
]

TIMEFRAME = 60
HISTORY_COUNT = 150

FAST_EMA = 9
MID_EMA = 21
SLOW_EMA = 50

RSI_PERIOD = 14
ADX_PERIOD = 14

RESULT_COOLDOWN = 900

TP1_ATR = 0.8
TP2_ATR = 1.3
TP3_ATR = 1.8
SL_ATR = 1.0

ADX_MIN = 18

WS_URL = (
    f"wss://ws.derivws.com/websockets/v3"
    f"?app_id={APP_ID}"
) if APP_ID else None

candles = defaultdict(list)
live_candles = {}

last_signal_time = defaultdict(float)
pending = {}
last_signal_candle = {}

next_req_id = 100


# ==========================================
# TELEGRAM
# ==========================================

async def send_telegram(session, channel, message):

    if not channel:
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    try:
        async with session.post(
            url,
            json={
                "chat_id": channel,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=aiohttp.ClientTimeout(total=20)
        ) as response:

            data = await response.json(content_type=None)

            if response.status != 200 or not data.get("ok"):
                print("Telegram error:", data)

    except Exception as e:
        print("Telegram sending error:", repr(e))


async def private_message(session, message):
    await send_telegram(session, PRIVATE_CHANNEL, message)


async def public_message(session, message):
    await send_telegram(session, PUBLIC_CHANNEL, message)


# ==========================================
# INDICATORS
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


def calculate_rsi(values, period=14):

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


def calculate_atr(data, period=14):

    if len(data) <= period:
        return None

    trs = []

    for i in range(1, len(data)):

        high = data[i]["high"]
        low = data[i]["low"]
        previous_close = data[i - 1]["close"]

        tr = max(
            high - low,
            abs(high - previous_close),
            abs(low - previous_close)
        )

        trs.append(tr)

    return sum(trs[-period:]) / period


def calculate_adx(data, period=14):

    if len(data) < period * 2 + 1:
        return None

    plus_dm = []
    minus_dm = []
    tr_values = []

    for i in range(1, len(data)):

        up_move = (
            data[i]["high"] - data[i - 1]["high"]
        )

        down_move = (
            data[i - 1]["low"] - data[i]["low"]
        )

        plus_dm.append(
            up_move if up_move > down_move and up_move > 0 else 0
        )

        minus_dm.append(
            down_move if down_move > up_move and down_move > 0 else 0
        )

        tr_values.append(
            max(
                data[i]["high"] - data[i]["low"],
                abs(data[i]["high"] - data[i - 1]["close"]),
                abs(data[i]["low"] - data[i - 1]["close"])
            )
        )

    dx_values = []

    for i in range(period - 1, len(tr_values)):

        start = i - period + 1
        end = i + 1

        atr = sum(tr_values[start:end]) / period

        if atr == 0:
            continue

        plus_di = (
            sum(plus_dm[start:end]) / period
        ) / atr * 100

        minus_di = (
            sum(minus_dm[start:end]) / period
        ) / atr * 100

        denominator = plus_di + minus_di

        if denominator == 0:
            dx = 0
        else:
            dx = (
                abs(plus_di - minus_di) / denominator
            ) * 100

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


# ==========================================
# SIGNAL GENERATOR
# ==========================================

def generate_signal(symbol):

    data = candles[symbol]

    if len(data) < 70:
        return None

    closes = [c["close"] for c in data]

    fast = ema(closes, FAST_EMA)
    middle = ema(closes, MID_EMA)
    slow = ema(closes, SLOW_EMA)

    rsi = calculate_rsi(closes, RSI_PERIOD)
    adx = calculate_adx(data, ADX_PERIOD)
    atr = calculate_atr(data, ADX_PERIOD)

    if None in (fast, middle, slow, rsi, adx, atr):
        return None

    if atr <= 0 or adx < ADX_MIN:
        return None

    direction = None

    if fast > middle > slow and 52 <= rsi <= 68:
        direction = "BUY"

    elif fast < middle < slow and 32 <= rsi <= 48:
        direction = "SELL"

    if direction is None:
        return None

    return {
        "direction": direction,
        "atr": atr,
        "rsi": rsi,
        "adx": adx
    }


# ==========================================
# OPEN SIGNAL
# ==========================================

async def open_signal(session, symbol, entry, epoch):

    if symbol in pending:
        return

    now = time.time()

    if now - last_signal_time[symbol] < RESULT_COOLDOWN:
        return

    if last_signal_candle.get(symbol) == epoch:
        return

    setup = generate_signal(symbol)

    if not setup:
        return

    direction = setup["direction"]
    atr = setup["atr"]

    if direction == "BUY":

        sl = entry - atr * SL_ATR
        tp1 = entry + atr * TP1_ATR
        tp2 = entry + atr * TP2_ATR
        tp3 = entry + atr * TP3_ATR

    else:

        sl = entry + atr * SL_ATR
        tp1 = entry - atr * TP1_ATR
        tp2 = entry - atr * TP2_ATR
        tp3 = entry - atr * TP3_ATR

    trade = {
        "symbol": symbol,
        "direction": direction,
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "hit": set(),
        "opened": time.time()
    }

    pending[symbol] = trade

    last_signal_time[symbol] = now
    last_signal_candle[symbol] = epoch

    message = (
        f"📊 {symbol} - {direction} SIGNAL\n\n"
        f"Entry: {entry:.5f}\n"
        f"Stop Loss: {sl:.5f}\n\n"
        f"🎯 TP1: {tp1:.5f}\n"
        f"🎯 TP2: {tp2:.5f}\n"
        f"🎯 TP3: {tp3:.5f}\n\n"
        f"RSI: {setup['rsi']:.2f}\n"
        f"ADX: {setup['adx']:.2f}\n"
        f"ATR: {atr:.5f}\n\n"
        f"⏳ Waiting for live results..."
    )

    await private_message(session, message)

    print("NEW SIGNAL:", symbol, direction)


# ==========================================
# LIVE RESULT TRACKER
# ==========================================

async def check_result(session, symbol, price):

    if symbol not in pending:
        return

    trade = pending[symbol]
    direction = trade["direction"]

    if direction == "BUY":
        sl_hit = price <= trade["sl"]
    else:
        sl_hit = price >= trade["sl"]

    if sl_hit:

        hit_count = len(trade["hit"])

        message = (
            f"❌ {symbol} - STOP LOSS HIT\n\n"
            f"Direction: {direction}\n"
            f"Entry: {trade['entry']:.5f}\n"
            f"Exit: {price:.5f}\n\n"
            f"Targets achieved: {hit_count}/3\n"
            f"SL: {trade['sl']:.5f}\n"
            f"Result: LOSS"
        )

        await private_message(session, message)

        del pending[symbol]

        print("STOP LOSS:", symbol)

        return

    targets = [
        ("TP1", trade["tp1"]),
        ("TP2", trade["tp2"]),
        ("TP3", trade["tp3"])
    ]

    for target_name, target_price in targets:

        if target_name in trade["hit"]:
            continue

        if direction == "BUY":
            reached = price >= target_price
        else:
            reached = price <= target_price

        if reached:

            trade["hit"].add(target_name)

            count = len(trade["hit"])

            message = (
                f"✅ {symbol} - {target_name} HIT!\n\n"
                f"Direction: {direction}\n"
                f"Entry: {trade['entry']:.5f}\n"
                f"Target: {target_price:.5f}\n"
                f"Current Price: {price:.5f}\n\n"
                f"🎯 Targets achieved: {count}/3\n"
                f"Result: WIN"
            )

            await private_message(session, message)
            await public_message(session, message)

            print(symbol, target_name, "HIT")

            if target_name == "TP3":

                final_message = (
                    f"🏆 {symbol} - ALL TARGETS COMPLETED\n\n"
                    f"TP1: HIT ✅\n"
                    f"TP2: HIT ✅\n"
                    f"TP3: HIT ✅\n\n"
                    f"Final Result: 3/3 TARGETS HIT"
                )

                await private_message(session, final_message)
                await public_message(session, final_message)

                del pending[symbol]

                print("ALL TARGETS COMPLETED:", symbol)

                return


# ==========================================
# CANDLE MANAGEMENT
# ==========================================

async def process_tick(session, symbol, tick):

    price = float(tick["quote"])
    epoch = int(tick["epoch"])

    await check_result(session, symbol, price)

    minute = epoch // TIMEFRAME

    if symbol not in live_candles:

        live_candles[symbol] = {
            "minute": minute,
            "open": price,
            "high": price,
            "low": price,
            "close": price
        }

        return

    current = live_candles[symbol]

    if minute == current["minute"]:

        current["high"] = max(current["high"], price)
        current["low"] = min(current["low"], price)
        current["close"] = price

        return

    if minute > current["minute"]:

        candles[symbol].append(current.copy())

        if len(candles[symbol]) > 300:
            candles[symbol] = candles[symbol][-300:]

        closed_epoch = current["minute"] * TIMEFRAME

        live_candles[symbol] = {
            "minute": minute,
            "open": price,
            "high": price,
            "low": price,
            "close": price
        }

        await open_signal(
            session,
            symbol,
            price,
            closed_epoch
        )


# ==========================================
# HISTORY LOADER
# ==========================================

async def load_history(ws):

    global next_req_id

    requests = {}

    for symbol in SYMBOLS:

        next_req_id += 1
        req_id = next_req_id

        requests[req_id] = symbol

        await ws.send(json.dumps({
            "ticks_history": symbol,
            "adjust_start_time": 1,
            "count": HISTORY_COUNT,
            "end": "latest",
            "granularity": TIMEFRAME,
            "style": "candles",
            "req_id": req_id
        }))

    remaining = set(requests.keys())

    while remaining:

        raw = await asyncio.wait_for(
            ws.recv(),
            timeout=30
        )

        response = json.loads(raw)

        req_id = response.get("req_id")

        if req_id not in remaining:
            continue

        if "error" in response:

            print(
                "History API error:",
                requests[req_id],
                response["error"]
            )

            remaining.remove(req_id)
            continue

        symbol = requests[req_id]

        history = response.get("candles", [])

        candles[symbol] = [
            {
                "epoch": int(c["epoch"]),
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"])
            }
            for c in history
        ]

        remaining.remove(req_id)

        print(
            "History loaded:",
            symbol,
            len(candles[symbol])
        )


# ==========================================
# TICK SUBSCRIPTIONS
# ==========================================

async def subscribe_ticks(ws):

    global next_req_id

    for symbol in SYMBOLS:

        next_req_id += 1

        await ws.send(json.dumps({
            "ticks": symbol,
            "subscribe": 1,
            "req_id": next_req_id
        }))

        print("Subscription requested:", symbol)


# ==========================================
# CONNECTION ERROR LOGGER
# ==========================================

def log_connection_error(error):

    print("CONNECTION ERROR:", repr(error))

    response = getattr(error, "response", None)

    if response is not None:

        print(
            "HTTP STATUS:",
            getattr(response, "status_code", "Unknown")
        )

        print(
            "HTTP HEADERS:",
            getattr(response, "headers", "Unknown")
        )


# ==========================================
# MAIN CONNECTION
# ==========================================

async def run_bot():

    if not all([
        APP_ID,
        BOT_TOKEN,
        PRIVATE_CHANNEL,
        PUBLIC_CHANNEL
    ]):

        raise ValueError(
            "Missing environment variables: "
            "DERIV_APP_ID, BOT_TOKEN, "
            "PRIVATE_CHANNEL, PUBLIC_CHANNEL"
        )

    reconnect_delay = 10
    first_connection = True

    timeout = aiohttp.ClientTimeout(total=20)

    async with aiohttp.ClientSession(
        timeout=timeout
    ) as session:

        while True:

            try:

                print("Connecting to Deriv...")
                print("WebSocket URL:", "Deriv endpoint configured")

                async with websockets.connect(
                    WS_URL,
                    ping_interval=30,
                    ping_timeout=30,
                    close_timeout=15,
                    open_timeout=30,
                    max_size=2**20
                ) as ws:

                    print("CONNECTED TO DERIV SUCCESSFULLY")

                    reconnect_delay = 10

                    await load_history(ws)

                    await subscribe_ticks(ws)

                    if first_connection:

                        await private_message(
                            session,
                            "🟢 BOOM CRASH SIGNAL SYSTEM STARTED\n\n"
                            "Deriv live connection established.\n"
                            "TP1 / TP2 / TP3 tracking activated.\n"
                            "Public channel: Winning TP results only."
                        )

                        first_connection = False

                    else:

                        await private_message(
                            session,
                            "🔄 DERIV CONNECTION RESTORED\n\n"
                            "Live tick subscriptions restarted."
                        )

                    print("LIVE TICK SUBSCRIPTIONS STARTED")

                    async for raw_message in ws:

                        try:

                            response = json.loads(raw_message)

                        except json.JSONDecodeError:

                            print("Invalid JSON received")
                            continue

                        if "error" in response:

                            print(
                                "DERIV API ERROR:",
                                response["error"]
                            )

                            continue

                        tick = response.get("tick")

                        if not tick:
                            continue

                        symbol = tick.get("symbol")

                        if symbol not in SYMBOLS:
                            continue

                        try:

                            await process_tick(
                                session,
                                symbol,
                                tick
                            )

                        except Exception as tick_error:

                            print(
                                "TICK PROCESSING ERROR:",
                                symbol,
                                repr(tick_error)
                            )

            except asyncio.CancelledError:
                raise

            except Exception as e:

                log_connection_error(e)

                print(
                    f"Reconnecting in {reconnect_delay} seconds..."
                )

                await asyncio.sleep(reconnect_delay)

                reconnect_delay = min(
                    reconnect_delay * 2,
                    60
                )


# ==========================================
# START PROGRAM
# ==========================================

if __name__ == "__main__":

    print("BOOM CRASH SIGNAL SYSTEM INITIALIZING")

    try:

        asyncio.run(run_bot())

    except KeyboardInterrupt:

        print("BOT STOPPED")

    except Exception as fatal_error:

        print("FATAL ERROR:", repr(fatal_error))
        raise
