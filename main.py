
import os
import json
import time
import asyncio
from collections import defaultdict

import aiohttp

# =========================================================
# CONFIGURATION - EXISTING RAILWAY VARIABLES ARE USED
# =========================================================

DERIV_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

# Existing App ID is retained, but public market data does not
# require authentication on this endpoint.
APP_ID = os.getenv("DERIV_APP_ID", "").strip()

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

M5_SECONDS = 300
M15_SECONDS = 900

HISTORY_COUNT = 150
SCAN_INTERVAL = 60
COOLDOWN_SECONDS = 2700

MIN_ADX = 18.0
ATR_SL_MULTIPLIER = 1.5
ATR_TP1_MULTIPLIER = 1.2
ATR_TP2_MULTIPLIER = 2.0

market_symbols = {}
last_signal_time = defaultdict(float)
last_signal_candle = {}
pending_signals = {}

request_counter = 1000


# =========================================================
# TELEGRAM
# =========================================================

async def telegram_send(session, channel, message):
    if not BOT_TOKEN or not channel:
        print("Telegram settings missing for a channel.")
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
            result = await response.text()

            if response.status != 200:
                print("Telegram error:", result)
            else:
                print("Telegram message sent.")

    except Exception as error:
        print("Telegram connection error:", error)


async def send_signal(session, symbol, direction, entry, sl, tp1, tp2):
    name = MARKETS.get(symbol, symbol)

    message = (
        "🚨 FOREX + GOLD SIGNAL\n\n"
        f"Market: {name}\n"
        f"Direction: {direction}\n"
        "Timeframe: M5\n"
        f"Entry: {entry}\n"
        f"Stop Loss: {sl}\n"
        f"Take Profit 1: {tp1}\n"
        f"Take Profit 2: {tp2}\n\n"
        "Risk management is important.\n"
        "Demo testing recommended."
    )

    # Signals go to private channel.
    await telegram_send(session, PRIVATE_CHANNEL, message)


async def send_result(session, symbol, direction, result, price):
    name = MARKETS.get(symbol, symbol)

    message = (
        "📊 TRADE RESULT\n\n"
        f"Market: {name}\n"
        f"Direction: {direction}\n"
        f"Result: {result}\n"
        f"Price: {price}\n"
        "Timeframe: M5"
    )

    # Results go to both channels.
    await telegram_send(session, PRIVATE_CHANNEL, message)
    await telegram_send(session, PUBLIC_CHANNEL, message)


# =========================================================
# DERIV WEBSOCKET REQUEST
# =========================================================

async def deriv_request(ws, payload, timeout=25):
    global request_counter

    request_counter += 1
    req_id = request_counter

    request = dict(payload)
    request["req_id"] = req_id

    await ws.send_json(request)

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        remaining = max(1, deadline - time.monotonic())

        try:
            message = await asyncio.wait_for(
                ws.receive(),
                timeout=remaining
            )
        except asyncio.TimeoutError:
            break

        if message.type == aiohttp.WSMsgType.TEXT:
            try:
                data = json.loads(message.data)
            except json.JSONDecodeError:
                continue

            if data.get("req_id") == req_id:
                if data.get("error"):
                    raise RuntimeError(
                        data["error"].get("message", "Deriv API error")
                    )
                return data

            if data.get("error"):
                print("Deriv API notice:", data["error"])

        elif message.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.ERROR
        ):
            raise ConnectionError("Deriv WebSocket closed.")

    raise TimeoutError("Deriv API response timeout.")


# =========================================================
# MARKET DISCOVERY
# =========================================================

async def load_markets(ws):
    global market_symbols

    response = await deriv_request(
        ws,
        {"active_symbols": "brief"}
    )

    symbols = response.get("active_symbols", [])

    if not isinstance(symbols, list):
        symbols = []

    available = {}

    for item in symbols:
        if not isinstance(item, dict):
            continue

        symbol = (
            item.get("underlying_symbol")
            or item.get("symbol")
            or ""
        )

        if not symbol:
            continue

        if symbol in MARKETS:
            available[symbol] = MARKETS[symbol]

    market_symbols = available

    print("Available Forex/Gold markets:", market_symbols)

    if not market_symbols:
        print(
            "None of the requested Forex/Gold symbols "
            "were found in this Deriv feed."
        )

    return market_symbols


# =========================================================
# CANDLE DATA
# =========================================================

async def get_candles(ws, symbol, granularity):
    response = await deriv_request(
        ws,
        {
            "ticks_history": symbol,
            "count": HISTORY_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity
        }
    )

    candles = response.get("candles", [])

    if not isinstance(candles, list):
        return []

    cleaned = []

    for candle in candles:
        try:
            cleaned.append({
                "epoch": int(candle["epoch"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"])
            })
        except (KeyError, TypeError, ValueError):
            continue

    cleaned.sort(key=lambda x: x["epoch"])

    # Remove the latest candle because it may still be forming.
    if len(cleaned) > 1:
        cleaned = cleaned[:-1]

    return cleaned


# =========================================================
# TECHNICAL INDICATORS
# =========================================================

def ema(values, period):
    if len(values) < period:
        return []

    multiplier = 2.0 / (period + 1.0)

    result = [sum(values[:period]) / period]

    for value in values[period:]:
        result.append(
            (value - result[-1]) * multiplier + result[-1]
        )

    return result


def calculate_rsi(values, period=14):
    if len(values) < period + 1:
        return None

    gains = []
    losses = []

    for i in range(1, len(values)):
        change = values[i] - values[i - 1]
        gains.append(max(change, 0))
        losses.append(max(-change, 0))

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (
            (avg_gain * (period - 1)) + gains[i]
        ) / period

        avg_loss = (
            (avg_loss * (period - 1)) + losses[i]
        ) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def calculate_atr(candles, period=14):
    if len(candles) < period + 1:
        return None

    true_ranges = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        true_ranges.append(tr)

    atr = sum(true_ranges[:period]) / period

    for tr in true_ranges[period:]:
        atr = ((atr * (period - 1)) + tr) / period

    return atr


def calculate_adx(candles, period=14):
    if len(candles) < period * 2 + 2:
        return None

    trs = []
    plus_dms = []
    minus_dms = []

    for i in range(1, len(candles)):
        current = candles[i]
        previous = candles[i - 1]

        up_move = current["high"] - previous["high"]
        down_move = previous["low"] - current["low"]

        plus_dm = (
            up_move if up_move > down_move and up_move > 0 else 0
        )

        minus_dm = (
            down_move
            if down_move > up_move and down_move > 0
            else 0
        )

        tr = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        trs.append(tr)
        plus_dms.append(plus_dm)
        minus_dms.append(minus_dm)

    smoothed_tr = sum(trs[:period])
    smoothed_plus = sum(plus_dms[:period])
    smoothed_minus = sum(minus_dms[:period])

    dx_values = []

    for i in range(period, len(trs)):
        if i > period:
            smoothed_tr = (
                smoothed_tr - smoothed_tr / period + trs[i]
            )
            smoothed_plus = (
                smoothed_plus - smoothed_plus / period
                + plus_dms[i]
            )
            smoothed_minus = (
                smoothed_minus - smoothed_minus / period
                + minus_dms[i]
            )

        if smoothed_tr <= 0:
            continue

        plus_di = 100 * smoothed_plus / smoothed_tr
        minus_di = 100 * smoothed_minus / smoothed_tr

        total = plus_di + minus_di

        dx = (
            100 * abs(plus_di - minus_di) / total
            if total > 0 else 0
        )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx = sum(dx_values[:period]) / period

    for dx in dx_values[period:]:
        adx = ((adx * (period - 1)) + dx) / period

    return adx


# =========================================================
# PRICE FORMATTING
# =========================================================

def format_price(symbol, price):
    if "JPY" in symbol:
        return f"{price:.3f}"

    if "XAU" in symbol:
        return f"{price:.2f}"

    return f"{price:.5f}"


# =========================================================
# SIGNAL GENERATION
# =========================================================

def analyze_market(symbol, m5, m15):
    if len(m5) < 60 or len(m15) < 60:
        return None

    m5_closes = [c["close"] for c in m5]
    m15_closes = [c["close"] for c in m15]

    fast_m15 = ema(m15_closes, 20)
    slow_m15 = ema(m15_closes, 50)

    fast_m5 = ema(m5_closes, 9)
    slow_m5 = ema(m5_closes, 21)

    if (
        len(fast_m15) < 2
        or len(slow_m15) < 2
        or len(fast_m5) < 2
        or len(slow_m5) < 2
    ):
        return None

    rsi = calculate_rsi(m5_closes)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)

    if rsi is None or atr is None or adx is None:
        return None

    if atr <= 0 or adx < MIN_ADX:
        return None

    current = m5[-1]
    previous = m5[-2]

    entry = current["close"]

    uptrend = fast_m15[-1] > slow_m15[-1]
    downtrend = fast_m15[-1] < slow_m15[-1]

    bullish_cross = (
        fast_m5[-2] <= slow_m5[-2]
        and fast_m5[-1] > slow_m5[-1]
    )

    bearish_cross = (
        fast_m5[-2] >= slow_m5[-2]
        and fast_m5[-1] < slow_m5[-1]
    )

    direction = None

    if (
        uptrend
        and bullish_cross
        and 52 <= rsi <= 68
        and current["close"] > current["open"]
    ):
        direction = "BUY"

    elif (
        downtrend
        and bearish_cross
        and 32 <= rsi <= 48
        and current["close"] < current["open"]
    ):
        direction = "SELL"

    if not direction:
        return None

    if direction == "BUY":
        sl = entry - (atr * ATR_SL_MULTIPLIER)
        tp1 = entry + (atr * ATR_TP1_MULTIPLIER)
        tp2 = entry + (atr * ATR_TP2_MULTIPLIER)
    else:
        sl = entry + (atr * ATR_SL_MULTIPLIER)
        tp1 = entry - (atr * ATR_TP1_MULTIPLIER)
        tp2 = entry - (atr * ATR_TP2_MULTIPLIER)

    return {
        "direction": direction,
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "candle_epoch": current["epoch"]
    }


# =========================================================
# RESULT TRACKING
# =========================================================

async def check_pending_results(session, symbol, candle):
    trade = pending_signals.get(symbol)

    if not trade:
        return

    direction = trade["direction"]

    high = candle["high"]
    low = candle["low"]

    if direction == "BUY":
        stop_hit = low <= trade["sl"]
        tp1_hit = high >= trade["tp1"]
        tp2_hit = high >= trade["tp2"]
    else:
        stop_hit = high >= trade["sl"]
        tp1_hit = low <= trade["tp1"]
        tp2_hit = low <= trade["tp2"]

    # Conservative rule: if SL and target occur in the same
    # candle, count the stop loss first.
    if stop_hit:
        await send_result(
            session,
            symbol,
            direction,
            "❌ STOP LOSS HIT",
            format_price(symbol, trade["sl"])
        )
        pending_signals.pop(symbol, None)
        return

    if tp2_hit:
        await send_result(
            session,
            symbol,
            direction,
            "🏆 TP2 HIT",
            format_price(symbol, trade["tp2"])
        )
        pending_signals.pop(symbol, None)
        return

    if tp1_hit and not trade["tp1_reported"]:
        trade["tp1_reported"] = True

        await send_result(
            session,
            symbol,
            direction,
            "✅ TP1 HIT",
            format_price(symbol, trade["tp1"])
        )


# =========================================================
# SCAN ONE MARKET
# =========================================================

async def scan_market(ws, session, symbol):
    try:
        m5 = await get_candles(ws, symbol, M5_SECONDS)
        m15 = await get_candles(ws, symbol, M15_SECONDS)

        if len(m5) < 60 or len(m15) < 60:
            print(symbol, "not enough candle history.")
            return

        latest_candle = m5[-1]

        await check_pending_results(
            session,
            symbol,
            latest_candle
        )

        # Only one open signal per market.
        if symbol in pending_signals:
            return

        now = time.time()

        if now - last_signal_time[symbol] < COOLDOWN_SECONDS:
            return

        signal = analyze_market(symbol, m5, m15)

        if not signal:
            print(symbol, "no valid setup.")
            return

        candle_epoch = signal["candle_epoch"]

        if last_signal_candle.get(symbol) == candle_epoch:
            return

        direction = signal["direction"]

        entry = format_price(symbol, signal["entry"])
        sl = format_price(symbol, signal["sl"])
        tp1 = format_price(symbol, signal["tp1"])
        tp2 = format_price(symbol, signal["tp2"])

        pending_signals[symbol] = {
            "direction": direction,
            "entry": signal["entry"],
            "sl": signal["sl"],
            "tp1": signal["tp1"],
            "tp2": signal["tp2"],
            "tp1_reported": False
        }

        last_signal_time[symbol] = now
        last_signal_candle[symbol] = candle_epoch

        await send_signal(
            session,
            symbol,
            direction,
            entry,
            sl,
            tp1,
            tp2
        )

        print(
            "SIGNAL:",
            symbol,
            direction,
            entry,
            sl,
            tp1,
            tp2
        )

    except Exception as error:
        print("Market scan error:", symbol, error)


# =========================================================
# MAIN CONNECTION LOOP
# =========================================================

async def run_bot():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing in Railway Variables.")

    if not PRIVATE_CHANNEL:
        raise RuntimeError(
            "PRIVATE_CHANNEL is missing in Railway Variables."
        )

    timeout = aiohttp.ClientTimeout(total=35)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        while True:
            try:
                print("Connecting to Deriv public market data...")

                async with session.ws_connect(
                    DERIV_URL,
                    heartbeat=30,
                    receive_timeout=60
                ) as ws:

                    print("Deriv WebSocket connected.")

                    await load_markets(ws)

                    if not market_symbols:
                        await asyncio.sleep(30)
                        continue

                    while True:
                        for symbol in list(market_symbols.keys()):
                            await scan_market(
                                ws,
                                session,
                                symbol
                            )

                            await asyncio.sleep(0.5)

                        print("Scan completed. Waiting...")
                        await asyncio.sleep(SCAN_INTERVAL)

            except asyncio.CancelledError:
                raise

            except Exception as error:
                print("Connection/main loop error:", error)
                print("Reconnecting in 15 seconds...")
                await asyncio.sleep(15)


# =========================================================
# START
# =========================================================

if __name__ == "__main__":
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        print("Bot stopped.")
