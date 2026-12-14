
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

BOOM_CRASH_DURATION = 300
COOLDOWN_SECONDS = 900

FAST_EMA = 9
SLOW_EMA = 21
TREND_EMA = 50

RSI_PERIOD = 14
ADX_PERIOD = 14
ATR_PERIOD = 14

MIN_CANDLES = 100

# Boom / Crash one-minute spike filters
SPIKE_MIN_ADX = 12
SPIKE_MIN_WICK_RATIO = 0.25
SPIKE_MAX_CANDLE_ATR = 1.8

# Volatility / Step filters
VOL_MIN_ADX = 24
STEP_MIN_ADX = 24

MIN_BODY_RATIO = 0.50
MAX_CANDLE_ATR = 2.0

# Dynamic TP / SL
TP_ATR_MULTIPLIER = 1.8
SL_ATR_MULTIPLIER = 1.0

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
# MARKET CLASSIFICATION
# =====================================================

def market_type(symbol):

    if re.fullmatch(r"BOOM(500|1000)N?", symbol):
        return "BOOM"

    if re.fullmatch(r"CRASH(500|1000)N?", symbol):
        return "CRASH"

    if re.fullmatch(r"R_(10|25|50|75|100)", symbol):
        return "VOLATILITY"

    if re.fullmatch(
        r"1HZ(10|25|50|75|100|150|200|250|300)V",
        symbol
    ):
        return "VOLATILITY"

    if re.fullmatch(r"stpRNG[2-5]?", symbol):
        return "STEP"

    if re.fullmatch(r"STPIDX(100|200|300|400|500)", symbol):
        return "STEP"

    return None


def is_wanted_market(symbol):
    return market_type(symbol) is not None


# =====================================================
# TELEGRAM
# =====================================================

async def telegram_send(session, channel, message):

    if not channel or not BOT_TOKEN:
        print("Telegram configuration missing.")
        return False

    url = (
        f"https://api.telegram.org/bot"
        f"{BOT_TOKEN}/sendMessage"
    )

    for attempt in range(3):

        try:

            async with session.post(
                url,
                json={
                    "chat_id": channel,
                    "text": message
                },
                timeout=aiohttp.ClientTimeout(total=25)
            ) as response:

                result = await response.json(
                    content_type=None
                )

                if response.status == 200 and result.get("ok"):
                    print("Telegram message sent.")
                    return True

                print("Telegram error:", result)

        except Exception as error:

            print("Telegram connection error:", error)

        await asyncio.sleep(2)

    return False


async def send_signal(
    session, symbol, direction, entry, tp=None, sl=None
):

    name = symbol_names.get(symbol, symbol)
    kind = market_type(symbol)

    message = (
        "🚨 NEW SIGNAL\n\n"
        f"MARKET: {name}\n"
        f"SIGNAL: {direction}\n"
        f"ENTRY: {entry:.6f}\n"
    )

    if kind in ("VOLATILITY", "STEP"):

        message += (
            f"TAKE PROFIT: {tp:.6f}\n"
            f"STOP LOSS: {sl:.6f}\n"
            "\nRESULT: WAITING"
        )

    else:

        message += (
            "\nTIME FRAME: 1 MINUTE\n"
            "EVALUATION: 5 MINUTES\n"
            "RESULT: WAITING"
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
    result,
    tp=None,
    sl=None
):

    name = symbol_names.get(symbol, symbol)

    message = (
        "📊 TRADE RESULT\n\n"
        f"MARKET: {name}\n"
        f"SIGNAL: {direction}\n"
        f"ENTRY: {entry:.6f}\n"
        f"EXIT: {exit_price:.6f}\n"
    )

    if tp is not None:
        message += f"TP: {tp:.6f}\n"

    if sl is not None:
        message += f"SL: {sl:.6f}\n"

    message += (
        f"\nRESULT: {result}\n"
        f"TIME: {time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} UTC"
    )

    # Private: all results
    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )

    # Public: WIN and LOSS
    if result in ("WIN", "LOSS"):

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
# MACD
# =====================================================

def calculate_macd(values):

    if len(values) < 35:
        return None

    macd_values = []

    for i in range(26, len(values) + 1):

        fast = calculate_ema(values[:i], 12)
        slow = calculate_ema(values[:i], 26)

        if fast is not None and slow is not None:
            macd_values.append(fast - slow)

    if len(macd_values) < 9:
        return None

    signal = calculate_ema(macd_values, 9)

    if signal is None:
        return None

    return macd_values[-1], signal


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
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        ranges.append(tr)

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

        up = current["high"] - previous["high"]
        down = previous["low"] - current["low"]

        plus_dm.append(
            up if up > down and up > 0 else 0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0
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

        tr_sum = sum(true_ranges[start:i + 1])

        if tr_sum <= 0:
            continue

        plus_sum = sum(plus_dm[start:i + 1])
        minus_sum = sum(minus_dm[start:i + 1])

        plus_di = 100 * plus_sum / tr_sum
        minus_di = 100 * minus_sum / tr_sum

        denominator = plus_di + minus_di

        if denominator == 0:
            continue

        dx_values.append(
            100 * abs(plus_di - minus_di) / denominator
        )

    if len(dx_values) < period:
        return None

    return sum(dx_values[-period:]) / period


# =====================================================
# COMMON INDICATORS
# =====================================================

def common_analysis(candles):

    if len(candles) < MIN_CANDLES:
        return None

    closes = [x["close"] for x in candles]

    fast = calculate_ema(closes, FAST_EMA)
    slow = calculate_ema(closes, SLOW_EMA)
    trend = calculate_ema(closes, TREND_EMA)

    rsi = calculate_rsi(closes, RSI_PERIOD)
    adx = calculate_adx(candles, ADX_PERIOD)
    atr = calculate_atr(candles, ATR_PERIOD)
    macd = calculate_macd(closes)

    if any(
        x is None
        for x in [fast, slow, trend, rsi, adx, atr, macd]
    ):
        return None

    current = candles[-1]
    previous = candles[-2]

    candle_range = current["high"] - current["low"]

    if candle_range <= 0 or atr <= 0:
        return None

    body = abs(current["close"] - current["open"])
    body_ratio = body / candle_range

    if candle_range > atr * MAX_CANDLE_ATR:
        return None

    macd_value, macd_signal = macd

    return {
        "fast": fast,
        "slow": slow,
        "trend": trend,
        "rsi": rsi,
        "adx": adx,
        "atr": atr,
        "macd": macd_value,
        "macd_signal": macd_signal,
        "current": current,
        "previous": previous,
        "body_ratio": body_ratio,
        "candle_range": candle_range
    }


# =====================================================
# BOOM SPIKE FILTER
# ONE MINUTE / BUY ONLY
# =====================================================

def analyze_boom_spike(a):

    c = a["current"]
    p = a["previous"]

    if a["adx"] < SPIKE_MIN_ADX:
        return None

    if a["rsi"] > 48:
        return None

    if c["close"] <= c["open"]:
        return None

    if c["close"] <= p["close"]:
        return None

    if c["close"] <= a["fast"]:
        return None

    if a["macd"] <= a["macd_signal"]:
        return None

    if a["candle_range"] > a["atr"] * SPIKE_MAX_CANDLE_ATR:
        return None

    lower_wick = (
        min(c["open"], c["close"]) - c["low"]
    )

    if lower_wick < a["candle_range"] * SPIKE_MIN_WICK_RATIO:
        return None

    if a["body_ratio"] < 0.20:
        return None

    return "BUY"


# =====================================================
# CRASH SPIKE FILTER
# ONE MINUTE / SELL ONLY
# =====================================================

def analyze_crash_spike(a):

    c = a["current"]
    p = a["previous"]

    if a["adx"] < SPIKE_MIN_ADX:
        return None

    if a["rsi"] < 52:
        return None

    if c["close"] >= c["open"]:
        return None

    if c["close"] >= p["close"]:
        return None

    if c["close"] >= a["fast"]:
        return None

    if a["macd"] >= a["macd_signal"]:
        return None

    if a["candle_range"] > a["atr"] * SPIKE_MAX_CANDLE_ATR:
        return None

    upper_wick = (
        c["high"] - max(c["open"], c["close"])
    )

    if upper_wick < a["candle_range"] * SPIKE_MIN_WICK_RATIO:
        return None

    if a["body_ratio"] < 0.20:
        return None

    return "SELL"


# =====================================================
# HIGHER TIMEFRAME CANDLES
# VOLATILITY / STEP ONLY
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
# VOLATILITY / STEP FILTER
# =====================================================

def analyze_trend_market(a, candles, kind):

    c = a["current"]
    p = a["previous"]

    minimum_adx = (
        VOL_MIN_ADX if kind == "VOLATILITY"
        else STEP_MIN_ADX
    )

    if a["adx"] < minimum_adx:
        return None

    candles_5m = aggregate_candles(candles, 5)
    candles_15m = aggregate_candles(candles, 15)

    if len(candles_5m) < 25 or len(candles_15m) < 25:
        return None

    closes_5m = [x["close"] for x in candles_5m]
    closes_15m = [x["close"] for x in candles_15m]

    fast_5m = calculate_ema(closes_5m, 9)
    slow_5m = calculate_ema(closes_5m, 21)

    fast_15m = calculate_ema(closes_15m, 9)
    slow_15m = calculate_ema(closes_15m, 21)

    if any(
        x is None
        for x in [fast_5m, slow_5m, fast_15m, slow_15m]
    ):
        return None

    # BUY
    if (
        a["fast"] > a["slow"] > a["trend"]
        and fast_5m > slow_5m
        and fast_15m > slow_15m
        and 53 <= a["rsi"] <= 66
        and a["macd"] > a["macd_signal"]
        and c["close"] > c["open"]
        and c["close"] > p["high"]
        and c["close"] > a["fast"]
    ):
        return "BUY"

    # SELL
    if (
        a["fast"] < a["slow"] < a["trend"]
        and fast_5m < slow_5m
        and fast_15m < slow_15m
        and 34 <= a["rsi"] <= 47
        and a["macd"] < a["macd_signal"]
        and c["close"] < c["open"]
        and c["close"] < p["low"]
        and c["close"] < a["fast"]
    ):
        return "SELL"

    return None


# =====================================================
# SIGNAL ROUTER
# =====================================================

def analyze_market(symbol):

    candles = market_data[symbol]

    a = common_analysis(candles)

    if a is None:
        return None

    kind = market_type(symbol)

    if kind == "BOOM":
        return analyze_boom_spike(a)

    if kind == "CRASH":
        return analyze_crash_spike(a)

    if kind in ("VOLATILITY", "STEP"):
        return analyze_trend_market(a, candles, kind)

    return None


# =====================================================
# DYNAMIC TP / SL
# =====================================================

def calculate_targets(symbol, direction, entry):

    atr = calculate_atr(
        market_data[symbol],
        ATR_PERIOD
    )

    if atr is None or atr <= 0:
        return None, None

    tp_distance = atr * TP_ATR_MULTIPLIER
    sl_distance = atr * SL_ATR_MULTIPLIER

    if direction == "BUY":

        tp = entry + tp_distance
        sl = entry - sl_distance

    else:

        tp = entry - tp_distance
        sl = entry + sl_distance

    if tp <= 0 or sl <= 0:
        return None, None

    return tp, sl


# =====================================================
# RESULT CHECK
# =====================================================

async def check_result(session, symbol, candle):

    pending = pending_signals.get(symbol)

    if not pending:
        return

    if candle["epoch"] <= pending["signal_epoch"]:
        return

    direction = pending["direction"]
    entry = pending["entry"]

    kind = market_type(symbol)

    # BOOM / CRASH
    # Five-minute result; no TP / SL.

    if kind in ("BOOM", "CRASH"):

        if candle["epoch"] < pending["settle_epoch"]:
            return

        exit_price = candle["close"]

        if exit_price == entry:
            result = "DRAW"

        elif direction == "BUY":
            result = "WIN" if exit_price > entry else "LOSS"

        else:
            result = "WIN" if exit_price < entry else "LOSS"

    # VOLATILITY / STEP
    # Real price targets.

    else:

        tp = pending["tp"]
        sl = pending["sl"]

        if direction == "BUY":

            tp_hit = candle["high"] >= tp
            sl_hit = candle["low"] <= sl

        else:

            tp_hit = candle["low"] <= tp
            sl_hit = candle["high"] >= sl

        # Conservative treatment if both hit in one candle.
        if sl_hit:
            result = "LOSS"
            exit_price = sl

        elif tp_hit:
            result = "WIN"
            exit_price = tp

        else:
            return

    await send_result(
        session,
        symbol,
        direction,
        entry,
        exit_price,
        result,
        pending.get("tp"),
        pending.get("sl")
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
    previous = last_signal_time.get(symbol, 0)

    if now - previous < COOLDOWN_SECONDS:
        return

    direction = analyze_market(symbol)

    if direction is None:
        return

    entry = candle["close"]

    kind = market_type(symbol)

    tp = None
    sl = None

    if kind in ("VOLATILITY", "STEP"):

        tp, sl = calculate_targets(
            symbol,
            direction,
            entry
        )

        if tp is None or sl is None:
            return

    pending_signals[symbol] = {
        "direction": direction,
        "entry": entry,
        "tp": tp,
        "sl": sl,
        "signal_epoch": candle["epoch"],
        "settle_epoch": candle["epoch"] + BOOM_CRASH_DURATION
    }

    last_signal_time[symbol] = now

    await send_signal(
        session,
        symbol,
        direction,
        entry,
        tp,
        sl
    )

    print(
        f"SIGNAL {symbol}: {direction} "
        f"ENTRY={entry} TP={tp} SL={sl}"
    )


# =====================================================
# SAVE LIVE CANDLE
# =====================================================

async def save_candle(session, symbol, candle):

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
# DISCOVER MARKETS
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

            if not symbol or not is_wanted_market(symbol):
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
            raise RuntimeError("No open selected markets found.")

        print(f"Selected {len(selected)} markets.")

        for symbol in selected:
            print("Selected:", symbol)

        return selected


# =====================================================
# SUBSCRIBE MARKETS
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

        await ws.send(json.dumps(request))

        print("Subscription requested:", symbol)

        await asyncio.sleep(SUBSCRIBE_DELAY)

    print("All subscriptions requested.")


# =====================================================
# HANDLE DERIV RESPONSE
# =====================================================

async def handle_message(session, message):

    try:
        data = json.loads(message)

    except (json.JSONDecodeError, TypeError):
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

        if error.get("code") == "MarketIsClosed" and symbol:
            active_symbols.discard(symbol)

        return

    msg_type = data.get("msg_type")

    if msg_type == "candles":

        if not symbol:
            symbol = (
                data.get("echo_req", {}).get("ticks_history")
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

            except (KeyError, TypeError, ValueError):
                continue

        if parsed:

            parsed.sort(key=lambda item: item["epoch"])

            market_data[symbol] = parsed[-1500:]

            last_candle_epoch[symbol] = (
                market_data[symbol][-1]["epoch"]
            )

            print(
                f"History loaded: {symbol} "
                f"({len(parsed)} candles)"
            )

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

        except (KeyError, TypeError, ValueError) as error:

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

    print("====================================")
    print("BOOM CRASH VOLATILITY STEP BOT")
    print("====================================")
    print("Boom: 1-minute BUY spike filter")
    print("Crash: 1-minute SELL spike filter")
    print("Volatility: BUY and SELL")
    print("Step: BUY and SELL")
    print("Volatility/Step: Dynamic TP and SL")
    print("Public: WIN and LOSS results")
    print("====================================")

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

                    print("Waiting for market data...")

                    async for message in ws:

                        await handle_message(
                            session,
                            message
                        )

            except asyncio.CancelledError:
                raise

            except Exception as error:

                print("Connection error:", repr(error))

                print(
                    f"Reconnecting in {RECONNECT_SECONDS} seconds."
                )

                await asyncio.sleep(RECONNECT_SECONDS)


# =====================================================
# START BOT
# =====================================================

if __name__ == "__main__":

    try:

        asyncio.run(run_bot())

    except KeyboardInterrupt:

        print("Bot stopped.")

    except Exception as error:

        print("FATAL ERROR:", repr(error))
