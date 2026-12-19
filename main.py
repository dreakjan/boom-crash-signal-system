import os
import json
import time
import asyncio
import logging
from datetime import datetime, timezone

import aiohttp
import websockets


# =====================================================
# CONFIGURATION
# =====================================================

APP_ID = os.getenv("DERIV_APP_ID", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

DERIV_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

# مطلوبہ مارکیٹس
MARKETS = {
    "XAUUSD": ["frxXAUUSD", "XAUUSD"],
    "EURUSD": ["frxEURUSD", "EURUSD"],
    "GBPUSD": ["frxGBPUSD", "GBPUSD"],
    "USDJPY": ["frxUSDJPY", "USDJPY"],
    "USDCHF": ["frxUSDCHF", "USDCHF"],
    "USDCAD": ["frxUSDCAD", "USDCAD"],
    "AUDUSD": ["frxAUDUSD", "AUDUSD"],
    "NZDUSD": ["frxNZDUSD", "NZDUSD"],
}

M5_GRANULARITY = 300
M15_GRANULARITY = 900

CANDLE_COUNT = 220
SCAN_INTERVAL = 60
COOLDOWN_SECONDS = 2700

EMA_FAST = 9
EMA_SLOW = 21
EMA_TREND_FAST = 20
EMA_TREND_SLOW = 50

MIN_ADX = 18
ATR_SL_MULTIPLIER = 1.5
TP1_MULTIPLIER = 1.0
TP2_MULTIPLIER = 2.0

# False means signals are sent to both channels.
SEND_PUBLIC_SIGNALS = True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

last_signal_time = {}
pending_trades = {}
signal_counter = 0


# =====================================================
# TELEGRAM
# =====================================================

async def send_telegram(text, channel):
    if not BOT_TOKEN or not channel:
        logging.error("Telegram settings missing.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    payload = {
        "chat_id": channel,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    try:
        timeout = aiohttp.ClientTimeout(total=20)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, json=payload) as response:
                result = await response.json()

                if not result.get("ok"):
                    logging.error("Telegram error: %s", result)

                return result.get("ok", False)

    except Exception as error:
        logging.error("Telegram connection error: %s", error)
        return False


async def send_to_channels(message):
    await send_telegram(message, PRIVATE_CHANNEL)

    if SEND_PUBLIC_SIGNALS:
        await send_telegram(message, PUBLIC_CHANNEL)


# =====================================================
# DERIV API
# =====================================================

class DerivClient:

    def __init__(self):
        self.ws = None
        self.req_id = 0

    async def connect(self):
        self.ws = await websockets.connect(
            DERIV_URL,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=10
        )

        logging.info("Connected to Deriv WebSocket.")

    async def request(self, data, timeout=25):
        self.req_id += 1
        current_id = self.req_id

        data["req_id"] = current_id

        await self.ws.send(json.dumps(data))

        end_time = time.time() + timeout

        while time.time() < end_time:
            remaining = max(1, end_time - time.time())

            raw = await asyncio.wait_for(
                self.ws.recv(),
                timeout=remaining
            )

            response = json.loads(raw)

            if response.get("req_id") == current_id:
                if response.get("error"):
                    raise Exception(
                        response["error"].get("message", "Deriv API error")
                    )

                return response

        raise TimeoutError("Deriv API response timeout.")

    async def get_active_symbols(self):
        response = await self.request({
            "active_symbols": "brief"
        })

        return response.get("active_symbols", [])

    async def get_candles(self, symbol, granularity):
        response = await self.request({
            "ticks_history": symbol,
            "count": CANDLE_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity
        })

        return response.get("candles", [])


# =====================================================
# SYMBOL DETECTION
# =====================================================

def find_market_symbols(active_symbols):
    available = {}

    for item in active_symbols:
        symbol = item.get("symbol", "")

        if not symbol:
            symbol = item.get("underlying_symbol", "")

        if symbol:
            available[symbol.upper()] = symbol

    selected = {}

    for market, candidates in MARKETS.items():
        found = None

        for candidate in candidates:
            if candidate.upper() in available:
                found = available[candidate.upper()]
                break

        if found:
            selected[market] = found
            logging.info("%s available: %s", market, found)
        else:
            logging.warning(
                "%s is not available in active symbols.", market
            )

    return selected


# =====================================================
# CANDLE HELPERS
# =====================================================

def candle_values(candles):
    result = []

    for candle in candles:
        try:
            result.append({
                "epoch": int(candle["epoch"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"])
            })
        except (KeyError, TypeError, ValueError):
            continue

    result.sort(key=lambda x: x["epoch"])

    # Latest candle may still be forming.
    if len(result) > 2:
        result = result[:-1]

    return result


# =====================================================
# INDICATORS
# =====================================================

def ema(values, period):
    if len(values) < period:
        return []

    multiplier = 2 / (period + 1)

    result = [sum(values[:period]) / period]

    for value in values[period:]:
        result.append(
            value * multiplier +
            result[-1] * (1 - multiplier)
        )

    return result


def calculate_rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(change, 0) for change in changes]
    losses = [max(-change, 0) for change in changes]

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
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


def calculate_atr(candles, period=14):
    if len(candles) < period + 2:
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

    for value in true_ranges[period:]:
        atr = ((atr * (period - 1)) + value) / period

    return atr


def calculate_adx(candles, period=14):
    if len(candles) < period * 2 + 2:
        return None

    trs = []
    plus_dm = []
    minus_dm = []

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

        trs.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        ))

    dx_values = []

    for i in range(period - 1, len(trs)):
        start = i - period + 1
        tr_sum = sum(trs[start:i + 1])

        if tr_sum <= 0:
            continue

        plus_sum = sum(plus_dm[start:i + 1])
        minus_sum = sum(minus_dm[start:i + 1])

        plus_di = 100 * plus_sum / tr_sum
        minus_di = 100 * minus_sum / tr_sum

        denominator = plus_di + minus_di

        if denominator == 0:
            dx = 0
        else:
            dx = (
                100 * abs(plus_di - minus_di) / denominator
            )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx_value = sum(dx_values[:period]) / period

    for value in dx_values[period:]:
        adx_value = (
            adx_value * (period - 1) + value
        ) / period

    return adx_value


# =====================================================
# PRICE PRECISION
# =====================================================

def get_digits(market, price):
    if market == "USDJPY":
        return 3

    if market == "XAUUSD":
        return 2

    return 5


def format_price(market, price):
    digits = get_digits(market, price)
    return f"{price:.{digits}f}"


# =====================================================
# STRATEGY
# =====================================================

def analyze_market(market, m5_candles, m15_candles):

    if len(m5_candles) < 80 or len(m15_candles) < 80:
        return None

    m5_close = [c["close"] for c in m5_candles]
    m15_close = [c["close"] for c in m15_candles]

    fast = ema(m5_close, EMA_FAST)
    slow = ema(m5_close, EMA_SLOW)

    trend_fast = ema(m15_close, EMA_TREND_FAST)
    trend_slow = ema(m15_close, EMA_TREND_SLOW)

    if not fast or not slow or not trend_fast or not trend_slow:
        return None

    rsi = calculate_rsi(m5_close)
    atr = calculate_atr(m5_candles)
    adx = calculate_adx(m5_candles)

    if rsi is None or atr is None or adx is None:
        return None

    if atr <= 0 or adx < MIN_ADX:
        return None

    current_price = m5_close[-1]

    # M15 trend
    uptrend = (
        trend_fast[-1] > trend_slow[-1]
        and m15_close[-1] > trend_fast[-1]
    )

    downtrend = (
        trend_fast[-1] < trend_slow[-1]
        and m15_close[-1] < trend_fast[-1]
    )

    # M5 crossover in the last 3 closed candles
    bullish_cross = False
    bearish_cross = False

    for i in range(max(1, len(fast) - 3), len(fast)):
        if fast[i] > slow[i] and fast[i - 1] <= slow[i - 1]:
            bullish_cross = True

        if fast[i] < slow[i] and fast[i - 1] >= slow[i - 1]:
            bearish_cross = True

    direction = None

    if uptrend and bullish_cross and 50 < rsi < 68:
        direction = "BUY"

    elif downtrend and bearish_cross and 32 < rsi < 50:
        direction = "SELL"

    if not direction:
        return None

    entry = current_price
    risk = atr * ATR_SL_MULTIPLIER

    if direction == "BUY":
        stop_loss = entry - risk
        tp1 = entry + atr * TP1_MULTIPLIER
        tp2 = entry + atr * TP2_MULTIPLIER

    else:
        stop_loss = entry + risk
        tp1 = entry - atr * TP1_MULTIPLIER
        tp2 = entry - atr * TP2_MULTIPLIER

    return {
        "direction": direction,
        "entry": entry,
        "sl": stop_loss,
        "tp1": tp1,
        "tp2": tp2,
        "epoch": m5_candles[-1]["epoch"],
        "atr": atr,
        "rsi": rsi,
        "adx": adx
    }


# =====================================================
# SIGNAL MESSAGE
# =====================================================

def make_signal_message(market, signal, signal_id):

    direction = signal["direction"]

    message = (
        "🚨 <b>FOREX + GOLD SIGNAL</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🔖 Signal ID: <b>#{signal_id}</b>\n"
        f"📊 Market: <b>{market}</b>\n"
        f"📈 Direction: <b>{direction}</b>\n"
        "⏱ Timeframe: <b>M5</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🎯 Entry: <code>{format_price(market, signal['entry'])}</code>\n"
        f"🛑 Stop Loss: <code>{format_price(market, signal['sl'])}</code>\n"
        f"🥇 TP1: <code>{format_price(market, signal['tp1'])}</code>\n"
        f"🥈 TP2: <code>{format_price(market, signal['tp2'])}</code>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "⚠️ Risk management zaroor use karein.\n"
        "📌 Demo testing recommended."
    )

    return message


# =====================================================
# RESULT TRACKING
# =====================================================

async def check_pending_trade(market, candles):

    trade = pending_trades.get(market)

    if not trade:
        return

    new_candles = [
        c for c in candles
        if c["epoch"] > trade["epoch"]
    ]

    if not new_candles:
        return

    for candle in new_candles:

        high = candle["high"]
        low = candle["low"]

        if trade["direction"] == "BUY":

            # Conservative rule: SL first if both hit in one candle.
            if low <= trade["sl"]:
                await send_to_channels(
                    f"❌ <b>STOP LOSS HIT</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )
                pending_trades.pop(market, None)
                return

            if not trade["tp1_hit"] and high >= trade["tp1"]:
                trade["tp1_hit"] = True

                await send_to_channels(
                    f"✅ <b>TP1 HIT</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )

            if high >= trade["tp2"]:
                await send_to_channels(
                    f"🏆 <b>TP2 HIT — WIN</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )
                pending_trades.pop(market, None)
                return

        else:

            if high >= trade["sl"]:
                await send_to_channels(
                    f"❌ <b>STOP LOSS HIT</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )
                pending_trades.pop(market, None)
                return

            if not trade["tp1_hit"] and low <= trade["tp1"]:
                trade["tp1_hit"] = True

                await send_to_channels(
                    f"✅ <b>TP1 HIT</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )

            if low <= trade["tp2"]:
                await send_to_channels(
                    f"🏆 <b>TP2 HIT — WIN</b>\n"
                    f"Market: <b>{market}</b>\n"
                    f"Signal: #{trade['id']}"
                )
                pending_trades.pop(market, None)
                return

        trade["epoch"] = candle["epoch"]


# =====================================================
# MAIN SCANNER
# =====================================================

async def run_bot():

    global signal_counter

    if not APP_ID:
        raise ValueError("DERIV_APP_ID is missing.")

    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN is missing.")

    if not PRIVATE_CHANNEL:
        raise ValueError("PRIVATE_CHANNEL is missing.")

    client = DerivClient()

    await client.connect()

    active = await client.get_active_symbols()
    selected_markets = find_market_symbols(active)

    if not selected_markets:
        raise RuntimeError(
            "None of the requested Forex/Gold symbols were found."
        )

    await send_to_channels(
        "🟢 <b>Forex + Gold Signal Bot Started</b>\n"
        "Markets: XAUUSD and 7 major Forex pairs.\n"
        "Timeframes: M15 trend + M5 entry.\n"
        "Mode: Signals only — no automatic trading."
    )

    while True:

        try:

            for market, symbol in selected_markets.items():

                try:

                    m5_raw = await client.get_candles(
                        symbol, M5_GRANULARITY
                    )

                    m15_raw = await client.get_candles(
                        symbol, M15_GRANULARITY
                    )

                    m5 = candle_values(m5_raw)
                    m15 = candle_values(m15_raw)

                    if len(m5) < 80 or len(m15) < 80:
                        logging.warning(
                            "%s: Not enough candle history.", market
                        )
                        continue

                    # Check existing signal outcome first.
                    await check_pending_trade(market, m5)

                    # One active signal per market.
                    if market in pending_trades:
                        continue

                    now = time.time()

                    if (
                        now - last_signal_time.get(market, 0)
                        < COOLDOWN_SECONDS
                    ):
                        continue

                    signal = analyze_market(market, m5, m15)

                    if not signal:
                        continue

                    signal_counter += 1

                    message = make_signal_message(
                        market, signal, signal_counter
                    )

                    await send_to_channels(message)

                    pending_trades[market] = {
                        "id": signal_counter,
                        "direction": signal["direction"],
                        "entry": signal["entry"],
                        "sl": signal["sl"],
                        "tp1": signal["tp1"],
                        "tp2": signal["tp2"],
                        "epoch": signal["epoch"],
                        "tp1_hit": False
                    }

                    last_signal_time[market] = now

                    logging.info(
                        "Signal sent: %s %s",
                        market,
                        signal["direction"]
                    )

                except Exception as market_error:
                    logging.error(
                        "%s scan error: %s",
                        market,
                        market_error
                    )

                await asyncio.sleep(1)

            await asyncio.sleep(SCAN_INTERVAL)

        except websockets.ConnectionClosed:
            logging.warning("Deriv connection closed. Reconnecting...")
            raise

        except Exception as error:
            logging.exception("Main scanner error: %s", error)
            await asyncio.sleep(15)


# =====================================================
# START / RECONNECT
# =====================================================

async def main():

    while True:

        try:
            await run_bot()

        except Exception as error:
            logging.exception("Bot stopped: %s", error)

            await asyncio.sleep(10)

            logging.info("Restarting bot...")


if __name__ == "__main__":
    asyncio.run(main())
