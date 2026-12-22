import os
import json
import time
import asyncio
from collections import defaultdict

import aiohttp

# ============================================================
# DERIV FOREX + GOLD SIGNAL BOT
# Market-data only: this bot sends signals; it does NOT place trades.
# Required Railway variables:
# DERIV_APP_ID, BOT_TOKEN, PRIVATE_CHANNEL, PUBLIC_CHANNEL
# ============================================================

APP_ID = os.getenv("DERIV_APP_ID", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()

# Deriv's standard WebSocket API endpoint for active_symbols/ticks_history.
DERIV_URL = (
    f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"
    if APP_ID else ""
)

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

HISTORY_COUNT = 200
M5_SECONDS = 300
M15_SECONDS = 900
SCAN_INTERVAL_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 25
RECONNECT_SECONDS = 10
COOLDOWN_SECONDS = 2700
MIN_ADX = 18.0

ATR_SL_MULTIPLIER = 1.5
ATR_TP1_MULTIPLIER = 1.2
ATR_TP2_MULTIPLIER = 2.0

request_id = 1000
last_signal_time = defaultdict(float)
last_signal_candle = {}
last_result_candle = {}
pending_signals = {}
available_markets = {}


# ------------------------- Telegram -------------------------

async def telegram_send(session, channel, message):
    if not BOT_TOKEN:
        print("TELEGRAM_ERROR: BOT_TOKEN is missing.")
        return False
    if not channel:
        print("TELEGRAM_NOTICE: channel ID is empty; message skipped.")
        return False

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    try:
        async with session.post(
            url,
            json={
                "chat_id": channel,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=aiohttp.ClientTimeout(total=20),
        ) as response:
            body = await response.text()
            if response.status != 200:
                print("TELEGRAM_ERROR:", response.status, body[:500])
                return False
            try:
                data = json.loads(body)
            except json.JSONDecodeError:
                print("TELEGRAM_ERROR: Invalid response:", body[:300])
                return False
            if not data.get("ok"):
                print("TELEGRAM_ERROR:", body[:500])
                return False
            print("TELEGRAM_SENT:", channel)
            return True
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        print("TELEGRAM_CONNECTION_ERROR:", repr(exc))
        return False


async def send_signal(session, symbol, direction, entry, sl, tp1, tp2):
    market = MARKETS.get(symbol, symbol)
    message = (
        "🚨 GOLD + FOREX SIGNAL\n\n"
        f"Market: {market}\n"
        f"Direction: {direction}\n"
        "Timeframe: M5\n"
        f"Entry: {format_price(symbol, entry)}\n"
        f"Stop Loss: {format_price(symbol, sl)}\n"
        f"Take Profit 1: {format_price(symbol, tp1)}\n"
        f"Take Profit 2: {format_price(symbol, tp2)}\n\n"
        "Signal only — manage risk carefully."
    )
    await telegram_send(session, PRIVATE_CHANNEL, message)


async def send_result(session, symbol, direction, result, price):
    market = MARKETS.get(symbol, symbol)
    message = (
        "📊 TRADE RESULT\n\n"
        f"Market: {market}\n"
        f"Direction: {direction}\n"
        f"Result: {result}\n"
        f"Price: {format_price(symbol, price)}\n"
        "Timeframe: M5"
    )
    await telegram_send(session, PRIVATE_CHANNEL, message)
    await telegram_send(session, PUBLIC_CHANNEL, message)


# --------------------- WebSocket requests ------------------

async def deriv_request(ws, payload):
    """One request at a time; never write to a closed transport."""
    global request_id

    if ws.closed:
        raise ConnectionError("Deriv WebSocket is already closed.")

    request_id += 1
    this_id = request_id
    outgoing = dict(payload)
    outgoing["req_id"] = this_id

    try:
        await ws.send_json(outgoing)
    except (aiohttp.ClientError, RuntimeError, ConnectionError) as exc:
        raise ConnectionError(f"WebSocket send failed: {exc}") from exc

    deadline = time.monotonic() + REQUEST_TIMEOUT_SECONDS
    while True:
        if ws.closed:
            raise ConnectionError("Deriv closed the WebSocket while waiting.")

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"Deriv request timed out (req_id={this_id})."
            )

        try:
            message = await asyncio.wait_for(ws.receive(), timeout=remaining)
        except asyncio.TimeoutError as exc:
            raise TimeoutError(
                f"Deriv response timeout (req_id={this_id})."
            ) from exc

        if message.type == aiohttp.WSMsgType.TEXT:
            try:
                data = json.loads(message.data)
            except json.JSONDecodeError:
                continue

            # Ignore unrelated messages, but never lose the response we need.
            if data.get("req_id") != this_id:
                if data.get("error"):
                    print("DERIV_ASYNC_NOTICE:", data["error"])
                continue

            if data.get("error"):
                err = data["error"]
                raise RuntimeError(
                    f"Deriv API error {err.get('code', '')}: "
                    f"{err.get('message', 'Unknown error')}"
                )
            return data

        if message.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.CLOSE,
            aiohttp.WSMsgType.ERROR,
        ):
            raise ConnectionError(
                f"Deriv WebSocket closed: {message.type}"
            )

        # PING/PONG and other control messages are handled by aiohttp.


# ----------------------- Market discovery ------------------

async def load_markets(ws):
    response = await deriv_request(ws, {"active_symbols": "brief"})
    rows = response.get("active_symbols", [])
    found = {}

    for row in rows:
        if not isinstance(row, dict):
            continue
        symbol = row.get("symbol") or row.get("underlying_symbol")
        if symbol in MARKETS:
            found[symbol] = MARKETS[symbol]

    print("ACTIVE_MARKETS_FOUND:", json.dumps(found, sort_keys=True))
    missing = [name for name in MARKETS if name not in found]
    if missing:
        print("MARKETS_NOT_IN_THIS_FEED:", ",".join(missing))

    if not found:
        raise RuntimeError(
            "None of the configured frx symbols appeared in active_symbols. "
            "Check the symbols offered by this Deriv feed/account."
        )
    return found


# ------------------------- Candles --------------------------

async def get_candles(ws, symbol, granularity):
    response = await deriv_request(
        ws,
        {
            "ticks_history": symbol,
            "count": HISTORY_COUNT,
            "end": "latest",
            "style": "candles",
            "granularity": granularity,
        },
    )

    raw = response.get("candles", [])
    candles = []
    for item in raw:
        try:
            candles.append({
                "epoch": int(item["epoch"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"]),
            })
        except (KeyError, TypeError, ValueError):
            continue

    candles.sort(key=lambda candle: candle["epoch"])

    # Latest candle may still be forming; use completed candles only.
    if len(candles) >= 2:
        candles = candles[:-1]
    return candles


# -------------------- Technical indicators -----------------

def ema(values, period):
    if len(values) < period:
        return []
    multiplier = 2.0 / (period + 1.0)
    result = [sum(values[:period]) / period]
    for value in values[period:]:
        result.append(
            result[-1] + multiplier * (value - result[-1])
        )
    return result


def calculate_rsi(values, period=14):
    if len(values) < period + 1:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for index in range(period, len(changes)):
        avg_gain = ((avg_gain * (period - 1)) + gains[index]) / period
        avg_loss = ((avg_loss * (period - 1)) + losses[index]) / period

    if avg_loss == 0:
        return 100.0
    relative_strength = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + relative_strength))


def true_ranges(candles):
    values = []
    for index in range(1, len(candles)):
        current = candles[index]
        previous = candles[index - 1]
        values.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))
    return values


def calculate_atr(candles, period=14):
    ranges = true_ranges(candles)
    if len(ranges) < period:
        return None
    value = sum(ranges[:period]) / period
    for item in ranges[period:]:
        value = ((value * (period - 1)) + item) / period
    return value


def calculate_adx(candles, period=14):
    if len(candles) < (period * 2 + 2):
        return None

    trs, plus_dm_values, minus_dm_values = [], [], []
    for index in range(1, len(candles)):
        current = candles[index]
        previous = candles[index - 1]
        up_move = current["high"] - previous["high"]
        down_move = previous["low"] - current["low"]

        plus_dm_values.append(
            up_move if up_move > down_move and up_move > 0 else 0.0
        )
        minus_dm_values.append(
            down_move if down_move > up_move and down_move > 0 else 0.0
        )
        trs.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))

    smoothed_tr = sum(trs[:period])
    smoothed_plus = sum(plus_dm_values[:period])
    smoothed_minus = sum(minus_dm_values[:period])
    dx_values = []

    for index in range(period, len(trs)):
        if index > period:
            smoothed_tr += trs[index] - (smoothed_tr / period)
            smoothed_plus += (
                plus_dm_values[index] - (smoothed_plus / period)
            )
            smoothed_minus += (
                minus_dm_values[index] - (smoothed_minus / period)
            )

        if smoothed_tr <= 0:
            continue

        plus_di = 100.0 * smoothed_plus / smoothed_tr
        minus_di = 100.0 * smoothed_minus / smoothed_tr
        total = plus_di + minus_di
        dx_values.append(
            100.0 * abs(plus_di - minus_di) / total if total else 0.0
        )

    if len(dx_values) < period:
        return None

    adx_value = sum(dx_values[:period]) / period
    for dx in dx_values[period:]:
        adx_value = ((adx_value * (period - 1)) + dx) / period
    return adx_value


def format_price(symbol, price):
    if "JPY" in symbol:
        return f"{price:.3f}"
    if "XAU" in symbol:
        return f"{price:.2f}"
    return f"{price:.5f}"


# ------------------------ Signal logic ---------------------

def analyze_market(m5, m15):
    if len(m5) < 60 or len(m15) < 60:
        return None

    closes_5 = [candle["close"] for candle in m5]
    closes_15 = [candle["close"] for candle in m15]

    fast_15 = ema(closes_15, 20)
    slow_15 = ema(closes_15, 50)
    fast_5 = ema(closes_5, 9)
    slow_5 = ema(closes_5, 21)

    if not all((fast_15, slow_15, fast_5, slow_5)):
        return None

    rsi = calculate_rsi(closes_5)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)
    if rsi is None or atr is None or adx is None:
        return None
    if atr <= 0 or adx < MIN_ADX:
        return None

    current = m5[-1]
    bullish_cross = (
        fast_5[-2] <= slow_5[-2] and fast_5[-1] > slow_5[-1]
    )
    bearish_cross = (
        fast_5[-2] >= slow_5[-2] and fast_5[-1] < slow_5[-1]
    )
    uptrend = fast_15[-1] > slow_15[-1]
    downtrend = fast_15[-1] < slow_15[-1]

    direction = None
    if (
        uptrend and bullish_cross and 52 <= rsi <= 68
        and current["close"] > current["open"]
    ):
        direction = "BUY"
    elif (
        downtrend and bearish_cross and 32 <= rsi <= 48
        and current["close"] < current["open"]
    ):
        direction = "SELL"

    if direction is None:
        return None

    entry = current["close"]
    if direction == "BUY":
        stop = entry - atr * ATR_SL_MULTIPLIER
        target_1 = entry + atr * ATR_TP1_MULTIPLIER
        target_2 = entry + atr * ATR_TP2_MULTIPLIER
    else:
        stop = entry + atr * ATR_SL_MULTIPLIER
        target_1 = entry - atr * ATR_TP1_MULTIPLIER
        target_2 = entry - atr * ATR_TP2_MULTIPLIER

    return {
        "direction": direction,
        "entry": entry,
        "sl": stop,
        "tp1": target_1,
        "tp2": target_2,
        "epoch": current["epoch"],
    }


# ---------------------- Result tracking --------------------

async def check_trade_result(session, symbol, candle):
    trade = pending_signals.get(symbol)
    if not trade or candle["epoch"] <= trade["signal_epoch"]:
        return

    # Do not evaluate the same completed M5 candle repeatedly.
    if last_result_candle.get(symbol) == candle["epoch"]:
        return
    last_result_candle[symbol] = candle["epoch"]

    if trade["direction"] == "BUY":
        stop_hit = candle["low"] <= trade["sl"]
        tp1_hit = candle["high"] >= trade["tp1"]
        tp2_hit = candle["high"] >= trade["tp2"]
    else:
        stop_hit = candle["high"] >= trade["sl"]
        tp1_hit = candle["low"] <= trade["tp1"]
        tp2_hit = candle["low"] <= trade["tp2"]

    # Conservative assumption: if stop and target occur in one candle,
    # count the stop first because candle data does not show tick order.
    if stop_hit:
        await send_result(
            session, symbol, trade["direction"],
            "❌ STOP LOSS HIT", trade["sl"]
        )
        pending_signals.pop(symbol, None)
        return

    if tp2_hit:
        await send_result(
            session, symbol, trade["direction"],
            "🏆 TP2 HIT", trade["tp2"]
        )
        pending_signals.pop(symbol, None)
        return

    if tp1_hit and not trade["tp1_reported"]:
        trade["tp1_reported"] = True
        await send_result(
            session, symbol, trade["direction"],
            "✅ TP1 HIT — trade still tracked to TP2 or SL",
            trade["tp1"]
        )


# -------------------------- Scanning -----------------------

async def scan_one_market(ws, session, symbol):
    # Connection errors intentionally propagate to the main loop.
    # Never continue scanning on a dead WebSocket.
    m5 = await get_candles(ws, symbol, M5_SECONDS)
    m15 = await get_candles(ws, symbol, M15_SECONDS)

    if len(m5) < 60 or len(m15) < 60:
        print("INSUFFICIENT_CANDLES:", symbol, len(m5), len(m15))
        return

    await check_trade_result(session, symbol, m5[-1])

    if symbol in pending_signals:
        return

    now = time.time()
    if now - last_signal_time[symbol] < COOLDOWN_SECONDS:
        return

    signal = analyze_market(m5, m15)
    if not signal:
        print("NO_SETUP:", symbol)
        return

    if last_signal_candle.get(symbol) == signal["epoch"]:
        return

    pending_signals[symbol] = {
        "direction": signal["direction"],
        "sl": signal["sl"],
        "tp1": signal["tp1"],
        "tp2": signal["tp2"],
        "tp1_reported": False,
        "signal_epoch": signal["epoch"],
    }
    last_signal_time[symbol] = now
    last_signal_candle[symbol] = signal["epoch"]

    await send_signal(
        session,
        symbol,
        signal["direction"],
        signal["entry"],
        signal["sl"],
        signal["tp1"],
        signal["tp2"],
    )

    print(
        "SIGNAL_CREATED:",
        symbol,
        signal["direction"],
        "ENTRY", format_price(symbol, signal["entry"]),
        "SL", format_price(symbol, signal["sl"]),
        "TP1", format_price(symbol, signal["tp1"]),
        "TP2", format_price(symbol, signal["tp2"]),
        "CANDLE", signal["epoch"],
    )


# ---------------------- Connection lifecycle ----------------

async def run_connected_session(session):
    async with session.ws_connect(
        DERIV_URL,
        heartbeat=25,
        autoping=True,
        receive_timeout=90,
        max_msg_size=2 * 1024 * 1024,
    ) as ws:
        print("DERIV_CONNECTED: WebSocket handshake successful.")
        markets = await load_markets(ws)

        while True:
            for symbol in list(markets.keys()):
                await scan_one_market(ws, session, symbol)
                await asyncio.sleep(0.4)

            # Explicit ping keeps the API session active and confirms
            # the connection is still writable before the next scan.
            await deriv_request(ws, {"ping": 1})
            print(
                "SCAN_CYCLE_COMPLETE:",
                time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
            )
            await asyncio.sleep(SCAN_INTERVAL_SECONDS)


async def run_bot():
    missing = []
    if not APP_ID:
        missing.append("DERIV_APP_ID")
    if not BOT_TOKEN:
        missing.append("BOT_TOKEN")
    if not PRIVATE_CHANNEL:
        missing.append("PRIVATE_CHANNEL")

    if missing:
        raise RuntimeError(
            "Missing Railway environment variable(s): " + ", ".join(missing)
        )

    print("BOT_STARTING: Gold + seven major Forex pairs.")
    print("SIGNALS_CHANNEL: PRIVATE_CHANNEL")
    print("RESULTS_CHANNELS: PRIVATE_CHANNEL and PUBLIC_CHANNEL")
    print("TRADING_MODE: signal-only; no orders are placed.")

    connector = aiohttp.TCPConnector(keepalive_timeout=30, enable_cleanup_closed=True)
    async with aiohttp.ClientSession(connector=connector) as session:
        while True:
            try:
                await run_connected_session(session)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # A broken/closing socket exits the entire session.
                # A fresh WebSocket is created before another scan starts.
                print("DERIV_SESSION_ERROR:", repr(exc))
                print(f"RECONNECTING_IN_SECONDS: {RECONNECT_SECONDS}")
                await asyncio.sleep(RECONNECT_SECONDS)


if __name__ == "__main__":
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        print("BOT_STOPPED_BY_USER")
