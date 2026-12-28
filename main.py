
import os
import json
import time
import asyncio
import socket
from collections import defaultdict

import aiohttp

# ============================================================
# GOLD + 7 FOREX SIGNAL BOT
# M5 ENTRY + M15 TREND
# DYNAMIC SL + TP1 (1R) + TP2 (2R)
# SIGNAL ONLY - NO AUTOMATIC TRADING
# ============================================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
PRIVATE_CHANNEL = os.getenv("PRIVATE_CHANNEL", "").strip()
PUBLIC_CHANNEL = os.getenv("PUBLIC_CHANNEL", "").strip()
DERIV_APP_ID = os.getenv("DERIV_APP_ID", "").strip()

DERIV_HOST = "ws.derivws.com"
DERIV_URL = (
    f"wss://{DERIV_HOST}/websockets/v3"
    f"?app_id={DERIV_APP_ID}"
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

HISTORY_COUNT = 500

M5 = 300
M15 = 900

SCAN_INTERVAL = 60
RECONNECT_SECONDS = 20
REQUEST_TIMEOUT = 30

COOLDOWN_SECONDS = 1800
MIN_ADX = 16.0

ATR_PERIOD = 14
SWING_LOOKBACK = 10

MIN_SL_ATR = 0.8
MAX_SL_ATR = 2.5
SL_BUFFER_ATR = 0.15

TP1_R = 1.0
TP2_R = 2.0

MAX_TRADE_CANDLES = 48

MAX_M5_DATA_AGE = 900
MAX_M15_DATA_AGE = 2700

request_id = 1000

last_signal_time = defaultdict(float)
last_signal_candle = {}
pending_signals = {}


# ============================================================
# LOGGING
# ============================================================

def log(*args):
    print(
        time.strftime(
            "%Y-%m-%d %H:%M:%S UTC",
            time.gmtime()
        ),
        *args,
        flush=True
    )


def format_price(symbol, price):

    if "JPY" in symbol:
        return f"{price:.3f}"

    if "XAU" in symbol:
        return f"{price:.2f}"

    return f"{price:.5f}"


# ============================================================
# TELEGRAM
# ============================================================

async def telegram_send(session, channel, message):

    if not BOT_TOKEN or not channel:
        log("TELEGRAM_CONFIGURATION_ERROR")
        return False

    url = (
        f"https://api.telegram.org/"
        f"bot{BOT_TOKEN}/sendMessage"
    )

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

            body = await response.text()

            if response.status != 200:
                log(
                    "TELEGRAM_HTTP_ERROR:",
                    response.status,
                    body[:300]
                )
                return False

            data = json.loads(body)

            if not data.get("ok"):
                log("TELEGRAM_API_ERROR:", body[:300])
                return False

            log("TELEGRAM_SENT:", channel)
            return True

    except Exception as exc:

        log("TELEGRAM_ERROR:", repr(exc))
        return False


async def send_signal(session, symbol, trade):

    market = MARKETS[symbol]

    message = (
        "🚨 GOLD + FOREX SIGNAL\n\n"
        f"Market: {market}\n"
        f"Direction: {trade['direction']}\n"
        "Timeframe: M5\n\n"
        f"Entry: {format_price(symbol, trade['entry'])}\n\n"
        f"Stop Loss: {format_price(symbol, trade['sl'])}\n"
        f"SL Distance: {format_price(symbol, trade['risk_distance'])}\n\n"
        f"TP1: {format_price(symbol, trade['tp1'])}\n"
        f"TP2: {format_price(symbol, trade['tp2'])}\n\n"
        "Targets: TP1 = 1R | TP2 = 2R\n\n"
        "Signal only. No automatic orders."
    )

    return await telegram_send(
        session,
        PRIVATE_CHANNEL,
        message
    )


async def send_result(session, symbol, message):

    text = (
        "📊 TRADE RESULT\n\n"
        f"Market: {MARKETS[symbol]}\n"
        f"{message}\n"
        "Timeframe: M5"
    )

    await telegram_send(
        session,
        PRIVATE_CHANNEL,
        text
    )

    if PUBLIC_CHANNEL:

        await telegram_send(
            session,
            PUBLIC_CHANNEL,
            text
        )


# ============================================================
# DERIV WEBSOCKET
# ============================================================

async def deriv_request(ws, payload):

    global request_id

    if ws.closed:
        raise ConnectionError(
            "Deriv WebSocket closed"
        )

    request_id += 1
    rid = request_id

    outgoing = dict(payload)
    outgoing["req_id"] = rid

    await ws.send_json(outgoing)

    deadline = (
        time.monotonic() + REQUEST_TIMEOUT
    )

    while True:

        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                f"Deriv request timeout; req_id={rid}"
            )

        message = await asyncio.wait_for(
            ws.receive(),
            timeout=remaining
        )

        if message.type == aiohttp.WSMsgType.TEXT:

            data = json.loads(message.data)

            if data.get("req_id") != rid:

                if data.get("error"):
                    log(
                        "DERIV_ASYNC_NOTICE:",
                        data["error"]
                    )

                continue

            if data.get("error"):

                err = data["error"]

                raise RuntimeError(
                    f"DERIV_API_ERROR: {err}"
                )

            return data

        if message.type in (
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.ERROR
        ):

            raise ConnectionError(
                "Deriv connection lost"
            )


# ============================================================
# MARKET DISCOVERY
# ============================================================

async def load_markets(ws):

    response = await deriv_request(
        ws,
        {"active_symbols": "brief"}
    )

    rows = response.get(
        "active_symbols",
        []
    )

    available = {}

    if isinstance(rows, list):

        for row in rows:

            if isinstance(row, dict):

                symbol = str(
                    row.get("symbol", "")
                ).strip()

                if symbol:
                    available[symbol.lower()] = symbol

    found = {}

    for configured, display_name in MARKETS.items():

        actual = available.get(
            configured.lower()
        )

        if actual:
            found[actual] = display_name

    log(
        "ACTIVE_MARKETS_FOUND:",
        json.dumps(found)
    )

    missing = [
        name for name in MARKETS
        if name.lower() not in available
    ]

    if missing:

        log(
            "MARKETS_NOT_AVAILABLE:",
            ",".join(missing)
        )

    if not found:

        sample = [
            row.get("symbol")
            for row in rows[:20]
            if isinstance(row, dict)
        ] if isinstance(rows, list) else []

        log(
            "DERIV_AVAILABLE_SYMBOL_SAMPLE:",
            sample
        )

        raise RuntimeError(
            "No configured markets found in active_symbols. "
            "Verify Deriv App ID and market availability."
        )

    return found


# ============================================================
# CANDLE DATA
# ============================================================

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

    raw = response.get("candles", [])

    candles = []

    for item in raw:

        try:

            candles.append({
                "epoch": int(item["epoch"]),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"])
            })

        except (KeyError, TypeError, ValueError):
            continue

    candles.sort(
        key=lambda x: x["epoch"]
    )

    # Ignore currently forming candle.

    if len(candles) >= 2:
        candles = candles[:-1]

    return candles


# ============================================================
# EMA
# ============================================================

def ema(values, period):

    if len(values) < period:
        return []

    multiplier = 2 / (period + 1)

    result = [
        sum(values[:period]) / period
    ]

    for value in values[period:]:

        result.append(
            result[-1] +
            multiplier * (value - result[-1])
        )

    return result


# ============================================================
# RSI
# ============================================================

def calculate_rsi(values, period=14):

    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [
        max(x, 0) for x in changes
    ]

    losses = [
        max(-x, 0) for x in changes
    ]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(changes)):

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


# ============================================================
# ATR
# ============================================================

def calculate_atr(candles, period=ATR_PERIOD):

    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        ranges.append(max(
            current["high"] - current["low"],
            abs(
                current["high"] -
                previous["close"]
            ),
            abs(
                current["low"] -
                previous["close"]
            )
        ))

    atr = sum(ranges[:period]) / period

    for value in ranges[period:]:

        atr = (
            atr * (period - 1) + value
        ) / period

    return atr


# ============================================================
# ADX
# ============================================================

def calculate_adx(candles, period=14):

    if len(candles) < period * 2 + 2:
        return None

    trs = []
    plus_dm = []
    minus_dm = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i - 1]

        up = (
            current["high"] -
            previous["high"]
        )

        down = (
            previous["low"] -
            current["low"]
        )

        plus_dm.append(
            up if up > down and up > 0 else 0
        )

        minus_dm.append(
            down if down > up and down > 0 else 0
        )

        trs.append(max(
            current["high"] - current["low"],
            abs(
                current["high"] -
                previous["close"]
            ),
            abs(
                current["low"] -
                previous["close"]
            )
        ))

    sm_tr = sum(trs[:period])
    sm_plus = sum(plus_dm[:period])
    sm_minus = sum(minus_dm[:period])

    dx_values = []

    for i in range(period, len(trs)):

        if i > period:

            sm_tr += (
                trs[i] - sm_tr / period
            )

            sm_plus += (
                plus_dm[i] - sm_plus / period
            )

            sm_minus += (
                minus_dm[i] - sm_minus / period
            )

        if sm_tr <= 0:
            continue

        pdi = 100 * sm_plus / sm_tr
        mdi = 100 * sm_minus / sm_tr

        total = pdi + mdi

        dx = (
            100 * abs(pdi - mdi) / total
            if total else 0
        )

        dx_values.append(dx)

    if len(dx_values) < period:
        return None

    adx_value = (
        sum(dx_values[:period]) / period
    )

    for value in dx_values[period:]:

        adx_value = (
            adx_value * (period - 1) + value
        ) / period

    return adx_value


# ============================================================
# DYNAMIC STOP LOSS + TP1 + TP2
# ============================================================

def calculate_trade_levels(
    direction,
    entry,
    candles,
    atr
):

    recent = candles[-SWING_LOOKBACK:]

    if direction == "BUY":

        swing = min(
            c["low"] for c in recent
        )

        sl = swing - atr * SL_BUFFER_ATR

        risk = entry - sl

    else:

        swing = max(
            c["high"] for c in recent
        )

        sl = swing + atr * SL_BUFFER_ATR

        risk = sl - entry

    minimum = atr * MIN_SL_ATR
    maximum = atr * MAX_SL_ATR

    if risk <= 0:
        return None

    if risk < minimum:

        risk = minimum

        sl = (
            entry - risk
            if direction == "BUY"
            else entry + risk
        )

    if risk > maximum:
        return None

    if direction == "BUY":

        tp1 = entry + risk * TP1_R
        tp2 = entry + risk * TP2_R

    else:

        tp1 = entry - risk * TP1_R
        tp2 = entry - risk * TP2_R

    return {
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "risk_distance": risk
    }


# ============================================================
# STRATEGY: M15 TREND + M5 ENTRY
# ============================================================

def analyze_market(m5, m15):

    if len(m5) < 100 or len(m15) < 60:
        return None

    closes5 = [
        c["close"] for c in m5
    ]

    closes15 = [
        c["close"] for c in m15
    ]

    fast15 = ema(closes15, 20)
    slow15 = ema(closes15, 50)

    fast5 = ema(closes5, 9)
    slow5 = ema(closes5, 21)

    if not all((
        fast15,
        slow15,
        fast5,
        slow5
    )):
        return None

    rsi = calculate_rsi(closes5)
    atr = calculate_atr(m5)
    adx = calculate_adx(m5)

    if (
        rsi is None
        or atr is None
        or adx is None
        or atr <= 0
        or adx < MIN_ADX
    ):
        return None

    current = m5[-1]

    bullish_cross = (
        fast5[-2] <= slow5[-2]
        and fast5[-1] > slow5[-1]
    )

    bearish_cross = (
        fast5[-2] >= slow5[-2]
        and fast5[-1] < slow5[-1]
    )

    uptrend = fast15[-1] > slow15[-1]
    downtrend = fast15[-1] < slow15[-1]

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

    levels = calculate_trade_levels(
        direction,
        current["close"],
        m5,
        atr
    )

    if not levels:
        return None

    return {
        **levels,
        "direction": direction,
        "epoch": current["epoch"],
        "atr": atr,
        "adx": adx,
        "rsi": rsi
    }


# ============================================================
# RESULT TRACKING
# ============================================================

async def check_trade_result(
    session,
    symbol,
    candle
):

    trade = pending_signals.get(symbol)

    if not trade:
        return

    if candle["epoch"] <= trade["signal_epoch"]:
        return

    if trade.get("last_checked") == candle["epoch"]:
        return

    trade["last_checked"] = candle["epoch"]

    direction = trade["direction"]

    if direction == "BUY":

        sl_hit = candle["low"] <= trade["sl"]

        tp1_hit = candle["high"] >= trade["tp1"]

        tp2_hit = candle["high"] >= trade["tp2"]

    else:

        sl_hit = candle["high"] >= trade["sl"]

        tp1_hit = candle["low"] <= trade["tp1"]

        tp2_hit = candle["low"] <= trade["tp2"]

    # Conservative rule:
    # If SL and target touch in same candle,
    # count SL first.

    if sl_hit:

        result = (
            "❌ STOP LOSS HIT"
            if not trade["tp1_done"]
            else "⚠️ SL HIT AFTER TP1"
        )

        await send_result(
            session,
            symbol,
            result + "\n" +
            f"SL: {format_price(symbol, trade['sl'])}"
        )

        pending_signals.pop(symbol, None)
        return

    if tp1_hit and not trade["tp1_done"]:

        trade["tp1_done"] = True

        await send_result(
            session,
            symbol,
            "✅ TP1 HIT — 1R\n"
            f"Target: {format_price(symbol, trade['tp1'])}\n"
            "TP2 monitoring continues."
        )

    if tp2_hit:

        await send_result(
            session,
            symbol,
            "🏆 TP2 HIT — 2R\n" +
            f"Target: {format_price(symbol, trade['tp2'])}"
        )

        pending_signals.pop(symbol, None)
        return

    elapsed = (
        candle["epoch"] -
        trade["signal_epoch"]
    ) // M5

    if elapsed >= MAX_TRADE_CANDLES:

        await send_result(
            session,
            symbol,
            "⌛ TIME EXIT\n" +
            f"Current price: {format_price(symbol, candle['close'])}"
        )

        pending_signals.pop(symbol, None)


# ============================================================
# SCAN MARKET
# ============================================================

async def scan_one_market(
    ws,
    session,
    symbol
):

    m5 = await get_candles(
        ws,
        symbol,
        M5
    )

    m15 = await get_candles(
        ws,
        symbol,
        M15
    )

    log(
        "CANDLE_COUNTS:",
        symbol,
        "M5", len(m5),
        "M15", len(m15)
    )

    if len(m5) < 100 or len(m15) < 60:

        log("INSUFFICIENT_CANDLES:", symbol)
        return

    now = int(time.time())

    if (
        now - m5[-1]["epoch"] > MAX_M5_DATA_AGE
        or
        now - m15[-1]["epoch"] > MAX_M15_DATA_AGE
    ):

        log("STALE_MARKET_DATA:", symbol)
        return

    await check_trade_result(
        session,
        symbol,
        m5[-1]
    )

    if symbol in pending_signals:
        return

    if (
        time.time() -
        last_signal_time[symbol]
        < COOLDOWN_SECONDS
    ):
        return

    signal = analyze_market(
        m5,
        m15
    )

    if not signal:

        log("NO_SETUP:", symbol)
        return

    if (
        last_signal_candle.get(symbol)
        == signal["epoch"]
    ):
        return

    trade = {
        **signal,
        "signal_epoch": signal["epoch"],
        "tp1_done": False,
        "last_checked": None
    }

    sent = await send_signal(
        session,
        symbol,
        trade
    )

    if not sent:

        log("SIGNAL_NOT_SENT:", symbol)
        return

    pending_signals[symbol] = trade

    last_signal_time[symbol] = time.time()

    last_signal_candle[symbol] = signal["epoch"]

    log(
        "SIGNAL_CREATED:",
        symbol,
        signal["direction"],
        "ENTRY",
        format_price(symbol, signal["entry"]),
        "SL",
        format_price(symbol, signal["sl"]),
        "TP1",
        format_price(symbol, signal["tp1"]),
        "TP2",
        format_price(symbol, signal["tp2"]),
        "ADX",
        round(signal["adx"], 2),
        "RSI",
        round(signal["rsi"], 2)
    )


# ============================================================
# CONNECTION SESSION
# ============================================================

async def run_connected_session(session):

    log(
        "DERIV_CONNECTING:",
        DERIV_URL.replace(
            DERIV_APP_ID,
            "[APP_ID]"
        )
    )

    async with session.ws_connect(
        DERIV_URL,
        heartbeat=25,
        autoping=True,
        receive_timeout=90,
        max_msg_size=2 * 1024 * 1024
    ) as ws:

        log("DERIV_CONNECTED")

        await deriv_request(
            ws,
            {"ping": 1}
        )

        log("DERIV_PING_OK")

        markets = await load_markets(ws)

        log(
            "SCANNING_MARKETS:",
            ",".join(markets.values())
        )

        while True:

            for symbol in list(markets.keys()):

                try:

                    await scan_one_market(
                        ws,
                        session,
                        symbol
                    )

                except Exception as exc:

                    log(
                        "MARKET_SCAN_ERROR:",
                        symbol,
                        type(exc).__name__,
                        repr(exc)
                    )

                    if ws.closed:
                        raise

                await asyncio.sleep(0.5)

            await deriv_request(
                ws,
                {"ping": 1}
            )

            log(
                "SCAN_CYCLE_COMPLETE:",
                time.strftime(
                    "%Y-%m-%d %H:%M:%S UTC",
                    time.gmtime()
                )
            )

            await asyncio.sleep(SCAN_INTERVAL)


# ============================================================
# MAIN
# ============================================================

async def run_bot():

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN missing")

    if not PRIVATE_CHANNEL:
        raise RuntimeError("PRIVATE_CHANNEL missing")

    if (
        not DERIV_APP_ID
        or not DERIV_APP_ID.isdigit()
    ):

        raise RuntimeError(
            "DERIV_APP_ID missing or invalid: "
            "enter your numeric Deriv App ID in Railway Variables"
        )

    log("GOLD + SEVEN FOREX BOT STARTING")
    log("TRADING_MODE: SIGNAL ONLY")
    log("WEBSOCKET: Deriv public market-data v3")
    log("TIMEFRAMES: M5 ENTRY + M15 TREND")
    log("STOP_LOSS: DYNAMIC SWING + ATR")
    log("TP1: 1R | TP2: 2R")
    log("MIN_SL_ATR:", MIN_SL_ATR)
    log("MAX_SL_ATR:", MAX_SL_ATR)
    log("MIN_ADX:", MIN_ADX)
    log("MARKETS:", list(MARKETS.values()))
    log("TELEGRAM_PRIVATE_CHANNEL: CONFIGURED")
    log("TELEGRAM_PUBLIC_RESULTS:", bool(PUBLIC_CHANNEL))
    log(
        "NOTICE: Open trades reset after restart; "
        "result tracking is in-memory"
    )

    try:

        loop = asyncio.get_running_loop()

        records = await loop.getaddrinfo(
            DERIV_HOST,
            443,
            type=socket.SOCK_STREAM
        )

        log(
            "DERIV_DNS_OK:",
            sorted({
                x[4][0] for x in records
            })
        )

    except Exception as exc:

        log(
            "DERIV_DNS_WARNING:",
            repr(exc)
        )

    connector = aiohttp.TCPConnector(
        keepalive_timeout=30,
        enable_cleanup_closed=True
    )

    timeout = aiohttp.ClientTimeout(
        total=60
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        trust_env=False
    ) as session:

        telegram_ok = await telegram_send(
            session,
            PRIVATE_CHANNEL,
            "🤖 Gold + Forex Signal Bot connected.\n"
            "Dynamic SL | TP1 1R | TP2 2R\n"
            "Signal-only mode."
        )

        log(
            "TELEGRAM_TEST:",
            telegram_ok
        )

        if not telegram_ok:

            raise RuntimeError(
                "Telegram startup test failed; "
                "check BOT_TOKEN and PRIVATE_CHANNEL"
            )

        while True:

            try:

                await run_connected_session(
                    session
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:

                log(
                    "DERIV_SESSION_ERROR:",
                    type(exc).__name__,
                    repr(exc)
                )

                log(
                    "RECONNECTING_IN_SECONDS:",
                    RECONNECT_SECONDS
                )

                await asyncio.sleep(
                    RECONNECT_SECONDS
                )


if __name__ == "__main__":

    try:

        asyncio.run(run_bot())

    except KeyboardInterrupt:

        log("BOT_STOPPED")
