
import os
import asyncio
import socket
import aiohttp
import json
import time

APP_ID = os.getenv("DERIV_APP_ID", "").strip()

HOST = "ws.derivws.com"
WS_URL = f"wss://{HOST}/websockets/v3?app_id={APP_ID}"
HTTP_URL = f"https://{HOST}/websockets/v3?app_id={APP_ID}"

def log(*args):
    print(
        time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
        *args,
        flush=True
    )

async def test_dns():
    log("STEP 1: DNS TEST STARTED")

    try:
        loop = asyncio.get_running_loop()
        results = await loop.getaddrinfo(
            HOST,
            443,
            type=socket.SOCK_STREAM
        )

        addresses = sorted(set(item[4][0] for item in results))

        log("DNS_SUCCESS")
        log("DNS_ADDRESSES:", addresses)

    except Exception as exc:
        log("DNS_FAILED:", type(exc).__name__, repr(exc))

async def test_http(session):
    log("STEP 2: HTTPS TEST STARTED")

    try:
        async with session.get(
            HTTP_URL,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=25)
        ) as response:

            body = await response.text()

            log("HTTP_STATUS:", response.status)

            for key in (
                "Server",
                "CF-RAY",
                "CF-Cache-Status",
                "Content-Type",
                "Location",
                "Date",
                "Via"
            ):
                value = response.headers.get(key)
                if value:
                    log("HEADER", key, "=", value)

            log("HTTP_RESPONSE_BODY:", body[:2000])

    except Exception as exc:
        log("HTTP_TEST_FAILED:", type(exc).__name__, repr(exc))

async def test_websocket(session):
    log("STEP 3: WEBSOCKET TEST STARTED")

    try:
        async with session.ws_connect(
            WS_URL,
            heartbeat=20,
            receive_timeout=15,
            max_msg_size=1024 * 1024
        ) as ws:

            log("WEBSOCKET_CONNECTED")

            await ws.send_json({"ping": 1})

            message = await ws.receive(
                timeout=15
            )

            log("WEBSOCKET_MESSAGE_TYPE:", message.type)

            if message.type == aiohttp.WSMsgType.TEXT:
                log("WEBSOCKET_RESPONSE:", message.data[:1000])
            else:
                log("WEBSOCKET_RESPONSE_NOT_TEXT")

    except aiohttp.WSServerHandshakeError as exc:
        log("WEBSOCKET_HANDSHAKE_FAILED")
        log("WS_HTTP_STATUS:", exc.status)
        log("WS_HTTP_MESSAGE:", exc.message)

        for key in (
            "Server",
            "CF-RAY",
            "Content-Type",
            "Date",
            "Location",
            "Via"
        ):
            value = exc.headers.get(key)
            if value:
                log("WS_HEADER", key, "=", value)

    except Exception as exc:
        log(
            "WEBSOCKET_TEST_FAILED:",
            type(exc).__name__,
            repr(exc)
        )

async def main():
    log("DIAGNOSTIC_STARTING")

    if not APP_ID:
        log("ERROR: DERIV_APP_ID IS MISSING")
        return

    log("APP_ID_PRESENT:", "YES")
    log("APP_ID_LENGTH:", len(APP_ID))
    log("TARGET_HOST:", HOST)

    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(
        timeout=timeout,
        trust_env=False
    ) as session:

        await test_dns()
        await test_http(session)
        await test_websocket(session)

    log("DIAGNOSTIC_FINISHED")
    log("No Telegram messages or trades were sent.")

    # Keep Railway service alive so logs remain available.
    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log("DIAGNOSTIC_STOPPED")
