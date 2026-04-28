#!/usr/bin/env python3

import asyncio
import aiohttp
import json
import os
import signal
import time
from collections import defaultdict, deque
from typing import Deque, Dict, List, Optional


WS_URL = os.getenv(
    "BINANCE_LIQ_WS_URL",
    "wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/ethusdt@markPrice@1s/!forceOrder@arr",
)

LIQ_EVENTS_FILE = os.getenv("LIQ_EVENTS_FILE", "liquidations.jsonl")
LIQ_STATE_FILE = os.getenv("LIQ_STATE_FILE", "liquidation_state.json")
LIQ_STATE_TMP_FILE = LIQ_STATE_FILE + ".tmp"

ROLLING_WINDOW_SECONDS = int(os.getenv("ROLLING_WINDOW_SECONDS", "300"))
WRITE_STATE_EVERY_SECONDS = float(os.getenv("WRITE_STATE_EVERY_SECONDS", "1.0"))
HEALTH_PRINT_SECONDS = float(os.getenv("HEALTH_PRINT_SECONDS", "10"))

DEBUG_PRINT_RAW = os.getenv("DEBUG_PRINT_RAW", "0") == "1"
DEBUG_RAW_LIMIT = int(os.getenv("DEBUG_RAW_LIMIT", "5"))


def now_ms() -> int:
    return int(time.time() * 1000)


def now_utc_str() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())


def safe_float(x, default: float = 0.0) -> float:
    try:
        if x is None:
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


class LiquidationRecorderNewEndpoint:
    def __init__(self):
        self.stop_event = asyncio.Event()
        self.session: Optional[aiohttp.ClientSession] = None

        self.events: Deque[dict] = deque(maxlen=200000)

        self.total_ws_messages = 0
        self.total_mark_messages = 0
        self.total_liq_messages = 0
        self.total_liq_events = 0
        self.total_other_messages = 0

        self.raw_printed = 0

        self.last_any_msg_ts = 0.0
        self.last_mark_msg_ts = 0.0
        self.last_liq_msg_ts = 0.0
        self.last_state_write_ts = 0.0
        self.start_ts = time.time()

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:
                pass

    def age(self, ts: float):
        if ts <= 0:
            return None
        return round(time.time() - ts, 2)

    def parse_message(self, payload):
        """
        Combined stream:
        {
          "stream": "btcusdt@markPrice@1s",
          "data": {...}
        }

        Raw stream:
        {
          "e": "markPriceUpdate",
          ...
        }
        """

        if isinstance(payload, dict) and "stream" in payload and "data" in payload:
            return payload.get("stream"), payload.get("data")

        if isinstance(payload, dict):
            return payload.get("e"), payload

        return None, payload

    def normalize_force_order(self, data: dict) -> Optional[dict]:
        order = data.get("o", {})

        if not isinstance(order, dict):
            return None

        symbol = order.get("s")
        side = order.get("S")

        if not symbol or side not in {"BUY", "SELL"}:
            return None

        event_time_ms = int(safe_float(data.get("E"), now_ms()))
        trade_time_ms = int(safe_float(order.get("T"), event_time_ms))

        avg_price = safe_float(order.get("ap"))
        if avg_price <= 0:
            avg_price = safe_float(order.get("p"))

        qty = safe_float(order.get("z"))
        if qty <= 0:
            qty = safe_float(order.get("q"))
        if qty <= 0:
            qty = safe_float(order.get("l"))

        notional = avg_price * qty if avg_price > 0 and qty > 0 else 0.0

        liquidation_type = (
            "LONG_LIQUIDATION_FORCED_SELL"
            if side == "SELL"
            else "SHORT_LIQUIDATION_FORCED_BUY"
        )

        return {
            "event_time_ms": event_time_ms,
            "trade_time_ms": trade_time_ms,
            "received_time_ms": now_ms(),
            "symbol": symbol,
            "side": side,
            "liquidation_type": liquidation_type,
            "order_type": order.get("o"),
            "time_in_force": order.get("f"),
            "original_qty": safe_float(order.get("q")),
            "price": safe_float(order.get("p")),
            "avg_price": avg_price,
            "order_status": order.get("X"),
            "last_filled_qty": safe_float(order.get("l")),
            "filled_qty": safe_float(order.get("z")),
            "notional_usdt": notional,
        }

    def append_jsonl(self, event: dict) -> None:
        with open(LIQ_EVENTS_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, separators=(",", ":")) + "\n")

    def cleanup_old_events(self) -> None:
        cutoff_ms = now_ms() - ROLLING_WINDOW_SECONDS * 1000

        while self.events and self.events[0]["event_time_ms"] < cutoff_ms:
            self.events.popleft()

    def build_state(self) -> dict:
        self.cleanup_old_events()

        by_symbol: Dict[str, dict] = defaultdict(
            lambda: {
                "buy_notional": 0.0,
                "buy_count": 0,
                "sell_notional": 0.0,
                "sell_count": 0,
                "total_notional": 0.0,
                "total_count": 0,
                "last_event_time_ms": None,
                "last_received_time_ms": None,
                "last_side": None,
                "last_liquidation_type": None,
                "last_notional_usdt": 0.0,
                "last_avg_price": 0.0,
            }
        )

        for e in self.events:
            symbol = e["symbol"]
            side = e["side"]
            notional = float(e.get("notional_usdt", 0.0))

            s = by_symbol[symbol]

            if side == "BUY":
                s["buy_notional"] += notional
                s["buy_count"] += 1
            elif side == "SELL":
                s["sell_notional"] += notional
                s["sell_count"] += 1

            s["total_notional"] += notional
            s["total_count"] += 1

            if (
                s["last_event_time_ms"] is None
                or e["event_time_ms"] >= s["last_event_time_ms"]
            ):
                s["last_event_time_ms"] = e["event_time_ms"]
                s["last_received_time_ms"] = e["received_time_ms"]
                s["last_side"] = side
                s["last_liquidation_type"] = e["liquidation_type"]
                s["last_notional_usdt"] = notional
                s["last_avg_price"] = e["avg_price"]

        return {
            "updated_time_ms": now_ms(),
            "updated_time_utc": now_utc_str(),
            "rolling_window_seconds": ROLLING_WINDOW_SECONDS,
            "ws_url": WS_URL,
            "total_ws_messages": self.total_ws_messages,
            "total_mark_messages": self.total_mark_messages,
            "total_liq_messages": self.total_liq_messages,
            "total_liq_events_seen_since_start": self.total_liq_events,
            "events_in_window": len(self.events),
            "last_any_msg_age_seconds": self.age(self.last_any_msg_ts),
            "last_mark_msg_age_seconds": self.age(self.last_mark_msg_ts),
            "last_liq_msg_age_seconds": self.age(self.last_liq_msg_ts),
            "symbols": dict(by_symbol),
        }

    def write_state_atomic(self) -> None:
        state = self.build_state()

        with open(LIQ_STATE_TMP_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, separators=(",", ":"), ensure_ascii=False)

        os.replace(LIQ_STATE_TMP_FILE, LIQ_STATE_FILE)

    async def websocket_loop(self) -> None:
        assert self.session is not None

        while not self.stop_event.is_set():
            try:
                print(f"{now_utc_str()} | Connecting:")
                print(WS_URL)

                async with self.session.ws_connect(
                    WS_URL,
                    heartbeat=20,
                    autoping=True,
                    autoclose=True,
                    compress=0,
                    max_msg_size=16 * 1024 * 1024,
                ) as ws:
                    print(f"{now_utc_str()} | Connected.")
                    print(f"{now_utc_str()} | Liquidation JSONL: {LIQ_EVENTS_FILE}")
                    print(f"{now_utc_str()} | Rolling state JSON: {LIQ_STATE_FILE}")

                    async for msg in ws:
                        if self.stop_event.is_set():
                            break

                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self.total_ws_messages += 1
                            self.last_any_msg_ts = time.time()

                            if DEBUG_PRINT_RAW and self.raw_printed < DEBUG_RAW_LIMIT:
                                print(f"{now_utc_str()} | RAW:")
                                print(msg.data[:3000])
                                self.raw_printed += 1

                            try:
                                payload = json.loads(msg.data)
                            except json.JSONDecodeError as e:
                                print(f"{now_utc_str()} | JSON decode error: {e}")
                                continue

                            stream_name, data = self.parse_message(payload)

                            event_type = data.get("e") if isinstance(data, dict) else None

                            if (
                                event_type == "markPriceUpdate"
                                or (stream_name and "markPrice" in stream_name)
                            ):
                                self.total_mark_messages += 1
                                self.last_mark_msg_ts = time.time()

                            elif (
                                event_type == "forceOrder"
                                or (stream_name and "forceOrder" in stream_name)
                            ):
                                self.total_liq_messages += 1
                                self.last_liq_msg_ts = time.time()

                                if isinstance(data, list):
                                    raw_events = data
                                else:
                                    raw_events = [data]

                                for raw in raw_events:
                                    if not isinstance(raw, dict):
                                        continue

                                    event = self.normalize_force_order(raw)
                                    if event is None:
                                        continue

                                    self.events.append(event)
                                    self.total_liq_events += 1
                                    self.append_jsonl(event)

                                    print(
                                        f"{now_utc_str()} | LIQ | "
                                        f"{event['symbol']} | "
                                        f"{event['side']} | "
                                        f"{event['notional_usdt']:,.0f} USDT | "
                                        f"{event['liquidation_type']} | "
                                        f"avg={event['avg_price']}"
                                    )

                            else:
                                self.total_other_messages += 1

                            if time.time() - self.last_state_write_ts >= WRITE_STATE_EVERY_SECONDS:
                                self.write_state_atomic()
                                self.last_state_write_ts = time.time()

                        elif msg.type == aiohttp.WSMsgType.ERROR:
                            print(f"{now_utc_str()} | WebSocket error: {ws.exception()}")
                            break

                        elif msg.type in {
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSING,
                        }:
                            print(f"{now_utc_str()} | WebSocket closed.")
                            break

            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"{now_utc_str()} | WebSocket connection error: {repr(e)}")
                await asyncio.sleep(5)

    async def health_loop(self) -> None:
        while not self.stop_event.is_set():
            uptime = time.time() - self.start_ts

            print(
                f"{now_utc_str()} | HEALTH | "
                f"uptime={uptime:.0f}s | "
                f"ws_msgs={self.total_ws_messages} | "
                f"mark_msgs={self.total_mark_messages} | "
                f"liq_msgs={self.total_liq_messages} | "
                f"liq_events={self.total_liq_events} | "
                f"last_any_age={self.age(self.last_any_msg_ts)} | "
                f"last_mark_age={self.age(self.last_mark_msg_ts)} | "
                f"last_liq_age={self.age(self.last_liq_msg_ts)}"
            )

            self.write_state_atomic()
            await asyncio.sleep(HEALTH_PRINT_SECONDS)

    async def run(self) -> None:
        self.install_signal_handlers()

        timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=15,
            sock_read=None,
        )

        async with aiohttp.ClientSession(timeout=timeout) as session:
            self.session = session

            tasks = [
                asyncio.create_task(self.websocket_loop()),
                asyncio.create_task(self.health_loop()),
            ]

            try:
                await self.stop_event.wait()
            finally:
                print(f"{now_utc_str()} | Stopping...")
                self.write_state_atomic()

                for task in tasks:
                    task.cancel()

                await asyncio.gather(*tasks, return_exceptions=True)


async def main():
    recorder = LiquidationRecorderNewEndpoint()
    await recorder.run()


if __name__ == "__main__":
    asyncio.run(main())