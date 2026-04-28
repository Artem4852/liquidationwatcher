#!/usr/bin/env python3

import asyncio
import aiohttp
import csv
import json
import os
import signal
import time
from typing import Dict, Optional, Set, List


REST_BASE = "https://fapi.binance.com"

SIGNALS_JSONL = os.getenv("SIGNALS_JSONL", "signals.jsonl")

PRICE_PATH_CSV = os.getenv("PRICE_PATH_CSV", "signal_price_paths.csv")
SIGNAL_SUMMARY_CSV = os.getenv("SIGNAL_SUMMARY_CSV", "signal_price_summary.csv")

SAMPLE_SECONDS = float(os.getenv("SAMPLE_SECONDS", "5"))
TRACK_SECONDS = int(os.getenv("TRACK_SECONDS", "1800"))
# 1800 seconds = 30 minutes.

READ_EXISTING_SIGNALS = os.getenv("READ_EXISTING_SIGNALS", "1") == "1"
# 1 = when tracker starts, resume any signal still inside the 30-minute window.
# 0 = ignore old existing signals and only track new lines appended after startup.

PRINT_EVERY_SAMPLE = os.getenv("PRINT_EVERY_SAMPLE", "1") == "1"


def now_ms() -> int:
    return int(time.time() * 1000)


def now_utc_str() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())


def safe_float(x, default: Optional[float] = None) -> Optional[float]:
    try:
        if x is None:
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


class SignalPriceTracker:
    def __init__(self):
        self.stop_event = asyncio.Event()
        self.session: Optional[aiohttp.ClientSession] = None

        self.file_offset = 0
        self.initialized_file_offset = False

        self.seen_signal_ids: Set[str] = set()
        self.active: Dict[str, dict] = {}

    def install_signal_handlers(self):
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:
                pass

    async def fetch_all_prices(self) -> Dict[str, float]:
        assert self.session is not None

        url = f"{REST_BASE}/fapi/v1/ticker/price"

        try:
            async with self.session.get(url, timeout=10) as r:
                text = await r.text()

                if r.status != 200:
                    print(f"{now_utc_str()} | Price REST error {r.status}: {text[:300]}")
                    return {}

                data = json.loads(text)

                prices = {}

                if isinstance(data, list):
                    for item in data:
                        symbol = item.get("symbol")
                        price = safe_float(item.get("price"))

                        if symbol and price is not None and price > 0:
                            prices[symbol] = price

                elif isinstance(data, dict):
                    symbol = data.get("symbol")
                    price = safe_float(data.get("price"))

                    if symbol and price is not None and price > 0:
                        prices[symbol] = price

                return prices

        except Exception as e:
            print(f"{now_utc_str()} | Failed to fetch prices: {repr(e)}")
            return {}

    def ensure_csv_headers(self):
        if not os.path.exists(PRICE_PATH_CSV):
            with open(PRICE_PATH_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=[
                        "sample_timestamp_utc",
                        "sample_timestamp_ms",
                        "signal_id",
                        "signal_timestamp_utc",
                        "signal_timestamp_ms",
                        "seconds_since_signal",
                        "symbol",
                        "signal_direction",
                        "confidence",
                        "score",
                        "signal_price",
                        "last_price",
                        "raw_return_pct",
                        "reversal_return_pct",
                        "max_raw_return_pct",
                        "min_raw_return_pct",
                        "max_reversal_return_pct",
                        "min_reversal_return_pct",
                        "matching_liq_notional",
                        "matching_liq_count",
                        "oi_change_pct",
                        "premium_bps",
                        "spread_bps",
                        "market_wide",
                    ],
                )
                writer.writeheader()

        if not os.path.exists(SIGNAL_SUMMARY_CSV):
            with open(SIGNAL_SUMMARY_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=[
                        "completed_timestamp_utc",
                        "signal_id",
                        "signal_timestamp_utc",
                        "signal_timestamp_ms",
                        "symbol",
                        "signal_direction",
                        "confidence",
                        "score",
                        "signal_price",
                        "last_price",
                        "final_raw_return_pct",
                        "final_reversal_return_pct",
                        "max_raw_return_pct",
                        "min_raw_return_pct",
                        "max_reversal_return_pct",
                        "min_reversal_return_pct",
                        "samples",
                        "tracked_seconds",
                        "matching_liq_notional",
                        "matching_liq_count",
                        "oi_change_pct",
                        "premium_bps",
                        "spread_bps",
                        "market_wide",
                    ],
                )
                writer.writeheader()

    def initialize_file_offset(self):
        if self.initialized_file_offset:
            return

        if not os.path.exists(SIGNALS_JSONL):
            self.file_offset = 0
            self.initialized_file_offset = True
            return

        if READ_EXISTING_SIGNALS:
            self.file_offset = 0
        else:
            self.file_offset = os.path.getsize(SIGNALS_JSONL)

        self.initialized_file_offset = True

    def read_new_signals(self) -> List[dict]:
        self.initialize_file_offset()

        if not os.path.exists(SIGNALS_JSONL):
            return []

        try:
            current_size = os.path.getsize(SIGNALS_JSONL)

            # File was truncated or replaced.
            if current_size < self.file_offset:
                self.file_offset = 0

            events = []

            with open(SIGNALS_JSONL, "r", encoding="utf-8") as f:
                f.seek(self.file_offset)

                for line in f:
                    line = line.strip()

                    if not line:
                        continue

                    try:
                        event = json.loads(line)
                        events.append(event)
                    except json.JSONDecodeError:
                        # Could be a half-written line. Rewind to before it next time.
                        break

                self.file_offset = f.tell()

            return events

        except Exception as e:
            print(f"{now_utc_str()} | Failed reading {SIGNALS_JSONL}: {repr(e)}")
            return []

    def add_signal(self, event: dict):
        signal_id = event.get("signal_id")
        symbol = event.get("symbol")
        direction = event.get("direction")
        signal_price = safe_float(event.get("signal_price"))
        signal_ts_ms = int(safe_float(event.get("timestamp_ms"), 0) or 0)

        if not signal_id or not symbol or not direction:
            return

        if signal_id in self.seen_signal_ids:
            return

        self.seen_signal_ids.add(signal_id)

        if signal_price is None or signal_price <= 0:
            print(f"{now_utc_str()} | Skipping signal with invalid price: {signal_id}")
            return

        if signal_ts_ms <= 0:
            signal_ts_ms = now_ms()

        age_seconds = (now_ms() - signal_ts_ms) / 1000.0

        if age_seconds > TRACK_SECONDS:
            return

        raw = {
            "signal_id": signal_id,
            "signal_timestamp_ms": signal_ts_ms,
            "signal_timestamp_utc": event.get("timestamp_utc") or now_utc_str(),
            "symbol": symbol,
            "direction": direction,
            "confidence": event.get("confidence"),
            "score": event.get("score"),
            "signal_price": signal_price,
            "matching_liq_notional": event.get("matching_liq_notional"),
            "matching_liq_count": event.get("matching_liq_count"),
            "oi_change_pct": event.get("oi_change_pct"),
            "premium_bps": event.get("premium_bps"),
            "spread_bps": event.get("spread_bps"),
            "market_wide": event.get("market_wide"),
            "start_track_ms": now_ms(),
            "end_track_ms": signal_ts_ms + TRACK_SECONDS * 1000,
            "samples": 0,
            "last_price": None,
            "final_raw_return_pct": None,
            "final_reversal_return_pct": None,
            "max_raw_return_pct": None,
            "min_raw_return_pct": None,
            "max_reversal_return_pct": None,
            "min_reversal_return_pct": None,
        }

        self.active[signal_id] = raw

        print(
            f"{now_utc_str()} | Started tracking {signal_id} | "
            f"{symbol} | {direction} | signal_price={signal_price}"
        )

    def calculate_returns(self, track: dict, last_price: float) -> tuple[float, float]:
        signal_price = track["signal_price"]

        raw_return_pct = (last_price / signal_price - 1.0) * 100.0

        # For our current research assumption:
        # DOWN signal = possible long after liquidation dump.
        # UP signal = possible short after liquidation squeeze.
        if track["direction"] == "DOWN":
            reversal_return_pct = raw_return_pct
        elif track["direction"] == "UP":
            reversal_return_pct = -raw_return_pct
        else:
            reversal_return_pct = raw_return_pct

        return raw_return_pct, reversal_return_pct

    def update_extremes(self, track: dict, raw_return_pct: float, reversal_return_pct: float):
        for key, value in [
            ("max_raw_return_pct", raw_return_pct),
            ("min_raw_return_pct", raw_return_pct),
            ("max_reversal_return_pct", reversal_return_pct),
            ("min_reversal_return_pct", reversal_return_pct),
        ]:
            if track[key] is None:
                track[key] = value

        track["max_raw_return_pct"] = max(track["max_raw_return_pct"], raw_return_pct)
        track["min_raw_return_pct"] = min(track["min_raw_return_pct"], raw_return_pct)
        track["max_reversal_return_pct"] = max(track["max_reversal_return_pct"], reversal_return_pct)
        track["min_reversal_return_pct"] = min(track["min_reversal_return_pct"], reversal_return_pct)

    def append_price_sample(self, track: dict, last_price: float):
        sample_ts_ms = now_ms()
        seconds_since_signal = (sample_ts_ms - track["signal_timestamp_ms"]) / 1000.0

        raw_return_pct, reversal_return_pct = self.calculate_returns(track, last_price)
        self.update_extremes(track, raw_return_pct, reversal_return_pct)

        track["samples"] += 1
        track["last_price"] = last_price
        track["final_raw_return_pct"] = raw_return_pct
        track["final_reversal_return_pct"] = reversal_return_pct

        row = {
            "sample_timestamp_utc": now_utc_str(),
            "sample_timestamp_ms": sample_ts_ms,
            "signal_id": track["signal_id"],
            "signal_timestamp_utc": track["signal_timestamp_utc"],
            "signal_timestamp_ms": track["signal_timestamp_ms"],
            "seconds_since_signal": round(seconds_since_signal, 3),
            "symbol": track["symbol"],
            "signal_direction": track["direction"],
            "confidence": track["confidence"],
            "score": track["score"],
            "signal_price": track["signal_price"],
            "last_price": last_price,
            "raw_return_pct": raw_return_pct,
            "reversal_return_pct": reversal_return_pct,
            "max_raw_return_pct": track["max_raw_return_pct"],
            "min_raw_return_pct": track["min_raw_return_pct"],
            "max_reversal_return_pct": track["max_reversal_return_pct"],
            "min_reversal_return_pct": track["min_reversal_return_pct"],
            "matching_liq_notional": track["matching_liq_notional"],
            "matching_liq_count": track["matching_liq_count"],
            "oi_change_pct": track["oi_change_pct"],
            "premium_bps": track["premium_bps"],
            "spread_bps": track["spread_bps"],
            "market_wide": track["market_wide"],
        }

        with open(PRICE_PATH_CSV, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(row.keys()))
            writer.writerow(row)

        if PRINT_EVERY_SAMPLE:
            print(
                f"{now_utc_str()} | SAMPLE | {track['symbol']} | "
                f"{track['direction']} | t+{seconds_since_signal:.0f}s | "
                f"price={last_price} | raw={raw_return_pct:+.3f}% | "
                f"reversal={reversal_return_pct:+.3f}%"
            )

    def complete_track(self, signal_id: str):
        track = self.active.get(signal_id)

        if not track:
            return

        row = {
            "completed_timestamp_utc": now_utc_str(),
            "signal_id": track["signal_id"],
            "signal_timestamp_utc": track["signal_timestamp_utc"],
            "signal_timestamp_ms": track["signal_timestamp_ms"],
            "symbol": track["symbol"],
            "signal_direction": track["direction"],
            "confidence": track["confidence"],
            "score": track["score"],
            "signal_price": track["signal_price"],
            "last_price": track["last_price"],
            "final_raw_return_pct": track["final_raw_return_pct"],
            "final_reversal_return_pct": track["final_reversal_return_pct"],
            "max_raw_return_pct": track["max_raw_return_pct"],
            "min_raw_return_pct": track["min_raw_return_pct"],
            "max_reversal_return_pct": track["max_reversal_return_pct"],
            "min_reversal_return_pct": track["min_reversal_return_pct"],
            "samples": track["samples"],
            "tracked_seconds": round((now_ms() - track["signal_timestamp_ms"]) / 1000.0, 3),
            "matching_liq_notional": track["matching_liq_notional"],
            "matching_liq_count": track["matching_liq_count"],
            "oi_change_pct": track["oi_change_pct"],
            "premium_bps": track["premium_bps"],
            "spread_bps": track["spread_bps"],
            "market_wide": track["market_wide"],
        }

        with open(SIGNAL_SUMMARY_CSV, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(row.keys()))
            writer.writerow(row)

        print(
            f"{now_utc_str()} | Completed tracking {signal_id} | "
            f"samples={track['samples']} | "
            f"final_reversal={track['final_reversal_return_pct']}"
        )

        del self.active[signal_id]

    async def signal_reader_loop(self):
        while not self.stop_event.is_set():
            events = self.read_new_signals()

            for event in events:
                self.add_signal(event)

            await asyncio.sleep(1)

    async def sampler_loop(self):
        while not self.stop_event.is_set():
            prices = await self.fetch_all_prices()
            now = now_ms()

            completed = []

            for signal_id, track in list(self.active.items()):
                if now >= track["end_track_ms"]:
                    completed.append(signal_id)
                    continue

                symbol = track["symbol"]
                price = prices.get(symbol)

                if price is None or price <= 0:
                    print(f"{now_utc_str()} | Missing price for active symbol: {symbol}")
                    continue

                self.append_price_sample(track, price)

            for signal_id in completed:
                self.complete_track(signal_id)

            await asyncio.sleep(SAMPLE_SECONDS)

    async def health_loop(self):
        while not self.stop_event.is_set():
            print(
                f"{now_utc_str()} | HEALTH | "
                f"active_tracks={len(self.active)} | "
                f"seen_signals={len(self.seen_signal_ids)} | "
                f"signals_file={SIGNALS_JSONL}"
            )
            await asyncio.sleep(60)

    async def run(self):
        self.install_signal_handlers()
        self.ensure_csv_headers()

        timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=30)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            self.session = session

            print(f"{now_utc_str()} | Signal price tracker started.")
            print(f"{now_utc_str()} | Reading signals from: {SIGNALS_JSONL}")
            print(f"{now_utc_str()} | Writing paths to: {PRICE_PATH_CSV}")
            print(f"{now_utc_str()} | Writing summaries to: {SIGNAL_SUMMARY_CSV}")
            print(f"{now_utc_str()} | SAMPLE_SECONDS={SAMPLE_SECONDS}")
            print(f"{now_utc_str()} | TRACK_SECONDS={TRACK_SECONDS}")

            tasks = [
                asyncio.create_task(self.signal_reader_loop()),
                asyncio.create_task(self.sampler_loop()),
                asyncio.create_task(self.health_loop()),
            ]

            try:
                await self.stop_event.wait()
            finally:
                print(f"{now_utc_str()} | Stopping tracker...")

                for task in tasks:
                    task.cancel()

                await asyncio.gather(*tasks, return_exceptions=True)


async def main():
    tracker = SignalPriceTracker()
    await tracker.run()


if __name__ == "__main__":
    asyncio.run(main())