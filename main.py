#!/usr/bin/env python3

import asyncio
import aiohttp
import csv
import json
import os
import signal
import statistics
import time
from collections import defaultdict, deque
from typing import Deque, Dict, List, Optional, Set, Tuple


REST_BASE = "https://fapi.binance.com"

LIQ_STATE_FILE = os.getenv("LIQ_STATE_FILE", "liquidation_state.json")
LIQ_STATE_MAX_AGE_SECONDS = int(os.getenv("LIQ_STATE_MAX_AGE_SECONDS", "10"))

MIN_24H_QUOTE_VOLUME = float(os.getenv("MIN_24H_QUOTE_VOLUME", "8000000"))

MARK_POLL_SECONDS = float(os.getenv("MARK_POLL_SECONDS", "3"))
TICKER_24H_POLL_SECONDS = float(os.getenv("TICKER_24H_POLL_SECONDS", "60"))
BOOK_POLL_SECONDS = float(os.getenv("BOOK_POLL_SECONDS", "15"))

PRICE_HISTORY_SECONDS = int(os.getenv("PRICE_HISTORY_SECONDS", "1200"))
PREMIUM_HISTORY_SECONDS = int(os.getenv("PREMIUM_HISTORY_SECONDS", "1200"))
OI_HISTORY_SECONDS = int(os.getenv("OI_HISTORY_SECONDS", "1200"))

OI_POLL_SECONDS = float(os.getenv("OI_POLL_SECONDS", "10"))
OI_LOOKBACK_SECONDS = int(os.getenv("OI_LOOKBACK_SECONDS", "180"))
OI_DROP_CONFIRM_PCT = float(os.getenv("OI_DROP_CONFIRM_PCT", "0.25"))

MIN_MOVE_60S_PCT = float(os.getenv("MIN_MOVE_60S_PCT", "1.0"))
MIN_MOVE_180S_PCT = float(os.getenv("MIN_MOVE_180S_PCT", "2.0"))

PREWATCH_MOVE_60S_PCT = float(os.getenv("PREWATCH_MOVE_60S_PCT", "0.45"))
PREWATCH_MOVE_180S_PCT = float(os.getenv("PREWATCH_MOVE_180S_PCT", "0.90"))

VOL_MULTIPLIER = float(os.getenv("VOL_MULTIPLIER", "4.0"))
MIN_RET_HISTORY = int(os.getenv("MIN_RET_HISTORY", "300"))

VOLUME_SPIKE_MULT = float(os.getenv("VOLUME_SPIKE_MULT", "3.0"))
MIN_CURRENT_1M_QUOTE_VOL = float(os.getenv("MIN_CURRENT_1M_QUOTE_VOL", "30000"))

MIN_CONFIRMED_LIQ_USDT = float(os.getenv("MIN_CONFIRMED_LIQ_USDT", "25000"))
MIN_CONFIRMED_LIQ_EVENTS = int(os.getenv("MIN_CONFIRMED_LIQ_EVENTS", "1"))
REQUIRE_LIQ_FILE_CONFIRM = os.getenv("REQUIRE_LIQ_FILE_CONFIRM", "1") == "1"

MARKET_CONTEXT_PCT_60S = float(os.getenv("MARKET_CONTEXT_PCT_60S", "0.45"))
SKIP_MARKET_WIDE = os.getenv("SKIP_MARKET_WIDE", "0") == "1"

MAX_SPREAD_BPS = float(os.getenv("MAX_SPREAD_BPS", "15"))
PREMIUM_PRESSURE_BPS = float(os.getenv("PREMIUM_PRESSURE_BPS", "2.0"))

MIN_SCORE = int(os.getenv("MIN_SCORE", "7"))

ALERT_COOLDOWN_SECONDS = int(os.getenv("ALERT_COOLDOWN_SECONDS", "300"))
CANDIDATE_FETCH_COOLDOWN_SECONDS = int(os.getenv("CANDIDATE_FETCH_COOLDOWN_SECONDS", "20"))
MAX_CANDIDATES_PER_CYCLE = int(os.getenv("MAX_CANDIDATES_PER_CYCLE", "12"))

LOG_CSV = os.getenv("LOG_CSV", "rest_liq_confirmed_alerts.csv")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

SIGNALS_JSONL = os.getenv("SIGNALS_JSONL", "signals.jsonl")


def now_utc_str() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())


def safe_float(x, default: float = 0.0) -> float:
    try:
        if x is None:
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


def premium_bps(mark_price: float, index_price: float) -> Optional[float]:
    if index_price <= 0:
        return None
    return (mark_price / index_price - 1.0) * 10000.0


class LiquidationFileReader:
    def __init__(self, file_path: str):
        self.file_path = file_path
        self.last_mtime = 0.0
        self.state: Optional[dict] = None

    def refresh(self) -> None:
        try:
            stat = os.stat(self.file_path)
        except FileNotFoundError:
            self.state = None
            return

        if stat.st_mtime == self.last_mtime and self.state is not None:
            return

        try:
            with open(self.file_path, "r", encoding="utf-8") as f:
                self.state = json.load(f)
            self.last_mtime = stat.st_mtime
        except Exception:
            # Writer may be replacing the file at exactly this moment.
            return

    def is_fresh(self) -> bool:
        self.refresh()

        if not self.state:
            return False

        updated_ms = safe_float(self.state.get("updated_time_ms"))
        if updated_ms <= 0:
            return False

        age_seconds = time.time() - updated_ms / 1000.0
        return age_seconds <= LIQ_STATE_MAX_AGE_SECONDS

    def get_symbol_stats(self, symbol: str) -> dict:
        self.refresh()

        empty = {
            "fresh": False,
            "buy_notional": 0.0,
            "buy_count": 0,
            "sell_notional": 0.0,
            "sell_count": 0,
            "total_notional": 0.0,
            "total_count": 0,
            "last_side": None,
            "last_notional_usdt": 0.0,
            "last_avg_price": 0.0,
        }

        if not self.state:
            return empty

        updated_ms = safe_float(self.state.get("updated_time_ms"))
        if updated_ms <= 0:
            return empty

        fresh = time.time() - updated_ms / 1000.0 <= LIQ_STATE_MAX_AGE_SECONDS

        symbols = self.state.get("symbols", {})
        stats = symbols.get(symbol)

        if not isinstance(stats, dict):
            empty["fresh"] = fresh
            return empty

        return {
            "fresh": fresh,
            "buy_notional": safe_float(stats.get("buy_notional")),
            "buy_count": int(safe_float(stats.get("buy_count"))),
            "sell_notional": safe_float(stats.get("sell_notional")),
            "sell_count": int(safe_float(stats.get("sell_count"))),
            "total_notional": safe_float(stats.get("total_notional")),
            "total_count": int(safe_float(stats.get("total_count"))),
            "last_side": stats.get("last_side"),
            "last_notional_usdt": safe_float(stats.get("last_notional_usdt")),
            "last_avg_price": safe_float(stats.get("last_avg_price")),
        }


class RestSignalMonitor:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None
        self.stop_event = asyncio.Event()

        self.exchange_symbols: Set[str] = set()
        self.allowed_symbols: Set[str] = set()
        self.quote_vol_24h: Dict[str, float] = {}

        self.mark_history: Dict[str, Deque[Tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=3000)
        )
        self.premium_history: Dict[str, Deque[Tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=3000)
        )
        self.abs_ret60_history: Dict[str, Deque[float]] = defaultdict(
            lambda: deque(maxlen=5000)
        )
        self.oi_history: Dict[str, Deque[Tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=500)
        )

        self.book: Dict[str, Tuple[float, float]] = {}
        self.active_oi_symbols: Set[str] = set()
        self.next_oi_poll_ts: Dict[str, float] = {}

        self.last_candidate_fetch_ts: Dict[str, float] = {}
        self.last_alert_ts: Dict[Tuple[str, str], float] = {}

        self.liq_reader = LiquidationFileReader(LIQ_STATE_FILE)

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:
                pass

    async def rest_get(self, path: str, params: Optional[dict] = None, timeout: int = 15):
        assert self.session is not None

        url = f"{REST_BASE}{path}"

        for attempt in range(3):
            try:
                async with self.session.get(url, params=params, timeout=timeout) as r:
                    text = await r.text()

                    if r.status == 200:
                        return json.loads(text)

                    print(f"{now_utc_str()} | REST error {r.status} {path}: {text[:250]}")

                    if r.status in {418, 429}:
                        await asyncio.sleep(10)
                    else:
                        await asyncio.sleep(1 + attempt)

            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"{now_utc_str()} | REST exception {path}: {e}")
                await asyncio.sleep(1 + attempt)

        return None

    async def load_universe(self) -> None:
        exchange_info = await self.rest_get("/fapi/v1/exchangeInfo")
        if not exchange_info:
            raise RuntimeError("Could not load exchangeInfo")

        self.exchange_symbols = set()

        for item in exchange_info.get("symbols", []):
            symbol = item.get("symbol")

            if (
                symbol
                and item.get("status") == "TRADING"
                and item.get("contractType") == "PERPETUAL"
                and item.get("quoteAsset") == "USDT"
            ):
                self.exchange_symbols.add(symbol)

        await self.refresh_24h_tickers()
        self.rebuild_allowed_symbols()

        print(
            f"{now_utc_str()} | Universe loaded: {len(self.allowed_symbols)} symbols "
            f"with 24h quote volume >= {MIN_24H_QUOTE_VOLUME:,.0f} USDT"
        )

    def write_signal_jsonl(
        self,
        symbol: str,
        direction: str,
        confidence: str,
        score: int,
        price: float,
        ret60: Optional[float],
        ret180: Optional[float],
        same_liq_notional: float,
        same_liq_count: int,
        oi_chg: Optional[float],
        premium: Optional[float],
        spread: Optional[float],
        volume_mult: Optional[float],
        market_wide: bool,
        reasons: List[str],
    ) -> str:
        ts_ms = int(time.time() * 1000)

        signal_id = f"{ts_ms}_{symbol}_{direction}_{score}"

        event = {
            "signal_id": signal_id,
            "timestamp_ms": ts_ms,
            "timestamp_utc": now_utc_str(),
            "symbol": symbol,
            "direction": direction,
            "confidence": confidence,
            "score": score,
            "signal_price": price,
            "ret60_pct": ret60,
            "ret180_pct": ret180,
            "matching_liq_notional": same_liq_notional,
            "matching_liq_count": same_liq_count,
            "oi_change_pct": oi_chg,
            "premium_bps": premium,
            "spread_bps": spread,
            "volume_mult": volume_mult,
            "market_wide": market_wide,
            "quote_volume_24h": self.quote_vol_24h.get(symbol, 0.0),
            "reasons": reasons,
        }

        with open(SIGNALS_JSONL, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, separators=(",", ":"), ensure_ascii=False) + "\n")
            f.flush()

        return signal_id

    def rebuild_allowed_symbols(self) -> None:
        self.allowed_symbols = {
            s
            for s in self.exchange_symbols
            if self.quote_vol_24h.get(s, 0.0) >= MIN_24H_QUOTE_VOLUME
        }

        self.allowed_symbols.add("BTCUSDT")
        self.allowed_symbols.add("ETHUSDT")

    async def refresh_24h_tickers(self) -> None:
        data = await self.rest_get("/fapi/v1/ticker/24hr")
        if not isinstance(data, list):
            return

        for item in data:
            symbol = item.get("symbol")
            if symbol in self.exchange_symbols:
                self.quote_vol_24h[symbol] = safe_float(item.get("quoteVolume"))

    async def refresh_book_tickers(self) -> None:
        data = await self.rest_get("/fapi/v1/ticker/bookTicker")
        if not isinstance(data, list):
            return

        for item in data:
            symbol = item.get("symbol")

            if symbol not in self.allowed_symbols:
                continue

            bid = safe_float(item.get("bidPrice"))
            ask = safe_float(item.get("askPrice"))

            if bid > 0 and ask > 0 and ask >= bid:
                self.book[symbol] = (bid, ask)

    async def fetch_open_interest(self, symbol: str) -> Optional[float]:
        data = await self.rest_get("/fapi/v1/openInterest", params={"symbol": symbol})
        if not isinstance(data, dict):
            return None

        oi = safe_float(data.get("openInterest"))
        return oi if oi > 0 else None

    async def fetch_klines_1m(self, symbol: str, limit: int = 8) -> Optional[List[list]]:
        data = await self.rest_get(
            "/fapi/v1/klines",
            params={"symbol": symbol, "interval": "1m", "limit": limit},
        )

        if not isinstance(data, list):
            return None

        return data

    async def mark_loop(self) -> None:
        while not self.stop_event.is_set():
            start = time.time()

            data = await self.rest_get("/fapi/v1/premiumIndex")
            if data:
                ts = time.time()
                self.process_mark_data(data, ts)
                await self.evaluate_all_symbols(ts)

            elapsed = time.time() - start
            await asyncio.sleep(max(0.1, MARK_POLL_SECONDS - elapsed))

    def process_mark_data(self, data, ts: float) -> None:
        items = data if isinstance(data, list) else [data]

        for item in items:
            if not isinstance(item, dict):
                continue

            symbol = item.get("symbol")
            if symbol not in self.allowed_symbols:
                continue

            mark_price = safe_float(item.get("markPrice"))
            index_price = safe_float(item.get("indexPrice"))

            if mark_price <= 0:
                continue

            self.mark_history[symbol].append((ts, mark_price))

            if index_price > 0:
                p = premium_bps(mark_price, index_price)
                if p is not None:
                    self.premium_history[symbol].append((ts, p))

    async def ticker_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                await self.refresh_24h_tickers()
                self.rebuild_allowed_symbols()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"{now_utc_str()} | ticker loop error: {e}")

            await asyncio.sleep(TICKER_24H_POLL_SECONDS)

    async def book_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                await self.refresh_book_tickers()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"{now_utc_str()} | book loop error: {e}")

            await asyncio.sleep(BOOK_POLL_SECONDS)

    async def oi_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                ts = time.time()

                for symbol in list(self.active_oi_symbols):
                    if self.stop_event.is_set():
                        break

                    if symbol not in self.allowed_symbols:
                        self.active_oi_symbols.discard(symbol)
                        continue

                    next_due = self.next_oi_poll_ts.get(symbol, 0.0)
                    if ts < next_due:
                        continue

                    oi = await self.fetch_open_interest(symbol)
                    if oi is not None:
                        self.oi_history[symbol].append((time.time(), oi))

                    self.next_oi_poll_ts[symbol] = time.time() + OI_POLL_SECONDS
                    await asyncio.sleep(0.08)

            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"{now_utc_str()} | OI loop error: {e}")

            await asyncio.sleep(0.5)

    async def cleanup_loop(self) -> None:
        while not self.stop_event.is_set():
            ts = time.time()

            for hist in self.mark_history.values():
                cutoff = ts - PRICE_HISTORY_SECONDS
                while hist and hist[0][0] < cutoff:
                    hist.popleft()

            for hist in self.premium_history.values():
                cutoff = ts - PREMIUM_HISTORY_SECONDS
                while hist and hist[0][0] < cutoff:
                    hist.popleft()

            for hist in self.oi_history.values():
                cutoff = ts - OI_HISTORY_SECONDS
                while hist and hist[0][0] < cutoff:
                    hist.popleft()

            await asyncio.sleep(30)

    def current_mark(self, symbol: str) -> Optional[float]:
        hist = self.mark_history.get(symbol)
        if not hist:
            return None
        return hist[-1][1]

    def current_premium(self, symbol: str) -> Optional[float]:
        hist = self.premium_history.get(symbol)
        if not hist:
            return None
        return hist[-1][1]

    def pct_change_over(self, symbol: str, window_seconds: int, ts_now: float) -> Optional[float]:
        hist = self.mark_history.get(symbol)

        if not hist or len(hist) < 2:
            return None

        current = hist[-1][1]
        target_ts = ts_now - window_seconds
        base = None

        for ts, price in reversed(hist):
            if ts <= target_ts:
                base = price
                break

        if base is None:
            oldest_ts, oldest_price = hist[0]
            if ts_now - oldest_ts >= window_seconds * 0.70:
                base = oldest_price
            else:
                return None

        if base <= 0:
            return None

        return (current / base - 1.0) * 100.0

    def dynamic_threshold_60s(self, symbol: str, ret60_abs: float) -> float:
        hist = self.abs_ret60_history[symbol]

        if len(hist) >= MIN_RET_HISTORY:
            threshold = max(MIN_MOVE_60S_PCT, statistics.median(hist) * VOL_MULTIPLIER)
        else:
            threshold = MIN_MOVE_60S_PCT

        hist.append(ret60_abs)
        return threshold

    def oi_change_pct(self, symbol: str, ts_now: float) -> Optional[float]:
        hist = self.oi_history.get(symbol)

        if not hist or len(hist) < 2:
            return None

        latest_ts, latest_oi = hist[-1]
        if latest_oi <= 0:
            return None

        target_ts = ts_now - OI_LOOKBACK_SECONDS
        base_oi = None

        for ts, oi in reversed(hist):
            if ts <= target_ts:
                base_oi = oi
                break

        if base_oi is None:
            oldest_ts, oldest_oi = hist[0]
            if ts_now - oldest_ts >= min(60, OI_LOOKBACK_SECONDS * 0.35):
                base_oi = oldest_oi
            else:
                return None

        if base_oi <= 0:
            return None

        return (latest_oi / base_oi - 1.0) * 100.0

    def spread_bps(self, symbol: str) -> Optional[float]:
        values = self.book.get(symbol)
        if not values:
            return None

        bid, ask = values

        if bid <= 0 or ask <= 0 or ask < bid:
            return None

        return (ask / bid - 1.0) * 10000.0

    def is_market_wide(self, direction: str, ts_now: float) -> Tuple[bool, Optional[float], Optional[float]]:
        btc60 = self.pct_change_over("BTCUSDT", 60, ts_now)
        eth60 = self.pct_change_over("ETHUSDT", 60, ts_now)

        market_wide = False

        if direction == "DOWN":
            if btc60 is not None and btc60 <= -MARKET_CONTEXT_PCT_60S:
                market_wide = True
            if eth60 is not None and eth60 <= -MARKET_CONTEXT_PCT_60S:
                market_wide = True

        if direction == "UP":
            if btc60 is not None and btc60 >= MARKET_CONTEXT_PCT_60S:
                market_wide = True
            if eth60 is not None and eth60 >= MARKET_CONTEXT_PCT_60S:
                market_wide = True

        return market_wide, btc60, eth60

    def analyze_1m_volume(self, klines: Optional[List[list]]) -> Optional[dict]:
        if not klines or len(klines) < 6:
            return None

        current_quote_vol = safe_float(klines[-1][7])
        prev_quote_vols = [safe_float(k[7]) for k in klines[-6:-1] if safe_float(k[7]) > 0]

        if not prev_quote_vols:
            return None

        median_prev = statistics.median(prev_quote_vols)
        if median_prev <= 0:
            return None

        return {
            "current_1m_quote_vol": current_quote_vol,
            "median_prev_1m_quote_vol": median_prev,
            "volume_mult": current_quote_vol / median_prev,
        }

    async def evaluate_all_symbols(self, ts_now: float) -> None:
        self.liq_reader.refresh()

        candidates = []

        for symbol in list(self.allowed_symbols):
            if symbol in {"BTCUSDT", "ETHUSDT"}:
                continue

            ret60 = self.pct_change_over(symbol, 60, ts_now)
            ret180 = self.pct_change_over(symbol, 180, ts_now)

            if ret60 is None and ret180 is None:
                continue

            ret60_abs = abs(ret60) if ret60 is not None else 0.0
            threshold60 = self.dynamic_threshold_60s(symbol, ret60_abs)

            if ret60 is not None and abs(ret60) >= PREWATCH_MOVE_60S_PCT:
                self.active_oi_symbols.add(symbol)

            if ret180 is not None and abs(ret180) >= PREWATCH_MOVE_180S_PCT:
                self.active_oi_symbols.add(symbol)

            fast_down = False
            fast_up = False

            if ret60 is not None:
                if ret60 <= -threshold60:
                    fast_down = True
                if ret60 >= threshold60:
                    fast_up = True

            if ret180 is not None:
                if ret180 <= -MIN_MOVE_180S_PCT:
                    fast_down = True
                if ret180 >= MIN_MOVE_180S_PCT:
                    fast_up = True

            if not fast_down and not fast_up:
                continue

            direction = "DOWN" if fast_down else "UP"

            last_fetch = self.last_candidate_fetch_ts.get(symbol, 0.0)
            if ts_now - last_fetch < CANDIDATE_FETCH_COOLDOWN_SECONDS:
                continue

            severity = max(abs(ret60 or 0.0), abs(ret180 or 0.0))

            candidates.append(
                {
                    "symbol": symbol,
                    "direction": direction,
                    "ret60": ret60,
                    "ret180": ret180,
                    "threshold60": threshold60,
                    "severity": severity,
                }
            )

        candidates.sort(key=lambda x: x["severity"], reverse=True)
        candidates = candidates[:MAX_CANDIDATES_PER_CYCLE]

        if not candidates:
            return

        await asyncio.gather(
            *[self.evaluate_candidate(c) for c in candidates],
            return_exceptions=True,
        )

    async def evaluate_candidate(self, c: dict) -> None:
        symbol = c["symbol"]
        direction = c["direction"]
        ts_now = time.time()

        self.last_candidate_fetch_ts[symbol] = ts_now
        self.active_oi_symbols.add(symbol)

        price = self.current_mark(symbol)
        if price is None:
            return

        oi = await self.fetch_open_interest(symbol)
        if oi is not None:
            self.oi_history[symbol].append((time.time(), oi))

        klines = await self.fetch_klines_1m(symbol, limit=8)
        volume_info = self.analyze_1m_volume(klines)

        liq_stats = self.liq_reader.get_symbol_stats(symbol)

        same_side = "SELL" if direction == "DOWN" else "BUY"

        if same_side == "SELL":
            same_liq_notional = liq_stats["sell_notional"]
            same_liq_count = liq_stats["sell_count"]
            liq_label = "long liquidation forced sells"
        else:
            same_liq_notional = liq_stats["buy_notional"]
            same_liq_count = liq_stats["buy_count"]
            liq_label = "short liquidation forced buys"

        liq_confirmed = (
            liq_stats["fresh"]
            and same_liq_notional >= MIN_CONFIRMED_LIQ_USDT
            and same_liq_count >= MIN_CONFIRMED_LIQ_EVENTS
        )

        if REQUIRE_LIQ_FILE_CONFIRM and not liq_confirmed:
            return

        oi_chg = self.oi_change_pct(symbol, time.time())
        p_bps = self.current_premium(symbol)
        spread = self.spread_bps(symbol)
        market_wide, btc60, eth60 = self.is_market_wide(direction, time.time())

        if SKIP_MARKET_WIDE and market_wide:
            return

        score = 0
        reasons = []

        score += 2
        reasons.append("fast mark-price move")

        if liq_confirmed:
            score += 4
            reasons.append(
                f"confirmed {liq_label}: {same_liq_notional:,.0f} USDT "
                f"across {same_liq_count} snapshot(s)"
            )
        else:
            reasons.append("no fresh matching liquidation confirmation from file")

        volume_mult = None
        current_1m_quote_vol = None

        if volume_info:
            volume_mult = volume_info["volume_mult"]
            current_1m_quote_vol = volume_info["current_1m_quote_vol"]

            if (
                current_1m_quote_vol >= MIN_CURRENT_1M_QUOTE_VOL
                and volume_mult >= VOLUME_SPIKE_MULT
            ):
                score += 2
                reasons.append(
                    f"1m volume spike {volume_mult:.1f}x "
                    f"({current_1m_quote_vol:,.0f} USDT)"
                )

        if oi_chg is not None:
            if oi_chg <= -OI_DROP_CONFIRM_PCT:
                score += 2
                reasons.append(f"OI falling {oi_chg:.2f}%")
            elif oi_chg > 0:
                score -= 1
                reasons.append(f"OI rising {oi_chg:.2f}%")
            else:
                reasons.append(f"OI changed {oi_chg:.2f}%")
        else:
            reasons.append("OI baseline not ready")

        if p_bps is not None:
            if direction == "DOWN" and p_bps <= -PREMIUM_PRESSURE_BPS:
                score += 1
                reasons.append(f"negative mark/index premium {p_bps:.1f} bps")
            elif direction == "UP" and p_bps >= PREMIUM_PRESSURE_BPS:
                score += 1
                reasons.append(f"positive mark/index premium {p_bps:.1f} bps")

        if spread is not None:
            if spread <= MAX_SPREAD_BPS:
                score += 1
                reasons.append(f"spread OK {spread:.1f} bps")
            else:
                score -= 2
                reasons.append(f"spread too wide {spread:.1f} bps")

        if market_wide:
            score -= 1
            reasons.append("BTC/ETH moving same direction")
        else:
            score += 1
            reasons.append("not obviously market-wide")

        if score < MIN_SCORE:
            return

        key = (symbol, direction)
        last_alert = self.last_alert_ts.get(key, 0.0)

        if time.time() - last_alert < ALERT_COOLDOWN_SECONDS:
            return

        self.last_alert_ts[key] = time.time()

        confidence = "HIGH" if liq_confirmed and score >= 9 and not market_wide else "MEDIUM"

        await self.alert(
            symbol=symbol,
            direction=direction,
            confidence=confidence,
            score=score,
            price=price,
            ret60=c.get("ret60"),
            ret180=c.get("ret180"),
            threshold60=c.get("threshold60"),
            same_liq_notional=same_liq_notional,
            same_liq_count=same_liq_count,
            liq_label=liq_label,
            liq_file_fresh=liq_stats["fresh"],
            oi_chg=oi_chg,
            premium=p_bps,
            spread=spread,
            volume_mult=volume_mult,
            current_1m_quote_vol=current_1m_quote_vol,
            btc60=btc60,
            eth60=eth60,
            market_wide=market_wide,
            reasons=reasons,
        )

    async def alert(
        self,
        symbol: str,
        direction: str,
        confidence: str,
        score: int,
        price: float,
        ret60: Optional[float],
        ret180: Optional[float],
        threshold60: Optional[float],
        same_liq_notional: float,
        same_liq_count: int,
        liq_label: str,
        liq_file_fresh: bool,
        oi_chg: Optional[float],
        premium: Optional[float],
        spread: Optional[float],
        volume_mult: Optional[float],
        current_1m_quote_vol: Optional[float],
        btc60: Optional[float],
        eth60: Optional[float],
        market_wide: bool,
        reasons: List[str],
    ) -> None:
        event_type = (
            "CONFIRMED LONG-LIQUIDATION DUMP"
            if direction == "DOWN"
            else "CONFIRMED SHORT-LIQUIDATION SQUEEZE"
        )

        msg = (
            f"{now_utc_str()} | {confidence} | {event_type}\n"
            f"Symbol: {symbol}\n"
            f"Direction: {direction}\n"
            f"Score: {score}\n"
            f"Mark price: {price:.10g}\n"
            f"Return 60s: {'n/a' if ret60 is None else f'{ret60:+.2f}%'} | "
            f"Return 180s: {'n/a' if ret180 is None else f'{ret180:+.2f}%'}\n"
            f"Dynamic 60s threshold: {'n/a' if threshold60 is None else f'{threshold60:.2f}%'}\n"
            f"Liquidation file fresh: {liq_file_fresh}\n"
            f"Matching liquidation: {same_liq_notional:,.0f} USDT "
            f"across {same_liq_count} snapshot(s) ({liq_label})\n"
            f"OI change: {'unknown' if oi_chg is None else f'{oi_chg:+.2f}%'}\n"
            f"Mark/index premium: {'unknown' if premium is None else f'{premium:+.1f} bps'}\n"
            f"Spread: {'unknown' if spread is None else f'{spread:.1f} bps'}\n"
            f"1m quote volume: "
            f"{'unknown' if current_1m_quote_vol is None else f'{current_1m_quote_vol:,.0f} USDT'}"
            f"{'' if volume_mult is None else f' ({volume_mult:.1f}x)'}\n"
            f"BTC 60s: {'n/a' if btc60 is None else f'{btc60:+.2f}%'} | "
            f"ETH 60s: {'n/a' if eth60 is None else f'{eth60:+.2f}%'}\n"
            f"Market-wide: {market_wide}\n"
            f"24h quote volume: {self.quote_vol_24h.get(symbol, 0.0):,.0f} USDT\n"
            f"Reasons: {'; '.join(reasons)}"
        )

        print("\n" + "=" * 100)
        print(msg)
        print("=" * 100 + "\n")

        self.log_csv(
            symbol=symbol,
            direction=direction,
            confidence=confidence,
            score=score,
            price=price,
            ret60=ret60,
            ret180=ret180,
            same_liq_notional=same_liq_notional,
            same_liq_count=same_liq_count,
            oi_chg=oi_chg,
            premium=premium,
            spread=spread,
            volume_mult=volume_mult,
            market_wide=market_wide,
            reasons=reasons,
        )

        signal_id = self.write_signal_jsonl(
            symbol=symbol,
            direction=direction,
            confidence=confidence,
            score=score,
            price=price,
            ret60=ret60,
            ret180=ret180,
            same_liq_notional=same_liq_notional,
            same_liq_count=same_liq_count,
            oi_chg=oi_chg,
            premium=premium,
            spread=spread,
            volume_mult=volume_mult,
            market_wide=market_wide,
            reasons=reasons,
        )

        print(f"{now_utc_str()} | Signal written to {SIGNALS_JSONL}: {signal_id}")

        if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
            await self.send_telegram(msg)

    def log_csv(
        self,
        symbol: str,
        direction: str,
        confidence: str,
        score: int,
        price: float,
        ret60: Optional[float],
        ret180: Optional[float],
        same_liq_notional: float,
        same_liq_count: int,
        oi_chg: Optional[float],
        premium: Optional[float],
        spread: Optional[float],
        volume_mult: Optional[float],
        market_wide: bool,
        reasons: List[str],
    ) -> None:
        file_exists = os.path.exists(LOG_CSV)

        fields = [
            "timestamp_utc",
            "symbol",
            "direction",
            "confidence",
            "score",
            "mark_price",
            "ret60_pct",
            "ret180_pct",
            "matching_liq_notional",
            "matching_liq_count",
            "oi_change_pct",
            "premium_bps",
            "spread_bps",
            "volume_mult",
            "market_wide",
            "reasons",
        ]

        row = {
            "timestamp_utc": now_utc_str(),
            "symbol": symbol,
            "direction": direction,
            "confidence": confidence,
            "score": score,
            "mark_price": price,
            "ret60_pct": ret60,
            "ret180_pct": ret180,
            "matching_liq_notional": same_liq_notional,
            "matching_liq_count": same_liq_count,
            "oi_change_pct": oi_chg,
            "premium_bps": premium,
            "spread_bps": spread,
            "volume_mult": volume_mult,
            "market_wide": market_wide,
            "reasons": " | ".join(reasons),
        }

        with open(LOG_CSV, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fields)

            if not file_exists:
                writer.writeheader()

            writer.writerow(row)

    async def send_telegram(self, msg: str) -> None:
        assert self.session is not None

        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
            payload = {
                "chat_id": TELEGRAM_CHAT_ID,
                "text": msg,
                "disable_web_page_preview": True,
            }

            async with self.session.post(url, json=payload, timeout=10) as r:
                if r.status >= 300:
                    text = await r.text()
                    print(f"{now_utc_str()} | Telegram error {r.status}: {text}")

        except Exception as e:
            print(f"{now_utc_str()} | Telegram send failed: {e}")

    async def run(self) -> None:
        self.install_signal_handlers()

        timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=30)

        async with aiohttp.ClientSession(timeout=timeout) as session:
            self.session = session

            await self.load_universe()
            await self.refresh_book_tickers()

            tasks = [
                asyncio.create_task(self.mark_loop()),
                asyncio.create_task(self.ticker_loop()),
                asyncio.create_task(self.book_loop()),
                asyncio.create_task(self.oi_loop()),
                asyncio.create_task(self.cleanup_loop()),
            ]

            print(f"{now_utc_str()} | REST monitor started.")
            print(f"{now_utc_str()} | Reading liquidation state from: {LIQ_STATE_FILE}")
            print(f"{now_utc_str()} | REQUIRE_LIQ_FILE_CONFIRM={REQUIRE_LIQ_FILE_CONFIRM}")
            print(f"{now_utc_str()} | Press Ctrl+C to stop.")

            try:
                await self.stop_event.wait()
            finally:
                print(f"{now_utc_str()} | Stopping...")

                for task in tasks:
                    task.cancel()

                await asyncio.gather(*tasks, return_exceptions=True)


async def main():
    monitor = RestSignalMonitor()
    await monitor.run()


if __name__ == "__main__":
    asyncio.run(main())