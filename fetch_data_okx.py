#!/usr/bin/env python3
"""
OKX v6 Futures-only Data Fetcher — نسخه نهایی کامل (v6)
- فقط فیوچرز (بدون اسپات)
- ترتیب زمانی صعودی برای همه داده‌ها
- صفحه‌بندی تاریخچه OKX با after و کنترل پیشرفت Cursor
- Taker Volume از اندپوینت قرارداد
- Top Trader L/S جداگانه
- nextFundingTime از funding-rate
- OI history محدود به 72 (سقف OKX)
- delta و delta_ratio از تریدهای واقعی (پنجره ~۵۰ دقیقه)
- همگام‌سازی واحد Open Interest: current و history هر دو از rubik و در USD
- quote_volume از c[7] (volCcyQuote=USDT) و volume از c[6] (volCcy=SOL)
"""

import os
import sys
import json
import copy
import time
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
import requests
import math
HTTP_SESSION = requests.Session()

# ======================== تنظیمات ========================
TIMEFRAMES = ["5m", "15m", "1h", "4h", "1d"]
DOMINANCE_TIMEFRAMES = ["1h", "4h"]
CANDLE_LIMITS = {"5m": 100, "15m": 200, "1h": 200, "4h": 100, "1d": 60}
CANDLE_INTERVAL_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}
DOMINANCE_LIMIT = 100
DOMINANCE_INTERVAL_MS = {"1h": 3_600_000, "4h": 14_400_000}
# Diagnostic captures showed the proxy HTTP Date about 96s behind the
# collector clock. Keep a 120s close guard so clock skew cannot admit a
# candle that may still be forming near an interval boundary.
DOMINANCE_CLOSE_GUARD_MS = 120_000
ORDERBOOK_LIMIT = 400
OI_5M_LIMIT = 72
OI_1H_LIMIT = 72
OI_1D_LIMIT = 15
FUNDING_LIMIT = 30

WHALE_THRESHOLD_LOW = 50000
WHALE_THRESHOLD = 100000
MEGA_WHALE_THRESHOLD = 1000000

EXCHANGE_TIMEOUT = 25
DOMINANCE_TIMEOUT = 45
SAFE_FETCH_MAX_RETRIES = 2
SAFE_FETCH_BASE_BACKOFF = 0.5
SAFE_FETCH_MAX_WAIT = 8.0
OKX_TRANSIENT_ERROR_CODES = frozenset({
    "50001",  # Service temporarily unavailable
    "50004",  # Endpoint request timeout
    "50011",  # Rate limit reached
    "50013",  # System busy
    "50026",  # Temporary system error
    "50040",  # Request frequency too high
})
RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429})

DOMINANCE_API_URL = "https://tv-dominance-api.onrender.com/api/dominance"
DOMINANCE_SYMBOLS = ["CRYPTOCAP:USDT.D"]
OKX_BASE = "https://www.okx.com"

OUTPUT_DIR = Path("data")

COMPACT_LIMITS = {
    "candles": {"5m": 30, "15m": 200, "1h": 200, "4h": 60, "1d": 50},
    "oi": {"5m": 30, "1h": 30, "1d": 10},
    "funding": 3,
    "ls1h": 60,
    "ls15m": 30,
    "dominance": 50,
    "large_trade_clusters": 20,
    "cvd_10s": 5,
    "buy_sell_1m": 5,
}


# ======================== توابع کمکی ========================
def log(msg: str):
    print(msg, flush=True)


def collect_endpoint(label, fetcher, *args, default=None, critical=False):
    """Isolate one endpoint failure and preserve its unavailable state."""
    severity = "CRITICAL" if critical else "OPTIONAL"

    try:
        result = fetcher(*args)
    except Exception as exc:
        log(
            f"⚠️ {severity} data source failed: {label}; "
            f"marked UNAVAILABLE: {type(exc).__name__}: {exc}"
        )
        return default

    unavailable = (
        result is None
        or (isinstance(result, list) and not result)
        or (
            isinstance(result, tuple)
            and len(result) == 3
            and result[2] is False
        )
    )
    if unavailable:
        log(
            f"⚠️ {severity} data source returned no usable data: {label}; "
            "marked UNAVAILABLE (no zero substituted)."
        )

    return result


def to_iso(ms: int) -> str:
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{ms % 1000:03d}Z"


def parse_iso(s: str) -> int:
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def _parse_okx_timestamp_ms(value):
    """Parse an OKX millisecond timestamp without silently truncating floats."""
    if isinstance(value, bool):
        raise ValueError("Boolean timestamp is invalid")

    if isinstance(value, int):
        ts_ms = value
    elif isinstance(value, str):
        raw = value.strip()
        if not raw or not raw.isdecimal():
            raise ValueError("Timestamp must be an integer millisecond value")
        ts_ms = int(raw)
    else:
        raise ValueError("Timestamp must be an integer or digit string")

    if ts_ms <= 0:
        raise ValueError("Timestamp must be positive")

    return ts_ms


def _is_candle_timestamp_aligned(ts_ms: int, timeframe: str) -> bool:
    """Validate OKX bar boundaries; 1D uses OKX's default UTC+8 session."""
    interval_ms = CANDLE_INTERVAL_MS.get(timeframe)
    if interval_ms is None:
        return False

    if timeframe == "1d":
        # OKX `1D` candles start at 00:00 UTC+8 = 16:00 UTC.
        return ts_ms % interval_ms == 16 * 3_600_000

    return ts_ms % interval_ms == 0


def _validated_candle_values(candle, require_quote_volume=False):
    """Return normalized candle values or raise ValueError for invalid data."""
    if not isinstance(candle, dict):
        raise ValueError("Candle must be an object")

    try:
        ts_ms = parse_iso(candle["time"])
        open_price = float(candle["open"])
        high = float(candle["high"])
        low = float(candle["low"])
        close = float(candle["close"])
        volume = float(candle["volume"])
    except (KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
        raise ValueError(f"Missing or invalid candle field: {exc}") from exc

    if ts_ms <= 0:
        raise ValueError("Candle timestamp must be positive")

    prices = (open_price, high, low, close)
    if any(not math.isfinite(value) or value <= 0 for value in prices):
        raise ValueError("OHLC prices must be finite and positive")

    if high < max(open_price, close) or low > min(open_price, close) or high < low:
        raise ValueError("OHLC relationship is invalid")

    if not math.isfinite(volume) or volume < 0:
        raise ValueError("Base volume must be finite and non-negative")

    quote_volume = None
    if require_quote_volume or "quote_volume" in candle:
        try:
            quote_volume = float(candle["quote_volume"])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"Missing or invalid quote volume: {exc}") from exc

        if not math.isfinite(quote_volume) or quote_volume < 0:
            raise ValueError("Quote volume must be finite and non-negative")

        if (volume == 0) != (quote_volume == 0):
            raise ValueError("Base and quote volume zero states are inconsistent")

    return {
        "time": candle["time"],
        "ts_ms": ts_ms,
        "open": open_price,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
        "quote_volume": quote_volume,
    }


def _validated_candle_series(candles, timeframe, require_quote_volume=False):
    """Validate every candle and require strict chronological continuity."""
    if not isinstance(candles, list) or not candles:
        raise ValueError("Candle series is empty or invalid")

    if timeframe not in CANDLE_INTERVAL_MS:
        raise ValueError(f"Unsupported candle timeframe: {timeframe}")

    interval_ms = CANDLE_INTERVAL_MS[timeframe]
    validated = []
    previous_ts = None

    for candle in candles:
        item = _validated_candle_values(
            candle, require_quote_volume=require_quote_volume
        )

        if not _is_candle_timestamp_aligned(item["ts_ms"], timeframe):
            raise ValueError(f"Misaligned {timeframe} candle timestamp")

        if previous_ts is not None:
            if item["ts_ms"] <= previous_ts:
                raise ValueError("Candle timestamps are not strictly ascending")
            if item["ts_ms"] - previous_ts != interval_ms:
                raise ValueError(f"Gap in {timeframe} candle series")

        previous_ts = item["ts_ms"]
        validated.append(item)

    return validated


def _infer_candle_timeframe(candles):
    """Infer a supported timeframe from the first two chronological candles."""
    if not isinstance(candles, list) or len(candles) < 2:
        return None

    try:
        delta_ms = (
            parse_iso(candles[1]["time"])
            - parse_iso(candles[0]["time"])
        )
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None

    return next(
        (tf for tf, interval in CANDLE_INTERVAL_MS.items() if interval == delta_ms),
        None,
    )


def iter_complete_15m_groups(rows):
    """Group 5m rows by actual 15m boundaries; ignore incomplete buckets."""
    buckets = {}

    for row in rows:
        try:
            ts = parse_iso(row["time"])
        except (KeyError, TypeError, ValueError):
            continue

        bucket_ms = (ts // 900_000) * 900_000
        buckets.setdefault(bucket_ms, {})[ts] = row

    for bucket_ms in sorted(buckets):
        by_time = buckets[bucket_ms]
        times = sorted(by_time)

        if (
            len(times) == 3
            and times[0] == bucket_ms
            and times[1] == bucket_ms + 300_000
            and times[2] == bucket_ms + 600_000
        ):
            yield bucket_ms, [by_time[t] for t in times]



def _parse_retry_after(value):
    """Parse Retry-After as seconds or an HTTP date; cap every wait."""
    if value is None:
        return None

    raw = str(value).strip()
    if not raw:
        return None

    wait_seconds = None

    try:
        numeric = float(raw)
        if math.isfinite(numeric) and numeric >= 0:
            wait_seconds = numeric
    except (TypeError, ValueError, OverflowError):
        pass

    if wait_seconds is None:
        try:
            retry_at = parsedate_to_datetime(raw)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            wait_seconds = (retry_at - datetime.now(timezone.utc)).total_seconds()
            if not math.isfinite(wait_seconds):
                return None
            wait_seconds = max(0.0, wait_seconds)
        except (TypeError, ValueError, OverflowError):
            return None

    return min(wait_seconds, SAFE_FETCH_MAX_WAIT)


def _safe_fetch_retry_delay(attempt, retry_after=None):
    """Bounded exponential backoff with additive jitter and Retry-After."""
    backoff = min(
        SAFE_FETCH_MAX_WAIT,
        SAFE_FETCH_BASE_BACKOFF * (2 ** attempt),
    )
    jitter_max = min(0.25, max(0.0, SAFE_FETCH_MAX_WAIT - backoff))
    jitter = random.uniform(0.0, jitter_max)
    delay = max(backoff + jitter, retry_after or 0.0)
    return min(delay, SAFE_FETCH_MAX_WAIT)


def safe_fetch(
    url: str,
    retries: int = SAFE_FETCH_MAX_RETRIES,
    timeout: int = EXCHANGE_TIMEOUT,
):
    """GET JSON safely; retry transient HTTP/OKX/transport failures only."""
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
        raise ValueError("retries must be a non-negative integer")

    try:
        timeout_value = float(timeout)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("timeout must be a positive finite number") from exc

    if not math.isfinite(timeout_value) or timeout_value <= 0:
        raise ValueError("timeout must be a positive finite number")

    for attempt in range(retries + 1):
        retry_after = None
        retry_reason = None

        try:
            response = HTTP_SESSION.get(url, timeout=timeout_value)

        except requests.exceptions.SSLError as exc:
            # Do not retry certificate/trust failures; transient TLS handshakes
            # remain retryable like other transport interruptions.
            ssl_message = str(exc).lower()
            permanent_ssl_markers = (
                "certificate verify failed",
                "certificate_verify_failed",
                "hostname mismatch",
                "self signed certificate",
                "unable to get local issuer certificate",
                "certificate has expired",
                "certificate is not yet valid",
            )
            if any(marker in ssl_message for marker in permanent_ssl_markers):
                log(f"⚠️ safe_fetch permanent SSL error: {exc}")
                return None
            retry_reason = f"transient TLS error: {exc}"

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ) as exc:
            retry_reason = f"transport error: {exc}"

        except requests.exceptions.RequestException as exc:
            # Invalid URL/schema/header and redirect errors are not fixed by retry.
            log(f"⚠️ safe_fetch permanent request error: {exc}")
            return None

        if retry_reason is None:
            status = response.status_code

            if status in RETRYABLE_HTTP_STATUSES or 500 <= status < 600:
                retry_reason = f"retryable HTTP {status}"
                retry_after = _parse_retry_after(
                    response.headers.get("Retry-After")
                    if response.headers is not None
                    else None
                )

            elif not 200 <= status < 300:
                log(f"⚠️ safe_fetch non-retryable HTTP {status}")
                return None

            else:
                try:
                    payload = response.json()
                except ValueError as exc:
                    retry_reason = f"invalid JSON response: {exc}"
                else:
                    if not isinstance(payload, dict):
                        retry_reason = "JSON root is not an object"
                    else:
                        api_code = payload.get("code")
                        if (
                            api_code is not None
                            and str(api_code) != "0"
                            and str(api_code) in OKX_TRANSIENT_ERROR_CODES
                        ):
                            retry_reason = f"transient OKX API code {api_code}"
                        else:
                            # Successful OKX payloads and permanent business
                            # errors are returned unchanged for caller handling.
                            return payload

        if attempt < retries:
            delay = _safe_fetch_retry_delay(attempt, retry_after)
            log(
                f"⚠️ safe_fetch retry {attempt + 1}/{retries} after "
                f"{delay:.2f}s: {retry_reason}"
            )
            time.sleep(delay)
            continue

        log(f"⚠️ safe_fetch exhausted retries: {retry_reason}")
        return None

    return None


def to_okx_symbol(symbol: str) -> str:
    base = symbol.replace("USDT", "")
    return f"{base}-USDT-SWAP"


def fetch_okx_contract_spec(symbol: str):
    """Fetch and verify the exact active linear USDT-settled OKX SWAP."""
    inst_id = to_okx_symbol(symbol)

    try:
        base, quote, instrument_type = inst_id.split("-")
    except (AttributeError, ValueError):
        log("⚠️ Invalid OKX instrument ID; contract spec unavailable.")
        return None

    if instrument_type != "SWAP" or quote != "USDT" or not base:
        log(f"⚠️ Unsupported contract for this USDT-SWAP fetcher: {inst_id}")
        return None

    url = f"{OKX_BASE}/api/v5/public/instruments?instType=SWAP&instId={inst_id}"
    data = safe_fetch(url)

    if not isinstance(data, dict) or str(data.get("code")) != "0":
        return None

    rows = data.get("data")
    # instId is a single-instrument query: ambiguous/empty results are unusable.
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        return None

    try:
        d = rows[0]

        # Bind the returned metadata to the exact requested instrument and
        # ensure it is a currently tradable linear, USDT-settled SWAP.
        if (
            str(d.get("instId", "")).upper() != inst_id
            or str(d.get("instType", "")).upper() != "SWAP"
            or str(d.get("state", "")).lower() != "live"
            or str(d.get("ctType", "")).lower() != "linear"
            or str(d.get("settleCcy", "")).upper() != quote
        ):
            return None

        raw_ct_val = d.get("ctVal")
        raw_ct_mult = d.get("ctMult")
        if isinstance(raw_ct_val, bool) or isinstance(raw_ct_mult, bool):
            return None

        ct_val = float(raw_ct_val)
        ct_mult = float(raw_ct_mult)
        val_ccy = str(d.get("ctValCcy", "")).strip().upper()

        if (
            not math.isfinite(ct_val)
            or ct_val <= 0
            or not math.isfinite(ct_mult)
            or ct_mult <= 0
            or val_ccy not in (base, quote)
        ):
            return None

        return {
            "inst_id": inst_id,
            "inst_type": "SWAP",
            "ct_type": "linear",
            "settle_ccy": quote,
            "ct_val": ct_val,
            "ct_mult": ct_mult,
            "val_ccy": val_ccy,
            "base": base,
            "quote": quote,
        }

    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def contracts_to_base_qty(price, contracts, spec):
    """Convert OKX contract sz to base quantity using verified contract metadata."""
    try:
        price = float(price)
        contracts = float(contracts)

        if (
            not math.isfinite(price)
            or price <= 0
            or not math.isfinite(contracts)
            or contracts < 0
            or not isinstance(spec, dict)
        ):
            return None

        ct_val = float(spec["ct_val"])
        ct_mult = float(spec["ct_mult"])
        val_ccy = str(spec["val_ccy"]).upper()
        base = str(spec["base"]).upper()
        quote = str(spec["quote"]).upper()

        if (
            not math.isfinite(ct_val)
            or ct_val <= 0
            or not math.isfinite(ct_mult)
            or ct_mult <= 0
            or val_ccy not in (base, quote)
        ):
            return None

        contract_value = contracts * ct_val * ct_mult
        if not math.isfinite(contract_value) or contract_value < 0:
            return None

        if val_ccy == base:
            base_qty = contract_value
        else:
            base_qty = contract_value / price

        if not math.isfinite(base_qty) or base_qty < 0:
            return None

        return base_qty

    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _rprice(x):
    """Round a price adaptively so low-priced assets keep precision."""
    if x is None or x == 0:
        return x
    ax = abs(x)
    if ax >= 100:
        return round(x, 2)
    if ax >= 1:
        return round(x, 4)
    if ax >= 0.01:
        return round(x, 6)
    if ax >= 0.0001:
        return round(x, 8)
    return round(x, 10)


# ======================== کندل‌ها ========================
def fetch_okx_candles(symbol: str, timeframe: str, custom_limit: int = None):
    okx_symbol = to_okx_symbol(symbol)
    bar_map = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"}
    if timeframe not in bar_map:
        raise ValueError(f"Unsupported candle timeframe: {timeframe}")

    bar = bar_map[timeframe]
    limit = (
        custom_limit if custom_limit is not None else CANDLE_LIMITS.get(timeframe, 200)
    )
    if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
        raise ValueError("Candle limit must be a positive integer")

    # OKX V5 returns candles newest-first. `after` requests older candles;
    # `before` is for moving toward newer candles and is not used here.
    page_size = 100
    url = (
        f"{OKX_BASE}/api/v5/market/candles?instId={okx_symbol}"
        f"&bar={bar}&limit={page_size}"
    )
    candles_by_ts = {}
    seen_page_fingerprints = set()
    after_ts = None

    while len(candles_by_ts) < limit:
        res = safe_fetch(url)
        if not isinstance(res, dict) or str(res.get("code")) != "0":
            reason = "API/network failure or non-zero OKX code"
            log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
            raise RuntimeError(f"Incomplete OKX candle history: {reason}")

        rows = res.get("data")
        if not isinstance(rows, list):
            reason = "response data is not a list"
            log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
            raise RuntimeError(f"Incomplete OKX candle history: {reason}")

        # An empty, successful page is the only natural end-of-history signal.
        if not rows:
            break
        if len(rows) > page_size:
            reason = "page contains more rows than the requested limit"
            log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
            raise RuntimeError(f"Incomplete OKX candle history: {reason}")

        page_timestamps = []
        page_new_count = 0
        previous_page_ts = None

        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 9:
                reason = "malformed candle row"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")

            try:
                ts_ms = _parse_okx_timestamp_ms(row[0])
            except (TypeError, ValueError, OverflowError):
                reason = "invalid candle timestamp"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")

            if ts_ms <= 0:
                reason = "non-positive candle timestamp"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")

            # API order is descending by timestamp (newest first).
            if previous_page_ts is not None and ts_ms > previous_page_ts:
                reason = "API candle page is not newest-first"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")
            previous_page_ts = ts_ms
            page_timestamps.append(ts_ms)

            existing = candles_by_ts.get(ts_ms)
            if existing is not None:
                if tuple(map(str, existing)) != tuple(map(str, row)):
                    reason = "conflicting candle rows share the same timestamp"
                    log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                    raise RuntimeError(f"Incomplete OKX candle history: {reason}")
                continue

            candles_by_ts[ts_ms] = row
            page_new_count += 1

        fingerprint = tuple(page_timestamps)
        if fingerprint in seen_page_fingerprints:
            reason = "repeated candle page"
            log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
            raise RuntimeError(f"Incomplete OKX candle history: {reason}")
        seen_page_fingerprints.add(fingerprint)

        oldest_ts = page_timestamps[-1]
        if after_ts is not None:
            if page_timestamps[0] > after_ts:
                reason = "history-candles returned data newer than the after cursor"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")
            if oldest_ts >= after_ts or page_new_count == 0:
                reason = "candle cursor did not move to older unique data"
                log(f"⚠️ Candle pagination failed ({timeframe}): {reason}")
                raise RuntimeError(f"Incomplete OKX candle history: {reason}")

        if len(candles_by_ts) >= limit:
            break

        after_ts = oldest_ts
        url = (
            f"{OKX_BASE}/api/v5/market/history-candles?instId={okx_symbol}"
            f"&bar={bar}&limit={page_size}&after={after_ts}"
        )
        time.sleep(0.2)

    # Keep exactly the requested number of newest unique candles.
    selected = sorted(candles_by_ts.items(), key=lambda item: item[0])[-limit:]
    out = []
    previous_ts = None
    interval_ms = CANDLE_INTERVAL_MS[timeframe]

    for ts_ms, c in selected:
        if not _is_candle_timestamp_aligned(ts_ms, timeframe):
            raise RuntimeError(
                f"Invalid {timeframe} candle timestamp boundary: {ts_ms}"
            )

        if previous_ts is not None and ts_ms - previous_ts != interval_ms:
            raise RuntimeError(
                f"Incomplete {timeframe} candle series: timestamp gap detected"
            )

        try:
            open_price = float(c[1])
            high = float(c[2])
            low = float(c[3])
            close = float(c[4])
            volume = float(c[6])  # volCcy = base-asset volume
            quote_volume = float(c[7])  # volCcyQuote = quote-asset volume
            confirm = str(c[8]).strip()
        except (TypeError, ValueError, OverflowError, IndexError) as exc:
            raise RuntimeError(
                f"Invalid {timeframe} candle numeric field: {exc}"
            ) from exc

        if any(
            not math.isfinite(value) or value <= 0
            for value in (open_price, high, low, close)
        ):
            raise RuntimeError(
                f"Invalid {timeframe} candle: OHLC must be finite and positive"
            )

        if high < max(open_price, close) or low > min(open_price, close) or high < low:
            raise RuntimeError(f"Invalid {timeframe} candle: OHLC relationship")

        if (
            not math.isfinite(volume)
            or volume < 0
            or not math.isfinite(quote_volume)
            or quote_volume < 0
        ):
            raise RuntimeError(
                f"Invalid {timeframe} candle: volume must be finite and non-negative"
            )

        if (volume == 0) != (quote_volume == 0):
            raise RuntimeError(
                f"Invalid {timeframe} candle: base/quote volume mismatch"
            )

        if confirm not in ("0", "1"):
            raise RuntimeError(f"Invalid {timeframe} candle confirm flag")

        try:
            candle_time = to_iso(ts_ms)
        except (OverflowError, OSError, ValueError) as exc:
            raise RuntimeError(
                f"Invalid {timeframe} candle timestamp: {exc}"
            ) from exc

        candle = {
            "time": candle_time,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
            "quote_volume": quote_volume,
            "is_closed": confirm == "1",
        }
        _validated_candle_values(candle, require_quote_volume=True)
        out.append(candle)
        previous_ts = ts_ms

    return out


# ======================== تریدها ========================
def fetch_okx_trades(symbol: str, target_limit: int = 50000, contract_spec=None):
    if not isinstance(contract_spec, dict) or not contract_spec:
        return [], [], False
    if (
        not isinstance(target_limit, int)
        or isinstance(target_limit, bool)
        or target_limit <= 0
    ):
        return [], [], False

    okx_symbol = to_okx_symbol(symbol)
    page_size = 100
    trades_by_id = {}
    seen_page_fingerprints = set()
    after_id = None
    after_id_num = None
    after_ts = None

    def unavailable(reason):
        log(f"⚠️ Trade history incomplete; trade-derived data unavailable: {reason}")
        return [], [], False

    while len(trades_by_id) < target_limit:
        url = (
            f"{OKX_BASE}/api/v5/market/history-trades"
            f"?instId={okx_symbol}&limit={page_size}"
        )
        if after_id is not None:
            url += f"&after={after_id}"

        try:
            res = safe_fetch(url)
        except Exception as exc:
            return unavailable(f"request exception: {exc}")

        if not isinstance(res, dict) or str(res.get("code")) != "0":
            return unavailable("API/network failure or non-zero OKX code")

        rows = res.get("data")
        if not isinstance(rows, list):
            return unavailable("response data is not a list")
        if not rows:
            # A successful empty page means the available history has ended.
            break
        if len(rows) > page_size:
            return unavailable("page contains more rows than the requested limit")

        page_ids = []
        page_id_numbers = []
        page_new_count = 0
        previous_id_num = None
        previous_ts = None

        for row in rows:
            if not isinstance(row, dict):
                return unavailable("malformed trade row")

            try:
                trade_id = str(row["tradeId"]).strip()
                trade_id_num = int(trade_id)
                ts_ms = int(row["ts"])
                if not trade_id or trade_id_num <= 0 or ts_ms <= 0:
                    raise ValueError("invalid trade ID or timestamp")
            except (KeyError, TypeError, ValueError, OverflowError):
                return unavailable("missing or invalid trade ID/timestamp")

            # OKX history-trades is newest-first; `after` pages toward older IDs.
            if previous_id_num is not None and trade_id_num > previous_id_num:
                return unavailable("API trade page is not newest-first by tradeId")
            if previous_ts is not None and ts_ms > previous_ts:
                return unavailable("API trade page is not newest-first by timestamp")
            if after_id_num is not None and trade_id_num > after_id_num:
                return unavailable("history-trades returned an ID newer than the after cursor")

            previous_id_num = trade_id_num
            previous_ts = ts_ms
            page_ids.append(trade_id_num)
            page_id_numbers.append(trade_id_num)

            try:
                signature = (
                    str(row["ts"]),
                    str(row["px"]),
                    str(row["sz"]),
                    str(row["side"]),
                )
                existing = trades_by_id.get(trade_id_num)
                if existing is not None:
                    if existing["signature"] != signature:
                        return unavailable("same tradeId returned with conflicting data")
                    continue

                price = float(row["px"])
                contracts = float(row["sz"])
                side = row["side"]
                if (
                    not math.isfinite(price)
                    or price <= 0
                    or not math.isfinite(contracts)
                    or contracts <= 0
                    or side not in ("buy", "sell")
                ):
                    return unavailable("invalid trade price, size, or side")

                amount = contracts_to_base_qty(price, contracts, contract_spec)
                if amount is None or not math.isfinite(amount) or amount <= 0:
                    return unavailable("contract-to-base conversion failed")

                quote = price * amount
                if not math.isfinite(quote) or quote <= 0:
                    return unavailable("invalid converted trade notional")

                trades_by_id[trade_id_num] = {
                    "signature": signature,
                    "sort_key": (ts_ms, trade_id_num),
                    "trade": {
                        "time": to_iso(ts_ms),
                        "price": price,
                        "amount": amount,
                        "quote": quote,
                        "side": side,
                    },
                }
                page_new_count += 1

            except (KeyError, TypeError, ValueError, OverflowError):
                return unavailable("malformed trade fields")

        fingerprint = tuple(page_ids)
        if fingerprint in seen_page_fingerprints:
            return unavailable("repeated full trade page")
        seen_page_fingerprints.add(fingerprint)

        oldest_id_num = page_id_numbers[-1]
        oldest_id = str(oldest_id_num)
        oldest_ts = int(rows[-1]["ts"])

        if after_id_num is not None:
            if page_id_numbers[0] > after_id_num:
                return unavailable("trade page is newer than its after cursor")
            if oldest_id_num >= after_id_num or page_new_count == 0:
                return unavailable("trade cursor did not move to older unique trades")
            if after_ts is not None and int(rows[0]["ts"]) > after_ts:
                return unavailable("trade timestamps did not move backward")

        after_id = oldest_id
        after_id_num = oldest_id_num
        after_ts = oldest_ts

        if len(trades_by_id) < target_limit:
            time.sleep(0.1)

    if not trades_by_id:
        log("⚠️ No valid trade sample; trade-derived data unavailable.")
        return [], [], False

    ordered_records = sorted(
        trades_by_id.values(), key=lambda item: item["sort_key"]
    )
    all_trades = [item["trade"] for item in ordered_records[-target_limit:]]

    whales = [
        t for t in all_trades
        if t["quote"] >= WHALE_THRESHOLD_LOW
    ]

    return all_trades, whales, True


# ======================== عمق بازار ========================
def _normalize_orderbook_levels(levels, side):
    """Validate OKX price ordering and normalize [price, base_qty] rows."""
    if side not in ("bid", "ask") or not isinstance(levels, list) or not levels:
        return None

    normalized = []
    previous_price = None

    for level in levels:
        if not isinstance(level, (list, tuple)) or len(level) < 2:
            return None

        try:
            price = float(level[0])
            qty = float(level[1])
        except (TypeError, ValueError, OverflowError):
            return None

        if (
            not math.isfinite(price)
            or price <= 0
            or not math.isfinite(qty)
            or qty <= 0
            or not math.isfinite(price * qty)
        ):
            return None

        if previous_price is not None:
            if side == "bid" and price >= previous_price:
                return None
            if side == "ask" and price <= previous_price:
                return None

        normalized.append([price, qty])
        previous_price = price

    return normalized


def fetch_okx_orderbook(symbol: str, contract_spec=None):
    if not isinstance(contract_spec, dict) or not contract_spec:
        return None

    okx_symbol = to_okx_symbol(symbol)
    url = f"{OKX_BASE}/api/v5/market/books?instId={okx_symbol}&sz={ORDERBOOK_LIMIT}"
    data = safe_fetch(url)

    if not isinstance(data, dict) or str(data.get("code")) != "0":
        return None

    rows = data.get("data")
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None

    book = rows[0]

    def convert_levels(raw_levels):
        if not isinstance(raw_levels, list) or not raw_levels:
            return None

        result = []
        for level in raw_levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                return None

            try:
                price = float(level[0])
                contracts = float(level[1])

                if (
                    not math.isfinite(price)
                    or price <= 0
                    or not math.isfinite(contracts)
                    or contracts < 0
                ):
                    return None

                if contracts == 0:
                    continue

                qty = contracts_to_base_qty(price, contracts, contract_spec)
                if qty is None or not math.isfinite(qty) or qty <= 0:
                    return None

                result.append([price, qty])

            except (TypeError, ValueError, OverflowError):
                return None

        return result

    bids = _normalize_orderbook_levels(convert_levels(book.get("bids")), "bid")
    asks = _normalize_orderbook_levels(convert_levels(book.get("asks")), "ask")

    if not bids or not asks:
        return None

    # A REST snapshot must not be crossed. A locked book (equal best prices)
    # is retained because the analysis prompt explicitly permits ask == bid.
    if bids[0][0] > asks[0][0]:
        return None

    # OKX books.ts is a millisecond timestamp. Invalid timestamps do not
    # invalidate otherwise valid depth; they remain freshness=UNAVAILABLE.
    try:
        snapshot_ts_ms = _parse_okx_timestamp_ms(book.get("ts"))
    except (TypeError, ValueError, OverflowError):
        snapshot_ts_ms = None

    return {"bids": bids, "asks": asks, "ts": snapshot_ts_ms}


# ======================== Open Interest (همگام‌سازی کامل واحد) ========================
def fetch_okx_open_interest_current(symbol: str, history_5m=None):
    now_ms = int(time.time() * 1000)

    # Prefer the newest closed and fresh 5m Rubik record. The newest row
    # may still be forming, so walk backward until a valid closed row is found.
    if isinstance(history_5m, list) and history_5m:
        for candidate in reversed(history_5m):
            try:
                if not isinstance(candidate, dict):
                    continue

                oi_usd = float(candidate["oi_usd"])
                oi_time = candidate["time"]
                close_ms = parse_iso(oi_time) + 300_000
                age_ms = now_ms - close_ms

                if (
                    math.isfinite(oi_usd)
                    and oi_usd >= 0
                    and 0 <= age_ms <= 300_000
                ):
                    return {
                        "oi_usd": oi_usd,
                        "time": oi_time,
                        "src": "r",
                    }

            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                continue

    # Fallback: instrument-specific public OI snapshot.
    okx_symbol = to_okx_symbol(symbol)
    url = f"{OKX_BASE}/api/v5/public/open-interest?instId={okx_symbol}"
    data = safe_fetch(url)

    if not data or data.get("code") != "0" or not data.get("data"):
        return None

    try:
        d = data["data"][0]
        oi_usd = float(d["oiUsd"])
        ts_ms = int(d["ts"])
        age_ms = now_ms - ts_ms

        if (
            not math.isfinite(oi_usd)
            or oi_usd < 0
            or ts_ms <= 0
            or not 0 <= age_ms <= 300_000
        ):
            return None

        return {
            "oi_usd": oi_usd,
            "time": to_iso(ts_ms),
            "src": "p",
        }

    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None


def fetch_okx_open_interest_hist(symbol: str, period: str, limit: int):
    """
    Return only fully closed, valid OKX Rubik OI intervals in ascending order.
    Row timestamps are interval-open times; oi is USD-denominated.
    """
    base = symbol.replace("USDT", "")
    period_map = {"5m": "5m", "1h": "1H", "1d": "1D"}
    interval_ms_map = {
        "5m": CANDLE_INTERVAL_MS["5m"],
        "1h": CANDLE_INTERVAL_MS["1h"],
        "1d": CANDLE_INTERVAL_MS["1d"],
    }

    if period not in period_map or not isinstance(limit, int) or limit <= 0:
        return []

    p = period_map[period]
    url = (
        f"{OKX_BASE}/api/v5/rubik/stat/contracts/"
        f"open-interest-volume?ccy={base}&period={p}"
    )

    # Use request-start time: a period that closes while the request is
    # in flight was not yet closed when this history snapshot was requested.
    request_started_ms = int(time.time() * 1000)
    data = safe_fetch(url)

    if not isinstance(data, dict) or data.get("code") != "0":
        return []

    raw = data.get("data")

    if not isinstance(raw, list):
        return []

    interval_ms = interval_ms_map[period]
    records = {}

    for row in raw:
        if not isinstance(row, (list, tuple)) or len(row) < 2:
            continue

        try:
            ts_ms = _parse_okx_timestamp_ms(row[0])
            oi_usd = float(row[1])

            if (
                not _is_candle_timestamp_aligned(ts_ms, period)
                or ts_ms + interval_ms > request_started_ms
                or not math.isfinite(oi_usd)
                or oi_usd < 0
            ):
                continue

            record_time = to_iso(ts_ms)

        except (TypeError, ValueError, OverflowError, OSError):
            continue

        records[ts_ms] = {
            "time": record_time,
            "oi_usd": oi_usd,
        }

    sorted_times = sorted(records)

    return [
        records[ts]
        for ts in sorted_times[-limit:]
    ]

# ======================== Funding ========================
def fetch_okx_funding_history(symbol: str, limit: int):
    if not isinstance(limit, int) or limit <= 0:
        return []

    okx_symbol = to_okx_symbol(symbol)
    url = (
        f"{OKX_BASE}/api/v5/public/funding-rate-history"
        f"?instId={okx_symbol}&limit={limit}"
    )

    data = safe_fetch(url)

    if not isinstance(data, dict) or data.get("code") != "0":
        return []

    raw = data.get("data")

    if not isinstance(raw, list):
        return []

    records = {}

    for row in raw:
        if not isinstance(row, dict):
            continue

        try:
            ts_ms = int(row["fundingTime"])
            rate = float(row["fundingRate"])

            if (
                ts_ms <= 0
                or not math.isfinite(rate)
            ):
                continue

            record_time = to_iso(ts_ms)

        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue

        records[ts_ms] = {
            "time": record_time,
            "rate": rate,
        }

    sorted_times = sorted(records)

    return [
        records[ts]
        for ts in sorted_times[-limit:]
    ]

def fetch_okx_funding_current(symbol: str):
    okx_symbol = to_okx_symbol(symbol)
    url = f"{OKX_BASE}/api/v5/public/funding-rate?instId={okx_symbol}"
    data = safe_fetch(url)
    response_received_at = datetime.now(timezone.utc)

    if not isinstance(data, dict) or data.get("code") != "0":
        return None

    rows = data.get("data")
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None

    d = rows[0]
    result = {}

    try:
        raw_rate = float(d["fundingRate"])
        prev_ms = _parse_okx_timestamp_ms(d["prevFundingTime"])
        next_ms = _parse_okx_timestamp_ms(d["nextFundingTime"])

        interval_ms = next_ms - prev_ms

        if (
            math.isfinite(raw_rate)
            and 0 < interval_ms <= 24 * 60 * 60 * 1000
        ):
            rate_8h = raw_rate * (8 * 60 * 60 * 1000 / interval_ms)

            if math.isfinite(rate_8h):
                result["current"] = rate_8h

    except (KeyError, TypeError, ValueError, OverflowError):
        pass

    try:
        next_ms = _parse_okx_timestamp_ms(d["nextFundingTime"])
        result["next_funding_time"] = to_iso(next_ms)

    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        pass

    # This is the local collector's response-receipt time, NOT an OKX
    # funding-period timestamp or an exchange-generated snapshot timestamp.
    if result:
        result["observed_at"] = response_received_at.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")
        return result

    return None

# ======================== Long/Short (Global + Top Trader جدا) ========================
def _parse_ls_data(raw_data, period, request_started_ms=None):
    if not isinstance(raw_data, list):
        return []

    source_period = "5m" if period == "15m" else period
    source_interval_ms = CANDLE_INTERVAL_MS.get(source_period)
    if source_interval_ms is None:
        return []

    records = {}

    for d in raw_data:
        if not isinstance(d, (list, tuple)) or len(d) < 2:
            continue

        try:
            ts_ms = int(d[0])
            ratio = float(d[1])

            if (
                ts_ms <= 0
                or not math.isfinite(ratio)
                or ratio < 0
                or (
                    request_started_ms is not None
                    and ts_ms + source_interval_ms > request_started_ms
                )
            ):
                continue

            long_ = ratio / (1.0 + ratio)
            short = 1.0 / (1.0 + ratio)

            records[ts_ms] = {
                "time": to_iso(ts_ms),
                "long": long_,
                "short": short,
                "ratio": ratio,
            }

        except (TypeError, ValueError, OverflowError, OSError):
            continue

    res = [records[ts] for ts in sorted(records)]

    if period == "15m":
        agg = []

        for bucket_ms, chunk in iter_complete_15m_groups(res):
            
            long_avg = sum(c["long"] for c in chunk) / 3
            short_avg = sum(c["short"] for c in chunk) / 3

            if (
                not math.isfinite(long_avg)
                or not math.isfinite(short_avg)
                or long_avg < 0
                or short_avg <= 0
            ):
                continue

            ratio_avg = long_avg / short_avg

            if not math.isfinite(ratio_avg):
                continue

            agg.append({
                "time": to_iso(bucket_ms),
                "long": long_avg,
                "short": short_avg,
                "ratio": ratio_avg,
            })


        return agg

    return res


def fetch_okx_global_ls(symbol: str, period: str, limit: int):
    base = symbol.replace("USDT", "")
    period_map = {"5m": "5m", "15m": "5m", "1h": "1H"}
    p = period_map[period]
    url = f"{OKX_BASE}/api/v5/rubik/stat/contracts/long-short-account-ratio?ccy={base}&period={p}"
    request_started_ms = int(time.time() * 1000)
    data = safe_fetch(url)
    if not data or data.get("code") != "0" or not data.get("data"):
        return []
    res = _parse_ls_data(data["data"], period, request_started_ms)
    return res[-limit:] if limit else res


def fetch_okx_top_trader_ls(symbol: str, period: str, limit: int):
    okx_symbol = to_okx_symbol(symbol)
    period_map = {"5m": "5m", "15m": "5m", "1h": "1H"}
    p = period_map[period]
    url = (
        f"{OKX_BASE}/api/v5/rubik/stat/contracts/"
        f"long-short-account-ratio-contract-top-trader?instId={okx_symbol}&period={p}"
    )
    request_started_ms = int(time.time() * 1000)
    data = safe_fetch(url)
    if not data or data.get("code") != "0" or not data.get("data"):
        return []
    res = _parse_ls_data(data["data"], period, request_started_ms)
    return res[-limit:] if limit else res


# ======================== Taker Volume ========================
def fetch_okx_taker_volume(symbol: str, period: str, limit: int):
    base = symbol.replace("USDT", "")
    period_map = {"5m": "5m", "15m": "5m", "1h": "1H"}

    if period not in period_map or not isinstance(limit, int) or limit <= 0:
        return []

    p = period_map[period]

    url = (
        f"{OKX_BASE}/api/v5/rubik/stat/taker-volume"
        f"?ccy={base}&instType=CONTRACTS&period={p}"
    )

    source_period = "5m" if period == "15m" else period
    source_interval_ms = CANDLE_INTERVAL_MS.get(source_period)
    if source_interval_ms is None:
        return []

    request_started_ms = int(time.time() * 1000)
    data = safe_fetch(url)

    if not isinstance(data, dict) or data.get("code") != "0":
        return []

    raw = data.get("data")

    if not isinstance(raw, list):
        return []

    def make_row(ts, buy, sell):
        row = {
            "time": to_iso(ts),
            "buy_vol": buy,
            "sell_vol": sell,
        }

        if sell > 0:
            ratio = buy / sell

            if math.isfinite(ratio):
                row["ratio"] = ratio

        elif buy > 0:
            row["ratio"] = "INF"

        return row

    records = {}

    for d in raw:
        if not isinstance(d, (list, tuple)) or len(d) < 3:
            continue

        try:
            ts = int(d[0])
            sell = float(d[1])
            buy = float(d[2])

            if (
                ts <= 0
                or ts + source_interval_ms > request_started_ms
                or not math.isfinite(buy)
                or not math.isfinite(sell)
                or buy < 0
                or sell < 0
                or not math.isfinite(buy + sell)
            ):
                continue

            records[ts] = (buy, sell)

        except (TypeError, ValueError, OverflowError, OSError):
            continue

    res = [
        make_row(ts, buy, sell)
        for ts, (buy, sell) in sorted(records.items())
    ]

    if period == "15m":
        agg = []

        for bucket_ms, chunk in iter_complete_15m_groups(res):
            buy = sum(c["buy_vol"] for c in chunk)
            sell = sum(c["sell_vol"] for c in chunk)

            if (
                not math.isfinite(buy)
                or not math.isfinite(sell)
                or buy < 0
                or sell < 0
            ):
                continue

            agg.append(make_row(bucket_ms, buy, sell))

        return agg[-limit:]

    return res[-limit:]

# ======================== Ticker / Mark / Index ========================
def fetch_okx_ticker(symbol: str):
    okx_symbol = to_okx_symbol(symbol)
    data = safe_fetch(f"{OKX_BASE}/api/v5/market/ticker?instId={okx_symbol}")
    return (
        data["data"][0]
        if data and data.get("code") == "0" and data.get("data")
        else None
    )


def build_ticker_24h(ticker):
    """Return validated compact ticker fields with the source snapshot time."""
    if not isinstance(ticker, dict):
        return None

    result = {}
    values = {}

    # OKX market ticker `ts` is the source observation/generation timestamp.
    # Preserve it in UTC so downstream analysis can assess freshness against
    # metadata.timestamp instead of assuming every endpoint was simultaneous.
    try:
        ticker_ts_ms = _parse_okx_timestamp_ms(ticker.get("ts"))
        result["snapshot_time"] = to_iso(ticker_ts_ms)
    except (TypeError, ValueError, OverflowError, OSError):
        pass

    for output_key, source_key in (
        ("last", "last"),
        ("high", "high24h"),
        ("low", "low24h"),
    ):
        try:
            value = float(ticker[source_key])
            if math.isfinite(value) and value > 0:
                values[output_key] = value
                result[output_key] = value
        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    try:
        open_24h = float(ticker["open24h"])
        last = values.get("last")

        if last is not None and math.isfinite(open_24h) and open_24h > 0:
            change_pct = ((last - open_24h) / open_24h) * 100

            if math.isfinite(change_pct):
                result["price_change_pct"] = change_pct

    except (KeyError, TypeError, ValueError, OverflowError):
        pass

    return result or None


def fetch_okx_mark_price(symbol: str):
    okx_symbol = to_okx_symbol(symbol)
    data = safe_fetch(f"{OKX_BASE}/api/v5/public/mark-price?instId={okx_symbol}")
    return (
        data["data"][0]
        if data and data.get("code") == "0" and data.get("data")
        else None
    )


def fetch_okx_index_price(symbol: str):
    okx_symbol = to_okx_symbol(symbol)
    data = safe_fetch(
        f"{OKX_BASE}/api/v5/market/index-tickers?instId={okx_symbol.replace('-SWAP','')}"
    )
    return (
        data["data"][0]
        if data and data.get("code") == "0" and data.get("data")
        else None
    )


def build_premium_index(mark_price, index_price):
    """Keep valid mark/index prices and their independent source timestamps."""
    if not isinstance(mark_price, dict):
        return None

    try:
        mark_value = float(mark_price.get("markPx"))
        if not math.isfinite(mark_value) or mark_value <= 0:
            return None
    except (TypeError, ValueError, OverflowError):
        return None

    premium = {"mark_price": mark_value}

    # Preserve the endpoint-provided observation timestamp when valid.
    # Missing/invalid timestamps stay omitted; never substitute collection time.
    try:
        mark_ts_ms = _parse_okx_timestamp_ms(mark_price.get("ts"))
        premium["mark_snapshot_time"] = to_iso(mark_ts_ms)
    except (TypeError, ValueError, OverflowError, OSError):
        pass

    if isinstance(index_price, dict):
        try:
            index_value = float(index_price.get("idxPx"))
            if math.isfinite(index_value) and index_value > 0:
                premium["index_price"] = index_value

                try:
                    index_ts_ms = _parse_okx_timestamp_ms(index_price.get("ts"))
                    premium["index_snapshot_time"] = to_iso(index_ts_ms)
                except (TypeError, ValueError, OverflowError, OSError):
                    pass
        except (TypeError, ValueError, OverflowError):
            pass

    return premium


# ======================== Dominance ========================

def _filter_closed_dominance_candles(payload, request_started_ms: int):
    """Keep only valid UTC 1h/4h candles closed before the request cutoff.

    The dominance proxy uses candle OPEN timestamps. This was verified by
    repeated raw captures: the 14:00 1h and 12:00 4h bars changed while those
    intervals were still in progress. The close guard is intentionally
    conservative to account for the ~96s HTTP Date/collector-clock offset
    observed in those captures.
    """
    if not isinstance(payload, dict):
        return payload

    series = payload.get("data")
    if not isinstance(series, dict):
        return payload

    for timeframe, interval_ms in DOMINANCE_INTERVAL_MS.items():
        timeframe_data = series.get(timeframe)
        if not isinstance(timeframe_data, dict):
            continue

        candles = timeframe_data.get("candles")
        if not isinstance(candles, list):
            continue

        closed_candles = []
        previous_ts_ms = None
        invalid_series = False

        for candle in candles:
            if not isinstance(candle, dict):
                invalid_series = True
                break

            raw_time = candle.get("time")
            if not isinstance(raw_time, str) or not raw_time.strip():
                invalid_series = True
                break

            try:
                candle_dt = datetime.fromisoformat(
                    raw_time.strip().replace("Z", "+00:00")
                )
                if candle_dt.tzinfo is None:
                    raise ValueError("Dominance timestamp has no timezone")
                candle_ts_ms = int(candle_dt.timestamp() * 1000)
                close = float(candle["close"])
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                invalid_series = True
                break

            if (
                candle_ts_ms <= 0
                or candle_ts_ms % interval_ms != 0
                or not math.isfinite(close)
                or close <= 0
            ):
                invalid_series = True
                break

            if previous_ts_ms is not None and candle_ts_ms <= previous_ts_ms:
                invalid_series = True
                break
            previous_ts_ms = candle_ts_ms

            candle_close_ms = candle_ts_ms + interval_ms
            if candle_close_ms + DOMINANCE_CLOSE_GUARD_MS < request_started_ms:
                closed_candles.append(candle)

        if invalid_series:
            timeframe_data["candles"] = []
            log(
                f"⚠️ USDT.D {timeframe} history marked UNAVAILABLE: "
                "invalid timestamp, close, alignment, or chronology."
            )
        else:
            timeframe_data["candles"] = closed_candles
            timeframe_data["count"] = len(closed_candles)

    return payload


def fetch_dominance(symbol: str, timeframes: list, limit: int):
    url = (
        f"{DOMINANCE_API_URL}?symbol={symbol}"
        f"&timeframes={','.join(timeframes)}&limit={limit}"
    )

    # Use request-start time, not the later final-JSON timestamp. This avoids
    # admitting a bar that was still forming when its source was requested.
    request_started_ms = int(time.time() * 1000)
    data = safe_fetch(url, timeout=DOMINANCE_TIMEOUT)

    if not isinstance(data, dict) or not isinstance(data.get("data"), dict):
        return None

    return _filter_closed_dominance_candles(data, request_started_ms)

# ======================== محاسبات ========================
def compute_cvd(trades, cvd_10s=None):
    if not isinstance(trades, list) or not trades:
        return None

    buy = 0.0
    sell = 0.0

    for t in trades:
        try:
            quote = float(t["quote"])
            side = t["side"]

            if (
                not math.isfinite(quote)
                or quote <= 0
                or side not in ("buy", "sell")
            ):
                return None

            if side == "buy":
                buy += quote
            else:
                sell += quote

        except (KeyError, TypeError, ValueError, OverflowError):
            return None

    cvd = buy - sell

    if not math.isfinite(buy) or not math.isfinite(sell):
        return None

    result = {
        "total_buy_volume": buy,
        "total_sell_volume": sell,
    }

    # Include the initial zero anchor in cumulative CVD extrema.
    if isinstance(cvd_10s, list) and cvd_10s:
        values = [0.0]

        for bucket in cvd_10s:
            try:
                value = float(bucket["cvd_cum"])

                if not math.isfinite(value):
                    return None

                values.append(value)

            except (KeyError, TypeError, ValueError, OverflowError):
                return None

        result["cvd_min"] = min(values)
        result["cvd_max"] = max(values)

    return result


def aggregate_cvd_10s(trades, window_ms=10000, closed_before_ms=None):
    if not trades:
        return []
    buckets = {}
    cum = 0.0
    for t in trades:
        ts = parse_iso(t["time"])
        bs = (ts // window_ms) * window_ms
        if bs not in buckets:
            buckets[bs] = {"buy": 0.0, "sell": 0.0, "count": 0}
        if t["side"] == "buy":
            buckets[bs]["buy"] += t["quote"]
            cum += t["quote"]
        else:
            buckets[bs]["sell"] += t["quote"]
            cum -= t["quote"]
        buckets[bs]["count"] += 1
        buckets[bs]["cvd_cum"] = cum

    out = []
    for bs in sorted(buckets.keys()):
        if closed_before_ms is not None and bs + window_ms > closed_before_ms:
            continue
        b = buckets[bs]
        out.append(
            {
                "time": to_iso(bs),
                "buy": round(b["buy"]),
                "sell": round(b["sell"]),
                "net": round(b["buy"] - b["sell"]),
                "cvd_cum": round(b["cvd_cum"]),
                "count": b["count"],
            }
        )
    return out
def aggregate_buy_sell_1m(trades, window_ms=60000, closed_before_ms=None):
    if not trades:
        return []
    buckets = {}
    for t in trades:
        ts = parse_iso(t["time"])
        bs = (ts // window_ms) * window_ms
        if bs not in buckets:
            buckets[bs] = {"buy": 0.0, "sell": 0.0, "count": 0}
        if t["side"] == "buy":
            buckets[bs]["buy"] += t["quote"]
        else:
            buckets[bs]["sell"] += t["quote"]
        buckets[bs]["count"] += 1
    out = []
    for bs in sorted(buckets.keys()):
        if closed_before_ms is not None and bs + window_ms > closed_before_ms:
            continue
        b = buckets[bs]
        out.append(
            {
                "time": to_iso(bs),
                "buy": round(b["buy"]),
                "sell": round(b["sell"]),
                "net": round(b["buy"] - b["sell"]),
                "count": b["count"],
            }
        )
    return out


def enrich_candles_with_delta(candles, trades):
    if not candles or not trades or len(candles) < 2:
        return candles

    tf_ms = parse_iso(candles[1]["time"]) - parse_iso(candles[0]["time"])
    if tf_ms <= 0:
        return candles

    valid_trades = []

    for t in trades:
        try:
            ts = parse_iso(t["time"])
            quote = float(t["quote"])

            if math.isfinite(quote) and quote > 0 and t["side"] in ("buy", "sell"):
                valid_trades.append((ts, quote, t["side"]))

        except (KeyError, TypeError, ValueError, OverflowError):
            continue

    if not valid_trades:
        return candles

    first_ts = min(t[0] for t in valid_trades)
    last_ts = max(t[0] for t in valid_trades)

    buckets = {}

    for ts, quote, side in valid_trades:
        bucket = (ts // tf_ms) * tf_ms
        if bucket not in buckets:
            buckets[bucket] = {"buy": 0.0, "sell": 0.0}

        buckets[bucket][side] += quote

    for c in candles:
        for key in ("taker_buy_quote", "delta", "delta_ratio"):
            c.pop(key, None)

        try:
            start = parse_iso(c["time"])
            end = start + tf_ms
        except (KeyError, TypeError, ValueError):
            continue

        # Do not use partially covered candles.
        if first_ts > start or last_ts < end:
            continue

        b = buckets.get(start)
        if not b:
            continue

        buy = b["buy"]
        sell = b["sell"]
        total = buy + sell

        if total <= 0:
            continue

        c["taker_buy_quote"] = round(buy, 2)
        c["delta"] = round(buy - sell, 2)
        c["delta_ratio"] = round((buy - sell) / total, 4)

    return candles


def extract_large_trades(trades, threshold=100000, limit=20):
    if not trades:
        return []
    big = [t for t in trades if t["quote"] >= threshold][-limit:]
    return [
        {
            "time": t["time"],
            "price": t["price"],
            "quote": round(t["quote"]),
            "side": t["side"],
        }
        for t in big
    ]


def classify_whales(trades, low, mid, mega):
    lw = [t for t in trades if t["quote"] >= low]
    mw = [t for t in trades if t["quote"] >= mid]
    gw = [t for t in trades if t["quote"] >= mega]
    return lw, mw, gw


def summarize_whales(lst):
    if lst is None:
        return None
    
    if not lst:
        return {
            "count": 0,
            "buy_count": 0,
            "sell_count": 0,
            "buy_value": 0,
            "sell_value": 0,
            "net_value": 0,
            "trades": [],
        }
    bv = sum(t["quote"] for t in lst if t["side"] == "buy")
    sv = sum(t["quote"] for t in lst if t["side"] == "sell")
    bc = sum(1 for t in lst if t["side"] == "buy")
    sc = sum(1 for t in lst if t["side"] == "sell")
    return {
        "count": len(lst),
        "buy_count": bc,
        "sell_count": sc,
        "buy_value": bv,
        "sell_value": sv,
        "net_value": bv - sv,
        "trades": lst[-50:],
    }


def compute_orderbook_multi(ob, mid):
    if not isinstance(ob, dict):
        return None

    bids = _normalize_orderbook_levels(ob.get("bids"), "bid")
    asks = _normalize_orderbook_levels(ob.get("asks"), "ask")
    if not bids or not asks:
        return None

    best_bid, best_bid_qty = bids[0]
    best_ask, best_ask_qty = asks[0]
    if best_ask < best_bid:
        return None

    calculated_mid = (best_bid + best_ask) / 2
    spread = best_ask - best_bid
    try:
        supplied_mid = float(mid)
    except (TypeError, ValueError, OverflowError):
        return None

    if (
        not math.isfinite(calculated_mid)
        or calculated_mid <= 0
        or not math.isfinite(spread)
        or spread < 0
        or not math.isfinite(supplied_mid)
        or supplied_mid <= 0
        or not math.isclose(supplied_mid, calculated_mid, rel_tol=1e-12, abs_tol=1e-12)
    ):
        return None

    mid = calculated_mid
    levels = [0.001, 0.005, 0.01, 0.02]
    res = {
        "mid_price": mid,
        "spread": spread,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "best_bid_qty": best_bid_qty,
        "best_ask_qty": best_ask_qty,
        "levels": {},
        "bid_walls": [],
        "ask_walls": [],
    }

    for pct in levels:
        up = mid * (1 + pct)
        lo = mid * (1 - pct)
        bid_rows = [(p, q) for p, q in bids if p >= lo]
        ask_rows = [(p, q) for p, q in asks if p <= up]
        bv = sum(p * q for p, q in bid_rows)
        av = sum(p * q for p, q in ask_rows)
        if not math.isfinite(bv) or not math.isfinite(av):
            return None

        gross = bv + av
        if not math.isfinite(gross):
            return None

        res["levels"][f"pct_{pct}"] = {
            "bid_value": bv,
            "ask_value": av,
            "imbalance": bv / gross if gross > 0 else None,
            "bid_levels": len(bid_rows),
            "ask_levels": len(ask_rows),
        }

    upper_wall = mid * 1.01
    lower_wall = mid * 0.99
    for price, qty in bids:
        notional = price * qty
        if price >= lower_wall and notional > 500000:
            res["bid_walls"].append([price, qty, notional])
    for price, qty in asks:
        notional = price * qty
        if price <= upper_wall and notional > 500000:
            res["ask_walls"].append([price, qty, notional])

    res["bid_walls"].sort(key=lambda row: -row[2])
    res["ask_walls"].sort(key=lambda row: -row[2])
    res["bid_walls"] = res["bid_walls"][:20]
    res["ask_walls"] = res["ask_walls"][:20]
    return res


def compute_vwap(candles, n):
    if not isinstance(candles, list):
        return None

    if not isinstance(n, int) or n <= 0:
        return None

    # VWAP 24h requires 96 consecutive closed 15m candles.
    if len(candles) < n:
        return None

    recent = candles[-n:]

    try:
        validated = _validated_candle_series(
            recent, "15m", require_quote_volume=True
        )
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None

    total_quote_volume = 0.0
    total_base_volume = 0.0

    for c in validated:
        base_volume = c["volume"]
        quote_volume = c["quote_volume"]

        if base_volume == 0:
            if quote_volume != 0:
                return None
            continue

        total_base_volume += base_volume
        total_quote_volume += quote_volume

        if (
            not math.isfinite(total_base_volume)
            or not math.isfinite(total_quote_volume)
        ):
            return None

    if total_base_volume <= 0:
        return None

    vwap = total_quote_volume / total_base_volume

    return vwap if math.isfinite(vwap) and vwap > 0 else None


def compute_atr(candles, period=14):
    if (
        not isinstance(period, int)
        or isinstance(period, bool)
        or period <= 0
        or not isinstance(candles, list)
        or len(candles) < period + 1
    ):
        return None

    # All source bars must be valid and consecutive; never bridge bad candles.
    timeframe = _infer_candle_timeframe(candles)
    if timeframe is None:
        return None

    try:
        validated = _validated_candle_series(candles, timeframe)
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None

    trs = []
    for i in range(1, len(validated)):
        h, l, pc = (
            validated[i]["high"],
            validated[i]["low"],
            validated[i - 1]["close"],
        )
        tr = max(h - l, abs(h - pc), abs(l - pc))
        if not math.isfinite(tr) or tr < 0:
            return None
        trs.append(tr)

    atr = sum(trs[:period]) / period
    for i in range(period, len(trs)):
        atr = (atr * (period - 1) + trs[i]) / period
    last_close = validated[-1]["close"]
    if not math.isfinite(atr) or atr < 0:
        return None

    return {
        "atr": round(atr, 8),
        "atr_pct": round(atr / last_close * 100, 4) if last_close > 0 else None,
        "period": period,
    }


def compute_pdh_pdl(candles_1d, current_candle=None):
    if not candles_1d:
        return None

    try:
        validated_daily = _validated_candle_series(candles_1d, "1d")
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None

    prev = validated_daily[-1]
    current = None
    if current_candle is not None:
        try:
            current = _validated_candle_values(current_candle)
            if not _is_candle_timestamp_aligned(current["ts_ms"], "1d"):
                current = None
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            current = None

    return {
        "pdh": prev["high"],
        "pdl": prev["low"],
        "prev_close": prev["close"],
        "current_day_high": current["high"] if current else None,
        "current_day_low": current["low"] if current else None,
        "current_day_open": current["open"] if current else None,
    }


def compute_vp(candles, bins=50, value_area_pct=0.7):
    if not isinstance(candles, list) or not candles:
        return None

    if not isinstance(bins, int) or bins <= 0:
        return None

    try:
        value_area_pct = float(value_area_pct)
    except (TypeError, ValueError, OverflowError):
        return None

    if (
        not math.isfinite(value_area_pct)
        or not 0 < value_area_pct <= 1
    ):
        return None

    timeframe = _infer_candle_timeframe(candles)
    if timeframe is None:
        return None

    try:
        validated = _validated_candle_series(candles, timeframe)
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None

    valid_candles = [
        {"low": c["low"], "high": c["high"], "volume": c["volume"]}
        for c in validated
    ]

    mn = min(c["low"] for c in valid_candles)
    mx = max(c["high"] for c in valid_candles)

    if not math.isfinite(mn) or not math.isfinite(mx) or mx <= mn:
        return None

    bs = (mx - mn) / bins
    profile = [0.0] * bins

    for c in valid_candles:
        lb = max(0, min(bins - 1, int((c["low"] - mn) / bs)))
        hb = max(0, min(bins - 1, int((c["high"] - mn) / bs)))

        if hb < lb:
            return None

        vpb = c["volume"] / (hb - lb + 1)

        for i in range(lb, hb + 1):
            profile[i] += vpb

    if any(not math.isfinite(v) or v < 0 for v in profile):
        return None

    total = sum(profile)

    if not math.isfinite(total) or total <= 0:
        return None

    poc_idx = profile.index(max(profile))
    poc = mn + (poc_idx + 0.5) * bs

    target = total * value_area_pct
    cum = profile[poc_idx]
    lo = hi = poc_idx

    while cum < target and (lo > 0 or hi < bins - 1):
        lv = profile[lo - 1] if lo > 0 else -1
        hv = profile[hi + 1] if hi < bins - 1 else -1

        if hv >= lv:
            hi += 1
            cum += profile[hi]
        else:
            lo -= 1
            cum += profile[lo]

    val = mn + lo * bs
    vah = mn + (hi + 1) * bs
    avg = total / bins

    hvn = [
        {"price": round(mn + (i + 0.5) * bs, 6), "volume": profile[i]}
        for i in range(bins)
        if profile[i] > avg * 1.5
    ]

    lvn = [
        {"price": round(mn + (i + 0.5) * bs, 6), "volume": profile[i]}
        for i in range(bins)
        if 0 < profile[i] < avg * 0.3
    ]

    hvn.sort(key=lambda x: -x["volume"])
    lvn.sort(key=lambda x: x["volume"])

    return {
        "method": "uniform_hl_range_estimate",
        "poc": round(poc, 6),
        "vah": round(vah, 6),
        "val": round(val, 6),
        "total_volume": total,
        "price_range": {"min": mn, "max": mx, "bins": bins, "bin_size": bs},
        "hvn": hvn[:12],
        "lvn": lvn[:12],
    }


def detect_large_trade_clusters(trades, min_quote=20000, window_ms=500, min_count=3):
    """Group observed public trades into short same-side large-trade clusters.
    These are executed-trade clusters, NOT liquidation events.
    """
    if not trades:
        return []
    out = []
    cur = None
    for t in trades:
        if t["quote"] < min_quote:
            continue
        ts = parse_iso(t["time"])
        if cur and cur["side"] == t["side"] and (ts - cur["_lastTs"]) < window_ms:
            cur["total"] += t["quote"]
            cur["count"] += 1
            cur["_lastTs"] = ts
            cur["lastPrice"] = t["price"]
            cur["lastTime"] = t["time"]
        else:
            if cur and cur["count"] >= min_count:
                out.append({k: v for k, v in cur.items() if not k.startswith("_")})
            cur = {
                "startTime": t["time"],
                "lastTime": t["time"],
                "side": t["side"],
                "count": 1,
                "total": t["quote"],
                "firstPrice": t["price"],
                "lastPrice": t["price"],
                "_lastTs": ts,
            }
    if cur and cur["count"] >= min_count:
        out.append({k: v for k, v in cur.items() if not k.startswith("_")})
    return out[-50:]


# ======================== Main ========================
def fetch_all_data(symbol: str):
    symbol = symbol.strip().upper()
    if not symbol:
        raise ValueError("Symbol required")

    log(f"🔄 [1/8] کندل‌ها برای {symbol}...")
    timeframe_data = {}
    current_day_candle = None
    for tf in TIMEFRAMES:
        try:
            fetched_candles = fetch_okx_candles(symbol, tf)

            if not isinstance(fetched_candles, list):
                raise ValueError("Candle endpoint did not return a list")

            if tf == "1d":
                current_day_candle = next(
                    (
                        c
                        for c in reversed(fetched_candles)
                        if c.get("is_closed") is False
                    ),
                    None,
                )

            candles = [c for c in fetched_candles if c.get("is_closed") is True]

            for candle in fetched_candles:
                candle.pop("is_closed", None)

            timeframe_data[tf] = {"candles": candles}
            if candles:
                log(
                    f"  {tf}: {len(candles)} کندل | از {candles[0]['time']} تا {candles[-1]['time']}"
                )
            else:
                log(f"⚠️ CRITICAL data source returned no usable candles: {tf}; marked UNAVAILABLE.")
        except Exception as e:
            timeframe_data[tf] = {"candles": []}
            log(
                f"⚠️ CRITICAL candle source failed: {tf}; "
                f"marked UNAVAILABLE: {type(e).__name__}: {e}"
            )

    log(f"📡 [2/8] مشخصات قرارداد و تریدها...")

    contract_spec = collect_endpoint(
        "contract specification (trade/orderbook prerequisite)",
        fetch_okx_contract_spec,
        symbol,
        critical=True,
    )

    if contract_spec:
        trade_result = collect_endpoint(
            "main trade history (CVD/Whale/Delta)",
            fetch_okx_trades,
            symbol,
            50000,
            contract_spec,
            default=([], [], False),
            critical=True,
        )
        all_trades, whale_trades, trades_available = trade_result
    else:
        all_trades, whale_trades = [], []
        trades_available = False
        log("⚠️ CRITICAL dependent data unavailable: trade-derived fields require a valid contract specification.")

    log(
        f"  کل: {len(all_trades)} | وال: {len(whale_trades)}"
        f" | Trade Data: {'OK' if trades_available else 'UNAVAILABLE'}"
    )

    log(f"📡 [3/8] عمق بازار...")
    orderbook = collect_endpoint(
        "order book snapshot/depth",
        fetch_okx_orderbook,
        symbol,
        contract_spec,
        critical=True,
    )

    log(f"📡 [4/8] Open Interest...")
    mark_price = collect_endpoint(
        "mark price", fetch_okx_mark_price, symbol, critical=False
    )
    oi_hist_5m = collect_endpoint(
        "OI 5m history",
        fetch_okx_open_interest_hist,
        symbol,
        "5m",
        OI_5M_LIMIT,
        default=[],
    )
    oi_current = collect_endpoint(
        "OI current",
        fetch_okx_open_interest_current,
        symbol,
        oi_hist_5m,
        critical=True,
    )
    oi_hist_1h = collect_endpoint(
        "OI 1h history",
        fetch_okx_open_interest_hist,
        symbol,
        "1h",
        OI_1H_LIMIT,
        default=[],
    )
    oi_hist_1d = collect_endpoint(
        "OI 1d history",
        fetch_okx_open_interest_hist,
        symbol,
        "1d",
        OI_1D_LIMIT,
        default=[],
    )

    log(f"📡 [5/8] Funding / L-S / Taker...")
    funding_hist = collect_endpoint(
        "funding history",
        fetch_okx_funding_history,
        symbol,
        FUNDING_LIMIT,
        default=[],
    )
    funding_cur = collect_endpoint(
        "current funding", fetch_okx_funding_current, symbol
    )
    global_ls_1h = collect_endpoint(
        "global long/short 1h", fetch_okx_global_ls, symbol, "1h", 60, default=[]
    )
    global_ls_15m = collect_endpoint(
        "global long/short 15m", fetch_okx_global_ls, symbol, "15m", 30, default=[]
    )
    top_ls_1h = collect_endpoint(
        "top-trader long/short 1h",
        fetch_okx_top_trader_ls,
        symbol,
        "1h",
        60,
        default=[],
    )
    top_ls_15m = collect_endpoint(
        "top-trader long/short 15m",
        fetch_okx_top_trader_ls,
        symbol,
        "15m",
        30,
        default=[],
    )
    tk_1h = collect_endpoint(
        "taker volume 1h", fetch_okx_taker_volume, symbol, "1h", 60, default=[]
    )
    tk_15m = collect_endpoint(
        "taker volume 15m", fetch_okx_taker_volume, symbol, "15m", 30, default=[]
    )

    log(f"📡 [6/8] Ticker / Mark / Index...")
    ticker24h = collect_endpoint("24h ticker", fetch_okx_ticker, symbol)
    ticker_24h_data = build_ticker_24h(ticker24h)
    index_price = collect_endpoint("index price", fetch_okx_index_price, symbol)

    log(f"🧮 [7/8] محاسبات: CVD / Delta / Depth / VP / Cascade...")
    if trades_available:
        cvd10s = None
        bs1m = None
        cvd = compute_cvd(all_trades)

        large = extract_large_trades(
            whale_trades, WHALE_THRESHOLD, 20
        )

        lw, mw, gw = classify_whales(
            whale_trades,
            WHALE_THRESHOLD_LOW,
            WHALE_THRESHOLD,
            MEGA_WHALE_THRESHOLD
        )
    else:
        cvd10s = None
        bs1m = None
        cvd = None
        large = None
        lw = mw = gw = None

    # delta برای کندل‌ها از تریدهای واقعی
    if trades_available:
        for tf in ["5m", "15m"]:
            timeframe_data[tf]["candles"] = enrich_candles_with_delta(
                timeframe_data[tf]["candles"], all_trades
            )

    mid = None
    if orderbook and orderbook["bids"] and orderbook["asks"]:
        mid = (orderbook["bids"][0][0] + orderbook["asks"][0][0]) / 2
    ob_multi = compute_orderbook_multi(orderbook, mid)
    if isinstance(ob_multi, dict) and isinstance(orderbook, dict):
        try:
            ob_ts_ms = _parse_okx_timestamp_ms(orderbook.get("ts"))
            # Never stamp a future server snapshot as fresh. Old but valid
            # snapshots are retained so the prompt can classify them STALE.
            if ob_ts_ms <= int(time.time() * 1000):
                ob_multi["snapshot_time"] = to_iso(ob_ts_ms)

        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            pass
    vwap = compute_vwap(timeframe_data["15m"]["candles"], 96)
    atr = {tf: compute_atr(timeframe_data[tf]["candles"], 14) for tf in TIMEFRAMES}
    pdh_pdl = compute_pdh_pdl(timeframe_data["1d"]["candles"], current_day_candle)
    vp5m = compute_vp(timeframe_data["5m"]["candles"])
    vp15m = compute_vp(timeframe_data["15m"]["candles"])
    large_trade_clusters = (
        detect_large_trade_clusters(all_trades)
        if trades_available else None
    )

    log(f"🔄 [8/8] USDT.D...")
    dom_data = collect_endpoint(
        "USDT.D dominance", 
        fetch_dominance,
        "CRYPTOCAP:USDT.D",
        DOMINANCE_TIMEFRAMES,
        DOMINANCE_LIMIT,
    )
    dominance = {
        "CRYPTOCAP:USDT.D": (
            dom_data["data"]
            if dom_data and not dom_data.get("error")
            else {"error": "Failed"}
        )
    }

    # Refresh high-frequency order-flow data using latest trades.
    # Bucket completeness is anchored to request start, not final metadata time.
    recent_trades_request_started_ms = int(time.time() * 1000)
    if contract_spec:
        recent_trade_result = collect_endpoint(
            "recent 100-trade sample (cvd_10s/buy_sell_1m)",
            fetch_okx_trades,
            symbol,
            100,
            contract_spec,
            default=([], [], False),
        )
        recent_trades, _, recent_trades_available = recent_trade_result
    else:
        recent_trades = []
        recent_trades_available = False

    if recent_trades_available:
        cvd10s = aggregate_cvd_10s(
            recent_trades,
            closed_before_ms=recent_trades_request_started_ms,
        )
        bs1m = aggregate_buy_sell_1m(
            recent_trades,
            closed_before_ms=recent_trades_request_started_ms,
        )
    else:
        cvd10s = None
        bs1m = None

    cvd = (
        compute_cvd(all_trades, cvd10s)
        if trades_available
        else None
    )

    premium = build_premium_index(mark_price, index_price)

    funding_data = {}

    if isinstance(funding_cur, dict):
        try:
            current_rate = float(funding_cur.get("current"))

            if math.isfinite(current_rate):
                funding_data["current"] = current_rate

        except (TypeError, ValueError, OverflowError):
            pass

        observed_at = funding_cur.get("observed_at")
        if isinstance(observed_at, str) and observed_at.strip():
            try:
                parse_iso(observed_at)
                funding_data["observed_at"] = observed_at
            except (TypeError, ValueError, OverflowError, OSError):
                pass

        next_time = funding_cur.get("next_funding_time")
        if isinstance(next_time, str) and next_time.strip():
            try:
                parse_iso(next_time)
                funding_data["next_funding_time"] = next_time
            except (TypeError, ValueError, OverflowError, OSError):
                pass

    if funding_hist:
        funding_data["history"] = funding_hist

    trade_window = (
        [all_trades[0]["time"], all_trades[-1]["time"]]
        if trades_available and all_trades
        else None
    )

    output = {
        "metadata": {
            "symbol": symbol,
            "exchange": "okx_swap",
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[
                :-3
            ]
            + "Z",
            "timeframes": TIMEFRAMES,
            "dominance_symbols": DOMINANCE_SYMBOLS,
            "whale_low_threshold_usd": WHALE_THRESHOLD_LOW,
            "whale_threshold_usd": WHALE_THRESHOLD,
            "mega_whale_threshold_usd": MEGA_WHALE_THRESHOLD,
            "version": "okx_v6_fixed",
        },
        "data": {
            "coin": {
                "symbol": symbol,
                "timeframes": timeframe_data,
                "extras": {
                    "trade_window": trade_window,
                    "cvd_10s": cvd10s,
                    "buy_sell_1m": bs1m,
                    "large_trades_last": large,
                    "whale_trades_low": summarize_whales(lw),
                    "whale_trades": summarize_whales(mw),
                    "mega_whale_trades": summarize_whales(gw),
                    "orderbook": (
                        {
                            "bids": orderbook["bids"][:ORDERBOOK_LIMIT],
                            "asks": orderbook["asks"][:ORDERBOOK_LIMIT],
                            "ts": orderbook["ts"],
                        }
                        if orderbook
                        else None
                    ),
                    "orderbook_depth_multi": ob_multi,
                    "cvd": cvd,
                    "vwap_24h": vwap,
                    "atr": atr,
                    "pdh_pdl": pdh_pdl,
                    "volume_profile_5m": vp5m,
                    "volume_profile_15m": vp15m,
                    "large_trade_clusters": large_trade_clusters,
                    "derivatives": {
                        "open_interest": {
                            "current": oi_current,
                            "history_5m": oi_hist_5m,
                            "history_1h": oi_hist_1h,
                            "history_1d": oi_hist_1d,
                        },
                        "funding_rate": funding_data if funding_data else {},
                        "global_long_short": {"1h": global_ls_1h, "15m": global_ls_15m},
                        "top_trader_long_short": {"1h": top_ls_1h, "15m": top_ls_15m},
                        "taker_volume": {"1h": tk_1h, "15m": tk_15m},
                    },
                    "ticker_24h": ticker_24h_data,
                    "premium_index": premium,
                },
            },
            "dominance": dominance,
        },
    }
    return output

_JSON_DROP = object()


def _is_non_finite_json_number(value):
    """Return True only for non-finite float values; preserve bool and real zero."""
    return isinstance(value, float) and not math.isfinite(value)


def strip_none_fields(value, stats=None):
    """Remove missing/non-finite values without corrupting positional arrays."""
    if stats is None:
        stats = {}

    if value is None:
        stats["none_removed"] = stats.get("none_removed", 0) + 1
        return _JSON_DROP

    if _is_non_finite_json_number(value):
        stats["non_finite_removed"] = stats.get("non_finite_removed", 0) + 1
        return _JSON_DROP

    if isinstance(value, dict):
        cleaned = {}

        for key, item in value.items():
            item = strip_none_fields(item, stats)
            if item is _JSON_DROP:
                continue
            if isinstance(item, dict) and not item:
                continue
            cleaned[key] = item

        return cleaned

    if isinstance(value, list):
        # A scalar list can represent positional data. If one element is missing
        # or non-finite, drop the whole list instead of shifting its positions.
        if all(not isinstance(item, (dict, list)) for item in value) and any(
            item is None or _is_non_finite_json_number(item) for item in value
        ):
            missing_count = sum(item is None for item in value)
            non_finite_count = sum(
                _is_non_finite_json_number(item) for item in value
            )
            stats["none_removed"] = stats.get("none_removed", 0) + missing_count
            stats["non_finite_removed"] = (
                stats.get("non_finite_removed", 0) + non_finite_count
            )
            stats["invalid_scalar_lists_removed"] = (
                stats.get("invalid_scalar_lists_removed", 0) + 1
            )
            return _JSON_DROP

        cleaned = []
        for item in value:
            item_clean = strip_none_fields(item, stats)
            if item_clean is _JSON_DROP:
                continue
            if isinstance(item, dict) and not item_clean:
                stats["empty_records_removed"] = (
                    stats.get("empty_records_removed", 0) + 1
                )
                continue
            cleaned.append(item_clean)

        return cleaned

    return value


def _reject_json_constant(value):
    """Reject non-standard JSON constants such as NaN and Infinity."""
    raise ValueError(f"Non-standard JSON numeric constant: {value}")


def _assert_no_null_or_non_finite(value, path="$"):
    """Fail closed if null or a non-finite number remains before serialization."""
    if value is None:
        raise ValueError(f"Unexpected null value at {path}")

    if _is_non_finite_json_number(value):
        raise ValueError(f"Non-finite number at {path}")

    if isinstance(value, dict):
        for key, item in value.items():
            _assert_no_null_or_non_finite(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _assert_no_null_or_non_finite(item, f"{path}[{index}]")


def _validate_compact_structure(payload):
    """Validate the required compact JSON envelope consumed by prompt C9."""
    if not isinstance(payload, dict):
        raise ValueError("Compact JSON root must be an object")

    metadata = payload.get("metadata")
    data = payload.get("data")
    if not isinstance(metadata, dict) or not isinstance(data, dict):
        raise ValueError("Compact JSON requires metadata and data objects")

    symbol = metadata.get("symbol")
    timestamp = metadata.get("timestamp")
    exchange = metadata.get("exchange")
    if not isinstance(symbol, str) or not symbol.strip():
        raise ValueError("metadata.symbol is missing or invalid")
    if not isinstance(exchange, str) or not exchange.strip():
        raise ValueError("metadata.exchange is missing or invalid")
    if not isinstance(timestamp, str) or not timestamp.strip():
        raise ValueError("metadata.timestamp is missing or invalid")
    try:
        parse_iso(timestamp)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise ValueError("metadata.timestamp is not a valid ISO timestamp") from exc

    if metadata.get("compact") is not True:
        raise ValueError("metadata.compact must be true")
    if metadata.get("timeframes") != TIMEFRAMES:
        raise ValueError("metadata.timeframes does not match configured timeframes")

    coin = data.get("coin")
    dominance = data.get("dominance")
    if not isinstance(coin, dict) or not isinstance(dominance, dict):
        raise ValueError("data.coin and data.dominance must be objects")
    if coin.get("symbol") != symbol:
        raise ValueError("metadata.symbol and data.coin.symbol do not match")

    timeframes = coin.get("timeframes")
    if not isinstance(timeframes, dict):
        raise ValueError("data.coin.timeframes must be an object")

    for timeframe in TIMEFRAMES:
        timeframe_data = timeframes.get(timeframe)
        if not isinstance(timeframe_data, dict):
            raise ValueError(f"Missing timeframe object: {timeframe}")
        candles = timeframe_data.get("candles")
        if not isinstance(candles, list):
            raise ValueError(f"{timeframe}.candles must be an array")

        # Empty arrays explicitly represent unavailable candle history.
        if candles:
            try:
                _validated_candle_series(candles, timeframe)
            except (KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
                raise ValueError(
                    f"Invalid compact candle series for {timeframe}: {exc}"
                ) from exc

    extras = coin.get("extras")
    if extras is not None and not isinstance(extras, dict):
        raise ValueError("data.coin.extras must be an object when present")

    return True


def serialize_compact_output(compact_data):
    """Serialize and round-trip validate strict standard JSON before saving."""
    _validate_compact_structure(compact_data)
    _assert_no_null_or_non_finite(compact_data)

    try:
        serialized = json.dumps(
            compact_data,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Compact output is not strict-JSON serializable: {exc}") from exc

    try:
        parsed = json.loads(serialized, parse_constant=_reject_json_constant)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Serialized compact JSON failed strict parsing: {exc}") from exc

    _validate_compact_structure(parsed)
    _assert_no_null_or_non_finite(parsed)
    return serialized

def build_compact_output(full):
    out = copy.deepcopy(full)
    lim = COMPACT_LIMITS

    # --- Candles: truncate, drop always-zero fields, round ---
    for tf, td in out["data"]["coin"]["timeframes"].items():
        if not isinstance(td.get("candles"), list):
            continue
        td["candles"] = td["candles"][-lim["candles"].get(tf, 100) :]
        for c in td["candles"]:
            # Fields never populated anywhere -> drop
            c.pop("trades", None)
            c.pop("taker_buy_base", None)

            # 1h keeps only the separately populated delta_ratio.
            if tf == "1h":
                c.pop("taker_buy_quote", None)
                c.pop("delta", None)

            # 4h/1d do not use per-candle delta fields.
            elif tf in ("4h", "1d"):
                c.pop("taker_buy_quote", None)
                c.pop("delta", None)
                c.pop("delta_ratio", None)
            # Round OHLC adaptively
            for k in ("open", "high", "low", "close"):
                if k in c:
                    c[k] = _rprice(c[k])
            # Round base volume; remove quote_volume from compact candles
            if "volume" in c:
                c["volume"] = round(c["volume"], 2)
            c.pop("quote_volume", None)

    ex = out["data"]["coin"]["extras"]

    # Compact premium_index: omit unavailable fields
    premium = ex.get("premium_index")

    if isinstance(premium, dict):
        premium.pop("last_funding_rate", None)
        premium.pop("next_funding_time", None)
    elif premium is None:
        ex.pop("premium_index", None)

    pdh_data = ex.get("pdh_pdl")
    if isinstance(pdh_data, dict):
        for key in (
            "prev_close",
            "current_day_high",
            "current_day_low",
            "current_day_open",
        ):
            pdh_data.pop(key, None)

    cvd_data = ex.get("cvd")
    if isinstance(cvd_data, dict):
        cvd_data.pop("net_delta", None)

    # --- Remove cvd_final (identical to total_buy_volume - total_sell_volume) ---
    if isinstance(cvd_data, dict):
        cvd_data.pop("cvd_final", None)

    # --- Remove constant/derivable internals from volume profile range ---
    for vp_key in ("volume_profile_5m", "volume_profile_15m"):
        vp = ex.get(vp_key)
        if isinstance(vp, dict):
            pr = vp.get("price_range")
            if isinstance(pr, dict):
                pr.pop("bins", None)
                pr.pop("bin_size", None)

    # --- Remove constant ATR period (always 14) ---
    atr_data = ex.get("atr")
    if isinstance(atr_data, dict):
        for tf_atr in atr_data.values():
            if isinstance(tf_atr, dict):
                tf_atr.pop("period", None)
                tf_atr.pop("atr_pct", None)

    # --- Remove redundant raw whale trade records ---
    for key in ("whale_trades_low", "whale_trades", "mega_whale_trades"):
        summary = ex.get(key)
        if isinstance(summary, dict):
            summary.pop("trades", None)
            summary.pop("count", None)
            summary.pop("net_value", None)

    # --- Remove unused orderbook placeholder ---
    ex.pop("orderbook", None)

    # --- Remove derivable mid_price and spread from orderbook depth ---
    ob_depth = ex.get("orderbook_depth_multi")
    if isinstance(ob_depth, dict):
        ob_depth.pop("mid_price", None)
        ob_depth.pop("spread", None)

        # --- Remove derivable imbalance from each level ---
        levels_map = ob_depth.get("levels")
        if isinstance(levels_map, dict):
            for lvl in levels_map.values():
                if isinstance(lvl, dict):
                    lvl.pop("imbalance", None)
                    # Row counts are not used by signal rules; retain depth notionals.
                    lvl.pop("bid_levels", None)
                    lvl.pop("ask_levels", None)

    # --- Derivatives truncation ---
    d = ex.get("derivatives", {})
    oi = d.get("open_interest", {})
    for k, l in [("history_5m", "5m"), ("history_1h", "1h"), ("history_1d", "1d")]:
        if isinstance(oi.get(k), list):
            oi[k] = oi[k][-lim["oi"][l] :]
    
    if isinstance(d.get("funding_rate", {}).get("history"), list):
        d["funding_rate"]["history"] = d["funding_rate"]["history"][-lim["funding"] :]

    try:
        snapshot_ms = parse_iso(out["metadata"]["timestamp"])
    except (KeyError, TypeError, ValueError):
        snapshot_ms = None

    for key in (
        "global_long_short",
        "top_trader_long_short",
        "taker_volume",
    ):
        series = d.get(key)

        if not isinstance(series, dict):
            continue

        for tf, duration_ms, limit_key in (
            ("1h", 3_600_000, "ls1h"),
            ("15m", 900_000, "ls15m"),
        ):
            rows = series.get(tf)

            if not isinstance(rows, list):
                continue

            closed_rows = []

            if snapshot_ms is not None:
                for row in rows:
                    if not isinstance(row, dict):
                        continue

                    try:
                        close_ms = parse_iso(row["time"]) + duration_ms
                    except (KeyError, TypeError, ValueError):
                        continue

                    if close_ms <= snapshot_ms:
                        closed_rows.append(row)

            series[tf] = closed_rows[-lim[limit_key]:]

    # Compact L/S: long and short shares are derived from ratio.
    for key in ("global_long_short", "top_trader_long_short"):
        series = d.get(key)
        if isinstance(series, dict):
            for tf in ("1h", "15m"):
                rows = series.get(tf)
                if isinstance(rows, list):
                    for row in rows:
                        if isinstance(row, dict):
                            row.pop("long", None)
                            row.pop("short", None)

    # --- Build 1h delta_ratio for the last 3 fully closed candles ---
    # Reuse the already-fetched 1h taker-volume data; no extra API request.
    taker = d.get("taker_volume", {})
    tf1h_candles = out["data"]["coin"]["timeframes"].get("1h", {}).get("candles", [])

    for candle in tf1h_candles:
        if isinstance(candle, dict):
            candle.pop("delta_ratio", None)

    if snapshot_ms is not None and isinstance(taker, dict):
        candle_rows = []

        for candle in tf1h_candles:
            if not isinstance(candle, dict):
                continue

            try:
                candle_ms = parse_iso(candle["time"])
            except (KeyError, TypeError, ValueError):
                continue

            if candle_ms + 3_600_000 <= snapshot_ms:
                candle_rows.append((candle_ms, candle))

        target_candles = sorted(candle_rows, key=lambda item: item[0])[-3:]

        rows_1h = taker.get("1h")
        taker_by_time = {}

        if isinstance(rows_1h, list):
            for row in rows_1h:
                if not isinstance(row, dict):
                    continue

                try:
                    row_ms = parse_iso(row["time"])
                except (KeyError, TypeError, ValueError):
                    continue

                taker_by_time[row_ms] = row

        for candle_ms, candle in target_candles:
            row = taker_by_time.get(candle_ms)
            delta_ratio = None

            if row is not None:
                try:
                    buy = float(row["buy_vol"])
                    sell = float(row["sell_vol"])
                    total = buy + sell

                    value = (buy - sell) / total if total > 0 else None

                    if value is not None and -1.0 <= value <= 1.0:
                        delta_ratio = round(value, 4)

                except (KeyError, TypeError, ValueError, OverflowError):
                    delta_ratio = None

            if delta_ratio is not None:
                candle["delta_ratio"] = delta_ratio
            else:
                candle.pop("delta_ratio", None)

    # Keep only time and ratio in compact taker-volume records.
    if isinstance(taker, dict):
        for tf in ("1h", "15m"):
            rows = taker.get(tf)

            if isinstance(rows, list):
                for row in rows:
                    if isinstance(row, dict):
                        row.pop("buy_vol", None)
                        row.pop("sell_vol", None)

    # Keep only closed, fresh high-frequency buckets
    for key, window_ms, limit in (
        ("cvd_10s", 10000, lim["cvd_10s"]),
        ("buy_sell_1m", 60000, lim["buy_sell_1m"]),
    ):
        rows = ex.get(key)

        if not isinstance(rows, list) or snapshot_ms is None:
            ex.pop(key, None)
            continue

        valid = []

        for row in rows:
            try:
                close_ms = parse_iso(row["time"]) + window_ms
                age_ms = snapshot_ms - close_ms

                if 0 <= age_ms <= 3 * window_ms:
                    valid.append(row)

            except (KeyError, TypeError, ValueError):
                continue

        if valid:
            ex[key] = valid[-limit:]
        else:
            ex.pop(key, None)

    # --- Compact high-frequency order-flow buckets ---
    for key in ("cvd_10s", "buy_sell_1m"):
        rows = ex.get(key)
        if isinstance(rows, list):
            for row in rows:
                if isinstance(row, dict):
                    row.pop("buy", None)
                    row.pop("sell", None)
                    row.pop("count", None)

    # --- Dominance compact ---
    dom = out["data"].get("dominance", {})
    for sym, symbol_data in dom.items():
        if isinstance(symbol_data, list):
            dom[sym] = symbol_data[-lim["dominance"] :]
            continue
        if not isinstance(symbol_data, dict) or "error" in symbol_data:
            continue
        for tf, tf_data in symbol_data.items():
            if isinstance(tf_data, list):
                symbol_data[tf] = tf_data[-lim["dominance"] :]
                continue
            if not isinstance(tf_data, dict):
                continue
            candles = tf_data.get("candles")
            if isinstance(candles, list):
                tf_data["candles"] = candles[-lim["dominance"] :]
                tf_data.pop("count", None)
                # --- USDT.D compact: keep only time and close ---
                if tf in ("1h", "4h"):
                    for candle in tf_data["candles"]:
                        if isinstance(candle, dict):
                            candle.pop("open", None)
                            candle.pop("high", None)
                            candle.pop("low", None)
                            candle.pop("volume", None)

    if isinstance(ex.get("large_trade_clusters"), list):
        ex["large_trade_clusters"] = ex["large_trade_clusters"][
            -lim["large_trade_clusters"] :
        ]

    out["metadata"]["compact"] = True
    cleanup_stats = {}
    out = strip_none_fields(out, cleanup_stats)
    if out is _JSON_DROP or not isinstance(out, dict):
        raise ValueError("Compact output became invalid during JSON cleanup")

    if any(cleanup_stats.values()):
        log(
            "⚠️ JSON cleanup: "
            f"null={cleanup_stats.get('none_removed', 0)}, "
            f"non_finite={cleanup_stats.get('non_finite_removed', 0)}, "
            f"invalid_scalar_lists={cleanup_stats.get('invalid_scalar_lists_removed', 0)}, "
            f"empty_records={cleanup_stats.get('empty_records_removed', 0)}"
        )

    # A candle row missing any required OHLCV field invalidates that entire TF
    # series: retaining a discontinuous subset could mislead downstream analysis.
    coin_timeframes = out.get("data", {}).get("coin", {}).get("timeframes", {})
    for timeframe in TIMEFRAMES:
        timeframe_data = coin_timeframes.get(timeframe)
        candles = timeframe_data.get("candles") if isinstance(timeframe_data, dict) else None
        if not isinstance(candles, list):
            raise ValueError(f"Missing compact candle array for {timeframe}")
        if candles:
            try:
                _validated_candle_series(candles, timeframe)
            except (KeyError, TypeError, ValueError, OverflowError, OSError) as exc:
                timeframe_data["candles"] = []
                log(
                    f"⚠️ Final JSON validation: {timeframe} candle series "
                    f"marked UNAVAILABLE: {type(exc).__name__}: {exc}"
                )

    _validate_compact_structure(out)
    _assert_no_null_or_non_finite(out)
    return out


if __name__ == "__main__":
    symbol = os.environ.get("SYMBOL", "SOLUSDT").strip().upper()
    log(f"=== OKX Fetcher v6 (نهایی) | {symbol} ===")
    try:
        full_data = fetch_all_data(symbol)
        compact_data = build_compact_output(full_data)
        serialized_json = serialize_compact_output(compact_data)

        OUTPUT_DIR.mkdir(exist_ok=True)
        out_path = OUTPUT_DIR / f"{symbol}.json"
        temp_path = out_path.with_name(out_path.name + ".tmp")

        try:
            with open(temp_path, "w", encoding="utf-8", newline="") as f:
                f.write(serialized_json)
                f.flush()
                os.fsync(f.fileno())

            # Validate the exact temporary file before replacing the last good output.
            with open(temp_path, "r", encoding="utf-8") as f:
                saved_data = json.load(f, parse_constant=_reject_json_constant)
            _validate_compact_structure(saved_data)
            _assert_no_null_or_non_finite(saved_data)

            os.replace(temp_path, out_path)

        except Exception:
            try:
                if temp_path.exists():
                    temp_path.unlink()
            except OSError:
                pass
            raise

        size_kb = out_path.stat().st_size / 1024
        log(f"\n✅ ذخیره شد: {out_path} ({size_kb:.1f} KB)")
        log(
            f"   تعداد کندل: 5m={len(compact_data['data']['coin']['timeframes']['5m']['candles'])} "
            f"| 15m={len(compact_data['data']['coin']['timeframes']['15m']['candles'])} "
            f"| 1h={len(compact_data['data']['coin']['timeframes']['1h']['candles'])} "
            f"| 4h={len(compact_data['data']['coin']['timeframes']['4h']['candles'])} "
            f"| 1d={len(compact_data['data']['coin']['timeframes']['1d']['candles'])}"
        )
    except Exception as e:
        log(f"❌ خطا: {e}")
        sys.exit(1)
