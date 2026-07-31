#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Wayback Machine Twitter/X archive collector.

The program discovers archived profile and status URLs through the Wayback CDX
API, downloads representative captures, extracts tweet/profile data, stores
resumable state in SQLite, and exports HTML, JSONL, CSV, and compressed CDX data.

Dependency:
    pip install requests

Examples:
    python3 wayback_twitter_scraper.py jack
    python3 wayback_twitter_scraper.py jack -o ./reports -w 24
    python3 wayback_twitter_scraper.py jack --proxy https://gateway.example/{url}
    python3 wayback_twitter_scraper.py --self-test
    python3 wayback_twitter_scraper.py --benchmark
"""

from __future__ import annotations

import argparse
import csv
import email.utils
import gzip
import html
import json
import os
import random
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from collections import Counter, defaultdict
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, as_completed, wait
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Sequence
from urllib.parse import quote, unquote, urlencode, urlsplit

try:
    import requests
    from requests.adapters import HTTPAdapter
except ImportError as exc:  # pragma: no cover
    raise SystemExit("Missing dependency: requests. Install it with: pip install requests") from exc


VERSION = "2.0.0"
PARSER_VERSION = 2
TWITTER_EPOCH_MS = 1288834974657
CDX_API = "https://web.archive.org/cdx/search/cdx"
WAYBACK_BASE = "https://web.archive.org/web"
USER_AGENT = f"WaybackTwitterArchive/{VERSION} (+https://archive.org/)"
DEFAULT_WORKERS = min(32, max(8, (os.cpu_count() or 4) * 4))
DEFAULT_CDX_WORKERS = 6
DEFAULT_CDX_PAGE_SIZE = 5000
DEFAULT_CONNECT_TIMEOUT = 6.0
DEFAULT_READ_TIMEOUT = 30.0
DEFAULT_MAX_BODY = 12 * 1024 * 1024
DEFAULT_MAX_SNAPSHOTS = 6
DEFAULT_PROFILE_PER_YEAR = 2
MAX_JSON_NODES = 120000

TRANSIENT_STATUS = frozenset({408, 425, 429, 500, 502, 503, 504, 509, 520, 521, 522, 523, 524})
MISSING_STATUS = frozenset({404, 410, 451})
ARCHIVED_ERROR_STATUS = frozenset({"400", "401", "403", "404", "410", "429", "500", "502", "503", "504"})
REDIRECT_STATUS = frozenset({"301", "302", "303", "307", "308"})
BAD_BODY_MARKERS = (
    b"temporarily rate limited",
    b"too many requests",
    b"web server is down",
    b"connection timed out",
    b"access denied",
    b"missing required request header",
    b"error code: 5",
)
TITLE_TWEET_RE = re.compile(
    r"(?:on\s+(?:Twitter|X))\s*:\s*[\"“](.*?)[\"”](?:\s*/\s*(?:Twitter|X))?$",
    re.IGNORECASE | re.DOTALL,
)
JSON_STRING_FIELD_RE = re.compile(
    r'"(?P<key>full_text|text)"\s*:\s*(?P<value>"(?:\\.|[^"\\])*")',
    re.DOTALL,
)
COUNT_PATTERNS = {
    "followers": re.compile(r'"followers_count"\s*:\s*(\d+)'),
    "following": re.compile(r'"friends_count"\s*:\s*(\d+)'),
    "statuses_count": re.compile(r'"statuses_count"\s*:\s*(\d+)'),
}
BOILERPLATE_TEXT = {
    "twitter. it’s what’s happening / twitter",
    "twitter. it's what's happening / twitter",
    "x. it’s what’s happening",
    "x. it's what's happening",
    "something went wrong, but don’t fret — let’s give it another shot.",
    "something went wrong. try reloading.",
}


class AppError(RuntimeError):
    """Expected operational error."""


class Logger:
    def __init__(self, quiet: bool = False) -> None:
        self.quiet = quiet
        self._lock = threading.Lock()

    def info(self, message: str) -> None:
        if self.quiet:
            return
        with self._lock:
            print(message, flush=True)

    def error(self, message: str) -> None:
        with self._lock:
            print(message, file=sys.stderr, flush=True)


@dataclass(frozen=True, slots=True)
class PatternSpec:
    key: str
    url: str
    match_type: str
    kind: str


@dataclass(frozen=True, slots=True)
class Snapshot:
    timestamp: str
    original: str
    mimetype: str
    statuscode: str
    digest: str = ""
    length: int = 0

    @property
    def year(self) -> str:
        return self.timestamp[:4] if len(self.timestamp) >= 4 else "unknown"


@dataclass(slots=True)
class FetchResponse:
    body: bytes | None
    status: int | None
    endpoint: str
    elapsed: float
    final_url: str = ""
    content_type: str = ""
    truncated: bool = False
    error: str = ""

    @property
    def ok(self) -> bool:
        return self.body is not None and self.status == 200


@dataclass(slots=True)
class ParsedContent:
    text: str = ""
    media: list[str] = field(default_factory=list)
    source: str = ""
    created_at_api: str = ""
    lang: str = ""
    reply_to: str = ""
    reply_user: str = ""
    reply_user_id: str = ""
    like_count: int | None = None
    retweet_count: int | None = None
    reply_count: int | None = None
    quote_count: int | None = None
    title: str = ""
    description: str = ""
    quality: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class ProfileContent:
    name: str = ""
    handle: str = ""
    bio: str = ""
    avatar: str = ""
    followers: int | None = None
    following: int | None = None
    statuses_count: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def snowflake_datetime(tweet_id: str) -> datetime | None:
    try:
        value = int(tweet_id)
        timestamp_ms = (value >> 22) + TWITTER_EPOCH_MS
        return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def capture_datetime(timestamp: str) -> datetime | None:
    try:
        return datetime.strptime(timestamp[:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def format_capture(timestamp: str) -> str:
    value = capture_datetime(timestamp)
    return value.strftime("%Y-%m-%d %H:%M:%S UTC") if value else timestamp


def wayback_url(snapshot: Snapshot, variant: str = "id_") -> str:
    suffix = variant if variant in {"id_", "if_"} else ""
    return f"{WAYBACK_BASE}/{snapshot.timestamp}{suffix}/{snapshot.original}"


def normalize_space(value: str) -> str:
    return re.sub(r"[ \t\f\v]+", " ", value.replace("\r\n", "\n").replace("\r", "\n")).strip()


def clean_text(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = html.unescape(value)
    text = text.replace("\u202a", "").replace("\u202c", "").replace("\ufeff", "")
    text = normalize_space(text).strip(' \t\n\"“”')
    if text.casefold() in BOILERPLATE_TEXT:
        return ""
    return text


def unique_strings(values: Iterable[Any]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        if not isinstance(value, str):
            continue
        item = html.unescape(value).strip()
        if not item or item in seen:
            continue
        if item.startswith("//"):
            item = "https:" + item
        seen.add(item)
        result.append(item)
    return result


def safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def parse_retry_after(value: str | None) -> float:
    if not value:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            dt = email.utils.parsedate_to_datetime(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return 0.0


def parse_original_url(original: str) -> tuple[str, list[str]]:
    raw = original.strip()
    if "://" not in raw:
        raw = "http://" + raw
    parsed = urlsplit(raw)
    host = parsed.hostname.lower() if parsed.hostname else ""
    path = unquote(parsed.path or "")
    parts = [part for part in path.split("/") if part]
    return host, parts


def identify_tweet(original: str) -> tuple[str, str] | None:
    host, parts = parse_original_url(original)
    if host not in {
        "twitter.com",
        "www.twitter.com",
        "mobile.twitter.com",
        "m.twitter.com",
        "x.com",
        "www.x.com",
        "mobile.x.com",
    }:
        return None
    for index, part in enumerate(parts):
        if part.casefold() not in {"status", "statuses"}:
            continue
        if index == 0 or index + 1 >= len(parts):
            continue
        tweet_id = re.match(r"\d+", parts[index + 1])
        if tweet_id:
            return parts[index - 1].lstrip("@").casefold(), tweet_id.group(0)
    return None


def is_profile_url(original: str, username: str) -> bool:
    host, parts = parse_original_url(original)
    if host not in {
        "twitter.com",
        "www.twitter.com",
        "mobile.twitter.com",
        "m.twitter.com",
        "x.com",
        "www.x.com",
        "mobile.x.com",
    }:
        return False
    return len(parts) == 1 and parts[0].lstrip("@").casefold() == username.casefold()


def is_valid_body(body: bytes, expect: str | None = None) -> bool:
    if not body:
        return False
    head = body[:4096].lower()
    if any(marker in head for marker in BAD_BODY_MARKERS):
        return False
    if expect == "json":
        stripped = body.lstrip(b"\xef\xbb\xbf \t\r\n")
        return stripped[:1] in {b"[", b"{"}
    return len(body) >= 20


def parse_cdx_page(raw: bytes) -> tuple[list[Snapshot], str]:
    try:
        payload = json.loads(raw.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(f"Invalid CDX JSON: {exc}") from exc
    if not isinstance(payload, list) or not payload:
        return [], ""
    header = payload[0]
    if not isinstance(header, list):
        raise AppError("Invalid CDX header")
    index = {str(name): position for position, name in enumerate(header)}
    required = {"timestamp", "original", "mimetype", "statuscode"}
    if not required.issubset(index):
        raise AppError("CDX response is missing required fields")

    resume_key = ""
    rows_end = len(payload)
    if len(payload) >= 3 and payload[-2] == [] and isinstance(payload[-1], list) and payload[-1]:
        resume_key = str(payload[-1][0])
        rows_end -= 2

    result: list[Snapshot] = []
    for row in payload[1:rows_end]:
        if not isinstance(row, list):
            continue
        try:
            timestamp = str(row[index["timestamp"]])
            original = str(row[index["original"]])
            mimetype = str(row[index["mimetype"]])
            statuscode = str(row[index["statuscode"]])
            digest = str(row[index["digest"]]) if "digest" in index and index["digest"] < len(row) else ""
            length = safe_int(row[index["length"]]) if "length" in index and index["length"] < len(row) else 0
        except (IndexError, TypeError):
            continue
        if timestamp and original:
            result.append(Snapshot(timestamp, original, mimetype, statuscode, digest, length or 0))
    return result, resume_key


class ArchiveDB:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, timeout=30, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA temp_store=MEMORY")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._create_schema()

    def _create_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cdx (
                timestamp TEXT NOT NULL,
                original TEXT NOT NULL,
                mimetype TEXT NOT NULL,
                statuscode TEXT NOT NULL,
                digest TEXT NOT NULL DEFAULT '',
                length INTEGER NOT NULL DEFAULT 0,
                pattern_key TEXT NOT NULL,
                PRIMARY KEY (timestamp, original, mimetype, statuscode, digest)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS idx_cdx_original ON cdx(original);
            CREATE INDEX IF NOT EXISTS idx_cdx_timestamp ON cdx(timestamp);
            CREATE TABLE IF NOT EXISTS query_state (
                pattern_key TEXT PRIMARY KEY,
                resume_key TEXT NOT NULL DEFAULT '',
                complete INTEGER NOT NULL DEFAULT 0,
                rows_seen INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tweets (
                tweet_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                quality INTEGER NOT NULL,
                payload TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS profiles (
                capture_ts TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS attempts (
                tweet_id TEXT NOT NULL,
                capture_ts TEXT NOT NULL,
                variant TEXT NOT NULL,
                parser_version INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (tweet_id, capture_ts, variant, parser_version)
            ) WITHOUT ROWID;
            """
        )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def set_meta(self, key: str, value: Any) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, json_dumps(value) if not isinstance(value, str) else value),
            )
            self._conn.commit()

    def clear_index(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM cdx")
            self._conn.execute("DELETE FROM query_state")
            self._conn.commit()

    def clear_content(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM tweets")
            self._conn.execute("DELETE FROM profiles")
            self._conn.execute("DELETE FROM attempts")
            self._conn.commit()

    def get_query_state(self, pattern_key: str) -> tuple[str, bool, int]:
        with self._lock:
            row = self._conn.execute(
                "SELECT resume_key, complete, rows_seen FROM query_state WHERE pattern_key=?",
                (pattern_key,),
            ).fetchone()
        if not row:
            return "", False, 0
        return str(row["resume_key"]), bool(row["complete"]), int(row["rows_seen"])

    def save_cdx_page(
        self,
        pattern_key: str,
        rows: Sequence[Snapshot],
        resume_key: str,
        complete: bool,
        rows_seen: int,
    ) -> int:
        values = [
            (r.timestamp, r.original, r.mimetype, r.statuscode, r.digest, r.length, pattern_key)
            for r in rows
        ]
        with self._lock:
            before = self._conn.total_changes
            self._conn.executemany(
                "INSERT OR IGNORE INTO cdx(timestamp,original,mimetype,statuscode,digest,length,pattern_key) "
                "VALUES(?,?,?,?,?,?,?)",
                values,
            )
            inserted = self._conn.total_changes - before
            self._conn.execute(
                """
                INSERT INTO query_state(pattern_key,resume_key,complete,rows_seen,updated_at)
                VALUES(?,?,?,?,?)
                ON CONFLICT(pattern_key) DO UPDATE SET
                    resume_key=excluded.resume_key,
                    complete=excluded.complete,
                    rows_seen=excluded.rows_seen,
                    updated_at=excluded.updated_at
                """,
                (pattern_key, resume_key, int(complete), rows_seen, utc_now_iso()),
            )
            self._conn.commit()
        return inserted

    def cdx_count(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) FROM cdx").fetchone()[0])

    def load_cdx(self) -> list[Snapshot]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT timestamp,original,mimetype,statuscode,digest,length FROM cdx ORDER BY timestamp,original"
            ).fetchall()
        return [
            Snapshot(
                str(row["timestamp"]),
                str(row["original"]),
                str(row["mimetype"]),
                str(row["statuscode"]),
                str(row["digest"]),
                int(row["length"]),
            )
            for row in rows
        ]

    def load_tweets(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT tweet_id,payload FROM tweets").fetchall()
        result: dict[str, dict[str, Any]] = {}
        for row in rows:
            try:
                value = json.loads(row["payload"])
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                result[str(row["tweet_id"])] = value
        return result

    def save_tweet(self, tweet_id: str, payload: dict[str, Any]) -> None:
        state = str(payload.get("state") or "missing")
        quality = int(payload.get("quality") or 0)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO tweets(tweet_id,state,quality,payload,updated_at)
                VALUES(?,?,?,?,?)
                ON CONFLICT(tweet_id) DO UPDATE SET
                    state=excluded.state,
                    quality=excluded.quality,
                    payload=excluded.payload,
                    updated_at=excluded.updated_at
                WHERE excluded.quality >= tweets.quality OR tweets.state != 'complete'
                """,
                (tweet_id, state, quality, json_dumps(payload), utc_now_iso()),
            )
            self._conn.commit()

    def load_profiles(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT payload FROM profiles ORDER BY capture_ts").fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            try:
                value = json.loads(row["payload"])
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                result.append(value)
        return result

    def save_profile(self, capture_ts: str, payload: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO profiles(capture_ts,payload,updated_at) VALUES(?,?,?)
                ON CONFLICT(capture_ts) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at
                """,
                (capture_ts, json_dumps(payload), utc_now_iso()),
            )
            self._conn.commit()

    def attempt_outcome(self, tweet_id: str, capture_ts: str, variant: str) -> str:
        with self._lock:
            row = self._conn.execute(
                "SELECT outcome FROM attempts WHERE tweet_id=? AND capture_ts=? AND variant=? AND parser_version=?",
                (tweet_id, capture_ts, variant, PARSER_VERSION),
            ).fetchone()
        return str(row[0]) if row else ""

    def save_attempt(self, tweet_id: str, capture_ts: str, variant: str, outcome: str, detail: str = "") -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO attempts(tweet_id,capture_ts,variant,parser_version,outcome,detail,updated_at)
                VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(tweet_id,capture_ts,variant,parser_version) DO UPDATE SET
                    outcome=excluded.outcome, detail=excluded.detail, updated_at=excluded.updated_at
                """,
                (tweet_id, capture_ts, variant, PARSER_VERSION, outcome, detail[:500], utc_now_iso()),
            )
            self._conn.commit()


class Endpoint:
    def __init__(self, prefix: str, capacity: int) -> None:
        self.prefix = prefix.strip()
        self.label = self.prefix or "direct"
        self.capacity = max(1, capacity)
        self.semaphore = threading.BoundedSemaphore(self.capacity)
        self.lock = threading.Lock()
        self.ewma = 1.0
        self.successes = 0
        self.failures = 0
        self.fail_streak = 0
        self.rate_limits = 0
        self.open_until = 0.0
        self.cooldown_until = 0.0
        self.interval = 0.0
        self.next_start = 0.0

    @property
    def direct(self) -> bool:
        return not self.prefix

    def build(self, url: str) -> str:
        if self.direct:
            return url
        encoded = quote(url, safe="")
        if "{url}" in self.prefix:
            return self.prefix.replace("{url}", encoded)
        if self.prefix.endswith("=") or self.prefix.endswith("?"):
            return self.prefix + encoded
        return self.prefix.rstrip("/") + "/" + url

    def available(self, now: float | None = None) -> bool:
        return (now if now is not None else time.monotonic()) >= self.open_until

    def score(self, now: float | None = None) -> tuple[int, float, int]:
        current = now if now is not None else time.monotonic()
        return (0 if self.available(current) else 1, self.ewma + self.fail_streak * 0.5, self.rate_limits)

    def wait_ready(self) -> None:
        with self.lock:
            now = time.monotonic()
            ready_at = max(self.cooldown_until, self.next_start)
            delay = ready_at - now
            self.next_start = max(now, ready_at) + self.interval
        if delay > 0:
            time.sleep(min(delay, 30.0))

    def success(self, elapsed: float) -> None:
        with self.lock:
            self.successes += 1
            self.fail_streak = 0
            self.open_until = 0.0
            self.ewma = elapsed if self.successes == 1 else self.ewma * 0.75 + elapsed * 0.25
            self.cooldown_until = min(self.cooldown_until, time.monotonic())
            if self.interval:
                self.interval *= 0.92
                if self.interval < 0.01:
                    self.interval = 0.0

    def failure(self) -> None:
        with self.lock:
            self.failures += 1
            self.fail_streak += 1
            if self.fail_streak >= 3:
                penalty = min(120.0, 5.0 * (2 ** min(5, self.fail_streak - 3)))
                self.open_until = time.monotonic() + penalty

    def rate_limited(self, retry_after: float) -> None:
        with self.lock:
            self.rate_limits += 1
            delay = retry_after if retry_after > 0 else min(30.0, 0.5 * (2 ** min(6, self.rate_limits)))
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + delay)
            self.interval = min(2.0, max(0.05, self.interval * 1.8 if self.interval else 0.1))


class Fetcher:
    def __init__(
        self,
        workers: int,
        gateways: Sequence[str] | None = None,
        allow_direct: bool = True,
        transport_proxy: str = "",
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        max_body: int = DEFAULT_MAX_BODY,
        gateway_capacity: int = 4,
    ) -> None:
        prefixes: list[str] = []
        if allow_direct:
            prefixes.append("")
        prefixes.extend(gateways or [])
        seen: set[str] = set()
        self.endpoints: list[Endpoint] = []
        for prefix in prefixes:
            normalized = prefix.strip().rstrip("/") if prefix and "{url}" not in prefix else prefix.strip()
            if normalized in seen:
                continue
            seen.add(normalized)
            capacity = workers if not normalized else gateway_capacity
            self.endpoints.append(Endpoint(prefix, capacity))
        if not self.endpoints:
            raise AppError("At least one direct or gateway endpoint is required")
        self.workers = max(1, workers)
        self.transport_proxy = transport_proxy.strip()
        self.connect_timeout = max(0.5, connect_timeout)
        self.read_timeout = max(1.0, read_timeout)
        self.max_body = max(1024, max_body)
        self._local = threading.local()
        self.stats: Counter[str] = Counter()
        self._stats_lock = threading.Lock()

    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is not None:
            return session
        session = requests.Session()
        session.headers.update(
            {
                "User-Agent": USER_AGENT,
                "Accept-Encoding": "gzip, deflate",
                "Connection": "keep-alive",
            }
        )
        pool_size = max(4, self.workers)
        adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size, max_retries=0, pool_block=True)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        if self.transport_proxy:
            session.proxies.update({"http": self.transport_proxy, "https": self.transport_proxy})
        self._local.session = session
        return session

    def close_thread_session(self) -> None:
        session = getattr(self._local, "session", None)
        if session is not None:
            session.close()
            self._local.session = None

    def _increment(self, key: str) -> None:
        with self._stats_lock:
            self.stats[key] += 1

    def _ordered_endpoints(self) -> list[Endpoint]:
        now = time.monotonic()
        available = [ep for ep in self.endpoints if ep.available(now)]
        if available:
            return sorted(available, key=lambda ep: ep.score(now))
        earliest = min(self.endpoints, key=lambda ep: ep.open_until)
        delay = earliest.open_until - now
        if delay > 0:
            time.sleep(min(delay, 2.0))
        return [earliest]

    def _read_response(self, response: requests.Response, limit: int) -> tuple[bytes, bool]:
        chunks: list[bytes] = []
        total = 0
        truncated = False
        for chunk in response.iter_content(chunk_size=65536):
            if not chunk:
                continue
            remaining = limit - total
            if remaining <= 0:
                truncated = True
                break
            if len(chunk) > remaining:
                chunks.append(chunk[:remaining])
                total += remaining
                truncated = True
                break
            chunks.append(chunk)
            total += len(chunk)
        return b"".join(chunks), truncated

    def _request_once(self, endpoint: Endpoint, url: str, expect: str | None, max_body: int) -> FetchResponse:
        full_url = endpoint.build(url)
        headers: dict[str, str] = {}
        if not endpoint.direct:
            headers.update({"Origin": "https://web.archive.org", "X-Requested-With": "XMLHttpRequest"})
        if expect == "json":
            headers["Accept"] = "application/json,text/plain;q=0.9,*/*;q=0.1"
        else:
            headers["Accept"] = "text/html,application/json;q=0.9,*/*;q=0.8"

        started = time.monotonic()
        endpoint.wait_ready()
        try:
            with endpoint.semaphore:
                with self._session().get(
                    full_url,
                    headers=headers,
                    timeout=(self.connect_timeout, self.read_timeout),
                    allow_redirects=True,
                    stream=True,
                ) as response:
                    status = int(response.status_code)
                    content_type = response.headers.get("Content-Type", "")
                    if status in MISSING_STATUS:
                        endpoint.success(time.monotonic() - started)
                        self._increment("missing")
                        return FetchResponse(None, status, endpoint.label, time.monotonic() - started, str(response.url), content_type)
                    if status in TRANSIENT_STATUS:
                        retry_after = parse_retry_after(response.headers.get("Retry-After"))
                        endpoint.rate_limited(retry_after) if status in {429, 503, 509} else endpoint.failure()
                        self._increment(f"http_{status}")
                        return FetchResponse(None, status, endpoint.label, time.monotonic() - started, str(response.url), content_type)
                    if status != 200:
                        endpoint.failure()
                        self._increment(f"http_{status}")
                        return FetchResponse(None, status, endpoint.label, time.monotonic() - started, str(response.url), content_type)
                    body, truncated = self._read_response(response, max_body)
        except requests.RequestException as exc:
            endpoint.failure()
            self._increment("network_error")
            return FetchResponse(None, None, endpoint.label, time.monotonic() - started, error=f"{type(exc).__name__}: {exc}")

        elapsed = time.monotonic() - started
        final_url = str(response.url)
        if not is_valid_body(body, expect):
            endpoint.failure()
            self._increment("invalid_body")
            return FetchResponse(None, 200, endpoint.label, elapsed, full_url, "", truncated, "invalid response body")
        endpoint.success(elapsed)
        self._increment("success")
        if truncated:
            self._increment("truncated")
        return FetchResponse(body, 200, endpoint.label, elapsed, final_url, content_type, truncated)

    def fetch(
        self,
        url: str,
        *,
        expect: str | None = None,
        retries: int = 3,
        max_body: int | None = None,
    ) -> FetchResponse:
        limit = max_body or self.max_body
        last = FetchResponse(None, None, "", 0.0, error="not attempted")
        attempts = max(1, retries)
        for round_index in range(attempts):
            endpoints = self._ordered_endpoints()
            for endpoint in endpoints:
                result = self._request_once(endpoint, url, expect, limit)
                last = result
                if result.ok:
                    return result
                if result.status in MISSING_STATUS and endpoint.direct:
                    return result
            if round_index + 1 < attempts:
                delay = min(8.0, 0.25 * (2 ** round_index)) + random.uniform(0.0, 0.2)
                time.sleep(delay)
        self._increment("failed")
        return last

    def probe(self) -> list[tuple[str, bool, float]]:
        probe_url = CDX_API + "?" + urlencode(
            {
                "url": "archive.org",
                "output": "json",
                "fl": "timestamp",
                "limit": "1",
            }
        )

        def check(endpoint: Endpoint) -> tuple[str, bool, float]:
            result = self._request_once(endpoint, probe_url, "json", 1024 * 1024)
            return endpoint.label, result.ok, result.elapsed

        with ThreadPoolExecutor(max_workers=len(self.endpoints)) as pool:
            results = list(pool.map(check, self.endpoints))
        return results

    def stats_dict(self) -> dict[str, int]:
        with self._stats_lock:
            return dict(self.stats)


class MetadataParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.title_parts: list[str] = []
        self.scripts: list[str] = []
        self._in_title = False
        self._script_capture = False
        self._script_buffer: list[str] = []
        self._script_size = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attrs_dict = {str(k).casefold(): (v or "") for k, v in attrs}
        tag_name = tag.casefold()
        if tag_name == "title":
            self._in_title = True
        elif tag_name == "meta":
            key = (attrs_dict.get("property") or attrs_dict.get("name") or attrs_dict.get("itemprop") or "").casefold()
            content = attrs_dict.get("content", "")
            if key and content and key not in self.meta:
                self.meta[key] = content
        elif tag_name == "script":
            script_type = attrs_dict.get("type", "").casefold()
            script_id = attrs_dict.get("id", "").casefold()
            self._script_capture = (
                "json" in script_type
                or script_id in {"__next_data__", "react-root", "initial-state"}
                or bool(attrs_dict.get("data-testid"))
            )
            self._script_buffer = []
            self._script_size = 0

    def handle_endtag(self, tag: str) -> None:
        tag_name = tag.casefold()
        if tag_name == "title":
            self._in_title = False
        elif tag_name == "script":
            if self._script_capture and self._script_buffer:
                self.scripts.append("".join(self._script_buffer))
            self._script_capture = False
            self._script_buffer = []
            self._script_size = 0

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)
        if self._script_capture and self._script_size < 2 * 1024 * 1024:
            remaining = 2 * 1024 * 1024 - self._script_size
            piece = data[:remaining]
            self._script_buffer.append(piece)
            self._script_size += len(piece)

    @property
    def title(self) -> str:
        return clean_text("".join(self.title_parts))


def _iter_json_dicts(root: Any, limit: int = MAX_JSON_NODES) -> Iterator[dict[str, Any]]:
    stack = [root]
    seen = 0
    while stack and seen < limit:
        node = stack.pop()
        seen += 1
        if isinstance(node, dict):
            yield node
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)


def _deep_get(node: Any, path: Sequence[str]) -> Any:
    current = node
    for part in path:
        if not isinstance(current, dict):
            return None
        current = current.get(part)
    return current


def _extract_media_from_object(node: dict[str, Any]) -> list[str]:
    urls: list[str] = []
    containers: list[Any] = []
    for key in ("extended_entities", "entities"):
        value = node.get(key)
        if isinstance(value, dict):
            containers.extend(value.get("media") or [])
    media_value = node.get("media")
    if isinstance(media_value, list):
        containers.extend(media_value)
    elif isinstance(media_value, dict):
        containers.append(media_value)

    for media in containers:
        if not isinstance(media, dict):
            continue
        for key in ("media_url_https", "media_url", "url", "preview_image_url"):
            value = media.get(key)
            if isinstance(value, str) and value.startswith(("http://", "https://", "//")):
                urls.append(value)
        video_info = media.get("video_info")
        if isinstance(video_info, dict):
            variants = [v for v in video_info.get("variants") or [] if isinstance(v, dict) and v.get("url")]
            variants.sort(key=lambda item: safe_int(item.get("bitrate")) or 0, reverse=True)
            if variants:
                urls.append(str(variants[0]["url"]))
    for key in ("media_url_https", "media_url", "preview_image_url"):
        value = node.get(key)
        if isinstance(value, str) and value.startswith(("http://", "https://", "//")):
            urls.append(value)
    return unique_strings(urls)


def _tweet_candidate(node: dict[str, Any], tweet_id: str) -> tuple[int, ParsedContent] | None:
    candidates: list[tuple[dict[str, Any], str]] = [(node, "json")]
    legacy = node.get("legacy")
    if isinstance(legacy, dict):
        candidates.append((legacy, "graphql"))
    extended = node.get("extended_tweet")
    if isinstance(extended, dict):
        candidates.append((extended, "extended"))

    best: tuple[int, ParsedContent] | None = None
    parent_id = str(node.get("rest_id") or node.get("id_str") or node.get("id") or "")
    for obj, source in candidates:
        object_id = str(obj.get("id_str") or obj.get("id") or parent_id or "")
        text_options = [
            (_deep_get(node, ("note_tweet", "note_tweet_results", "result", "text")), 115),
            (_deep_get(obj, ("note_tweet", "note_tweet_results", "result", "text")), 115),
            (_deep_get(obj, ("extended_tweet", "full_text")), 105),
            (obj.get("full_text"), 100),
            (obj.get("text"), 75),
        ]
        text = ""
        base_score = 0
        for value, score in text_options:
            cleaned = clean_text(value)
            if cleaned and len(cleaned) > len(text):
                text = cleaned
                base_score = score
        if not text:
            continue

        tweet_signals = sum(
            1
            for key in (
                "created_at",
                "conversation_id_str",
                "favorite_count",
                "retweet_count",
                "reply_count",
                "lang",
                "entities",
                "extended_entities",
                "in_reply_to_status_id_str",
                "public_metrics",
            )
            if key in obj or key in node
        )
        if object_id and tweet_id and object_id != tweet_id:
            if tweet_signals < 3:
                continue
            id_score = -40
        elif object_id and tweet_id and object_id == tweet_id:
            id_score = 120
        else:
            id_score = 0
        if not object_id and tweet_signals < 2 and source == "json":
            continue

        content = ParsedContent(text=text, source=source)
        content.created_at_api = str(obj.get("created_at") or node.get("created_at") or "")
        content.lang = str(obj.get("lang") or node.get("lang") or "")
        content.reply_to = str(
            obj.get("in_reply_to_status_id_str")
            or obj.get("in_reply_to_status_id")
            or node.get("in_reply_to_status_id_str")
            or ""
        )
        content.reply_user = str(obj.get("in_reply_to_screen_name") or node.get("in_reply_to_screen_name") or "")
        content.reply_user_id = str(obj.get("in_reply_to_user_id_str") or node.get("in_reply_to_user_id_str") or "")

        metrics = obj.get("public_metrics") if isinstance(obj.get("public_metrics"), dict) else {}
        content.like_count = safe_int(metrics.get("like_count") if metrics else obj.get("favorite_count"))
        content.retweet_count = safe_int(metrics.get("retweet_count") if metrics else obj.get("retweet_count"))
        content.reply_count = safe_int(metrics.get("reply_count") if metrics else obj.get("reply_count"))
        content.quote_count = safe_int(metrics.get("quote_count") if metrics else obj.get("quote_count"))
        content.media = unique_strings(_extract_media_from_object(node) + _extract_media_from_object(obj))

        score = base_score + id_score + tweet_signals * 4 + min(len(text), 1000) // 20 + len(content.media) * 3
        content.quality = score
        if best is None or score > best[0]:
            best = (score, content)
    return best


def extract_json_object(root: Any, tweet_id: str) -> ParsedContent | None:
    best: tuple[int, ParsedContent] | None = None
    media_pool: list[str] = []
    for node in _iter_json_dicts(root):
        media_pool.extend(_extract_media_from_object(node))
        candidate = _tweet_candidate(node, tweet_id)
        if candidate and (best is None or candidate[0] > best[0]):
            best = candidate
    if not best:
        return None
    content = best[1]
    content.media = unique_strings(content.media + media_pool)
    return content


def extract_json_content(raw: bytes, tweet_id: str) -> ParsedContent | None:
    stripped = raw.lstrip(b"\xef\xbb\xbf \t\r\n")
    if stripped.startswith(b")]}'"):
        stripped = stripped.split(b"\n", 1)[-1]
    try:
        root = json.loads(stripped.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return extract_json_object(root, tweet_id)


def extract_html_content(raw: bytes, tweet_id: str) -> ParsedContent | None:
    text = raw.decode("utf-8", errors="replace")
    parser = MetadataParser()
    try:
        parser.feed(text)
    except Exception:
        pass

    candidates: list[tuple[int, str, str]] = []
    for key, score in (
        ("og:description", 95),
        ("twitter:description", 90),
        ("description", 70),
    ):
        value = clean_text(parser.meta.get(key, ""))
        if value:
            candidates.append((score + min(len(value), 500) // 25, value, "meta"))

    title = parser.title
    title_match = TITLE_TWEET_RE.search(title)
    if title_match:
        value = clean_text(title_match.group(1))
        if value:
            candidates.append((85 + min(len(value), 500) // 25, value, "title"))

    best_json: ParsedContent | None = None
    for script in parser.scripts:
        stripped = script.strip()
        if not stripped or stripped[:1] not in "[{":
            continue
        try:
            root = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        candidate = extract_json_object(root, tweet_id)
        if candidate and (best_json is None or candidate.quality > best_json.quality):
            best_json = candidate

    for match in JSON_STRING_FIELD_RE.finditer(text):
        start = max(0, match.start() - 1500)
        end = min(len(text), match.end() + 1500)
        context = text[start:end]
        if tweet_id and tweet_id not in context and match.group("key") == "text":
            continue
        try:
            value = clean_text(json.loads(match.group("value")))
        except json.JSONDecodeError:
            continue
        if value:
            score = 92 if match.group("key") == "full_text" else 72
            if tweet_id and tweet_id in context:
                score += 30
            candidates.append((score + min(len(value), 500) // 25, value, "embedded-json"))

    media = unique_strings(
        parser.meta.get(key, "")
        for key in ("og:image", "og:image:secure_url", "twitter:image", "twitter:image:src")
    )
    if best_json:
        best_json.title = title
        best_json.description = clean_text(parser.meta.get("og:description", ""))
        best_json.media = unique_strings(best_json.media + media)
        best_json.quality += 10
        return best_json
    if not candidates:
        return ParsedContent(media=media, title=title, description=clean_text(parser.meta.get("og:description", "")), source="html", quality=len(media))
    score, value, source = max(candidates, key=lambda item: (item[0], len(item[1])))
    return ParsedContent(
        text=value,
        media=media,
        source=source,
        title=title,
        description=clean_text(parser.meta.get("og:description", "")),
        quality=score + len(media) * 3,
    )


def extract_snapshot(raw: bytes, mimetype: str, tweet_id: str) -> ParsedContent | None:
    stripped = raw.lstrip(b"\xef\xbb\xbf \t\r\n")
    mime = (mimetype or "").casefold()
    if "json" in mime or stripped[:1] in {b"{", b"["}:
        parsed = extract_json_content(raw, tweet_id)
        if parsed:
            return parsed
    return extract_html_content(raw, tweet_id)


def extract_profile(raw: bytes, username: str) -> ProfileContent | None:
    text = raw.decode("utf-8", errors="replace")
    parser = MetadataParser()
    try:
        parser.feed(text)
    except Exception:
        pass
    title = parser.title
    name = clean_text(parser.meta.get("og:title", ""))
    if not name:
        name = title
    title_match = re.match(rf"(.+?)\s*\(@{re.escape(username)}\)", name, re.IGNORECASE)
    if title_match:
        name = clean_text(title_match.group(1))
    bio = clean_text(parser.meta.get("og:description", "") or parser.meta.get("description", ""))
    avatar = parser.meta.get("og:image", "") or parser.meta.get("twitter:image", "")
    profile = ProfileContent(name=name, handle=username, bio=bio, avatar=avatar)
    for key, pattern in COUNT_PATTERNS.items():
        match = pattern.search(text)
        if match:
            setattr(profile, key, safe_int(match.group(1)))
    if not any((profile.name, profile.bio, profile.avatar, profile.followers is not None)):
        return None
    return profile




def snapshot_attempt_key(snapshot: Snapshot) -> str:
    return f"{snapshot.timestamp}|{snapshot.digest}|{snapshot.original}"

def rank_snapshots(snaps: Sequence[Snapshot]) -> list[Snapshot]:
    def key(snapshot: Snapshot) -> tuple[int, int, int, str]:
        mime = snapshot.mimetype.casefold()
        json_rank = 0 if "json" in mime else 1
        status_rank = 0 if snapshot.statuscode == "200" else (2 if snapshot.statuscode in REDIRECT_STATUS else 1)
        size_rank = 0 if snapshot.length > 100 else 1
        return json_rank, status_rank, size_rank, snapshot.timestamp

    ordered = sorted(snaps, key=key)
    unique: list[Snapshot] = []
    duplicates: list[Snapshot] = []
    seen_digest: set[str] = set()
    for snapshot in ordered:
        digest_key = snapshot.digest or f"{snapshot.timestamp}|{snapshot.original}"
        if digest_key in seen_digest:
            duplicates.append(snapshot)
        else:
            seen_digest.add(digest_key)
            unique.append(snapshot)
    useful = [snap for snap in unique if snap.statuscode not in REDIRECT_STATUS]
    redirects = [snap for snap in unique if snap.statuscode in REDIRECT_STATUS]
    return useful + redirects + duplicates


def build_patterns(username: str, broad_scan: bool = False) -> list[PatternSpec]:
    user = username.strip().lstrip("@").casefold()
    status_hosts = (
        "twitter.com",
        "www.twitter.com",
        "mobile.twitter.com",
        "m.twitter.com",
        "x.com",
        "www.x.com",
        "mobile.x.com",
    )
    patterns: list[PatternSpec] = []
    for host in status_hosts:
        for route in ("status", "statuses"):
            key = f"tweet|{host}|{user}|{route}"
            patterns.append(PatternSpec(key, f"{host}/{user}/{route}/", "prefix", "tweet"))
        patterns.append(PatternSpec(f"profile|{host}|{user}|plain", f"{host}/{user}", "exact", "profile"))
        patterns.append(PatternSpec(f"profile|{host}|{user}|slash", f"{host}/{user}/", "exact", "profile"))
    if broad_scan:
        for host in ("twitter.com", "x.com"):
            patterns.append(PatternSpec(f"broad|{host}|{user}", f"{host}/{user}/", "prefix", "broad"))
    return patterns


def bounded_executor_map(
    executor: ThreadPoolExecutor,
    items: Iterable[Any],
    submit: Callable[[Any], Future[Any]],
    max_pending: int,
) -> Iterator[tuple[Any, Future[Any]]]:
    iterator = iter(items)
    pending: dict[Future[Any], Any] = {}
    for _ in range(max(1, max_pending)):
        try:
            item = next(iterator)
        except StopIteration:
            break
        pending[submit(item)] = item
    while pending:
        done, _ = wait(pending, return_when=FIRST_COMPLETED)
        for future in done:
            item = pending.pop(future)
            yield item, future
            try:
                next_item = next(iterator)
            except StopIteration:
                continue
            pending[submit(next_item)] = next_item


class WaybackTwitterScraper:
    def __init__(self, args: argparse.Namespace) -> None:
        self.username = args.username.strip().lstrip("@")
        if not re.fullmatch(r"[A-Za-z0-9_]{1,30}", self.username):
            raise AppError("Invalid username")
        self.username_lower = self.username.casefold()
        self.output_dir = Path(args.output).expanduser().resolve() / f"wayback-{self.username_lower}"
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.logger = Logger(args.quiet)
        self.workers = max(1, args.workers)
        self.cdx_workers = max(1, args.cdx_workers)
        self.cdx_page_size = max(1, args.cdx_page_size)
        self.cdx_max_records = max(0, args.cdx_max_records)
        self.max_snapshots = max(1, args.max_snapshots)
        self.profile_per_year = max(1, args.profiles_per_year)
        self.from_ts = args.from_date or ""
        self.to_ts = args.to_date or ""
        for label, value in (("--from", self.from_ts), ("--to", self.to_ts)):
            if value and not re.fullmatch(r"\d{1,14}", value):
                raise AppError(f"{label} must contain 1 to 14 digits")
        if self.from_ts and self.to_ts and self.from_ts.ljust(14, "0") > self.to_ts.ljust(14, "9"):
            raise AppError("--from must not be later than --to")
        self.refresh_index = args.refresh_index or args.no_resume
        self.refresh_content = args.refresh_content or args.no_resume
        self.broad_scan = args.broad_scan
        self.allow_partial_index = args.allow_partial_index
        self.cdx_errors: list[str] = []
        self.fetcher = Fetcher(
            workers=self.workers,
            gateways=args.proxy,
            allow_direct=not args.no_direct,
            transport_proxy=args.transport_proxy,
            connect_timeout=args.connect_timeout,
            read_timeout=args.timeout,
            max_body=int(args.max_body_mb * 1024 * 1024),
            gateway_capacity=args.gateway_capacity,
        )
        self.db = ArchiveDB(self.output_dir / "archive.sqlite3")
        if self.refresh_index:
            self.db.clear_index()
        if self.refresh_content:
            self.db.clear_content()
        self.cdx_rows: list[Snapshot] = []
        self.tweet_snaps: dict[str, list[Snapshot]] = defaultdict(list)
        self.profile_snaps: list[Snapshot] = []
        self.false_positives: Counter[str] = Counter()
        self.tweets: dict[str, dict[str, Any]] = {}
        self.profiles: list[dict[str, Any]] = []

    def close(self) -> None:
        self.fetcher.close_thread_session()
        self.db.close()

    def probe(self) -> None:
        results = self.fetcher.probe()
        alive = [item for item in results if item[1]]
        details = ", ".join(f"{label}={'ok' if ok else 'unavailable'} ({elapsed:.2f}s)" for label, ok, elapsed in results)
        self.logger.info(f"Endpoints: {details}")
        if not alive:
            raise AppError("No endpoint returned a valid CDX response")

    def _query_pattern(self, spec: PatternSpec) -> tuple[str, int, int]:
        fingerprint = (
            f"v3|{spec.key}|{self.from_ts}|{self.to_ts}|"
            f"{self.cdx_page_size}|{self.cdx_max_records}"
        )
        resume_key, complete, rows_seen = self.db.get_query_state(fingerprint)
        if complete:
            return spec.key, 0, rows_seen
        inserted_total = 0
        page = 0
        while True:
            params: list[tuple[str, str]] = [
                ("url", spec.url),
                ("matchType", spec.match_type),
                ("output", "json"),
                ("fl", "timestamp,original,mimetype,statuscode,digest,length"),
                ("limit", str(self.cdx_page_size)),
                ("showResumeKey", "true"),
            ]
            if self.from_ts:
                params.append(("from", self.from_ts))
            if self.to_ts:
                params.append(("to", self.to_ts))
            if resume_key:
                params.append(("resumeKey", resume_key))
            url = CDX_API + "?" + urlencode(params)
            response = self.fetcher.fetch(url, expect="json", retries=4, max_body=64 * 1024 * 1024)
            if not response.ok or response.body is None:
                raise AppError(f"CDX query failed for {spec.url}: {response.error or response.status}")
            rows, next_key = parse_cdx_page(response.body)
            rows_seen += len(rows)
            page += 1
            reached_limit = self.cdx_max_records > 0 and rows_seen >= self.cdx_max_records
            if reached_limit:
                excess = rows_seen - self.cdx_max_records
                if excess > 0:
                    rows = rows[:-excess]
                    rows_seen = self.cdx_max_records
            done = not next_key or reached_limit
            inserted_total += self.db.save_cdx_page(
                fingerprint,
                rows,
                "" if done else next_key,
                done,
                rows_seen,
            )
            if done:
                break
            if next_key == resume_key:
                raise AppError(f"CDX resume key did not advance for {spec.url}")
            resume_key = next_key
        return spec.key, inserted_total, rows_seen

    def fetch_cdx(self) -> None:
        patterns = build_patterns(self.username_lower, self.broad_scan)
        self.logger.info(f"Index discovery: {len(patterns)} queries")
        errors: list[str] = []
        with ThreadPoolExecutor(max_workers=min(self.cdx_workers, len(patterns))) as pool:
            future_map = {pool.submit(self._query_pattern, spec): spec for spec in patterns}
            for future in as_completed(future_map):
                spec = future_map[future]
                try:
                    key, inserted, seen = future.result()
                    self.logger.info(f"  {key}: {seen} rows, {inserted} new")
                except Exception as exc:
                    errors.append(f"{spec.url}: {exc}")
                    self.logger.error(f"  {spec.key}: failed ({exc})")
        self.cdx_rows = self.db.load_cdx()
        if errors and not self.allow_partial_index:
            raise AppError(
                f"{len(errors)} CDX queries failed; cached progress was preserved. "
                "Use --allow-partial-index to continue with incomplete index data."
            )
        if not self.cdx_rows and errors:
            raise AppError("All CDX queries failed")
        self.cdx_errors = errors
        self.logger.info(f"Index records: {len(self.cdx_rows)}")

    def classify(self) -> None:
        user = self.username_lower
        tweet_seen: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
        profile_seen: set[tuple[str, str, str]] = set()
        for snapshot in self.cdx_rows:
            identified = identify_tweet(snapshot.original)
            if identified:
                account, tweet_id = identified
                if account == user:
                    key = (snapshot.timestamp, snapshot.original, snapshot.digest)
                    if key not in tweet_seen[tweet_id]:
                        tweet_seen[tweet_id].add(key)
                        self.tweet_snaps[tweet_id].append(snapshot)
                else:
                    self.false_positives[account] += 1
                continue
            if is_profile_url(snapshot.original, user):
                key = (snapshot.timestamp, snapshot.original, snapshot.digest)
                if key not in profile_seen:
                    profile_seen.add(key)
                    self.profile_snaps.append(snapshot)
        for snapshots in self.tweet_snaps.values():
            snapshots.sort(key=lambda item: item.timestamp)
        self.profile_snaps.sort(key=lambda item: item.timestamp)
        self.logger.info(
            f"Classified: {len(self.tweet_snaps)} tweets, {len(self.profile_snaps)} profile captures"
        )

    def _base_tweet_payload(self, tweet_id: str, snapshot_count: int) -> dict[str, Any]:
        dt = snowflake_datetime(tweet_id)
        return {
            "id": tweet_id,
            "username": self.username,
            "date": dt.isoformat() if dt else "",
            "snapshot_count": snapshot_count,
            "text": "",
            "media": [],
            "state": "missing",
            "quality": 0,
            "reason": "content_not_recovered",
            "parser_version": PARSER_VERSION,
        }

    def _process_tweet(self, item: tuple[str, list[Snapshot]]) -> dict[str, Any]:
        tweet_id, snapshots = item
        ordered = rank_snapshots(snapshots)
        payload = self._base_tweet_payload(tweet_id, len(snapshots))
        if ordered and all(s.statuscode in ARCHIVED_ERROR_STATUS for s in ordered):
            payload["reason"] = "archived_error_response"
            payload["capture_ts"] = ordered[0].timestamp
            payload["source_url"] = ordered[0].original
            payload["wayback_url"] = wayback_url(ordered[0], "")
            return payload

        best_partial: ParsedContent | None = None
        best_snapshot: Snapshot | None = None
        primary = ordered[: self.max_snapshots]
        for snapshot in primary:
            attempt_key = snapshot_attempt_key(snapshot)
            outcome = self.db.attempt_outcome(tweet_id, attempt_key, "id_")
            if outcome in {"parsed", "empty", "missing"}:
                continue
            response = self.fetcher.fetch(wayback_url(snapshot, "id_"), retries=3)
            if response.status in MISSING_STATUS:
                self.db.save_attempt(tweet_id, attempt_key, "id_", "missing", str(response.status))
                continue
            if not response.ok or response.body is None:
                continue
            content = extract_snapshot(response.body, snapshot.mimetype, tweet_id)
            if content and (best_partial is None or content.quality > best_partial.quality):
                best_partial = content
                best_snapshot = snapshot
            if content and content.text:
                self.db.save_attempt(tweet_id, attempt_key, "id_", "parsed")
                return self._merge_tweet_payload(payload, content, snapshot, response)
            if not response.truncated:
                self.db.save_attempt(tweet_id, attempt_key, "id_", "empty")

        for snapshot in primary[:2]:
            attempt_key = snapshot_attempt_key(snapshot)
            for variant in ("if_", ""):
                outcome = self.db.attempt_outcome(tweet_id, attempt_key, variant or "view")
                if outcome in {"parsed", "empty", "missing"}:
                    continue
                response = self.fetcher.fetch(wayback_url(snapshot, variant), retries=2)
                attempt_variant = variant or "view"
                if response.status in MISSING_STATUS:
                    self.db.save_attempt(tweet_id, attempt_key, attempt_variant, "missing", str(response.status))
                    continue
                if not response.ok or response.body is None:
                    continue
                content = extract_snapshot(response.body, snapshot.mimetype, tweet_id)
                if content and (best_partial is None or content.quality > best_partial.quality):
                    best_partial = content
                    best_snapshot = snapshot
                if content and content.text:
                    self.db.save_attempt(tweet_id, attempt_key, attempt_variant, "parsed")
                    return self._merge_tweet_payload(payload, content, snapshot, response)
                if not response.truncated:
                    self.db.save_attempt(tweet_id, attempt_key, attempt_variant, "empty")

        if best_partial and best_snapshot:
            payload = self._merge_tweet_payload(payload, best_partial, best_snapshot, None)
            payload["state"] = "partial"
            payload["reason"] = "metadata_only"
        return payload

    def _merge_tweet_payload(
        self,
        payload: dict[str, Any],
        content: ParsedContent,
        snapshot: Snapshot,
        response: FetchResponse | None,
    ) -> dict[str, Any]:
        merged = dict(payload)
        merged.update(content.to_dict())
        merged.update(
            {
                "capture_ts": snapshot.timestamp,
                "capture_date": format_capture(snapshot.timestamp),
                "source_url": snapshot.original,
                "wayback_url": wayback_url(snapshot, ""),
                "mimetype": snapshot.mimetype,
                "statuscode": snapshot.statuscode,
                "digest": snapshot.digest,
                "state": "complete" if content.text else "partial",
                "quality": content.quality,
                "reason": "" if content.text else "metadata_only",
                "parser_version": PARSER_VERSION,
            }
        )
        if response:
            merged["fetch_endpoint"] = response.endpoint
            merged["body_truncated"] = response.truncated
        return merged

    def fetch_tweets(self) -> None:
        cached = self.db.load_tweets()
        complete_cached = sum(
            1
            for tweet_id in self.tweet_snaps
            if cached.get(tweet_id, {}).get("state") == "complete"
            and cached.get(tweet_id, {}).get("parser_version") == PARSER_VERSION
        )
        todo = [
            (tweet_id, snapshots)
            for tweet_id, snapshots in self.tweet_snaps.items()
            if not (
                cached.get(tweet_id, {}).get("state") == "complete"
                and cached.get(tweet_id, {}).get("parser_version") == PARSER_VERSION
            )
        ]
        todo.sort(key=lambda item: int(item[0]), reverse=True)
        self.logger.info(f"Tweet retrieval: {len(todo)} pending, {complete_cached} complete in cache")
        total = len(todo)
        completed = 0
        started = time.monotonic()
        if todo:
            with ThreadPoolExecutor(max_workers=self.workers) as pool:
                submit = lambda item: pool.submit(self._process_tweet, item)
                for item, future in bounded_executor_map(pool, todo, submit, self.workers * 3):
                    tweet_id = item[0]
                    try:
                        payload = future.result()
                    except Exception as exc:
                        payload = self._base_tweet_payload(tweet_id, len(item[1]))
                        payload["reason"] = f"processing_error:{type(exc).__name__}"
                    self.db.save_tweet(tweet_id, payload)
                    cached[tweet_id] = payload
                    completed += 1
                    if completed == total or completed % max(1, min(100, total // 20 or 1)) == 0:
                        elapsed = max(0.001, time.monotonic() - started)
                        rate = completed / elapsed
                        self.logger.info(f"  {completed}/{total} ({rate:.2f} tweets/s)")
        self.tweets = self.db.load_tweets()

    def _select_profile_targets(self) -> list[Snapshot]:
        by_year: dict[str, list[Snapshot]] = defaultdict(list)
        seen: set[str] = set()
        for snapshot in sorted(self.profile_snaps, key=lambda item: item.timestamp):
            digest_key = snapshot.digest or f"{snapshot.timestamp}|{snapshot.original}"
            if digest_key in seen or snapshot.statuscode in REDIRECT_STATUS:
                continue
            seen.add(digest_key)
            by_year[snapshot.year].append(snapshot)
        selected: list[Snapshot] = []
        for year in sorted(by_year):
            candidates = by_year[year]
            successful = [item for item in candidates if item.statuscode == "200"]
            candidates = successful or candidates
            if self.profile_per_year == 1:
                selected.append(candidates[0])
                continue
            positions = {round(i * (len(candidates) - 1) / (self.profile_per_year - 1)) for i in range(self.profile_per_year)}
            selected.extend(candidates[position] for position in sorted(positions))
        unique: dict[tuple[str, str], Snapshot] = {}
        for snapshot in selected:
            unique[(snapshot.timestamp, snapshot.original)] = snapshot
        return sorted(unique.values(), key=lambda item: item.timestamp)

    def _fetch_profile(self, snapshot: Snapshot) -> dict[str, Any] | None:
        content: ProfileContent | None = None
        for variant in ("id_", "if_", ""):
            response = self.fetcher.fetch(wayback_url(snapshot, variant), retries=2)
            if not response.ok or response.body is None:
                continue
            content = extract_profile(response.body, self.username)
            if content:
                break
        if not content:
            return None
        payload = content.to_dict()
        payload.update(
            {
                "capture_ts": snapshot.timestamp,
                "capture_date": format_capture(snapshot.timestamp),
                "year": snapshot.year,
                "source_url": snapshot.original,
                "wayback_url": wayback_url(snapshot, ""),
                "mimetype": snapshot.mimetype,
                "statuscode": snapshot.statuscode,
            }
        )
        return payload

    def fetch_profiles(self) -> None:
        cached = {item.get("capture_ts"): item for item in self.db.load_profiles()}
        targets = [snapshot for snapshot in self._select_profile_targets() if snapshot.timestamp not in cached]
        self.logger.info(f"Profile retrieval: {len(targets)} pending")
        if targets:
            with ThreadPoolExecutor(max_workers=min(self.workers, len(targets))) as pool:
                for snapshot, future in bounded_executor_map(
                    pool,
                    targets,
                    lambda item: pool.submit(self._fetch_profile, item),
                    min(len(targets), self.workers * 2),
                ):
                    try:
                        payload = future.result()
                    except Exception:
                        payload = None
                    if payload:
                        self.db.save_profile(snapshot.timestamp, payload)
        self.profiles = self.db.load_profiles()

    def export(self) -> dict[str, Path]:
        tweets = sorted(self.tweets.values(), key=lambda item: int(item.get("id") or 0), reverse=True)
        jsonl_path = self.output_dir / f"{self.username_lower}-tweets.jsonl"
        with jsonl_path.open("w", encoding="utf-8") as handle:
            for tweet in tweets:
                handle.write(json_dumps(tweet) + "\n")

        csv_path = self.output_dir / f"{self.username_lower}-tweets.csv"
        fields = [
            "id",
            "date",
            "state",
            "text",
            "media",
            "lang",
            "like_count",
            "retweet_count",
            "reply_count",
            "quote_count",
            "capture_ts",
            "source_url",
            "wayback_url",
            "snapshot_count",
            "reason",
        ]
        with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            for tweet in tweets:
                row = dict(tweet)
                row["media"] = " | ".join(tweet.get("media") or [])
                writer.writerow(row)

        cdx_path = self.output_dir / f"{self.username_lower}-cdx.csv.gz"
        with gzip.open(cdx_path, "wt", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["timestamp", "original", "mimetype", "statuscode", "digest", "length"])
            for snapshot in self.cdx_rows:
                writer.writerow(
                    [snapshot.timestamp, snapshot.original, snapshot.mimetype, snapshot.statuscode, snapshot.digest, snapshot.length]
                )

        report_path = self.output_dir / f"{self.username_lower}-report.html"
        report_path.write_text(
            render_report(
                self.username,
                tweets,
                self.profiles,
                len(self.cdx_rows),
                dict(self.false_positives),
                self.fetcher.stats_dict(),
                self.cdx_errors,
                jsonl_path.name,
                csv_path.name,
                cdx_path.name,
            ),
            encoding="utf-8",
        )
        return {"report": report_path, "jsonl": jsonl_path, "csv": csv_path, "cdx": cdx_path}

    def run(self) -> dict[str, Path]:
        started = time.monotonic()
        self.db.set_meta("version", VERSION)
        self.db.set_meta("username", self.username)
        self.probe()
        self.fetch_cdx()
        self.classify()
        if not self.tweet_snaps and not self.profile_snaps:
            raise AppError("No matching tweet or profile captures were found")
        self.fetch_tweets()
        self.fetch_profiles()
        paths = self.export()
        complete = sum(1 for item in self.tweets.values() if item.get("state") == "complete")
        partial = sum(1 for item in self.tweets.values() if item.get("state") == "partial")
        missing = len(self.tweets) - complete - partial
        self.logger.info(
            f"Finished: {complete} complete, {partial} partial, {missing} missing; "
            f"{time.monotonic() - started:.1f}s"
        )
        self.logger.info(f"Report: {paths['report']}")
        return paths


REPORT_CSS = r"""
:root{color-scheme:dark;--bg:#0b0d10;--panel:#15181d;--line:#2a3038;--text:#ecf1f7;--muted:#93a0ae;--accent:#4ea1ff;--good:#65d69e;--warn:#f1c75b}
*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:var(--bg);color:var(--text);font:15px/1.55 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}.page{max-width:1120px;margin:auto;padding:32px 18px 80px}a{color:var(--accent);text-decoration:none}a:hover{text-decoration:underline}header{padding:30px;border:1px solid var(--line);border-radius:18px;background:linear-gradient(135deg,#16283d,#191c25)}h1{margin:0;font-size:2rem}header p{color:var(--muted);margin:.5rem 0 0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin:20px 0}.card,.tweet,.profile,.panel{background:var(--panel);border:1px solid var(--line);border-radius:14px}.card{padding:16px}.card b{display:block;font-size:1.6rem}.card span{color:var(--muted)}section{margin-top:34px}section h2{font-size:1.25rem;border-bottom:1px solid var(--line);padding-bottom:10px}.toolbar{display:flex;gap:10px;flex-wrap:wrap;margin:16px 0}.toolbar input,.toolbar select{background:#0f1216;color:var(--text);border:1px solid var(--line);border-radius:9px;padding:10px 12px}.toolbar input{min-width:280px;flex:1}.tweet{padding:16px;margin:12px 0}.meta{display:flex;justify-content:space-between;gap:12px;color:var(--muted);font-size:.82rem}.text{white-space:pre-wrap;overflow-wrap:anywhere;margin:10px 0}.missing{color:var(--muted);font-style:italic}.chips{display:flex;gap:7px;flex-wrap:wrap}.chip{font-size:.78rem;border:1px solid var(--line);border-radius:999px;padding:2px 8px;color:var(--muted)}.media{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:8px;margin-top:12px}.media img{width:100%;max-height:420px;object-fit:contain;background:#050607;border-radius:10px}.profiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px}.profile{padding:15px}.profile img{width:58px;height:58px;border-radius:50%;object-fit:cover}.profile .muted,.muted{color:var(--muted)}.bars{display:flex;align-items:flex-end;gap:8px;min-height:190px;padding:18px;overflow-x:auto}.bar{min-width:54px;text-align:center}.bar i{display:block;background:linear-gradient(#4ea1ff,#7e6cff);border-radius:7px 7px 0 0;min-height:3px}.bar small{display:block;color:var(--muted);margin-top:6px}.downloads{display:flex;gap:10px;flex-wrap:wrap}.download{padding:9px 12px;border:1px solid var(--line);border-radius:9px}.panel{padding:16px}.year-title{position:sticky;top:0;background:rgba(11,13,16,.94);backdrop-filter:blur(8px);padding:10px 0;z-index:2}.hidden{display:none!important}.pager{display:flex;align-items:center;justify-content:center;gap:10px;margin:18px 0}.pager button{background:#0f1216;color:var(--text);border:1px solid var(--line);border-radius:8px;padding:8px 12px;cursor:pointer}.pager button:disabled{opacity:.4;cursor:default}.result-count{text-align:center;color:var(--muted);font-size:.86rem}footer{margin-top:40px;color:var(--muted);font-size:.82rem}@media(max-width:640px){header{padding:22px}.meta{display:block}.toolbar input{min-width:100%}}
"""


def html_escape(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def render_report(
    username: str,
    tweets: Sequence[dict[str, Any]],
    profiles: Sequence[dict[str, Any]],
    cdx_count: int,
    false_positives: dict[str, int],
    fetch_stats: dict[str, int],
    cdx_errors: Sequence[str],
    jsonl_name: str,
    csv_name: str,
    cdx_name: str,
) -> str:
    state_counts = Counter(str(item.get("state") or "missing") for item in tweets)
    media_count = sum(len(item.get("media") or []) for item in tweets)
    years: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for tweet in tweets:
        date = str(tweet.get("date") or "")
        year = date[:4] if len(date) >= 4 else "unknown"
        years[year].append(tweet)
    ordered_years = sorted((year for year in years if year != "unknown"), reverse=True)
    if "unknown" in years:
        ordered_years.append("unknown")
    maximum = max((len(items) for items in years.values()), default=1)
    latest_profile = profiles[-1] if profiles else {}
    report_tweets = [
        {
            "id": str(tweet.get("id") or ""),
            "date": str(tweet.get("date") or ""),
            "year": (str(tweet.get("date") or "")[:4] or "unknown"),
            "state": str(tweet.get("state") or "missing"),
            "text": str(tweet.get("text") or ""),
            "media": list(tweet.get("media") or []),
            "lang": str(tweet.get("lang") or ""),
            "snapshot_count": int(tweet.get("snapshot_count") or 0),
            "wayback_url": str(tweet.get("wayback_url") or ""),
        }
        for tweet in tweets
    ]
    embedded_tweets = json_dumps(report_tweets).replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    year_options = "".join(
        f"<option value='{html_escape(year)}'>{html_escape(year)} ({len(years[year])})</option>"
        for year in ordered_years
    )

    parts = [
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>",
        "<meta name='viewport' content='width=device-width,initial-scale=1'>",
        f"<title>@{html_escape(username)} Wayback archive</title><style>{REPORT_CSS}</style></head><body><main class='page'>",
        "<header>",
        f"<h1>{html_escape(latest_profile.get('name') or username)}</h1>",
        f"<p>@{html_escape(username)} · Wayback Machine archive reconstruction</p>",
    ]
    if latest_profile.get("bio"):
        parts.append(f"<p>{html_escape(latest_profile['bio'])}</p>")
    parts.append("</header>")
    cards = [
        (len(tweets), "Tweets"),
        (state_counts["complete"], "Complete text"),
        (state_counts["partial"], "Metadata only"),
        (state_counts["missing"], "Unavailable text"),
        (media_count, "Media links"),
        (cdx_count, "CDX records"),
    ]
    parts.append("<div class='grid'>")
    for value, label in cards:
        parts.append(f"<div class='card'><b>{value:,}</b><span>{html_escape(label)}</span></div>")
    parts.append("</div>")
    parts.append("<section><h2>Exports</h2><div class='downloads'>")
    for filename, label in ((jsonl_name, "JSONL"), (csv_name, "CSV"), (cdx_name, "CDX CSV.GZ")):
        parts.append(f"<a class='download' href='{html_escape(filename)}'>{label}</a>")
    parts.append("</div></section>")

    if profiles:
        parts.append("<section><h2>Profile history</h2><div class='profiles'>")
        for profile in profiles:
            parts.append("<article class='profile'>")
            if profile.get("avatar"):
                parts.append(
                    f"<img loading='lazy' src='{html_escape(profile['avatar'])}' alt='' onerror=\"this.style.display='none'\">"
                )
            parts.append(f"<h3>{html_escape(profile.get('name') or username)}</h3>")
            parts.append(f"<div class='muted'>{html_escape(profile.get('capture_date') or '')}</div>")
            if profile.get("bio"):
                parts.append(f"<p>{html_escape(profile['bio'])}</p>")
            counts = []
            for key, label in (("followers", "followers"), ("following", "following"), ("statuses_count", "posts")):
                if profile.get(key) is not None:
                    counts.append(f"{int(profile[key]):,} {label}")
            if counts:
                parts.append(f"<p class='muted'>{' · '.join(counts)}</p>")
            if profile.get("wayback_url"):
                parts.append(f"<a href='{html_escape(profile['wayback_url'])}' target='_blank' rel='noreferrer'>Open capture</a>")
            parts.append("</article>")
        parts.append("</div></section>")

    if years:
        parts.append("<section><h2>Year distribution</h2><div class='panel bars'>")
        for year in reversed(ordered_years):
            count = len(years[year])
            height = max(3, round(150 * count / maximum))
            parts.append(f"<div class='bar'><i style='height:{height}px'></i><b>{count}</b><small>{html_escape(year)}</small></div>")
        parts.append("</div></section>")

    parts.append(
        "<section><h2>Tweet archive</h2><div class='toolbar'>"
        "<input id='search' type='search' placeholder='Search text or tweet ID'>"
        "<select id='state'><option value=''>All states</option><option value='complete'>Complete</option>"
        "<option value='partial'>Metadata only</option><option value='missing'>Unavailable</option></select>"
        f"<select id='year'><option value=''>All years</option>{year_options}</select></div>"
        "<div id='result-count' class='result-count'></div><div id='tweet-list'></div>"
        "<div class='pager'><button id='prev' type='button'>Previous</button><span id='page-label'></span>"
        "<button id='next' type='button'>Next</button></div>"
        "<noscript><div class='panel'>JavaScript is required to browse the embedded tweet index. The CSV and JSONL exports remain available.</div></noscript>"
        "</section>"
        f"<script id='tweet-data' type='application/json'>{embedded_tweets}</script>"
    )

    diagnostics = {
        "generated_at": utc_now_iso(),
        "version": VERSION,
        "fetch": fetch_stats,
        "false_positive_accounts": false_positives,
        "cdx_query_errors": list(cdx_errors),
    }
    parts.append(
        "<section><h2>Run metadata</h2><div class='panel'><pre>"
        + html_escape(json.dumps(diagnostics, ensure_ascii=False, indent=2))
        + "</pre></div></section>"
    )
    report_script = r"""<script>
const all=JSON.parse(document.getElementById('tweet-data').textContent);
const q=document.getElementById('search'),s=document.getElementById('state'),y=document.getElementById('year');
const list=document.getElementById('tweet-list'),count=document.getElementById('result-count');
const prev=document.getElementById('prev'),next=document.getElementById('next'),label=document.getElementById('page-label');
const size=200;let page=1,filtered=all,timer=0;
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const url=v=>/^https?:\/\//i.test(String(v||''))?esc(v):'#';
function card(t){
  const media=(t.media||[]).map(u=>`<a href="${url(u)}" target="_blank" rel="noreferrer"><img loading="lazy" src="${url(u)}" alt="Archived media" onerror="this.parentElement.style.display='none'"></a>`).join('');
  const chips=[`<span class="chip">${esc(t.state)}</span>`,t.lang?`<span class="chip">${esc(t.lang)}</span>`:'',t.snapshot_count?`<span class="chip">${Number(t.snapshot_count)} captures</span>`:'',t.wayback_url?`<a class="chip" href="${url(t.wayback_url)}" target="_blank" rel="noreferrer">Wayback</a>`:''].join('');
  return `<article class="tweet"><div class="meta"><span>${esc(t.date||'Unknown date')}</span><span>#${esc(t.id)}</span></div><div class="text ${t.text?'':'missing'}">${t.text?esc(t.text):'Text was not available in the selected captures.'}</div>${media?`<div class="media">${media}</div>`:''}<div class="chips">${chips}</div></article>`;
}
function render(){
  const pages=Math.max(1,Math.ceil(filtered.length/size));page=Math.min(Math.max(1,page),pages);const a=(page-1)*size;
  list.innerHTML=filtered.slice(a,a+size).map(card).join('')||'<div class="panel">No matching tweets.</div>';
  count.textContent=`${filtered.length.toLocaleString()} matching tweets`;label.textContent=`Page ${page} / ${pages}`;
  prev.disabled=page<=1;next.disabled=page>=pages;
}
function apply(){
  const term=q.value.trim().toLowerCase(),state=s.value,year=y.value;
  filtered=all.filter(t=>(!state||t.state===state)&&(!year||t.year===year)&&(!term||(String(t.id)+' '+String(t.text)).toLowerCase().includes(term)));
  page=1;render();
}
q.addEventListener('input',()=>{clearTimeout(timer);timer=setTimeout(apply,120)});
s.addEventListener('change',apply);y.addEventListener('change',apply);
prev.addEventListener('click',()=>{page--;render();window.scrollTo({top:list.offsetTop-20,behavior:'smooth'})});
next.addEventListener('click',()=>{page++;render();window.scrollTo({top:list.offsetTop-20,behavior:'smooth'})});
render();
</script>"""
    parts.append(
        "<footer>Results reflect publicly available Wayback Machine captures. Missing captures cannot be reconstructed.</footer>"
        "</main>" + report_script + "</body></html>"
    )
    return "".join(parts)


def run_benchmark(args: argparse.Namespace) -> int:
    logger = Logger(args.quiet)
    accounts = args.benchmark_accounts or ["jack", "internetarchive", "NASA"]
    fetcher = Fetcher(
        workers=min(args.workers, 8),
        gateways=args.proxy,
        allow_direct=not args.no_direct,
        transport_proxy=args.transport_proxy,
        connect_timeout=args.connect_timeout,
        read_timeout=args.timeout,
        max_body=int(args.max_body_mb * 1024 * 1024),
        gateway_capacity=args.gateway_capacity,
    )
    results: list[dict[str, Any]] = []
    try:
        probes = fetcher.probe()
        logger.info("Benchmark endpoints: " + ", ".join(f"{label}:{'ok' if ok else 'fail'}" for label, ok, _ in probes))
        if not any(ok for _, ok, _ in probes):
            logger.error("Benchmark failed: no endpoint returned a valid CDX response")
            return 2
        for account in accounts:
            params = {
                "url": f"twitter.com/{account}/status/",
                "matchType": "prefix",
                "output": "json",
                "fl": "timestamp,original,mimetype,statuscode,digest,length",
                "limit": "5",
                "showResumeKey": "true",
            }
            started = time.monotonic()
            response = fetcher.fetch(CDX_API + "?" + urlencode(params), expect="json", retries=3, max_body=4 * 1024 * 1024)
            item: dict[str, Any] = {
                "account": account,
                "cdx_ok": response.ok,
                "cdx_seconds": round(time.monotonic() - started, 3),
                "rows": 0,
                "snapshot_ok": False,
            }
            if response.ok and response.body:
                rows, resume_key = parse_cdx_page(response.body)
                item["rows"] = len(rows)
                item["has_resume_key"] = bool(resume_key)
                if rows:
                    snapshot = rank_snapshots(rows)[0]
                    snap_started = time.monotonic()
                    snap_response = fetcher.fetch(wayback_url(snapshot, "id_"), retries=2)
                    item["snapshot_ok"] = snap_response.ok
                    item["snapshot_seconds"] = round(time.monotonic() - snap_started, 3)
                    if snap_response.ok and snap_response.body:
                        parsed = extract_snapshot(snap_response.body, snapshot.mimetype, identify_tweet(snapshot.original)[1] if identify_tweet(snapshot.original) else "")
                        item["text_recovered"] = bool(parsed and parsed.text)
            results.append(item)
            logger.info(json.dumps(item, ensure_ascii=False))
    except Exception as exc:
        logger.error(f"Benchmark failed: {exc}")
        return 2
    finally:
        fetcher.close_thread_session()
    print(json.dumps({"version": VERSION, "results": results, "fetch_stats": fetcher.stats_dict()}, ensure_ascii=False, indent=2))
    return 0


def run_self_tests() -> int:
    class Tests(unittest.TestCase):
        def test_snowflake(self) -> None:
            self.assertEqual(snowflake_datetime("20").year, 2010)

        def test_identify_status(self) -> None:
            self.assertEqual(identify_tweet("https://mobile.twitter.com/Jack/status/123/photo/1"), ("jack", "123"))
            self.assertEqual(identify_tweet("http://twitter.com/jack/statuses/456"), ("jack", "456"))

        def test_profile_url(self) -> None:
            self.assertTrue(is_profile_url("https://www.x.com/Jack/", "jack"))
            self.assertFalse(is_profile_url("https://x.com/jack/status/1", "jack"))

        def test_cdx_resume_fixture(self) -> None:
            raw = json.dumps(
                [
                    ["urlkey", "timestamp", "original", "mimetype", "statuscode", "digest", "length"],
                    ["org,archive)/", "19970126045828", "http://www.archive.org:80/", "text/html", "200", "Q4YULN754FHV2U6Q5JUT6Q2P57WEWNNY", "1415"],
                    ["org,archive)/", "19971011050034", "http://www.archive.org:80/", "text/html", "200", "XAHDNHZ5P3GSSSNJ3DMEOJF7BMCCPZR3", "1402"],
                    ["org,archive)/", "19971211122953", "http://www.archive.org:80/", "text/html", "200", "XAHDNHZ5P3GSSSNJ3DMEOJF7BMCCPZR3", "1405"],
                    ["org,archive)/", "19971211122953", "http://www.archive.org:80/", "text/html", "200", "XAHDNHZ5P3GSSSNJ3DMEOJF7BMCCPZR3", "1405"],
                    ["org,archive)/", "19980109140106", "http://archive.org:80/", "text/html", "200", "XAHDNHZ5P3GSSSNJ3DMEOJF7BMCCPZR3", "1402"],
                    [],
                    ["eJzLL0rXSSxKzsgsS9XUVzC0tLQwMDSwNDQBkmYAgGMHoA"],
                ]
            ).encode()
            rows, key = parse_cdx_page(raw)
            self.assertEqual(len(rows), 5)
            self.assertEqual(key, "eJzLL0rXSSxKzsgsS9XUVzC0tLQwMDSwNDQBkmYAgGMHoA")

        def test_json_v1_full_text(self) -> None:
            raw = json.dumps(
                {
                    "id_str": "100",
                    "full_text": "complete tweet",
                    "text": "truncated…",
                    "created_at": "date",
                    "favorite_count": 7,
                    "retweet_count": 3,
                }
            ).encode()
            parsed = extract_json_content(raw, "100")
            self.assertIsNotNone(parsed)
            self.assertEqual(parsed.text, "complete tweet")
            self.assertEqual(parsed.like_count, 7)

        def test_json_v2(self) -> None:
            raw = json.dumps(
                {
                    "data": {"id": "200", "text": "v2 text", "lang": "en", "public_metrics": {"like_count": 4}},
                    "includes": {"media": [{"url": "https://img.example/a.jpg"}]},
                }
            ).encode()
            parsed = extract_json_content(raw, "200")
            self.assertEqual(parsed.text, "v2 text")
            self.assertIn("https://img.example/a.jpg", parsed.media)

        def test_graphql_note_tweet(self) -> None:
            raw = json.dumps(
                {
                    "data": {
                        "tweetResult": {
                            "result": {
                                "rest_id": "300",
                                "legacy": {"full_text": "short", "created_at": "date"},
                                "note_tweet": {"note_tweet_results": {"result": {"text": "long form tweet"}}},
                            }
                        }
                    }
                }
            ).encode()
            parsed = extract_json_content(raw, "300")
            self.assertEqual(parsed.text, "long form tweet")

        def test_html_meta(self) -> None:
            raw = b'<html><head><title>Jack on Twitter: "title text"</title><meta property="og:description" content="longer metadata text"><meta property="og:image" content="https://img.example/x.jpg"></head></html>'
            parsed = extract_html_content(raw, "1")
            self.assertEqual(parsed.text, "longer metadata text")
            self.assertEqual(parsed.media, ["https://img.example/x.jpg"])

        def test_html_embedded_json(self) -> None:
            raw = b'<html><script type="application/json">{"data":{"id":"9","text":"embedded tweet","created_at":"now"}}</script></html>'
            parsed = extract_html_content(raw, "9")
            self.assertEqual(parsed.text, "embedded tweet")

        def test_profile(self) -> None:
            raw = b'<html><head><meta property="og:title" content="Example (@user)"><meta property="og:description" content="Bio"><meta property="og:image" content="https://img.example/u.jpg"></head><body>{"followers_count":12,"friends_count":5}</body></html>'
            profile = extract_profile(raw, "user")
            self.assertEqual(profile.name, "Example")
            self.assertEqual(profile.followers, 12)

        def test_rank_unique_digest(self) -> None:
            rows = [
                Snapshot("20200101000000", "https://twitter.com/u/status/1", "text/html", "200", "A", 10),
                Snapshot("20200102000000", "https://twitter.com/u/status/1", "text/html", "200", "A", 10),
                Snapshot("20200103000000", "https://twitter.com/u/status/1", "application/json", "200", "B", 10),
            ]
            ranked = rank_snapshots(rows)
            self.assertEqual(ranked[0].digest, "B")
            self.assertEqual(ranked[-1].timestamp, "20200102000000")

        def test_db_roundtrip(self) -> None:
            with tempfile.TemporaryDirectory() as folder:
                db = ArchiveDB(Path(folder) / "x.sqlite3")
                row = Snapshot("20200101000000", "https://twitter.com/u/status/1", "text/html", "200", "A", 100)
                db.save_cdx_page("p", [row], "", True, 1)
                self.assertEqual(db.cdx_count(), 1)
                db.save_tweet("1", {"id": "1", "state": "complete", "quality": 10, "text": "x"})
                self.assertEqual(db.load_tweets()["1"]["text"], "x")
                db.close()

        def test_report(self) -> None:
            report = render_report(
                "user",
                [{"id": "1", "date": "2020-01-01T00:00:00+00:00", "state": "complete", "text": "hello", "media": []}],
                [],
                1,
                {},
                {},
                [],
                "a.jsonl",
                "a.csv",
                "a.csv.gz",
            )
            self.assertIn("hello", report)
            self.assertIn("<!doctype html>", report)
            hostile = render_report(
                "user",
                [{"id": "2", "date": "2020-01-01T00:00:00+00:00", "state": "complete", "text": "</script> & <x>", "media": []}],
                [], 1, {}, {}, [], "a.jsonl", "a.csv", "a.csv.gz"
            )
            self.assertNotIn("</script> & <x>", hostile)

        def test_fetch_retry_local(self) -> None:
            class Handler(BaseHTTPRequestHandler):
                calls = 0

                def do_GET(self) -> None:  # noqa: N802
                    Handler.calls += 1
                    if Handler.calls == 1:
                        self.send_response(429)
                        self.send_header("Retry-After", "0")
                        self.end_headers()
                        return
                    body = b'[["timestamp"],["20200101000000"]]'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *_: Any) -> None:
                    return

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                fetcher = Fetcher(2, connect_timeout=1, read_timeout=2)
                result = fetcher.fetch(f"http://127.0.0.1:{server.server_port}/x", expect="json", retries=2)
                self.assertTrue(result.ok)
                self.assertEqual(Handler.calls, 2)
            finally:
                server.shutdown()
                server.server_close()

        def test_body_limit_local(self) -> None:
            class Handler(BaseHTTPRequestHandler):
                def do_GET(self) -> None:  # noqa: N802
                    body = b"x" * 10000
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *_: Any) -> None:
                    return

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                fetcher = Fetcher(1, connect_timeout=1, read_timeout=2, max_body=2048)
                result = fetcher.fetch(f"http://127.0.0.1:{server.server_port}/x", retries=1)
                self.assertTrue(result.ok)
                self.assertTrue(result.truncated)
                self.assertEqual(len(result.body), 2048)
            finally:
                server.shutdown()
                server.server_close()


        def test_cdx_without_resume(self) -> None:
            raw = json.dumps(
                [["timestamp", "original", "mimetype", "statuscode"], ["20200101000000", "https://x.com/u/status/1", "text/html", "200"]]
            ).encode()
            rows, key = parse_cdx_page(raw)
            self.assertEqual(len(rows), 1)
            self.assertEqual(key, "")

        def test_cdx_invalid_header(self) -> None:
            with self.assertRaises(AppError):
                parse_cdx_page(b'[["timestamp"],["2020"]]')

        def test_bad_body_rejected(self) -> None:
            self.assertFalse(is_valid_body(b"<html>Too Many Requests</html>"))
            self.assertTrue(is_valid_body(b'{"ok":true}', "json"))

        def test_retry_after_seconds(self) -> None:
            self.assertEqual(parse_retry_after("3"), 3.0)
            self.assertEqual(parse_retry_after("invalid"), 0.0)

        def test_video_variant_selection(self) -> None:
            raw = json.dumps(
                {
                    "id_str": "77",
                    "full_text": "video",
                    "created_at": "now",
                    "extended_entities": {
                        "media": [
                            {
                                "media_url_https": "https://img.example/v.jpg",
                                "video_info": {
                                    "variants": [
                                        {"url": "https://video.example/low.mp4", "bitrate": 256000},
                                        {"url": "https://video.example/high.mp4", "bitrate": 2176000},
                                    ]
                                },
                            }
                        ]
                    },
                }
            ).encode()
            parsed = extract_json_content(raw, "77")
            self.assertIn("https://video.example/high.mp4", parsed.media)
            self.assertNotIn("https://video.example/low.mp4", parsed.media)

        def test_pattern_coverage(self) -> None:
            patterns = build_patterns("User")
            urls = {item.url for item in patterns}
            self.assertIn("twitter.com/user/status/", urls)
            self.assertIn("twitter.com/user/statuses/", urls)
            self.assertIn("mobile.x.com/user/", urls)
            self.assertGreaterEqual(len(patterns), 20)

        def test_bounded_executor(self) -> None:
            with ThreadPoolExecutor(max_workers=3) as pool:
                items = list(range(20))
                output = []
                for item, future in bounded_executor_map(
                    pool, items, lambda value: pool.submit(lambda x: x * x, value), 5
                ):
                    output.append((item, future.result()))
            self.assertEqual(sorted(value for _, value in output), sorted(i * i for i in items))

        def test_attempt_cache_is_parser_versioned(self) -> None:
            with tempfile.TemporaryDirectory() as folder:
                db = ArchiveDB(Path(folder) / "x.sqlite3")
                db.save_attempt("1", "capture", "id_", "empty")
                self.assertEqual(db.attempt_outcome("1", "capture", "id_"), "empty")
                self.assertEqual(db.attempt_outcome("1", "other", "id_"), "")
                db.close()


        def test_date_validation(self) -> None:
            args = build_parser().parse_args(["user", "--from", "2025", "--to", "2024"])
            with self.assertRaises(AppError):
                scraper = WaybackTwitterScraper(args)
                scraper.close()

        def test_end_to_end_local_archive(self) -> None:
            original_cdx, original_wayback = globals()["CDX_API"], globals()["WAYBACK_BASE"]

            class Handler(BaseHTTPRequestHandler):
                snapshot_calls = 0

                def do_GET(self) -> None:  # noqa: N802
                    parsed = urlsplit(self.path)
                    if parsed.path == "/cdx/search/cdx":
                        from urllib.parse import parse_qs
                        query = parse_qs(parsed.query)
                        target = query.get("url", [""])[0]
                        resume = query.get("resumeKey", [""])[0]
                        header = ["timestamp", "original", "mimetype", "statuscode", "digest", "length"]
                        payload: list[Any] = [header]
                        if target == "archive.org":
                            payload.append(["20200101000000", "https://archive.org/", "text/html", "200", "P", "100"])
                        elif target == "twitter.com/test/status/":
                            if not resume:
                                payload.append(["20200101000000", "https://twitter.com/test/status/20", "text/html", "200", "T1", "500"])
                                payload.extend([[], ["next-page"]])
                            else:
                                payload.append(["20200102000000", "https://twitter.com/test/status/21", "application/json", "200", "T2", "500"])
                        elif target in {"twitter.com/test", "twitter.com/test/"}:
                            payload.append(["20200103000000", "https://twitter.com/test", "text/html", "200", "U1", "500"])
                        body = json.dumps(payload).encode()
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    Handler.snapshot_calls += 1
                    if "/status/20" in self.path:
                        body = b'<html><head><meta property="og:description" content="tweet twenty"></head></html>'
                    elif "/status/21" in self.path:
                        body = json.dumps({"data": {"id": "21", "text": "tweet twenty one", "lang": "en"}}).encode()
                    elif "twitter.com/test" in self.path:
                        body = b'<html><head><meta property="og:title" content="Test User (@test)"><meta property="og:description" content="profile bio"></head></html>'
                    else:
                        self.send_response(404)
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *_: Any) -> None:
                    return

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}"
                globals()["CDX_API"] = base + "/cdx/search/cdx"
                globals()["WAYBACK_BASE"] = base + "/web"
                with tempfile.TemporaryDirectory() as folder:
                    args = build_parser().parse_args(
                        [
                            "test", "-o", folder, "-w", "4", "--cdx-workers", "4",
                            "--connect-timeout", "1", "--timeout", "2", "--max-snapshots", "2", "--quiet"
                        ]
                    )
                    scraper = WaybackTwitterScraper(args)
                    try:
                        paths = scraper.run()
                    finally:
                        scraper.close()
                    self.assertTrue(paths["report"].exists())
                    lines = paths["jsonl"].read_text(encoding="utf-8").splitlines()
                    payloads = [json.loads(line) for line in lines]
                    self.assertEqual({item["text"] for item in payloads}, {"tweet twenty", "tweet twenty one"})
                    self.assertTrue(paths["cdx"].exists())
                    first_snapshot_calls = Handler.snapshot_calls
                    scraper = WaybackTwitterScraper(args)
                    try:
                        scraper.run()
                    finally:
                        scraper.close()
                    self.assertEqual(Handler.snapshot_calls, first_snapshot_calls)
            finally:
                globals()["CDX_API"] = original_cdx
                globals()["WAYBACK_BASE"] = original_wayback
                server.shutdown()
                server.server_close()

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Tests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Collect and reconstruct Twitter/X archives from the Wayback Machine.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("username", nargs="?", help="Twitter/X username without @")
    parser.add_argument("-o", "--output", default=".", help="Output directory")
    parser.add_argument("-w", "--workers", type=int, default=DEFAULT_WORKERS, help="Snapshot worker count")
    parser.add_argument("--cdx-workers", type=int, default=DEFAULT_CDX_WORKERS, help="Concurrent CDX queries")
    parser.add_argument("--cdx-page-size", type=int, default=DEFAULT_CDX_PAGE_SIZE, help="CDX records requested per page")
    parser.add_argument("--cdx-max-records", type=int, default=0, help="Maximum records per query; 0 is unlimited")
    parser.add_argument("--cdx-limit", type=int, dest="cdx_page_size", help=argparse.SUPPRESS)
    parser.add_argument("--max-snapshots", type=int, default=DEFAULT_MAX_SNAPSHOTS, help="Primary captures tried per tweet")
    parser.add_argument("--profiles-per-year", type=int, default=DEFAULT_PROFILE_PER_YEAR, help="Profile captures selected per year")
    parser.add_argument("--from", dest="from_date", default="", help="Inclusive CDX start timestamp (YYYY or YYYYMMDD...)")
    parser.add_argument("--to", dest="to_date", default="", help="Inclusive CDX end timestamp (YYYY or YYYYMMDD...)")
    parser.add_argument("--proxy", action="append", default=[], help="URL gateway prefix; supports a {url} placeholder")
    parser.add_argument("--transport-proxy", default="", help="Standard HTTP(S) proxy URL used by requests")
    parser.add_argument("--gateway-capacity", type=int, default=4, help="Maximum concurrent requests per URL gateway")
    parser.add_argument("--no-direct", action="store_true", help="Disable direct requests")
    parser.add_argument("--connect-timeout", type=float, default=DEFAULT_CONNECT_TIMEOUT, help="Connection timeout in seconds")
    parser.add_argument("--timeout", type=float, default=DEFAULT_READ_TIMEOUT, help="Read timeout in seconds")
    parser.add_argument("--max-body-mb", type=float, default=DEFAULT_MAX_BODY / 1024 / 1024, help="Maximum downloaded response size")
    parser.add_argument("--broad-scan", action="store_true", help="Also query broad account URL prefixes")
    parser.add_argument("--allow-partial-index", action="store_true", help="Continue when one or more CDX queries fail")
    parser.add_argument("--refresh-index", action="store_true", help="Discard cached CDX index state")
    parser.add_argument("--refresh-content", action="store_true", help="Discard cached extracted content")
    parser.add_argument("--no-resume", action="store_true", help="Discard all cached state")
    parser.add_argument("--quiet", action="store_true", help="Only print errors and final machine-readable output")
    parser.add_argument("--self-test", action="store_true", help="Run built-in tests")
    parser.add_argument("--benchmark", action="store_true", help="Run live Wayback benchmark")
    parser.add_argument("--benchmark-account", dest="benchmark_accounts", action="append", default=[], help="Account used by --benchmark")
    parser.add_argument("--version", action="version", version=VERSION)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.self_test:
        return run_self_tests()
    if args.benchmark:
        return run_benchmark(args)
    if not args.username:
        parser.error("username is required unless --self-test or --benchmark is used")
    scraper: WaybackTwitterScraper | None = None
    try:
        scraper = WaybackTwitterScraper(args)
        scraper.run()
        return 0
    except KeyboardInterrupt:
        print("Interrupted. Progress has been saved.", file=sys.stderr)
        return 130
    except AppError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    finally:
        if scraper is not None:
            scraper.close()


if __name__ == "__main__":
    raise SystemExit(main())
