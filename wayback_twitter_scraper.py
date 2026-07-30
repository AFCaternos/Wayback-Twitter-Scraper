#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
wayback_twitter_scraper.py
==========================
通用 Twitter/X 用户 Wayback Machine 存档抓取器（重构版）

从 Wayback Machine 抓取任意 Twitter/X 用户的全部存档推文，并生成一份
自包含 HTML 报告（ECharts 年度图表、按年分组的完整推文列表、主页演变、
完整 CDX 快照记录表）。

用法:
    python3 wayback_twitter_scraper.py <username> [选项]

示例:
    python3 wayback_twitter_scraper.py someuser
    python3 wayback_twitter_scraper.py elonmusk -w 32 -o ./reports
    python3 wayback_twitter_scraper.py jack --proxy https://proxy.cors.sh --no-direct

依赖:
    pip install requests      # 可选，但强烈建议：连接复用是主要加速来源

分层结构:
    Fetcher                HTTP 层：连接池复用、端点探测、健康排序、限量读取
    extract_*()            解析层：HTML / JSON v2 / JSON v1.1 三类快照
    WaybackTwitterScraper  流程层：CDX → 快照分类 → 并行抓取 → 补抓 → 渲染
    render_*()             渲染层：自包含 HTML 报告

加速点（相比初版）:
    1. requests.Session + HTTPAdapter 连接池，复用 TLS 握手；初版每个请求
       都 fork 一个 curl 子进程并重新 TLS 握手。
    2. 启动时并行探测「直连 + 各代理」的实测延迟，按快慢排序；直连可用时
       完全不走代理（少一跳）。失败端点自动降权。
    3. 删除每请求固定 sleep(0.5) / sleep(1+attempt)，只在整轮失败后退避。
    4. 正则全部模块级预编译；HTML 只解码 <head> 区（默认前 1 MiB）。
    5. CDX 双域名查询、主页快照抓取并行化（初版为串行）。
    6. 推文缓存改为限流 + 原子写；初版每 25 条全量重写，磁盘 I/O 为 O(n²)。
"""

import argparse
import html as html_module
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import quote

try:
    import requests
    from requests.adapters import HTTPAdapter

    HAS_REQUESTS = True
except ImportError:  # pragma: no cover
    requests = None
    HTTPAdapter = None
    HAS_REQUESTS = False

# ──────────────────────────── 常量 ────────────────────────────

TWITTER_EPOCH = 1288834974657  # Twitter 雪花算法纪元 (2010-11-04 01:42:54.657 UTC)

# 默认代理列表。Wayback Machine 在部分地区被墙，这些 CORS 代理在服务端转发。
# 顺序无关紧要——启动时的 probe() 会按实测延迟重排；这里只求覆盖面。
DEFAULT_PROXIES = [
    "https://proxy.cors.sh",
    "https://cors.redoc.ly",
    "https://cors.eu.org",
    "https://api.codetabs.com/v1/proxy?quest=",
]

CDX_API = "https://web.archive.org/cdx/search/cdx"

USER_AGENT = "Mozilla/5.0 (Wayback Scraper)"

# 部分 CORS 代理（如 cors.redoc.ly）要求请求头里带 Origin 或 X-Requested-With，
# 否则直接回 400 "Missing required request header"。对不校验的代理无副作用，
# 所以统一带上，省得按入口分支。
CORS_HEADERS = {
    "Origin": "https://web.archive.org",
    "X-Requested-With": "XMLHttpRequest",
}

# 判定「响应有效」的最小长度；小于此值一律视为代理错误页
MIN_BODY = 100

# HTML 快照只需要 <head>；正文可能有几 MB，全量解码纯属浪费
HEAD_BYTES = 1 << 20  # 1 MiB

# 代理返回 Cloudflare 错误时的响应前缀特征
BAD_PREFIXES = (b"error code: 5",)

# 代理挂了但仍回 HTTP 200 的错误页特征。只扫响应前 BAD_SCAN 字节：
# Cloudflare 限流页的 <title> 在头部，正文再长也不必看。
BAD_SCAN = 2048
BAD_MARKERS = (
    b"temporarily rate limited",
    b"Rate limited",
    b"Access denied | ",
    b"| Cloudflare</title>",
    b"Web server is down",
    b"Connection timed out",
    b"Network connection lost",
    b"Missing required request header",
    b"Too Many Requests",
)

# 缓存落盘的最小间隔（秒）与最小增量条数，二者满足其一即写
CACHE_FLUSH_INTERVAL = 5.0
CACHE_FLUSH_COUNT = 100

# ──────────────────────────── 预编译正则 ────────────────────────────

RE_TITLE = re.compile(r"<title>([^<]*)</title>", re.IGNORECASE)
RE_TITLE_TWEET = re.compile(r'on Twitter:\s*"(.*)"', re.DOTALL)

# og:* 元数据：content 在 property 前 / 后两种排列，一条正则覆盖
RE_OG_DESC = re.compile(
    r'(?:property="og:description"[^>]*?content="([^"]*)"'
    r'|content="([^"]*)"[^>]*?property="og:description")',
    re.IGNORECASE,
)
RE_OG_TITLE = re.compile(
    r'(?:property="og:title"[^>]*?content="([^"]*)"'
    r'|content="([^"]*)"[^>]*?property="og:title")',
    re.IGNORECASE,
)
RE_OG_IMAGE = re.compile(
    r'(?:property="og:image"[^>]*?content="([^"]*)"'
    r'|content="([^"]*)"[^>]*?property="og:image")',
    re.IGNORECASE,
)

RE_STATUS = re.compile(r"(?:twitter|x)\.com/([^/]+)/status/(\d+)", re.IGNORECASE)

RE_FOLLOWERS = re.compile(r'"followers_count":(\d+)')
RE_FRIENDS = re.compile(r'"friends_count":(\d+)')
RE_STATUSES = re.compile(r'"statuses_count":(\d+)')

# 文本被判定为「无内容」的字面量
RE_SCHEME = re.compile(r"^https?://", re.IGNORECASE)

EMPTY_TEXTS = frozenset(('', '"', '""', '“”'))

PLACEHOLDER_NO_CAPTURE = "[存档未捕获文本内容]"
PLACEHOLDER_FETCH_FAIL = "[抓取失败]"


# ──────────────────────────── 工具函数 ────────────────────────────

def snowflake_to_datetime(tweet_id_str):
    """将 Twitter 雪花 ID 解码为 UTC datetime（精确到毫秒）。"""
    try:
        tid = int(tweet_id_str)
    except (TypeError, ValueError):
        return None
    try:
        return datetime.fromtimestamp(((tid >> 22) + TWITTER_EPOCH) / 1000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def esc(text):
    """HTML 转义。"""
    return html_module.escape(str(text), quote=True)


def fmt_capture(ts):
    """CDX 时间戳 -> 可读日期。"""
    if len(ts) >= 14:
        return f"{ts[:4]}-{ts[4:6]}-{ts[6:8]} {ts[8:10]}:{ts[10:12]}:{ts[12:14]}"
    if len(ts) >= 8:
        return f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
    return ts


def wayback_raw(ts, url):
    """未经改写的原始存档内容 URL（id_ 后缀）。"""
    return f"https://web.archive.org/web/{ts}id_/{url}"


def wayback_view(ts, url):
    """人类可访问的存档页 URL。"""
    return f"https://web.archive.org/web/{ts}/{url}"


def is_valid_body(body, expect=None):
    """
    响应体是否为真实内容（而非代理错误页）。

    CORS 代理挂掉时经常回 HTTP 200 + 一张 Cloudflare 错误页，光看状态码
    分辨不出来，只能验内容。``expect="json"`` 时改验首个非空白字节是
    ``[`` 或 ``{``，并且不套用 MIN_BODY 下限——CDX 的合法响应可以很短，
    空账号只回一行表头，探测查询（fl=timestamp&limit=1）也就几十字节。
    """
    if not body:
        return False

    if any(bad in body[:80] for bad in BAD_PREFIXES):
        return False

    if any(bad in body[:BAD_SCAN] for bad in BAD_MARKERS):
        return False

    if expect == "json":
        stripped = body.lstrip(b"\xef\xbb\xbf \t\r\n")
        return stripped[:1] in (b"[", b"{")

    # 快照正文才需要长度下限：短 HTML 一律是错误页或空壳
    return len(body) > MIN_BODY


def decode_head(raw, limit=HEAD_BYTES):
    """只解码响应前 limit 字节，用于抓 <head> 里的元数据。"""
    chunk = raw[:limit] if limit and len(raw) > limit else raw
    return chunk.decode("utf-8", errors="replace")


def og_value(match):
    """从双分支 og:* 正则的 match 里取出实际值。"""
    if not match:
        return ""
    return match.group(1) or match.group(2) or ""


def is_empty_text(text):
    """推文文本是否为空（含只剩引号的退化情况）。"""
    stripped = (text or "").strip()
    return stripped in EMPTY_TEXTS or len(stripped) < 2


def is_no_capture(text):
    """文本是否为「存档未捕获 / 抓取失败」占位符。"""
    if not text:
        return False
    return (
        "[存档未捕获" in text
        or "[抓取失败" in text
        or text.startswith("[错误")
    )


def atomic_write_json(path, obj, indent=None):
    """先写临时文件再 rename，避免中断时留下半截 JSON 缓存。"""
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=indent)
    os.replace(tmp, path)


def load_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return default


# ──────────────────────────── HTTP 层 ────────────────────────────

class Endpoint:
    """
    一个可用的取数入口：直连（prefix 为空）或某个 CORS 代理。

    两种代理写法都支持：
      * 路径拼接式  ``https://proxy.cors.sh``        → ``<prefix>/<原始 URL>``
      * 查询参数式  ``https://x/proxy?quest=``       → ``<prefix><百分号编码的 URL>``
    以 ``=`` 或 ``?`` 结尾即视为后者。
    """

    __slots__ = ("prefix", "label", "score", "fails", "oks", "_query_style")

    def __init__(self, prefix):
        raw = (prefix or "").strip()
        self._query_style = raw.endswith("=") or raw.endswith("?")
        self.prefix = raw if self._query_style else raw.rstrip("/")
        self.label = self.prefix or "direct"
        self.score = 1.0   # 实测延迟（秒），越小越优先
        self.fails = 0
        self.oks = 0

    def build(self, url):
        if not self.prefix:
            return url
        if self._query_style:
            return f"{self.prefix}{quote(url, safe='')}"
        return f"{self.prefix}/{url}"

    def __repr__(self):  # pragma: no cover
        return f"<Endpoint {self.label} score={self.score:.2f}>"


class Fetcher:
    """
    HTTP 取数器。

    速度关键：
      * 每线程一个 requests.Session，连接池 + keep-alive，TLS 握手只做一次。
      * 启动时并行探测所有入口的真实延迟，按快慢排序；直连能用就不走代理。
      * 入口连续失败自动降权到队尾，不再拖慢后续请求。
      * 无固定 sleep；仅在一整轮全部入口失败后做指数退避。
    """

    def __init__(self, proxies=None, allow_direct=True, workers=12, verbose=True):
        prefixes = []
        if allow_direct:
            prefixes.append("")
        prefixes.extend(proxies if proxies is not None else DEFAULT_PROXIES)

        seen = set()
        self.endpoints = []
        for p in prefixes:
            key = (p or "").rstrip("/")
            if key in seen:
                continue
            seen.add(key)
            self.endpoints.append(Endpoint(p))

        self.verbose = verbose
        self.workers = max(1, workers)
        self._lock = threading.Lock()
        self._local = threading.local()
        self._probed = False
        self._curl = shutil.which("curl")
        self._env_proxies = {
            "http": os.environ.get("http_proxy") or os.environ.get("HTTP_PROXY") or "",
            "https": os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or "",
        }
        self.stats = Counter()

    # ── Session 管理 ──

    def _session(self):
        """取当前线程的 Session（连接池按线程隔离，避免锁竞争）。"""
        if not HAS_REQUESTS:
            return None
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update({
                "User-Agent": USER_AGENT,
                "Accept-Encoding": "gzip, deflate",
                "Connection": "keep-alive",
                **CORS_HEADERS,
            })
            pool = max(4, self.workers)
            adapter = HTTPAdapter(pool_connections=pool, pool_maxsize=pool, max_retries=0)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            if any(self._env_proxies.values()):
                sess.proxies.update({k: v for k, v in self._env_proxies.items() if v})
            self._local.session = sess
        return sess

    def close(self):
        sess = getattr(self._local, "session", None)
        if sess is not None:
            sess.close()
            self._local.session = None

    # ── 入口探测与排序 ──

    def probe(self, probe_url=None, timeout=45):
        """
        并行测量每个入口的延迟，按实测排序。一次性成本约等于最慢入口的
        单次请求耗时，换来后续成百上千次请求都走最快通道。

        探测用的是真实 CDX 查询且要求回 JSON：CORS 代理挂掉时往往秒回一张
        Cloudflare 错误页，只看耗时会把这种「快速失败」排到最优先。
        """
        if self._probed:
            return self.endpoints
        self._probed = True

        probe_url = probe_url or (
            f"{CDX_API}?url={quote('twitter.com/jack', safe='')}"
            f"&output=json&fl=timestamp&limit=1"
        )

        def measure(ep):
            start = time.time()
            body = self._request(ep, probe_url, timeout=timeout, expect="json")
            return ep, (time.time() - start) if body else None

        with ThreadPoolExecutor(max_workers=len(self.endpoints)) as pool:
            results = list(pool.map(measure, self.endpoints))

        alive = []
        for ep, elapsed in results:
            if elapsed is None:
                ep.score = float("inf")
                ep.fails += 1
            else:
                ep.score = elapsed
                alive.append(ep)

        self.endpoints.sort(key=lambda e: e.score)

        if self.verbose:
            desc = ", ".join(
                f"{e.label}={'✗' if e.score == float('inf') else f'{e.score*1000:.0f}ms'}"
                for e in self.endpoints
            )
            print(f"[入口] {desc}")
            if not alive:
                print("  [!] 所有入口探测失败（探测用的就是真实 CDX 查询）")

        return self.endpoints

    def _order(self):
        """当前入口尝试顺序（快照，避免遍历中被其它线程改动）。"""
        with self._lock:
            return list(self.endpoints)

    def _mark(self, ep, ok, elapsed=None):
        with self._lock:
            if ok:
                ep.oks += 1
                ep.fails = 0
                if elapsed is not None:
                    # 指数滑动平均，跟随网络波动
                    ep.score = ep.score * 0.7 + elapsed * 0.3 if ep.score < float("inf") else elapsed
            else:
                ep.fails += 1
                if ep.fails >= 3:
                    # 连续失败降权并挪到队尾
                    ep.score = min(ep.score * 2 + 1, 1e6)
                    self.endpoints.sort(key=lambda e: e.score)

    # ── 单次请求（三级回退）──

    def _request(self, ep, url, timeout, expect=None):
        full = ep.build(url)

        if HAS_REQUESTS:
            try:
                resp = self._session().get(full, timeout=timeout)
                if resp.status_code == 200 and is_valid_body(resp.content, expect):
                    self.stats["requests"] += 1
                    return resp.content
            except Exception:
                self.stats["requests_err"] += 1

        # curl 继承系统代理设置，在 requests 走不通的环境里作为后备
        if self._curl:
            try:
                cmd = ["curl", "-sS", "--compressed", "--max-time", str(timeout),
                       "-L", "-A", USER_AGENT]
                for key, value in CORS_HEADERS.items():
                    cmd += ["-H", f"{key}: {value}"]
                cmd.append(full)
                proc = subprocess.run(
                    cmd, capture_output=True, timeout=timeout + 10,
                )
                if is_valid_body(proc.stdout, expect):
                    self.stats["curl"] += 1
                    return proc.stdout
            except Exception:
                self.stats["curl_err"] += 1

        try:
            req = urllib.request.Request(
                full, headers={"User-Agent": USER_AGENT, **CORS_HEADERS}
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
            if is_valid_body(body, expect):
                self.stats["urllib"] += 1
                return body
        except Exception:
            self.stats["urllib_err"] += 1

        return None

    # ── 对外接口 ──

    def get(self, url, timeout=60, retries=3, expect=None):
        """
        按入口优先级取 URL，返回 bytes 或 None。

        ``expect="json"`` 传给内容校验，把回 HTML 错误页的代理判为失败，
        免得错误页被当成正常响应缓存下去。
        """
        for attempt in range(retries):
            for ep in self._order():
                start = time.time()
                body = self._request(ep, url, timeout, expect)
                if body is not None:
                    self._mark(ep, True, time.time() - start)
                    return body
                self._mark(ep, False)
            if attempt + 1 < retries:
                time.sleep(0.4 * (2 ** attempt))  # 仅整轮失败才退避
        self.stats["failed"] += 1
        return None


# ──────────────────────────── 解析层 ────────────────────────────

def extract_html_content(raw_bytes):
    """
    从 HTML 存档页提取推文文本与媒体。

    存档页的 <title> 形如 `USERNAME on Twitter: "推文文本…"`；
    og:description 常比 title 更完整；og:image 为媒体图片。
    """
    text = decode_head(raw_bytes)
    result = {"text": "", "media": [], "title": "", "og_desc": ""}

    title_m = RE_TITLE.search(text)
    if title_m:
        title_raw = html_module.unescape(title_m.group(1))
        result["title"] = title_raw
        m = RE_TITLE_TWEET.search(title_raw)
        if m:
            result["text"] = m.group(1).rstrip("…").strip()

    og_desc = og_value(RE_OG_DESC.search(text))
    if og_desc:
        og_text = html_module.unescape(og_desc)
        result["og_desc"] = og_text
        og_clean = og_text.strip().strip("“”").strip('"')
        if og_clean and (not result["text"] or len(og_clean) > len(result["text"])):
            result["text"] = og_clean

    media = result["media"]
    for m in RE_OG_IMAGE.finditer(text):
        url = og_value(m)
        if url and url not in media:
            media.append(url)

    return result


def extract_json_v2(raw_bytes):
    """Twitter API v2: {"data": {...}, "includes": {...}}。"""
    try:
        data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict):
        return None

    node = data.get("data")
    if not isinstance(node, dict):
        node = data

    result = {
        "text": node.get("text", "") or "",
        "media": [],
        "title": "",
        "og_desc": "",
        "created_at_api": node.get("created_at", "") or "",
        "lang": node.get("lang", "") or "",
    }

    for rt in node.get("referenced_tweets") or []:
        if isinstance(rt, dict) and rt.get("type") == "replied_to":
            result["reply_to"] = rt.get("id", "")
    if node.get("in_reply_to_user_id"):
        result["reply_user_id"] = node["in_reply_to_user_id"]

    pm = node.get("public_metrics")
    if isinstance(pm, dict) and pm:
        result["like_count"] = pm.get("like_count", 0)
        result["retweet_count"] = pm.get("retweet_count", 0)
        result["reply_count"] = pm.get("reply_count", 0)
        result["quote_count"] = pm.get("quote_count", 0)

    includes = data.get("includes")
    if isinstance(includes, dict):
        media = result["media"]
        for m in includes.get("media") or []:
            if not isinstance(m, dict):
                continue
            for key in ("url", "preview_image_url"):
                url = m.get(key)
                if url and url not in media:
                    media.append(url)

    return result


def extract_json_v1(raw_bytes):
    """Twitter API v1.1: {"text": ..., "extended_entities": {...}}。"""
    try:
        data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict):
        return None

    result = {
        "text": data.get("text", "") or "",
        "media": [],
        "title": "",
        "og_desc": "",
        "created_at_api": data.get("created_at", "") or "",
        "lang": data.get("lang", "") or "",
        "reply_to": data.get("in_reply_to_status_id_str", "") or "",
        "reply_user": data.get("in_reply_to_screen_name", "") or "",
    }

    ee = data.get("extended_entities")
    if isinstance(ee, dict):
        media = result["media"]
        for m in ee.get("media") or []:
            if not isinstance(m, dict):
                continue
            url = m.get("media_url_https") or m.get("media_url")
            if url and url not in media:
                media.append(url)

    rt = data.get("retweet_count")
    if rt is not None:
        result["retweet_count"] = rt
        result["like_count"] = data.get("favorite_count", 0)

    return result


def extract_snapshot(raw_bytes, mimetype):
    """按 MIME 选择解析器；JSON 走 v2 再退 v1。"""
    if "json" in (mimetype or ""):
        content = extract_json_v2(raw_bytes)
        if not content or not content.get("text"):
            fallback = extract_json_v1(raw_bytes)
            if fallback and fallback.get("text"):
                return fallback
            content = content or fallback
        return content
    return extract_html_content(raw_bytes)


def extract_profile(raw_bytes, username):
    """从主页快照提取 bio / 显示名 / 头像 / 计数。"""
    text = decode_head(raw_bytes)
    info = {}

    bio = og_value(RE_OG_DESC.search(text))
    if bio:
        info["bio"] = html_module.unescape(bio)

    og_title = og_value(RE_OG_TITLE.search(text))
    if og_title:
        info["og_title"] = html_module.unescape(og_title)

    avatar = og_value(RE_OG_IMAGE.search(text))
    if avatar:
        info["avatar"] = avatar

    for field, pattern in (
        ("followers", RE_FOLLOWERS),
        ("following", RE_FRIENDS),
        ("statuses_count", RE_STATUSES),
    ):
        m = pattern.search(text)
        if m:
            info[field] = m.group(1)

    if info.get("og_title"):
        nm = re.match(
            rf"(.+?)\s*\(@{re.escape(username)}\)", info["og_title"], re.IGNORECASE
        )
        if nm:
            info["name"] = nm.group(1).strip()

    return info


# ──────────────────────────── 流程层 ────────────────────────────

class WaybackTwitterScraper:
    """Wayback Machine Twitter/X 用户存档抓取器。"""

    def __init__(self, username, output_dir=".", workers=12, proxies=None,
                 cdx_limit=200000, resume=True, allow_direct=True, timeout=60):
        self.username = username.strip().lstrip("@")
        self.username_lower = self.username.lower()
        self.output_dir = os.path.join(output_dir, f"wayback-{self.username_lower}")
        self.workers = max(1, workers)
        self.proxies = proxies
        self.cdx_limit = cdx_limit
        self.resume = resume
        self.timeout = timeout

        # 数据
        self.cdx_rows = []          # [[timestamp, original, statuscode, mimetype], ...]
        self.cdx_errors = []        # [(pattern, 失败原因), ...]
        self.tweet_snaps = {}       # {tweet_id: [(ts, sc, mt, url), ...]}
        self.profile_snaps = []     # [(ts, url, sc, mt), ...]
        self.false_positives = {}   # {account: [(ts, url, sc, mt), ...]}
        self.tweets_content = {}    # {tweet_id: {...}}
        self.profiles_content = []  # [{...}]

        os.makedirs(self.output_dir, exist_ok=True)
        self.cache_cdx = os.path.join(self.output_dir, "_cache_cdx.json")
        self.cache_tweets = os.path.join(self.output_dir, "_cache_tweets.json")
        self.cache_profiles = os.path.join(self.output_dir, "_cache_profiles.json")

        self.fetcher = Fetcher(
            proxies=proxies, allow_direct=allow_direct, workers=self.workers
        )

        self._write_lock = threading.Lock()
        self._last_flush = 0.0
        self._dirty = 0

    # ── 缓存 ──

    def _save_tweets_cache(self, force=False):
        """
        限流落盘：距上次写超过 CACHE_FLUSH_INTERVAL 秒，或新增超过
        CACHE_FLUSH_COUNT 条才真正写盘。初版每 25 条全量重写，
        条数一多磁盘 I/O 就是 O(n²)。
        """
        with self._write_lock:
            self._dirty += 1
            now = time.time()
            if not force and self._dirty < CACHE_FLUSH_COUNT and \
                    now - self._last_flush < CACHE_FLUSH_INTERVAL:
                return
            self._last_flush = now
            self._dirty = 0
            payload = {}
            for tid, info in self.tweets_content.items():
                row = dict(info)
                date = row.get("date")
                if isinstance(date, datetime):
                    row["date"] = date.strftime("%Y-%m-%d %H:%M:%S UTC")
                payload[tid] = row
        atomic_write_json(self.cache_tweets, payload)

    def _load_tweets_cache(self):
        data = load_json(self.cache_tweets)
        if not isinstance(data, dict):
            return 0
        for tid, row in data.items():
            if not isinstance(row, dict):
                continue
            row = dict(row)
            row["date"] = snowflake_to_datetime(tid)
            self.tweets_content[tid] = row
        return len(self.tweets_content)

    # ── 步骤 1：CDX 查询 ──

    def fetch_cdx(self):
        """
        查询 CDX API。twitter.com / x.com 两个域名并行发起——初版串行，
        这里直接省掉一整轮网络往返。
        """
        print("\n[1/6] 查询 CDX API...")
        patterns = [
            f"twitter.com/{self.username}*",
            f"x.com/{self.username}*",
        ]

        if self.resume:
            cached = load_json(self.cache_cdx)
            if isinstance(cached, list) and cached:
                self.cdx_rows = cached
                print(f"  [缓存] 复用 {len(self.cdx_rows)} 条 CDX 记录")
                return self.cdx_rows

        def query(pattern):
            """返回 (pattern, rows, error)。error 非空即传输/解析失败，
            与「查到 0 条」是两件事，不能都显示成 0 条。"""
            url = (
                f"{CDX_API}?url={quote(pattern, safe='')}"
                f"&output=json&fl=timestamp,original,statuscode,mimetype"
                f"&limit={self.cdx_limit}"
            )
            body = self.fetcher.get(url, timeout=180, retries=3, expect="json")
            if not body:
                return pattern, [], "所有入口均无有效响应"
            try:
                rows = json.loads(body.decode("utf-8", errors="replace"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                return pattern, [], f"响应不是合法 JSON: {exc}"
            if not isinstance(rows, list):
                return pattern, [], f"响应 JSON 顶层不是数组: {type(rows).__name__}"
            return pattern, rows[1:], ""  # 首行是表头

        merged = []
        seen = set()
        errors = []
        with ThreadPoolExecutor(max_workers=len(patterns)) as pool:
            for pattern, rows, error in pool.map(query, patterns):
                if error:
                    errors.append((pattern, error))
                    print(f"  {pattern}: [失败] {error}")
                    continue
                print(f"  {pattern}: {len(rows)} 条")
                for row in rows:
                    if len(row) < 4:
                        continue
                    key = (row[0], row[1])
                    if key in seen:
                        continue
                    seen.add(key)
                    merged.append(row)

        merged.sort(key=lambda r: r[0])
        self.cdx_rows = merged
        self.cdx_errors = errors
        print(f"  合计去重后: {len(self.cdx_rows)} 条")
        if self.cdx_rows:
            atomic_write_json(self.cache_cdx, self.cdx_rows)
        return self.cdx_rows

    # ── 步骤 2：快照分类 ──

    def analyze_snapshots(self):
        """
        把 CDX 记录分成三类：本人推文快照 / 本人主页快照 / 通配符误命中的
        其它账号。正则模块级预编译，per-user 的判断用字符串比较而非新正则。
        """
        print("\n[2/6] 分析快照类型...")
        uname = self.username_lower
        # 归一化后的主页路径集合，循环外建一次即可
        home_paths = frozenset((
            f"twitter.com/{uname}",
            f"x.com/{uname}",
            f"www.twitter.com/{uname}",
            f"www.x.com/{uname}",
            f"mobile.twitter.com/{uname}",
        ))

        tweet_snaps = self.tweet_snaps
        false_positives = self.false_positives
        profile_snaps = self.profile_snaps
        search = RE_STATUS.search
        strip_scheme = RE_SCHEME.sub

        for row in self.cdx_rows:
            ts, original, statuscode, mimetype = row[0], row[1], row[2], row[3]
            m = search(original)
            if m:
                account, tid = m.group(1).lower(), m.group(2)
                if account == uname:
                    tweet_snaps.setdefault(tid, []).append(
                        (ts, statuscode, mimetype, original)
                    )
                else:
                    false_positives.setdefault(account, []).append(
                        (ts, original, statuscode, mimetype)
                    )
                continue

            # 主页快照：路径正好是 /username（允许尾部斜杠与 scheme/query）
            path = original.split("?", 1)[0].split("#", 1)[0]
            path = strip_scheme("", path).rstrip("/").lower()
            if path in home_paths:
                profile_snaps.append((ts, original, statuscode, mimetype))

        # 每条推文的快照按时间排序，优先取最早的成功快照
        for snaps in self.tweet_snaps.values():
            snaps.sort(key=lambda s: s[0])
        self.profile_snaps.sort(key=lambda s: s[0])

        print(f"  唯一推文 ID: {len(self.tweet_snaps)}")
        print(f"  主页快照: {len(self.profile_snaps)}")
        print(f"  其它账号（通配符误命中）: {len(self.false_positives)}")
        return self.tweet_snaps

    # ── 步骤 3：并行抓取推文 ──

    @staticmethod
    def _rank_snapshots(snaps):
        """
        排序抓取顺序：JSON 快照最可靠（结构化字段全），其次 HTTP 200，
        最后才是 3xx/4xx 的存档。用一次 sort 取代初版的 O(n²) 成员检查。
        """
        def key(snap):
            ts, sc, mt, _url = snap
            is_json = 0 if "json" in (mt or "") else 1
            is_ok = 0 if str(sc) == "200" else 1
            return (is_json, is_ok, ts)

        return sorted(snaps, key=key)

    def _process_tweet(self, tid, snaps, max_tries=3):
        """抓取单条推文：按排序后的快照依次尝试，拿到文本即停。"""
        ordered = self._rank_snapshots(snaps)
        best = None

        for ts, sc, mt, url in ordered[:max_tries]:
            body = self.fetcher.get(wayback_raw(ts, url), timeout=self.timeout, retries=2)
            if not body:
                continue
            content = extract_snapshot(body, mt)
            if not content:
                continue
            content.update({
                "id": tid,
                "capture_ts": ts,
                "capture_date": fmt_capture(ts),
                "source_url": url,
                "wayback_url": wayback_view(ts, url),
                "statuscode": sc,
                "mimetype": mt,
                "snapshot_count": len(snaps),
            })
            if not is_empty_text(content.get("text")):
                content["date"] = snowflake_to_datetime(tid)
                return content
            best = best or content

        if best is None:
            ts, sc, mt, url = ordered[0]
            best = {
                "id": tid,
                "text": PLACEHOLDER_FETCH_FAIL,
                "media": [],
                "capture_ts": ts,
                "capture_date": fmt_capture(ts),
                "source_url": url,
                "wayback_url": wayback_view(ts, url),
                "statuscode": sc,
                "mimetype": mt,
                "snapshot_count": len(snaps),
            }
        else:
            best["text"] = PLACEHOLDER_NO_CAPTURE

        best["date"] = snowflake_to_datetime(tid)
        return best

    def batch_fetch_tweets(self):
        """并行抓取全部推文内容。"""
        print(f"\n[3/6] 抓取推文内容（{self.workers} 并行）...")

        if self.resume:
            n = self._load_tweets_cache()
            if n:
                print(f"  [缓存] 已有 {n} 条推文内容")

        todo = [
            (tid, snaps) for tid, snaps in self.tweet_snaps.items()
            if tid not in self.tweets_content
        ]
        if not todo:
            print("  全部命中缓存，跳过抓取")
            return self.tweets_content

        # 新推文先抓：ID 越大越新，用户更可能先看到近期内容
        todo.sort(key=lambda item: item[0], reverse=True)
        total = len(todo)
        done = 0
        start = time.time()

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futures = {
                pool.submit(self._process_tweet, tid, snaps): tid
                for tid, snaps in todo
            }
            for fut in as_completed(futures):
                tid = futures[fut]
                done += 1
                try:
                    content = fut.result()
                except Exception as exc:  # 单条失败不能拖垮整批
                    content = {
                        "id": tid,
                        "text": f"[错误: {exc}]",
                        "media": [],
                        "date": snowflake_to_datetime(tid),
                        "snapshot_count": len(self.tweet_snaps.get(tid, [])),
                    }
                self.tweets_content[tid] = content
                self._save_tweets_cache()

                if done % 25 == 0 or done == total:
                    elapsed = time.time() - start
                    rate = done / elapsed if elapsed else 0
                    eta = (total - done) / rate if rate else 0
                    print(
                        f"  {done}/{total} ({done*100//total}%) "
                        f"| {rate:.1f} 条/秒 | 剩余 ~{eta:.0f}s"
                    )

        self._save_tweets_cache(force=True)
        print(f"  完成 {total} 条，用时 {time.time() - start:.1f}s")
        return self.tweets_content

    def refetch_empty_tweets(self):
        """
        对文本为空的推文换用其余快照再试一次。很多推文的首个快照是
        重定向页，第二个快照才有正文。
        """
        empties = [
            tid for tid, info in self.tweets_content.items()
            if is_empty_text(info.get("text")) or is_no_capture(info.get("text"))
        ]
        print(f"\n[4/6] 补抓空文本推文: {len(empties)} 条")
        if not empties:
            return

        def retry(tid):
            snaps = self.tweet_snaps.get(tid) or []
            if len(snaps) <= 1:
                return tid, None
            # 跳过已试过的前 3 个快照，从第 4 个起继续
            rest = self._rank_snapshots(snaps)[3:]
            for ts, sc, mt, url in rest[:5]:
                body = self.fetcher.get(
                    wayback_raw(ts, url), timeout=self.timeout, retries=1
                )
                if not body:
                    continue
                content = extract_snapshot(body, mt)
                if content and not is_empty_text(content.get("text")):
                    content.update({
                        "id": tid,
                        "capture_ts": ts,
                        "capture_date": fmt_capture(ts),
                        "source_url": url,
                        "wayback_url": wayback_view(ts, url),
                        "statuscode": sc,
                        "mimetype": mt,
                        "snapshot_count": len(snaps),
                        "date": snowflake_to_datetime(tid),
                    })
                    return tid, content
            return tid, None

        recovered = 0
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for tid, content in pool.map(retry, empties):
                if content:
                    self.tweets_content[tid] = content
                    recovered += 1

        if recovered:
            self._save_tweets_cache(force=True)
        print(f"  恢复 {recovered} 条")

    # ── 步骤 5：主页快照 ──

    def fetch_profiles(self):
        """
        抓取主页快照演变。按年只取一个代表性快照，并行下载
        （初版串行，是整个流程里第二大的等待来源）。
        """
        print("\n[5/6] 抓取主页快照...")

        if self.resume:
            cached = load_json(self.cache_profiles)
            if isinstance(cached, list) and cached:
                self.profiles_content = cached
                print(f"  [缓存] 复用 {len(cached)} 个主页快照")
                return self.profiles_content

        # 每年一个：优先 200，其次时间最早
        by_year = {}
        for ts, url, sc, mt in self.profile_snaps:
            year = ts[:4]
            cur = by_year.get(year)
            rank = (0 if str(sc) == "200" else 1, ts)
            if cur is None or rank < cur[0]:
                by_year[year] = (rank, (ts, url, sc, mt))

        targets = [v[1] for _, v in sorted(by_year.items())]
        if not targets:
            print("  无主页快照")
            return self.profiles_content

        def grab(item):
            ts, url, sc, mt = item
            body = self.fetcher.get(wayback_raw(ts, url), timeout=self.timeout, retries=2)
            if not body:
                return None
            info = extract_profile(body, self.username)
            if not info:
                return None
            info.update({
                "capture_ts": ts,
                "capture_date": fmt_capture(ts),
                "year": ts[:4],
                "source_url": url,
                "wayback_url": wayback_view(ts, url),
                "statuscode": sc,
                "mimetype": mt,
            })
            return info

        with ThreadPoolExecutor(max_workers=min(self.workers, len(targets))) as pool:
            results = [r for r in pool.map(grab, targets) if r]

        results.sort(key=lambda r: r["capture_ts"])
        self.profiles_content = results
        print(f"  成功 {len(results)}/{len(targets)} 个")
        if results:
            atomic_write_json(self.cache_profiles, results)
        return self.profiles_content

    # ── 步骤 6：渲染 ──

    def generate_html(self):
        print("\n[6/6] 生成 HTML 报告...")
        html = render_report(self)
        out_path = os.path.join(self.output_dir, f"wayback-{self.username_lower}.html")
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(html)

        size_mb = os.path.getsize(out_path) / (1024 * 1024)
        print(f"[HTML] 报告已生成: {out_path}")
        print(
            f"  文件大小: {size_mb:.2f} MB | 推文: {len(self.tweets_content)} "
            f"| CDX: {len(self.cdx_rows)}"
        )
        return out_path

    # ── 主流程 ──

    def run(self):
        print("=" * 60)
        print("Wayback Machine Twitter 存档抓取器")
        print(f"用户: @{self.username}")
        print(f"输出: {self.output_dir}")
        print(f"并行: {self.workers} workers")
        print("=" * 60)

        started = time.time()

        # 先探测入口，后面所有请求都走最快通道
        alive = [e for e in self.fetcher.probe() if e.score < float("inf")]
        if not alive:
            print("\n[!] 没有任何可用入口——直连与全部代理都取不到 CDX JSON。")
            print("    Wayback Machine 在当前网络被拦截，请用 --proxy 指定可用代理，")
            print("    或先配好 https_proxy 环境变量后重试。")
            self.fetcher.close()
            return None

        try:
            if not self.fetch_cdx():
                if self.cdx_errors:
                    print("\n[!] CDX 查询失败（不是「该账号无存档」）：")
                    for pattern, error in self.cdx_errors:
                        print(f"    {pattern}: {error}")
                    print("    多为代理限流或超时，稍后重试或换 --proxy。")
                else:
                    print(f"[!] @{self.username} 无 CDX 记录，退出")
                return None

            self.analyze_snapshots()
            if not self.tweet_snaps and not self.profile_snaps:
                print("[!] 未找到推文或主页快照，退出")
                return None

            self.batch_fetch_tweets()
            self.refetch_empty_tweets()
            self.fetch_profiles()
            out_path = self.generate_html()
        finally:
            self.fetcher.close()

        print("\n" + "=" * 60)
        print(f"完成！报告: {out_path}")
        print(f"总用时: {time.time() - started:.1f}s")
        print("=" * 60)
        return out_path


# ──────────────────────────── 渲染层 ────────────────────────────

# 报告是自包含单文件：CSS 内联，只有图表库走 CDN。
CSS = """
* { margin: 0; padding: 0; box-sizing: border-box; }
body {
  background: #000; color: #e7e9ea; line-height: 1.6;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto,
               "Helvetica Neue", "PingFang SC", "Microsoft YaHei", sans-serif;
  -webkit-font-smoothing: antialiased;
}
a { color: #1d9bf0; text-decoration: none; }
a:hover { text-decoration: underline; }
code {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: .9em; background: #16181c; padding: 1px 5px; border-radius: 4px;
}
.wrap { max-width: 1040px; margin: 0 auto; padding: 0 16px 96px; }

.hero {
  background: linear-gradient(135deg, #1d9bf0 0%, #8b5cf6 100%);
  padding: 48px 16px 40px; text-align: center; margin-bottom: 32px;
}
.hero .avatar {
  width: 96px; height: 96px; border-radius: 50%; object-fit: cover;
  border: 4px solid rgba(255,255,255,.85); margin-bottom: 16px;
}
.hero h1 { font-size: 2rem; font-weight: 800; letter-spacing: -.5px; }
.hero .handle { font-size: 1.1rem; opacity: .85; }
.hero .bio { max-width: 640px; margin: 12px auto 0; opacity: .95; }
.hero .range { margin-top: 14px; font-size: .9rem; opacity: .8; }

.section { margin-bottom: 48px; }
.section > h2 {
  font-size: 1.35rem; font-weight: 800; padding-bottom: 10px;
  border-bottom: 1px solid #2f3336; margin-bottom: 20px;
}
.section > h2 .muted { font-weight: 400; font-size: .85rem; color: #71767b; }

.stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; }
.stat {
  background: #16181c; border: 1px solid #2f3336; border-radius: 14px;
  padding: 18px 16px; text-align: center;
}
.stat .num {
  font-size: 1.7rem; font-weight: 800; color: #1d9bf0;
  font-variant-numeric: tabular-nums;
}
.stat .label { font-size: .8rem; color: #71767b; margin-top: 2px; }

.chart-box {
  background: #16181c; border: 1px solid #2f3336; border-radius: 14px;
  padding: 16px; margin-top: 20px;
}
.chart-box h3 { font-size: .95rem; font-weight: 600; margin-bottom: 8px; }
#chart-years { width: 100%; height: 300px; }

.yearnav { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 24px; }
.yearnav a {
  background: #16181c; border: 1px solid #2f3336; border-radius: 999px;
  padding: 5px 14px; font-size: .85rem; color: #e7e9ea;
}
.yearnav a:hover { background: #1d9bf0; border-color: #1d9bf0; text-decoration: none; }

.year-head {
  position: sticky; top: 0; z-index: 5; background: #000;
  padding: 14px 0 10px; border-bottom: 1px solid #2f3336; margin-bottom: 16px;
}
.year-head h2 { font-size: 1.5rem; font-weight: 800; }
.year-head span { font-size: .85rem; color: #71767b; font-weight: 400; }

.tweet {
  background: #16181c; border: 1px solid #2f3336; border-radius: 14px;
  padding: 16px; margin-bottom: 14px; transition: border-color .15s;
}
.tweet:hover { border-color: #1d9bf0; }
.tweet-meta {
  display: flex; justify-content: space-between; gap: 12px;
  font-size: .8rem; color: #71767b; margin-bottom: 8px;
}
.tweet-meta .tid { font-family: ui-monospace, Menlo, Consolas, monospace; }
.tweet-text { font-size: 1.02rem; white-space: pre-wrap; word-wrap: break-word; }
.tweet-text.no-capture { color: #71767b; font-style: italic; }
.tweet-media {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 8px; margin-top: 12px;
}
.tweet-media img {
  width: 100%; border-radius: 12px; border: 1px solid #2f3336;
  display: block; background: #000;
}
.tweet-footer {
  display: flex; flex-wrap: wrap; gap: 8px; align-items: center;
  margin-top: 12px; font-size: .8rem; color: #71767b;
}
.chip {
  background: #000; border: 1px solid #2f3336; border-radius: 999px;
  padding: 2px 10px;
}
.chip.reply { color: #8b5cf6; border-color: #3b2f66; }

.profiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 14px; }
.profile {
  background: #16181c; border: 1px solid #2f3336; border-radius: 14px; padding: 16px;
}
.profile .year { font-size: 1.1rem; font-weight: 800; color: #1d9bf0; }
.profile .cap { font-size: .78rem; color: #71767b; margin-bottom: 10px; }
.profile img.pfp {
  width: 56px; height: 56px; border-radius: 50%; object-fit: cover;
  border: 2px solid #2f3336; margin-bottom: 8px;
}
.profile .name { font-weight: 700; }
.profile .bio { font-size: .9rem; margin-top: 6px; }
.profile .counts { display: flex; gap: 12px; margin-top: 10px; font-size: .8rem; color: #71767b; }
.profile .counts b { color: #e7e9ea; }

.table-wrap {
  overflow-x: auto; border: 1px solid #2f3336; border-radius: 14px; background: #16181c;
}
table { width: 100%; border-collapse: collapse; font-size: .82rem; }
th, td { padding: 8px 12px; text-align: left; border-bottom: 1px solid #2f3336; white-space: nowrap; }
th { background: #000; color: #71767b; font-weight: 600; position: sticky; top: 0; }
td.url { max-width: 460px; overflow: hidden; text-overflow: ellipsis; }
tr:last-child td { border-bottom: none; }

.method p { margin-bottom: 8px; font-size: .92rem; color: #a9b0b6; }
.method b { color: #e7e9ea; }

footer {
  text-align: center; color: #71767b; font-size: .82rem;
  border-top: 1px solid #2f3336; padding-top: 24px; margin-top: 48px;
}
footer p { margin-bottom: 4px; }

.scroll-top {
  position: fixed; right: 20px; bottom: 20px; width: 44px; height: 44px;
  border-radius: 50%; border: none; background: #1d9bf0; color: #fff;
  font-size: 1.2rem; cursor: pointer; opacity: 0; pointer-events: none;
  transition: opacity .2s;
}
.scroll-top.show { opacity: .9; pointer-events: auto; }

@media (max-width: 640px) {
  .hero h1 { font-size: 1.5rem; }
  .stat .num { font-size: 1.35rem; }
  td.url { max-width: 200px; }
}
"""


# ────────────────────── 渲染：数据整理 ──────────────────────

def _tweet_sort_key(t):
    """时间倒序；无时间的推文排在最后。"""
    dt = t.get("date")
    if dt is not None:
        return (0, -dt.timestamp())
    try:
        return (1, -int(t.get("id") or 0))
    except (TypeError, ValueError):
        return (1, 0)


def group_by_year(tweets):
    """分年归档：[(年份, [推文...]), ...]，年份倒序、年内时间倒序。"""
    buckets = {}
    for t in tweets:
        dt = t.get("date")
        buckets.setdefault(str(dt.year) if dt else "未知", []).append(t)
    for lst in buckets.values():
        lst.sort(key=_tweet_sort_key)
    years = sorted((y for y in buckets if y != "未知"), reverse=True)
    if "未知" in buckets:
        years.append("未知")
    return [(y, buckets[y]) for y in years]


# ────────────────────── 渲染：各区块 ──────────────────────

def render_hero(sc, first_dt, last_dt):
    """页首：头像、用户名、简介、覆盖时间跨度。"""
    latest = sc.profiles_content[-1] if sc.profiles_content else {}
    out = ['<header class="hero">']
    avatar = latest.get("avatar")
    if avatar:
        out.append(
            f'<img class="avatar" src="{esc(avatar)}" alt="头像" loading="lazy"'
            ' onerror="this.style.display=\'none\'">'
        )
    out.append(f'<h1>{esc(latest.get("name") or sc.username)}</h1>')
    out.append(f'<div class="handle">@{esc(sc.username)}</div>')
    bio = latest.get("bio")
    if bio:
        out.append(f'<p class="bio">{esc(bio)}</p>')
    if first_dt and last_dt:
        out.append(
            f'<div class="range">存档覆盖 {first_dt:%Y-%m-%d} → {last_dt:%Y-%m-%d}</div>'
        )
    out.append("</header>")
    return "\n".join(out)

def render_overview(sc, year_groups, media_count):
    """概览：6 个统计卡 + 年度分布图表容器。"""
    cards = (
        (len(sc.tweets_content), "推文"),
        (len(sc.cdx_rows), "CDX 记录"),
        (len(sc.profile_snaps), "主页快照"),
        (media_count, "媒体文件"),
        (len(year_groups), "覆盖年份"),
        (len(sc.false_positives), "其他账号"),
    )
    out = ['<section class="section" id="overview">', "<h2>概览</h2>", '<div class="stats">']
    for num, label in cards:
        out.append(
            f'<div class="stat"><div class="num">{num:,}</div>'
            f'<div class="label">{label}</div></div>'
        )
    out.append("</div>")
    out.append(
        '<div class="chart-box"><h3>推文年度分布</h3><div id="chart-years"></div></div>'
    )
    out.append("</section>")
    return "\n".join(out)


def render_profiles(sc):
    """主页快照演变：按抓取时间正序，每年只保留首个快照。"""
    if not sc.profiles_content:
        return ""
    out = [
        '<section class="section" id="profiles">',
        f'<h2>主页演变 <span class="muted">{len(sc.profiles_content)} 个快照</span></h2>',
        '<div class="profiles">',
    ]
    for p in sc.profiles_content:
        out.append('<div class="profile">')
        out.append(f'<div class="year">{esc(p.get("year") or "")}</div>')
        out.append(f'<div class="cap">{esc(p.get("capture_date") or "")}</div>')
        avatar = p.get("avatar")
        if avatar:
            out.append(
                f'<img class="pfp" src="{esc(avatar)}" alt="头像" loading="lazy"'
                ' onerror="this.style.display=\'none\'">'
            )
        name = p.get("name") or p.get("og_title")
        if name:
            out.append(f'<div class="name">{esc(name)}</div>')
        bio = p.get("bio")
        if bio:
            out.append(f'<div class="bio">{esc(bio)}</div>')
        counts = []
        for key, label in (
            ("followers", "关注者"),
            ("following", "正在关注"),
            ("statuses_count", "推文"),
        ):
            val = p.get(key)
            if val:
                counts.append(f"<b>{esc(val)}</b> {label}")
        if counts:
            out.append('<div class="counts">' + " · ".join(counts) + "</div>")
        wb = p.get("wayback_url")
        if wb:
            out.append(f'<div class="counts"><a href="{esc(wb)}" target="_blank">查看存档</a></div>')
        out.append("</div>")
    out.append("</div></section>")
    return "\n".join(out)

def render_tweet(t):
    """单条推文卡片。"""
    tid = t.get("id", "")
    dt = t.get("date")
    date_str = f"{dt:%Y-%m-%d %H:%M} UTC" if dt else "时间未知"

    out = [f'<article class="tweet" id="tweet-{esc(tid)}">']
    out.append(
        f'<div class="tweet-meta"><span>📅 {esc(date_str)}</span>'
        f'<span class="tid">#{esc(tid)}</span></div>'
    )

    text = t.get("text") or ""
    cls = "tweet-text"
    if is_no_capture(text) or text in (PLACEHOLDER_FETCH_FAIL,) or text.startswith("[错误:"):
        cls += " no-capture"
    out.append(f'<div class="{cls}">{esc(text)}</div>')

    media = t.get("media") or []
    if media:
        out.append('<div class="tweet-media">')
        for url in media:
            out.append(
                f'<a href="{esc(url)}" target="_blank">'
                f'<img src="{esc(url)}" alt="媒体" loading="lazy"'
                ' onerror="this.parentElement.style.display=\'none\'"></a>'
            )
        out.append("</div>")

    chips = []
    reply_user = t.get("reply_user")
    if reply_user:
        chips.append(f'<span class="chip reply">↩ 回复 @{esc(reply_user)}</span>')
    elif t.get("reply_to"):
        chips.append(f'<span class="chip reply">↩ 回复推文 #{esc(t["reply_to"])}</span>')
    elif t.get("reply_user_id"):
        chips.append(
            f'<span class="chip reply">↩ 回复用户ID: {esc(t["reply_user_id"])}</span>'
        )
    lang = t.get("lang")
    if lang:
        chips.append(f'<span class="chip">🌐 {esc(lang)}</span>')
    likes, rts = t.get("like_count"), t.get("retweet_count")
    if likes or rts:
        chips.append(f'<span class="chip">❤ {likes or 0} 🔁 {rts or 0}</span>')
    count = t.get("snapshot_count")
    if count and count > 1:
        chips.append(f'<span class="chip">🗂 {count} 个快照</span>')
    wb = t.get("wayback_url")
    if wb:
        chips.append(f'<a class="chip" href="{esc(wb)}" target="_blank">🔗 Wayback 存档</a>')
    out.append('<div class="tweet-footer">' + "".join(chips) + "</div>")

    out.append("</article>")
    return "\n".join(out)


def render_tweets(year_groups):
    """年份导航 + 各年份推文列表。"""
    if not year_groups:
        return '<section class="section"><h2>推文</h2><p class="muted">未找到推文存档。</p></section>'

    out = ['<nav class="yearnav">']
    for year, items in year_groups:
        out.append(f'<a href="#year-{esc(year)}">{esc(year)} ({len(items)})</a>')
    out.append("</nav>")

    out.append('<section class="section" id="tweets">')
    for year, items in year_groups:
        out.append(
            f'<div class="year-head" id="year-{esc(year)}">'
            f'<h2>{esc(year)}</h2><span>{len(items)} 条推文</span></div>'
        )
        out.extend(render_tweet(t) for t in items)
    out.append("</section>")
    return "\n".join(out)

def render_cdx_table(sc):
    """完整 CDX 快照记录表。"""
    out = [
        '<section class="section" id="cdx">',
        f'<h2>CDX 快照记录 <span class="muted">完整 {len(sc.cdx_rows)} 条</span></h2>',
        '<div class="table-wrap"><table>',
        "<thead><tr><th>#</th><th>时间戳</th><th>原始 URL</th>"
        "<th>状态码</th><th>MIME</th></tr></thead><tbody>",
    ]
    for i, row in enumerate(sc.cdx_rows, 1):
        ts, original, statuscode, mimetype = row[0], row[1], row[2], row[3]
        shown = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]} {ts[8:10]}:{ts[10:12]}"
        out.append(
            f"<tr><td>{i}</td><td>{esc(shown)}</td>"
            f'<td class="url"><a href="{esc(wayback_view(ts, original))}"'
            f' target="_blank">{esc(original)}</a></td>'
            f"<td>{esc(statuscode)}</td><td>{esc(mimetype)}</td></tr>"
        )
    out.append("</tbody></table></div></section>")
    return "\n".join(out)


def render_false_positives(sc):
    """通配符匹配到的其他账号。"""
    if not sc.false_positives:
        return ""
    total = sum(len(v) for v in sc.false_positives.values())
    out = [
        '<section class="section" id="false-positives">',
        f'<h2>通配符匹配的其他账号 <span class="muted">{len(sc.false_positives)} 个账号 / '
        f'{total} 条</span></h2>',
        '<div class="table-wrap"><table>',
        "<thead><tr><th>账号</th><th>时间戳</th><th>URL</th>"
        "<th>状态码</th><th>MIME</th></tr></thead><tbody>",
    ]
    for account in sorted(sc.false_positives):
        for ts, url, statuscode, mimetype in sc.false_positives[account]:
            out.append(
                f"<tr><td>@{esc(account)}</td><td>{esc(fmt_capture(ts))}</td>"
                f'<td class="url"><a href="{esc(wayback_view(ts, url))}"'
                f' target="_blank">{esc(url)}</a></td>'
                f"<td>{esc(statuscode)}</td><td>{esc(mimetype)}</td></tr>"
            )
    out.append("</tbody></table></div></section>")
    return "\n".join(out)


def render_methodology(sc):
    """方法说明。"""
    paras = [
        "<b>数据来源</b>：Internet Archive Wayback Machine，通过 CDX Server API "
        f"通配符查询 <code>twitter.com/{esc(sc.username)}/*</code> 与 "
        f"<code>x.com/{esc(sc.username)}/*</code>。",
        f"<b>CDX 记录</b>：共取得 {len(sc.cdx_rows):,} 条快照索引，上限 "
        f"{sc.cdx_limit:,}。",
        f"<b>推文识别</b>：正则提取 <code>/status/&lt;id&gt;</code> 路径，按数字 ID "
        f"去重后得到 {len(sc.tweet_snaps):,} 个唯一推文；账号不匹配的归入"
        "「其他账号」表。",
        f"<b>并行抓取</b>：{sc.workers} 线程并发拉取存档原始内容（<code>id_</code> "
        "后缀，未经 Wayback 改写），线程内复用 HTTP 连接；多端点按实测延迟排序并"
        "动态降权。",
        "<b>文本提取</b>：依次尝试 ① Twitter API v2 JSON（<code>data.text</code> / "
        "<code>public_metrics</code>）② API v1.1 JSON（<code>full_text</code> / "
        "<code>extended_entities</code>）③ HTML 的 <code>&lt;title&gt;</code> 与 "
        "<code>og:description</code> / <code>og:image</code>。",
        "<b>时间来源</b>：推文时间由雪花 ID 直接解码，不依赖存档抓取时间，公式 "
        "<code>timestamp = (id &gt;&gt; 22) + 1288834974657</code>（毫秒）。",
        "<b>空文本回补</b>：首个快照解析为空或仅剩引号时，自动改用同一推文的其他"
        "快照重试；全部失败则标记为"
        f"<code>{esc(PLACEHOLDER_NO_CAPTURE)}</code>。",
        "<b>完整性</b>：报告仅反映 Wayback Machine 已抓取的内容，未被存档的推文无法"
        "恢复；删除后从未被抓取的推文不会出现在此处。",
    ]
    out = ['<section class="section method" id="methodology">', "<h2>方法说明</h2>"]
    out.extend(f"<p>{p}</p>" for p in paras)
    out.append("</section>")
    return "\n".join(out)

def render_footer(sc, media_count, now_str):
    """页脚。"""
    return (
        "<footer>"
        f"<p>@{esc(sc.username)} Wayback Machine 存档报告 | 生成日期: {esc(now_str)}</p>"
        f"<p>共 {len(sc.tweets_content):,} 条推文 · {len(sc.cdx_rows):,} 条 CDX 记录 · "
        f"{len(sc.profile_snaps):,} 个主页快照 · {media_count:,} 个媒体文件</p>"
        "<p>由 <code>wayback_twitter_scraper.py</code> 自动生成</p>"
        "</footer>"
    )


def render_scripts(year_groups):
    """ECharts 年度分布图 + 回到顶部按钮逻辑。"""
    years = json.dumps([y for y, _ in year_groups], ensure_ascii=False)
    counts = json.dumps([len(items) for _, items in year_groups])
    return f"""<script src="https://cdn.jsdelivr.net/npm/echarts@5/dist/echarts.min.js"></script>
<script>
(function () {{
  var el = document.getElementById('chart-years');
  if (el && window.echarts) {{
    var chart = echarts.init(el, null, {{ renderer: 'svg' }});
    chart.setOption({{
      animation: false,
      tooltip: {{ trigger: 'axis', appendToBody: true, axisPointer: {{ type: 'shadow' }} }},
      grid: {{ left: 50, right: 20, top: 20, bottom: 40 }},
      xAxis: {{
        type: 'category',
        data: {years},
        axisLabel: {{ color: '#71767b' }},
        axisLine: {{ lineStyle: {{ color: '#2f3336' }} }}
      }},
      yAxis: {{
        type: 'value',
        axisLabel: {{ color: '#71767b' }},
        axisLine: {{ lineStyle: {{ color: '#2f3336' }} }},
        splitLine: {{ lineStyle: {{ color: '#2f3336' }} }}
      }},
      series: [{{
        type: 'bar',
        data: {counts},
        barMaxWidth: 48,
        itemStyle: {{
          borderRadius: [4, 4, 0, 0],
          color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
            {{ offset: 0, color: '#1d9bf0' }},
            {{ offset: 1, color: '#8b5cf6' }}
          ])
        }},
        label: {{ show: true, position: 'top', color: '#e7e9ea', fontSize: 12 }}
      }}]
    }});
    window.addEventListener('resize', function () {{ chart.resize(); }});
  }}

  var btn = document.getElementById('scrollTop');
  if (btn) {{
    window.addEventListener('scroll', function () {{
      btn.classList.toggle('show', window.scrollY > 500);
    }}, {{ passive: true }});
  }}
}})();
</script>"""


def render_report(sc):
    """组装完整的自包含 HTML 报告。"""
    tweets = list(sc.tweets_content.values())
    year_groups = group_by_year(tweets)
    media_count = sum(len(t.get("media") or ()) for t in tweets)

    dates = [t["date"] for t in tweets if t.get("date")]
    first_dt = min(dates) if dates else None
    last_dt = max(dates) if dates else None
    now_str = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    parts = [
        "<!DOCTYPE html>",
        '<html lang="zh-CN">',
        "<head>",
        '<meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        f"<title>@{esc(sc.username)} · Wayback 存档报告</title>",
        f"<style>{CSS}</style>",
        "</head>",
        "<body>",
        '<div class="wrap">',
        render_hero(sc, first_dt, last_dt),
        render_overview(sc, year_groups, media_count),
        render_profiles(sc),
        render_tweets(year_groups),
        render_cdx_table(sc),
        render_false_positives(sc),
        render_methodology(sc),
        render_footer(sc, media_count, now_str),
        "</div>",
        '<button class="scroll-top" id="scrollTop" title="回到顶部"'
        " onclick=\"window.scrollTo({top:0,behavior:'smooth'})\">↑</button>",
        render_scripts(year_groups),
        "</body>",
        "</html>",
    ]
    return "\n".join(p for p in parts if p)

# ──────────────────────────── 命令行入口 ────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="从 Wayback Machine 抓取并重建 Twitter/X 账号的历史推文存档。",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python3 wayback_twitter_scraper.py jack\n"
            "  python3 wayback_twitter_scraper.py jack -o ./out -w 24\n"
            "  python3 wayback_twitter_scraper.py jack --proxy https://proxy.cors.sh "
            "--no-direct\n"
        ),
    )
    parser.add_argument("username", help="Twitter/X 用户名（不含 @）")
    parser.add_argument("-o", "--output", default=".", help="输出目录（默认当前目录）")
    parser.add_argument(
        "-w", "--workers", type=int, default=12, help="并行抓取数（默认 12）"
    )
    parser.add_argument(
        "--proxy",
        action="append",
        default=None,
        help="自定义代理 URL（可多次指定，按优先级使用）",
    )
    parser.add_argument("--no-resume", action="store_true", help="不使用缓存，重新抓取")
    parser.add_argument(
        "--cdx-limit",
        type=int,
        default=200000,
        help="CDX 查询结果上限（默认 200000）",
    )
    parser.add_argument(
        "--no-direct",
        action="store_true",
        help="不直连 web.archive.org，只用代理（适合被墙的网络）",
    )
    args = parser.parse_args()

    if not HAS_REQUESTS:
        print("[警告] 未安装 requests，回退到 curl / urllib，速度会明显下降。")
        print("       建议执行: pip install requests")

    username = args.username.lstrip("@").strip()
    if not username:
        parser.error("用户名不能为空")

    scraper = WaybackTwitterScraper(
        username=username,
        output_dir=args.output,
        workers=args.workers,
        proxies=args.proxy,
        cdx_limit=args.cdx_limit,
        resume=not args.no_resume,
        allow_direct=not args.no_direct,
    )
    try:
        scraper.run()
    except KeyboardInterrupt:
        print("\n[中断] 已保存缓存，重新运行可继续。")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())

