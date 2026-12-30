"""快讯采集器：Scrapling 抓取 + 站点解析 + 跨站去重 + SQLite 持久化。

抓取策略（按站点 robots.txt 允许的公开快讯页，低频 1 次/分钟）：
  1) Fetcher.get(impersonate='chrome')  —— HTTP/TLS 指纹直连，最快
  2) StealthyFetcher.fetch(network_idle=True) —— JS 动态渲染
  3) StealthyFetcher.fetch(solve_cloudflare=True, block_webrtc=True) —— 反爬挑战
自适应解析：成功时保存元素指纹，站点改版后自动重定位。
"""

from __future__ import annotations

import html as html_lib
import json
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin

from dedup import is_duplicate, merge_item

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "data" / "newsflash.db"
LOG_PATH = BASE_DIR / "data" / "collector.log"
CONFIG_PATH = BASE_DIR / "config.json"

SOURCES = {
    "blockbeats": {
        "name": "BlockBeats",
        "url": "https://www.theblockbeats.info/newsflash",
        "site": "https://www.theblockbeats.info",
        "short": "BB",
    },
    "odaily": {
        "name": "Odaily",
        "url": "https://www.odaily.news/zh-CN/newsflash",
        "site": "https://www.odaily.news",
        "short": "OD",
    },
}

POLL_SECONDS = 60
DEEP_POLL_SECONDS = 600       # 每 10 分钟深度补齐近 24 小时
WINDOW_SECONDS = 24 * 3600    # 看板只保留近 24 小时快讯
MAX_PAGES = 18                # 单站最多翻页数（阻止异常分页死循环）
MAX_ITEMS = 600
KEEP_DAYS = 3

logger = logging.getLogger("newsflash.collector")


def _setup_logging() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not logger.handlers:
        h = logging.FileHandler(LOG_PATH, encoding="utf-8")
        h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(h)
        logger.setLevel(logging.INFO)


def clean_text(text: str) -> str:
    s = html_lib.unescape(text or "")
    s = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\[\[原文链接\]\].*", " ", s)
    s = s.replace("\u200b", " ")
    s = re.sub(r"[ \t]+", " ", s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def _element_text(el) -> str:
    """从 Scrapling 元素提取可读文本。"""
    parts = []
    for node in el.css("::text"):
        parts.append(str(node))
    return clean_text("".join(parts)) if parts else clean_text(getattr(el, "text", "") or "")


def _parse_hhmm(text: str) -> str | None:
    # BlockBeats 把跨日后的 00:xx 显示为 24:xx（如 24:56 实际为 00:56），
    # 这里保留 24:xx 原样，交给 _resolve_published_times 统一推断日期。
    m = re.search(r"(?<!\d)([01]?\d|2[0-4]):([0-5]\d)(?!\d)", text or "")
    if not m:
        return None
    return f"{int(m.group(1)):02d}:{m.group(2)}"


def _hhmm_to_epoch(hhmm: str, now: datetime | None = None) -> int:
    now = now or datetime.now().astimezone()
    h, mi = (int(x) for x in hhmm.split(":"))
    if h == 24:
        h = 0
    dt = now.replace(hour=h, minute=mi, second=0, microsecond=0)
    # 若快讯时间明显晚于当前时间（跨零点），按昨天处理
    if dt > now + timedelta(minutes=5):
        dt -= timedelta(days=1)
    return int(dt.timestamp())


def _format_time_labels(items: list[dict], now: datetime | None = None) -> list[dict]:
    """今天显示 HH:MM，跨日显示 MM-DD HH:MM，避免只看时钟产生歧义。"""
    now = now or datetime.now().astimezone()
    today_str = now.strftime("%m-%d")
    for it in items:
        ts = it.get("published_at") or 0
        if not ts:
            continue
        dt = datetime.fromtimestamp(ts).astimezone()
        dstr = dt.strftime("%m-%d")
        hm = dt.strftime("%H:%M")
        it["time_text"] = hm if dstr == today_str else f"{dstr} {hm}"
    return items


def _extract_page_date(html: str) -> str | None:
    """BlockBeats 列表页在 .flash-list-today 给出该页所属自然日（YYYY-MM-DD）。"""
    m = re.search(r'class="flash-list-today"[^>]*>\s*(\d{4}-\d{2}-\d{2})\s*<', html or "")
    return m.group(1) if m else None


def _resolve_published_times(
    items: list[dict], now: datetime | None = None, page_date: str | None = None
) -> list[dict]:
    """根据页面日期、快讯 ID 递增顺序与时间回绕推断准确发布时间（含跨日）。

    两站列表页只给 HH:MM；BlockBeats 还把跨日后的 00:xx 写成 24:xx。
    优先使用页面 .flash-list-today 提供的自然日作为基准，按快讯 ID 降序
    （最新→最旧）遍历，把 HH:MM 视为该自然日内的分钟数（24:xx 即次日 00:xx），
    遇到时间回升即回退一天；缺少页面日期时退回「今天 + 最新一条不晚于当前时间」。
    """
    if not items:
        return items
    now = now or datetime.now().astimezone()
    use_page_date = False
    if page_date:
        try:
            base0 = datetime.strptime(page_date, "%Y-%m-%d").replace(tzinfo=now.tzinfo)
            use_page_date = True
        except ValueError:
            base0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        base0 = now.replace(hour=0, minute=0, second=0, microsecond=0)

    def _fid_num(it: dict) -> int:
        m = re.search(r"(\d+)$", it.get("id", ""))
        return int(m.group(1)) if m else 0

    ordered = sorted(items, key=_fid_num, reverse=True)
    day_offset = 0
    prev_abs: int | None = None
    for it in ordered:
        hhmm = it.get("time_text") or ""
        m = re.match(r"^(\d{1,2}):(\d{2})$", hhmm)
        if not m:
            it["published_at"] = int(now.timestamp())
            prev_abs = None
            continue
        h, mi = int(m.group(1)), int(m.group(2))
        abs_min = h * 60 + mi  # 24:xx 保留为 1440+xx，即该自然日次日 00:xx
        cand = abs_min + day_offset * 1440
        if prev_abs is not None and cand > prev_abs:
            day_offset -= (cand - prev_abs + 1439) // 1440
            cand = abs_min + day_offset * 1440
        prev_abs = cand
        dt = base0 + timedelta(minutes=cand)
        it["published_at"] = int(dt.timestamp())

    # 页面日期明确时以其为准，仅纠正「日期为今天但时间在未来」的异常；
    # 无页面日期时才用「最新一条不晚于当前时间」做整体日期校准。
    latest = next((it for it in ordered if it.get("time_text")), None)
    if latest and latest.get("published_at", 0) > int(now.timestamp()) + 300:
        if not use_page_date or base0.date() == now.date():
            for it in ordered:
                if it.get("time_text"):
                    it["published_at"] -= 86400
    return _format_time_labels(items, now)


def _fetch_html(source_key: str, allow_browser: bool = True, page: int = 1) -> tuple[str, str]:
    """返回 (html, used_engine)。按直连 -> 渲染 -> 隐身 逐级升级。"""
    from scrapling.fetchers import Fetcher, StealthyFetcher

    url = SOURCES[source_key]["url"]
    if page > 1:
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}page={page}"
    cfg = {}
    if CONFIG_PATH.exists():
        try:
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        except Exception:
            cfg = {}
    proxy = cfg.get("proxy")

    base_kwargs = {"timeout": 20000, "retries": 1}
    if proxy:
        base_kwargs["proxy"] = proxy

    errors = []
    # 1. 直连（Chrome TLS 指纹）
    try:
        resp = Fetcher.get(url, impersonate="chrome", stealthy_headers=True, **base_kwargs)
        body = resp.html_content or ""
        if resp.status == 200 and len(body) > 3000 and "请求被禁止访问" not in body[:2000]:
            return body, "Fetcher(chrome)"
        errors.append(f"Fetcher status={resp.status} len={len(body)}")
    except Exception as e:
        errors.append(f"Fetcher: {type(e).__name__}: {str(e)[:120]}")

    if not allow_browser:
        raise RuntimeError(" | ".join(errors) or "空响应")

    # 2. 浏览器渲染（优先复用本机 Chrome，免去下载 Playwright 浏览器）
    try:
        kw = {
            "headless": True,
            "network_idle": True,
            "disable_resources": True,
            "real_chrome": True,
            "timeout": 35000,
            "retries": 1,
        }
        if proxy:
            kw["proxy"] = proxy
        resp = StealthyFetcher.fetch(url, **kw)
        body = resp.html_content or ""
        if len(body) > 3000:
            return body, "StealthyFetcher(real_chrome)"
        errors.append(f"StealthyFetcher len={len(body)}")
    except Exception as e:
        errors.append(f"StealthyFetcher: {type(e).__name__}: {str(e)[:120]}")

    # 3. 隐身 + Cloudflare 求解
    kw = {
        "headless": True,
        "network_idle": True,
        "solve_cloudflare": True,
        "block_webrtc": True,
        "disable_resources": True,
        "real_chrome": True,
        "timeout": 45000,
        "retries": 1,
    }
    if proxy:
        kw["proxy"] = proxy
    resp = StealthyFetcher.fetch(url, **kw)
    body = resp.html_content or ""
    if len(body) > 3000:
        return body, "StealthyFetcher(solve_cloudflare)"
    raise RuntimeError(f"所有抓取通道均失败 [{source_key}]: " + " | ".join(errors))


TICKER_SYMBOLS = ("BTC", "ETH", "SOL", "BNB")


def parse_odaily_tickers(html: str) -> dict:
    """从 Odaily 快讯页顶部行情栏解析 BTC/ETH/SOL/BNB 价格与涨跌方向。"""
    if not html:
        return {}
    start = html.find("fixed top-0 w-full h-[30px]")
    end = html.find("查看行情", start) if start >= 0 else -1
    bar = html[start:end] if start >= 0 and end > start else html
    out = {}
    pattern = re.compile(
        r'<div class="w-\[159px\][^>]*>(.*?)(?=<div class="w-\[159px\]|<a target="_blank"|$)',
        re.S,
    )
    for m in pattern.finditer(bar):
        chunk = m.group(1)
        sm = re.search(r">\s*([A-Z0-9]{2,8})\s*<", chunk)
        if not sm:
            continue
        sym = sm.group(1)
        if sym not in TICKER_SYMBOLS:
            continue
        pm = re.search(r'<div class="text-custom-FF4141[^"]*">(.*?)</div>', chunk, re.S)
        if not pm:
            continue
        raw = pm.group(1)
        sub = re.search(r"<sub[^>]*>(\d+)</sub>", raw, re.S)
        plain = clean_text(re.sub(r"<[^>]+>", "", raw))
        price = plain
        if sub:
            # Odaily 用 <sub> 压缩零个数，如 0.0<sub>5</sub>1311 = 0.0000051311
            left, _, right = plain.partition(sub.group(1))
            price = left + "0" * max(0, int(sub.group(1)) - 1) + right
        if not re.fullmatch(r"\d+(?:\.\d+)?", price or ""):
            continue
        direction = ""
        if "lucide-trending-up" in chunk:
            direction = "up"
        elif "lucide-trending-down" in chunk:
            direction = "down"
        out[sym] = {"price": price, "direction": direction}
    return out


def _fetch_odaily_tickers() -> dict:
    """渲染 Odaily 公开快讯页，读取顶部行情栏（不调用私有 API）。"""
    from scrapling.fetchers import StealthyFetcher

    cfg = {}
    if CONFIG_PATH.exists():
        try:
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        except Exception:
            cfg = {}
    proxy = cfg.get("proxy")
    kw = {
        "headless": True,
        "network_idle": True,
        "disable_resources": True,
        "real_chrome": True,
        "timeout": 35000,
        "retries": 1,
    }
    if proxy:
        kw["proxy"] = proxy
    resp = StealthyFetcher.fetch(SOURCES["odaily"]["url"], **kw)
    body = resp.html_content or ""
    tickers = parse_odaily_tickers(body)
    if len(tickers) < len(TICKER_SYMBOLS):
        logger.warning("Odaily tickers incomplete: %s", list(tickers))
    return tickers


def parse_odaily(html: str) -> list[dict]:
    """解析 Odaily 快讯页 SSR DOM。"""
    from scrapling.parser import Selector

    doc = Selector(html, encoding="utf-8", adaptive=True)
    nodes = doc.css(".newsflash-item", auto_save=True)
    if not nodes:
        nodes = doc.css(".newsflash-item", adaptive=True) or doc.css("[data-publish-timestamp]", adaptive=True)
    results = []
    now = datetime.now().astimezone()
    for node in nodes:
        # Odaily 用毫秒级 Unix 时间戳标记绝对发布时间，是日期的权威来源；
        # 若改版导致属性缺失，只在能读到明确 MM-DD 时才降级推断，绝不回退为抓取时刻
        # （否则昨天的快讯会被误标成今天）。
        ts_raw = node.attrib.get("data-publish-timestamp")
        if not (ts_raw and ts_raw.isdigit()):
            ts_nodes = node.css("[data-publish-timestamp]")
            if ts_nodes:
                ts_raw = ts_nodes[0].attrib.get("data-publish-timestamp", "")
        published_at = int(ts_raw) // 1000 if ts_raw and ts_raw.isdigit() else 0
        list_node = node.css("[data-id]")
        fid = list_node[0].attrib.get("data-id") if list_node else ""
        a = node.css('a[href*="/newsflash/"]')
        if not a:
            continue
        title = clean_text(_element_text(a[0].css("span") or a[0]))
        href = urljoin(SOURCES["odaily"]["site"], a[0].attrib.get("href", ""))
        span_text = _element_text(node.css("span"))
        if not published_at:
            dm = re.search(r"(?<!\d)(\d{1,2})-(\d{1,2})\s+(\d{1,2}):(\d{2})(?!\d)", span_text)
            if not dm:
                continue
            mo, dd, hh, mi = (int(x) for x in dm.groups())
            dt = now.replace(month=mo, day=dd, hour=hh, minute=mi, second=0, microsecond=0)
            if dt > now + timedelta(days=1):
                dt = dt.replace(year=dt.year - 1)
            published_at = int(dt.timestamp())
        time_text = _parse_hhmm(span_text)
        if not time_text:
            time_text = datetime.fromtimestamp(published_at).astimezone().strftime("%H:%M")
        ps = node.css("p")
        body = "\n".join(_element_text(p) for p in ps if _element_text(p))
        if not body:
            body = _element_text(node)
        if not title:
            continue
        results.append(
            {
                "id": f"odaily:{fid or published_at}",
                "source": "odaily",
                "source_name": SOURCES["odaily"]["name"],
                "title": title,
                "body": body,
                "url": href,
                "time_text": time_text or "",
                "published_at": published_at,
            }
        )
    return _format_time_labels(results)


def parse_blockbeats(html: str) -> list[dict]:
    """解析 BlockBeats 快讯页。

    主路径用 Scrapling CSS + 自适应重定位；若页面结构高度嵌套，回退到
    基于 /flash/<id> 锚点边界的稳健切分，保证站点改版时仍能取到条目。
    """
    from scrapling.parser import Selector

    doc = Selector(html, encoding="utf-8", adaptive=True)
    wrappers = doc.css(".news-flash-wrapper", auto_save=True)
    if not wrappers:
        wrappers = doc.css(".news-flash-wrapper", adaptive=True)

    results = []
    seen = set()
    now = datetime.now().astimezone()
    page_date = _extract_page_date(html)

    # 主路径：BlockBeats 官方 SSR 列表结构（每条快讯一个 .news-flash-wrapper）
    for w in wrappers:
        a = w.css('a[href*="/flash/"]')
        if not a:
            continue
        a = a[0]
        href = a.attrib.get("href", "")
        m = re.search(r"/flash/(\d+)", href)
        if not m:
            continue
        fid = m.group(1)
        if fid in seen:
            continue
        seen.add(fid)

        title = clean_text(a.attrib.get("title", "") or "")
        if not title:
            title_text = w.css(".news-flash-title-text")
            title = clean_text(_element_text(title_text[0])) if title_text else ""
        anchor_text = _element_text(a)
        if not title:
            title = re.sub(r"^\s*\d{1,2}:\d{2}\s*[\\|｜·\-]?\s*", "", anchor_text)
        if not title or len(title) < 4:
            continue

        time_text = _parse_hhmm(anchor_text) or _parse_hhmm(_element_text(w.css("h2") or w))
        content = w.css(".news-flash-item-content")
        if content:
            ps = content[0].css("p")
            body = "\n".join(_element_text(p) for p in ps if _element_text(p))
        else:
            body = ""
        if not body:
            body = "\n".join(_element_text(p) for p in w.css("p") if _element_text(p))

        results.append(
            {
                "id": f"blockbeats:{fid}",
                "source": "blockbeats",
                "source_name": SOURCES["blockbeats"]["name"],
                "title": title,
                "body": body,
                "url": urljoin(SOURCES["blockbeats"]["site"], href),
                "time_text": time_text or "",
                "published_at": _hhmm_to_epoch(time_text, now) if time_text else int(now.timestamp()),
            }
        )

    if results:
        return _resolve_published_times(results, now, page_date=page_date)

    # 回退路径：结构改版后按 /flash/ 锚点自适应定位
    anchors = doc.css('a[href*="/flash/"]', adaptive=True)
    for a in anchors:
        href = a.attrib.get("href", "")
        m = re.search(r"/flash/(\d+)", href)
        if not m:
            continue
        fid = m.group(1)
        if fid in seen:
            continue
        seen.add(fid)

        title = clean_text(a.attrib.get("title", "") or "")
        anchor_text = _element_text(a)
        if not title:
            title = re.sub(r"^\s*(?:\d{1,2}:\d{2}\s*[\\|｜·\-]?\s*)", "", anchor_text)
            title = clean_text(title)
        if not title or len(title) < 4:
            continue

        # 时间：优先锚点文本，其次父节点文本
        time_text = _parse_hhmm(anchor_text)
        parent = a.parent
        for _ in range(2):
            if time_text or parent is None:
                break
            time_text = _parse_hhmm(_element_text(parent))
            parent = parent.parent

        # 正文：向上找到仅含当前这一条 /flash/ 链接的最近容器
        body = ""
        cur = a.parent
        for _ in range(6):
            if cur is None:
                break
            own_links = cur.css('a[href*="/flash/"]')
            if len(own_links) == 1:
                ps = cur.css("p")
                candidate = "\n".join(_element_text(p) for p in ps if _element_text(p))
                if not candidate:
                    candidate = _element_text(cur)
                candidate = re.sub(r"^" + re.escape(time_text or "") + r"\s*", "", candidate)
                candidate = candidate.replace(title, "", 1).strip()
                if len(candidate) >= 20:
                    body = candidate
                    break
            cur = cur.parent

        results.append(
            {
                "id": f"blockbeats:{fid}",
                "source": "blockbeats",
                "source_name": SOURCES["blockbeats"]["name"],
                "title": title,
                "body": body,
                "url": urljoin(SOURCES["blockbeats"]["site"], href),
                "time_text": time_text or "",
                "published_at": _hhmm_to_epoch(time_text, now) if time_text else int(now.timestamp()),
            }
        )

    # 回退：HTML 锚点切分（应对 SSR 结构异常但 HTML 中存在链接的情况）
    if not results:
        results = _parse_blockbeats_by_split(html, now)
    return _resolve_published_times(results, now, page_date=page_date)


def _parse_blockbeats_by_split(html: str, now: datetime) -> list[dict]:
    pattern = re.compile(r'<a\b[^>]*href="[^"]*/flash/(\d+)"[^>]*>(.*?)</a>', re.S | re.I)
    matches = list(pattern.finditer(html))
    out = []
    for i, m in enumerate(matches):
        fid = m.group(1)
        tag = m.group(0)
        tm = re.search(r'title="([^"]+)"', tag, re.I)
        title = clean_text(html_lib.unescape(tm.group(1))) if tm else ""
        anchor_text = clean_text(m.group(2))
        if not title:
            title = re.sub(r"^\s*\d{1,2}:\d{2}\s*[\\|｜·\-]?\s*", "", anchor_text)
        time_text = _parse_hhmm(anchor_text)
        end = matches[i + 1].start() if i + 1 < len(matches) else min(len(html), m.end() + 8000)
        raw = html[m.end() : end][:6000]
        ps = re.findall(r"<p[^>]*>(.*?)</p>", raw, re.S | re.I)
        body = "\n".join(clean_text(p) for p in ps if clean_text(p))
        if not body:
            body = clean_text(raw)[:800]
        if title and len(title) >= 4:
            out.append(
                {
                    "id": f"blockbeats:{fid}",
                    "source": "blockbeats",
                    "source_name": SOURCES["blockbeats"]["name"],
                    "title": title,
                    "body": body,
                    "url": f"https://www.theblockbeats.info/flash/{fid}",
                    "time_text": time_text or "",
                    "published_at": _hhmm_to_epoch(time_text, now) if time_text else int(now.timestamp()),
                }
            )
    return out


class Collector:
    def __init__(self) -> None:
        _setup_logging()
        self.lock = threading.RLock()
        self._browser_cooldown: dict[str, float] = {}
        self._last_deep_poll: float = 0.0
        self.status: dict = {
            "last_poll": 0,
            "next_poll": 0,
            "last_success": 0,
            "sources": {
                k: {"ok": None, "count": 0, "error": "", "last_fetch": 0, "engine": ""}
                for k in SOURCES
            },
            "total_new": 0,
            "dedup_merged": 0,
            "tickers": {},
            "tickers_at": 0,
        }
        self._init_db()
        self.status["tickers"], self.status["tickers_at"] = self._load_tickers()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(DB_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._conn() as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS news (
                    id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    title TEXT NOT NULL,
                    body TEXT DEFAULT '',
                    url TEXT DEFAULT '',
                    time_text TEXT DEFAULT '',
                    published_at INTEGER NOT NULL,
                    seen_at INTEGER NOT NULL,
                    sources_json TEXT DEFAULT '{}',
                    alt_titles_json TEXT DEFAULT '[]',
                    merged INTEGER DEFAULT 0,
                    payload TEXT NOT NULL
                )"""
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_news_time ON news(published_at DESC)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_news_seen ON news(seen_at DESC)")
            conn.execute(
                """CREATE TABLE IF NOT EXISTS tickers (
                    symbol TEXT PRIMARY KEY,
                    price TEXT NOT NULL,
                    direction TEXT DEFAULT '',
                    updated_at INTEGER NOT NULL
                )"""
            )

    def _load_tickers(self) -> tuple[dict, int]:
        with self._conn() as conn:
            rows = conn.execute("SELECT symbol, price, direction, updated_at FROM tickers").fetchall()
        if not rows:
            return {}, 0
        data = {r["symbol"]: {"price": r["price"], "direction": r["direction"]} for r in rows}
        return data, max(r["updated_at"] for r in rows)

    def _load_recent(self, conn: sqlite3.Connection, hours: int = 24) -> list[dict]:
        cutoff = int(time.time()) - hours * 3600
        rows = conn.execute("SELECT payload FROM news WHERE published_at >= ? ORDER BY published_at DESC", (cutoff,)).fetchall()
        return [json.loads(r["payload"]) for r in rows]

    def _save(self, conn: sqlite3.Connection, item: dict) -> None:
        conn.execute(
            """INSERT OR REPLACE INTO news
               (id, source, source_name, title, body, url, time_text, published_at,
                seen_at, sources_json, alt_titles_json, merged, payload)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                item["id"],
                item["source"],
                item["source_name"],
                item["title"],
                item.get("body", ""),
                item.get("url", ""),
                item.get("time_text", ""),
                item["published_at"],
                int(time.time()),
                json.dumps(item.get("sources", {}), ensure_ascii=False),
                json.dumps(item.get("alt_titles", []), ensure_ascii=False),
                1 if item.get("merged") else 0,
                json.dumps(item, ensure_ascii=False),
            ),
        )

    def _fetch_source_pages(
        self, key: str, max_page: int, cutoff: int, allow_browser: bool
    ) -> tuple[list[dict], str, int]:
        """按公开 ?page=N 分页抓取单个来源，直到覆盖近 24 小时或达到页数上限。"""
        items: list[dict] = []
        engine = ""
        pages = 0
        for page in range(1, max_page + 1):
            try:
                html, eng = _fetch_html(key, allow_browser=(allow_browser and page == 1), page=page)
                page_items = parse_odaily(html) if key == "odaily" else parse_blockbeats(html)
                if not page_items:
                    break
                pages = page
                engine = eng
                fresh = [x for x in page_items if (x.get("published_at") or 0) >= cutoff]
                items.extend(fresh)
                if len(fresh) < len(page_items):
                    break  # 本页已触及 24 小时之前的快讯，无需继续翻页
            except Exception as e:
                if page == 1:
                    raise
                logger.warning("%s page %d failed: %s", key, page, e)
                break
        return items, engine, pages

    def poll(self, force_deep: bool = False) -> dict:
        """执行一次采集，返回本次新增条目与总列表。"""
        with self.lock:
            started = int(time.time())
            cutoff = started - WINDOW_SECONDS
            self.status["last_poll"] = started
            self.status["next_poll"] = started + POLL_SECONDS
            self.status["window_hours"] = 24

            with self._conn() as conn:
                row = conn.execute(
                    "SELECT MIN(published_at) AS oldest FROM news WHERE published_at >= ?", (cutoff,)
                ).fetchone()
                oldest = row["oldest"] if row else None
            coverage_short = oldest is None or oldest > cutoff + 1800
            deep = force_deep or coverage_short or (started - self._last_deep_poll >= DEEP_POLL_SECONDS)
            max_page = MAX_PAGES if deep else 1
            batch: list[dict] = []
            from concurrent.futures import ThreadPoolExecutor

            def _fetch_one(key: str):
                allow_browser = time.time() >= self._browser_cooldown.get(key, 0)
                return key, *self._fetch_source_pages(key, max_page, cutoff, allow_browser)

            with ThreadPoolExecutor(max_workers=len(SOURCES) + 1) as pool:
                futures = {pool.submit(_fetch_one, key): key for key in SOURCES}
                ticker_future = pool.submit(_fetch_odaily_tickers)
                for fut, key in futures.items():
                    meta, st = SOURCES[key], self.status["sources"][key]
                    try:
                        _, items, engine, pages = fut.result()
                        self._browser_cooldown.pop(key, None)
                        st.update(ok=True, count=len(items), error="", last_fetch=started, engine=engine, pages=pages)
                        logger.info("%s: %d items across %d pages via %s", meta["name"], len(items), pages, engine)
                        for item in items:
                            item["sources"] = {key: item["url"]}
                            item["source_count"] = 1
                            item["merged"] = False
                            item["alt_titles"] = []
                            batch.append(item)
                    except Exception as e:
                        # 网络层失败时，10 分钟内跳过重型浏览器通道，避免拖慢每分钟轮询
                        self._browser_cooldown[key] = time.time() + 600
                        st.update(ok=False, error=str(e)[:300], last_fetch=started)
                        logger.error("%s failed: %s", meta["name"], e)
                try:
                    tickers = ticker_future.result()
                    if tickers:
                        self.status["tickers"] = tickers
                        self.status["tickers_at"] = started
                        with self._conn() as conn:
                            for sym, val in tickers.items():
                                conn.execute(
                                    "INSERT OR REPLACE INTO tickers (symbol, price, direction, updated_at) VALUES (?,?,?,?)",
                                    (sym, val["price"], val.get("direction", ""), started),
                                )
                        logger.info("Odaily tickers: %s", tickers)
                except Exception as e:
                    logger.warning("Odaily tickers failed: %s", e)

            if deep:
                self._last_deep_poll = started

            # 旧 -> 新处理，保证最早出现的一条成为合并主条目
            batch.sort(key=lambda x: x["published_at"])
            with self._conn() as conn:
                existing = self._load_recent(conn, hours=24)
                new_items = []
                updated_ids = set()
                merged_count = 0
                existing_by_id = {x["id"]: x for x in existing}
                for item in batch:
                    same = existing_by_id.get(item["id"])
                    if same is not None:
                        # 同站同 ID：订正更准确的时间与更完整的正文，不算新条目也不算跨站去重
                        same = dict(same)
                        changed = False
                        if len(item.get("body") or "") > len(same.get("body") or ""):
                            same["body"] = item["body"]
                            changed = True
                        if not same.get("merged"):
                            if item.get("published_at") and item["published_at"] != same.get("published_at"):
                                same["published_at"] = item["published_at"]
                                changed = True
                            if item.get("time_text") and item["time_text"] != same.get("time_text"):
                                same["time_text"] = item["time_text"]
                                changed = True
                        if changed:
                            self._save(conn, same)
                            existing_by_id[same["id"]] = same
                            updated_ids.add(same["id"])
                        continue
                    dup = is_duplicate(item, [x for x in existing_by_id.values() if x["id"] != item["id"]])
                    if dup is not None:
                        merged = merge_item(dup, item)
                        self._save(conn, merged)
                        existing_by_id[dup["id"]] = merged
                        if item["source"] != dup["source"]:
                            merged_count += 1
                        updated_ids.add(merged["id"])
                        continue
                    self._save(conn, item)
                    existing_by_id[item["id"]] = item
                    new_items.append(item)

                existing = list(existing_by_id.values())

                # 只保留近 24 小时快讯，并清理超限旧数据
                conn.execute("DELETE FROM news WHERE published_at < ?", (cutoff,))
                conn.execute("DELETE FROM news WHERE seen_at < ?", (int(time.time()) - KEEP_DAYS * 86400,))
                conn.execute(
                    """DELETE FROM news WHERE id NOT IN
                       (SELECT id FROM news ORDER BY published_at DESC LIMIT ?)""",
                    (MAX_ITEMS,),
                )
                all_items = [json.loads(r["payload"]) for r in conn.execute(
                    "SELECT payload FROM news ORDER BY published_at DESC LIMIT ?", (MAX_ITEMS,)
                ).fetchall()]
                if all_items:
                    self.status["coverage_hours"] = round((started - all_items[-1]["published_at"]) / 3600, 1)

            new_ids = {x["id"] for x in new_items} | updated_ids
            for item in all_items:
                item["is_new"] = item["id"] in new_ids
            self.status["last_success"] = started if any(s["ok"] for s in self.status["sources"].values()) else self.status["last_success"]
            self.status["total_new"] += len(new_items)
            self.status["dedup_merged"] += merged_count
            logger.info("poll done: batch=%d new=%d merged=%d total=%d", len(batch), len(new_items), merged_count, len(all_items))
            return {"items": all_items, "new_ids": list(new_ids), "status": self.get_status()}

    def get_items(self) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute("SELECT payload FROM news ORDER BY published_at DESC LIMIT ?", (MAX_ITEMS,)).fetchall()
        return [json.loads(r["payload"]) for r in rows]

    def get_status(self) -> dict:
        st = json.loads(json.dumps(self.status))
        st["now"] = int(time.time())
        return st
