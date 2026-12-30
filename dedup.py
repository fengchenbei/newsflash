"""跨站快讯归一化与近似去重。

针对中文加密快讯的特点：
- 去除站点固定前缀（BlockBeats 消息、Odaily星球日报讯 等）与日期前缀
- 用字符 n-gram Jaccard 衡量标题/正文相似度（对中文比分词更稳健）
- 结合数字/实体重合度，并设「数值冲突保护」避免把不同行情快讯误合并
- 仅在同一时间窗口（默认 8 小时）内、且来源不同的条目之间比对，避免跨天撞车或误吞同源后续快讯
"""

from __future__ import annotations

import re
import unicodedata
from typing import Iterable

SOURCE_PREFIX = re.compile(
    r"^(?:BlockBeats\s*消息[，,、\s]*|Odaily\s*星球日报讯[，,\s]*|Odaily星球日报讯[，,\s]*"
    r"|星球日报讯[，,\s]*|动察\s*Beating\s*AI\s*快讯[，,\s]*|BlockBeats\s*[，,、\s]*|"
    r"PANews[，,\s]*|TheBlockBeats[，,\s]*)",
    re.I,
)
DATE_PREFIX = re.compile(r"^(?:\d{1,2}\s*月\s*\d{1,2}\s*日[，,\s]*|\d{4}[-/]\d{1,2}[-/]\d{1,2}[，,\s]*)")
TAG_STRIP = re.compile(r"\[\[原文链接\]\]|#[\w\u4e00-\u9fff]+|原文链接", re.I)
NUM_RE = re.compile(r"\d+(?:\.\d+)?")
ENTITY_RE = re.compile(r"[A-Za-z][A-Za-z0-9.\-]{2,}|[A-Za-z]{1,4}\d+|\d+(?:\.\d+)?\s*(?:%|枚|万|亿|美元|USDT|USDC|BTC|ETH|SOL|倍|小时|天|年|月)")
LATIN_RE = re.compile(r"[A-Za-z][A-Za-z0-9.\-]{3,}")
EVENT_WORDS = (
    "融资", "轮融资", "收购", "上线", "转入", "转出", "获批", "罚款", "起诉", "暂停", "恢复",
    "发布", "推出", "预扣", "下跌", "上涨", "突破", "跌破", "增持", "减持", "清算", "安全事件",
    "漏洞", "质押", "销毁", "空投", "降息", "加息", "监管", "升级", "合作", "裁员", "破产",
    "冻结", "盗取", "黑客", "ETF", "MPC", "后量子",
)
STOP_LATIN = {"blockbeats", "odaily", "news", "flash", "http", "https", "com", "www", "ai"}


def normalize(text: str | None) -> str:
    s = unicodedata.normalize("NFKC", text or "")
    s = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"https?://\S+", " ", s)
    s = TAG_STRIP.sub(" ", s)
    s = s.strip()
    s = SOURCE_PREFIX.sub("", s)
    s = DATE_PREFIX.sub("", s)
    return re.sub(r"[\s\W_]+", "", s.lower())


def ngrams(text: str, n: int = 3) -> set[str]:
    if len(text) <= n:
        return {text} if text else set()
    return {text[i : i + n] for i in range(len(text) - n + 1)}


def jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    union = a | b
    return len(a & b) / len(union)


def numbers(text: str) -> set[str]:
    return set(NUM_RE.findall(text or ""))


def entities(text: str) -> set[str]:
    return {e.lower().replace(" ", "") for e in ENTITY_RE.findall(text or "")}


def similarity(a: dict, b: dict) -> float:
    """返回 0~1 的相似度分数；>= THRESHOLD 视为同一条快讯。"""
    ta, tb = normalize(a.get("title")), normalize(b.get("title"))
    if not ta or not tb:
        return 0.0
    if ta == tb:
        return 1.0

    # 标题包含关系（如「Trump Media将500枚BTC转入Bybit」与「特朗普旗下Trump Media向Bybit转入500枚BTC」）
    shorter, longer = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    if len(shorter) >= 10 and shorter in longer and len(shorter) / len(longer) >= 0.72:
        return 0.95

    t2_a, t2_b = ngrams(ta, 2), ngrams(tb, 2)
    title_j = jaccard(t2_a, t2_b)

    ba = normalize((a.get("body") or "")[:420])
    bb = normalize((b.get("body") or "")[:420])
    body_j = jaccard(ngrams(ba, 4), ngrams(bb, 4))

    ent_a, ent_b = entities(ta + " " + ba), entities(tb + " " + bb)
    shared_ent = len(ent_a & ent_b)

    num_a, num_b = numbers(ta), numbers(tb)
    conflicting_numbers = bool(num_a and num_b and not (num_a & num_b))

    # 专有实体 + 事件词共同命中（如两站对同一融资/转入事件的不同措辞）
    latin_a = {x for x in LATIN_RE.findall(ta) if x.lower() not in STOP_LATIN}
    latin_b = {x for x in LATIN_RE.findall(tb) if x.lower() not in STOP_LATIN}
    shared_latin = latin_a & latin_b
    shared_events = {w for w in EVENT_WORDS if w.lower() in (ta + " " + tb) and w.lower() in ta and w.lower() in tb}

    score = max(title_j, 0.62 * title_j + 0.38 * body_j) + 0.06 * min(shared_ent, 4)

    # 数值保护：两标题数字完全不同时（如突破/跌破不同价位），提高合并门槛
    if conflicting_numbers:
        return min(score, 0.45) if title_j < 0.72 else score

    if title_j >= 0.54 and (body_j >= 0.15 or shared_ent >= 1):
        return max(score, 0.75)
    if title_j >= 0.34 and body_j >= 0.28 and shared_ent >= 2:
        return max(score, 0.72)
    if shared_latin and shared_events and (title_j >= 0.24 or body_j >= 0.15):
        return max(score, 0.74)
    return score


THRESHOLD = 0.68
TIME_WINDOW_SECONDS = 8 * 3600


def is_duplicate(new: dict, existing: Iterable[dict]) -> dict | None:
    """在既有条目中查找与新快讯重复/近似的一项，返回匹配项或 None。

    只做跨站去重：同一站点发出的不同快讯（即使正文引用了本站此前消息、
    内容高度重叠）属于独立快讯，不做合并，避免吞掉后续行情/更新条目。
    """
    ts_new = new.get("published_at") or 0
    new_source = new.get("source") or ""
    best, best_score = None, 0.0
    for item in existing:
        if new_source and item.get("source") == new_source:
            continue
        ts_old = item.get("published_at") or 0
        if abs(ts_new - ts_old) > TIME_WINDOW_SECONDS:
            continue
        score = similarity(new, item)
        if score >= THRESHOLD and score > best_score:
            best, best_score = item, score
    return best


def merge_item(existing: dict, new: dict) -> dict:
    """把重复快讯合并为一条，保留双方来源与链接。"""
    sources = dict(existing.get("sources") or {})
    sources.update(new.get("sources") or {})
    if existing.get("source") and new.get("source") != existing.get("source"):
        sources.setdefault(existing["source"], existing.get("url", ""))
    sources.setdefault(new["source"], new.get("url", ""))

    old_body, new_body = existing.get("body") or "", new.get("body") or ""
    merged = dict(existing)
    merged["sources"] = sources
    merged["source_count"] = len(sources)
    merged["merged"] = True
    if len(new_body) > len(old_body):
        merged["body"] = new_body
    if (new.get("published_at") or 0) and (new["published_at"] < (existing.get("published_at") or 1 << 60)):
        merged["published_at"] = new["published_at"]
        merged["time_text"] = new.get("time_text") or existing.get("time_text")
    alt = list(existing.get("alt_titles") or [])
    if new.get("title") and new["title"] != existing.get("title") and new["title"] not in alt:
        alt.append(new["title"])
    merged["alt_titles"] = alt
    return merged
