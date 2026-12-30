"""单次采集：抓取两站近 24 小时公开快讯，去重后生成 docs/news.json。

供 GitHub Actions 每 5 分钟调用一次；无数据库、无本地代理依赖。
抓取范围严格限定为两站公开 /newsflash 列表页（含公开 ?page=N 分页），
不触碰 Odaily /api/ 等接口。
"""
from __future__ import annotations

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# 两站列表页只给北京时间 HH:MM 与自然日，必须让解析时区与站点一致；
# GitHub Actions runner 默认 UTC，不设 TZ 会把 BlockBeats 条目整体错算一天。
if hasattr(time, "tzset"):
    os.environ.setdefault("TZ", "Asia/Shanghai")
    time.tzset()

import collector
from dedup import is_duplicate, merge_item

BASE_DIR = Path(__file__).resolve().parent
DOCS_DIR = BASE_DIR / "docs"
OUT_PATH = DOCS_DIR / "news.json"
WINDOW_SECONDS = 24 * 3600
MAX_PAGES = 18
MAX_ITEMS = 600
POLL_SECONDS = 300  # GitHub Actions 最短 5 分钟


def load_previous() -> dict:
    if not OUT_PATH.exists():
        return {}
    try:
        return json.loads(OUT_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


def fetch_source(key: str, cutoff: int) -> tuple[list[dict], str, int]:
    """抓取单站近 24 小时全部公开分页。"""
    from scrapling.fetchers import Fetcher

    url = collector.SOURCES[key]["url"]
    items: list[dict] = []
    engine = ""
    pages = 0
    for page in range(1, MAX_PAGES + 1):
        target = url + ("&" if "?" in url else "?") + f"page={page}"
        html = ""
        used = ""
        try:
            resp = Fetcher.get(
                target, impersonate="chrome", stealthy_headers=True, timeout=20000, retries=1
            )
            body = resp.html_content or ""
            if resp.status == 200 and len(body) > 3000 and "请求被禁止访问" not in body[:2000]:
                html, used = body, "Fetcher(chrome)"
        except Exception:
            pass
        if not html:
            # 降级到 Scrapling 浏览器/隐身通道（需 Chrome）
            html, used = collector._fetch_html(key, allow_browser=True, page=page)
        page_items = collector.parse_odaily(html) if key == "odaily" else collector.parse_blockbeats(html)
        if not page_items:
            break
        pages = page
        engine = used
        fresh = [x for x in page_items if (x.get("published_at") or 0) >= cutoff]
        items.extend(fresh)
        if len(fresh) < len(page_items):
            break  # 本页已触及 24 小时边界
    return items, engine, pages


def merge_batch(batch: list[dict]) -> tuple[list[dict], int]:
    """按发布时间升序合并（旧→新），保证先发方成为主条目并沿用其时间。"""
    ordered = sorted(batch, key=lambda x: (x.get("published_at") or 0, x.get("id", "")))
    merged_by_id: dict[str, dict] = {}
    merged_count = 0
    for item in ordered:
        iid = item["id"]
        if iid in merged_by_id:
            continue
        dup = is_duplicate(item, merged_by_id.values())
        if dup is not None:
            merged = merge_item(dup, item)
            merged_by_id[dup["id"]] = merged
            if item["source"] != dup["source"]:
                merged_count += 1
        else:
            merged_by_id[iid] = item
    result = sorted(merged_by_id.values(), key=lambda x: x.get("published_at") or 0, reverse=True)
    return result[:MAX_ITEMS], merged_count


def main() -> int:
    started = int(time.time())
    cutoff = started - WINDOW_SECONDS
    prev = load_previous()
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    status = {
        "updated_at": started,
        "last_poll": started,
        "next_poll": started + POLL_SECONDS,
        "last_success": prev.get("status", {}).get("last_success", 0),
        "sources": {
            k: {"ok": None, "count": 0, "error": "", "engine": "", "pages": 0}
            for k in collector.SOURCES
        },
        "tickers": prev.get("status", {}).get("tickers", {}),
        "tickers_at": prev.get("status", {}).get("tickers_at", 0),
        "dedup_merged": 0,
        "mode": "cloud",
    }

    batch: list[dict] = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(fetch_source, key, cutoff): key for key in collector.SOURCES}
        ticker_future = pool.submit(collector._fetch_odaily_tickers)
        for fut, key in futures.items():
            st = status["sources"][key]
            try:
                items, engine, pages = fut.result(timeout=180)
                st.update(ok=True, count=len(items), engine=engine, pages=pages)
                for item in items:
                    item["sources"] = {key: item["url"]}
                    item["source_count"] = 1
                    item["merged"] = False
                    item["alt_titles"] = []
                    batch.append(item)
                print(f"[OK] {key}: {len(items)} items across {pages} pages via {engine}", flush=True)
            except Exception as e:
                st.update(ok=False, error=str(e)[:300])
                print(f"[ERR] {key}: {e}", flush=True)
        try:
            tickers = ticker_future.result(timeout=90)
            if tickers:
                status["tickers"] = tickers
                status["tickers_at"] = started
                print(f"[OK] tickers: {tickers}", flush=True)
        except Exception as e:
            print(f"[WARN] tickers failed, keeping previous: {e}", flush=True)

    ok_any = any(s["ok"] for s in status["sources"].values())
    if not ok_any and prev.get("items"):
        # 全部来源失败时保留上一版数据，避免看板变空
        out = dict(prev)
        out["status"] = status
        out["status"]["last_success"] = prev.get("status", {}).get("last_success", 0)
        OUT_PATH.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        print("[KEEP] no source succeeded, previous news.json preserved", flush=True)
        return 1

    # 单站失败时补回上一版该站条目，避免数据突然缺口
    if prev.get("items"):
        failed = {k for k, v in status["sources"].items() if v["ok"] is not True}
        if failed:
            for old in prev["items"]:
                if old.get("source") in failed and (old.get("published_at") or 0) >= cutoff:
                    batch.append(old)

    items, merged_count = merge_batch(batch)
    status["dedup_merged"] = merged_count
    if ok_any:
        status["last_success"] = started
    if items:
        status["coverage_hours"] = round((started - items[-1]["published_at"]) / 3600, 1)
    else:
        status["coverage_hours"] = 0

    out = {
        "updated_at": started,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(started)),
        "status": status,
        "items": items,
    }
    OUT_PATH.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    size_kb = OUT_PATH.stat().st_size / 1024
    print(
        f"[DONE] items={len(items)} merged={merged_count} coverage={status['coverage_hours']}h "
        f"size={size_kb:.1f}KB -> {OUT_PATH}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
