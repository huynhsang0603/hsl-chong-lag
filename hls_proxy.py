import asyncio
import os
import time
from urllib.parse import urljoin, quote
from aiohttp import web, ClientSession, TCPConnector

# Cấu hình tối ưu cho gói Free 512MB RAM của Render
SEGMENT_CACHE = {}
CACHE_TTL = 90          # Giữ phân mảnh trong RAM 90 giây
MAX_CACHE_ITEMS = 25    # Tối đa 25 đoạn (~50-70MB RAM) để không bị sập RAM
PREFETCH_COUNT = 4      # Hút trước 4 luồng song song cùng lúc

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)


def cleanup_cache():
    now = time.time()
    expired = [k for k, v in SEGMENT_CACHE.items() if now - v["time"] > CACHE_TTL]
    for k in expired:
        SEGMENT_CACHE.pop(k, None)
    while len(SEGMENT_CACHE) > MAX_CACHE_ITEMS:
        oldest = next(iter(SEGMENT_CACHE))
        SEGMENT_CACHE.pop(oldest, None)


async def fetch_segment(session: ClientSession, url: str, headers: dict):
    if url in SEGMENT_CACHE:
        cached = SEGMENT_CACHE[url]["data"]
        if isinstance(cached, bytes):
            return cached
        if isinstance(cached, asyncio.Task):
            return await cached

    async def _download():
        try:
            async with session.get(url, headers=headers, timeout=15) as resp:
                if resp.status == 200:
                    data = await resp.read()
                    SEGMENT_CACHE[url] = {"data": data, "time": time.time()}
                    return data
        except Exception:
            pass
        SEGMENT_CACHE.pop(url, None)
        return None

    task = asyncio.create_task(_download())
    SEGMENT_CACHE[url] = {"data": task, "time": time.time()}
    cleanup_cache()
    return await task


async def handle_health(request: web.Request):
    return web.Response(text="OK - HLS Proxy is running")


async def handle_proxy(request: web.Request):
    target_url = request.query.get("u", "").strip()
    if not target_url:
        return web.Response(status=400, text="Missing 'u' parameter")

    origin = request.query.get("o", "").strip()
    referer = request.query.get("r", origin + "/" if origin else "").strip()

    headers = {
        "User-Agent": DEFAULT_UA,
        "Accept": "*/*",
        "Connection": "keep-alive",
    }
    if origin:
        headers["Origin"] = origin
    if referer:
        headers["Referer"] = referer

    session: ClientSession = request.app["session"]

    # 1. Xử lý danh sách phát .m3u8 và kích hoạt hút trước 4 phân mảnh
    if ".m3u8" in target_url.lower():
        try:
            async with session.get(target_url, headers=headers, timeout=10) as resp:
                if resp.status != 200:
                    return web.Response(status=resp.status, text="Playlist fetch failed")
                text = await resp.text()
        except Exception as e:
            return web.Response(status=502, text=f"Upstream timeout: {e}")

        proto = request.headers.get("X-Forwarded-Proto", "https")
        proxy_base = f"{proto}://{request.host}/proxy"
        new_lines = []
        ts_urls = []

        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                new_lines.append(line)
                continue

            abs_url = urljoin(target_url, stripped)
            proxied = (
                f"{proxy_base}?u={quote(abs_url)}"
                f"&o={quote(origin)}&r={quote(referer)}"
            )
            new_lines.append(proxied)

            if ".m3u8" not in abs_url.lower():
                ts_urls.append(abs_url)

        # Mở 4 luồng tải ngầm song song ngay lập tức
        for seg_url in ts_urls[:PREFETCH_COUNT]:
            if seg_url not in SEGMENT_CACHE:
                asyncio.create_task(fetch_segment(session, seg_url, headers))

        return web.Response(
            text="\n".join(new_lines),
            content_type="application/vnd.apple.mpegurl",
            headers={"Access-Control-Allow-Origin": "*"},
        )

    # 2. Xử lý phụ đề (.vtt / .srt) hoặc phân mảnh video (.ts)
    if target_url.lower().endswith((".vtt", ".srt")):
        try:
            async with session.get(target_url, headers=headers, timeout=10) as resp:
                body = await resp.read()
                return web.Response(
                    body=body,
                    content_type="text/vtt; charset=utf-8",
                    headers={"Access-Control-Allow-Origin": "*"},
                )
        except Exception:
            return web.Response(status=502)

    data = await fetch_segment(session, target_url, headers)
    if data is None:
        return web.Response(status=502, text="Segment download failed")

    return web.Response(
        body=data,
        content_type="video/mp2t",
        headers={"Access-Control-Allow-Origin": "*"},
    )


async def init_app():
    app = web.Application()
    connector = TCPConnector(limit=40, limit_per_host=15)
    app["session"] = ClientSession(connector=connector)
    app.router.add_get("/", handle_health)
    app.router.add_get("/proxy", handle_proxy)
    return app


import logging
logging.basicConfig(level=logging.INFO)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8888))
    web.run_app(init_app(), host="0.0.0.0", port=port, access_log=logging.getLogger("aiohttp.access"))

