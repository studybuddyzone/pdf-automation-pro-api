"""HTTP layer. Scanner only depends on the Fetcher interface (get / head), so it can be tested without httpx."""
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional
from urllib.parse import urljoin

Guard = Callable[[str], Awaitable[None]]  # raises ValueError when a URL must not be fetched


@dataclass
class Resp:
    url: str
    status: int
    headers: dict
    text: Optional[str] = None
    error: Optional[str] = None
    size: int = 0


class HttpxFetcher:
    def __init__(self, user_agent: str, timeout: int):
        import httpx
        self.c = httpx.AsyncClient(follow_redirects=False, timeout=timeout,
                                   headers={"User-Agent": user_agent, "Accept": "text/html,application/xhtml+xml,application/pdf,*/*;q=0.5"})

    async def _req(self, method, url, guard, max_bytes=0, force_text=False, extra=None) -> Resp:
        for _ in range(6):  # manual redirects so every hop passes the SSRF guard
            try:
                await guard(url)
                async with self.c.stream(method, url, headers=extra or {}) as r:
                    if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
                        url = urljoin(url, r.headers["location"]); continue
                    h = {k.lower(): v for k, v in r.headers.items()}
                    ct, text = h.get("content-type", "").lower(), None
                    if method == "GET" and max_bytes and (force_text or "html" in ct or "xml" in ct):
                        buf = b""
                        async for chunk in r.aiter_bytes():
                            buf += chunk
                            if len(buf) >= max_bytes: break
                        text = buf.decode(r.encoding or "utf-8", "replace")
                    return Resp(url, r.status_code, h, text)
            except ValueError as e:
                return Resp(url, 0, {}, None, str(e))
            except Exception as e:
                return Resp(url, 0, {}, None, f"{type(e).__name__}: {e}")
        return Resp(url, 0, {}, None, "too many redirects")

    async def get(self, url, guard, max_bytes, force_text=False):
        import asyncio
        r = None
        for attempt in range(3):  # retry timeouts / connection errors / 502-504 with backoff
            r = await self._req("GET", url, guard, max_bytes, force_text)
            transient = (r.status == 0 and r.error and any(k in r.error for k in ("Timeout", "Connect", "Read", "Remote", "Network"))) or r.status in (502, 504)
            if not transient: break
            await asyncio.sleep(1.5 * (attempt + 1))
        return r

    async def head(self, url, guard):
        r = await self._req("HEAD", url, guard)
        if r.status in (405, 501):  # server refuses HEAD -> ask for first byte only
            r = await self._req("GET", url, guard, extra={"Range": "bytes=0-0"})
        return r

    async def download(self, url, dest, guard, max_bytes) -> Resp:
        """Stream a file to `dest` (size-capped). Redirects re-checked by guard."""
        for _ in range(6):
            try:
                await guard(url)
                async with self.c.stream("GET", url) as r:
                    if r.status_code in (301, 302, 303, 307, 308) and r.headers.get("location"):
                        url = urljoin(url, r.headers["location"]); continue
                    h = {k.lower(): v for k, v in r.headers.items()}
                    if r.status_code != 200: return Resp(url, r.status_code, h, None, f"HTTP {r.status_code}")
                    size = 0
                    with open(dest, "wb") as fh:
                        async for chunk in r.aiter_bytes():
                            size += len(chunk)
                            if size > max_bytes: return Resp(url, 200, h, None, f"file larger than {max_bytes // 1048576} MB limit")
                            fh.write(chunk)
                    return Resp(url, 200, h, None, None, size)
            except ValueError as e: return Resp(url, 0, {}, None, str(e))
            except Exception as e: return Resp(url, 0, {}, None, f"{type(e).__name__}: {e}")
        return Resp(url, 0, {}, None, "too many redirects")

    async def aclose(self):
        await self.c.aclose()
