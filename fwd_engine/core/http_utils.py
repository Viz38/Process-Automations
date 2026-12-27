"""Bounded async HTTP stream helpers (prevents aiohttp StreamReader.read(n) packet-1 truncation)."""

from __future__ import annotations

from typing import Any


async def read_bounded_bytes(content: Any, max_bytes: int) -> bytes:
    """Reads up to `max_bytes` from an aiohttp StreamReader until EOF.

    `aiohttp.StreamReader.read(n)` with `n > 0` returns ONLY the first available TCP
    chunk rather than looping until EOF, silently truncating chunked HTML/XML/image
    responses after the first packet (often just `<head>`). This helper reads all
    chunks up to `max_bytes` while strictly preventing unbounded OOM downloads.
    """
    limit = max(1, int(max_bytes))
    chunks: list[bytes] = []
    total = 0
    if hasattr(content, "iter_chunked"):
        async for chunk in content.iter_chunked(min(65536, limit)):
            if not chunk:
                break
            rem = limit - total
            if len(chunk) >= rem:
                chunks.append(chunk[:rem])
                total = limit
                break
            chunks.append(chunk)
            total += len(chunk)
        return b"".join(chunks)

    while total < limit:
        chunk = await content.read(limit - total)
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)
