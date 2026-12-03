"""真实客户端：走分配到的出口建立 TCP 连接并完成一次 PING/PONG。

测量两个量：
- rtt:       发出 PING 到收到 PONG 首字节的时间（TTFB 链路信号）
- total_dur: 整个请求的生命周期。若 slow_read=True，读完响应时刻意节流，
             模拟"客户端读不动"——此时 total_dur 被显著拉长，但 rtt 不变。
             这正是区分两种估算策略的关键：慢读不是链路变慢。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass


@dataclass
class RequestOutcome:
    path: str
    rtt: float
    total_dur: float
    success: bool


async def request_once(
    port: int,
    path: str,
    *,
    host: str = "127.0.0.1",
    slow_read: bool = False,
    read_pause: float = 0.6,
    timeout: float = 1.5,
    clock=__import__("time").monotonic,
) -> RequestOutcome:
    t_start = clock()
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError):
        return RequestOutcome(path, rtt=timeout, total_dur=clock() - t_start, success=False)

    try:
        writer.write(b"PING\n")
        t_send = clock()
        await writer.drain()

        data = await asyncio.wait_for(reader.readline(), timeout=timeout)
        t_first = clock()
        if not data:
            return RequestOutcome(path, rtt=timeout, total_dur=t_first - t_start, success=False)

        if slow_read:
            # 客户端自身读得慢：发生在首字节到达之后，与链路质量无关
            await asyncio.sleep(read_pause)

        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass
        t_end = clock()
        return RequestOutcome(
            path=path,
            rtt=t_first - t_send,
            total_dur=t_end - t_start,
            success=True,
        )
    except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
        t_end = clock()
        try:
            writer.close()
        except OSError:
            pass
        return RequestOutcome(path, rtt=timeout, total_dur=t_end - t_start, success=False)
