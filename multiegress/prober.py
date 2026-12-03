"""主动探测函数工厂。

探测走与真实请求完全相同的链路（真实 TCP 连接 + PING/PONG 往返），
区别只在样本来源标记为 SOURCE_PROBE，并由估算策略赋予探测专用 TTL。
"""

from __future__ import annotations

from typing import Awaitable, Callable

from .samples import FAILURE_PENALTY, SOURCE_PROBE, Sample

# probe_fn(path) -> (rtt, success)
ProbeFn = Callable[[str], Awaitable[tuple[float, bool]]]


def make_probe_sampler(
    probe_fn: ProbeFn,
    probe_ttl: float,
    clock: Callable[[], float],
) -> Callable[[str], Awaitable[Sample]]:
    """把底层探测函数包装成产出 Sample 的采样器。"""

    async def sample(path: str) -> Sample:
        try:
            rtt, success = await probe_fn(path)
        except Exception:
            return Sample(
                path=path,
                ts=clock(),
                rtt=FAILURE_PENALTY,
                success=False,
                source=SOURCE_PROBE,
                ttl=probe_ttl,
            )
        return Sample(
            path=path,
            ts=clock(),
            rtt=rtt if success else FAILURE_PENALTY,
            success=success,
            source=SOURCE_PROBE,
            ttl=probe_ttl,
        )

    return sample
