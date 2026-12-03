"""连接分配器：组合主动探测、连接结果与样本有效期做出口选择。

工作方式：
1. acquire() 请求一个出口。
   - 融合策略下若所有出口都没有有效样本（冷启动 / 全部过期），
     先并行按需探测再选择，绝不拿过时印象下注。
   - 朴素策略没有"未知"概念，直接按 EWMA 选，没有样本时轮询。
2. 后台循环按各估算策略的 needs_probe() 自适应补探（有在途探测去重）。
3. release() 回报真实连接结果：
   - rtt（TTFB 链路信号）和 total_dur（含客户端读停顿）分别记录，
     由估算策略自行决定用哪个。
"""

from __future__ import annotations

import asyncio
import itertools
from typing import Iterable

from .estimators import BaseEstimator
from .prober import make_probe_sampler
from .samples import FAILURE_PENALTY, SOURCE_CONNECT, Sample


class ConnectionAllocator:
    def __init__(
        self,
        paths: Iterable[str],
        estimator: BaseEstimator,
        probe_fn,
        *,
        probe_ttl: float = 3.0,
        connect_ttl: float = 2.0,
        failure_ttl: float = 0.8,
        tick: float = 0.1,
        clock=__import__("time").monotonic,
    ) -> None:
        self.paths = list(paths)
        self.estimator = estimator
        self.clock = clock
        self.connect_ttl = connect_ttl
        self.failure_ttl = failure_ttl
        self._probe_sampler = make_probe_sampler(probe_fn, probe_ttl, clock)
        self._tick = tick
        self._inflight: dict[str, asyncio.Future] = {}
        self._rr = itertools.cycle(self.paths)
        self._task: asyncio.Task | None = None
        self.probe_count = 0

    # ---------- 生命周期 ----------

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._probe_loop())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    # ---------- 主动探测 ----------

    async def _do_probe(self, path: str) -> Sample:
        """带在途去重的探测：同一出口同一时刻只允许一个探测。"""
        existing = self._inflight.get(path)
        if existing is not None:
            return await existing
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._inflight[path] = fut
        self.estimator.note_probe_scheduled(path, self.clock())
        self.probe_count += 1
        try:
            sample = await self._probe_sampler(path)
            self.estimator.record(sample)
            fut.set_result(sample)
            return sample
        except Exception as exc:  # 采样器自身已兜底，这里再保一道
            fut.set_exception(exc)
            raise
        finally:
            self._inflight.pop(path, None)

    async def _probe_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._tick)
                for p in self.paths:
                    if p in self._inflight:
                        continue
                    if self.estimator.needs_probe(p, self.clock()):
                        # 后台探测不阻塞循环本身
                        asyncio.create_task(self._do_probe(p))
        except asyncio.CancelledError:
            return

    # ---------- 出口选择 ----------

    async def acquire(self) -> str:
        unknown = [p for p in self.paths if self.estimator.is_unknown(p, self.clock())]
        if unknown:
            # 按需探测：没有任何有效样本的出口先补样本，再统一评分。
            # 并行执行，冷启动代价只是一次 RTT 而不是 N 次串行。
            await asyncio.gather(*(self._do_probe(p) for p in unknown if p not in self._inflight))

        scored: list[tuple[float, str]] = []
        missing: list[str] = []
        for p in self.paths:
            s = self.estimator.score(p, self.clock())
            if s is None:
                missing.append(p)
            else:
                scored.append((s, p))

        if not scored:
            # 探测也失败、仍无评分：退化为轮询，保证可用性
            return next(self._rr)
        # 有效评分里选最低延迟；无评分的路径不参与（避免盲目押注未知出口）
        scored.sort()
        return scored[0][1]

    # ---------- 真实连接结果回传 ----------

    def release(
        self,
        path: str,
        rtt: float,
        total_dur: float,
        success: bool,
    ) -> None:
        ttl = self.connect_ttl if success else self.failure_ttl
        self.estimator.record(
            Sample(
                path=path,
                ts=self.clock(),
                rtt=rtt if success else FAILURE_PENALTY,
                success=success,
                source=SOURCE_CONNECT,
                ttl=ttl,
                total_dur=total_dur,
            )
        )
